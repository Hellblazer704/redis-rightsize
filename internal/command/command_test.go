package command

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// quote is sdscatrepr, the function MONITOR uses.
func quote(b []byte) string {
	var s strings.Builder
	s.WriteByte('"')
	for _, c := range b {
		switch {
		case c == '\\' || c == '"':
			s.WriteByte('\\')
			s.WriteByte(c)
		case c == '\n':
			s.WriteString(`\n`)
		case c == '\r':
			s.WriteString(`\r`)
		case c == '\t':
			s.WriteString(`\t`)
		case c == '\a':
			s.WriteString(`\a`)
		case c == '\b':
			s.WriteString(`\b`)
		case c >= 0x20 && c < 0x7f:
			s.WriteByte(c)
		default:
			fmt.Fprintf(&s, `\x%02x`, c)
		}
	}
	return s.String() + `"`
}

func TestParse(t *testing.T) {
	var p Parser
	var l Line
	if err := p.Parse([]byte(`+1339518083.107412 [3 127.0.0.1:60866] "set" "a\"b\\" "\x00\xff\n" ""`), &l); err != nil {
		t.Fatal(err)
	}
	if l.Time != 1339518083107412 || l.DB != 3 || string(l.Client) != "127.0.0.1:60866" {
		t.Errorf("header %+v", l)
	}
	want := [][]byte{[]byte("set"), []byte(`a"b\`), {0, 0xff, '\n'}, {}}
	if len(l.Args) != 4 {
		t.Fatalf("args %q", l.Args)
	}
	for i := range want {
		if !bytes.Equal(l.Args[i], want[i]) {
			t.Errorf("arg %d: %q", i, l.Args[i])
		}
	}
	for _, ok := range []string{`1.000001 [0 lua] "get" "k"`, `1.000001 [0 unix:/tmp/a] b.sock] "get" "k"`, `1.000001 [0 [::1]:99] "get" "] \"k"`} {
		if err := p.Parse([]byte(ok), &l); err != nil || len(l.Args) != 2 {
			t.Errorf("%s: %v %q", ok, err, l.Args)
		}
	}
	for _, bad := range []string{"", "OK", "1.5 [0 a] \"x\"", `1.000001 [0 a] "x`, `1.000001 [0 a] "x\`, `1.000001 [0 a] "\xg0"`, `1.000001 [0 a] "\q"`, `1.000001 [0 a] "x""y"`, `1.000001 [0 a] `, `1.000001 [z a] "x"`} {
		if err := p.Parse([]byte(bad), &l); err == nil {
			t.Errorf("%q accepted: %q", bad, l.Args)
		}
	}
}

func FuzzParseRoundTrip(f *testing.F) {
	f.Add([]byte("get"), []byte("] \"key"), []byte{0, 1, 2, '\\', '"', 0xff})
	f.Fuzz(func(t *testing.T, a, b, c []byte) {
		line := "12.000034 [0 1.2.3.4:5] " + quote(a) + " " + quote(b) + " " + quote(c)
		var p Parser
		var l Line
		if err := p.Parse([]byte(line), &l); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		if len(l.Args) != 3 || !bytes.Equal(l.Args[0], a) || !bytes.Equal(l.Args[1], b) || !bytes.Equal(l.Args[2], c) {
			t.Fatalf("%s: %q", line, l.Args)
		}
	})
}

func FuzzParseArbitrary(f *testing.F) {
	f.Add([]byte(`1.000001 [0 a] "set" "k" "v" "ex" "99999999999999999"`))
	f.Fuzz(func(t *testing.T, b []byte) {
		var p Parser
		var l Line
		if p.Parse(b, &l) == nil {
			ops, _ := Classify(nil, l.Args, l.Time)
			for _, o := range ops {
				if o.TTL < trace.KeepTTL || o.TTL > 1<<53 {
					t.Fatalf("TTL out of range: %+v", o)
				}
			}
		}
	})
}

func TestClassify(t *testing.T) {
	const now = 1_000_000_000_000 // microseconds, so 1e9 ms and 1e6 s
	type op struct {
		key   string
		op    trace.Op
		flags trace.Flags
		n     int
		ttl   int64
	}
	r, w, d := trace.OpRead, trace.OpWrite, trace.OpDelete
	for in, want := range map[string][]op{
		"get k":                    {{"k", r, 0, 0, 0}},
		"MGET a b":                 {{"a", r, 0, 0, 0}, {"b", r, 0, 0, 0}},
		"set k hello":              {{"k", w, 0, 5, 0}},
		"set k 12":                 {{"k", w, trace.FlagInt, 2, 0}},
		"set k 012":                {{"k", w, 0, 3, 0}},
		"set k v ex 10 nx":         {{"k", w, trace.FlagNX, 1, 10_000}},
		"set k v XX PX 10 GET":     {{"k", w, trace.FlagXX, 1, 10}},
		"set k v keepttl":          {{"k", w, 0, 1, trace.KeepTTL}},
		"set k v exat 1000010":     {{"k", w, 0, 1, 10_000}},
		"set k v pxat 1000000500":  {{"k", w, 0, 1, 500}},
		"set k v ex 0":             nil,
		"set k v ex":               nil,
		"set k":                    nil,
		"setex k 5 v":              {{"k", w, 0, 1, 5000}},
		"psetex k 5 v":             {{"k", w, 0, 1, 5}},
		"setnx k v":                {{"k", w, trace.FlagNX, 1, 0}},
		"mset a 1 b xx":            {{"a", w, trace.FlagInt, 1, 0}, {"b", w, 0, 2, 0}},
		"mset a":                   nil,
		"getset k v":               {{"k", r, 0, 0, 0}, {"k", w, 0, 1, 0}},
		"getdel k":                 {{"k", r, 0, 0, 0}, {"k", d, 0, 0, 0}},
		"getex k ex 3":             {{"k", r, 0, 0, 0}, {"k", trace.OpExpire, 0, 0, 3000}},
		"getex k persist":          {{"k", r, 0, 0, 0}, {"k", trace.OpPersist, 0, 0, 0}},
		"expire k 7":               {{"k", trace.OpExpire, 0, 0, 7000}},
		"expire k -1":              {{"k", trace.OpExpire, 0, 0, 0}},
		"pexpireat k 1000000009":   {{"k", trace.OpExpire, 0, 0, 9}},
		"expireat k 5":             {{"k", trace.OpExpire, 0, 0, 0}},
		"unlink a b":               {{"a", d, 0, 0, 0}, {"b", d, 0, 0, 0}},
		"rename a b":               {{"a", d, 0, 0, 0}, {"b", trace.OpUpdate, 0, 0, 0}},
		"hset h f v":               {{"h", trace.OpUpdate, 0, 0, 0}},
		"hgetall h":                {{"h", r, 0, 0, 0}},
		"flushall":                 {{"", trace.OpFlush, 0, 0, 0}},
		"ping":                     nil,
		"expire k 999999999999999": {{"k", trace.OpExpire, 0, 0, 999999999999999000}},
	} {
		if in == "expire k 999999999999999" {
			want[0].ttl = (1 << 53) / 1000 * 1000
		}
		ops, known := Classify(nil, bytes.Fields([]byte(in)), now)
		if !known {
			t.Errorf("%s: unknown", in)
		}
		var got []op
		for _, o := range ops {
			got = append(got, op{string(o.Key), o.Op, o.Flags, o.ValueLen, o.TTL})
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v, want %+v", in, got, want)
		}
	}
	if _, known := Classify(nil, bytes.Fields([]byte("FT.SEARCH idx q")), 0); known {
		t.Error("module command reported as modelled")
	}
}

func BenchmarkParseClassify(b *testing.B) {
	line := []byte(`1339518083.107412 [0 127.0.0.1:60866] "SET" "user:12345:profile" ` + quote(bytes.Repeat([]byte("v"), 200)) + ` "EX" "300"`)
	b.SetBytes(int64(len(line)))
	var p Parser
	var l Line
	var ops []KeyOp
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Parse(line, &l); err != nil {
			b.Fatal(err)
		}
		ops, _ = Classify(ops[:0], l.Args, l.Time)
	}
}
