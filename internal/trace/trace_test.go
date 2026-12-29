package trace

import (
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func readAll(t *testing.T, r *Reader) []Event {
	t.Helper()
	var out []Event
	for {
		var e Event
		if err := r.Next(&e); err == io.EOF {
			return out
		} else if err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
}

func TestRoundTrip(t *testing.T) {
	want := []Event{
		{Time: 1, Op: OpRead, Key: math.MaxUint64, KeyLen: 9},
		{Time: 2, Op: OpWrite, Key: 7, KeyLen: 9, ValueLen: 100, TTL: 5000, Flags: FlagInt | FlagNX},
		{Time: 2, Op: OpWrite, Key: 7, KeyLen: 9, ValueLen: 100, TTL: KeepTTL, Flags: FlagXX},
		{Time: 3, Op: OpUpdate, Key: 7}, {Time: 4, Op: OpDelete, Key: 7}, {Time: 5, Op: OpExpire, Key: 7, TTL: 9},
		{Time: 6, Op: OpPersist, Key: 7}, {Time: 7, Op: OpFlush}, {Time: 8, Op: OpSize, Key: 7, ValueLen: 4096},
	}
	for _, name := range []string{"t.csv", "t.csv.gz"} {
		path := filepath.Join(t.TempDir(), name)
		w, err := Create(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := range want {
			if err := w.Write(&want[i]); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Meta(Meta{"sample_rate": "0.5", "x": "a\nb"}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if st, _ := os.Stat(path); st.Mode().Perm() != 0o600 {
			t.Errorf("mode %v, want owner-only", st.Mode())
		}
		r, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, r); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v", name, got)
		}
		if r.Meta.SampleRate() != 0.5 || r.Meta["x"] != "a b" {
			t.Errorf("meta %v", r.Meta)
		}
		r.Close()
	}
}

func TestHandWrittenTrace(t *testing.T) {
	r, _ := NewReader(strings.NewReader("time_us,op,key,key_len,value_len,ttl_ms\n10,read,user:1\n5,write,user:1,,20,\n"))
	got := readAll(t, r)
	if len(got) != 2 || got[0].KeyLen != 6 || got[0].Key != HashKey("user:1") || got[1].ValueLen != 20 {
		t.Fatalf("got %+v", got)
	}
	if got[1].Time != 10 {
		t.Errorf("time went backwards: %d", got[1].Time)
	}
}

func TestBadRows(t *testing.T) {
	for _, s := range []string{"x,read,k", "1,frob,k", "1,write-zz,k", "1,read", "1,write,k,1,-1,0", "1,write,k,1,1,-2", "1,write,k,1,99999999999,0"} {
		r, _ := NewReader(strings.NewReader(s + "\n"))
		var e Event
		if err := r.Next(&e); err == nil || err == io.EOF {
			t.Errorf("%q: accepted as %+v", s, e)
		}
	}
}

func TestSamplingIsNestedAndUniform(t *testing.T) {
	const n = 200_000
	count := map[float64]int{}
	for i := range n {
		k := HashKey([]byte{byte(i), byte(i >> 8), byte(i >> 16)})
		if Sampled(k, 0.01) && !Sampled(k, 0.1) {
			t.Fatal("samples are not nested")
		}
		for _, r := range []float64{0.01, 0.1, 0.5} {
			if Sampled(k, r) {
				count[r]++
			}
		}
	}
	for r, c := range count {
		sd := math.Sqrt(n * r * (1 - r))
		if math.Abs(float64(c)-n*r) > 5*sd {
			t.Errorf("rate %v kept %d of %d", r, c, n)
		}
	}
}
