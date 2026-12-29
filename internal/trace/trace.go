// Package trace defines the on-disk access trace and its reader and writer.
//
// A trace is CSV, optionally gzip-compressed. Lines starting with '#' carry
// metadata as "# name=value". Data rows are:
//
//	time_us,op,key,key_len,value_len,ttl_ms
//
// Keys are 64-bit hashes when the trace was captured by this tool, so a trace
// never contains key names or values. Hand-written traces may use any string
// as the key; it is hashed on read.
package trace

import (
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Op is a normalised keyspace operation.
type Op uint8

const (
	// OpRead is a keyspace read: it counts as one hit or one miss in INFO.
	OpRead Op = iota + 1
	// OpWrite replaces the whole value and, unless TTL is KeepTTL, its expiry.
	OpWrite
	// OpUpdate changes part of a value (INCR, HSET, LPUSH). It creates the key
	// if absent and leaves any expiry alone.
	OpUpdate
	// OpDelete removes a key.
	OpDelete
	// OpExpire sets a time to live on an existing key.
	OpExpire
	// OpPersist removes a time to live.
	OpPersist
	// OpFlush empties the keyspace.
	OpFlush
	// OpSize is not a command. It records the footprint that MEMORY USAGE
	// reported for a key; ValueLen holds the total bytes, or 0 if there was no
	// such key. TTL is what PTTL reported: 0 means it was not asked.
	OpSize
)

var opNames = [...]string{"", "read", "write", "update", "delete", "expire", "persist", "flush", "size"}

func (o Op) String() string {
	if int(o) < len(opNames) {
		return opNames[o]
	}
	return "op(" + strconv.Itoa(int(o)) + ")"
}

func parseOp(s string) (Op, bool) {
	switch s {
	case "read":
		return OpRead, true
	case "write", "write-int", "write-nx", "write-xx":
		return OpWrite, true
	}
	for i := 1; i < len(opNames); i++ {
		if opNames[i] == s {
			return Op(i), true
		}
	}
	return 0, false
}

// Flags qualify a write.
type Flags uint8

const (
	// FlagInt marks a value Redis stores as an integer rather than a string.
	FlagInt Flags = 1 << iota
	// FlagNX marks a write that only applies when the key is absent.
	FlagNX
	// FlagXX marks a write that only applies when the key is present.
	FlagXX
)

// KeepTTL in Event.TTL means the write leaves the current expiry in place.
const KeepTTL int64 = -1

// Event is one normalised operation on one key.
type Event struct {
	Time     int64 // microseconds; only differences matter
	Key      uint64
	TTL      int64 // milliseconds from Time; 0 means none
	ValueLen uint32
	KeyLen   uint32
	Op       Op
	Flags    Flags
}

// Meta is the metadata block of a trace.
type Meta map[string]string

// Float returns a numeric metadata value.
func (m Meta) Float(name string) (float64, bool) {
	v, err := strconv.ParseFloat(m[name], 64)
	return v, err == nil
}

// SampleRate is the fraction of the key space the trace contains.
func (m Meta) SampleRate() float64 {
	if r, ok := m.Float("sample_rate"); ok && r > 0 && r <= 1 {
		return r
	}
	return 1
}

// HashKey is 64-bit FNV-1a with a murmur3 finaliser. FNV alone leaves the high
// bits of short keys poorly mixed, and sampling needs every bit uniform.
func HashKey[T string | []byte](key T) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return Mix(h)
}

// Mix is the murmur3 64-bit finaliser.
func Mix(h uint64) uint64 {
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// Sampled reports whether a key belongs to the spatial sample of the given
// rate. Samples are nested: a key kept at 0.01 is also kept at 0.1.
func Sampled(key uint64, rate float64) bool {
	return rate >= 1 || float64(key>>11) < rate*(1<<53)
}

// Writer writes a trace.
type Writer struct {
	bw  *bufio.Writer
	gz  *gzip.Writer
	f   *os.File
	buf []byte
}

// Create opens path for writing. A name ending in .gz is compressed. The file
// is created with owner-only permissions.
func Create(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f}
	var out io.Writer = f
	if strings.HasSuffix(path, ".gz") {
		w.gz, _ = gzip.NewWriterLevel(f, gzip.BestSpeed)
		out = w.gz
	}
	w.bw = bufio.NewWriterSize(out, 1<<16)
	_, err = w.bw.WriteString("# redis-rightsize trace v1\n# keys=hashed\n")
	return w, err
}

// Meta writes metadata lines. It may be called at any point: a capture only
// knows its totals at the end.
func (w *Writer) Meta(m Meta) error {
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		v := strings.NewReplacer("\n", " ", "\r", " ").Replace(m[k])
		if _, err := fmt.Fprintf(w.bw, "# %s=%s\n", k, v); err != nil {
			return err
		}
	}
	return nil
}

// Write appends one event.
func (w *Writer) Write(e *Event) error {
	b := strconv.AppendInt(w.buf[:0], e.Time, 10)
	b = append(b, ',')
	b = append(b, e.Op.String()...)
	if e.Flags&FlagInt != 0 {
		b = append(b, "-int"...)
	}
	if e.Flags&FlagNX != 0 {
		b = append(b, "-nx"...)
	}
	if e.Flags&FlagXX != 0 {
		b = append(b, "-xx"...)
	}
	b = append(b, ',')
	b = strconv.AppendUint(b, e.Key, 16)
	b = append(b, ',')
	b = strconv.AppendUint(b, uint64(e.KeyLen), 10)
	b = append(b, ',')
	b = strconv.AppendUint(b, uint64(e.ValueLen), 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, e.TTL, 10)
	b = append(b, '\n')
	w.buf = b
	_, err := w.bw.Write(b)
	return err
}

// Close flushes and closes the file.
func (w *Writer) Close() error {
	err := w.bw.Flush()
	if w.gz != nil {
		err = errors.Join(err, w.gz.Close())
	}
	return errors.Join(err, w.f.Close())
}

// Reader reads a trace.
type Reader struct {
	Meta   Meta
	sc     *bufio.Scanner
	f      io.Closer
	line   int
	hashed bool
	last   int64
	any    bool
}

// Open opens a trace file; gzip is detected from the content.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r, err := NewReader(f)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	r.f = f
	return r, nil
}

// NewReader reads a trace from r.
func NewReader(r io.Reader) (*Reader, error) {
	br := bufio.NewReaderSize(r, 1<<16)
	var in io.Reader = br
	if magic, _ := br.Peek(2); len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, err
		}
		in = gz
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	return &Reader{Meta: Meta{}, sc: sc}, nil
}

// Next fills e with the next event and returns io.EOF at the end.
func (r *Reader) Next(e *Event) error {
	for r.sc.Scan() {
		r.line++
		s := strings.TrimSpace(r.sc.Text())
		if s == "" || strings.HasPrefix(s, "time_us") {
			continue
		}
		if s[0] == '#' {
			if k, v, ok := strings.Cut(strings.TrimSpace(s[1:]), "="); ok {
				r.Meta[k] = v
				if k == "keys" {
					r.hashed = v == "hashed"
				}
			}
			continue
		}
		if err := r.parse(s, e); err != nil {
			return fmt.Errorf("line %d: %w", r.line, err)
		}
		// Replicas and multi-threaded sources can step back slightly.
		if r.any && e.Time < r.last {
			e.Time = r.last
		}
		r.last, r.any = e.Time, true
		return nil
	}
	if err := r.sc.Err(); err != nil {
		return err
	}
	return io.EOF
}

func (r *Reader) parse(s string, e *Event) error {
	var f [6]string
	n := 0
	for ; n < 6; n++ {
		i := strings.IndexByte(s, ',')
		if i < 0 || n == 5 {
			f[n] = s
			n++
			break
		}
		f[n], s = s[:i], s[i+1:]
	}
	if n < 3 {
		return errors.New("want time_us,op,key[,key_len,value_len,ttl_ms]")
	}
	*e = Event{}
	var err error
	if e.Time, err = strconv.ParseInt(f[0], 10, 64); err != nil {
		return fmt.Errorf("bad time %q", f[0])
	}
	base, rest, _ := strings.Cut(f[1], "-")
	op, ok := parseOp(base)
	if !ok {
		return fmt.Errorf("unknown op %q", f[1])
	}
	e.Op = op
	for rest != "" {
		var tok string
		tok, rest, _ = strings.Cut(rest, "-")
		switch tok {
		case "int":
			e.Flags |= FlagInt
		case "nx":
			e.Flags |= FlagNX
		case "xx":
			e.Flags |= FlagXX
		default:
			return fmt.Errorf("unknown op %q", f[1])
		}
	}
	if r.hashed {
		if e.Key, err = strconv.ParseUint(f[2], 16, 64); err != nil {
			return fmt.Errorf("bad key hash %q", f[2])
		}
	} else {
		e.Key = HashKey(f[2])
		e.KeyLen = uint32(len(f[2]))
	}
	if n > 3 && f[3] != "" {
		v, err := strconv.ParseUint(f[3], 10, 32)
		if err != nil {
			return fmt.Errorf("bad key_len %q", f[3])
		}
		e.KeyLen = uint32(v)
	}
	if n > 4 && f[4] != "" {
		v, err := strconv.ParseUint(f[4], 10, 32)
		if err != nil {
			return fmt.Errorf("bad value_len %q", f[4])
		}
		e.ValueLen = uint32(v)
	}
	if n > 5 && f[5] != "" {
		if e.TTL, err = strconv.ParseInt(f[5], 10, 64); err != nil || e.TTL < KeepTTL {
			return fmt.Errorf("bad ttl_ms %q", f[5])
		}
	}
	return nil
}

// Close closes the underlying file.
func (r *Reader) Close() error {
	if r.f == nil {
		return nil
	}
	return r.f.Close()
}
