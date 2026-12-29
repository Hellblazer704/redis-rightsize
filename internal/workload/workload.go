// Package workload generates synthetic traces with known properties, and
// imports public cache traces.
package workload

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"

	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// Spec describes a synthetic cache-aside workload.
type Spec struct {
	Name     string
	Requests int
	Keys     int
	Alpha    float64 // Zipf exponent
	Rate     int     // requests per second of trace time
	// ScanEvery inserts a sequential scan of ScanLen cold keys after this many
	// requests. Scans are what break LRU.
	ScanEvery, ScanLen int
	TTLs               []int64 // milliseconds, assigned per key; 0 means none
	WriteFraction      float64 // unconditional updates
	MeanValue          int     // median of a log-normal value size
	Seed               uint64
}

// Specs are the workloads used by the benchmark.
var Specs = map[string]Spec{
	"zipf": {Name: "zipf", Requests: 1_000_000, Keys: 100_000, Alpha: 0.9, Rate: 50_000, WriteFraction: 0.03, MeanValue: 200, Seed: 1},
	"scan": {Name: "scan", Requests: 600_000, Keys: 75_000, Alpha: 0.9, Rate: 25_000, ScanEvery: 100_000, ScanLen: 30_000, WriteFraction: 0.03, MeanValue: 200, Seed: 2},
	"ttl":  {Name: "ttl", Requests: 1_000_000, Keys: 150_000, Alpha: 0.8, Rate: 50_000, TTLs: []int64{1_000, 3_000, 8_000, 0}, WriteFraction: 0.03, MeanValue: 200, Seed: 3},
}

// Generate writes the workload through emit.
func Generate(s Spec, emit func(*trace.Event) error) error {
	if s.Requests <= 0 || s.Keys <= 0 || s.Rate <= 0 || s.MeanValue <= 0 {
		return fmt.Errorf("workload %q: requests, keys, rate and value size must be positive", s.Name)
	}
	rng := rand.New(rand.NewPCG(s.Seed, 42))
	cdf := make([]float64, s.Keys)
	var sum float64
	for i := range cdf {
		sum += math.Pow(float64(i+1), -s.Alpha)
		cdf[i] = sum
	}
	step := 1e6 / float64(s.Rate)
	cached := make([]int64, s.Keys) // when each key expires, 0 if not cached
	scanKey := uint64(s.Keys)
	n := 0
	attrs := func(id uint64) (trace.Event, *rand.Rand) {
		// Size and TTL are fixed per key, derived from its id.
		r := rand.New(rand.NewPCG(id, s.Seed))
		size := math.Exp(r.NormFloat64()) * float64(s.MeanValue)
		e := trace.Event{Key: trace.Mix(id + 1), KeyLen: uint32(12 + r.IntN(28)), ValueLen: uint32(min(max(size, 1), 64<<10))}
		return e, r
	}
	access := func(id uint64, slot *int64, write bool) error {
		e, r := attrs(id)
		e.Time = int64(float64(n) * step)
		n++
		if !write {
			rd := e
			rd.Op, rd.ValueLen = trace.OpRead, 0
			// The trace is what a cache without a memory limit would see, so a read
			// is followed by a refill the first time and after each expiry.
			if err := emit(&rd); err != nil || *slot != 0 && e.Time/1000 <= *slot/1000 {
				return err
			}
		}
		e.Op = trace.OpWrite
		if len(s.TTLs) > 0 {
			e.TTL = s.TTLs[r.IntN(len(s.TTLs))]
		}
		*slot = math.MaxInt64
		if e.TTL > 0 {
			*slot = e.Time + e.TTL*1000
		}
		return emit(&e)
	}
	for i := 0; i < s.Requests; i++ {
		if s.ScanEvery > 0 && i > 0 && i%s.ScanEvery == 0 {
			for range s.ScanLen {
				if err := access(scanKey, new(int64), false); err != nil {
					return err
				}
				scanKey++
			}
		}
		id := sort.SearchFloat64s(cdf, rng.Float64()*sum)
		id = min(id, s.Keys-1)
		if err := access(uint64(id), &cached[id], rng.Float64() < s.WriteFraction); err != nil {
			return err
		}
	}
	return nil
}

// ImportTwitter converts the format of github.com/twitter/cache-trace:
// timestamp,key,key size,value size,client id,operation,TTL.
// Timestamps have one-second resolution, so events are spread evenly within
// each second to keep their order.
func ImportTwitter(r io.Reader, emit func(*trace.Event) error) (skipped int, err error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	var second []trace.Event
	cur := int64(math.MinInt64)
	seen := map[uint64]bool{}
	flush := func() error {
		for i := range second {
			second[i].Time = cur*1_000_000 + int64(i)*1_000_000/int64(len(second))
			e := &second[i]
			if err := emit(e); err != nil {
				return err
			}
			if !seen[e.Key] {
				seen[e.Key] = true
				if e.Op == trace.OpRead && e.ValueLen == 0 {
					// Say that this first read missed; otherwise a read that no write
					// follows is taken for a hit.
					if err := emit(&trace.Event{Time: e.Time, Key: e.Key, KeyLen: e.KeyLen, Op: trace.OpSize}); err != nil {
						return err
					}
				}
			}
		}
		second = second[:0]
		return nil
	}
	for line := 1; sc.Scan(); line++ {
		f := strings.Split(sc.Text(), ",")
		if len(f) < 7 {
			return skipped, fmt.Errorf("line %d: want 7 fields, got %d", line, len(f))
		}
		// Anonymised keys never contain commas, but be safe and count from the end.
		f = append([]string{f[0], strings.Join(f[1:len(f)-5], ",")}, f[len(f)-5:]...)
		ts, e1 := strconv.ParseInt(f[0], 10, 64)
		klen, e2 := strconv.ParseUint(f[2], 10, 32)
		vlen, e3 := strconv.ParseUint(f[3], 10, 32)
		ttl, e4 := strconv.ParseInt(f[6], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || ttl < 0 || ttl > 1<<40 {
			return skipped, fmt.Errorf("line %d: bad number", line)
		}
		e := trace.Event{Key: trace.HashKey(f[1]), KeyLen: uint32(klen), ValueLen: uint32(vlen), TTL: ttl * 1000}
		switch f[5] {
		case "get", "gets":
			// The value size on a get is the reply's size, 0 on a miss.
			e.Op, e.TTL = trace.OpRead, 0
		case "set", "cas":
			e.Op = trace.OpWrite
		case "add":
			e.Op, e.Flags = trace.OpWrite, trace.FlagNX
		case "replace":
			e.Op, e.Flags = trace.OpWrite, trace.FlagXX
		case "append", "prepend", "incr", "decr":
			e.Op, e.TTL = trace.OpUpdate, 0
		case "delete":
			e.Op, e.TTL = trace.OpDelete, 0
		default:
			skipped++
			continue
		}
		if ts != cur {
			if err := flush(); err != nil {
				return skipped, err
			}
			cur = max(ts, cur)
		}
		second = append(second, e)
	}
	if err := sc.Err(); err != nil {
		return skipped, err
	}
	return skipped, flush()
}
