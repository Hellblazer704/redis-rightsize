package sim

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// payload makes byte arithmetic trivial: an entry costs exactly its Bytes.
var payload = model.Memory{Quantum: 8, PayloadOnly: true}

func read(t int64, id uint32) stream.Event {
	return stream.Event{Time: t, Op: trace.OpRead, ID: id, Bytes: 100, Refill: true}
}

func zipfReads(n, keys int, seed uint64) []stream.Event {
	rng := rand.New(rand.NewPCG(seed, 1))
	z := rand.NewZipf(rng, 1.05, 10, uint64(keys-1))
	out := make([]stream.Event, n)
	for i := range out {
		out[i] = read(int64(i)*10_000, uint32(z.Uint64())) // 100 reads per second
	}
	return out
}

func play(cfg Config, ev []stream.Event) *Sim {
	s := New(cfg)
	s.StartCounting()
	for i := range ev {
		s.Apply(&ev[i])
	}
	s.Finish()
	return s
}

// stackHits is Mattson's algorithm, written naively: a read hits an LRU cache
// of c equal-sized entries when fewer than c other keys were read since.
func stackHits(ev []stream.Event, c int) int64 {
	var stack []uint32
	var hits int64
	for _, e := range ev {
		at := -1
		for i, id := range stack {
			if id == e.ID {
				at = i
				break
			}
		}
		if at >= 0 {
			if at < c {
				hits++
			}
			stack = append(stack[:at], stack[at+1:]...)
		}
		stack = append([]uint32{e.ID}, stack...)
	}
	return hits
}

func TestExactLRUMatchesStackDistances(t *testing.T) {
	ev := zipfReads(20_000, 2000, 7)
	for _, c := range []int{1, 10, 100, 500, 1999} {
		// A command may push memory past the limit; the next one evicts. The
		// cache therefore holds c entries whenever a read is decided.
		got := play(Config{Policy: ExactLRU, MaxMemory: int64(c) * 100, Memory: payload}, ev).Stats.Hits
		if want := stackHits(ev, c); got != want {
			t.Errorf("%d entries: %d hits, oracle says %d", c, got, want)
		}
	}
}

func TestSampledLRUApproachesExact(t *testing.T) {
	ev := zipfReads(60_000, 3000, 3)
	for i := range ev {
		ev[i].Time *= 100 // one read per second, so the LRU clock tells keys apart
	}
	exact := play(Config{Policy: ExactLRU, MaxMemory: 50_000, Memory: payload}, ev).Stats.HitRate()
	gap := func(samples int) float64 {
		return math.Abs(exact - play(Config{Policy: AllKeysLRU, MaxMemory: 50_000, Memory: payload, Samples: samples}, ev).Stats.HitRate())
	}
	one, sixty := gap(1), gap(64)
	if sixty > 0.005 || sixty > one {
		t.Errorf("gap to exact LRU: %.4f with 1 sample, %.4f with 64", one, sixty)
	}
}

func TestLFUKeepsHotKeysThroughAScan(t *testing.T) {
	var ev []stream.Event
	now := int64(0)
	add := func(id uint32) { now += 1000; ev = append(ev, read(now, id)) }
	for range 50 {
		for id := range uint32(50) {
			add(id)
		}
	}
	for id := range uint32(5000) {
		add(1000 + id)
	}
	hot := func(p Policy) (n int) {
		s := play(Config{Policy: p, MaxMemory: 10_000, Memory: payload}, ev)
		for id := range uint32(50) {
			if s.Resident(id) {
				n++
			}
		}
		return n
	}
	if lru, lfu := hot(AllKeysLRU), hot(AllKeysLFU); lru > 5 || lfu < 45 {
		t.Errorf("hot keys left after a scan: LRU %d, LFU %d of 50", lru, lfu)
	}
}

func write(t int64, id uint32, ttl int64) stream.Event {
	return stream.Event{Time: t, Op: trace.OpWrite, ID: id, Bytes: 100, TTL: ttl}
}

func literalRead(t int64, id uint32) stream.Event {
	return stream.Event{Time: t, Op: trace.OpRead, ID: id}
}

func TestExpiryTransitions(t *testing.T) {
	const ms = 1000
	base := write(0, 1, 1000)
	for name, c := range map[string]struct {
		ev  []stream.Event
		hit bool
	}{
		"alive at its deadline":     {[]stream.Event{base, literalRead(1000*ms, 1)}, true},
		"gone after it":             {[]stream.Event{base, literalRead(1001*ms, 1)}, false},
		"persist":                   {[]stream.Event{base, {Time: 1, Op: trace.OpPersist, ID: 1}, literalRead(5000*ms, 1)}, true},
		"expire extends":            {[]stream.Event{base, {Time: 1, Op: trace.OpExpire, ID: 1, TTL: 9000}, literalRead(5000*ms, 1)}, true},
		"plain write clears expiry": {[]stream.Event{base, write(1, 1, 0), literalRead(5000*ms, 1)}, true},
		"keepttl keeps it":          {[]stream.Event{base, write(1, 1, trace.KeepTTL), literalRead(5000*ms, 1)}, false},
		"update keeps it":           {[]stream.Event{base, {Time: 1, Op: trace.OpUpdate, ID: 1, Bytes: 5}, literalRead(5000*ms, 1)}, false},
		"delete":                    {[]stream.Event{base, {Time: 1, Op: trace.OpDelete, ID: 1}, literalRead(2, 1)}, false},
		"flush":                     {[]stream.Event{base, {Time: 1, Op: trace.OpFlush}, literalRead(2, 1)}, false},
		"NX does not overwrite":     {[]stream.Event{base, {Time: 1, Op: trace.OpWrite, ID: 1, Bytes: 1, Flags: trace.FlagNX}, literalRead(5000*ms, 1)}, false},
		"XX does not create":        {[]stream.Event{{Time: 1, Op: trace.OpWrite, ID: 1, Bytes: 1, Flags: trace.FlagXX}, literalRead(2, 1)}, false},
		"key absent at the origin":  {[]stream.Event{base, {Time: 1, Op: trace.OpRead, ID: 1, Absent: true}}, false},
	} {
		s := play(Config{Policy: AllKeysLRU, Memory: model.Default()}, c.ev)
		if got := s.Stats.Hits == 1; got != c.hit || s.Stats.Hits+s.Stats.Misses != 1 {
			t.Errorf("%s: %+v", name, s.Stats)
		}
	}
}

func TestActiveExpiryReclaimsUnreadKeys(t *testing.T) {
	var ev []stream.Event
	for id := range uint32(10_000) {
		ev = append(ev, write(int64(id), id, 1000))
	}
	ev = append(ev, literalRead(3_000_000, 99_999))
	s := play(Config{Policy: NoEviction, Memory: model.Default()}, ev)
	// The cycle stops once at most 10% of a sample is stale, so a few survive.
	if s.Stats.EndKeys > 1500 || s.Stats.Expired < 8500 {
		t.Errorf("%d keys left, %d expired", s.Stats.EndKeys, s.Stats.Expired)
	}
}

func TestActiveExpiryKeepsUpWithSteadyChurn(t *testing.T) {
	// 10,000 short-lived keys per second, never read again. About 1000 are live
	// at any time; Redis keeps the stale ones near 10%, plus one cycle's worth.
	var ev []stream.Event
	for id := range uint32(100_000) {
		ev = append(ev, write(int64(id)*100, id, 100))
	}
	if s := play(Config{Policy: NoEviction, Memory: model.Default()}, ev); s.Stats.EndKeys > 3500 {
		t.Errorf("%d keys resident, want 2000 to 3000", s.Stats.EndKeys)
	}
}

func TestRefillWriteOnlyAppliesAfterAMiss(t *testing.T) {
	refill := write(10, 1, 50_000)
	refill.IsRefill = true
	hit := play(Config{Policy: AllKeysLRU, Memory: payload}, []stream.Event{write(0, 1, 5), literalRead(1, 1), refill})
	if hit.entries[1].expireAt != 5000 {
		t.Error("a refill changed a key the read had found")
	}
	miss := play(Config{Policy: AllKeysLRU, Memory: payload}, []stream.Event{literalRead(1, 1), refill})
	if !miss.Resident(1) {
		t.Error("a refill after a miss was dropped")
	}
}

func TestNoEvictionRefusesWritesWhenFull(t *testing.T) {
	var ev []stream.Event
	for id := range uint32(100) {
		ev = append(ev, write(int64(id), id, 0))
	}
	s := play(Config{Policy: NoEviction, MaxMemory: 1000, Memory: payload}, ev)
	if s.Stats.Evicted != 0 || s.Stats.EndKeys != 11 || s.Stats.Rejected != 89 {
		t.Errorf("got %+v", s.Stats)
	}
}

func TestVolatilePoliciesSpareKeysWithoutTTL(t *testing.T) {
	for _, p := range []Policy{VolatileLRU, VolatileLFU, VolatileRandom, VolatileTTL} {
		var ev []stream.Event
		for id := range uint32(200) {
			ttl := int64(0)
			if id >= 50 {
				ttl = 1_000_000 + int64(id)
			}
			ev = append(ev, write(int64(id), id, ttl))
		}
		s := play(Config{Policy: p, MaxMemory: 10_000, Memory: payload}, ev)
		for id := range uint32(50) {
			if !s.Resident(id) {
				t.Errorf("%s evicted key %d, which has no expiry", p, id)
			}
		}
		if s.Stats.Evicted == 0 {
			t.Errorf("%s evicted nothing", p)
		}
	}
}

// check verifies that the simulator's running totals match its contents.
func (s *Sim) check(t *testing.T) {
	t.Helper()
	var data int64
	keys, vol := 0, 0
	for id := range s.entries {
		en := &s.entries[id]
		if en.pos == absent {
			if en.volPos != absent {
				t.Fatalf("absent key %d has an expiry slot", id)
			}
			continue
		}
		keys++
		data += int64(en.bytes)
		if s.keys[en.pos] != int32(id) {
			t.Fatalf("key %d is not at its position", id)
		}
		if en.volPos != absent {
			vol++
			data += s.expireEntry
			if s.vol[en.volPos] != int32(id) || en.expireAt == 0 {
				t.Fatalf("expiry of key %d is inconsistent", id)
			}
		}
	}
	if keys != len(s.keys) || vol != len(s.vol) || data != s.data {
		t.Fatalf("totals: keys %d/%d, volatile %d/%d, bytes %d/%d", keys, len(s.keys), vol, len(s.vol), data, s.data)
	}
}

func TestInvariantsUnderRandomOperations(t *testing.T) {
	ops := []trace.Op{trace.OpRead, trace.OpRead, trace.OpWrite, trace.OpUpdate, trace.OpDelete, trace.OpExpire, trace.OpPersist}
	for _, p := range append(Policies, ExactLRU) {
		rng := rand.New(rand.NewPCG(9, 9))
		s := New(Config{Policy: p, MaxMemory: 60_000, Memory: model.Memory{Quantum: 16}})
		s.StartCounting()
		now := int64(0)
		for i := range 40_000 {
			now += int64(rng.IntN(20_000))
			e := stream.Event{Time: now, Op: ops[rng.IntN(len(ops))], ID: uint32(rng.IntN(2000)), Bytes: uint32(50 + rng.IntN(400)),
				Refill: rng.IntN(2) == 0, IsRefill: rng.IntN(2) == 0, Absent: rng.IntN(50) == 0}
			if rng.IntN(2) == 0 {
				e.TTL = int64(1 + rng.IntN(20_000))
			}
			if rng.IntN(10_000) == 0 {
				e.Op = trace.OpFlush
			}
			s.Apply(&e)
			if i%2000 == 0 {
				s.check(t)
			}
		}
		s.check(t)
		if p != NoEviction && s.evict() && s.used() > s.budget {
			t.Errorf("%s: over budget after evicting", p)
		}
	}
}

func BenchmarkApply(b *testing.B) {
	ev := zipfReads(200_000, 50_000, 1)
	for _, p := range []Policy{AllKeysLRU, AllKeysLFU} {
		b.Run(string(p), func(b *testing.B) {
			s := New(Config{Policy: p, MaxMemory: 1_000_000, Memory: payload})
			for i := 0; b.Loop(); i++ {
				e := ev[i%len(ev)]
				e.Time = int64(i) * 10
				s.Apply(&e)
			}
		})
	}
}

func TestWarmReads(t *testing.T) {
	warm := stream.Event{Time: 1, Op: trace.OpRead, ID: 1, Bytes: 100, Refill: true, Warm: true, WarmTTL: 5}
	doubt := stream.Event{Time: 1, Op: trace.OpRead, ID: 1, Bytes: 100, Refill: true, Doubt: true}
	for _, c := range []struct {
		name       string
		size, live int64
		filled     bool
		ev         stream.Event
		want       Stats
	}{
		{"larger than the live server", 1000, 1000, true, warm, Stats{Hits: 1}},
		{"smaller and already full", 1000, 2000, true, warm, Stats{Misses: 1}},
		{"smaller but not yet full", 1000, 2000, false, warm, Stats{Hits: 1, MaybeMisses: 1}},
		{"unlimited", 0, 2000, false, warm, Stats{Hits: 1}},
		{"missed, larger", 3000, 2000, false, doubt, Stats{Misses: 1, MaybeHits: 1}},
		{"missed, same size", 2000, 2000, false, doubt, Stats{Misses: 1}},
	} {
		s := New(Config{Policy: AllKeysLRU, Memory: payload, MaxMemory: c.size, WarmSize: c.live})
		if c.filled {
			for i := range uint32(20) {
				w := write(0, 100+i, 0)
				s.Apply(&w)
			}
		}
		s.StartCounting()
		s.Apply(&c.ev)
		got := Stats{Hits: s.Stats.Hits, Misses: s.Stats.Misses, MaybeHits: s.Stats.MaybeHits, MaybeMisses: s.Stats.MaybeMisses}
		if got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
	s := play(Config{Policy: AllKeysLRU, Memory: payload}, []stream.Event{warm, literalRead(10_000, 1)})
	if s.Stats.Hits != 1 {
		t.Errorf("a warm key outlived its time to live: %+v", s.Stats)
	}
}
