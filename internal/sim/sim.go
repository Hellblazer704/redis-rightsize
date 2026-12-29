// Package sim simulates one Redis keyspace under one maxmemory and policy.
//
// It reimplements in Go the behaviour of Redis 7.0's evict.c and expire.c:
// sampled LRU and LFU with a 16-entry eviction pool, the one-second LRU clock,
// the 8-bit logarithmic frequency counter with minute decay, lazy expiry, and
// the 10 Hz active expiry cycle that tolerates 10% stale keys. Textbook LRU is
// also available as a reference.
package sim

import (
	"container/list"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// Policy is a maxmemory-policy value.
type Policy string

const (
	NoEviction     Policy = "noeviction"
	AllKeysLRU     Policy = "allkeys-lru"
	AllKeysLFU     Policy = "allkeys-lfu"
	AllKeysRandom  Policy = "allkeys-random"
	VolatileLRU    Policy = "volatile-lru"
	VolatileLFU    Policy = "volatile-lfu"
	VolatileRandom Policy = "volatile-random"
	VolatileTTL    Policy = "volatile-ttl"
	// ExactLRU is not a Redis policy. It is textbook LRU, for comparison.
	ExactLRU Policy = "exact-lru"
)

// Policies lists every policy Redis 7.0 supports.
var Policies = []Policy{NoEviction, AllKeysLRU, AllKeysLFU, AllKeysRandom, VolatileLRU, VolatileLFU, VolatileRandom, VolatileTTL}

// ParsePolicy validates a policy name.
func ParsePolicy(s string) (Policy, error) {
	p := Policy(strings.ToLower(strings.TrimSpace(s)))
	for _, q := range append(Policies, ExactLRU) {
		if p == q {
			return p, nil
		}
	}
	return "", fmt.Errorf("unknown policy %q (want one of %v)", s, Policies)
}

// Config configures one simulated server.
type Config struct {
	Policy Policy
	// MaxMemory in bytes for the full-size server; 0 means unlimited.
	MaxMemory int64
	Memory    model.Memory
	// SampleRate is the fraction of keys the simulation sees. The byte budget
	// shrinks by the same factor.
	SampleRate float64
	// Samples is maxmemory-samples.
	Samples int
	// LFULogFactor and LFUDecayMinutes mirror the lfu-* settings.
	LFULogFactor, LFUDecayMinutes int
	// WarmSize is the memory of the traced server. A key it had cached before
	// the trace began would also be in any cache at least as large. 0 means
	// unlimited.
	WarmSize int64
	// IgnoreTTL drops all expiry, to show what a TTL-blind tool predicts.
	IgnoreTTL bool
	Seed      uint64
}

// Defaults fills in Redis's default settings.
func (c Config) Defaults() Config {
	if c.SampleRate <= 0 || c.SampleRate > 1 {
		c.SampleRate = 1
	}
	if c.Samples <= 0 {
		c.Samples = 5
	}
	if c.LFULogFactor == 0 {
		c.LFULogFactor = 10
	}
	if c.LFUDecayMinutes == 0 {
		c.LFUDecayMinutes = 1
	}
	return c
}

// Stats are the counters of one simulation.
type Stats struct {
	Hits, Misses int64
	// MaybeHits are misses that might have been hits, and MaybeMisses hits that
	// might have been misses, had the simulation known what was cached before
	// the trace began.
	MaybeHits, MaybeMisses int64
	Evicted, Expired       int64
	Rejected               int64 // writes refused with an OOM error
	PeakMemory             int64 // scaled back to the full server
	EndMemory              int64
	EndKeys                int64
}

// HitRate is hits over reads.
func (s Stats) HitRate() float64 {
	if s.Hits+s.Misses == 0 {
		return 0
	}
	return float64(s.Hits) / float64(s.Hits+s.Misses)
}

const (
	poolSize       = 16 // EVPOOL_SIZE
	lfuInitVal     = 5  // LFU_INIT_VAL
	expirePerLoop  = 20 // ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP
	acceptableStal = 10 // ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE, percent
	tickMicros     = 100_000
	maxLoadFactor  = 1.618
	absent         = int32(-1)
)

type entry struct {
	expireAt int64 // microseconds; 0 means none
	bytes    uint32
	lru      uint32 // seconds for LRU, minutes for LFU
	pos      int32  // index in keys, or absent
	volPos   int32  // index in vol, or absent
	freq     uint8
}

type candidate struct {
	idle uint64
	id   int32 // absent marks an empty slot
}

// Sim is one simulated server. It is not safe for concurrent use.
type Sim struct {
	cfg     Config
	Stats   Stats
	entries []entry
	keys    []int32 // resident keys
	vol     []int32 // resident keys with an expiry
	pool    [poolSize]candidate
	rng     *rand.Rand

	data        int64 // bytes of entries, in sampled units
	budget      int64 // sampled units; math.MaxInt64 when unlimited
	mainSlots   int64 // slots of the full-size server's tables
	expSlots    int64
	now         int64
	nextTick    int64
	started     bool
	missed      []uint64 // bitset: last read of the key missed
	counting    bool
	volatile    bool
	lfu         bool
	order       *list.List // exact LRU only, front is most recent
	elems       []*list.Element
	expireEntry int64
}

// New returns a simulation. Counting starts off; call StartCounting after the
// warm-up.
func New(cfg Config) *Sim {
	cfg = cfg.Defaults()
	s := &Sim{
		cfg:         cfg,
		rng:         rand.New(rand.NewPCG(cfg.Seed, 0x9e3779b97f4a7c15)),
		budget:      math.MaxInt64,
		mainSlots:   4,
		expSlots:    4,
		volatile:    strings.HasPrefix(string(cfg.Policy), "volatile-"),
		lfu:         strings.HasSuffix(string(cfg.Policy), "-lfu"),
		expireEntry: int64(cfg.Memory.ExpireEntry()),
	}
	if cfg.MaxMemory > 0 {
		s.budget = int64(float64(cfg.MaxMemory-cfg.Memory.Baseline) * cfg.SampleRate)
	}
	for i := range s.pool {
		s.pool[i].id = absent
	}
	if cfg.Policy == ExactLRU {
		s.order = list.New()
	}
	return s
}

// StartCounting begins counting hits and misses.
func (s *Sim) StartCounting() { s.counting = true }

// Finish records closing figures.
func (s *Sim) Finish() {
	s.Stats.EndMemory = s.scaledMemory()
	s.Stats.EndKeys = int64(float64(len(s.keys)) / s.cfg.SampleRate)
}

func (s *Sim) tables() int64 {
	if s.cfg.Memory.PayloadOnly {
		return 0
	}
	return int64(float64(model.TableBytes(s.mainSlots+s.expSlots)) * s.cfg.SampleRate)
}

func (s *Sim) used() int64 { return s.data + s.tables() }

func (s *Sim) scaledMemory() int64 {
	return int64(float64(s.used())/s.cfg.SampleRate) + s.cfg.Memory.Baseline
}

func (s *Sim) grow(id uint32) {
	for int(id) >= len(s.entries) {
		s.entries = append(s.entries, entry{pos: absent, volPos: absent})
	}
	for int(id>>6) >= len(s.missed) {
		s.missed = append(s.missed, 0)
	}
	if s.order != nil {
		for int(id) >= len(s.elems) {
			s.elems = append(s.elems, nil)
		}
	}
}

// Resident reports whether a key is stored, including expired keys that have
// not been reclaimed.
func (s *Sim) Resident(id uint32) bool {
	return int(id) < len(s.entries) && s.entries[id].pos != absent
}

// Apply processes one event.
func (s *Sim) Apply(e *stream.Event) {
	s.advance(e.Time)
	if e.Op == trace.OpFlush {
		s.flush()
		return
	}
	s.grow(e.ID)
	fits := s.evict()
	id := int32(e.ID)
	live := s.lookup(id)
	switch e.Op {
	case trace.OpRead:
		word, bit := e.ID>>6, uint64(1)<<(e.ID&63)
		if live && e.Absent {
			s.remove(id)
			live = false
		}
		if !live && e.Warm && s.heldBefore() {
			if fits = s.evict(); fits {
				s.store(id, e.Bytes, e.WarmTTL, true)
				live = true
				if s.counting && !s.outgrows() {
					s.Stats.MaybeMisses++
				}
			}
		}
		if live {
			s.missed[word] &^= bit
			s.touch(id)
			if s.counting {
				s.Stats.Hits++
			}
			return
		}
		s.missed[word] |= bit
		if s.counting {
			s.Stats.Misses++
			if e.Doubt && (s.cfg.WarmSize == 0 || s.cfg.MaxMemory == 0 || s.cfg.MaxMemory > s.cfg.WarmSize) && !s.full() {
				s.Stats.MaybeHits++
			}
		}
		if e.Refill {
			s.store(id, e.Bytes, e.TTL, s.evict())
		}
	case trace.OpWrite:
		if e.IsRefill {
			// The application wrote this only because its own read missed. Where
			// this cache hit, the write would never have been sent.
			word, bit := e.ID>>6, uint64(1)<<(e.ID&63)
			if s.missed[word]&bit == 0 {
				return
			}
			s.missed[word] &^= bit
		}
		if e.Flags&trace.FlagNX != 0 && live || e.Flags&trace.FlagXX != 0 && !live {
			return
		}
		if live {
			s.touch(id)
		}
		s.store(id, e.Bytes, e.TTL, fits)
	case trace.OpUpdate:
		if live {
			s.touch(id)
		}
		s.store(id, e.Bytes, trace.KeepTTL, fits)
	case trace.OpDelete:
		if live {
			s.remove(id)
		}
	case trace.OpExpire:
		if live {
			s.touch(id)
			s.setExpiry(id, e.TTL)
		}
	case trace.OpPersist:
		if live {
			s.touch(id)
			s.setExpiry(id, 0)
		}
	}
}

// heldBefore reports whether this cache would have held a key that the traced
// server had cached before the trace began. That server's own size settles it
// for larger caches. A smaller cache is full of keys used since the trace
// began once it has evicted one, so any other key would have gone before them.
// Until then there is no telling, and the key gets the benefit of the doubt.
func (s *Sim) heldBefore() bool {
	return s.outgrows() || !s.full()
}

// outgrows reports whether this cache is at least as large as the traced one.
func (s *Sim) outgrows() bool {
	return s.cfg.MaxMemory == 0 || s.cfg.WarmSize > 0 && s.cfg.MaxMemory >= s.cfg.WarmSize
}

// full reports whether the cache has ever run out of room.
func (s *Sim) full() bool { return s.Stats.Evicted > 0 || s.Stats.Rejected > 0 }

// lookup applies lazy expiry and reports whether the key is live.
func (s *Sim) lookup(id int32) bool {
	en := &s.entries[id]
	if en.pos == absent {
		return false
	}
	if en.expireAt != 0 && s.now/1000 > en.expireAt/1000 {
		s.remove(id)
		s.Stats.Expired++
		return false
	}
	return true
}

func (s *Sim) touch(id int32) {
	en := &s.entries[id]
	switch {
	case s.order != nil:
		s.order.MoveToFront(s.elems[id])
	case s.lfu:
		en.freq = s.logIncr(s.decayed(en))
		en.lru = uint32(s.now / 60_000_000)
	default:
		en.lru = uint32(s.now / 1_000_000)
	}
}

func (s *Sim) decayed(en *entry) uint8 {
	periods := (uint32(s.now/60_000_000) - en.lru) / uint32(s.cfg.LFUDecayMinutes)
	if periods > uint32(en.freq) {
		return 0
	}
	return en.freq - uint8(periods)
}

func (s *Sim) logIncr(c uint8) uint8 {
	if c == 255 {
		return c
	}
	base := max(int(c)-lfuInitVal, 0)
	if s.rng.Float64() < 1/float64(base*s.cfg.LFULogFactor+1) {
		c++
	}
	return c
}

func (s *Sim) store(id int32, bytes uint32, ttl int64, fits bool) {
	if !fits {
		s.Stats.Rejected++
		return
	}
	en := &s.entries[id]
	if en.pos == absent {
		s.growTable(&s.mainSlots, len(s.keys))
		en.pos = int32(len(s.keys))
		s.keys = append(s.keys, id)
		en.bytes = 0
		if s.order != nil {
			s.elems[id] = s.order.PushFront(id)
		} else if s.lfu {
			en.freq, en.lru = lfuInitVal, uint32(s.now/60_000_000)
		} else {
			en.lru = uint32(s.now / 1_000_000)
		}
	}
	s.data += int64(bytes) - int64(en.bytes)
	en.bytes = bytes
	if ttl != trace.KeepTTL {
		s.setExpiry(id, ttl)
	}
	if s.counting || s.cfg.MaxMemory == 0 {
		s.Stats.PeakMemory = max(s.Stats.PeakMemory, s.scaledMemory())
	}
}

func (s *Sim) setExpiry(id int32, ttl int64) {
	en := &s.entries[id]
	if s.cfg.IgnoreTTL {
		ttl = 0
	}
	if ttl <= 0 {
		if en.volPos != absent {
			s.dropVolatile(en)
		}
		en.expireAt = 0
		return
	}
	if en.volPos == absent {
		s.growTable(&s.expSlots, len(s.vol))
		en.volPos = int32(len(s.vol))
		s.vol = append(s.vol, id)
		s.data += s.expireEntry
	}
	en.expireAt = s.now + ttl*1000
}

func (s *Sim) dropVolatile(en *entry) {
	last := s.vol[len(s.vol)-1]
	s.vol[en.volPos] = last
	s.entries[last].volPos = en.volPos
	s.vol = s.vol[:len(s.vol)-1]
	en.volPos = absent
	s.data -= s.expireEntry
}

func (s *Sim) remove(id int32) {
	en := &s.entries[id]
	if en.volPos != absent {
		s.dropVolatile(en)
	}
	last := s.keys[len(s.keys)-1]
	s.keys[en.pos] = last
	s.entries[last].pos = en.pos
	s.keys = s.keys[:len(s.keys)-1]
	en.pos = absent
	en.expireAt = 0
	s.data -= int64(en.bytes)
	if s.order != nil {
		s.order.Remove(s.elems[id])
		s.elems[id] = nil
	}
}

func (s *Sim) flush() {
	for len(s.keys) > 0 {
		s.remove(s.keys[len(s.keys)-1])
	}
	s.mainSlots, s.expSlots = 4, 4
}

// growTable doubles a table at load factor 1, unless that would pass maxmemory,
// in which case Redis lets the chains lengthen to 1.618 first.
func (s *Sim) growTable(slots *int64, n int) {
	full := int64(float64(n) / s.cfg.SampleRate)
	for full >= *slots {
		next := *slots * 2
		more := int64(float64(model.TableBytes(next)) * s.cfg.SampleRate)
		if float64(full)/float64(*slots) <= maxLoadFactor && s.budget != math.MaxInt64 && s.used()+more > s.budget {
			return
		}
		*slots = next
	}
}

func (s *Sim) shrinkTable(slots *int64, n int) {
	full := int64(float64(n) / s.cfg.SampleRate)
	if *slots > 4 && full*100 / *slots < 10 {
		*slots = 4
		for *slots < full {
			*slots *= 2
		}
	}
}

// advance runs the 100 ms cron ticks that fall before t.
func (s *Sim) advance(t int64) {
	if !s.started {
		s.started = true
		s.nextTick = t + tickMicros
	}
	for s.nextTick <= t {
		s.now = s.nextTick
		if len(s.vol) == 0 {
			// Nothing can expire until the next event, so skip the idle ticks.
			s.shrinkTable(&s.mainSlots, len(s.keys))
			s.shrinkTable(&s.expSlots, 0)
			s.nextTick += (t-s.nextTick)/tickMicros*tickMicros + tickMicros
			break
		}
		s.expireCycle()
		s.shrinkTable(&s.mainSlots, len(s.keys))
		s.shrinkTable(&s.expSlots, len(s.vol))
		s.nextTick += tickMicros
	}
	s.now = t
}

// expireCycle is activeExpireCycle: check 20 keys, and go again while more than
// 10% of them had expired. Redis walks its hash table, whose order has nothing
// to do with age. The vol slice is roughly in order of age, so walking that
// instead would meet runs of fresh keys and stop early; pick at random.
func (s *Sim) expireCycle() {
	for len(s.vol) > 0 {
		n := min(expirePerLoop, len(s.vol))
		expired := 0
		for i := 0; i < n && len(s.vol) > 0; i++ {
			id := s.vol[s.rng.IntN(len(s.vol))]
			if s.now/1000 > s.entries[id].expireAt/1000 {
				s.remove(id)
				s.Stats.Expired++
				expired++
			}
		}
		if expired*100/n <= acceptableStal {
			return
		}
	}
}

// evict frees memory until the server is back under its limit, as Redis does
// before every command. It reports whether the server ended up within it.
func (s *Sim) evict() bool {
	for s.used() > s.budget {
		id := s.pick()
		if id == absent {
			return false
		}
		s.remove(id)
		s.Stats.Evicted++
	}
	return true
}

func (s *Sim) pick() int32 {
	from := s.keys
	if s.volatile {
		from = s.vol
	}
	if s.cfg.Policy == NoEviction || len(from) == 0 {
		return absent
	}
	switch s.cfg.Policy {
	case ExactLRU:
		return s.order.Back().Value.(int32)
	case AllKeysRandom, VolatileRandom:
		return from[s.rng.IntN(len(from))]
	}
	for {
		s.populate(from)
		for k := poolSize - 1; k >= 0; k-- {
			id := s.pool[k].id
			if id == absent {
				continue
			}
			s.pool[k] = candidate{id: absent}
			// A pooled key may have been deleted since; Redis calls it a ghost.
			en := &s.entries[id]
			if en.pos != absent && (!s.volatile || en.volPos != absent) {
				return id
			}
		}
	}
}

// populate is evictionPoolPopulate. The pool is sorted by ascending idle score
// and filled from the left.
func (s *Sim) populate(from []int32) {
	for range min(s.cfg.Samples, len(from)) {
		id := from[s.rng.IntN(len(from))]
		en := &s.entries[id]
		var idle uint64
		switch {
		case s.lfu:
			idle = 255 - uint64(s.decayed(en))
		case s.cfg.Policy == VolatileTTL:
			idle = math.MaxUint64 - uint64(en.expireAt/1000)
		default:
			idle = uint64(uint32(s.now/1_000_000) - en.lru)
		}
		k := 0
		for k < poolSize && s.pool[k].id != absent && s.pool[k].idle < idle {
			k++
		}
		full := s.pool[poolSize-1].id != absent
		switch {
		case k == 0 && full:
			continue
		case k < poolSize && s.pool[k].id == absent:
		case !full:
			copy(s.pool[k+1:], s.pool[k:poolSize-1])
		default:
			k--
			copy(s.pool[:k], s.pool[1:k+1])
		}
		s.pool[k] = candidate{idle: idle, id: id}
	}
}
