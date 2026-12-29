// Package stream turns a raw trace into events every simulation can share.
//
// A trace records what an application did at one cache size. At another size
// different reads would miss, so different writes would follow. The annotator
// resolves this once, ahead of the simulations: it recognises writes that were
// refills after a miss, and tells each simulation what a refill would have
// stored had its own read missed.
package stream

import (
	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// Event is an annotated operation. Bytes and TTL describe the value after the
// operation; on a read they describe the refill that a miss would cause.
type Event struct {
	Time     int64
	TTL      int64
	ID       uint32
	Bytes    uint32
	KeyLen   uint32
	ValueLen uint32
	Op       trace.Op
	Flags    trace.Flags
	Refill   bool // read: a miss is followed by a write of a known value
	IsRefill bool // write: sent only because the preceding read missed
	Cold     bool // read: first time this key appears in the trace
	// Warm marks a first read that hit a key cached before the trace began.
	// WarmTTL is what was left of its time to live.
	Warm    bool
	WarmTTL int64
	// Doubt marks a first read that missed on the traced server, which may have
	// evicted the key before the trace began. A larger cache might hold it.
	Doubt  bool
	Absent bool // read: the origin has no such key, so every cache misses
}

// Options control the interpretation of a trace.
type Options struct {
	Memory model.Memory
	// SampleRate keeps this fraction of keys. It is relative to the full key
	// space, so it must not exceed the rate the trace was captured at.
	SampleRate float64
	// RefillWindow is how soon after a read a write to the same key counts as
	// its refill, in microseconds. Zero replays the trace literally.
	RefillWindow int64
	// NoLiveEvictions states that the traced server evicted nothing. A read of
	// an unexpired key must then have hit, so a write after it is not a refill.
	NoLiveEvictions bool
	// Survey is what a first pass over the trace learned about keys that were
	// cached before it began. Without one the first read of a key is a miss.
	Survey *Survey
	// ColdStart plays the trace as if the cache had started empty, whatever the
	// traced server held.
	ColdStart bool
	// Speed divides all times and TTLs, to compress a trace.
	Speed float64
}

type keyState struct {
	expireAt int64
	lastRead int64
	ttl      int64
	bytes    uint32
	keyLen   uint32
	valueLen uint32
	id       uint32
	flags    trace.Flags
	exists   bool // present in an unlimited cache
	readHit  bool // the last read found it there
	pending  bool // a read is waiting to see if a write follows
	known    bool // the size is known
	settled  bool // whether the key exists is known, not assumed
}

// Annotator converts trace events. It is not safe for concurrent use.
type Annotator struct {
	opt  Options
	keys map[uint64]*keyState
	base int64
	any  bool
	mean uint32 // of the survey

	Reads      int64 // all reads, sampled or not
	SumBytes   int64 // for the mean size, used when a size is never observed
	SizedKeys  int64
	UnsizedOps int64 // writes whose size had to be guessed
}

// NewAnnotator returns an annotator.
func NewAnnotator(opt Options) *Annotator {
	if opt.SampleRate <= 0 || opt.SampleRate > 1 {
		opt.SampleRate = 1
	}
	if opt.Speed <= 0 {
		opt.Speed = 1
	}
	a := &Annotator{opt: opt, keys: map[uint64]*keyState{}}
	if opt.Survey != nil {
		a.mean = opt.Survey.meanBytes(opt.Memory)
	}
	return a
}

// Keys is the number of distinct keys kept so far.
func (a *Annotator) Keys() int { return len(a.keys) }

func (a *Annotator) meanBytes() uint32 {
	if a.mean > 0 {
		return a.mean
	}
	if a.SizedKeys == 0 {
		return uint32(a.opt.Memory.StringKey(16, 64, false))
	}
	return uint32(a.SumBytes / a.SizedKeys)
}

func (a *Annotator) scaleTTL(ttl int64) int64 {
	if ttl <= 0 || a.opt.Speed == 1 {
		return ttl
	}
	return max(int64(float64(ttl)/a.opt.Speed), 1)
}

func (a *Annotator) setSize(k *keyState, bytes, valueLen uint32, flags trace.Flags) {
	if !k.known {
		a.SizedKeys++
	} else {
		a.SumBytes -= int64(k.bytes)
	}
	a.SumBytes += int64(bytes)
	k.bytes, k.valueLen, k.flags, k.known = bytes, valueLen, flags&trace.FlagInt, true
}

// Annotate converts in to out. It returns false when the event is outside the
// sample or carries only metadata.
func (a *Annotator) Annotate(in *trace.Event, out *Event) bool {
	if in.Op == trace.OpRead {
		a.Reads++
	}
	if in.Op != trace.OpFlush && !trace.Sampled(in.Key, a.opt.SampleRate) {
		return false
	}
	if !a.any {
		a.base, a.any = in.Time, true
		if a.opt.Speed == 1 {
			// Redis's LRU clock ticks on whole seconds and its LFU decay on whole
			// minutes. Captured times are wall-clock times, so keep the phase.
			a.base -= in.Time % 60_000_000
		}
	}
	now := in.Time - a.base
	if a.opt.Speed != 1 {
		now = int64(float64(now) / a.opt.Speed)
	}
	*out = Event{Time: now, Op: in.Op, Flags: in.Flags}
	if in.Op == trace.OpFlush {
		for _, k := range a.keys {
			k.exists, k.pending, k.settled = false, false, true
		}
		return true
	}
	k := a.keys[in.Key]
	fresh := k == nil
	if fresh {
		k = &keyState{id: uint32(len(a.keys)), keyLen: max(in.KeyLen, 1)}
		a.keys[in.Key] = k
	}
	if k.exists && k.expireAt != 0 && now > k.expireAt {
		k.exists = false
	}
	out.ID, out.KeyLen = k.id, k.keyLen
	ttl := a.scaleTTL(in.TTL)
	window := int64(float64(a.opt.RefillWindow) / a.opt.Speed)

	settled := k.settled
	switch in.Op {
	case trace.OpRead, trace.OpWrite, trace.OpUpdate, trace.OpDelete:
		k.settled = true
	}

	switch in.Op {
	case trace.OpSize:
		if in.ValueLen == 0 {
			return false // no such key at that moment; the survey has used it
		}
		bytes := a.opt.Memory.FromReported(int(in.ValueLen))
		a.setSize(k, uint32(bytes), uint32(a.opt.Memory.ValueLenFor(int(k.keyLen), bytes)), 0)
		return false
	case trace.OpRead:
		out.Cold = fresh
		if !settled && a.firstRead(in, k, out) {
			return true
		}
		if in.ValueLen > 0 { // the trace logged a reply, so the key was there
			k.exists = k.exists || k.known
		} else if k.pending && !k.readHit {
			// The previous read missed everywhere and nothing refilled it: the
			// application is probing for a key that does not exist.
			k.exists = false
			k.readHit, k.lastRead = false, now
			out.Absent = true
			return true
		}
		if !k.known && in.ValueLen > 0 {
			// Some traces log the reply size. It reveals the value's size, though
			// not its expiry.
			a.setSize(k, uint32(a.opt.Memory.StringKey(int(k.keyLen), int(in.ValueLen), false)), in.ValueLen, 0)
			k.exists = true
		}
		k.readHit, k.lastRead, k.pending = k.exists, now, true
		if k.known && a.opt.RefillWindow > 0 {
			out.Refill = true
			out.Bytes, out.ValueLen, out.TTL = k.bytes, k.valueLen, k.ttl
			out.Flags = k.flags
			if !k.exists {
				k.exists = true // readHit still records the miss
				k.expireAt = expiry(now, k.ttl)
			}
		}
		return true
	case trace.OpWrite:
		refill := k.pending && now-k.lastRead <= window && a.opt.RefillWindow > 0 &&
			!(a.opt.NoLiveEvictions && k.readHit)
		if !refill && (in.Flags&trace.FlagNX != 0 && k.exists || in.Flags&trace.FlagXX != 0 && !k.exists) {
			// Possibly a no-op on the real server too; let each cache decide.
			break
		}
		bytes := uint32(a.opt.Memory.StringKey(int(k.keyLen), int(in.ValueLen), in.Flags&trace.FlagInt != 0))
		if refill {
			if k.known && k.bytes == bytes && k.ttl == ttl {
				// The read already told every cache to store exactly this.
				k.pending, k.exists = false, true
				k.expireAt = expiry(now, ttl)
				return false
			}
			out.IsRefill = true
			out.Flags &^= trace.FlagNX | trace.FlagXX
		}
		a.setSize(k, bytes, in.ValueLen, in.Flags)
		if ttl != trace.KeepTTL {
			k.ttl = ttl
			k.expireAt = expiry(now, ttl)
		}
		k.exists = true
	case trace.OpUpdate:
		if !k.known {
			a.UnsizedOps++
			mean := a.meanBytes()
			k.bytes, k.valueLen = mean, uint32(a.opt.Memory.ValueLenFor(int(k.keyLen), int(mean)))
		}
		if !k.exists {
			k.exists, k.expireAt, k.ttl = true, 0, 0
		}
	case trace.OpDelete:
		k.exists = false
	case trace.OpExpire:
		k.ttl = ttl
		if ttl <= 0 {
			out.Op, k.exists = trace.OpDelete, false
			break
		}
		k.expireAt = expiry(now, ttl)
	case trace.OpPersist:
		k.ttl, k.expireAt = 0, 0
	}
	k.pending = false
	if in.Op == trace.OpUpdate {
		out.Flags = k.flags
	}
	out.Bytes, out.ValueLen = k.bytes, k.valueLen
	out.TTL = ttl
	if in.Op == trace.OpWrite && !k.known {
		out.Bytes = uint32(a.opt.Memory.StringKey(int(k.keyLen), int(in.ValueLen), in.Flags&trace.FlagInt != 0))
		out.ValueLen = in.ValueLen
	}
	return true
}

// firstRead applies the survey to the first read of a key. It reports whether
// the event is complete.
func (a *Annotator) firstRead(in *trace.Event, k *keyState, out *Event) bool {
	f, ok := a.opt.Survey.lookup(in.Key)
	if !ok {
		return false
	}
	switch f.status {
	case nowhere:
		out.Absent = true
		k.exists, k.readHit, k.pending, k.lastRead = false, false, true, out.Time
		return true
	case cached:
	default:
		out.Doubt = !a.opt.NoLiveEvictions && !a.opt.ColdStart
		return false
	}
	bytes, valueLen, sized := f.size(a.opt.Memory)
	if !sized {
		bytes = a.meanBytes()
		valueLen = uint32(a.opt.Memory.ValueLenFor(int(k.keyLen), int(bytes)))
	}
	if !k.known {
		a.setSize(k, bytes, valueLen, f.flags)
	}
	if k.expireAt == 0 { // otherwise an EXPIRE in the trace has set it
		k.ttl = a.scaleTTL(f.ttl)
		if at := f.expiry(in.Key, !a.opt.NoLiveEvictions); at != 0 {
			k.expireAt = max(int64(float64(at-a.base)/a.opt.Speed), out.Time+1)
		}
	}
	if a.opt.ColdStart {
		k.expireAt = expiry(out.Time, k.ttl)
	} else {
		out.Warm = true
		if k.expireAt != 0 {
			out.WarmTTL = max((k.expireAt-out.Time)/1000, 1)
		}
	}
	k.exists = true
	return false
}

func expiry(now, ttl int64) int64 {
	if ttl <= 0 {
		return 0
	}
	return now + ttl*1000
}
