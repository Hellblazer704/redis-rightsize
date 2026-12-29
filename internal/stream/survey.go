package stream

import (
	"slices"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// status says what the traced server held when a key was first read.
type status uint8

const (
	untouched status = iota
	waiting          // read, and a refill may still follow
	missed           // not cached, or already changed by the trace itself
	cached           // cached before the trace began
	nowhere          // neither cached nor refilled: the origin has no such key
)

// fact is what the whole trace reveals about a key at its first read.
type fact struct {
	firstRead, lastRead int64
	lastHit             int64 // the read before lastRead
	delay               int64 // from the first read to a write that may be its refill
	reads               int32
	expireAt            int64 // trace clock; 0 when unknown or none
	ttl                 int64
	usage               uint32 // from MEMORY USAGE
	valueLen            uint32
	keyLen              uint32
	flags               trace.Flags
	status              status
	sized, usageKnown   bool
	written             bool // the trace has changed the value or expiry
	reread              bool // read more than once before its first write
	probedNil           bool
	probed              bool
}

// Survey reads a trace ahead of the annotator. A recording usually starts on a
// server that has been running for a while, so the first read of a key may hit
// something the trace never saw written. Whether it did shows only later: a
// miss is followed by a refill, a hit is not.
type Survey struct {
	window  int64
	keys    map[uint64]*fact
	flushed bool
	absent  float64 // share of unwritten keys that do not exist
}

// NewSurvey returns an empty survey. The window is the refill window.
func NewSurvey(window int64) *Survey {
	return &Survey{window: window, keys: map[uint64]*fact{}}
}

// Len is the number of keys held.
func (s *Survey) Len() int { return len(s.keys) }

// Thin drops keys outside a smaller sample.
func (s *Survey) Thin(rate float64) {
	for k := range s.keys {
		if !trace.Sampled(k, rate) {
			delete(s.keys, k)
		}
	}
}

// Observe takes the next event of the trace.
func (s *Survey) Observe(e *trace.Event) {
	if e.Op == trace.OpFlush {
		s.flushed = true
		for _, f := range s.keys {
			s.settle(f, e.Time, false)
			f.written = true
		}
		return
	}
	f := s.keys[e.Key]
	if f == nil {
		f = &fact{keyLen: max(e.KeyLen, 1)}
		if s.flushed {
			f.status, f.written = missed, true
		}
		s.keys[e.Key] = f
	}
	switch e.Op {
	case trace.OpRead:
		if f.status == untouched {
			f.status, f.firstRead = waiting, e.Time
		}
		if f.status == waiting && e.ValueLen > 0 {
			f.status = cached // the trace logged the reply
		}
		if e.ValueLen > 0 && !f.sized {
			f.sized, f.valueLen = true, e.ValueLen
		}
		f.lastHit, f.lastRead = f.lastRead, e.Time
		f.reads++
	case trace.OpSize:
		if e.ValueLen == 0 {
			f.probedNil = f.probedNil || !f.written
			return
		}
		if !f.written {
			f.probed = true
			if f.status == waiting {
				f.status = cached // it was there, and nothing has written it since
			}
			if e.TTL > 0 {
				f.expireAt = e.Time + e.TTL*1000
				f.ttl = e.TTL // at least this
			}
		}
		if !f.sized && !f.usageKnown {
			f.usageKnown, f.usage = true, e.ValueLen
		}
	case trace.OpWrite:
		s.settle(f, e.Time, true)
		if !f.sized {
			f.sized, f.valueLen, f.flags = true, e.ValueLen, e.Flags&trace.FlagInt
		}
		if f.written {
			return
		}
		f.written, f.reread = true, f.reads > 1
		if e.TTL <= 0 {
			return
		}
		f.ttl = e.TTL
		if f.status != nowhere && !f.probed && f.reads > 0 && e.Time-f.lastRead <= s.window {
			// Hits until lastRead, then a refill: the key expired or was evicted in
			// between. The annotator decides which.
			f.expireAt = f.lastRead - 2000 // expiry works in whole milliseconds
		}
	case trace.OpUpdate:
		s.settle(f, e.Time, true)
		f.written = true
	case trace.OpDelete, trace.OpExpire, trace.OpPersist:
		if f.status == untouched && e.Op != trace.OpDelete {
			return
		}
		s.settle(f, e.Time, false)
		f.written = true
	}
}

// settle decides what the first read of a key found.
func (s *Survey) settle(f *fact, now int64, stores bool) {
	switch {
	case f.status == untouched:
		f.status = missed
	case f.status != waiting:
	case stores && now-f.firstRead <= s.window:
		f.status, f.delay = missed, max(now-f.firstRead, 1)
	case f.probedNil:
		f.status = nowhere
	default:
		f.status = cached
	}
}

// Finish closes the survey.
func (s *Survey) Finish() {
	usual := s.refillTime()
	var here, gone float64
	for _, f := range s.keys {
		if f.status == missed && f.reread && f.delay > usual {
			// Too long for a refill, and there were reads in between: they hit until
			// the key ran out within the window.
			f.status = cached
		}
		if f.status == waiting {
			s.settle(f, 0, false)
		}
		if !f.written {
			if f.status == nowhere {
				gone++
			} else if f.probed {
				here++
			}
		}
	}
	if gone > 0 {
		s.absent = gone / (gone + here)
	}
}

// refillTime is the longest that a refill plausibly takes: ten times the
// median, among keys that nothing else read in the meantime.
func (s *Survey) refillTime() int64 {
	var d []int64
	for _, f := range s.keys {
		if f.status == missed && f.delay > 0 && !f.reread {
			d = append(d, f.delay)
		}
	}
	if len(d) < 20 {
		return s.window
	}
	slices.Sort(d)
	return min(max(10*d[len(d)/2], 1000), s.window)
}

// lookup returns what is certain or likely about a key at its first read.
func (s *Survey) lookup(key uint64) (fact, bool) {
	if s == nil || s.keys[key] == nil {
		return fact{}, false
	}
	f := *s.keys[key]
	if f.status == cached && !f.written && !f.probed && !f.sized && chance(key, 1) < s.absent {
		// Only reads, and no answer about it: assume the same share of missing
		// keys as among those that were checked.
		f.status = nowhere
	}
	return f, true
}

// chance is a fixed number in [0, 1) for each key and salt.
func chance(key, salt uint64) float64 {
	return float64(trace.Mix(key^salt*0x9e3779b97f4a7c15)>>11) / (1 << 53)
}

// expiry is when a key that was cached before the trace began runs out, or 0.
// evictions says whether the traced server may have evicted keys.
func (f *fact) expiry(key uint64, evictions bool) int64 {
	if f.expireAt == 0 || f.probed || !evictions {
		return f.expireAt
	}
	// Expired or evicted? Nothing says, so spread the expiry evenly over the
	// time the key can have had left at its last hit.
	left := max(f.ttl*1000-(f.lastHit-f.firstRead), 0)
	return f.lastHit + int64(chance(key, 2)*float64(left))
}

func (f *fact) size(m model.Memory) (bytes, valueLen uint32, ok bool) {
	switch {
	case f.sized:
		return uint32(m.StringKey(int(f.keyLen), int(f.valueLen), f.flags != 0)), f.valueLen, true
	case f.usageKnown:
		b := m.FromReported(int(f.usage))
		return uint32(b), uint32(m.ValueLenFor(int(f.keyLen), b)), true
	}
	return 0, 0, false
}

// meanBytes is the mean size of the keys whose size is known.
func (s *Survey) meanBytes(m model.Memory) uint32 {
	var sum, n int64
	for _, f := range s.keys {
		if b, _, ok := f.size(m); ok {
			sum += int64(b)
			n++
		}
	}
	if n == 0 {
		return uint32(m.StringKey(16, 64, false))
	}
	return uint32(sum / n)
}
