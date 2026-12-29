package stream

import (
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

func surveyed(opt Options, in ...trace.Event) []Event {
	opt.RefillWindow = second
	opt.Survey = NewSurvey(second)
	for i := range in {
		if in[i].Key == 0 {
			in[i].Key = 1
		}
		opt.Survey.Observe(&in[i])
	}
	opt.Survey.Finish()
	return annotate(opt, in...)
}

func rd(t int64) trace.Event { return trace.Event{Time: t, Op: trace.OpRead} }
func wr(t, ttl int64) trace.Event {
	return trace.Event{Time: t, Op: trace.OpWrite, ValueLen: 100, TTL: ttl}
}

func TestReadsOfKeysCachedBeforeTheTrace(t *testing.T) {
	// The bug in v0.1.0: these reads were taken for a key that does not exist.
	out := surveyed(Options{}, rd(0), rd(5*second), rd(10*second))
	if !out[0].Warm || out[1].Absent || out[2].Absent || !out[1].Refill || out[1].Bytes == 0 {
		t.Errorf("got %+v", out)
	}
}

func TestFirstMissIsNotWarm(t *testing.T) {
	out := surveyed(Options{}, rd(0), wr(5000, 0), rd(second))
	if out[0].Warm || !out[0].Doubt || !out[1].IsRefill || out[2].Absent {
		t.Errorf("got %+v", out)
	}
	if out = surveyed(Options{NoLiveEvictions: true}, rd(0), wr(5000, 0)); out[0].Doubt {
		t.Error("nothing was evicted, so the miss is certain")
	}
}

func TestProbeThatFindsNoKey(t *testing.T) {
	out := surveyed(Options{}, rd(0), trace.Event{Time: 300_000, Op: trace.OpSize}, rd(2*second), rd(3*second), wr(3*second+10, 0), rd(4*second))
	if !out[0].Absent || out[0].Warm || !out[1].Absent || out[4].Absent {
		t.Errorf("got %+v", out)
	}
	// The probe came between a miss and its refill.
	out = surveyed(Options{}, rd(0), trace.Event{Time: 300_000, Op: trace.OpSize}, wr(500_000, 0))
	if out[0].Absent || out[0].Warm {
		t.Errorf("got %+v", out)
	}
}

func TestWarmExpiry(t *testing.T) {
	probe := trace.Event{Time: second, Op: trace.OpSize, ValueLen: 300, TTL: 4000}
	out := surveyed(Options{}, rd(0), probe, rd(6*second), wr(6*second+10, 20_000))
	if out[0].WarmTTL != 5000 || out[1].TTL != 20_000 {
		t.Errorf("probed: got %+v", out)
	}
	// Without a probe the refill shows that the key had gone by then.
	out = surveyed(Options{NoLiveEvictions: true}, rd(0), rd(2*second), rd(6*second), wr(6*second+10, 20_000))
	if out[0].WarmTTL < 2000 || out[0].WarmTTL >= 6000 {
		t.Errorf("inferred: got %+v", out[0])
	}
}

func TestDeletedAndFlushedKeysAreNotWarm(t *testing.T) {
	if out := surveyed(Options{}, trace.Event{Op: trace.OpDelete}, rd(1), rd(2*second)); out[1].Warm || !out[2].Absent {
		t.Errorf("after a delete: %+v", out)
	}
	if out := surveyed(Options{}, trace.Event{Op: trace.OpFlush}, rd(1)); out[1].Warm {
		t.Errorf("after a flush: %+v", out)
	}
	if out := surveyed(Options{}, rd(0), trace.Event{Time: 10, Op: trace.OpDelete}); !out[0].Warm {
		t.Errorf("read before a delete: %+v", out)
	}
}

func TestColdStartOnlyLearnsTheSize(t *testing.T) {
	out := surveyed(Options{ColdStart: true}, rd(0), rd(5*second))
	if out[0].Warm || !out[0].Refill || out[1].Absent {
		t.Errorf("got %+v", out)
	}
}

func TestUnprobedKeysShareTheMissingRate(t *testing.T) {
	s := NewSurvey(second)
	see := func(key uint64, probed bool, size uint32) {
		e := rd(0)
		e.Key = key
		s.Observe(&e)
		if probed {
			s.Observe(&trace.Event{Time: 300_000, Key: key, Op: trace.OpSize, ValueLen: size})
		}
	}
	for i := uint64(1); i <= 10_000; i++ {
		see(trace.Mix(i), i <= 1000, uint32(i%4)*100) // a quarter are missing
	}
	s.Finish()
	gone := 0
	for i := uint64(1001); i <= 10_000; i++ {
		if f, _ := s.lookup(trace.Mix(i)); f.status == nowhere {
			gone++
		}
	}
	if gone < 2000 || gone > 2500 {
		t.Errorf("%d of 9000 taken as missing, want about 2250", gone)
	}
	if m := s.meanBytes(model.Memory{Quantum: 8}); m < 190 || m > 230 {
		t.Errorf("mean size %d", m)
	}
}

func TestExpirySoonAfterAFirstHit(t *testing.T) {
	// Forty keys show that a refill takes 2 ms. Key 1 is read twice, 400 ms
	// apart, before it is written, so its first read cannot have missed.
	var in []trace.Event
	for i := uint64(2); i < 42; i++ {
		r, w := rd(0), wr(2000, 0)
		r.Key, w.Key = i, i
		in = append(in, r, w)
	}
	in = append(in, rd(3000), rd(403_000), wr(405_000, 2000))
	out := surveyed(Options{}, in...)
	if r := out[len(out)-2]; !r.Warm {
		t.Errorf("got %+v", r)
	}
	for _, e := range out[:len(out)-2] {
		if e.Warm {
			t.Fatalf("a plain miss was taken for a hit: %+v", e)
		}
	}
}
