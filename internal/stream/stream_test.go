package stream

import (
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

const second = 1_000_000

func annotate(opt Options, in ...trace.Event) []Event {
	opt.Memory = model.Memory{Quantum: 8}
	a := NewAnnotator(opt)
	var out []Event
	for i := range in {
		var e Event
		if in[i].Key == 0 {
			in[i].Key = 1
		}
		if a.Annotate(&in[i], &e) {
			out = append(out, e)
		}
	}
	return out
}

var window = Options{RefillWindow: second}

func TestFirstRefillIsRecognised(t *testing.T) {
	out := annotate(window,
		trace.Event{Time: 0, Op: trace.OpRead},
		trace.Event{Time: 10, Op: trace.OpWrite, ValueLen: 100, TTL: 5000},
		trace.Event{Time: 20, Op: trace.OpRead})
	if len(out) != 3 || !out[0].Cold || out[0].Refill || !out[1].IsRefill {
		t.Fatalf("got %+v", out)
	}
	if r := out[2]; !r.Refill || r.TTL != 5000 || r.Bytes != out[1].Bytes || r.Cold {
		t.Errorf("later read does not know what a refill would store: %+v", r)
	}
}

func TestWriteOutsideWindowIsNotARefill(t *testing.T) {
	out := annotate(window,
		trace.Event{Time: 0, Op: trace.OpRead},
		trace.Event{Time: 2 * second, Op: trace.OpWrite, ValueLen: 1})
	if out[1].IsRefill {
		t.Error("a write two seconds later was taken as a refill")
	}
}

func TestIdenticalRefillIsFoldedIntoItsRead(t *testing.T) {
	w := trace.Event{Op: trace.OpWrite, ValueLen: 100, TTL: 1000}
	first, again := w, w
	first.Time, again.Time = 1, 5*second+1
	out := annotate(window, first, trace.Event{Time: 5 * second, Op: trace.OpRead}, again, trace.Event{Time: 5*second + 2, Op: trace.OpRead})
	if len(out) != 3 || out[2].Op != trace.OpRead || out[2].Absent {
		t.Errorf("got %+v", out)
	}
}

func TestReadModifyWriteWithoutEvictions(t *testing.T) {
	in := []trace.Event{
		{Time: 0, Op: trace.OpWrite, ValueLen: 10},
		{Time: 10, Op: trace.OpRead},
		{Time: 20, Op: trace.OpWrite, ValueLen: 500},
	}
	if out := annotate(window, in...); !out[2].IsRefill {
		t.Error("with evictions possible, the write should count as a refill")
	}
	opt := window
	opt.NoLiveEvictions = true
	if out := annotate(opt, in...); out[2].IsRefill {
		t.Error("the key was certainly present, so the write was an update")
	}
}

func TestProbesForMissingKeysNeverHit(t *testing.T) {
	out := annotate(window,
		trace.Event{Time: 0, Op: trace.OpWrite, ValueLen: 10},
		trace.Event{Time: 1, Op: trace.OpDelete},
		trace.Event{Time: 2, Op: trace.OpRead},
		trace.Event{Time: 3, Op: trace.OpRead},
		trace.Event{Time: 4, Op: trace.OpRead})
	if out[2].Absent || !out[3].Absent || !out[4].Absent {
		t.Errorf("got %+v", out)
	}
}

func TestLiteralModeNeverRefills(t *testing.T) {
	out := annotate(Options{},
		trace.Event{Time: 0, Op: trace.OpWrite, ValueLen: 10},
		trace.Event{Time: 1, Op: trace.OpRead},
		trace.Event{Time: 2, Op: trace.OpWrite, ValueLen: 11})
	if out[1].Refill || out[2].IsRefill {
		t.Errorf("got %+v", out)
	}
}

func TestSpeedScalesTimeAndTTL(t *testing.T) {
	out := annotate(Options{Speed: 10},
		trace.Event{Time: 100, Op: trace.OpWrite, ValueLen: 1, TTL: 1000},
		trace.Event{Time: 100 + 10*second, Op: trace.OpWrite, ValueLen: 1, TTL: 5})
	if out[0].Time != 0 || out[0].TTL != 100 || out[1].Time != second || out[1].TTL != 1 {
		t.Errorf("got %+v", out)
	}
}

func TestSizesComeFromProbesAndReplies(t *testing.T) {
	out := annotate(window,
		trace.Event{Time: 0, Op: trace.OpSize, ValueLen: 4096, KeyLen: 10},
		trace.Event{Time: 1, Op: trace.OpRead, KeyLen: 10},
		trace.Event{Time: 2, Op: trace.OpRead, Key: 2, KeyLen: 10, ValueLen: 300})
	if out[0].Bytes != 4096 || !out[0].Refill {
		t.Errorf("probe ignored: %+v", out[0])
	}
	if !out[1].Refill || out[1].Bytes < 300 {
		t.Errorf("reply size ignored: %+v", out[1])
	}
}

func TestExpireInThePastDeletes(t *testing.T) {
	out := annotate(window, trace.Event{Op: trace.OpWrite, ValueLen: 1}, trace.Event{Op: trace.OpExpire})
	if out[1].Op != trace.OpDelete {
		t.Errorf("got %+v", out[1])
	}
}
