package replay_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/redistest"
	"github.com/Hellblazer704/redis-rightsize/internal/replay"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// TestMemoryModelMatchesUsedMemory fills a real server and the simulator with
// the same keys and compares used_memory.
func TestMemoryModelMatchesUsedMemory(t *testing.T) {
	s := redistest.Start(t)
	c := redistest.Dial(t, s)
	mem, err := replay.Calibrate(c)
	if err != nil {
		t.Fatal(err)
	}
	m := sim.New(sim.Config{Policy: sim.NoEviction, Memory: mem})
	rng := rand.New(rand.NewPCG(1, 1))
	const n = 40_000
	for i := range n {
		key := fmt.Sprintf("%0*d", 6+rng.IntN(60), i)
		val := strings.Repeat("x", rng.IntN(1500))
		args := []string{"SET", key, val}
		ttl := int64(0)
		if i%3 == 0 {
			ttl = 1_000_000
			args = append(args, "PX", "1000000")
		}
		c.Send(args...)
		if i%100 == 99 {
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}
			for range 100 {
				if _, err := c.Receive(); err != nil {
					t.Fatal(err)
				}
			}
		}
		m.Apply(&stream.Event{Op: trace.OpWrite, ID: uint32(i), Bytes: uint32(mem.StringKey(len(key), len(val), false)), TTL: ttl})
	}
	m.Finish()
	info, err := c.Info("memory")
	if err != nil {
		t.Fatal(err)
	}
	used, _ := strconv.ParseFloat(info["used_memory"], 64)
	if diff := float64(m.Stats.EndMemory)/used - 1; math.Abs(diff) > 0.02 {
		t.Errorf("model says %d bytes, redis says %.0f (%+.1f%%)", m.Stats.EndMemory, used, diff*100)
	} else {
		t.Logf("model %+.2f%% from used_memory of %.0f", diff*100, used)
	}
}
