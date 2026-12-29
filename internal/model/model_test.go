package model

import (
	"testing"
	"testing/quick"
)

// The expected numbers were read off a redis-server 7.0.15 with MEMORY USAGE.
// That build uses the system jemalloc, whose quantum is 16.
func TestReportedMatchesRedis(t *testing.T) {
	m := Memory{Quantum: 16}
	for _, c := range []struct{ key, val, want int }{
		{5, 1, 64}, {5, 8, 64}, {6, 20, 80}, {6, 44, 96}, {6, 45, 112}, {6, 64, 128}, {7, 100, 168}, {7, 128, 216},
		{7, 200, 280}, {7, 500, 568}, {7, 512, 696}, {8, 1000, 1080}, {8, 4000, 4152}, {8, 5000, 5176}, {9, 20000, 20536},
	} {
		if got := m.Reported(c.key, c.val, false); got != c.want {
			t.Errorf("key %d value %d: got %d, redis says %d", c.key, c.val, got, c.want)
		}
	}
	if got := m.Reported(1, 6, true); got != 48 {
		t.Errorf("integer: got %d, redis says 48", got)
	}
}

func TestAllocSizeProperties(t *testing.T) {
	for _, q := range []int{8, 16} {
		m := Memory{Quantum: q}
		f := func(a uint32) bool {
			n := int(a%(1<<22)) + 1
			s := m.AllocSize(n)
			return s >= n && m.AllocSize(s) == s && m.AllocSize(n+1) >= s && (n < 64 || float64(s) <= 1.26*float64(n))
		}
		if err := quick.Check(f, &quick.Config{MaxCount: 20000}); err != nil {
			t.Error(q, err)
		}
	}
}

func TestValueLenForInvertsStringKey(t *testing.T) {
	m := Memory{Quantum: 16}
	for v := 0; v < 5000; v += 7 {
		want := m.StringKey(20, v, false)
		if got := m.StringKey(20, m.ValueLenFor(20, want), false); got != want {
			t.Fatalf("value %d: cost %d, inverse costs %d", v, want, got)
		}
	}
}

func TestCalibrate(t *testing.T) {
	for _, truth := range []Memory{{Quantum: 8}, {Quantum: 16, PerKey: -8}, {Quantum: 8, PerKey: 16}} {
		var obs []Observation
		for i := range 60 {
			o := Observation{KeyLen: 5 + i%30, ValueLen: i * i}
			o.Usage = truth.Reported(o.KeyLen, o.ValueLen, false)
			if i%10 == 0 {
				o.Usage += 500 // the value changed between the write and the probe
			}
			obs = append(obs, o)
		}
		q, k, ok := Calibrate(obs)
		if !ok || q != truth.Quantum || k != truth.PerKey {
			t.Errorf("truth %+v: got quantum %d correction %d", truth, q, k)
		}
	}
	if _, _, ok := Calibrate(nil); ok {
		t.Error("calibrated from nothing")
	}
}
