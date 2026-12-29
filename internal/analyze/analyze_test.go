package analyze

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
	"github.com/Hellblazer704/redis-rightsize/internal/workload"
)

func generate(t *testing.T, s workload.Spec) Source {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.csv")
	w, err := trace.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := workload.Generate(s, w.Write); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return File(path)
}

var spec = workload.Spec{Name: "t", Requests: 300_000, Keys: 60_000, Alpha: 0.8, Rate: 10_000, TTLs: []int64{5_000, 0}, WriteFraction: 0.02, MeanValue: 200, Seed: 11}

func run(t *testing.T, src Source, o Options) *Result {
	t.Helper()
	o.RefillWindow, o.Warmup, o.Seed = 1_000_000, 0.2, 1
	if o.Points == 0 {
		o.Points = 6
	}
	r, err := Run(src, o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestSampledPredictionIsCloseToFull(t *testing.T) {
	src := generate(t, spec)
	full := run(t, src, Options{})
	var sizes []int64
	for _, p := range full.Curves[0].Points {
		sizes = append(sizes, p.MaxMemory)
	}
	small := run(t, src, Options{MaxKeys: 10_000, Sizes: sizes})
	if small.SampleRate != 0.125 || small.SampledKeys > 10_000 {
		t.Fatalf("rate %v, %d keys", small.SampleRate, small.SampledKeys)
	}
	if d := math.Abs(float64(small.Keys)/float64(full.Keys) - 1); d > 0.05 {
		t.Errorf("estimated %d keys of %d", small.Keys, full.Keys)
	}
	for i, c := range full.Curves {
		for j, p := range c.Points {
			if d := math.Abs(p.HitRate - small.Curves[i].Points[j].HitRate); d > 0.03 {
				t.Errorf("%s at %d: %.4f in full, %.4f sampled", c.Policy, p.MaxMemory, p.HitRate, small.Curves[i].Points[j].HitRate)
			}
		}
	}
}

// TestRecordingOfAWarmServer cuts the first half off a trace, as a recording of
// a server already in use does. The rest must give the hit rates of the whole.
func TestRecordingOfAWarmServer(t *testing.T) {
	var all []trace.Event
	if err := workload.Generate(spec, func(e *trace.Event) error { all = append(all, *e); return nil }); err != nil {
		t.Fatal(err)
	}
	save := func(ev []trace.Event) Source {
		path := filepath.Join(t.TempDir(), "t.csv")
		w, err := trace.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := range ev {
			if err := w.Write(&ev[i]); err != nil {
				t.Fatal(err)
			}
		}
		// Generated traces are those of a server that never evicts.
		if err := w.Meta(trace.Meta{"live_evicted_keys": "0", "live_maxmemory": "0", "live_used_memory": "60000000"}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return File(path)
	}
	const warmup = 0.3 // of the second half
	half := len(all) / 2
	from := half + int(warmup*float64(len(all)-half))
	o := Options{Sizes: []int64{2 << 20, 6 << 20, 12 << 20, 80 << 20}, RefillWindow: 1_000_000, Seed: 1}
	o.Warmup = float64(from) / float64(len(all))
	whole, err := Run(save(all), o)
	if err != nil {
		t.Fatal(err)
	}
	o.Warmup = warmup
	cut, err := Run(save(all[half:]), o)
	if err != nil {
		t.Fatal(err)
	}
	if cut.WarmReads < 0.02 {
		t.Fatalf("only %.4f of reads hit older keys; this tests nothing", cut.WarmReads)
	}
	for i, c := range whole.Curves {
		for j, p := range c.Points {
			q := cut.Curves[i].Points[j]
			t.Logf("%s %d: whole %.4f, cut %.4f (%.4f to %.4f)", c.Policy, p.MaxMemory, p.HitRate, q.HitRate, q.Low, q.High)
			tolerance := 0.015
			if c.Policy == sim.AllKeysLFU {
				tolerance = 0.03 // access counts from before the cut are lost
			}
			if math.Abs(p.HitRate-q.HitRate) > tolerance {
				t.Errorf("%s at %d: %.4f from the whole trace, %.4f from its second half", c.Policy, p.MaxMemory, p.HitRate, q.HitRate)
			}
		}
	}
	o.ColdStart = true
	cold, err := Run(save(all[half:]), o)
	if err != nil {
		t.Fatal(err)
	}
	if last := len(o.Sizes) - 1; cold.Curves[0].Points[last].HitRate > cut.Curves[0].Points[last].HitRate-0.02 {
		t.Error("starting from an empty cache should cost hits")
	}
}

func TestCurveShapeAndRecommendation(t *testing.T) {
	r := run(t, generate(t, spec), Options{Points: 12, Target: 0.4, Policies: []sim.Policy{sim.AllKeysLRU}})
	c := r.Curves[0]
	for i := 1; i < len(c.Points); i++ {
		if c.Points[i].HitRate < c.Points[i-1].HitRate-0.01 {
			t.Errorf("more memory made it worse: %+v", c.Points)
		}
	}
	last := c.Points[len(c.Points)-1]
	if math.Abs(last.HitRate-r.BestHitRate) > 0.002 || last.Evicted != 0 {
		t.Errorf("a cache larger than the footprint should match unlimited: %+v, best %.4f", last, r.BestHitRate)
	}
	if c.Recommended == nil || c.Recommended.HitRate < 0.4 {
		t.Fatalf("recommended %+v", c.Recommended)
	}
	if r.NoTTLFootprint <= r.Footprint {
		t.Errorf("expiry saved nothing: %d against %d", r.Footprint, r.NoTTLFootprint)
	}
}

func TestDeterministicAcrossParallelism(t *testing.T) {
	src := generate(t, workload.Spec{Name: "t", Requests: 30_000, Keys: 5000, Alpha: 0.9, Rate: 10_000, MeanValue: 100})
	a, b := run(t, src, Options{Parallel: 1}), run(t, src, Options{Parallel: 7})
	for i := range a.Curves {
		for j := range a.Curves[i].Points {
			if a.Curves[i].Points[j] != b.Curves[i].Points[j] {
				t.Fatalf("%+v differs from %+v", a.Curves[i].Points[j], b.Curves[i].Points[j])
			}
		}
	}
}

func TestUselessTraces(t *testing.T) {
	for name, body := range map[string]string{"empty": "", "no reads": "1,write,k,1,1,0\n", "broken": "1,read,k\nnonsense\n"} {
		path := filepath.Join(t.TempDir(), "t")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Run(File(path), Options{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
