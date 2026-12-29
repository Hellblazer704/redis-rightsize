package validate

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/redistest"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
	"github.com/Hellblazer704/redis-rightsize/internal/workload"
)

// TestPredictionsMatchRedis is the product's claim in miniature: a short
// workload with scans and expiry, on a real server, under several policies.
func TestPredictionsMatchRedis(t *testing.T) {
	bin := redistest.Binary(t)
	path := filepath.Join(t.TempDir(), "t.csv")
	w, err := trace.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	spec := workload.Spec{Name: "test", Requests: 60_000, Keys: 15_000, Alpha: 0.9, Rate: 20_000, ScanEvery: 20_000, ScanLen: 4_000,
		TTLs: []int64{500, 1500, 60_000}, WriteFraction: 0.05, MeanValue: 200, Seed: 5}
	if err := workload.Generate(spec, w.Write); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	policies := []sim.Policy{sim.AllKeysLRU, sim.AllKeysLFU, sim.VolatileTTL, sim.NoEviction}
	res, err := Run(context.Background(), analyze.File(path), Options{
		Binary: bin, Parallel: 2, Ablate: true,
		Analyze: analyze.Options{Policies: policies, Points: 2, Warmup: 0.2, RefillWindow: 1_000_000, Seed: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res.Rows {
		t.Logf("%-12s %8d  predicted %.4f measured %.4f", r.Policy, r.MaxMemory, r.Predicted, r.Measured)
		if r.Error > 0.03 || r.Error < -0.03 {
			t.Errorf("%s at %d bytes: predicted %.4f, measured %.4f", r.Policy, r.MaxMemory, r.Predicted, r.Measured)
		}
	}
	if len(res.Rows) != 8 || len(res.AblationMAE) != 3 {
		t.Errorf("%d rows, ablations %v", len(res.Rows), res.AblationMAE)
	}
}
