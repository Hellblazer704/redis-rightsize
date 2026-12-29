package report

import (
	"strings"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
)

func TestRangesAreShownOnlyWhereTheyMatter(t *testing.T) {
	r := &analyze.Result{BestHitRate: 0.72, BestHigh: 0.94, SampleRate: 1, Curves: []analyze.Curve{{Policy: sim.AllKeysLRU, Points: []analyze.Point{
		{MaxMemory: 1 << 20, HitRate: 0.5, Low: 0.499, High: 0.501},
		{MaxMemory: 2 << 20, HitRate: 0.6, Low: 0.55, High: 0.6},
		{MaxMemory: 4 << 20, HitRate: 0.7, Low: 0.7, High: 0.9},
		{MaxMemory: 8 << 20, HitRate: 0.72, Low: 0.71, High: 0.94},
	}}}}
	for name, render := range map[string]func(*strings.Builder) error{
		"text": func(b *strings.Builder) error { return Text(b, r) },
		"html": func(b *strings.Builder) error { return HTML(b, r) },
	} {
		var b strings.Builder
		if err := render(&b); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"(at least 55.00%)", "(at most 90.00%)", "(71.00% to 94.00%)", "(at most 94.00%)"} {
			if !strings.Contains(b.String(), want) {
				t.Errorf("%s lacks %q", name, want)
			}
		}
		if strings.Contains(b.String(), "49.90%") {
			t.Errorf("%s shows a range too narrow to matter", name)
		}
	}
}
