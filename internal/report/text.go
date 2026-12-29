// Package report renders results as text and HTML.
package report

import (
	"bufio"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/validate"
)

// Bytes formats a size with binary units.
func Bytes(n int64) string {
	v, u := float64(n), "B"
	for _, next := range []string{"KB", "MB", "GB", "TB"} {
		if v < 1024 {
			break
		}
		v, u = v/1024, next
	}
	if u == "B" {
		return fmt.Sprintf("%d B", n)
	}
	if v >= 100 {
		return fmt.Sprintf("%.0f %s", v, u)
	}
	return fmt.Sprintf("%.1f %s", v, u)
}

func pct(v float64) string { return fmt.Sprintf("%.2f%%", v*100) }

// doubt describes how far off a point could be because of what was cached
// before the recording, or nothing if that is below half a point.
func doubt(p *analyze.Point) string {
	low, high := p.HitRate-p.Low >= 0.005, p.High-p.HitRate >= 0.005
	switch {
	case low && high:
		return pct(p.Low) + " to " + pct(p.High)
	case low:
		return "at least " + pct(p.Low)
	case high:
		return "at most " + pct(p.High)
	}
	return ""
}

const barWidth = 40

// Text writes an analysis for a terminal.
func Text(out io.Writer, r *analyze.Result) error {
	w := bufio.NewWriter(out)
	fmt.Fprintf(w, "%d reads over %.0fs, %d distinct keys", r.Reads, r.DurationSec, r.Keys)
	if r.SampleRate < 1 {
		fmt.Fprintf(w, " (simulating %d, a %.3g%% sample)", r.SampledKeys, r.SampleRate*100)
	}
	upTo := ""
	if r.BestHigh-r.BestHitRate >= 0.005 {
		upTo = " (at most " + pct(r.BestHigh) + ")"
	}
	fmt.Fprintf(w, "\nWith unlimited memory: %s hit rate%s, %s peak", pct(r.BestHitRate), upTo, Bytes(r.Footprint))
	if float64(r.NoTTLFootprint) > float64(r.Footprint)*1.02 {
		fmt.Fprintf(w, " (%s if nothing expired)", Bytes(r.NoTTLFootprint))
	}
	fmt.Fprintln(w)
	if l := r.Live; l != nil {
		limit := "no limit"
		if l.MaxMemory > 0 {
			limit = Bytes(l.MaxMemory)
		}
		fmt.Fprintf(w, "Check at today's setting (%s, %s): predicted %s, server reported %s\n", limit, l.Policy, pct(l.Predicted), pct(l.HitRate))
	}
	for _, c := range r.Curves {
		fmt.Fprintf(w, "\n%s\n", c.Policy)
		for i := range c.Points {
			p := &c.Points[i]
			n := int(p.HitRate*barWidth + 0.5)
			mark := ""
			if d := doubt(p); d != "" {
				mark = "  (" + d + ")"
			}
			if c.Recommended != nil && p.MaxMemory == c.Recommended.MaxMemory {
				mark += "  <- smallest that keeps " + pct(r.Target)
			}
			if p.Rejected > 0 {
				mark += fmt.Sprintf("  (%d writes refused)", p.Rejected)
			}
			fmt.Fprintf(w, "  %9s  %7s  %s%s%s\n", Bytes(p.MaxMemory), pct(p.HitRate), strings.Repeat("█", n), strings.Repeat("·", barWidth-n), mark)
		}
	}
	for _, m := range r.Warnings {
		fmt.Fprintf(w, "\nwarning: %s\n", m)
	}
	return w.Flush()
}

// Validation writes a predicted-against-measured table.
func Validation(out io.Writer, r *validate.Result) error {
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	names := make([]string, 0, len(r.AblationMAE))
	for k := range r.AblationMAE {
		names = append(names, k)
	}
	sort.Strings(names)
	fmt.Fprint(tw, "policy\tmaxmemory\tpredicted\tmeasured\terror\t")
	for _, n := range names {
		fmt.Fprintf(tw, "%s\t", n)
	}
	fmt.Fprintln(tw)
	for _, row := range r.Rows {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%+.2f\t", row.Policy, Bytes(row.MaxMemory), pct(row.Predicted), pct(row.Measured), row.Error*100)
		for _, n := range names {
			if v, ok := row.Ablations[n]; ok {
				fmt.Fprintf(tw, "%s\t", pct(v))
			} else {
				fmt.Fprint(tw, "-\t")
			}
		}
		fmt.Fprintln(tw)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nserver: %s, key sample %.3g%%\nmean absolute error %.2f points, worst %.2f points\n",
		r.RedisVersion, r.SampleRate*100, r.MeanAbsError*100, r.MaxAbsError*100)
	for _, n := range names {
		fmt.Fprintf(out, "  with %-20s mean %.2f, worst %.2f\n", n+":", r.AblationMAE[n]*100, r.AblationMax[n]*100)
	}
	return nil
}
