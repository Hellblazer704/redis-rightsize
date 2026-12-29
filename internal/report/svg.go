package report

import (
	"fmt"
	"html"
	"math"
	"strings"
)

// XY is a memory size and a hit rate.
type XY struct {
	Bytes int64
	Rate  float64
}

// Series is one policy on a chart.
type Series struct {
	Name string
	Line []XY // predicted
	Dots []XY // measured
}

// Panel is one set of axes.
type Panel struct {
	Title  string
	Series []Series
	Target float64 // dashed reference line; 0 for none
	Mark   *XY     // recommended point
}

type plot struct {
	x, y, w, h float64
	lo, hi     float64 // log2 bytes
	top        float64 // highest hit rate on the axis
}

func (p plot) px(b int64) float64 {
	return p.x + p.w*(math.Log2(float64(b))-p.lo)/(p.hi-p.lo)
}
func (p plot) py(r float64) float64 { return p.y + p.h*(1-r/p.top) }

func newPlot(x, y, w, h float64, series []Series, target float64) plot {
	p := plot{x: x, y: y, w: w, h: h, lo: math.Inf(1), hi: math.Inf(-1)}
	best := target
	for _, s := range series {
		for _, pts := range [][]XY{s.Line, s.Dots} {
			for _, q := range pts {
				v := math.Log2(float64(max(q.Bytes, 1)))
				p.lo, p.hi = min(p.lo, v), max(p.hi, v)
				best = max(best, q.Rate)
			}
		}
	}
	if !(p.hi > p.lo) {
		p.lo, p.hi = p.lo-1, p.lo+1
	}
	pad := (p.hi - p.lo) * 0.03
	p.lo, p.hi = p.lo-pad, p.hi+pad
	p.top = min(math.Ceil(best*5+0.15)/5, 1)
	return p
}

// writePanel draws one panel. Colours come from CSS classes s0 to s2, so the
// same markup serves the report and the standalone images.
func writePanel(b *strings.Builder, p plot, pn Panel) {
	step := 0.2
	for v := 0.0; v <= p.top+1e-9; v += step {
		y := p.py(v)
		fmt.Fprintf(b, `<line class="grid" x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f"/><text class="tick" x="%.1f" y="%.1f" text-anchor="end">%.0f%%</text>`,
			p.x, y, p.x+p.w, y, p.x-8, y+4, v*100)
	}
	every := math.Max(1, math.Ceil((p.hi-p.lo)*62/p.w))
	for v := math.Ceil(p.lo); v <= p.hi; v += every {
		x := p.px(int64(math.Exp2(v)))
		label := strings.Replace(Bytes(int64(math.Exp2(v))), ".0", "", 1)
		fmt.Fprintf(b, `<text class="tick" x="%.1f" y="%.1f" text-anchor="middle">%s</text>`, x, p.y+p.h+18, label)
	}
	for i, s := range pn.Series {
		if len(s.Line) > 0 {
			fmt.Fprintf(b, `<path class="line s%d" d="`, i%3)
			for j, q := range s.Line {
				cmd := "L"
				if j == 0 {
					cmd = "M"
				}
				fmt.Fprintf(b, "%s%.1f %.1f", cmd, p.px(q.Bytes), p.py(q.Rate))
			}
			b.WriteString(`"/>`)
		}
	}
	if pn.Target > 0 {
		y := p.py(pn.Target)
		fmt.Fprintf(b, `<line class="ref" x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f"/><text class="label" x="%.1f" y="%.1f">target %.1f%%</text>`,
			p.x, y, p.x+p.w, y, p.x+4, y-6, pn.Target*100)
	}
	for i, s := range pn.Series {
		for _, q := range s.Dots {
			fmt.Fprintf(b, `<circle class="dot s%d" cx="%.1f" cy="%.1f" r="4.5"/>`, i%3, p.px(q.Bytes), p.py(q.Rate))
		}
	}
}

const imageStyle = `<style>
text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;fill:#666}
.title{font-size:14px;font-weight:600;fill:#191919}.tick{font-size:11px}.label{font-size:12px}
.grid{stroke:#e6e6e6}.line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.dot{stroke:#fff;stroke-width:2}.line.s0{stroke:#257de0}.line.s1{stroke:#f47230}.line.s2{stroke:#00b894}
.dot.s0{fill:#257de0}.dot.s1{fill:#f47230}.dot.s2{fill:#00b894}
</style>`

// Panels renders small multiples as a standalone SVG image, three per row.
func Panels(panels []Panel) string {
	const pw, ph, left, topPad, gap = 250.0, 170.0, 44.0, 34.0, 62.0
	cols := min(len(panels), 3)
	rows := (len(panels) + 2) / 3
	width := float64(cols)*(pw+left+16) + 8
	height := float64(rows)*(ph+topPad+gap) + 8
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" width="%.0f" height="%.0f" role="img" aria-label="Hit rate against maxmemory: predicted lines and measured dots">%s<rect width="100%%" height="100%%" fill="#fff"/>`,
		width, height, width, height, imageStyle)
	for i, pn := range panels {
		x := float64(i%3)*(pw+left+16) + left
		y := float64(i/3)*(ph+topPad+gap) + topPad
		fmt.Fprintf(&b, `<text class="title" x="%.1f" y="%.1f">%s</text>`, x, y-14, html.EscapeString(pn.Title))
		writePanel(&b, newPlot(x, y, pw, ph, pn.Series, 0), pn)
		lx := x
		for j, s := range pn.Series {
			ly := y + ph + 36
			fmt.Fprintf(&b, `<line class="line s%d" x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f"/><circle class="dot s%d" cx="%.1f" cy="%.1f" r="4"/><text class="tick" x="%.1f" y="%.1f">%s</text>`,
				j%3, lx, ly, lx+16, ly, j%3, lx+8, ly, lx+21, ly+4, html.EscapeString(s.Name))
			lx += 30 + float64(len(s.Name))*5.6
		}
	}
	b.WriteString("</svg>\n")
	return b.String()
}
