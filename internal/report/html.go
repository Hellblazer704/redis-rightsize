package report

import (
	"html/template"
	"io"
	"strings"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
)

type htmlCurve struct {
	Name string
	Rec  *analyze.Point
}

type htmlRow struct {
	Size  string
	Rates []string
	Rec   []bool
}

type jsPoint struct {
	X    float64   `json:"x"`
	Size string    `json:"size"`
	Y    []float64 `json:"y"`
	Rate []string  `json:"rate"`
}

const (
	chartW, chartH = 880.0, 380.0
	chartL, chartT = 52.0, 20.0
	chartPW        = 806.0
	chartPH        = 316.0
)

// maxLines is how many curves share one chart before colours stop being easy
// to tell apart. The table always has them all.
const maxLines = 3

// HTML writes a self-contained report: no scripts, fonts or images are loaded
// from anywhere, so it can be attached to a ticket.
func HTML(w io.Writer, r *analyze.Result) error {
	var series []Series
	var curves []htmlCurve
	for i, c := range r.Curves {
		curves = append(curves, htmlCurve{string(c.Policy), c.Recommended})
		if i < maxLines {
			s := Series{Name: string(c.Policy)}
			for _, p := range c.Points {
				s.Line = append(s.Line, XY{p.MaxMemory, p.HitRate})
			}
			if c.Recommended != nil {
				s.Dots = []XY{{c.Recommended.MaxMemory, c.Recommended.HitRate}}
			}
			series = append(series, s)
		}
	}
	p := newPlot(chartL, chartT, chartPW, chartPH, series, r.Target)
	var b strings.Builder
	writePanel(&b, p, Panel{Series: series, Target: r.Target})

	var rows []htmlRow
	var pts []jsPoint
	for i := range r.Curves[0].Points {
		size := r.Curves[0].Points[i].MaxMemory
		row := htmlRow{Size: Bytes(size)}
		pt := jsPoint{X: p.px(size), Size: row.Size}
		for j, c := range r.Curves {
			q := c.Points[i]
			rate := pct(q.HitRate)
			if d := doubt(&q); d != "" {
				rate += " (" + d + ")"
			}
			row.Rates = append(row.Rates, rate)
			row.Rec = append(row.Rec, c.Recommended != nil && c.Recommended.MaxMemory == q.MaxMemory)
			if j < maxLines {
				pt.Y = append(pt.Y, p.py(q.HitRate))
				pt.Rate = append(pt.Rate, pct(q.HitRate))
			}
		}
		rows = append(rows, row)
		pts = append(pts, pt)
	}
	return page.Execute(w, map[string]any{
		"HighShown": r.BestHigh-r.BestHitRate >= 0.005,
		"R":         r, "Curves": curves, "Rows": rows, "Points": pts, "Extra": len(r.Curves) > maxLines,
		"Chart": template.HTML(b.String()), // built above from numbers only
		"W":     chartW, "H": chartH, "Top": chartT, "Bottom": chartT + chartPH,
	})
}

var page = template.Must(template.New("report").Funcs(template.FuncMap{
	"bytes": Bytes, "pct": pct, "mod": func(i int) int { return i % maxLines }, "lt": func(a, b int) bool { return a < b },
}).Parse(`<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Redis memory report</title>
<style>
:root{color-scheme:light;--bg:#fff;--ink:#191919;--ink2:#666;--rule:#e6e6e6;--c0:#257de0;--c1:#f47230;--c2:#00b894}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#191919;--ink:#efefef;--ink2:#9c9c9c;--rule:#333;--c0:#338ced;--c1:#e76624;--c2:#00a888}}
*{box-sizing:border-box}
body{margin:0 auto;max-width:944px;padding:32px 24px 64px;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
h1{font-size:20px;margin:0 0 4px}h2{font-size:16px;margin:36px 0 8px}p{margin:0 0 8px}.sub{color:var(--ink2)}
.tiles{display:flex;flex-wrap:wrap;gap:20px 40px;margin:24px 0 28px}.tile b{display:block;font-size:26px;font-weight:600;line-height:1.25}.tile span{color:var(--ink2);font-size:13px}
.legend{display:flex;flex-wrap:wrap;gap:4px 20px;color:var(--ink2);font-size:13px}.legend i,.tip i{display:inline-block;width:16px;height:2px;vertical-align:middle;margin-right:6px}
.k0{background:var(--c0)}.k1{background:var(--c1)}.k2{background:var(--c2)}
.chart{position:relative}svg{display:block;width:100%;height:auto}
text{fill:var(--ink2);font-size:12px}.grid{stroke:var(--rule)}.ref{stroke:var(--ink2);stroke-width:1.5;stroke-dasharray:6 4}
.line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.dot{stroke:var(--bg);stroke-width:2}
.line.s0{stroke:var(--c0)}.line.s1{stroke:var(--c1)}.line.s2{stroke:var(--c2)}.dot.s0{fill:var(--c0)}.dot.s1{fill:var(--c1)}.dot.s2{fill:var(--c2)}
#hair{stroke:var(--ink2);visibility:hidden}
.tip{position:absolute;top:28px;pointer-events:none;visibility:hidden;background:var(--bg);border:1px solid var(--rule);border-radius:6px;padding:8px 10px;font-size:13px;white-space:nowrap}
.tip b{font-weight:600}.tip span{color:var(--ink2)}
.scroll{overflow-x:auto}table{border-collapse:collapse;font-variant-numeric:tabular-nums}th,td{padding:5px 20px 5px 0;text-align:right;border-bottom:1px solid var(--rule)}th{font-weight:500;color:var(--ink2)}td.rec{font-weight:600}
ul{padding-left:20px}code{font-size:13px}
</style></head><body>
<h1>How much memory does this Redis need?</h1>
<p class="sub">{{.R.Reads}} reads of {{.R.Keys}} keys over {{printf "%.0f" .R.DurationSec}} seconds{{if ne .R.SampleRate 1.0}}, simulated from {{.R.SampledKeys}} of the keys{{end}}.</p>
<div class="tiles">
{{range .Curves}}<div class="tile"><b>{{with .Rec}}{{bytes .MaxMemory}}{{else}}none{{end}}</b><span>smallest maxmemory for {{pct $.R.Target}}<br>with {{.Name}}</span></div>{{end}}
<div class="tile"><b>{{pct .R.BestHitRate}}</b><span>hit rate with<br>unlimited memory{{if .HighShown}} (at most {{pct .R.BestHigh}}){{end}}</span></div>
<div class="tile"><b>{{bytes .R.Footprint}}</b><span>peak memory if<br>nothing were evicted</span></div>
</div>
<h2>Hit rate against maxmemory</h2>
<div class="legend">{{range $i, $c := .Curves}}{{if lt $i 3}}<span><i class="k{{$i}}"></i>{{$c.Name}}</span>{{end}}{{end}}<span>Dots mark the recommended sizes. The memory axis is logarithmic.</span></div>
<div class="chart" id="chart" tabindex="0" aria-label="Hit rate against maxmemory. Use the arrow keys to read each size; the table below has the same figures.">
<svg viewBox="0 0 {{.W}} {{.H}}" aria-hidden="true">{{.Chart}}<line id="hair" y1="{{.Top}}" y2="{{.Bottom}}"/></svg><div class="tip" id="tip"></div></div>
{{if .Extra}}<p class="sub">The chart shows the first three policies. The table has all of them.</p>{{end}}
{{with .R.Live}}<h2>Check against the live server</h2><p>At its current setting ({{if .MaxMemory}}{{bytes .MaxMemory}}{{else}}no limit{{end}}, {{.Policy}}) this model predicts {{pct .Predicted}}. The server itself reported {{pct .HitRate}} during the recording. If the two are more than a few points apart, do not rely on the rest of this page: the recording was too short, or the application does not reload keys the way this tool assumes.</p>{{end}}
{{if .R.Warnings}}<h2>Read this first</h2><ul>{{range .R.Warnings}}<li>{{.}}</li>{{end}}</ul>{{end}}
<h2>All sizes</h2>
<div class="scroll"><table><thead><tr><th>maxmemory</th>{{range .Curves}}<th>{{.Name}}</th>{{end}}</tr></thead><tbody>
{{range .Rows}}<tr><td>{{.Size}}</td>{{$rec := .Rec}}{{range $i, $v := .Rates}}<td{{if index $rec $i}} class="rec"{{end}}>{{$v}}</td>{{end}}</tr>
{{end}}</tbody></table></div>
<p class="sub" style="margin-top:16px">maxmemory limits used_memory. The process needs more than that: allow for fragmentation, and for copy-on-write during snapshots.</p>
<script>
(function(){var pts={{.Points}},names=[{{range .Curves}}{{.Name}},{{end}}],W={{.W}};
var el=document.getElementById('chart'),svg=el.querySelector('svg'),hair=document.getElementById('hair'),tip=document.getElementById('tip'),at=-1;
function show(i){at=i;var p=pts[i];hair.setAttribute('x1',p.x);hair.setAttribute('x2',p.x);hair.style.visibility='visible';tip.textContent='';
var h=document.createElement('div');h.textContent=p.size;tip.appendChild(h);
p.rate.forEach(function(r,j){var d=document.createElement('div'),k=document.createElement('i'),b=document.createElement('b'),s=document.createElement('span');k.className='k'+j;b.textContent=r;s.textContent=' '+names[j];d.append(k,b,s);tip.appendChild(d)});
var x=p.x/W*svg.clientWidth;tip.style.left=(x+tip.offsetWidth+24>svg.clientWidth?x-tip.offsetWidth-12:x+12)+'px';tip.style.visibility='visible'}
function hide(){at=-1;hair.style.visibility=tip.style.visibility='hidden'}
el.addEventListener('pointermove',function(e){var r=svg.getBoundingClientRect(),x=(e.clientX-r.left)/r.width*W,b=0;pts.forEach(function(p,i){if(Math.abs(p.x-x)<Math.abs(pts[b].x-x))b=i});show(b)});
el.addEventListener('pointerleave',hide);el.addEventListener('blur',hide);el.addEventListener('focus',function(){if(at<0)show(0)});
el.addEventListener('keydown',function(e){var d=e.key==='ArrowRight'?1:e.key==='ArrowLeft'?-1:0;if(d){e.preventDefault();show(Math.min(pts.length-1,Math.max(0,at+d)))}});
})();
</script></body></html>
`))
