// Command plot draws docs/benchmarks/*.json as one SVG.
//
//	go run ./scripts/plot -o docs/accuracy.svg zipf=docs/benchmarks/zipf.json ...
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"strings"

	"github.com/Hellblazer704/redis-rightsize/internal/report"
	"github.com/Hellblazer704/redis-rightsize/internal/validate"
)

func main() {
	out := flag.String("o", "accuracy.svg", "output file")
	flag.Parse()
	var panels []report.Panel
	for _, arg := range flag.Args() {
		title, path, ok := strings.Cut(arg, "=")
		if !ok {
			log.Fatalf("want TITLE=FILE, got %q", arg)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		var v validate.Result
		if err := json.Unmarshal(b, &v); err != nil {
			log.Fatal(err)
		}
		p := report.Panel{Title: title}
		for _, r := range v.Rows {
			n := len(p.Series)
			if n == 0 || p.Series[n-1].Name != string(r.Policy) {
				p.Series = append(p.Series, report.Series{Name: string(r.Policy)})
				n++
			}
			s := &p.Series[n-1]
			s.Line = append(s.Line, report.XY{Bytes: r.MaxMemory, Rate: r.Predicted})
			s.Dots = append(s.Dots, report.XY{Bytes: r.MaxMemory, Rate: r.Measured})
		}
		panels = append(panels, p)
	}
	if err := os.WriteFile(*out, []byte(report.Panels(panels)), 0o644); err != nil {
		log.Fatal(err)
	}
}
