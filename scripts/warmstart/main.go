// Command warmstart tests the whole tool the way it is used: it runs a
// cache-aside application against real servers of several sizes, records only
// the middle one after it has been running for a while, and compares what
// `analyze` predicts for every size with what each server counted.
//
//	go run ./scripts/warmstart -json out.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/capture"
	"github.com/Hellblazer704/redis-rightsize/internal/replay"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

type scenario struct {
	Name        string
	Del, Absent float64 // share of requests
	Modify      float64 // share of reads followed by an update
	NoLimit     bool    // the recorded server has no maxmemory
	TTLShare    float64
	Policy      string
}

var scenarios = []scenario{
	{Name: "cache-aside", TTLShare: 0.5, Policy: "allkeys-lru"},
	{Name: "with deletes and missing keys", TTLShare: 0.5, Del: 0.05, Absent: 0.03, Policy: "allkeys-lru"},
	{Name: "with read-modify-write", TTLShare: 0.5, Modify: 0.1, Policy: "allkeys-lru"},
	{Name: "no TTLs", Policy: "allkeys-lru"},
	{Name: "recorded without a memory limit", TTLShare: 0.5, NoLimit: true, Policy: "allkeys-lru"},
	{Name: "allkeys-lfu", TTLShare: 0.5, Policy: "allkeys-lfu"},
}

var sizesMB = []int64{6, 12, 24, 48, 96}

const recorded = 2 // index of the size that is captured

type row struct {
	Scenario  string  `json:"scenario"`
	SizeMB    int64   `json:"maxmemory_mb"`
	Recorded  bool    `json:"recorded"`
	Unknown   bool    `json:"recorded_server_evicted"`
	Predicted float64 `json:"predicted_hit_rate"`
	Low       float64 `json:"predicted_low"`
	High      float64 `json:"predicted_high"`
	Measured  float64 `json:"measured_hit_rate"`
}

func main() {
	out := flag.String("json", "", "write results to this file")
	only := flag.String("only", "", "run scenarios whose name contains this")
	rate := flag.Int("rate", 4000, "requests per second and server")
	keys := flag.Int("keys", 150_000, "distinct keys")
	warm := flag.Duration("warm", 45*time.Second, "run time before the recording")
	dur := flag.Duration("duration", 60*time.Second, "length of the recording")
	binary := flag.String("redis-server", "redis-server", "server binary")
	keep := flag.String("keep", "", "keep traces in this directory")
	parallel := flag.Int("parallel", 2, "scenarios at a time; each runs five servers")
	flag.Parse()
	var rows []row
	results := make([][]row, len(scenarios))
	texts := make([]strings.Builder, len(scenarios))
	sem := make(chan struct{}, max(*parallel, 1))
	var wg sync.WaitGroup
	for i, sc := range scenarios {
		if !strings.Contains(sc.Name, *only) {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			var err error
			if results[i], err = run(&texts[i], sc, *binary, *rate, *keys, *warm, *dur, *keep); err != nil {
				log.Fatal(err)
			}
		}()
	}
	wg.Wait()
	for i := range results {
		fmt.Print(texts[i].String())
		rows = append(rows, results[i]...)
	}
	// Sizes up to the recorded one, then larger ones, where what the recorded
	// server had already evicted cannot be known.
	for _, larger := range []bool{false, true} {
		var sum, worst float64
		n, inside := 0, 0
		for _, r := range rows {
			if larger != (r.SizeMB > sizesMB[recorded] && r.Unknown) {
				continue
			}
			d := math.Abs(r.Predicted - r.Measured)
			sum += d
			worst = max(worst, d)
			n++
			if r.Measured >= r.Low-0.01 && r.Measured <= r.High+0.01 {
				inside++
			}
		}
		if n == 0 {
			continue
		}
		name := "sizes the recording covers"
		if larger {
			name = "larger sizes than a server that evicted"
		}
		fmt.Printf("%s: %d comparisons, mean absolute error %.2f points, worst %.2f; %d within a point of the predicted range\n", name, n, sum/float64(n)*100, worst*100, inside)
	}
	if *out != "" {
		b, _ := json.MarshalIndent(rows, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}
}

func counters(c *resp.Conn) (hits, misses int64, err error) {
	info, err := c.Info("stats")
	if err != nil {
		return 0, 0, err
	}
	hits, _ = strconv.ParseInt(info["keyspace_hits"], 10, 64)
	misses, _ = strconv.ParseInt(info["keyspace_misses"], 10, 64)
	return hits, misses, nil
}

func run(out *strings.Builder, sc scenario, binary string, rate, keys int, warm, dur time.Duration, keep string) ([]row, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const warmup = 0.2
	servers := make([]*replay.Server, len(sizesMB))
	ctl := make([]*resp.Conn, len(sizesMB))
	for i, mb := range sizesMB {
		if sc.NoLimit && i == recorded {
			mb = 0
		}
		s, err := replay.StartServer(ctx, binary, "--maxmemory", fmt.Sprint(mb<<20), "--maxmemory-policy", sc.Policy)
		if err != nil {
			return nil, err
		}
		defer s.Stop()
		servers[i] = s
		if ctl[i], err = resp.Dial(ctx, s.Options); err != nil {
			return nil, err
		}
	}
	var wg sync.WaitGroup
	for i, s := range servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := application(ctx, s.Options, sc, rate, keys); err != nil {
				log.Printf("application on %d MB: %v", sizesMB[i], err)
			}
		}()
	}
	time.Sleep(warm)

	dir := keep
	if dir == "" {
		d, err := os.MkdirTemp("", "warmstart-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(d)
		dir = d
	}
	path := filepath.Join(dir, strings.ReplaceAll(sc.Name, " ", "-")+".csv.gz")
	w, err := trace.Create(path)
	if err != nil {
		return nil, err
	}
	capErr := make(chan error, 1)
	go func() {
		_, err := capture.Run(ctx, capture.Options{Server: servers[recorded].Options, Duration: dur, SampleRate: 1,
			ProbeRate: capture.DefaultProbeRate, MaxBacklog: 64 << 20}, w)
		capErr <- err
	}()
	before := make([][2]int64, len(ctl))
	time.Sleep(time.Duration(float64(dur) * warmup))
	for i, c := range ctl {
		if before[i][0], before[i][1], err = counters(c); err != nil {
			return nil, err
		}
	}
	time.Sleep(time.Duration(float64(dur) * (1 - warmup)))
	measured := make([]float64, len(ctl))
	for i, c := range ctl {
		h, m, err := counters(c)
		if err != nil {
			return nil, err
		}
		h, m = h-before[i][0], m-before[i][1]
		measured[i] = float64(h) / float64(h+m)
	}
	if err := <-capErr; err != nil {
		return nil, err
	}
	cancel()
	wg.Wait()
	if err := w.Close(); err != nil {
		return nil, err
	}

	opt := analyze.Options{Policies: []sim.Policy{sim.Policy(sc.Policy)}, Warmup: warmup, RefillWindow: 1_000_000, Seed: 1}
	for _, mb := range sizesMB {
		opt.Sizes = append(opt.Sizes, mb<<20)
	}
	res, err := analyze.Run(analyze.File(path), opt)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(out, "%s (check line: predicted %.2f%%, server %.2f%%)\n", sc.Name, res.Live.Predicted*100, res.Live.HitRate*100)
	var rows []row
	for i, mb := range sizesMB {
		if sc.NoLimit && i == recorded {
			continue // measured without a limit, so not at this size
		}
		pt := res.Curves[0].Points[i]
		p := pt.HitRate
		rows = append(rows, row{sc.Name, mb, i == recorded, res.Live.Evicted > 0, p, pt.Low, pt.High, measured[i]})
		fmt.Fprintf(out, "  %3d MB  predicted %6.2f%%  (%.2f to %.2f)  measured %6.2f%%  error %+6.2f\n", mb, p*100, pt.Low*100, pt.High*100, measured[i]*100, (p-measured[i])*100)
	}
	for _, m := range res.Warnings {
		fmt.Fprintln(out, "  warning:", m)
	}
	return rows, nil
}

// application is a cache-aside client: 16 connections sharing an open-loop
// arrival schedule, with 3 ms for each load from the origin.
func application(ctx context.Context, o resp.Options, sc scenario, rate, keys int) error {
	cdf := make([]float64, keys)
	var sum float64
	for i := range cdf {
		sum += math.Pow(float64(i+1), -0.9)
		cdf[i] = sum
	}
	const workers = 32
	start := time.Now()
	errs := make(chan error, workers)
	value := strings.Repeat("v", 4096)
	for w := range workers {
		go func() {
			errs <- func() error {
				c, err := resp.Dial(context.Background(), o)
				if err != nil {
					return err
				}
				defer c.Close()
				rng := rand.New(rand.NewPCG(uint64(w), 7)) // the same requests on every server
				for n := w; ctx.Err() == nil; n += workers {
					if d := time.Until(start.Add(time.Duration(n) * time.Second / time.Duration(rate))); d > 0 {
						time.Sleep(d)
					}
					id := min(sort.SearchFloat64s(cdf, rng.Float64()*sum), keys-1)
					kind, modify := rng.Float64(), rng.Float64() < sc.Modify
					key := "item:" + strconv.Itoa(id)
					switch {
					case kind < sc.Del:
						if _, err := c.Do("DEL", key); err != nil {
							return err
						}
						continue
					case kind < sc.Del+sc.Absent:
						if _, err := c.Do("GET", "absent:"+strconv.Itoa(id%5000)); err != nil {
							return err
						}
						continue
					}
					v, err := c.Do("GET", key)
					if err != nil {
						return err
					}
					if v != nil && !modify {
						continue
					}
					if v == nil {
						time.Sleep(3 * time.Millisecond)
					}
					// Sizes and TTLs are fixed per key.
					h := trace.Mix(uint64(id) + 1)
					args := []string{"SET", key, value[:100+h%900]}
					if float64(h>>32&1023)/1024 < sc.TTLShare {
						args = append(args, "EX", "20")
					}
					if _, err := c.Do(args...); err != nil {
						return err
					}
				}
				return nil
			}()
		}()
	}
	var first error
	for range workers {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}
