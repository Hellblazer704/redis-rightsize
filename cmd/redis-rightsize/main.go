// Command redis-rightsize predicts a Redis cache's hit rate at every memory
// size, from a short recording of its traffic.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/capture"
	"github.com/Hellblazer704/redis-rightsize/internal/report"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
	"github.com/Hellblazer704/redis-rightsize/internal/validate"
	"github.com/Hellblazer704/redis-rightsize/internal/workload"
)

const usage = `redis-rightsize: how much Redis memory do you actually need?

Usage:
  redis-rightsize capture  [flags]          record a live server's traffic
  redis-rightsize analyze  [flags] TRACE    predict hit rate against memory
  redis-rightsize validate [flags] TRACE    check predictions on a real redis-server
  redis-rightsize generate [flags]          write a synthetic trace
  redis-rightsize import   [flags] FILE     convert a public cache trace
  redis-rightsize version

Run a command with -h for its flags.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "redis-rightsize:", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(errOut, usage)
		return errors.New("no command given")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(errOut)
	switch args[0] {
	case "capture":
		return runCapture(ctx, fs, args[1:], errOut)
	case "analyze":
		return runAnalyze(fs, args[1:], out, errOut)
	case "validate":
		return runValidate(ctx, fs, args[1:], out, errOut)
	case "generate":
		return runGenerate(fs, args[1:], errOut)
	case "import":
		return runImport(fs, args[1:], errOut)
	case "version", "--version":
		v := "devel"
		if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
			v = bi.Main.Version
		}
		fmt.Fprintln(out, "redis-rightsize", v)
		return nil
	case "help", "-h", "--help":
		fmt.Fprint(out, usage)
		return nil
	}
	fmt.Fprint(errOut, usage)
	return fmt.Errorf("unknown command %q", args[0])
}

// parse parses flags that may come before or after the positional arguments,
// and checks how many of those there are.
func parse(fs *flag.FlagSet, args []string, positional int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) != positional {
		return nil, fmt.Errorf("%s takes %d file argument(s), got %d", fs.Name(), positional, len(pos))
	}
	return pos, nil
}

func runCapture(ctx context.Context, fs *flag.FlagSet, args []string, errOut io.Writer) error {
	url := fs.String("url", "", "server, as redis://user:pass@host:6379/0, rediss:// or unix:// (default $REDIS_URL, else localhost)")
	dur := fs.Duration("duration", 30*time.Second, "how long to record")
	file := fs.String("o", "trace.csv.gz", "output file")
	rate := fs.Float64("sample", 1, "fraction of keys to record, chosen by hash")
	maxEvents := fs.Int64("max-events", 50_000_000, "stop after this many events (0 for no limit)")
	probes := fs.Int("probe-rate", capture.DefaultProbeRate, "most keys per second to ask for size and expiry (0 to disable)")
	backlog := fs.Int64("max-backlog-mb", 64, "stop if the server buffers more than this for us")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	if *dur <= 0 || *probes < 0 || *probes > 1_000_000 {
		return errors.New("duration must be positive and probe-rate between 0 and 1000000")
	}
	if !(*rate > 0 && *rate <= 1) {
		return errors.New("sample must be above 0 and at most 1")
	}
	if *url == "" {
		*url = os.Getenv("REDIS_URL")
	}
	opt, err := resp.ParseURL(*url)
	if err != nil {
		return err
	}
	fmt.Fprintf(errOut, "Recording %s for %s with MONITOR. This slows a busy server while it runs; prefer a short window.\n", opt.Addr, *dur)
	w, err := trace.Create(*file)
	if err != nil {
		return err
	}
	sum, err := capture.Run(ctx, capture.Options{Server: opt, Duration: *dur, SampleRate: *rate, MaxEvents: *maxEvents,
		ProbeRate: *probes, MaxBacklog: *backlog << 20, Log: errOut}, w)
	if cerr := w.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(errOut, "%d commands in %.1fs, %d events written to %s", sum.Commands, sum.Elapsed.Seconds(), sum.Events, *file)
	if sum.Malformed > 0 {
		fmt.Fprintf(errOut, ", %d lines unreadable", sum.Malformed)
	}
	fmt.Fprintln(errOut)
	if sum.Stopped != "" {
		fmt.Fprintln(errOut, "Stopped early:", sum.Stopped)
	}
	fmt.Fprintf(errOut, "Next: redis-rightsize analyze %s\n", *file)
	return nil
}

type analyzeFlags struct {
	policies, sizes, target *string
	points, maxKeys         *int
	sample, warmup, speed   *float64
	refill                  *time.Duration
	onMiss                  *string
	seed                    *uint64
	jsonOut                 *string
}

func addAnalyzeFlags(fs *flag.FlagSet, points int) *analyzeFlags {
	return &analyzeFlags{
		policies: fs.String("policies", "allkeys-lru,allkeys-lfu", "comma-separated eviction policies"),
		sizes:    fs.String("sizes", "", "comma-separated maxmemory sizes such as 512mb,1gb (default: derived from the trace)"),
		target:   fs.String("target", "", "hit rate to keep, such as 95% (default: within 1 point of the best)"),
		points:   fs.Int("points", points, "how many sizes to simulate when -sizes is not given"),
		maxKeys:  fs.Int("max-keys", 200_000, "simulate at most this many keys per size, sampling if there are more"),
		sample:   fs.Float64("sample", 0, "force a key sampling rate (default: chosen from -max-keys)"),
		warmup:   fs.Float64("warmup", 0.2, "fraction of the trace used to fill the cache before counting"),
		speed:    fs.Float64("speed", 1, "divide all times and TTLs by this"),
		refill:   fs.Duration("refill-window", time.Second, "a write this soon after a read of its key is taken as a refill"),
		onMiss:   fs.String("on-miss", "refill", "refill: a miss reloads the key, as cache-aside code does; trace: only replay recorded writes"),
		seed:     fs.Uint64("seed", 1, "random seed"),
		jsonOut:  fs.String("json", "", "write the full result as JSON to this file (- for stdout)"),
	}
}

func (f *analyzeFlags) options() (analyze.Options, error) {
	o := analyze.Options{Points: *f.points, MaxKeys: *f.maxKeys, SampleRate: *f.sample, Warmup: *f.warmup, Speed: *f.speed, Seed: *f.seed}
	switch *f.onMiss {
	case "refill":
		o.RefillWindow = f.refill.Microseconds()
		if o.RefillWindow <= 0 {
			return o, errors.New("refill-window must be positive")
		}
	case "trace":
	default:
		return o, fmt.Errorf("on-miss must be refill or trace, not %q", *f.onMiss)
	}
	if !(o.Warmup >= 0 && o.Warmup < 1) || !(o.SampleRate >= 0 && o.SampleRate <= 1) || !(o.Speed > 0) || math.IsInf(o.Speed, 0) {
		return o, errors.New("warmup must be in [0,1), sample in [0,1] and speed above 0")
	}
	if o.Points < 2 || o.Points > 500 || o.MaxKeys < 100 {
		return o, errors.New("points must be 2 to 500 and max-keys at least 100")
	}
	for _, s := range strings.Split(*f.policies, ",") {
		p, err := sim.ParsePolicy(s)
		if err != nil {
			return o, err
		}
		o.Policies = append(o.Policies, p)
	}
	if *f.sizes != "" {
		for _, s := range strings.Split(*f.sizes, ",") {
			n, err := parseBytes(s)
			if err != nil {
				return o, err
			}
			o.Sizes = append(o.Sizes, n)
		}
	}
	if *f.target != "" {
		s, pct := strings.CutSuffix(strings.TrimSpace(*f.target), "%")
		v, err := strconv.ParseFloat(s, 64)
		if pct || v > 1 {
			v /= 100
		}
		if err != nil || !(v > 0 && v <= 1) {
			return o, fmt.Errorf("bad target %q: use something like 95%%", *f.target)
		}
		o.Target = v
	}
	return o, nil
}

// parseBytes reads sizes the way redis.conf does: kb, mb and gb are powers of
// 1024, k, m and g powers of 1000.
func parseBytes(s string) (int64, error) {
	t := strings.ToLower(strings.TrimSpace(s))
	i := strings.IndexFunc(t, func(r rune) bool { return (r < '0' || r > '9') && r != '.' })
	num, unit := t, ""
	if i >= 0 {
		num, unit = t[:i], strings.TrimSpace(t[i:])
	}
	mul, ok := map[string]float64{"": 1, "b": 1, "k": 1e3, "m": 1e6, "g": 1e9, "kb": 1 << 10, "mb": 1 << 20, "gb": 1 << 30}[unit]
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || !ok || v <= 0 || v*mul > 1<<50 {
		return 0, fmt.Errorf("bad size %q: use something like 512mb", s)
	}
	return int64(v * mul), nil
}

func writeJSON(path string, out io.Writer, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if path == "-" {
		_, err = out.Write(b)
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func runAnalyze(fs *flag.FlagSet, args []string, out, errOut io.Writer) error {
	f := addAnalyzeFlags(fs, 24)
	html := fs.String("html", "", "write a self-contained HTML report to this file")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	opt, err := f.options()
	if err != nil {
		return err
	}
	res, err := analyze.Run(analyze.File(pos[0]), opt)
	if err != nil {
		return err
	}
	if *html != "" {
		w, err := os.Create(*html)
		if err != nil {
			return err
		}
		if err := errors.Join(report.HTML(w, res), w.Close()); err != nil {
			return err
		}
		fmt.Fprintln(errOut, "Report written to", *html)
	}
	if *f.jsonOut != "" {
		if err := writeJSON(*f.jsonOut, out, res); err != nil || *f.jsonOut == "-" {
			return err
		}
	}
	return report.Text(out, res)
}

func runValidate(ctx context.Context, fs *flag.FlagSet, args []string, out, errOut io.Writer) error {
	f := addAnalyzeFlags(fs, 6)
	bin := fs.String("redis-server", "redis-server", "redis-server binary to test against")
	par := fs.Int("parallel", 2, "how many servers to replay against at once")
	ablate := fs.Bool("ablate", false, "also show predictions with parts of the model removed")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	opt, err := f.options()
	if err != nil {
		return err
	}
	fmt.Fprintln(errOut, "Replaying against private redis-server processes. Each replay takes as long as the trace, divided by -speed.")
	res, err := validate.Run(ctx, analyze.File(pos[0]), validate.Options{Analyze: opt, Binary: *bin, Parallel: *par, Ablate: *ablate, Log: errOut})
	if err != nil {
		return err
	}
	if *f.jsonOut != "" {
		if err := writeJSON(*f.jsonOut, out, res); err != nil || *f.jsonOut == "-" {
			return err
		}
	}
	return report.Validation(out, res)
}

func runGenerate(fs *flag.FlagSet, args []string, errOut io.Writer) error {
	names := make([]string, 0, len(workload.Specs))
	for n := range workload.Specs {
		names = append(names, n)
	}
	sort.Strings(names)
	name := fs.String("workload", "zipf", "one of "+strings.Join(names, ", "))
	file := fs.String("o", "trace.csv.gz", "output file")
	req := fs.Int("requests", 0, "override the number of requests")
	keys := fs.Int("keys", 0, "override the number of keys")
	seed := fs.Uint64("seed", 0, "override the random seed")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	s, ok := workload.Specs[*name]
	if !ok {
		return fmt.Errorf("unknown workload %q (want one of %s)", *name, strings.Join(names, ", "))
	}
	if *req > 0 {
		s.Requests = *req
	}
	if *keys > 0 {
		s.Keys = *keys
	}
	if *seed > 0 {
		s.Seed = *seed
	}
	return writeTrace(*file, errOut, trace.Meta{"workload": s.Name}, func(emit func(*trace.Event) error) error {
		return workload.Generate(s, emit)
	})
}

func runImport(fs *flag.FlagSet, args []string, errOut io.Writer) error {
	format := fs.String("format", "twitter", "twitter: the CSV of github.com/twitter/cache-trace")
	file := fs.String("o", "trace.csv.gz", "output file")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	if *format != "twitter" {
		return fmt.Errorf("unknown format %q", *format)
	}
	in, err := os.Open(pos[0])
	if err != nil {
		return err
	}
	defer in.Close()
	return writeTrace(*file, errOut, trace.Meta{"imported": "twitter"}, func(emit func(*trace.Event) error) error {
		skipped, err := workload.ImportTwitter(in, emit)
		if skipped > 0 {
			fmt.Fprintf(errOut, "%d rows with unknown operations skipped\n", skipped)
		}
		return err
	})
}

func writeTrace(path string, errOut io.Writer, m trace.Meta, fill func(func(*trace.Event) error) error) error {
	w, err := trace.Create(path)
	if err != nil {
		return err
	}
	var n int64
	err = fill(func(e *trace.Event) error { n++; return w.Write(e) })
	if err == nil {
		err = w.Meta(m)
	}
	if err = errors.Join(err, w.Close()); err != nil {
		return err
	}
	fmt.Fprintf(errOut, "%d events written to %s\n", n, path)
	return nil
}
