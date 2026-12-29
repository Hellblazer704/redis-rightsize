// Package validate compares predicted hit rates with those of a real
// redis-server given the same trace, maxmemory and policy.
package validate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"sync"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/replay"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
)

// Options control a validation.
type Options struct {
	Analyze  analyze.Options
	Binary   string
	Parallel int
	// Ablate also predicts with parts of the model removed.
	Ablate bool
	Log    io.Writer
}

// Row is one size and policy.
type Row struct {
	Policy    sim.Policy         `json:"policy"`
	MaxMemory int64              `json:"maxmemory_bytes"`
	Predicted float64            `json:"predicted_hit_rate"`
	Measured  float64            `json:"measured_hit_rate"`
	Error     float64            `json:"error"`
	Evicted   int64              `json:"measured_evicted_keys"`
	Expired   int64              `json:"measured_expired_keys"`
	Rejected  int64              `json:"measured_rejected_writes"`
	MaxLagMs  int64              `json:"max_replay_lag_ms"`
	Ablations map[string]float64 `json:"ablations,omitempty"`
}

// Result is a finished validation.
type Result struct {
	RedisVersion string             `json:"redis_version"`
	Speed        float64            `json:"speed"`
	SampleRate   float64            `json:"sample_rate"`
	Memory       model.Memory       `json:"memory_model"`
	Analysis     *analyze.Result    `json:"analysis"`
	Rows         []Row              `json:"rows"`
	MeanAbsError float64            `json:"mean_absolute_error"`
	MaxAbsError  float64            `json:"max_absolute_error"`
	AblationMAE  map[string]float64 `json:"ablation_mean_absolute_error,omitempty"`
	AblationMax  map[string]float64 `json:"ablation_max_absolute_error,omitempty"`

	survey *stream.Survey
}

// Ablation names.
const (
	NoTTL       = "ignore TTLs"
	PayloadOnly = "payload bytes only"
	TextbookLRU = "textbook LRU"
)

// Run predicts, replays and compares.
func Run(ctx context.Context, open analyze.Source, opt Options) (*Result, error) {
	probe, err := replay.StartServer(ctx, opt.Binary)
	if err != nil {
		return nil, err
	}
	mem, err := calibrate(ctx, probe)
	probe.Stop()
	if err != nil {
		return nil, fmt.Errorf("calibrate: %w", err)
	}
	opt.Analyze.Memory = &mem
	opt.Analyze.ColdStart = true // as the servers do
	pred, err := analyze.Run(open, opt.Analyze)
	if err != nil {
		return nil, err
	}
	survey, err := analyze.Survey(open, opt.Analyze.RefillWindow)
	if err != nil {
		return nil, err
	}
	res := &Result{survey: survey, RedisVersion: probe.Version, Speed: max(opt.Analyze.Speed, 1), SampleRate: pred.SampleRate, Memory: mem, Analysis: pred}
	for _, c := range pred.Curves {
		if c.Policy == sim.ExactLRU {
			return nil, errors.New("exact-lru is not a Redis policy, so it cannot be validated")
		}
		for _, p := range c.Points {
			res.Rows = append(res.Rows, Row{Policy: c.Policy, MaxMemory: p.MaxMemory, Predicted: p.HitRate})
		}
	}
	if opt.Ablate {
		if err := res.ablate(open, opt.Analyze, pred); err != nil {
			return nil, err
		}
	}
	if err := res.measure(ctx, open, opt); err != nil {
		return nil, err
	}
	res.score()
	return res, nil
}

func calibrate(ctx context.Context, s *replay.Server) (model.Memory, error) {
	c, err := resp.Dial(ctx, s.Options)
	if err != nil {
		return model.Memory{}, err
	}
	defer c.Close()
	return replay.Calibrate(c)
}

func (r *Result) ablate(open analyze.Source, base analyze.Options, pred *analyze.Result) error {
	for _, c := range pred.Curves[0].Points {
		base.Sizes = append(base.Sizes[:len(base.Sizes):len(base.Sizes)], c.MaxMemory)
	}
	if len(base.Sizes) > len(pred.Curves[0].Points) {
		base.Sizes = base.Sizes[len(base.Sizes)-len(pred.Curves[0].Points):]
	}
	run := func(name string, o analyze.Options, only sim.Policy) error {
		a, err := analyze.Run(open, o)
		if err != nil {
			return err
		}
		i := 0
		for j := range r.Rows {
			row := &r.Rows[j]
			if only != "" && row.Policy != only {
				continue
			}
			if row.Ablations == nil {
				row.Ablations = map[string]float64{}
			}
			n := len(a.Curves[0].Points)
			row.Ablations[name] = a.Curves[i/n].Points[i%n].HitRate
			i++
		}
		return nil
	}
	o := base
	o.IgnoreTTL = true
	if err := run(NoTTL, o, ""); err != nil {
		return err
	}
	o = base
	o.Memory = &model.Memory{Quantum: 8, PayloadOnly: true}
	if err := run(PayloadOnly, o, ""); err != nil {
		return err
	}
	for _, c := range pred.Curves {
		if c.Policy == sim.AllKeysLRU {
			o = base
			o.Policies = []sim.Policy{sim.ExactLRU}
			return run(TextbookLRU, o, sim.AllKeysLRU)
		}
	}
	return nil
}

func (r *Result) measure(ctx context.Context, open analyze.Source, opt Options) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, max(opt.Parallel, 1))
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for i := range r.Rows {
		sem <- struct{}{}
		if ctx.Err() != nil {
			<-sem
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			m, err := r.replayOne(ctx, open, opt, &r.Rows[i])
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if first == nil {
					first = err
				}
				cancel()
				return
			}
			row := &r.Rows[i]
			row.Measured = m.HitRate()
			row.Error = row.Predicted - row.Measured
			row.Evicted, row.Expired, row.Rejected = m.Evicted, m.Expired, m.Rejected
			row.MaxLagMs = m.MaxLag.Milliseconds()
			if opt.Log != nil {
				fmt.Fprintf(opt.Log, "  %-16s %9.2f MB  predicted %6.2f%%  measured %6.2f%%  error %+5.2f  lag %dms\n",
					row.Policy, float64(row.MaxMemory)/(1<<20), row.Predicted*100, row.Measured*100, row.Error*100, row.MaxLagMs)
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

func (r *Result) replayOne(ctx context.Context, open analyze.Source, opt Options, row *Row) (*replay.Measured, error) {
	a := opt.Analyze
	args := []string{"--maxmemory", strconv.FormatInt(row.MaxMemory, 10), "--maxmemory-policy", string(row.Policy)}
	if a.Samples > 0 {
		args = append(args, "--maxmemory-samples", strconv.Itoa(a.Samples))
	}
	if a.LFULogFactor > 0 {
		args = append(args, "--lfu-log-factor", strconv.Itoa(a.LFULogFactor))
	}
	if a.LFUDecayMinutes > 0 {
		args = append(args, "--lfu-decay-time", strconv.Itoa(a.LFUDecayMinutes))
	}
	s, err := replay.StartServer(ctx, opt.Binary, args...)
	if err != nil {
		return nil, err
	}
	defer s.Stop()
	c, err := resp.Dial(ctx, s.Options)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	tr, err := open()
	if err != nil {
		return nil, err
	}
	defer tr.Close()
	sopt := stream.Options{Memory: r.Memory, RefillWindow: a.RefillWindow, Speed: a.Speed, Survey: r.survey, ColdStart: true}
	return replay.Run(ctx, c, tr, sopt, int64(float64(r.Analysis.Events)*a.Warmup))
}

func (r *Result) score() {
	r.AblationMAE, r.AblationMax = map[string]float64{}, map[string]float64{}
	n := map[string]float64{}
	for _, row := range r.Rows {
		e := math.Abs(row.Error)
		r.MeanAbsError += e / float64(len(r.Rows))
		r.MaxAbsError = max(r.MaxAbsError, e)
		for k, v := range row.Ablations {
			d := math.Abs(v - row.Measured)
			r.AblationMAE[k] += d
			r.AblationMax[k] = max(r.AblationMax[k], d)
			n[k]++
		}
	}
	for k := range r.AblationMAE {
		r.AblationMAE[k] /= n[k]
	}
}
