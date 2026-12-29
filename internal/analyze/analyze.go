// Package analyze runs many simulations over one trace and turns them into a
// sizing recommendation.
package analyze

import (
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// Options control an analysis.
type Options struct {
	Policies []sim.Policy
	// Sizes in bytes. Empty means a range derived from the footprint.
	Sizes  []int64
	Points int
	// Target hit rate from 0 to 1. Zero means within Tolerance of the best.
	Target    float64
	Tolerance float64
	// MaxKeys bounds memory: traces with more keys are sampled down to it.
	MaxKeys int
	// SampleRate forces a rate instead of deriving one from MaxKeys.
	SampleRate   float64
	Warmup       float64 // fraction of the trace excluded from the hit rate
	RefillWindow int64   // microseconds
	// ColdStart predicts for caches that start empty with the trace, instead of
	// carrying on from what the traced server held.
	ColdStart bool
	Memory    *model.Memory
	Speed     float64
	IgnoreTTL bool
	Seed      uint64
	Parallel  int
	// Server settings, normally taken from the trace metadata.
	Samples, LFULogFactor, LFUDecayMinutes int
}

// Source opens a trace for one pass. An analysis makes several.
type Source func() (*trace.Reader, error)

// File is the Source for a path.
func File(path string) Source {
	return func() (*trace.Reader, error) { return trace.Open(path) }
}

// Point is one simulated size.
type Point struct {
	MaxMemory int64   `json:"maxmemory_bytes"`
	HitRate   float64 `json:"hit_rate"`
	// Low and High bound the hit rate, given what the recording cannot show
	// about keys cached before it began.
	Low      float64 `json:"hit_rate_low"`
	High     float64 `json:"hit_rate_high"`
	Evicted  int64   `json:"evicted_keys"`
	Rejected int64   `json:"rejected_writes"`
	RawHits  int64   `json:"-"`
	RawReads int64   `json:"-"`
}

// Curve is the hit rate against memory for one policy.
type Curve struct {
	Policy sim.Policy `json:"policy"`
	Points []Point    `json:"points"`
	// Recommended is the smallest simulated size that meets the target, or nil.
	Recommended *Point `json:"recommended,omitempty"`
}

// Live is what the traced server itself reported during capture.
type Live struct {
	MaxMemory int64   `json:"maxmemory_bytes"`
	Policy    string  `json:"policy"`
	HitRate   float64 `json:"hit_rate"`
	Predicted float64 `json:"predicted_hit_rate"`
	Evicted   int64   `json:"evicted_keys"`
}

// Result is a finished analysis.
type Result struct {
	Tool        string       `json:"tool"`
	Events      int64        `json:"events"`
	Reads       int64        `json:"reads"`
	Keys        int64        `json:"distinct_keys"`
	DurationSec float64      `json:"duration_seconds"`
	SampleRate  float64      `json:"sample_rate"`
	SampledKeys int          `json:"sampled_keys"`
	Warmup      float64      `json:"warmup_fraction"`
	Memory      model.Memory `json:"memory_model"`
	Footprint   int64        `json:"footprint_bytes"`
	// NoTTLFootprint is what the same trace would occupy if nothing expired.
	NoTTLFootprint int64   `json:"footprint_ignoring_ttl_bytes"`
	BestHitRate    float64 `json:"best_hit_rate"`
	BestHigh       float64 `json:"best_hit_rate_high"`
	// ColdReads and WarmReads are the shares of counted reads that were the
	// first of their key in the trace and missed or hit on the traced server.
	ColdReads float64  `json:"cold_read_fraction"`
	WarmReads float64  `json:"warm_read_fraction"`
	Target    float64  `json:"target_hit_rate"`
	Curves    []Curve  `json:"curves"`
	Live      *Live    `json:"live,omitempty"`
	Warnings  []string `json:"warnings,omitempty"`
}

func (o Options) defaults() Options {
	if len(o.Policies) == 0 {
		o.Policies = []sim.Policy{sim.AllKeysLRU, sim.AllKeysLFU}
	}
	if o.Points <= 0 {
		o.Points = 24
	}
	if o.Tolerance <= 0 {
		o.Tolerance = 0.01
	}
	if o.MaxKeys <= 0 {
		o.MaxKeys = 200_000
	}
	if o.Speed <= 0 {
		o.Speed = 1
	}
	if o.Parallel <= 0 {
		o.Parallel = runtime.GOMAXPROCS(0)
	}
	return o
}

type survey struct {
	events, reads int64
	keys          int64
	rate          float64 // chosen, relative to the full key space
	first, last   int64
	meta          trace.Meta
	survey        *stream.Survey
}

// scan makes the first pass: it counts events and picks the sample rate. It
// holds at most maxKeys keys by halving its own rate as it fills up.
func scan(open Source, maxKeys int, forced float64, window int64) (*survey, error) {
	r, err := open()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	s := &survey{meta: r.Meta, first: math.MinInt64}
	rate := 1.0
	if forced > 0 {
		rate, maxKeys = min(forced, 1), math.MaxInt
	}
	s.survey = stream.NewSurvey(window)
	var e trace.Event
	for {
		if err := r.Next(&e); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		s.events++
		if s.first == math.MinInt64 {
			s.first = e.Time
		}
		s.last = e.Time
		if e.Op == trace.OpRead {
			s.reads++
		}
		if e.Op != trace.OpFlush && !trace.Sampled(e.Key, rate) {
			continue
		}
		s.survey.Observe(&e)
		for s.survey.Len() > maxKeys {
			rate /= 2
			s.survey.Thin(rate)
		}
	}
	s.survey.Finish()
	if s.events == 0 {
		return nil, errors.New("the trace has no events")
	}
	if s.reads == 0 {
		return nil, errors.New("the trace has no reads, so there is no hit rate to predict")
	}
	captured := s.meta.SampleRate()
	s.rate = min(rate, captured)
	s.keys = int64(float64(s.survey.Len()) / s.rate)
	return s, nil
}

// MemoryFromMeta reads the calibration stored by capture.
func MemoryFromMeta(m trace.Meta) model.Memory {
	mem := model.Default()
	if v, ok := m.Float("alloc_quantum"); ok {
		mem.Quantum = int(v)
	}
	if v, ok := m.Float("per_key_correction"); ok {
		mem.PerKey = int(v)
	}
	if v, ok := m.Float("baseline_bytes"); ok {
		mem.Baseline = int64(v)
	}
	return mem
}

const batchSize = 4096

// pass streams the trace once through a set of simulations.
func pass(open Source, sopt stream.Options, warmAt int64, parallel int, sims []*sim.Sim) (*stream.Annotator, *passStats, error) {
	r, err := open()
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	type batch struct {
		ev   []stream.Event
		warm int // index at which counting starts, or -1
	}
	groups := make([][]*sim.Sim, min(max(parallel, 1), len(sims)))
	for i, s := range sims {
		groups[i%len(groups)] = append(groups[i%len(groups)], s)
	}
	chans := make([]chan batch, len(groups))
	var wg sync.WaitGroup
	for i, g := range groups {
		ch := make(chan batch, 4)
		chans[i] = ch
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range ch {
				for _, s := range g {
					for j := range b.ev {
						if j == b.warm {
							s.StartCounting()
						}
						s.Apply(&b.ev[j])
					}
				}
			}
			for _, s := range g {
				s.Finish()
			}
		}()
	}
	a := stream.NewAnnotator(sopt)
	st := &passStats{}
	var n int64
	warmed := false
	b := batch{ev: make([]stream.Event, 0, batchSize), warm: -1}
	send := func() {
		for _, ch := range chans {
			ch <- b
		}
		b = batch{ev: make([]stream.Event, 0, batchSize), warm: -1}
	}
	var in trace.Event
	var out stream.Event
	for {
		if err = r.Next(&in); err != nil {
			break
		}
		if n == warmAt {
			warmed = true
			st.readsBefore = a.Reads
			st.warmTime = in.Time
			b.warm = len(b.ev)
		}
		n++
		if !a.Annotate(&in, &out) {
			continue
		}
		if warmed && out.Op == trace.OpRead {
			st.reads++
			if out.Warm {
				st.warm++
			} else if out.Cold && !out.Absent {
				st.cold++
			}
		}
		b.ev = append(b.ev, out)
		if len(b.ev) == batchSize {
			send()
		}
	}
	if b.warm == len(b.ev) && b.warm >= 0 {
		// The boundary fell on dropped events at the end of a batch.
		b.ev = append(b.ev, stream.Event{Op: trace.OpSize, Time: out.Time, ID: out.ID})
	}
	send()
	for _, ch := range chans {
		close(ch)
	}
	wg.Wait()
	if err != io.EOF {
		return nil, nil, err
	}
	st.fullReads = a.Reads - st.readsBefore
	return a, st, nil
}

type passStats struct {
	reads, cold, warm      int64 // sampled, after warm-up
	readsBefore, fullReads int64 // all reads
	warmTime               int64 // when counting began, on the server's clock
}

// hitRate applies the SHARDS-adj correction. A spatial sample that happens to
// miss or include a very hot key sees too few or too many reads; the difference
// is charged to reads that hit at any size.
func (st *passStats) hitRate(s sim.Stats, rate float64) float64 {
	want := float64(st.fullReads) * rate
	if want <= 0 {
		return s.HitRate()
	}
	got := float64(s.Hits + s.Misses)
	return min(max((float64(s.Hits)+want-got)/want, 0), 1)
}

func share(n int64, s sim.Stats) float64 {
	return float64(n) / float64(max(s.Hits+s.Misses, 1))
}

// Run analyses a trace.
func Run(open Source, opt Options) (*Result, error) {
	opt = opt.defaults()
	sv, err := scan(open, opt.MaxKeys, opt.SampleRate, opt.RefillWindow)
	if err != nil {
		return nil, err
	}
	mem := MemoryFromMeta(sv.meta)
	if opt.Memory != nil {
		mem = *opt.Memory
	}
	liveEvicted, evictedKnown := sv.meta.Float("live_evicted_keys")
	captured := sv.meta.SampleRate()
	sopt := stream.Options{
		Memory: mem, RefillWindow: opt.RefillWindow, Speed: opt.Speed,
		Survey: sv.survey, ColdStart: opt.ColdStart,
		NoLiveEvictions: evictedKnown && liveEvicted == 0,
		// The trace already holds only the captured fraction, and samples nest.
		SampleRate: sv.rate,
	}
	setting := func(v int, key string) int {
		if m, ok := sv.meta.Float(key); ok && v == 0 {
			return int(m)
		}
		return v
	}
	base := sim.Config{
		WarmSize: warmSize(sv.meta),
		Memory:   mem, SampleRate: sv.rate, IgnoreTTL: opt.IgnoreTTL, Seed: opt.Seed,
		Samples:         setting(opt.Samples, "maxmemory_samples"),
		LFULogFactor:    setting(opt.LFULogFactor, "lfu_log_factor"),
		LFUDecayMinutes: setting(opt.LFUDecayMinutes, "lfu_decay_time"),
	}
	warmAt := int64(float64(sv.events) * opt.Warmup)

	// Second pass: an unlimited cache with and without expiry.
	free := base
	free.Policy = sim.NoEviction
	blind := free
	blind.IgnoreTTL = true
	unl, noTTL := sim.New(free), sim.New(blind)
	a, st, err := pass(open, sopt, warmAt, opt.Parallel, []*sim.Sim{unl, noTTL})
	if err != nil {
		return nil, err
	}
	// Annotator.Reads counts only captured reads, so the correction compares
	// against the captured fraction.
	rel := sv.rate / captured
	res := &Result{
		Tool: "redis-rightsize", Events: sv.events, Reads: int64(float64(sv.reads) / captured), Keys: sv.keys,
		DurationSec: float64(sv.last-sv.first) / 1e6 / opt.Speed,
		SampleRate:  sv.rate, SampledKeys: a.Keys(), Warmup: opt.Warmup, Memory: mem,
		Footprint: unl.Stats.PeakMemory, NoTTLFootprint: noTTL.Stats.PeakMemory,
		BestHitRate: st.hitRate(unl.Stats, rel),
	}
	res.BestHigh = min(res.BestHitRate+share(unl.Stats.MaybeHits, unl.Stats), 1)
	if st.reads > 0 {
		res.ColdReads = float64(st.cold) / float64(st.reads)
		res.WarmReads = float64(st.warm) / float64(st.reads)
	}

	sizes := opt.Sizes
	if len(sizes) == 0 {
		sizes = Sizes(mem.Baseline, res.Footprint, opt.Points)
	}
	sort.Slice(sizes, func(i, j int) bool { return sizes[i] < sizes[j] })
	var sims []*sim.Sim
	for _, p := range opt.Policies {
		for i, size := range sizes {
			c := base
			c.Policy, c.MaxMemory, c.Seed = p, size, opt.Seed+uint64(i)
			sims = append(sims, sim.New(c))
		}
	}
	var liveSim *sim.Sim
	if l := liveFrom(sv.meta, st.warmTime); l != nil {
		c := base
		c.Policy, c.MaxMemory = sim.Policy(l.Policy), l.MaxMemory
		liveSim = sim.New(c)
		sims = append(sims, liveSim)
		res.Live = l
	}
	if _, st, err = pass(open, sopt, warmAt, opt.Parallel, sims); err != nil {
		return nil, err
	}
	if liveSim != nil {
		res.Live.Predicted = st.hitRate(liveSim.Stats, rel)
	}
	res.Target = opt.Target
	if res.Target <= 0 {
		res.Target = max(res.BestHitRate-opt.Tolerance, 0)
	}
	i := 0
	for _, p := range opt.Policies {
		c := Curve{Policy: p}
		for _, size := range sizes {
			s := sims[i].Stats
			i++
			c.Points = append(c.Points, Point{
				MaxMemory: size, HitRate: st.hitRate(s, rel),
				Low:      max(st.hitRate(s, rel)-share(s.MaybeMisses, s), 0),
				High:     min(st.hitRate(s, rel)+share(s.MaybeHits, s), 1),
				Evicted:  int64(float64(s.Evicted) / sv.rate),
				Rejected: int64(float64(s.Rejected) / sv.rate),
				RawHits:  s.Hits, RawReads: s.Hits + s.Misses,
			})
		}
		// Sampling noise can make a curve dip, so ask for a size from which the
		// target holds at every larger size.
		for j := len(c.Points) - 1; j >= 0 && c.Points[j].HitRate >= res.Target; j-- {
			c.Recommended = &c.Points[j]
		}
		res.Curves = append(res.Curves, c)
	}
	res.warn(a, sv, opt)
	return res, nil
}

// warmSize is the memory the traced server had for the keys it held.
func warmSize(m trace.Meta) int64 {
	limit, _ := m.Float("live_maxmemory")
	evicted, known := m.Float("live_evicted_keys")
	// A server that evicted was at its limit; one that did not held everything
	// in what it used.
	if used, ok := m.Float("live_used_memory"); ok && (limit == 0 || known && evicted == 0 && used < limit) {
		return int64(used)
	}
	return int64(limit)
}

// Survey reads a whole trace for stream.Options, with every key.
func Survey(open Source, window int64) (*stream.Survey, error) {
	sv, err := scan(open, math.MaxInt, 1, window)
	if err != nil {
		return nil, err
	}
	return sv.survey, nil
}

// Sizes spaces n sizes geometrically from 2% of the footprint to just over it.
func Sizes(baseline, footprint int64, n int) []int64 {
	data := float64(max(footprint-baseline, 1<<16))
	out := make([]int64, n)
	for i := range out {
		frac := 1.05
		if n > 1 {
			frac = 0.02 * math.Pow(1.05/0.02, float64(i)/float64(n-1))
		}
		out[i] = baseline + int64(data*frac)
	}
	return out
}

// liveFrom reads what the server counted from the given time to the end of the
// capture, or over the whole capture if it left no running totals.
func liveFrom(m trace.Meta, from int64) *Live {
	hits, ok1 := m.Float("live_hits")
	misses, ok2 := m.Float("live_misses")
	if !ok1 || !ok2 || hits+misses == 0 {
		return nil
	}
	p, err := sim.ParsePolicy(m["live_policy"])
	if err != nil {
		return nil
	}
	var h0, m0, h1, m1 int64
	started := false
	for _, f := range strings.Fields(m["live_samples"]) {
		var t, h, mi int64
		if n, _ := fmt.Sscanf(f, "%d:%d:%d", &t, &h, &mi); n != 3 {
			continue
		}
		if t <= from {
			h0, m0, started = h, mi, true
		}
		h1, m1 = h, mi
	}
	if started && h1 >= h0 && m1 >= m0 && h1+m1 > h0+m0 {
		hits, misses = float64(h1-h0), float64(m1-m0)
	}
	mm, _ := m.Float("live_maxmemory")
	ev, _ := m.Float("live_evicted_keys")
	return &Live{MaxMemory: int64(mm), Policy: string(p), HitRate: hits / (hits + misses), Evicted: int64(ev)}
}

func (r *Result) warn(a *stream.Annotator, sv *survey, opt Options) {
	add := func(f string, v ...any) { r.Warnings = append(r.Warnings, fmt.Sprintf(f, v...)) }
	if ev, ok := sv.meta.Float("live_evicted_keys"); r.ColdReads > 0.02 && !(ok && ev == 0) {
		add("%.0f%% of counted reads were the first of their key and missed on the recorded server. A larger cache might still have held some of those keys, so above your current size the hit rate could be up to that much higher: record for longer.", r.ColdReads*100)
	}
	if r.WarmReads > 0.05 {
		add("%.0f%% of counted reads were the first of their key and hit something cached before the recording. Whether a smaller cache would have held it is an estimate: record for longer to rely on sizes below your current one.", r.WarmReads*100)
	}
	if r.SampledKeys < 5000 && r.SampleRate < 1 {
		add("only %d keys were simulated; raise the sample rate for a steadier estimate.", r.SampledKeys)
	}
	if a.UnsizedOps > 0 {
		add("%d updates touched keys of unknown size; the mean key size was used.", a.UnsizedOps)
	}
	if v, err := strconv.ParseInt(sv.meta["unmodelled_commands"], 10, 64); err == nil && v > 0 {
		add("%d commands were not modelled (%s).", v, sv.meta["unmodelled_names"])
	}
	if v, err := strconv.ParseInt(sv.meta["other_db_commands"], 10, 64); err == nil && v > 0 {
		add("the traffic uses more than one database. Keys are kept apart, but Redis samples each database separately when evicting; this simulates one pool.")
	}
	for _, c := range r.Curves {
		if c.Recommended == nil {
			add("%s never reaches the %.2f%% target at the sizes simulated.", c.Policy, r.Target*100)
		}
	}
}
