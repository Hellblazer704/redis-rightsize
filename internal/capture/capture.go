// Package capture records a live server's traffic as a trace.
//
// It uses MONITOR, which every Redis-compatible server has, and only read-only
// commands besides. Key names are hashed and values are reduced to their
// length before anything reaches the disk.
package capture

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/command"
	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// DefaultProbeRate is enough probes for most servers at a small cost.
const DefaultProbeRate = 500

// Options control a capture.
type Options struct {
	Server     resp.Options
	Duration   time.Duration
	SampleRate float64
	MaxEvents  int64
	// ProbeRate caps MEMORY USAGE calls per second; 0 disables them.
	ProbeRate int
	// MaxBacklog stops the capture when the server is holding this many bytes
	// of MONITOR output for us. MONITOR clients have no output buffer limit by
	// default, so a slow reader would otherwise eat the memory being measured.
	MaxBacklog int64
	Log        io.Writer
}

// Summary describes a finished capture.
type Summary struct {
	Commands, Events  int64
	Elapsed           time.Duration
	Malformed         int64
	Unmodelled        map[string]int64
	Probed            int64
	Stopped           string // why it ended early, if it did
	LiveHits, LiveMis int64
}

type probe struct {
	key  []byte
	hash uint64
	db   int
	obs  *model.Observation // set when the size is already known
}

type probed struct {
	probe
	usage int64
	ttl   int64 // as PTTL gives it: milliseconds left, or -1 for none
}

// settle is how long a read key is left alone before it is probed. A miss is
// refilled in that time, and the refill tells the trace all there is to know.
const settle = 250_000 // microseconds

// Run captures to w until the duration passes or ctx is cancelled.
func Run(ctx context.Context, opt Options, w *trace.Writer) (*Summary, error) {
	if opt.SampleRate <= 0 || opt.SampleRate > 1 {
		return nil, errors.New("sample rate must be above 0 and at most 1")
	}
	ctl, err := resp.Dial(ctx, opt.Server)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer ctl.Close()
	before, err := ctl.Info("server", "memory", "stats", "replication", "cluster")
	if err != nil {
		return nil, fmt.Errorf("INFO: %w", err)
	}
	meta := serverMeta(ctl, before)
	meta["sample_rate"] = strconv.FormatFloat(opt.SampleRate, 'g', -1, 64)
	if before["cluster_enabled"] == "1" && opt.Log != nil {
		fmt.Fprintln(opt.Log, "note: this is one node of a cluster; the result covers this node's slots only")
	}

	mon, err := resp.Dial(ctx, opt.Server)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer mon.Close()
	monID, _ := mon.Do("CLIENT", "ID")
	if _, err := mon.Do("MONITOR"); err != nil {
		return nil, fmt.Errorf("MONITOR refused (some managed services disable it): %w", err)
	}

	runCtx, cancel := context.WithTimeout(ctx, opt.Duration)
	defer cancel()
	// Unblock the reader when time is up, even if no traffic arrives.
	stop := context.AfterFunc(runCtx, func() { mon.SetReadDeadline(time.Now()) })
	defer stop()

	probes := make(chan probe, 1024)
	results := make(chan probed, 1024)
	var stopped string
	// Client buffers count towards maxmemory. The least seen while traffic
	// flows is the working level; more is backlog that this capture causes.
	var clients int64
	var own lookups
	var samples []string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(results)
		if why := control(runCtx, ctl, opt, monID, probes, results, &clients, &own, &samples); why != "" {
			stopped = why
			cancel()
		}
	}()

	start := time.Now()
	sum := &Summary{Unmodelled: map[string]int64{}}
	rec := &recorder{w: w, opt: opt, sum: sum, seen: map[uint64]state{}, probes: probes, firstDB: -1}
	err = rec.loop(mon, results)
	sum.Elapsed = time.Since(start)
	cancel()
	wg.Wait()
	for p := range results {
		if e := rec.sized(p); e != nil {
			err = errors.Join(err, e)
		}
	}
	sum.Stopped = stopped
	if err != nil {
		return sum, err
	}
	after, err := ctl.Info("server", "stats", "memory", "latencystats")
	if err != nil {
		return sum, fmt.Errorf("INFO after the capture: %w", err)
	}
	delta := func(k string) int64 { return num(after, k) - num(before, k) }
	sum.LiveHits, sum.LiveMis = delta("keyspace_hits")-own.hits, delta("keyspace_misses")-own.misses
	if sum.LiveHits >= 0 && sum.LiveMis >= 0 { // negative after CONFIG RESETSTAT
		meta["live_hits"] = strconv.FormatInt(sum.LiveHits, 10)
		meta["live_misses"] = strconv.FormatInt(sum.LiveMis, 10)
		// Running totals let the analysis compare the same stretch of time that it
		// counts, leaving out its warm-up.
		samples = append(samples, own.sample(after))
		meta["live_samples"] = strings.Join(samples, " ")
		meta["live_evicted_keys"] = strconv.FormatInt(delta("evicted_keys"), 10)
	}
	if base := num(before, "used_memory_startup"); base > 0 {
		base += clients + model.Histograms(after)*model.HistogramBytes
		meta["baseline_bytes"] = strconv.FormatInt(base, 10)
	}
	meta["live_used_memory"] = after["used_memory"]
	meta["mem_fragmentation_ratio"] = after["mem_fragmentation_ratio"]
	if q, perKey, ok := model.Calibrate(rec.obs); ok {
		meta["alloc_quantum"] = strconv.Itoa(q)
		meta["per_key_correction"] = strconv.Itoa(perKey)
	}
	var other int64
	names := make([]string, 0, len(sum.Unmodelled))
	for n, c := range sum.Unmodelled {
		other += c
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool { return sum.Unmodelled[names[i]] > sum.Unmodelled[names[j]] })
	meta["unmodelled_commands"] = strconv.FormatInt(other, 10)
	meta["unmodelled_names"] = strings.Join(names[:min(len(names), 5)], " ")
	meta["other_db_commands"] = strconv.FormatInt(rec.otherDB, 10)
	return sum, w.Meta(meta)
}

// lookups counts our own PTTL calls, which Redis includes in keyspace_hits and
// keyspace_misses.
type lookups struct{ hits, misses int64 }

func (l lookups) sample(info map[string]string) string {
	return fmt.Sprintf("%s:%d:%d", info["server_time_usec"], num(info, "keyspace_hits")-l.hits, num(info, "keyspace_misses")-l.misses)
}

func num(m map[string]string, k string) int64 {
	v, _ := strconv.ParseInt(m[k], 10, 64)
	return v
}

func serverMeta(c *resp.Conn, info map[string]string) trace.Meta {
	m := trace.Meta{
		"redis_version":  info["redis_version"],
		"live_policy":    info["maxmemory_policy"],
		"live_maxmemory": info["maxmemory"],
	}
	// CONFIG is often disabled on managed servers; defaults apply then.
	for _, name := range []string{"maxmemory-samples", "lfu-log-factor", "lfu-decay-time"} {
		if v, err := c.Do("CONFIG", "GET", name); err == nil {
			if kv, _ := v.([]any); len(kv) == 2 {
				if b, _ := kv[1].([]byte); b != nil {
					m[strings.ReplaceAll(name, "-", "_")] = string(b)
				}
			}
		}
	}
	return m
}

// overhead is the memory held by clients and scripts, or 0 if the server will
// not say.
func overhead(c *resp.Conn) (total int64) {
	v, err := c.Do("MEMORY", "STATS")
	if err != nil {
		return 0
	}
	kv, _ := v.([]any)
	for i := 0; i+1 < len(kv); i += 2 {
		name, _ := kv[i].([]byte)
		n, ok := kv[i+1].(int64)
		if ok && (string(name) == "clients.normal" || string(name) == "lua.caches" || string(name) == "functions.caches") {
			total += n
		}
	}
	return total
}

// control owns the second connection: it probes key sizes and watches how far
// behind the MONITOR reader is.
func control(ctx context.Context, c *resp.Conn, opt Options, monID any, probes <-chan probe, results chan<- probed, clients *int64, own *lookups, samples *[]string) string {
	id, _ := monID.(int64)
	every, next := max(opt.Duration/50, time.Second), time.Now()
	watch := time.NewTicker(250 * time.Millisecond)
	defer watch.Stop()
	var tick <-chan time.Time
	if opt.ProbeRate > 0 {
		t := time.NewTicker(time.Second / time.Duration(opt.ProbeRate))
		defer t.Stop()
		tick = t.C
	}
	db := opt.Server.DB
	for {
		select {
		case <-ctx.Done():
			return ""
		case <-watch.C:
			if now := time.Now(); now.After(next) {
				next = now.Add(every)
				if info, err := c.Info("server", "stats"); err == nil && info["server_time_usec"] != "" {
					*samples = append(*samples, own.sample(info))
				}
			}
			if n := overhead(c); n > 0 && (*clients == 0 || n < *clients) {
				*clients = n
			}
			if id == 0 || opt.MaxBacklog <= 0 {
				continue
			}
			text, err := c.Text("CLIENT", "LIST", "ID", strconv.FormatInt(id, 10))
			if err != nil {
				var re resp.Error
				if errors.As(err, &re) { // before 6.2, or denied by an ACL
					id = 0
					continue
				}
				return "lost the control connection: " + err.Error()
			}
			for _, f := range strings.Fields(text) {
				if v, ok := strings.CutPrefix(f, "omem="); ok {
					if n, _ := strconv.ParseInt(v, 10, 64); n > opt.MaxBacklog {
						return fmt.Sprintf("the server was buffering %d MB of MONITOR output; stopped to protect it", n>>20)
					}
				}
			}
		case <-tick:
			var p probe
			select {
			case p = <-probes:
			default:
				continue
			}
			if p.db != db {
				if _, err := c.Do("SELECT", strconv.Itoa(p.db)); err != nil {
					continue
				}
				db = p.db
			}
			v, err := c.Do("MEMORY", "USAGE", string(p.key))
			// A nil reply leaves n at 0: there is no such key.
			if n, ok := v.(int64); err == nil && (ok || v == nil) {
				var ttl int64
				if ok && p.obs == nil {
					if v, err := c.Do("PTTL", string(p.key)); err == nil {
						if ttl, _ = v.(int64); ttl == -2 { // gone in the meantime
							own.misses++
							n, ttl = 0, 0
						} else {
							own.hits++
						}
					}
				}
				select {
				case results <- probed{p, n, ttl}:
				case <-ctx.Done():
					return ""
				}
			}
		}
	}
}

type recorder struct {
	w       *trace.Writer
	opt     Options
	sum     *Summary
	seen    map[uint64]state // sampled keys
	waiting []waiting        // reads, oldest first, whose key may be about to be written
	probes  chan<- probe
	obs     []model.Observation
	asked   int
	firstDB int
	otherDB int64
	last    int64
}

const calibrationKeys = 200

// state is what is known about a key's size.
type state uint8

const (
	unseen  state = iota
	delayed       // read; a probe follows unless a write comes first
	settled       // the size is known or has been asked for
	missing       // a probe found no such key
)

type waiting struct {
	probe
	since int64
}

// maxWaiting bounds the memory for delayed probes.
const maxWaiting = 1 << 18

func (r *recorder) loop(mon *resp.Conn, results <-chan probed) error {
	var parser command.Parser
	var line command.Line
	var ops []command.KeyOp
	for {
		b, err := mon.ReadLine()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return nil
			}
			return fmt.Errorf("MONITOR stream ended: %w", err)
		}
		if err := parser.Parse(b, &line); err != nil {
			r.sum.Malformed++
			continue
		}
		r.sum.Commands++
		r.last = line.Time
		var known bool
		ops, known = command.Classify(ops[:0], line.Args, line.Time)
		if !known {
			name := strings.ToUpper(string(line.Args[0]))
			if len(r.sum.Unmodelled) < 100 || r.sum.Unmodelled[name] > 0 {
				r.sum.Unmodelled[name]++
			}
			continue
		}
		if len(ops) > 0 {
			if r.firstDB < 0 {
				r.firstDB = line.DB
			}
			if line.DB != r.firstDB {
				r.otherDB++
			}
		}
		r.release()
		for i := range ops {
			if err := r.record(&ops[i], &line); err != nil {
				return err
			}
		}
		for more := true; more; {
			select {
			case p, ok := <-results:
				if !ok {
					results = nil
					more = false
				} else if err := r.sized(p); err != nil {
					return err
				}
			default:
				more = false
			}
		}
		if r.opt.MaxEvents > 0 && r.sum.Events >= r.opt.MaxEvents {
			return nil
		}
	}
}

func (r *recorder) record(op *command.KeyOp, l *command.Line) error {
	hash := trace.HashKey(op.Key)
	if l.DB != 0 {
		hash = trace.Mix(hash ^ uint64(l.DB))
	}
	if op.Op != trace.OpFlush {
		if !trace.Sampled(hash, r.opt.SampleRate) {
			return nil
		}
		r.request(op, l, hash)
	}
	r.sum.Events++
	return r.w.Write(&trace.Event{Time: l.Time, Key: hash, TTL: op.TTL, ValueLen: uint32(op.ValueLen),
		KeyLen: uint32(len(op.Key)), Op: op.Op, Flags: op.Flags})
}

// request asks for a key's size when the traffic does not reveal it, and for a
// few keys where it does, to calibrate the memory model.
func (r *recorder) request(op *command.KeyOp, l *command.Line, hash uint64) {
	st := r.seen[hash]
	if st == settled || r.opt.ProbeRate <= 0 {
		return
	}
	p := probe{hash: hash, db: l.DB}
	switch op.Op {
	case trace.OpWrite:
		r.seen[hash] = settled
		if r.asked >= calibrationKeys {
			return
		}
		p.obs = &model.Observation{KeyLen: len(op.Key), ValueLen: op.ValueLen, Int: op.Flags&trace.FlagInt != 0}
	case trace.OpRead:
		if st == unseen && len(r.waiting) < maxWaiting {
			r.seen[hash] = delayed
			p.key = append([]byte(nil), op.Key...)
			r.waiting = append(r.waiting, waiting{p, l.Time})
		}
		return
	case trace.OpUpdate:
	default:
		return
	}
	p.key = append([]byte(nil), op.Key...)
	r.ask(p)
}

// ask queues a probe, unless the prober is behind.
func (r *recorder) ask(p probe) bool {
	select {
	case r.probes <- p:
		r.seen[p.hash] = settled
		if p.obs != nil {
			r.asked++
		}
		return true
	default:
		return false
	}
}

// release sends the probes whose keys have not been written since their read.
func (r *recorder) release() {
	for len(r.waiting) > 0 && r.last-r.waiting[0].since > settle {
		if p := r.waiting[0].probe; r.seen[p.hash] == delayed && !r.ask(p) {
			return
		}
		r.waiting[0] = waiting{}
		r.waiting = r.waiting[1:]
	}
}

func (r *recorder) sized(p probed) error {
	r.sum.Probed++
	if p.usage == 0 {
		if p.obs != nil {
			return nil
		}
		r.seen[p.hash] = missing // an update that creates it will ask again
	} else if p.obs != nil {
		p.obs.Usage = int(p.usage)
		r.obs = append(r.obs, *p.obs)
		return nil
	}
	return r.w.Write(&trace.Event{Time: r.last, Key: p.hash, KeyLen: uint32(len(p.key)), ValueLen: uint32(p.usage), TTL: p.ttl, Op: trace.OpSize})
}
