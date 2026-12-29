package replay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/stream"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// Depth is the most commands in flight. The replay behaves like a cache-aside
// application, so it must see a read's outcome before the key's next command.
const Depth = 32

// Measured is what the server reported for the counted part of a replay.
type Measured struct {
	Hits, Misses int64
	Evicted      int64
	Expired      int64
	Rejected     int64
	UsedMemory   int64
	MaxLag       time.Duration // furthest the replay fell behind the trace
	Elapsed      time.Duration
}

// HitRate is keyspace_hits over all lookups.
func (m Measured) HitRate() float64 {
	if m.Hits+m.Misses == 0 {
		return 0
	}
	return float64(m.Hits) / float64(m.Hits+m.Misses)
}

type pending struct {
	read bool
	ev   stream.Event
}

type client struct {
	c        *resp.Conn
	queue    []pending
	spare    []pending
	inflight []uint32 // per key: epoch of its unanswered read
	epoch    uint32
	missed   []bool
	filler   []byte
	key      []byte
	num      []byte
	rejected int64
}

// Run plays a trace against an empty server at trace speed. warmAt is the
// index of the first counted event.
func Run(ctx context.Context, c *resp.Conn, r *trace.Reader, opt stream.Options, warmAt int64) (*Measured, error) {
	cl := &client{c: c, epoch: 1, filler: []byte(strings.Repeat("x", 1<<16))}
	a := stream.NewAnnotator(opt)
	var in trace.Event
	var ev stream.Event
	var before map[string]string
	m := &Measured{}
	began := time.Now()
	var start time.Time
	for n := int64(0); ; n++ {
		err := r.Next(&in)
		if n == warmAt || err == io.EOF && before == nil {
			if err := cl.sync(); err != nil {
				return nil, err
			}
			if before, err = c.Info("stats"); err != nil {
				return nil, err
			}
			cl.rejected = 0
		}
		if err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		if !a.Annotate(&in, &ev) {
			continue
		}
		if n&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		due := time.Duration(ev.Time) * time.Microsecond
		if start.IsZero() {
			// Begin at the trace's offset within a second, because Redis's LRU
			// clock ticks on whole seconds.
			phase := (due - time.Duration(time.Now().Nanosecond())) % time.Second
			time.Sleep((phase + time.Second) % time.Second)
			start = time.Now().Add(-due)
			began = time.Now()
		}
		if wait := due - time.Since(start); wait > 200*time.Microsecond {
			if err := cl.sync(); err != nil {
				return nil, err
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(due - time.Since(start)):
			}
		} else {
			m.MaxLag = max(m.MaxLag, -wait)
		}
		if err := cl.apply(&ev); err != nil {
			return nil, err
		}
	}
	if err := cl.sync(); err != nil {
		return nil, err
	}
	after, err := c.Info("stats", "memory")
	if err != nil {
		return nil, err
	}
	delta := func(k string) int64 { return field(after, k) - field(before, k) }
	m.Hits, m.Misses = delta("keyspace_hits"), delta("keyspace_misses")
	m.Evicted, m.Expired = delta("evicted_keys"), delta("expired_keys")
	m.UsedMemory, m.Rejected, m.Elapsed = field(after, "used_memory"), cl.rejected, time.Since(began)
	return m, nil
}

func field(m map[string]string, k string) int64 {
	v, _ := strconv.ParseInt(m[k], 10, 64)
	return v
}

func (cl *client) apply(e *stream.Event) error {
	if e.Op != trace.OpFlush {
		for int(e.ID) >= len(cl.missed) {
			cl.missed = append(cl.missed, false)
			cl.inflight = append(cl.inflight, 0)
		}
		if cl.inflight[e.ID] == cl.epoch {
			if err := cl.sync(); err != nil {
				return err
			}
		}
	}
	switch e.Op {
	case trace.OpRead:
		if e.Absent {
			cl.command(e, "DEL")
		}
		cl.command(e, "GET")
		cl.queue[len(cl.queue)-1].read = true
		cl.inflight[e.ID] = cl.epoch
	case trace.OpWrite:
		if e.IsRefill {
			if !cl.missed[e.ID] {
				return nil
			}
			cl.missed[e.ID] = false
		}
		cl.set(e, e.TTL)
	case trace.OpUpdate:
		cl.set(e, trace.KeepTTL)
	case trace.OpDelete:
		cl.command(e, "DEL")
	case trace.OpExpire:
		cl.command(e, "PEXPIRE", strconv.FormatInt(e.TTL, 10))
	case trace.OpPersist:
		cl.command(e, "PERSIST")
	case trace.OpFlush:
		cl.c.Send("FLUSHALL")
		cl.queue = append(cl.queue, pending{})
	}
	if len(cl.queue) >= Depth {
		return cl.sync()
	}
	return nil
}

func (cl *client) command(e *stream.Event, name string, args ...string) {
	cl.c.Begin(2 + len(args))
	cl.c.Arg([]byte(name))
	cl.c.Arg(cl.keyFor(e))
	for _, a := range args {
		cl.c.Arg([]byte(a))
	}
	cl.queue = append(cl.queue, pending{ev: *e})
}

// keyFor builds a unique key of the original length from the key's number.
func (cl *client) keyFor(e *stream.Event) []byte {
	n := max(int(e.KeyLen), 4)
	for len(cl.key) < n {
		cl.key = append(cl.key, 'k')
	}
	binary.BigEndian.PutUint32(cl.key, e.ID)
	return cl.key[:n]
}

func (cl *client) set(e *stream.Event, ttl int64) {
	n := 3
	if ttl > 0 {
		n += 2
	} else if ttl == trace.KeepTTL {
		n++
	}
	cond := e.Flags & (trace.FlagNX | trace.FlagXX)
	if cond != 0 {
		n++
	}
	cl.c.Begin(n)
	cl.c.Arg([]byte("SET"))
	cl.c.Arg(cl.keyFor(e))
	if e.Flags&trace.FlagInt != 0 {
		cl.c.Arg([]byte("123456"))
	} else {
		for len(cl.filler) < int(e.ValueLen) {
			cl.filler = append(cl.filler, cl.filler...)
		}
		cl.c.Arg(cl.filler[:e.ValueLen])
	}
	if ttl > 0 {
		cl.c.Arg([]byte("PX"))
		cl.num = strconv.AppendInt(cl.num[:0], ttl, 10)
		cl.c.Arg(cl.num)
	} else if ttl == trace.KeepTTL {
		cl.c.Arg([]byte("KEEPTTL"))
	}
	if cond&trace.FlagNX != 0 {
		cl.c.Arg([]byte("NX"))
	} else if cond != 0 {
		cl.c.Arg([]byte("XX"))
	}
	cl.queue = append(cl.queue, pending{ev: *e})
}

// sync reads every outstanding reply, and sends the refills that misses call
// for ahead of whatever comes next.
func (cl *client) sync() error {
	for len(cl.queue) > 0 {
		if err := cl.c.Flush(); err != nil {
			return err
		}
		done := cl.queue
		cl.queue = cl.spare[:0]
		cl.epoch++
		for i := range done {
			v, err := cl.c.Receive()
			var re resp.Error
			if errors.As(err, &re) {
				if !strings.HasPrefix(string(re), "OOM") {
					return fmt.Errorf("redis-server refused a command: %w", re)
				}
				cl.rejected++
				continue
			} else if err != nil {
				return err
			}
			if p := &done[i]; p.read {
				cl.missed[p.ev.ID] = v == nil
				if v == nil && p.ev.Refill {
					cl.set(&p.ev, p.ev.TTL)
				}
			}
		}
		cl.spare = done
	}
	return nil
}
