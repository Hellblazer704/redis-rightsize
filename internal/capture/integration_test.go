package capture

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
	"github.com/Hellblazer704/redis-rightsize/internal/redistest"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
	"github.com/Hellblazer704/redis-rightsize/internal/sim"
	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

const secret = "s3cr3t"

// app is a small cache-aside client: strings with a TTL, and some hashes.
func app(ctx context.Context, c *resp.Conn) error {
	rng := rand.New(rand.NewPCG(4, 4))
	z := rand.NewZipf(rng, 1.1, 5, 20000)
	for ctx.Err() == nil {
		id := z.Uint64()
		if id%5 == 0 {
			key := fmt.Sprintf("%s:hash:%d", secret, id)
			v, err := c.Do("HGET", key, "f")
			if err != nil {
				return err
			}
			if v == nil {
				if _, err := c.Do("HSET", key, "f", strings.Repeat(secret, 30), "g", "1"); err != nil {
					return err
				}
			}
			continue
		}
		key := fmt.Sprintf("%s:string:%d", secret, id)
		v, err := c.Do("GET", key)
		if err != nil {
			return err
		}
		if v == nil {
			if _, err := c.Do("SET", key, strings.Repeat(secret, 1+int(id%200)), "PX", "2000"); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestCaptureThenAnalyze(t *testing.T) {
	s := redistest.Start(t, "--maxmemory", "4000000", "--maxmemory-policy", "allkeys-lru")
	conn := redistest.Dial(t, s)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := filepath.Join(t.TempDir(), "t.csv.gz")
	w, err := trace.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	appErr := make(chan error, 1)
	go func() {
		time.Sleep(200 * time.Millisecond) // let MONITOR attach before the first command
		appErr <- app(ctx, conn)
	}()
	sum, err := Run(context.Background(), Options{Server: s.Options, Duration: 4 * time.Second, SampleRate: 1, ProbeRate: 5000, MaxBacklog: 64 << 20}, w)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := errors.Join(<-appErr, w.Close()); err != nil {
		t.Fatal(err)
	}
	if sum.Malformed != 0 || sum.Stopped != "" || sum.Probed == 0 {
		t.Errorf("summary %+v", sum)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(secret)) {
		t.Error("the trace contains a key name or a value")
	}

	res, err := analyze.Run(analyze.File(path), analyze.Options{RefillWindow: 1_000_000, Policies: []sim.Policy{sim.AllKeysLRU}, Points: 4})
	if err != nil {
		t.Fatal(err)
	}
	if res.Live == nil {
		t.Fatal("no live figures")
	}
	reads := float64(sum.LiveHits + sum.LiveMis)
	if d := math.Abs(float64(res.Reads)-reads) / reads; d > 0.01 {
		t.Errorf("the trace has %d reads, the server counted %.0f", res.Reads, reads)
	}
	// The server started empty with the capture, so the two must agree.
	if d := math.Abs(res.Live.Predicted - res.Live.HitRate); d > 0.03 {
		t.Errorf("predicted %.4f at the live setting, server reported %.4f", res.Live.Predicted, res.Live.HitRate)
	}
	t.Logf("%d commands; predicted %.4f, live %.4f; evicted %d; memory model %+v", sum.Commands, res.Live.Predicted, res.Live.HitRate, res.Live.Evicted, res.Memory)
}

func TestCaptureStopsBeforeFloodingTheServer(t *testing.T) {
	s := redistest.Start(t)
	ctl, mon, load := redistest.Dial(t, s), redistest.Dial(t, s), redistest.Dial(t, s)
	id, err := mon.Do("CLIENT", "ID")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mon.Do("MONITOR"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		val := strings.Repeat("v", 100_000)
		for ctx.Err() == nil { // mon is never read, so its buffer grows
			if _, err := load.Do("SET", "k", val); err != nil {
				return
			}
		}
	}()
	why := control(ctx, ctl, Options{MaxBacklog: 4 << 20}, id, nil, nil, new(int64), new([]string))
	if !strings.Contains(why, "buffering") {
		t.Errorf("control returned %q", why)
	}
}

func TestCaptureReportsUnreachableServer(t *testing.T) {
	w, err := trace.Create(filepath.Join(t.TempDir(), "t"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	_, err = Run(context.Background(), Options{Server: resp.Options{Network: "unix", Addr: "/nonexistent.sock"}, Duration: time.Second, SampleRate: 1}, w)
	if err == nil || !strings.Contains(err.Error(), "connect") {
		t.Errorf("got %v", err)
	}
}
