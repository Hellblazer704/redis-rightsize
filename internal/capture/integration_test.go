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

// TestCaptureOfAWarmServer starts recording a server that has been in use for a
// while, which is how the tool is normally run. Reads of keys that were cached
// earlier hit, and no write in the trace explains why.
func TestCaptureOfAWarmServer(t *testing.T) {
	for name, limit := range map[string]string{"evicting": "4000000", "without a limit": "0"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := redistest.Start(t, "--maxmemory", limit, "--maxmemory-policy", "allkeys-lru")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			appErr := make(chan error, 1)
			conn, missing := redistest.Dial(t, s), redistest.Dial(t, s)
			go func() { appErr <- app(ctx, conn) }()
			go func() { // looks for keys that nobody ever creates
				for i := 0; ctx.Err() == nil; i++ {
					missing.Do("GET", fmt.Sprintf("%s:missing:%d", secret, i%50))
					time.Sleep(time.Millisecond)
				}
			}()
			time.Sleep(3 * time.Second)
			path := filepath.Join(t.TempDir(), "t.csv.gz")
			w, err := trace.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			sum, err := Run(context.Background(), Options{Server: s.Options, Duration: 4 * time.Second, SampleRate: 1, ProbeRate: 5000, MaxBacklog: 64 << 20}, w)
			cancel()
			if err := errors.Join(err, <-appErr, w.Close()); err != nil {
				t.Fatal(err)
			}
			if sum.Probed == 0 {
				t.Error("nothing was probed")
			}
			res, err := analyze.Run(analyze.File(path), analyze.Options{RefillWindow: 1_000_000, Warmup: 0.1, Policies: []sim.Policy{sim.AllKeysLRU}, Points: 2})
			if err != nil {
				t.Fatal(err)
			}
			if res.WarmReads == 0 {
				t.Error("no read was recognised as a hit on an older key")
			}
			t.Logf("predicted %.4f, live %.4f; first reads: %.3f hit, %.3f missed; evicted %d", res.Live.Predicted, res.Live.HitRate, res.WarmReads, res.ColdReads, res.Live.Evicted)
			if d := math.Abs(res.Live.Predicted - res.Live.HitRate); d > 0.03 {
				t.Errorf("predicted %.4f at the live setting, server reported %.4f", res.Live.Predicted, res.Live.HitRate)
			}
		})
	}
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
	why := control(ctx, ctl, Options{MaxBacklog: 4 << 20}, id, nil, nil, new(int64), new(lookups), new([]string))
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
