// Package replay measures hit rates by driving a real redis-server with a
// trace, so that predictions can be checked rather than trusted.
package replay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Hellblazer704/redis-rightsize/internal/model"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
)

// Server is a private redis-server on a unix socket in a temporary directory.
// It listens on no TCP port and persists nothing.
type Server struct {
	cmd     *exec.Cmd
	dir     string
	done    chan struct{}
	Options resp.Options
	Version string
}

// StartServer launches binary with extra configuration arguments.
func StartServer(ctx context.Context, binary string, args ...string) (*Server, error) {
	dir, err := os.MkdirTemp("", "rightsize-")
	if err != nil {
		return nil, err
	}
	sock := filepath.Join(dir, "redis.sock")
	base := []string{"--port", "0", "--unixsocket", sock, "--save", "", "--appendonly", "no",
		"--dir", dir, "--logfile", filepath.Join(dir, "redis.log"), "--daemonize", "no"}
	cmd := exec.Command(binary, append(base, args...)...)
	if err := cmd.Start(); err != nil {
		os.RemoveAll(dir)
		return nil, fmt.Errorf("start %s: %w", binary, err)
	}
	s := &Server{cmd: cmd, dir: dir, done: make(chan struct{}), Options: resp.Options{Network: "unix", Addr: sock}}
	go func() {
		cmd.Wait()
		close(s.done)
	}()
	for deadline := time.Now().Add(10 * time.Second); ; {
		c, err := resp.Dial(ctx, s.Options)
		if err == nil {
			info, err := c.Info("server")
			c.Close()
			if err == nil {
				s.Version = "redis " + info["redis_version"]
				if v := info["valkey_version"]; v != "" {
					s.Version = "valkey " + v
				}
				return s, nil
			}
		}
		select {
		case <-s.done:
			log, _ := os.ReadFile(filepath.Join(dir, "redis.log"))
			s.Stop()
			return nil, fmt.Errorf("%s exited at start-up: %s", binary, strings.TrimSpace(string(log)))
		case <-ctx.Done():
			s.Stop()
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			s.Stop()
			return nil, errors.New("redis-server did not become ready within 10s")
		}
	}
}

// Stop kills the server and removes its directory.
func (s *Server) Stop() {
	s.cmd.Process.Kill()
	<-s.done
	os.RemoveAll(s.dir)
}

// Calibrate learns the memory model of a server that holds no keys. It writes
// probe keys and flushes them, so it must only be given a private server.
func Calibrate(c *resp.Conn) (model.Memory, error) {
	var obs []model.Observation
	for i := range 40 {
		key := fmt.Sprintf("cal:%0*d", 4+i, i)
		val := strings.Repeat("x", 1+i*i)
		if _, err := c.Do("SET", key, val); err != nil {
			return model.Memory{}, err
		}
		v, err := c.Do("MEMORY", "USAGE", key)
		if err != nil {
			return model.Memory{}, err
		}
		n, _ := v.(int64)
		obs = append(obs, model.Observation{KeyLen: len(key), ValueLen: len(val), Usage: int(n)})
	}
	if _, err := c.Do("FLUSHALL"); err != nil {
		return model.Memory{}, err
	}
	// Forget the commands used so far: each keeps a latency histogram.
	if _, err := c.Do("CONFIG", "RESETSTAT"); err != nil {
		return model.Memory{}, err
	}
	// Grow the client's buffers to their working size before reading the
	// baseline, since they count towards used_memory.
	for range 4 * Depth {
		c.Send("GET", "cal:missing")
	}
	if err := c.Flush(); err != nil {
		return model.Memory{}, err
	}
	for range 4 * Depth {
		if _, err := c.Receive(); err != nil {
			return model.Memory{}, err
		}
	}
	info, err := c.Info("latencystats", "memory")
	if err != nil {
		return model.Memory{}, err
	}
	used, err := strconv.ParseInt(info["used_memory"], 10, 64)
	if err != nil {
		return model.Memory{}, errors.New("INFO memory has no used_memory")
	}
	if model.Histograms(info) > 0 {
		used += model.HistogramBytes // for SET, which a replay also runs
	}
	m := model.Memory{Baseline: used}
	m.Quantum, m.PerKey, _ = model.Calibrate(obs)
	return m, nil
}
