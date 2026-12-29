// Package redistest starts private redis-server processes for tests.
package redistest

import (
	"context"
	"os"
	"os/exec"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/replay"
	"github.com/Hellblazer704/redis-rightsize/internal/resp"
)

// Binary returns the redis-server to use, from $REDIS_SERVER or the PATH. The
// test is skipped without one, unless $REQUIRE_REDIS is set, as it is in CI.
func Binary(t testing.TB) string {
	t.Helper()
	name := os.Getenv("REDIS_SERVER")
	if name == "" {
		name = "redis-server"
	}
	path, err := exec.LookPath(name)
	if err != nil {
		if os.Getenv("REQUIRE_REDIS") != "" {
			t.Fatal(err)
		}
		t.Skip("redis-server not found")
	}
	return path
}

// Start runs a server for the length of the test.
func Start(t testing.TB, args ...string) *replay.Server {
	t.Helper()
	s, err := replay.StartServer(context.Background(), Binary(t), args...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s
}

// Dial connects for the length of the test.
func Dial(t testing.TB, s *replay.Server) *resp.Conn {
	t.Helper()
	c, err := resp.Dial(context.Background(), s.Options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}
