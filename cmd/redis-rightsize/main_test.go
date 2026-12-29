package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
)

func cli(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = run(context.Background(), args, &out, &errOut)
	return out.String(), errOut.String(), err
}

func TestGenerateAnalyzeReport(t *testing.T) {
	dir := t.TempDir()
	tr, html := filepath.Join(dir, "t.csv.gz"), filepath.Join(dir, "r.html")
	if _, _, err := cli(t, "generate", "-workload", "ttl", "-requests", "60000", "-keys", "8000", "-o", tr); err != nil {
		t.Fatal(err)
	}
	out, _, err := cli(t, "analyze", tr, "-policies", "allkeys-lru,allkeys-lfu,volatile-ttl,noeviction", "-points", "8", "-target", "30%", "-html", html)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"distinct keys", "volatile-ttl", "smallest that keeps 30.00%", "writes refused"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	page, err := os.ReadFile(html)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(page, []byte("noeviction</th>")) || bytes.Contains(page, []byte("ZgotmplZ")) || bytes.Contains(page, []byte("src=")) {
		t.Error("the report is incomplete, unsafe or loads something")
	}
	js, _, err := cli(t, "analyze", "-json", "-", tr)
	if err != nil {
		t.Fatal(err)
	}
	var r analyze.Result
	if err := json.Unmarshal([]byte(js), &r); err != nil {
		t.Fatal(err)
	}
	for _, c := range r.Curves {
		if len(c.Points) != 24 || c.Recommended == nil {
			t.Errorf("%s: %d points, recommended %v", c.Policy, len(c.Points), c.Recommended)
		}
	}
}

func TestBadUsage(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	for _, args := range [][]string{
		{}, {"frobnicate"}, {"analyze"}, {"analyze", missing}, {"analyze", missing, "extra"},
		{"analyze", missing, "-policies", "lru"}, {"analyze", missing, "-target", "0"}, {"analyze", missing, "-target", "NaN"},
		{"analyze", missing, "-sizes", "12parsecs"}, {"analyze", missing, "-warmup", "1"}, {"analyze", missing, "-on-miss", "x"},
		{"analyze", missing, "-speed", "0"}, {"capture", "-sample", "0"}, {"capture", "-url", "ftp://x"}, {"capture", "-duration", "0s"},
		{"generate", "-workload", "x"}, {"import", missing}, {"import", missing, "-format", "x"},
	} {
		if _, _, err := cli(t, args...); err == nil {
			t.Errorf("%q succeeded", args)
		}
	}
}

func TestParseBytes(t *testing.T) {
	for in, want := range map[string]int64{"100": 100, "1kb": 1024, "1k": 1000, "1.5gb": 3 << 29, " 512MB ": 512 << 20, "2 g": 2e9} {
		if got, err := parseBytes(in); err != nil || got != want {
			t.Errorf("%q: %d %v", in, got, err)
		}
	}
}
