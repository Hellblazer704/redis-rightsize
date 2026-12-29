package workload

import (
	"strings"
	"testing"

	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

func TestImportTwitter(t *testing.T) {
	in := "0,a:1,3,249,1,get,0\n0,a:1,3,0,2,add,60\n1,b,1,10,1,incr,0\n1,a:1,3,5,1,cas,30\n2,a:1,3,0,1,delete,0\n2,c,1,0,1,frob,0\n"
	var got []trace.Event
	skipped, err := ImportTwitter(strings.NewReader(in), func(e *trace.Event) error { got = append(got, *e); return nil })
	if err != nil || skipped != 1 || len(got) != 5 {
		t.Fatalf("%d events, %d skipped, %v", len(got), skipped, err)
	}
	if got[0].Op != trace.OpRead || got[0].ValueLen != 249 || got[1].Flags != trace.FlagNX || got[1].TTL != 60_000 || got[1].Time != 500_000 {
		t.Errorf("got %+v", got[:2])
	}
	for i := 1; i < len(got); i++ {
		if got[i].Time < got[i-1].Time {
			t.Error("time goes backwards")
		}
	}
	for _, bad := range []string{"1,2,3\n", "x,k,1,1,1,get,0\n", "1,k,1,1,1,get,-5\n"} {
		if _, err := ImportTwitter(strings.NewReader(bad), func(*trace.Event) error { return nil }); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestGenerateIsDeterministicAndCacheAside(t *testing.T) {
	s := Spec{Name: "t", Requests: 5000, Keys: 500, Alpha: 1, Rate: 1000, ScanEvery: 1000, ScanLen: 100, TTLs: []int64{10, 0}, WriteFraction: 0.1, MeanValue: 50}
	run := func() (out []trace.Event) {
		if err := Generate(s, func(e *trace.Event) error { out = append(out, *e); return nil }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	a, b := run(), run()
	size := map[uint64]uint32{}
	for i := range a {
		if a[i] != b[i] {
			t.Fatal("two runs differ")
		}
		if e := a[i]; e.Op == trace.OpWrite {
			if old, ok := size[e.Key]; ok && old != e.ValueLen {
				t.Fatal("a key changed size")
			}
			size[e.Key] = e.ValueLen
		} else if _, ok := size[e.Key]; !ok && a[i+1].Key != e.Key {
			t.Fatal("a first read was not followed by its refill")
		}
	}
	if err := Generate(Spec{}, nil); err == nil {
		t.Error("an empty spec was accepted")
	}
}
