// Package model estimates how many bytes of used_memory a Redis key costs.
//
// Redis enforces maxmemory against used_memory, which counts allocator size
// classes rather than payload bytes. A 1-byte value under a short key costs
// 72 to 80 bytes, so a payload-only estimate is badly wrong for small objects.
package model

import (
	"sort"
	"strings"
)

// Struct sizes for 64-bit Redis 7.0 (dict.h, server.h, sds.h).
const (
	dictEntryBytes = 24
	robjBytes      = 16
	embstrMax      = 44 // OBJ_ENCODING_EMBSTR_SIZE_LIMIT
	pointerBytes   = 8
)

// HistogramBytes is what Redis 7 allocates the first time each distinct command
// runs, for its latency histogram. INFO and MEMORY STATS do not itemise it, but
// it counts towards maxmemory: 20 commands cost half a megabyte.
const HistogramBytes = 24688

// Histograms counts the commands that have one, given INFO latencystats.
// Servers without latency tracking report none.
func Histograms(info map[string]string) (n int64) {
	for k := range info {
		if strings.HasPrefix(k, "latency_percentiles_usec_") {
			n++
		}
	}
	return n
}

// Memory describes one server's allocation behaviour.
type Memory struct {
	// Quantum is jemalloc's spacing for small classes. Redis's bundled
	// jemalloc uses 8; distribution packages linked to the system jemalloc
	// use 16, which makes every dictEntry cost 32 bytes instead of 24.
	Quantum int
	// PerKey corrects the per-key cost for versions whose layout differs from
	// 7.0. Capture calibrates it from MEMORY USAGE.
	PerKey int
	// Baseline is used_memory with an empty keyspace.
	Baseline int64
	// PayloadOnly counts key and value bytes and nothing else. It exists to
	// show what ignoring Redis's overhead costs in accuracy.
	PayloadOnly bool `json:",omitempty"`
}

// Default matches an official Redis 7.0 build.
func Default() Memory { return Memory{Quantum: 8, Baseline: 1 << 20} }

// AllocSize rounds n up to its jemalloc size class: multiples of the quantum up
// to eight of them (or 128 bytes), then four classes per doubling.
func (m Memory) AllocSize(n int) int {
	if n <= 8 {
		return 8
	}
	q := m.Quantum
	if q != 16 {
		q = 8
	}
	if n <= 8*q {
		return (n + q - 1) / q * q
	}
	group := 8 * q
	for n > group*2 {
		group *= 2
	}
	step := group / 4
	return (n + step - 1) / step * step
}

func sdsHeader(n int) int {
	switch {
	case n < 1<<8:
		return 3
	case n < 1<<16:
		return 5
	default:
		return 9
	}
}

func (m Memory) keyBytes(keyLen int) int {
	hdr := 1 // keys shorter than 32 bytes use the one-byte sds header
	if keyLen >= 32 {
		hdr = sdsHeader(keyLen)
	}
	return m.AllocSize(hdr + keyLen + 1)
}

func (m Memory) valueBytes(valueLen int, isInt bool) int {
	switch {
	case isInt:
		return m.AllocSize(robjBytes)
	case valueLen <= embstrMax:
		return m.AllocSize(robjBytes + 3 + valueLen + 1)
	default:
		return m.AllocSize(robjBytes) + m.AllocSize(sdsHeader(valueLen)+valueLen+1)
	}
}

// StringKey is the used_memory cost of a string key, excluding hash table
// slots and expiry.
func (m Memory) StringKey(keyLen, valueLen int, isInt bool) int {
	if m.PayloadOnly {
		return keyLen + valueLen
	}
	return max(m.AllocSize(dictEntryBytes)+m.keyBytes(keyLen)+m.valueBytes(valueLen, isInt)+m.PerKey, 16)
}

// Reported is what MEMORY USAGE prints for a string key. It uses sizeof for
// the dictEntry, not the allocated class.
func (m Memory) Reported(keyLen, valueLen int, isInt bool) int {
	return dictEntryBytes + m.keyBytes(keyLen) + m.valueBytes(valueLen, isInt) + m.PerKey
}

// FromReported converts a MEMORY USAGE answer to used_memory cost.
func (m Memory) FromReported(usage int) int {
	return max(usage+m.AllocSize(dictEntryBytes)-dictEntryBytes, 16)
}

// ExpireEntry is the extra cost of a key that has a time to live.
func (m Memory) ExpireEntry() int {
	if m.PayloadOnly {
		return 0
	}
	return m.AllocSize(dictEntryBytes)
}

// ValueLenFor returns a string length whose StringKey cost is the largest one
// not above target. Replay uses it to stand in for hashes, lists and sets.
func (m Memory) ValueLenFor(keyLen, target int) int {
	lo, hi := 0, max(target, 1)
	return sort.Search(hi-lo, func(n int) bool { return m.StringKey(keyLen, n+1, false) > target })
}

// TableBytes is the size of a hash table with the given number of slots.
func TableBytes(slots int64) int64 { return slots * pointerBytes }

// Observation pairs a string key's lengths with its MEMORY USAGE.
type Observation struct {
	KeyLen, ValueLen int
	Int              bool
	Usage            int
}

// Calibrate picks the quantum and per-key correction that best explain what a
// server reported. It needs only MEMORY USAGE, so it works on servers where
// the allocator cannot be inspected.
func Calibrate(obs []Observation) (quantum, perKey int, ok bool) {
	if len(obs) < 8 {
		return 8, 0, false
	}
	best := -1
	for _, q := range []int{8, 16} {
		m := Memory{Quantum: q}
		diffs := make([]int, len(obs))
		for i, o := range obs {
			diffs[i] = o.Usage - m.Reported(o.KeyLen, o.ValueLen, o.Int)
		}
		sort.Ints(diffs)
		med := diffs[len(diffs)/2]
		err := max(med, -med) // between equal fits, prefer the one with no correction
		for _, d := range diffs {
			err += max(d-med, med-d)
		}
		if best < 0 || err < best {
			best, quantum, perKey = err, q, med
		}
	}
	return quantum, perKey, true
}
