# How it works

```mermaid
flowchart LR
  R[(Live Redis)] -- MONITOR --> P[Parse and classify]
  R -- MEMORY USAGE, INFO --> P
  P -- hashed keys, sizes, TTLs --> T[/Trace file/]
  T --> A[Annotate refills]
  A --> S1[Simulated Redis, 64 MB]
  A --> S2[Simulated Redis, 128 MB]
  A --> S3[Simulated Redis, ...]
  S1 & S2 & S3 --> C[Hit rate curve and recommendation]
  T -. validate .-> V[(Private redis-server)]
  V -. measured hit rate .-> C
```

| Package | Responsibility |
|---|---|
| `internal/command` | Parse MONITOR lines; map about 120 commands to reads, writes, expiries and deletes |
| `internal/capture` | Record a server, probe key sizes, stop if the server starts buffering |
| `internal/trace` | The trace format, key hashing and spatial sampling |
| `internal/stream` | Decide which writes were refills, and what a refill would store |
| `internal/model` | Turn key and value lengths into `used_memory` |
| `internal/sim` | One simulated Redis: eviction, expiry, hash table growth |
| `internal/analyze` | Run all sizes in parallel over one read of the trace |
| `internal/replay`, `internal/validate` | Drive a real redis-server and compare |
| `internal/report` | Terminal, JSON and HTML output |

## What counts as a hit

One read of one key, as Redis counts `keyspace_hits` and `keyspace_misses`. MGET
of three keys is three reads. HGET counts by whether the hash exists, not the
field. Commands that write (INCR, HSET, LPUSH) are not reads.

## Refills

A trace shows what the application did at one cache size. At another size other
reads would miss, and other writes would follow.

The annotator handles this once, ahead of the simulations:

- A write that follows a read of the same key within a second is a refill. A
  simulation applies it only if its own read missed.
- After that the size and TTL of the key are known, so any later miss in any
  simulation stores the key again at once.
- If the server evicted nothing during the recording, then a read of an
  unexpired key must have hit, so a write after it was an update, not a refill.
- Two reads that miss with no write between them mean the key does not exist at
  the origin. Such reads miss at every size.

`-on-miss trace` turns this off, for caches that are filled by something other
than their readers.

## Keys cached before the recording

A recording normally starts on a server that is already full. The first read of a
key may hit something the trace never saw written, and whether it did shows only
afterwards. So `analyze` reads the whole trace once to settle it, before simulating:

- A first read with no write after it was a hit. So was one followed by a write much
  later than refills usually take, with other reads in between.
- `capture` asks MEMORY USAGE and PTTL about keys that were read and then left alone
  for a quarter of a second. If there is no such key, its reads miss at every size.
  If only some keys were checked, the same share of the rest is taken as missing.
- If PTTL was not asked, the next refill bounds the expiry. The key expired or was
  evicted before it.

Then each simulation decides whether *it* would have held the key:

| First read on the recorded server | Same size or larger | Smaller |
|---|---|---|
| Hit | Hit | Hit until the simulated cache has filled, then a miss |
| Miss | Miss, but possibly a hit if larger and the server evicts | Miss |

A smaller cache that has filled up holds only keys used since the recording began, so
an older one would have gone first. That argument is exact for LRU and approximate
for the other policies.

The cells that involve a guess are counted, and reported as the range around a
prediction ("at most", "at least"). The widest is above the size of a server that
was evicting: the trace cannot say which of its misses a larger cache would have kept.

`validate` starts its servers empty, so it predicts for empty caches too.

## Memory

Redis enforces `maxmemory` against `used_memory`. The model adds up:

- each allocation, rounded to its jemalloc size class;
- a dictEntry, key string and value object per key, plus a second dictEntry for
  a TTL;
- both hash tables, which double as they fill. Redis delays that doubling when it
  would pass `maxmemory`, up to a load factor of 1.618, and so does the model;
- a baseline: start-up memory, client buffers, and 24,688 bytes for each distinct
  command that has ever run. That last one is Redis 7's latency histogram. It
  counts towards `maxmemory`, but `MEMORY STATS` does not itemise it.

Object layouts change between versions, and Redis's bundled jemalloc has other
size classes than the one Linux distributions link. Rather than keep a table of
versions, `capture` asks MEMORY USAGE about 200 keys whose lengths it knows, and
picks the size-class spacing and per-key correction that fit best.

## Eviction and expiry

`internal/sim` follows the behaviour of Redis 7.0's `evict.c` and `expire.c`:

- LRU and LFU sample 5 keys per eviction into a 16-entry pool that persists
  between evictions and may hold keys that are already gone.
- The LRU clock has one-second resolution.
- The LFU counter is 8 bits, grows with probability 1/(10·(counter−5)+1), and
  loses one per idle minute.
- An expired key keeps its memory until a read finds it or the expiry cycle does.
  The cycle runs ten times a second and accepts that up to 10% of keys are stale.

Known differences: keys are sampled uniformly, whereas Redis picks hash buckets,
which slightly favours keys that share a bucket under `allkeys-random`. All
databases share one eviction pool. The limits on time per eviction and per expiry
cycle are not modelled.

## Bounded memory

A first pass over the trace counts keys. Above `-max-keys` (200,000), only keys
whose hash falls below a threshold are simulated, and every cache is shrunk by the
same factor. The sample may include or miss a very hot key, which would shift the
result, so the difference between expected and actual reads is added to the hits.
These are the spatial sampling and the SHARDS-adj correction of
[Waldspurger et al., FAST '15](https://www.usenix.org/conference/fast15/technical-sessions/presentation/waldspurger).

## Trace format

CSV, optionally gzipped, so any system can produce one:

```
time_us,op,key,key_len,value_len,ttl_ms
1000000,read,user:1
1000450,write,user:1,6,120,60000
```

`op` is one of read, write, update, delete, expire, persist and flush. `write`
takes the suffixes `-int`, `-nx` and `-xx`. A `ttl_ms` of -1 keeps the current expiry.
`capture` also writes `size`: the bytes MEMORY USAGE reported, or 0 for no such key,
and the milliseconds left according to PTTL, or -1 for no expiry.
