# redis-rightsize

**How much Redis memory do you actually need?** Record a minute of traffic, and
see what your hit rate would be at every `maxmemory`, before you change anything.

[![ci](https://github.com/Hellblazer704/redis-rightsize/actions/workflows/ci.yml/badge.svg)](https://github.com/Hellblazer704/redis-rightsize/actions/workflows/ci.yml)

> [!WARNING]
> **Do not use v0.1.0.** For a Redis that was already running when you started recording,
> its predicted hit rates are far too low: in one test 39.5% where the server measured
> 74.5%. Its accuracy checks all started from an empty cache and missed this. It is fixed
> from v0.1.1; `redis-rightsize version` prints yours.

```console
$ redis-rightsize capture -url redis://cache:6379 -duration 60s
$ redis-rightsize analyze trace.csv.gz
239996 reads over 60s, 64473 distinct keys
With unlimited memory: 76.20% hit rate, 34.8 MB peak (42.5 MB if nothing expired)
Check at today's setting (no limit, allkeys-lru): predicted 76.20%, server reported 76.32%

allkeys-lru
     2.5 MB   29.45%  ████████████····························
     2.7 MB   33.04%  █████████████···························
     3.2 MB   37.16%  ███████████████·························
     3.7 MB   41.28%  █████████████████·······················
     4.6 MB   45.30%  ██████████████████······················
     5.8 MB   49.53%  ████████████████████····················
     7.5 MB   53.68%  █████████████████████···················
    10.0 MB   58.08%  ███████████████████████·················
    13.6 MB   62.30%  █████████████████████████···············
    18.7 MB   67.27%  ███████████████████████████·············  (at least 66.44%)
    26.0 MB   71.79%  █████████████████████████████···········  (at least 69.59%)
    36.4 MB   76.20%  ██████████████████████████████··········  (at least 71.38%)  <- smallest that keeps 75.20%
```

The server above had no memory limit and had been in use for 45 seconds when the recording
began. Read it as: about 36 MB would be enough, and 19 MB would cost nine points of hit rate.
"At least" marks sizes where the recording was too short to be sure. The "check" line is the
model's prediction for the current setting, next to what the server counted for itself.

`analyze -html` writes the same result as a self-contained page:

![HTML report: hit rate against maxmemory for LRU and LFU](docs/report.png)

## The problem

`INFO` tells you the hit rate at the size you have today. It says nothing about any
other size. So `maxmemory` gets picked by guesswork, doubled after an incident, and
never lowered again.

Halving a cache that is too large can cost nothing. Halving one that is just large
enough can send a wave of misses to the database behind it. From `INFO` the two look
the same.

## What this does differently

- **It starts from a live server.** General cache simulators such as
  [libCacheSim](https://github.com/1a1a11a/libCacheSim) are excellent, and work from
  trace files you have to produce. This records one with `MONITOR`, and stores key
  hashes and value lengths only.
- **It simulates Redis, not textbook LRU.** Redis samples five keys per eviction,
  keeps a 16-entry pool of candidates, and has an LRU clock that ticks once a second.
- **It knows about expiry.** [Sultan et al. (EuroSys '24)](https://www.eecg.toronto.edu/~stumm/Papers/Sultan-EuroSys24.pdf)
  found that tools which ignore TTLs can misreport miss rates by up to 38%.
- **It counts memory the way Redis does,** down to allocator size classes and hash
  table growth. In a test with 40,000 keys the model lands within 0.1% of
  `used_memory` on Redis 7.0.
- **You can check it.** `validate` replays your trace against a real `redis-server`
  at each size, and prints predicted next to measured.

## How accurate is it?

### On servers already in use

This is how the tool is meant to be run. A live cache-aside application ran against five
real servers of 6 to 96 MB. The 24 MB one was recorded for a minute after 45 seconds of use,
and the prediction for every size was compared with what each server had counted.
Six scenarios, including deletes, keys that do not exist, read-modify-write, no TTLs, and LFU:

| Predicted size | Comparisons | Mean error | Worst |
|---|---:|---:|---:|
| Up to the recorded server's, or any size if it was not evicting | 19 | 0.23 | 0.68 |
| Larger, when the recorded server was evicting | 10 | 4.83 | 8.73 |

Errors are in percentage points of hit rate. The second row is a limit of the method. A
recording of a server that evicts cannot show which of its misses a larger cache would
have kept, so predictions above its size come out too low. The output marks them with an
upper bound, such as `72.09% (at most 94.18%)`, and all 10 measurements fell inside. A separate
check with another application saw 0.95 at worst in the first row and 2.1 in the second. So trust this
tool to tell you how far you can **shrink**. To learn what **growing** would bring, read the
prediction as the least you would get, or raise `maxmemory` first and record then. Raw results:
[warmstart.txt](docs/benchmarks/warmstart.txt).

### The cache model on its own

Each prediction was compared with a real `redis-server` that was given the same requests,
`maxmemory` and policy: 124 comparisons over 9 runs. The mean absolute error is **0.34
percentage points** of hit rate and the worst is 2.68. 101 of the 124 are within half a
point. (v0.1.0 published 0.22 and 1.00. The checks were rerun for v0.1.1, whose generated and
imported traces treat expiry and first reads differently, so the two are not like for like.)

![Predicted hit rates as lines and measured hit rates as dots, for six workloads](docs/accuracy.svg)

Lines are predictions, dots are measurements.

| Workload | Server | Sizes | Points | Mean error | Worst |
|---|---|---|---:|---:|---:|
| Zipf | Redis 7.0.15 | 1.8 to 43 MB | 18 | 0.17 | 0.51 |
| Zipf with scans | Redis 7.0.15 | 2.8 to 100 MB | 18 | 0.51 | 1.88 |
| Zipf, TTLs of 1 to 8 s | Redis 7.0.15 | 1.9 to 50 MB | 18 | 0.20 | 0.65 |
| Same | Redis 8.12.2 | 1.7 to 45 MB | 8 | 0.38 | 0.84 |
| Same | Valkey 9.2.2 | 2.0 to 46 MB | 8 | 0.31 | 1.12 |
| Zipf, 670,000 keys, 10% simulated | Redis 7.0.15 | 6.8 to 309 MB | 6 | 0.38 | 1.04 |
| Twitter cluster 52, 50% simulated | Redis 7.0.15 | 2.5 to 82 MB | 18 | 0.78 | 2.68 |
| Twitter cluster 6 | Redis 7.0.15 | 3.4 to 131 MB | 18 | 0.14 | 0.51 |
| Twitter cluster 50, 25% simulated | Redis 7.0.15 | 0.1 to 6.0 GB | 12 | 0.16 | 0.29 |

The two largest errors have known causes:

- **2.68, `volatile-ttl` on cluster 52,** comes from simulating half of the keys. With all of them
  (`-sample 1`) the worst error for that policy is
  [0.02 points](docs/benchmarks/twitter052-all-keys.txt). Prefer `-sample 1` for `volatile-ttl`.
- **1.88, `allkeys-lfu` with scans,** is partly the server's own spread. The same replay measured 0.9
  points higher in an earlier run. Redis's LFU counters decay on the minute, and replays that
  start at different points in it probably explain the gap.

Errors are in percentage points. To see which parts of the model earn their place, each was
removed in turn:

| Model | Mean error | Worst |
|---|---:|---:|
| Full | 0.34 | 2.68 |
| Ignoring TTLs | 3.33 | 30.85 |
| Counting key and value bytes only | 4.46 | 14.16 |
| Textbook LRU instead of Redis's (`allkeys-lru` rows only, where the full model gives 0.24 and 1.12) | 1.53 | 4.37 |

What this does and does not show:

- It tests the cache model only. Both sides start empty and use the same rule for which misses
  get reloaded. The test above covers the rest, and the check line in `analyze` covers your
  own application.
- Time was compressed for the Twitter traces, by 3, 5 and 5,000 times, with TTLs divided by
  the same factor for both sides.
- Runs with over 200,000 keys were predicted from a sample of the keys, as they would be for you.
- Measured on 4 cores of an Intel Xeon at 2.1 GHz with 16 GB of memory. Raw results are in
  [docs/benchmarks](docs/benchmarks), and `scripts/benchmark.sh` reproduces them.

## Install

```sh
go install github.com/Hellblazer704/redis-rightsize/cmd/redis-rightsize@latest
```

It is one binary with no dependencies outside the Go standard library. Building it
needs Go 1.24 or later. `validate` also needs a `redis-server` on the PATH.

## Quick start without a Redis

```sh
redis-rightsize generate -workload ttl -o trace.csv.gz
redis-rightsize analyze trace.csv.gz -html report.html
redis-rightsize validate trace.csv.gz      # about 2 minutes, needs redis-server
```

## Usage

**Record.** `MONITOR` slows a server down while it runs, so keep the window short, or
record from a replica if your reads go there. See [the measured cost](#what-recording-costs).

```sh
export REDIS_URL=redis://user:password@cache:6379    # rediss:// and unix:// work too
redis-rightsize capture -duration 60s -o trace.csv.gz
redis-rightsize capture -duration 10m -sample 0.05   # 5% of keys: a smaller file
```

`capture` stops by itself if the server starts to buffer output for it.

**Analyze.**

```sh
redis-rightsize analyze trace.csv.gz -target 95%
redis-rightsize analyze trace.csv.gz -policies allkeys-lru,volatile-ttl -sizes 512mb,1gb,2gb
redis-rightsize analyze trace.csv.gz -html report.html -json result.json
```

All eight Redis eviction policies are supported. If the trace came from `capture`, the
output opens with a check: what the model predicts for your current setting, next to
what your server reported. If those two are more than a few points apart, do not rely on the
rest: please [open an issue](https://github.com/Hellblazer704/redis-rightsize/issues).

**Validate.**

```sh
redis-rightsize validate trace.csv.gz -sizes 512mb,1gb
redis-rightsize validate trace.csv.gz -redis-server /opt/valkey/valkey-server -ablate
```

This starts private servers on unix sockets. It never touches yours.

`redis-rightsize COMMAND -h` lists every flag. The trace is
[plain CSV](docs/how-it-works.md#trace-format), so you can also feed it from your own logs.

## Architecture

```mermaid
flowchart LR
  R[(Live Redis)] -- "MONITOR, MEMORY USAGE, PTTL" --> C[capture]
  C -- "hashed keys, sizes, TTLs" --> T[/Trace/]
  T --> A[Work out which writes were refills]
  A --> S["One simulated Redis per size and policy, in parallel"]
  S --> O[Curve and recommendation]
  T -. validate .-> V[(Private redis-server)]
  V -. measured .-> O
```

[How it works](docs/how-it-works.md) covers the refill logic, the memory model, eviction,
expiry and sampling. [What building this taught about Redis](docs/lessons.md)
covers what went wrong on the way.

## Technology

Go, standard library only. A trace is read as a stream, and simulations for all sizes
share one pass over it. A trace with more than 200,000 keys is sampled by key hash,
so memory depends on `-max-keys` and not on the size of the trace.

## Tests

```sh
go test ./...            # integration tests start private redis-server processes
scripts/benchmark.sh     # the accuracy results above, about 40 minutes
scripts/overhead.sh      # the cost of recording, about 2 minutes
```

The simulator is checked against a naive stack-distance oracle for exact LRU, against
its own bookkeeping under random operations, and against a real server. The parsers for
`MONITOR` output and Redis replies are fuzzed.

## What recording costs

Throughput of `redis-benchmark` GETs with 50 clients on the same 4-core machine, median of
five alternating rounds ([raw figures](docs/benchmarks/overhead.txt)):

| Load | Without | With `capture` | Change |
|---|---:|---:|---:|
| One command at a time | 137,049/s | 137,994/s | within noise |
| Pipelines of 16 | 875,657/s | 392,208/s | -55% |

The server, the load generator and `capture` shared the machine, and without pipelining the
load generator is the limit, so the first row understates the cost to a server that is
already at full CPU. Plan for the second.

## Trade-offs

- **`MONITOR` rather than a proxy.** It needs no change to the application and works on
  any server that allows it. The price is the slowdown above. Some managed services
  block it.
- **Simulating every size rather than computing the curve in one pass.** One-pass
  algorithms exist for LRU. They do not cover Redis's sampled LFU, its pool or its lazy
  expiry, and those are where the accuracy comes from.
- **Refills are inferred.** A write soon after a read of the same key is taken as a reload
  after a miss. This suits cache-aside code. Use `-on-miss trace` for anything else.

## Known limitations

- Predictions above the size of a server that was evicting are lower bounds, with a range
  that can be wide (see [above](#on-servers-already-in-use)). A longer recording narrows it.
- LFU access counts from before the recording are unknown, so `allkeys-lfu` is simulated as if
  every key were new.
- `capture` calls PTTL, which Redis includes in `keyspace_hits` and `keyspace_misses`. Expect up to
  500 extra a second on your dashboards while it runs, or set `-probe-rate 0` for less accuracy.
- One trace covers one node. Run it per shard in a cluster.
- Hashes, lists, sets and streams are sized once with `MEMORY USAGE`; growth after that is
  not tracked. Hit rate is per key, not per field.
- Eviction follows Redis 7.0. Other versions are supported by calibrating memory
  only; see the results for 8.12 and Valkey 9.2 above.
- `maxmemory` is not the size of the process. Leave room for fragmentation, and for
  copy-on-write during snapshots.
- The largest cache checked against a real server was 6.0 GB, and the most keys was 670,000.

## Ideas for later

A proxy mode for servers that block `MONITOR`, a cluster mode that records all shards at
once, and per-prefix results that show which keys earn their memory.

## Prior work

Spatial sampling comes from SHARDS
([Waldspurger et al., FAST '15](https://www.usenix.org/conference/fast15/technical-sessions/presentation/waldspurger)),
and the case for modelling expiry from [Sultan et al., EuroSys '24](https://www.eecg.toronto.edu/~stumm/Papers/Sultan-EuroSys24.pdf).
No code was taken from either, or from Redis. Parts of this field are patented, including
hash-based sampling for cache sizing (US 9,418,020 and US 9,639,480). If that matters to your
use, take advice; `-sample 1` turns sampling off.

The Twitter traces used in the benchmark are from [twitter/cache-trace](https://github.com/twitter/cache-trace)
(Yang et al., OSDI '20), licensed CC BY 4.0. They are downloaded by the script, not
included here.

Redis is a trademark of Redis Ltd. This project is not affiliated with Redis Ltd.

## Licence

[MIT](LICENSE)
