# What building this taught about Redis

Notes from building a simulator that has to agree with a real `redis-server`. Every
number here was measured on the machine described in
[benchmarks/environment.txt](benchmarks/environment.txt), or comes from the result files
next to it.

## Payload bytes are the wrong unit

The obvious model of a cache adds up key and value lengths. Redis enforces `maxmemory`
against `used_memory`, which is what the allocator handed out. On Ubuntu's build of Redis 7.0, a
1-byte value under a 5-byte key takes 72 bytes there.

Counting payload only, predictions were off by 3.8 points of hit rate on average and by 12.3
at worst, over 124 comparisons with a real server. The full model averages 0.22. The gap
closes when values are large: on a Twitter trace whose values average 68 KB, payload bytes
are nearly as good as the full model (0.23 against 0.16).

So the simulator models jemalloc size classes, the dictEntry,
the string headers, the second dictEntry that a TTL adds, and both hash tables, including
the rule that delays a table's doubling when it would cross `maxmemory`. With all of that,
a 40,000-key dataset comes out within 0.1% of `used_memory`.

## The 24 KB you pay per command

The first end-to-end test recorded a small live cache, predicted its hit rate, and
compared that with what the server had counted. It predicted 83.6%. The server said 67.0%.

The same traffic replayed against a private server agreed with the model far better, so
the eviction logic was not the problem. The live server simply had less room for data than
the model believed. `MEMORY STATS` showed keys, clients and start-up memory adding up to
much less than `used_memory`, with no line for the rest.

Watching `used_memory` while running one new command at a time gave it away:

```
GET      +24688 bytes
HGET     +24688
STRLEN   +24688
TYPE     +24688
CONFIG SET latency-tracking no
LLEN     +0
```

Redis 7 keeps a latency histogram for each command, allocated the first time the command
runs. It counts towards `maxmemory`. On a 10 GB instance nobody will notice. On a 4 MB
test cache, twelve commands take 7% of the memory.

`INFO latencystats` lists the commands that have a histogram, so the baseline can be
computed exactly. With that, client buffers included and a less tiny cache in the test,
prediction and server agreed to within 0.3 points.

## The LRU clock ticks once a second

Redis stores each key's last access time in 24 bits, in whole seconds. That is plenty when
keys live for minutes. It is not when a scan replaces the whole cache in under a second:
every key then carries the same timestamp, and LRU has nothing left to rank.

A synthetic workload with scans at 50,000 requests a second does this. Simulating it at half speed, which
changes nothing for textbook LRU, moved the hit rate at 8 MB from 50.0% to 51.1%. The
real server moved in the same direction.

It also means a simulation has to know where the tick falls. The trace keeps wall-clock
timestamps, and the simulation keeps their phase.

## TTLs matter when they are short next to the time keys stay cached

Twitter's cluster 50 writes values with TTLs of 15 and 20 minutes. The sample has a million
requests over almost six days. Ignoring expiry, its data would peak at 25.4 GB. With expiry,
the simulation peaks at 5.1 GB, and a real server given 5.3 GB reached the same 14.6% hit rate
as one given 22 GB.

On a synthetic workload with TTLs of 1 to 8 seconds, ignoring them put the prediction off by
4.9 points on average and 16 at worst. On two other Twitter samples it made little
difference, because those cover only a minute or two and few keys live long enough to expire.

Expiry was also where the worst bug hid. Redis finds expired keys by walking its hash table,
20 keys at a time, and stops when fewer than 10% of them had expired. The first version of the
simulator walked its own key list the same way. A hash table's order has nothing to do with
age. The list was roughly in age order, so the walk kept meeting runs of fresh keys and
stopping early. With 10,000 short-lived keys a second it held on to 52,000 of them, not about
2,800. The synthetic tests passed. Cluster 50 did not: predictions were up to 4.4 points
low. Checking keys at random fixed it.

This is why `analyze` prints the peak memory with and without expiry. If the two are
close, TTLs are not what limits your cache.

## A trace is not independent of the cache it came from

Record a cache-aside application and you get `GET, SET` when it missed and `GET` alone
when it hit. Replay that literally against a smaller simulated cache and it goes wrong:
the reads that newly miss have no `SET` after them, so the key never comes back.

So the trace is annotated before any simulation sees it. A write soon after a read is a
refill, and only applies where that read missed. Once a key's size and TTL are known, a
miss anywhere can refill it. The opposite case needs care too: an application that asks
again and again for a key that does not exist must not be given one.

## What is still wrong

- `allkeys-lfu` predictions lean high, by up to a point. Redis's counters decay on
  wall-clock minutes, and a replay cannot start on the trace's minute without waiting for it. That
  explains some of it, not necessarily all.
- `allkeys-random` leans high too, by up to 0.8 points. Redis picks a random hash bucket and then a
  key in it, so a key alone in its bucket is evicted more often than one that shares. The simulator
  picks keys evenly.
- Refills are inferred from timing. No benchmark here can vouch for that rule on your traffic, which
  is why `analyze` compares its prediction for today's setting with what the server counted.
