#!/usr/bin/env bash
# Reproduces docs/benchmarks: predicted against measured hit rates on a real
# redis-server. Takes about 40 minutes on 4 cores.
#
#   scripts/benchmark.sh [OUTPUT_DIR]
#
# Set ONLY="zipf ttl" to run some of the checks.
#
# Needs go, curl and redis-server. The Twitter samples (about 200 MB) are
# downloaded from github.com/twitter/cache-trace, licensed CC BY 4.0.
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:-docs/benchmarks}
work=${WORK_DIR:-$(mktemp -d)}
mkdir -p "$out" "$work"
bin=$work/redis-rightsize
go build -o "$bin" ./cmd/redis-rightsize

only=${ONLY:-}
check() { # name policies extra-flags...
  local name=$1 policies=$2
  shift 2
  [ -z "$only" ] || [[ " $only " == *" $name "* ]] || return 0
  echo "== $name"
  "$bin" validate "$work/${trace:-$name}.csv.gz" -policies "$policies" -ablate \
    -json "$out/$name.json" "$@" | tee "$out/$name.txt"
}

for w in zipf scan ttl; do "$bin" generate -workload $w -o "$work/$w.csv.gz"; done
"$bin" generate -workload zipf -keys 1000000 -requests 4000000 -o "$work/large.csv.gz"
base=https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar
for c in 006 050 052; do
  [ -s "$work/cluster$c" ] || curl -sSfL -o "$work/cluster$c" "$base/cluster$c"
  "$bin" import -format twitter -o "$work/twitter$c.csv.gz" "$work/cluster$c"
done

{
  echo "date: $(date -u +%Y-%m-%d)"
  echo "cpu: $(nproc) x $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1)"
  echo "memory: $(sed -n 's/^MemTotal: *//p' /proc/meminfo)"
  echo "kernel: $(uname -sr)"
  echo "redis: $(redis-server --version)"
  echo "go: $(go version)"
} | tee "$out/environment.txt"

check zipf allkeys-lru,allkeys-lfu,allkeys-random
check scan allkeys-lru,allkeys-lfu,allkeys-random
check ttl allkeys-lru,allkeys-lfu,volatile-ttl
# A million keys, of which the prediction simulates a tenth.
check large allkeys-lru,allkeys-lfu -points 3 -sample 0.1
# Twitter's samples run from two minutes to six days, so time and TTLs are
# compressed together.
check twitter052 allkeys-lru,allkeys-lfu,volatile-ttl -speed 3
check twitter006 allkeys-lru,allkeys-lfu,volatile-ttl -speed 5
check twitter050 allkeys-lru,allkeys-lfu,volatile-ttl -speed 5000 -points 4

# Recordings that start on servers already in use, driven by a live application.
if [ -z "$only" ] || [[ " $only " == *" warmstart "* ]]; then
  echo "== warmstart"
  go run ./scripts/warmstart -json "$out/warmstart.json" | tee "$out/warmstart.txt"
fi

# Other servers: OTHER_SERVERS="redis8=/path/redis-server valkey9=/path/valkey-server"
for s in ${OTHER_SERVERS:-}; do
  trace=ttl check "ttl-${s%%=*}" allkeys-lru,allkeys-lfu -points 4 -redis-server "${s#*=}"
done
