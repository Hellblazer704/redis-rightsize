#!/usr/bin/env bash
# Measures what recording costs a busy server: redis-benchmark throughput with
# and without `capture` attached, alternating, five rounds. Takes 2 minutes.
#
#   scripts/overhead.sh [OUTPUT_FILE]
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:-docs/benchmarks/overhead.txt}
work=$(mktemp -d)
port=${PORT:-7391}
go build -o "$work/rr" ./cmd/redis-rightsize
redis-server --port "$port" --bind 127.0.0.1 --save "" --daemonize yes --dir "$work" --pidfile "$work/pid" >/dev/null
trap 'kill "$(cat "$work/pid")"' EXIT
sleep 0.5

load() { # clients pipeline -> requests per second
  redis-benchmark -p "$port" -c "$1" -P "$2" -n "$3" -r 100000 -d 200 -t get --csv | tail -1 | cut -d, -f2 | tr -d '"'
}
redis-benchmark -p "$port" -n 300000 -P 16 -r 100000 -d 200 -t set -q >/dev/null

{
  echo "GET, 200-byte values, 100k keys, requests per second"
  echo "clients pipeline round without with"
  for spec in "50 1 300000" "50 16 3000000"; do
    set -- $spec
    for round in 1 2 3 4 5; do
      a=$(load "$1" "$2" "$3")
      "$work/rr" capture -url "127.0.0.1:$port" -duration 60s -max-events 0 -o "$work/t.csv.gz" 2>"$work/log" &
      pid=$!
      sleep 0.5
      b=$(load "$1" "$2" "$3")
      kill -INT $pid
      wait $pid || true
      grep -i "stopped early" "$work/log" >&2 || true
      echo "$1 $2 $round $a $b"
    done
  done
} | tee "$out"
