# Contributing

The most useful report is a prediction that did not match a real server. Open
an issue with the "A prediction was wrong" template.

To work on the code you need Go 1.24 or later and a `redis-server` on the PATH.

    go test ./...                      # integration tests start private servers
    REDIS_SERVER=/path/to/redis-server go test ./...
    scripts/benchmark.sh /tmp/results  # the accuracy benchmark, about 40 minutes

A change to `internal/sim`, `internal/stream` or `internal/model` should come
with benchmark results from before and after. If you copy behaviour from the
Redis source, name the function in a comment, and describe it rather than
copying code: Redis changed licence after 7.2.

There are no dependencies outside the standard library. Please keep it so.
