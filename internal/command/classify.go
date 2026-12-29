package command

import (
	"strconv"

	"github.com/Hellblazer704/redis-rightsize/internal/trace"
)

// KeyOp is one operation on one key. Key aliases the command's arguments.
type KeyOp struct {
	Key      []byte
	Op       trace.Op
	Flags    trace.Flags
	ValueLen int
	TTL      int64
}

type shape struct {
	op                trace.Op
	first, last, step int // argument positions, as in COMMAND INFO
}

// one is the common case of a single key in the first argument.
func one(op trace.Op) shape { return shape{op, 1, 1, 1} }
func all(op trace.Op) shape { return shape{op, 1, -1, 1} }

// shapes covers commands whose effect does not depend on their options.
// A read is any command that looks a key up through lookupKeyRead and so moves
// keyspace_hits or keyspace_misses by one per key.
var shapes = map[string]shape{
	"GET": one(trace.OpRead), "MGET": all(trace.OpRead), "STRLEN": one(trace.OpRead),
	"GETRANGE": one(trace.OpRead), "SUBSTR": one(trace.OpRead), "GETBIT": one(trace.OpRead),
	"BITCOUNT": one(trace.OpRead), "BITPOS": one(trace.OpRead), "EXISTS": all(trace.OpRead),
	"TYPE": one(trace.OpRead), "DUMP": one(trace.OpRead), "TOUCH": all(trace.OpRead),
	"HGET": one(trace.OpRead), "HMGET": one(trace.OpRead), "HGETALL": one(trace.OpRead),
	"HEXISTS": one(trace.OpRead), "HLEN": one(trace.OpRead), "HKEYS": one(trace.OpRead),
	"HVALS": one(trace.OpRead), "HSCAN": one(trace.OpRead), "HSTRLEN": one(trace.OpRead),
	"HRANDFIELD": one(trace.OpRead),
	"LRANGE":     one(trace.OpRead), "LLEN": one(trace.OpRead), "LINDEX": one(trace.OpRead), "LPOS": one(trace.OpRead),
	"SMEMBERS": one(trace.OpRead), "SISMEMBER": one(trace.OpRead), "SMISMEMBER": one(trace.OpRead),
	"SCARD": one(trace.OpRead), "SRANDMEMBER": one(trace.OpRead), "SSCAN": one(trace.OpRead),
	"SINTER": all(trace.OpRead), "SUNION": all(trace.OpRead), "SDIFF": all(trace.OpRead),
	"ZRANGE": one(trace.OpRead), "ZREVRANGE": one(trace.OpRead), "ZRANGEBYSCORE": one(trace.OpRead),
	"ZREVRANGEBYSCORE": one(trace.OpRead), "ZRANGEBYLEX": one(trace.OpRead), "ZREVRANGEBYLEX": one(trace.OpRead),
	"ZSCORE": one(trace.OpRead), "ZMSCORE": one(trace.OpRead), "ZCARD": one(trace.OpRead),
	"ZCOUNT": one(trace.OpRead), "ZLEXCOUNT": one(trace.OpRead), "ZRANK": one(trace.OpRead),
	"ZREVRANK": one(trace.OpRead), "ZSCAN": one(trace.OpRead), "ZRANDMEMBER": one(trace.OpRead),
	"XRANGE": one(trace.OpRead), "XREVRANGE": one(trace.OpRead), "XLEN": one(trace.OpRead),
	"GEOPOS": one(trace.OpRead), "GEODIST": one(trace.OpRead), "GEOHASH": one(trace.OpRead), "GEOSEARCH": one(trace.OpRead),
	"PFCOUNT": all(trace.OpRead),

	"INCR": one(trace.OpUpdate), "DECR": one(trace.OpUpdate), "INCRBY": one(trace.OpUpdate),
	"DECRBY": one(trace.OpUpdate), "INCRBYFLOAT": one(trace.OpUpdate), "APPEND": one(trace.OpUpdate),
	"SETRANGE": one(trace.OpUpdate), "SETBIT": one(trace.OpUpdate),
	"HSET": one(trace.OpUpdate), "HMSET": one(trace.OpUpdate), "HSETNX": one(trace.OpUpdate),
	"HDEL": one(trace.OpUpdate), "HINCRBY": one(trace.OpUpdate), "HINCRBYFLOAT": one(trace.OpUpdate),
	"LPUSH": one(trace.OpUpdate), "RPUSH": one(trace.OpUpdate), "LPUSHX": one(trace.OpUpdate),
	"RPUSHX": one(trace.OpUpdate), "LPOP": one(trace.OpUpdate), "RPOP": one(trace.OpUpdate),
	"LTRIM": one(trace.OpUpdate), "LSET": one(trace.OpUpdate), "LINSERT": one(trace.OpUpdate), "LREM": one(trace.OpUpdate),
	"RPOPLPUSH": {trace.OpUpdate, 1, 2, 1}, "LMOVE": {trace.OpUpdate, 1, 2, 1},
	"SADD": one(trace.OpUpdate), "SREM": one(trace.OpUpdate), "SPOP": one(trace.OpUpdate), "SMOVE": {trace.OpUpdate, 1, 2, 1},
	"ZADD": one(trace.OpUpdate), "ZREM": one(trace.OpUpdate), "ZINCRBY": one(trace.OpUpdate),
	"ZPOPMIN": one(trace.OpUpdate), "ZPOPMAX": one(trace.OpUpdate), "ZREMRANGEBYRANK": one(trace.OpUpdate),
	"ZREMRANGEBYSCORE": one(trace.OpUpdate), "ZREMRANGEBYLEX": one(trace.OpUpdate),
	"XADD": one(trace.OpUpdate), "XTRIM": one(trace.OpUpdate), "XDEL": one(trace.OpUpdate),
	"PFADD": one(trace.OpUpdate), "GEOADD": one(trace.OpUpdate),

	"DEL": all(trace.OpDelete), "UNLINK": all(trace.OpDelete),
	"PERSIST": one(trace.OpPersist),
}

// Classify appends the key operations of a command to dst. known is false for
// commands that may touch keys in ways this tool does not model.
func Classify(dst []KeyOp, args [][]byte, now int64) (ops []KeyOp, known bool) {
	if len(args) == 0 {
		return dst, false
	}
	var nameBuf [24]byte
	name := upper(nameBuf[:0], args[0])
	if sh, ok := shapes[string(name)]; ok {
		last := sh.last
		if last < 0 {
			last = len(args) - 1
		}
		if last >= len(args) {
			return dst, true // wrong arity: Redis rejected it
		}
		for i := sh.first; i <= last; i += sh.step {
			dst = append(dst, KeyOp{Key: args[i], Op: sh.op})
		}
		return dst, true
	}
	n := len(args)
	switch string(name) {
	case "SET":
		if n >= 3 {
			return classifySet(dst, args, now), true
		}
	case "GETSET":
		if n == 3 {
			// GETSET looks the key up as a read before replacing it.
			dst = append(dst, KeyOp{Key: args[1], Op: trace.OpRead})
			dst = append(dst, write(args[1], args[2], 0))
		}
	case "SETNX":
		if n == 3 {
			op := write(args[1], args[2], 0)
			op.Flags |= trace.FlagNX
			dst = append(dst, op)
		}
	case "SETEX", "PSETEX":
		if n == 4 {
			if ttl, ok := number(args[2]); ok && ttl > 0 {
				if name[0] == 'S' {
					ttl *= 1000
				}
				dst = append(dst, write(args[1], args[3], ttl))
			}
		}
	case "MSET", "MSETNX":
		if n >= 3 && n%2 == 1 {
			for i := 1; i < n; i += 2 {
				op := write(args[i], args[i+1], 0)
				if len(name) == 6 {
					op.Flags |= trace.FlagNX
				}
				dst = append(dst, op)
			}
		}
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT":
		if n >= 3 {
			if v, ok := number(args[2]); ok {
				at := len(name) > 2 && string(name[len(name)-2:]) == "AT"
				dst = append(dst, KeyOp{Key: args[1], Op: trace.OpExpire, TTL: ttlMillis(v, name[0] == 'P', at, now)})
			}
		}
	case "GETEX":
		if n >= 2 {
			dst = append(dst, KeyOp{Key: args[1], Op: trace.OpRead})
			if n == 3 && equalFold(args[2], "PERSIST") {
				dst = append(dst, KeyOp{Key: args[1], Op: trace.OpPersist})
			} else if n == 4 {
				if ttl, ok := expiryOption(args[2], args[3], now); ok {
					dst = append(dst, KeyOp{Key: args[1], Op: trace.OpExpire, TTL: ttl})
				}
			}
		}
	case "GETDEL":
		if n == 2 {
			dst = append(dst, KeyOp{Key: args[1], Op: trace.OpRead}, KeyOp{Key: args[1], Op: trace.OpDelete})
		}
	case "RENAME", "RENAMENX":
		if n == 3 {
			dst = append(dst, KeyOp{Key: args[1], Op: trace.OpDelete}, KeyOp{Key: args[2], Op: trace.OpUpdate})
		}
	case "FLUSHALL", "FLUSHDB":
		dst = append(dst, KeyOp{Op: trace.OpFlush})
	default:
		return dst, keyless[string(name)]
	}
	return dst, true
}

// keyless lists common commands that do not move keyspace_hits. EVAL is here
// because MONITOR also prints the commands a script runs.
var keyless = set("PING", "ECHO", "SELECT", "INFO", "HELLO", "CLIENT", "CONFIG", "COMMAND", "MULTI", "EXEC", "DISCARD",
	"WATCH", "UNWATCH", "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO", "SCRIPT", "FUNCTION",
	"PUBLISH", "SPUBLISH", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "SCAN", "DBSIZE", "TIME", "MEMORY",
	"OBJECT", "LATENCY", "SLOWLOG", "ROLE", "WAIT", "REPLCONF", "PSYNC", "CLUSTER", "TTL", "PTTL", "QUIT", "RESET",
	"READONLY", "READWRITE", "ASKING", "LASTSAVE", "BGSAVE", "MODULE", "DEBUG", "XACK", "XGROUP", "KEYS")

func set(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

func classifySet(dst []KeyOp, args [][]byte, now int64) []KeyOp {
	op := write(args[1], args[2], 0)
	for i := 3; i < len(args); i++ {
		switch {
		case equalFold(args[i], "NX"):
			op.Flags |= trace.FlagNX
		case equalFold(args[i], "XX"):
			op.Flags |= trace.FlagXX
		case equalFold(args[i], "KEEPTTL"):
			op.TTL = trace.KeepTTL
		case equalFold(args[i], "GET"):
		case i+1 < len(args):
			ttl, ok := expiryOption(args[i], args[i+1], now)
			if !ok {
				return dst // syntax error: Redis rejected it
			}
			op.TTL = ttl
			i++
		default:
			return dst
		}
	}
	return append(dst, op)
}

func write(key, val []byte, ttl int64) KeyOp {
	op := KeyOp{Key: key, Op: trace.OpWrite, ValueLen: len(val), TTL: ttl}
	if isInt(val) {
		op.Flags = trace.FlagInt
	}
	return op
}

func expiryOption(name, val []byte, now int64) (int64, bool) {
	v, ok := number(val)
	if !ok || v <= 0 {
		return 0, false
	}
	switch {
	case equalFold(name, "EX"):
		return ttlMillis(v, false, false, now), true
	case equalFold(name, "PX"):
		return ttlMillis(v, true, false, now), true
	case equalFold(name, "EXAT"):
		return max(ttlMillis(v, false, true, now), 1), true
	case equalFold(name, "PXAT"):
		return max(ttlMillis(v, true, true, now), 1), true
	}
	return 0, false
}

// ttlMillis converts an expiry argument to milliseconds from now, clamped to
// about 285 years so later arithmetic in microseconds cannot overflow. A
// deadline in the past becomes 0, which means delete.
func ttlMillis(v int64, millis, absolute bool, now int64) int64 {
	const limit = 1 << 53
	if !millis {
		v = min(max(v, -limit/1000), limit/1000) * 1000
	}
	if absolute {
		v -= now / 1000
	}
	return min(max(v, 0), limit)
}

func number(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	v, err := strconv.ParseInt(string(b), 10, 64)
	return v, err == nil
}

// isInt reports whether Redis would encode a value as an integer: the text must
// round-trip exactly.
func isInt(b []byte) bool {
	v, ok := number(b)
	if !ok {
		return false
	}
	var buf [20]byte
	return string(strconv.AppendInt(buf[:0], v, 10)) == string(b)
}

func upper(dst, b []byte) []byte {
	for _, c := range b {
		if c >= 'a' && c <= 'z' {
			c -= 32
		}
		dst = append(dst, c)
	}
	return dst
}

func equalFold(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		c := b[i]
		if c >= 'a' && c <= 'z' {
			c -= 32
		}
		if c != s[i] {
			return false
		}
	}
	return true
}
