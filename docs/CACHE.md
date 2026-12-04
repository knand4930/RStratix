# Cache

RStratix includes an in-memory key-value cache. It is written from scratch inside RStratix, with no Redis, Dragonfly or other third-party cache code. It speaks the Redis protocol (RESP2 and RESP3), so existing Redis clients and tools work against it unchanged. The same keys are also reachable over the HTTP API.

It needs no new port:

| Access | Where | Example |
|---|---|---|
| Redis protocol | the broker port (`tcp_port`, default 7420) | `redis-cli -p 7420 set user:1 alice` |
| HTTP | the management API (`http_port`, default 7480) | `curl -X PUT localhost:7480/api/v1/cache/keys/user:1 -d alice` |

New to the cache? Start with the [cache guide](CACHE-GUIDE.md): connecting from Python, Node.js and Go, common patterns, sizing, monitoring and troubleshooting. This page is the reference.

The broker port tells the two protocols apart from the first bytes a client sends. A binary-protocol frame starts with a 4-byte length whose two high bytes are zero, because no first frame exceeds 64 KiB. A RESP command starts with `*` or a letter. The binary protocol, streams, queues, workers and every existing API behave exactly as before.

## Data model

- Values are strings, hashes, lists, sets or sorted sets. Keys and every element are binary-safe. Keys are up to 65,535 bytes; values are up to `cache_max_value_bytes` (512 MiB by default).
- Each node has its own cache. Cache keys are not replicated between cluster members.
- The cache lives in memory only. `SAVE`, `BGSAVE` and `BGREWRITEAOF` return an error. Durable data belongs in streams and queues.
- There is one logical database: `SELECT 0` succeeds and any other index is refused.

## Commands

| Group | Commands |
|---|---|
| Connection | `PING` `ECHO` `QUIT` `AUTH` `HELLO` (2/3, with `AUTH` and `SETNAME`) `SELECT 0` `RESET` `CLIENT ID/GETNAME/SETNAME/INFO/LIST/SETINFO` `COMMAND` (`COUNT`) `TIME` |
| Strings | `GET` `SET` (`NX` `XX` `GET` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`) `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETEX` `MGET` `MSET` `MSETNX` `APPEND` `STRLEN` `GETRANGE` `SUBSTR` `SETRANGE` |
| Bitmaps | `SETBIT` `GETBIT` `BITCOUNT` `BITPOS` (`BYTE` / `BIT` ranges) |
| Counters | `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` |
| Hashes | `HSET` `HMSET` `HSETNX` `HGET` `HMGET` `HDEL` `HLEN` `HSTRLEN` `HEXISTS` `HGETALL` `HKEYS` `HVALS` `HINCRBY` `HINCRBYFLOAT` `HRANDFIELD` `HSCAN` |
| Lists | `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` `LPOP` `RPOP` (with count) `LMPOP` `LLEN` `LINDEX` `LSET` `LRANGE` `LTRIM` `LREM` `LINSERT` `LPOS` `LMOVE` `RPOPLPUSH` |
| Sets | `SADD` `SREM` `SISMEMBER` `SMISMEMBER` `SMEMBERS` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SINTERCARD` `SSCAN` |
| Sorted sets | `ZADD` (`NX` `XX` `GT` `LT` `CH` `INCR`) `ZINCRBY` `ZSCORE` `ZMSCORE` `ZREM` `ZCARD` `ZCOUNT` `ZLEXCOUNT` `ZRANK` `ZREVRANK` (`WITHSCORE`) `ZRANGE` (`BYSCORE` `BYLEX` `REV` `LIMIT` `WITHSCORES`) `ZRANGESTORE` `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGEBYLEX` `ZPOPMIN` `ZPOPMAX` `ZMPOP` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `ZREMRANGEBYLEX` `ZRANDMEMBER` `ZSCAN` |
| Sorted-set algebra | `ZUNION` `ZINTER` `ZDIFF` `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` (`WEIGHTS`, `AGGREGATE SUM/MIN/MAX`, `WITHSCORES`; sets count as score 1) `ZINTERCARD` |
| Transactions | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Blocking | `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP` |
| Keys | `RENAME` `RENAMENX` `COPY` `OBJECT ENCODING` `DEL` `UNLINK` `EXISTS` `TOUCH` `TYPE` `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` (`NX` `XX` `GT` `LT`) `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` `KEYS` `SCAN` (`MATCH` `COUNT` `TYPE`) `RANDOMKEY` |
| Server | `INFO` `DBSIZE` `TIME` `FLUSHALL` `FLUSHDB` `MEMORY USAGE` `CONFIG GET/SET` (`maxmemory`, `maxmemory-policy`, `maxmemory-samples`) `CONFIG RESETSTAT` |

Error replies use Redis's prefixes (`ERR`, `WRONGTYPE`, `NOAUTH`, `NOPERM`, `WRONGPASS`, `OOM`, `EXECABORT`), so client libraries map them as usual. `MGET`, `MSET`, `MSETNX`, `SETBIT`, the `*STORE` commands and `EXEC` are atomic, even when their keys fall in different shards.

**Transactions.** `EXEC` runs the queued commands with the shards of every key they name (and of the watched keys) locked, so no other client's command lands in between, as in Redis. A command that addresses the whole keyspace (`KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`, `INFO`, `CONFIG`) makes the transaction lock every shard. `WATCH` compares per-shard version counters striped over 64 groups of keys: a write to another key of the same group also aborts the `EXEC`. That is safe, but less precise than Redis.

**Blocking commands** wait without a thread: a write to one of the keys wakes the waiting connection, which checks again at least every 100 ms until its timeout. The connection reads no further commands while it waits. Inside `MULTI` they never block.

Commands that are not implemented answer `ERR unknown command` or, for scripting, Pub/Sub, `DUMP` / `RESTORE`, `MOVE` and `SWAPDB`, an explicit error naming the guide. They never give a wrong answer. See [What is not supported](CACHE-GUIDE.md#10-what-is-not-supported).

## Expiry and eviction

- **Expiry.** An expired key is removed when it is next read. A background pass also samples keys that have a TTL every `cache_expiry_interval_ms` and deletes the expired ones, so memory is reclaimed even for keys nobody reads again.
- **Memory limit.** The limit is `cache_max_memory` (by default a quarter of `max_memory`, or a quarter of RAM). Memory is counted from the allocator's real block sizes, including hash tables, not from payload lengths.
- **Over the limit.** A write first evicts keys under `cache_eviction_policy`. If memory is still over the limit, the write is refused with `OOM`, as in Redis. Reads and deletes always work.

| Policy | Evicts |
|---|---|
| `allkeys-lru` (default) | least recently used keys |
| `allkeys-lfu` | least frequently used keys (8-bit logarithmic counter with decay) |
| `allkeys-random` | random keys |
| `volatile-lru`, `volatile-lfu`, `volatile-random` | as above, among keys with a TTL only |
| `volatile-ttl` | keys closest to expiry |
| `noeviction` | nothing: writes over the limit fail with `OOM` |

LRU and LFU are approximated by sampling `cache_eviction_samples` keys per eviction, as Redis does. More samples get closer to exact LRU at the cost of more CPU.

## Authentication and permissions

The cache follows the broker port's authentication policy (`auth_required`, or the `broker` surface policy).

- **Open node:** every client may use every command.
- **Authentication required:** a client must send `AUTH <token>` (or `AUTH <user> <password>`, or `HELLO 3 AUTH <user> <password>`) before any other command. Until then the server answers `NOAUTH`, and requests larger than 16 KiB are refused.

| Capability | Allows |
|---|---|
| `cache.read` | reads (`GET`, `MGET`, `EXISTS`, `TTL`, `SCAN`, ...) |
| `cache.write` | writes and deletes; implies `cache.read` |
| `cache.admin` | `FLUSHALL`, `FLUSHDB`, `CONFIG SET`, `CONFIG RESETSTAT` |

The built-in role `cache_client` grants `cache.read` and `cache.write`; `operations` and administrators have all three. Create an application token with:

```sh
rstratix token create --name web-cache --role cache_client
```

A token confined to a tenant can only use keys that start with `<tenant>.`, and cannot run administrative commands, `DBSIZE` or `RANDOMKEY`.

## HTTP API

All endpoints need the capabilities above, with the same token or dashboard session as the rest of the API.

| Method and path | Purpose |
|---|---|
| `GET /api/v1/cache` | statistics: keys, memory, hits, misses, hit ratio, evictions, expirations, connections |
| `GET /api/v1/cache/keys?match=user:*&count=100&cursor=0` | scan keys; repeat with the returned `cursor` until it is `"0"` |
| `GET /api/v1/cache/keys/<key>` | `{"key", "ttl_ms", "value"}` (`value_base64` when the value is not UTF-8); `?raw=true` returns the bytes with an `X-RStratix-TTL-Ms` header |
| `PUT /api/v1/cache/keys/<key>` | JSON body `{"value": "...", "ttl_ms": 60000, "nx": false, "xx": false}`, or any other content type as the raw value (`?ttl_ms=`). An unmet `nx`/`xx` condition returns 409. |
| `DELETE /api/v1/cache/keys/<key>` | `{"deleted": true/false}` |
| `POST /api/v1/cache/flush` | delete every key (`cache.admin`) |

Keys may contain `/`. Everything after `/keys/` is the key.

The dashboard's **Cache** section shows the same statistics, live hit ratio and commands per second. It also has a key browser and, for `cache.admin`, a flush button.

## Configuration

Every setting has a default. Settings marked "runtime" also change with `rstratix config set <key> <value>` or `CONFIG SET`.

| Key | Default | Runtime | Meaning |
|---|---|---|---|
| `cache_enabled` | `true` | no | serve the cache; when false, RESP connections get an error and are closed |
| `cache_max_memory` | `0` | yes | memory limit, for example `2GB` (0 = a quarter of `max_memory`, else of RAM) |
| `cache_eviction_policy` | `allkeys-lru` | yes | see the policy table above |
| `cache_eviction_samples` | `5` | yes | keys sampled per eviction |
| `cache_max_value_bytes` | `536870912` | yes | largest value |
| `cache_expiry_interval_ms` | `100` | yes | active expiry period |
| `cache_lfu_log_factor` | `10` | yes | LFU counter growth (higher = slower) |
| `cache_lfu_decay_minutes` | `1` | yes | LFU counter decay period |
| `cache_compact_max_entries` | `128` | yes | collections up to this many elements stay in the packed encoding |
| `cache_compact_max_value_bytes` | `64` | yes | ...and only while every element is at most this long |
| `cache_shards` | `0` | no | lock shards (0 = auto: a power of two, at least 64 and eight per CPU) |

The cache's memory is reported separately: the resource manager's `memory_pct` excludes it, and `cache_bytes` shows it. This keeps a full cache from looking like broker memory pressure.

## Metrics

| Metric | Type |
|---|---|
| `rstratix_cache_keys`, `rstratix_cache_keys_with_ttl` | gauge |
| `rstratix_cache_memory_bytes`, `rstratix_cache_max_memory_bytes` | gauge |
| `rstratix_cache_hits_total`, `rstratix_cache_misses_total` | counter |
| `rstratix_cache_writes_total`, `rstratix_cache_expired_total`, `rstratix_cache_evicted_total` | counter |
| `rstratix_cache_oom_rejections_total` | counter |
| `rstratix_cache_commands_total` | counter |
| `rstratix_cache_connections` | gauge |

`INFO` returns the usual Redis sections (`server`, `clients`, `memory`, `stats`, `keyspace`), so Redis exporters and dashboards also read it.


## Design

- **Shards.** Keys are spread by a 64-bit hash over independent shards, each with its own spin lock and hash table. Shards are chosen from different hash bits than table slots.
- **Hash tables.** Open addressing with linear probing and backward-shift deletion, so there are no tombstones. Each slot is one 64-bit word: a 48-bit entry pointer plus a 16-bit hash tag, so most probes never touch the entry itself. Tables double at 80% load and shrink in the background when under 1/8 full.
- **Entries.** One allocation per key: a 12-byte header, an 8-byte expiry only when the key has one, then the key and the value. An overwrite that fits the existing block is done in place; `APPEND` grows the block geometrically.
- **Collections.** A key holding a hash, list, set or sorted set points to its own object, and that object's memory counts toward the limit and eviction like a string's. Small collections use one packed buffer of length-prefixed elements: at most `cache_compact_max_entries` elements (128), each at most `cache_compact_max_value_bytes` (64). Larger hashes and sets switch to an open-addressing table with one allocation per field. Lists are chains of packed 8 KiB chunks, so pushes and pops at either end are O(1). Large sorted sets keep a member table plus an ordered index of 256-item chunks. `OBJECT ENCODING` reports the encoding using Redis's names.
- **Networking.** The RESP front end parses pipelined commands straight from the connection's read buffer and appends replies to the connection's reused output buffer. When the writer is idle, it sends with one direct non-blocking write. A client that stops reading makes the server stop reading from it (backpressure) rather than buffer without limit.

## Performance

Measured on a 16-CPU host. The server had 4 CPUs and redis-benchmark ran on separate CPUs. Commands were `redis-benchmark -t set,get -d 64`. Redis 7 ran with persistence off on the same 4 CPUs.

| Workload | RStratix | Redis |
|---|---|---|
| SET, 50 clients, pipeline 32 | 2.52 M ops/s | 1.27 M ops/s |
| GET, 50 clients, pipeline 32 | 2.48 M ops/s | 1.22 M ops/s |
| SET, 100 clients, no pipeline | 400 k ops/s (p50 0.135 ms) | 222 k ops/s (p50 0.40 ms) |
| GET, 100 clients, no pipeline | 363 k ops/s | 235 k ops/s |

Collections, with 100 clients, no pipelining, 100k random keys, and redis-benchmark's own tests. Steady-state rates, in thousands of requests per second:

| Command | RStratix | Redis |
|---|---|---|
| LPUSH / RPUSH | 490 / 496 | 231 / 235 |
| LPOP / RPOP | 462 / 482 | 247 / 247 |
| SADD / SPOP | 459 / 446 | 248 / 265 |
| HSET | 408 | 235 |
| ZADD / ZPOPMIN | 386 / 438 | 201 / 256 |
| LRANGE (first 100) | 211 | 150 |

RStratix uses all four cores where Redis executes commands on one. Per request, though, RStratix currently spends about twice the CPU of Redis (about 9 µs against 4.3 µs) in its shared network layer. A single-core deployment is therefore slower than Redis today; reducing that cost is on the [roadmap](ROADMAP.md).

**Through a real application.** One application's own cache code was run against both
servers: a web-crawling service's session store and crawl-control key, with Redis 8.12 on
default settings. Throughput was at parity, within the run-to-run ranges:

| Workload | RStratix | Redis |
|---|---|---|
| Session calls, sequential (one connection per call) | 14.8 k/s | 16.3 k/s |
| Session calls, 16 tasks | 13.3 k/s | 13.4 k/s |
| Control-key reads, sequential | 55.6 k/s | 58.8 k/s |
| Control-key ops, 16 tasks | 542 k/s | 510 k/s |

Redis used about half the CPU and less memory. See
[benchmarks/application.md](benchmarks/application.md).
