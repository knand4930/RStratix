# Cache

RStratix includes an in-memory key-value cache. It is written from scratch inside RStratix, with no Redis, Dragonfly or other third-party cache code. It speaks the Redis protocol (RESP2 and RESP3), so existing Redis clients and tools work against it unchanged. The same keys are also reachable over the HTTP API.

> **In memory, and separate on every node.** The cache is not replicated: each node of a
> cluster holds different keys, also where queues and streams are replicated. By default a
> restart, a crash or a failover empties it. [Snapshots](#snapshots) (on the development
> branch for 0.19, off by default) let a restarted node fill its cache again, but they are not
> durability: a crash loses what was written since the last one. Keep only what can be rebuilt
> from elsewhere; durable data belongs in streams and queues.

It needs no new port:

| Access | Where | Example |
|---|---|---|
| Redis protocol | the broker port (`tcp_port`, default 7420) | `redis-cli -p 7420 set user:1 alice` |
| HTTP | the management API (`http_port`, default 7480) | `curl -X PUT localhost:7480/api/v1/cache/keys/user:1 -d alice` |

New to the cache? Start with the [cache guide](CACHE-GUIDE.md): connecting from Python, Node.js and Go, common patterns, sizing, monitoring and troubleshooting. This page is the reference.

The broker port tells the two protocols apart from the first bytes a client sends. A binary-protocol frame starts with a 4-byte length whose two high bytes are zero, because no first frame exceeds 64 KiB. A RESP command starts with `*` or a letter. The binary protocol, streams, queues, workers and every existing API behave exactly as before.

## Data model

- Values are strings, hashes, lists, sets or sorted sets. HyperLogLogs and bit fields are strings, and geo indexes are sorted sets, as in Redis. Keys and every element are binary-safe. Keys are up to 65,535 bytes; values are up to `cache_max_value_bytes` (512 MiB by default).
- Each node has its own cache. Cache keys are not replicated between cluster members.
- The cache lives in memory. It can be written to disk as a whole, see [Snapshots](#snapshots). There is no append-only file: `BGREWRITEAOF` returns an error. Durable data belongs in streams and queues.
- There is one logical database: `SELECT 0` succeeds and any other index is refused.

## Commands

| Group | Commands |
|---|---|
| Connection | `PING` `ECHO` `QUIT` `AUTH` `HELLO` (2/3, with `AUTH` and `SETNAME`) `SELECT 0` `RESET` `CLIENT ID/GETNAME/SETNAME/INFO/LIST/SETINFO` `COMMAND` (`COUNT`) `TIME` |
| Strings | `GET` `SET` (`NX` `XX` `GET` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`) `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETEX` `MGET` `MSET` `MSETNX` `APPEND` `STRLEN` `GETRANGE` `SUBSTR` `SETRANGE` |
| Strings (comparison) | `LCS` (`LEN` `IDX` `MINMATCHLEN` `WITHMATCHLEN`) |
| Bitmaps and bit fields | `SETBIT` `GETBIT` `BITCOUNT` `BITPOS` (`BYTE` / `BIT` ranges) `BITOP` (`AND` `OR` `XOR` `NOT` `DIFF` `DIFF1` `ANDOR` `ONE`) `BITFIELD` (`GET` `SET` `INCRBY`, `OVERFLOW WRAP/SAT/FAIL`, `#` offsets) `BITFIELD_RO` |
| HyperLogLog | `PFADD` `PFCOUNT` (one key, or the union of several) `PFMERGE` |
| Geospatial | `GEOADD` (`NX` `XX` `CH`) `GEOPOS` `GEOHASH` `GEODIST` `GEOSEARCH` (`FROMMEMBER` / `FROMLONLAT`, `BYRADIUS` / `BYBOX`, `ASC` `DESC` `COUNT [ANY]` `WITHCOORD` `WITHDIST` `WITHHASH`) `GEOSEARCHSTORE` (`STOREDIST`) `GEORADIUS` `GEORADIUSBYMEMBER` (with `STORE` / `STOREDIST`) `GEORADIUS_RO` `GEORADIUSBYMEMBER_RO` |
| Sorting | `SORT` `SORT_RO` (`BY` pattern or `nosort`, `LIMIT`, `GET` patterns with `#` and `->field`, `ASC` `DESC` `ALPHA`, `STORE`) on lists, sets and sorted sets |
| Pub/Sub | `PUBLISH` `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` `SPUBLISH` `SSUBSCRIBE` `SUNSUBSCRIBE` `PUBSUB CHANNELS/NUMSUB/NUMPAT/SHARDCHANNELS/SHARDNUMSUB` |
| Counters | `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` |
| Hashes | `HSET` `HMSET` `HSETNX` `HGET` `HMGET` `HDEL` `HLEN` `HSTRLEN` `HEXISTS` `HGETALL` `HKEYS` `HVALS` `HINCRBY` `HINCRBYFLOAT` `HRANDFIELD` `HSCAN` |
| Lists | `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` `LPOP` `RPOP` (with count) `LMPOP` `LLEN` `LINDEX` `LSET` `LRANGE` `LTRIM` `LREM` `LINSERT` `LPOS` `LMOVE` `RPOPLPUSH` |
| Sets | `SADD` `SREM` `SISMEMBER` `SMISMEMBER` `SMEMBERS` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SINTERCARD` `SSCAN` |
| Sorted sets | `ZADD` (`NX` `XX` `GT` `LT` `CH` `INCR`) `ZINCRBY` `ZSCORE` `ZMSCORE` `ZREM` `ZCARD` `ZCOUNT` `ZLEXCOUNT` `ZRANK` `ZREVRANK` (`WITHSCORE`) `ZRANGE` (`BYSCORE` `BYLEX` `REV` `LIMIT` `WITHSCORES`) `ZRANGESTORE` `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGEBYLEX` `ZPOPMIN` `ZPOPMAX` `ZMPOP` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `ZREMRANGEBYLEX` `ZRANDMEMBER` `ZSCAN` |
| Sorted-set algebra | `ZUNION` `ZINTER` `ZDIFF` `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` (`WEIGHTS`, `AGGREGATE SUM/MIN/MAX`, `WITHSCORES`; sets count as score 1) `ZINTERCARD` |
| Transactions | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Blocking | `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP` |
| Keys | `RENAME` `RENAMENX` `COPY` `OBJECT ENCODING` `DEL` `UNLINK` `EXISTS` `TOUCH` `TYPE` `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` (`NX` `XX` `GT` `LT`) `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` `KEYS` `SCAN` (`MATCH` `COUNT` `TYPE`) `RANDOMKEY` |
| Server | `INFO` `DBSIZE` `TIME` `FLUSHALL` `FLUSHDB` `MEMORY USAGE` `CONFIG GET/SET` (`maxmemory`, `maxmemory-policy`, `maxmemory-samples`) `CONFIG RESETSTAT` `SAVE` `BGSAVE` `LASTSAVE` |

Error replies use Redis's prefixes (`ERR`, `WRONGTYPE`, `NOAUTH`, `NOPERM`, `WRONGPASS`, `OOM`, `EXECABORT`), so client libraries map them as usual. `MGET`, `MSET`, `MSETNX`, `SETBIT`, the `*STORE` commands and `EXEC` are atomic, even when their keys fall in different shards.

**Transactions.** `EXEC` runs the queued commands with the shards of every key they name (and of the watched keys) locked, so no other client's command lands in between, as in Redis. A command that addresses the whole keyspace (`KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`, `INFO`, `CONFIG`) makes the transaction lock every shard. `WATCH` compares per-shard version counters striped over 64 groups of keys: a write to another key of the same group also aborts the `EXEC`. That is safe, but less precise than Redis.

**Blocking commands** wait without a thread: a write to one of the keys wakes the waiting connection, which checks again at least every 100 ms until its timeout. The connection reads no further commands while it waits. Inside `MULTI` they never block.

Commands that are not implemented answer `ERR unknown command` or, for scripting, `DUMP` / `RESTORE`, `MOVE` and `SWAPDB`, an explicit error naming the guide. They never give a wrong answer. See [What is not supported](CACHE-GUIDE.md#10-what-is-not-supported).

## Pub/Sub

Clients publish messages to named channels; every client subscribed to the channel at that moment receives them. As in Redis, nothing is stored: a message published while nobody listens is gone, and a subscriber that reconnects does not see what it missed. For messages that must survive restarts or be replayed, use RStratix streams and subjects.

- **Channels, patterns, shard channels.** `SUBSCRIBE news` receives messages published to `news`. `PSUBSCRIBE news.*` receives those of every channel matching the glob pattern, as `pmessage` with the pattern. `SSUBSCRIBE` / `SPUBLISH` use a separate set of channels (Redis's sharded Pub/Sub); on RStratix they are delivered like plain channels, and patterns do not see them. `PUBLISH` replies with the number of clients that received the message.
- **Scope.** Channels belong to the node: a message reaches the clients connected to that node only. Cluster members do not forward messages to each other.
- **RESP2.** Once subscribed, a connection may only run `(P|S)SUBSCRIBE`, `(P|S)UNSUBSCRIBE`, `PING` (answered as `["pong", message]`), `QUIT` and `RESET`, as in Redis. Unsubscribing from everything returns it to normal mode.
- **RESP3** (`HELLO 3`). Messages arrive as push replies (`>`), and the connection may run any command while subscribed.
- **Transactions.** `SUBSCRIBE`, `PSUBSCRIBE` and `SSUBSCRIBE` are refused inside `MULTI`, which aborts the transaction. `PUBLISH` may be queued.
- **Ordering.** Messages from one publisher to one channel arrive in the order they were published. Messages from different publishers may interleave.
- **Slow subscribers.** Messages wait in the subscriber's outbound buffer. A subscriber more than `max_pending_bytes` behind is disconnected, with a `flow-control` warning in the log. A publisher never waits for a subscriber.
- **Permissions.** `SUBSCRIBE` and `PSUBSCRIBE` need `cache.read`, `PUBLISH` needs `cache.write`. A tenant's token can only use channels (and patterns) that start with `<tenant>.`, and `PUBSUB CHANNELS` / `NUMSUB` only show those.
- **Monitoring.** `INFO stats` reports `pubsub_channels`, `pubsub_patterns`, `pubsubshard_channels` and `pubsub_messages_published`.

## HyperLogLog, geo, bit fields and SORT

- **HyperLogLog** values use Redis's dense format: 16,384 six-bit registers, standard error 0.81%. A value is 12,304 bytes from the first element, also for small sets; Redis starts with a smaller sparse form. Values written by Redis, including sparse ones, can be stored with `SET` and are read correctly. `PFCOUNT` caches the estimate in the value, as Redis does. With several keys it counts their union without changing them.
- **Geo** positions are stored in sorted sets with the 52-bit geohash score Redis uses, so `ZRANGE`, `ZREM` and the other sorted-set commands work on geo keys. Longitudes are -180..180 and latitudes -85.05112878..85.05112878. Distances use the haversine formula with Redis's earth radius, so results match Redis to the printed precision. A search looks only at the geohash cells around the area. An area that reaches a pole or the 180th meridian scans the whole key instead.
- **`BITFIELD`** treats a string as an array of integers of 1 to 64 bits (`i1`..`i64`, `u1`..`u63`) at any bit offset. `#n` offsets count in units of the type's width. `OVERFLOW WRAP` (default), `SAT` and `FAIL` apply to the `SET` and `INCRBY` operations after them. A write grows the string with zero bytes as needed; `BITFIELD_RO` only reads.
- **`BITOP`** combines strings byte by byte. Shorter strings count as zero-padded. A result that would be empty deletes the destination key, as in Redis.
- **`SORT`** sorts the elements of a list, set or sorted set as numbers (or as strings with `ALPHA`). `BY weight_*` sorts by other keys' values, `BY nosort` skips sorting, `GET` returns other keys' values (`#` is the element itself, `key->field` reads a hash field), and `STORE` writes the result to a list. Inside `MULTI`, a `SORT` with `BY` or `GET` patterns locks every shard, because the keys it reads are only known while it runs. A tenant's patterns and `STORE` key must also start with `<tenant>.`. `SORT_RO` refuses `STORE`.
- **`LCS`** finds the longest common subsequence of two strings. Its cost is the product of their lengths: the command is refused when that table would exceed `cache_max_value_bytes`.

## Expiry and eviction

- **Expiry.** An expired key is removed when it is next read. A background pass also samples keys that have a TTL every `cache_expiry_interval_ms` and deletes the expired ones, so memory is reclaimed even for keys nobody reads again.
- **Memory limit.** The limit is `cache_max_memory` (by default a quarter of `max_memory`, or a quarter of RAM). Memory is counted from the real block sizes (an entry's slab slot or allocator block), including hash tables, not from payload lengths. The process's resident size is higher: in the [benchmarks](benchmarks/cache.md#0120-against-0110), a 128 MiB limit under constant eviction peaked at 173 MiB resident, broker included.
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

## Snapshots

Since 0.19 (not released yet). A snapshot is one file with every key, its value and its absolute expiry. A node that finds one at start fills its cache from it, so the database behind the cache does not take the full load after a restart.

**This is not durability.** After a crash, a kill or a power failure the cache is as it was in the last complete snapshot:

- What was written after that snapshot began is lost. With a timer of N seconds that is up to N seconds plus the time two snapshots take.
- What was **deleted, overwritten or invalidated** after it is back with its old value. Give keys a TTL if a stale value would do harm. The expiry is absolute, so time that passes while the node is down counts.
- After a clean stop with `cache_snapshot_on_shutdown = true`, nothing is lost.
- A snapshot stays until the next one replaces it. If you take one by hand and never again, every later start loads that old one. Delete `cache/snapshot.rsc` in the data directory, or set `cache_snapshot_load = false`, to start empty. `FLUSHALL`, `FLUSHDB` and the HTTP flush remove it, so flushed keys do not come back.

**Turning it on.** Everything is off by default: a node that is upgraded writes nothing to its disk and stops as fast as before.

```ini
cache_snapshot_interval_s  = 300    # one 5 minutes after the last, if anything changed
cache_snapshot_on_shutdown = true   # and one when the node stops
```

| Command | Does |
|---|---|
| `BGSAVE` (also `BGSAVE SCHEDULE`) | begins a snapshot in the background; an error if one is being written |
| `SAVE` | writes one before it answers. As in Redis this is not for production: every client on the same event loop waits, with `cache_threading = single` all of them. Refused inside `MULTI`. |
| `LASTSAVE` | when the last one was completed, in Unix seconds; before the first, the time of the snapshot that was loaded, or of the start |
| `INFO persistence` | the fields Redis clients and exporters read: `loading`, `rdb_changes_since_last_save` (every change of a key counts, some twice), `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`, `rdb_last_bgsave_time_sec` and others; the `aof_*` fields always say "off" |

All need `cache.admin`, except `INFO`.

**What a snapshot contains.** Clients go on reading and writing while it is written.

- Every value is one that its key had at a moment during the snapshot. This holds for large collections too: never half of an `HSET` with several fields.
- Keys are read at different moments. When `MSET`, `EXEC`, `LMOVE` or `SMOVE` changes two keys during the snapshot, it may hold one from before and the other from after. An element that is moved between two lists may be in both or in neither. There is no snapshot of one instant across keys.
- A key that exists the whole time is in it. A key that is renamed meanwhile is in it under the old name, the new one or both.
- Keys that are created, deleted, evicted or that expire during the snapshot may or may not be in it.

**How it is written.** One thread walks through the shards, at most 64 keys or about 64 KiB at a time (more only if a single value is larger), and pauses 50 µs in between. The shard is locked only for such a step. There is no `fork`, so memory does not double. The extra memory is one or two buffers of about 1 MiB, and up to 16 MiB for the names of keys that are renamed meanwhile. A value above 64 KiB is copied in parts. If it is changed between two parts, the copy starts again. After three failed attempts it is copied in one go under the shard's lock, which costs memory for that one value and about as much time as reading it whole once. A large collection that is written to all the time therefore holds up its shard once per snapshot (with `single`, the whole cache).

**What it costs.** Measured with `rstratix-cachebench` on a shared virtual machine with 4 processors, 2 of them for the server: 1 million keys of 64 bytes, 10 reads per write, 50 connections, and one snapshot after another without a break. Medians of 4 runs or more of 10 seconds; runs disturbed by other work on the machine were left out.

| Load | p99 without | p99 during snapshots | Requests per second |
|---|---|---|---|
| as fast as possible, `multi` | 0.21 ms | 0.28 ms | 268,000, then 240,000 |
| as fast as possible, `single` | 0.40 ms | 0.46 ms | 133,000, then 121,000 |
| 60,000 per second, `multi` | 0.029 ms | 0.043 ms | the same |
| 60,000 per second, `single` | 0.026 ms | 0.043 ms | the same |

At 60,000 per second the p99 varies: from 0.025 to 0.09 ms without a snapshot and from 0.04 to 0.14 ms with one. Large values and collections were not measured to the same standard. A snapshot of these keys has 82 MB. It took 2 seconds in the background and 0.2 seconds at shutdown; loading it took 0.2 seconds, with the file still in the memory of the operating system. While no snapshot is written, the speed is that of the version without this feature.

**On disk.** The file is `cache/snapshot.rsc` in the data directory, readable only by the node's user. With [encryption at rest](OPERATIONS.md#encryption-at-rest) it is encrypted like the other stored data. It is written as `snapshot.rsc.tmp`, flushed and renamed, so a crash at any moment leaves the snapshot before. While both exist they need space for two. A snapshot is not begun when the disk has less free space than the cache uses in memory plus 64 MiB. Writing in the background is limited to `cache_snapshot_max_mb_per_s`.

**At start.** Loading begins after streams and queues are recovered, in the background, and they are served meanwhile. Until it is done, cache commands answer `LOADING`, `PING` too, as in Redis. Client libraries know this error, and `PING` is a good readiness probe for the cache. The HTTP API answers 503. Expired keys are skipped. The memory limit applies: keys are evicted by `cache_eviction_policy` as they would be by writes, and how recently or how often they were used is part of the snapshot. With `noeviction` loading stops at the limit and a warning says how many keys were left out. Encodings are chosen again by the current limits. The number of shards and `cache_threading` may differ from the node that wrote it.

**A damaged file** is refused as a whole. Every block has a checksum and its place in the file. The log says `the cache snapshot is damaged or of another version and was refused`, the file is renamed to `snapshot.rsc.refused`, and the node starts with an empty cache.

**At shutdown** the snapshot is written last, after streams and queues are on disk, without pauses or rate limit, and only if something changed since the last one. A large cache makes the stop take longer. The systemd unit gives a node 60 seconds (`TimeoutStopSec`). If that is not enough, the node is killed and the snapshot before remains. A node that is stopped while it is still loading keeps the file it was loading.

**Backups** (`rstratix backup`) leave the snapshot out. Next to a database that went on, the values of the day of the backup would be wrong.

## Authentication and permissions

The cache follows the broker port's authentication policy (`auth_required`, or the `broker` surface policy).

- **Open node:** every client may use every command.
- **Authentication required:** a client must send `AUTH <token>` (or `AUTH <user> <password>`, or `HELLO 3 AUTH <user> <password>`) before any other command. Until then the server answers `NOAUTH`, and requests larger than 16 KiB are refused.

| Capability | Allows |
|---|---|
| `cache.read` | reads (`GET`, `MGET`, `EXISTS`, `TTL`, `SCAN`, ...) |
| `cache.write` | writes and deletes; implies `cache.read` |
| `cache.admin` | `FLUSHALL`, `FLUSHDB`, `SAVE`, `BGSAVE`, `LASTSAVE`, `CONFIG SET`, `CONFIG RESETSTAT` |

The built-in role `cache_client` grants `cache.read` and `cache.write`; `operations` and administrators have all three. Create an application token with:

```sh
rstratix token create --name web-cache --role cache_client
```

A token confined to a tenant can only use keys that start with `<tenant>.`, and cannot run administrative commands, `DBSIZE` or `RANDOMKEY`.

## HTTP API

All endpoints need the capabilities above, with the same token or dashboard session as the rest of the API.

| Method and path | Purpose |
|---|---|
| `GET /api/v1/cache` | statistics: keys, memory, hits, misses, hit ratio, evictions, expirations, connections, the last snapshot |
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
| `cache_threading` | `auto` | no | `single`, `multi` or `auto`, see [Threading modes](#threading-modes) |
| `cache_shards` | `0` | no | shards (0 = auto: a power of two, at least 64 and eight per CPU; 16 with `single`) |
| `cache_io_threads` | `0` | no | event loops serving cache connections, one thread each (0 = one per core of the node's budget): the number with `multi`, the most with `auto`. They start with the first Redis-protocol connection; broker connections keep `io_threads` |
| `cache_snapshot_interval_s` | `0` | yes | seconds from the end of one snapshot to the next, if anything changed (0 = no timer), see [Snapshots](#snapshots) |
| `cache_snapshot_on_shutdown` | `false` | yes | write a snapshot when the node stops cleanly |
| `cache_snapshot_load` | `true` | no | fill the cache from the snapshot at start, if there is one |
| `cache_snapshot_max_mb_per_s` | `200` | yes | how fast a snapshot is written in the background, MB/s (0 = no limit); `SAVE` and the one at shutdown have none |

The cache's memory is reported separately: the resource manager's `memory_pct` excludes it, and `cache_bytes` shows it. This keeps a full cache from looking like broker memory pressure.

## Threading modes

`cache_threading` chooses how cache commands are run. It is set per node and needs a restart. Clients see no difference: the same commands, replies and guarantees in every mode.

| Mode | Threads | Choose it for |
|---|---|---|
| `auto` (default) | one event loop at first, more while the loops are busy, up to `cache_io_threads` | most nodes |
| `single` | always one | a small or shared machine, a container with one CPU, or a cache that must never take more than one core |
| `multi` | always `cache_io_threads` (0 = one per core of the node's budget) | a node that is a busy cache all the time: nothing has to grow first |

**How they differ inside**

- **`single`.** One event loop serves every Redis-protocol connection without TLS and also removes expired keys, at most 1 ms at a time, so the cache has no other thread. It takes one lock for all the commands of a read instead of one per command. Requests that arrive by another way (the HTTP API, TLS and QUIC connections) run on the broker's threads and wait for that lock.
- **`multi`.** Connections are spread evenly over the loops. Each shard has its own lock, held for one command on one key; commands on different shards run at the same time.
- **`auto`.** As `multi`, but it starts with one loop. The load is measured every 100 ms. When the loops in use are over 70 % busy for 200 ms, their number doubles. When half of them would be under 35 % busy for 5 s, it halves. A connection moves to its new loop after its next reply and keeps its login, name, protocol version, `WATCH` and queued transaction. A connection with a subscription stays where it is.

`INFO server` shows `cache_threading` and `io_threads_active`, `GET /api/v1/cache` shows `threading` and `threads`, and the metric is `rstratix_cache_threads`.

**Guarantees, the same in every mode**

| Operation | Guarantee |
|---|---|
| A command on one key, `INCR`, `APPEND`, `SETBIT` and other read-and-change commands included | atomic; every client sees the result as soon as the reply is sent |
| `MGET`, `MSET`, `MSETNX`, `RENAME`, `COPY`, `BITOP`, `PFMERGE`, `LMOVE`, set and sorted-set algebra, `*STORE` | atomic over all their keys |
| `MULTI` / `EXEC`, with `WATCH` | atomic and isolated: no other client's command runs in between or sees half of it |
| Commands of one connection | run and answered in the order sent |
| Commands of different connections | in some order that is the same for everyone per key; no order is promised across keys outside the commands above |
| `DEL`, `UNLINK`, `EXISTS`, `TOUCH` with several keys | each key atomic, not the whole command |
| `KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`, `INFO` | shard by shard: writes may happen meanwhile. In `EXEC` they are atomic |
| Eviction and expiry | a key vanishes as a whole, never while a command or transaction is using it |
| `PUBLISH` | messages of one publisher to one channel arrive in order |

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
| `rstratix_cache_threads` (event loops in use) | gauge |
| `rstratix_cache_pubsub_channels`, `rstratix_cache_pubsub_patterns` | gauge |
| `rstratix_cache_pubsub_published_total` | counter |
| `rstratix_cache_snapshots_total`, `rstratix_cache_snapshot_failures_total` | counter |
| `rstratix_cache_snapshot_timestamp_seconds` (when the last complete one began; 0 = there is none) | gauge |
| `rstratix_cache_snapshot_in_progress`, `rstratix_cache_snapshot_duration_seconds`, `rstratix_cache_snapshot_bytes`, `rstratix_cache_snapshot_keys` | gauge |
| `rstratix_cache_loading`, `rstratix_cache_loaded_keys` | gauge |

`INFO` returns the usual Redis sections (`server`, `clients`, `memory`, `persistence`, `stats`, `keyspace`), so Redis exporters and dashboards also read it.


## Design

- **Shards.** Keys are spread by a 64-bit hash over independent shards, each with its own hash table and, unless `cache_threading` is `single`, its own spin lock. A single-threaded cache keeps 16 shards because growing a table copies it at once: 16 small tables make 16 short pauses instead of one long one. Shards are chosen from different hash bits than table slots.
- **Hash tables.** Open addressing with linear probing and backward-shift deletion, so there are no tombstones. Each slot is one 64-bit word: a 48-bit entry pointer plus a 16-bit hash tag, so most probes never touch the entry itself. Tables double at 80% load and shrink in the background when under 1/8 full.
- **Entries.** One allocation per key: a 12-byte header, an 8-byte expiry only when the key has one, then the key and the value. An overwrite that fits the existing block is done in place; `APPEND` grows the block geometrically. Entries up to 224 bytes are carved from 4 KiB pages owned by their shard. An entry is created and freed only under its shard's lock, so a slot freed by an eviction on one thread is reused by the shard's next insert from any thread. Eviction starts in the writing key's own shard, so the slot it frees is usually the one the write takes. Such an entry counts as its share of the page, header and unused tail included. An empty page is returned to the allocator, except the last page of its size class. Larger entries use the general allocator, whose own size classes waste less for them.
- **Collections.** A key holding a hash, list, set or sorted set points to its own object, and that object's memory counts toward the limit and eviction like a string's. Small collections use one packed buffer of length-prefixed elements: at most `cache_compact_max_entries` elements (128), each at most `cache_compact_max_value_bytes` (64). Larger hashes and sets switch to an open-addressing table with one allocation per field. Lists are chains of packed 8 KiB chunks, so pushes and pops at either end are O(1). Large sorted sets keep a member table plus an ordered index of 256-item chunks. A small hash or set needs 40 bytes besides its packed buffer, a small sorted set 48, and whole-number scores take 1 to 7 bytes instead of 8. `OBJECT ENCODING` reports the encoding using Redis's names.
- **Networking.** Cache and broker connections share one port. The first bytes of a connection tell the two protocols apart. A Redis-protocol connection is then moved off the broker's I/O pool onto one of the cache's own event loops: one single-threaded event loop per thread, as many as the [threading mode](#threading-modes) says, started with the first cache connection. Loops share no scheduler queue, so throughput grows with cores. The broker's connections and `io_threads` are unchanged. TLS connections stay on the broker pool.
- **Request path.** The RESP front end parses pipelined commands straight from the connection's read buffer and appends replies to the connection's reused output buffer. When the writer is idle, it sends with one direct non-blocking write. A request costs one read and one write system call and no coroutine switch; only a blocking pop or a client that stops reading suspends the connection. A client that stops reading makes the server stop reading from it (backpressure) rather than buffer without limit. Counters updated per request are striped per thread, so cores do not contend on them.

## Performance

Measured with `rstratix-cachebench`, the load generator in this repository. Each client
thread runs its own event loop over many connections, so the client is not the limit, as
redis-benchmark is above about 4M requests/s. The method and every scenario are in
[benchmarks/cache.md](benchmarks/cache.md).

The setup:

- **Host:** i7-12700F. The server ran on CPUs 0–7 (4 performance cores with
  hyper-threading) and the client on CPUs 8–15.
- **Workload:** 1M keys prefilled, 64-byte values, 1 SET per 10 GETs.
- **Runs:** each cell is the median of 3 runs.
- **Redis 8.12:** persistence off, `--io-threads 8`. That is its fastest multi-threaded
  setting; without it, Redis handles about a quarter of these rates.

| Workload | RStratix | Redis |
|---|---|---|
| 64 clients, no pipelining | **1.01M ops/s**, p99 0.11 ms | 676k ops/s, p99 0.22 ms |
| 400 clients, no pipelining | **985k ops/s**, p99 0.75 ms | 830k ops/s, p99 0.90 ms |
| 2,000 clients, no pipelining | **825k ops/s**, p99 5.1 ms | 710k ops/s, p99 **4.8 ms** |
| 64 clients, pipeline 16 | **7.85M ops/s** | 2.22M ops/s |
| 400 clients, half writes | **1.00M ops/s** | 837k ops/s |
| 400 clients, 1 KiB values | **916k ops/s**, p99 0.92 ms | 798k ops/s, p99 **0.88 ms** |
| 400 clients, 90 % of requests on 1 % of keys | **1.02M ops/s** | 842k ops/s |
| Server CPU per request (400 clients) | **8.0 µs** | 9.3 µs |
| Peak memory, 1M 64-byte keys | **139 MiB** (including the broker) | 146 MiB |

**On one core** (server on CPU 0), RStratix is level with single-threaded Redis without
pipelining. With pipelining it is faster:

| Workload | RStratix | Redis |
|---|---|---|
| 50 clients, no pipelining | 202k–233k ops/s, 4.2–4.9 µs per request | 213k–257k ops/s, 3.8–4.6 µs per request |
| 50 clients, pipeline 16 | **1.60M–1.88M ops/s** | 1.31M–1.48M ops/s |

**0.12.0 against 0.11.0**, same host and tool, 400 clients, no pipelining unless stated,
median of 3 runs. Collections use half writes, half reads or pops, over 1,000 keys:

| Workload | 0.11.0 | 0.12.0 |
|---|---|---|
| `GET` / `SET` 10:1, 1M keys | 514k ops/s, p99 1.03 ms | **990k ops/s**, p99 0.73 ms |
| `LPUSH` / `RPOP` | 546k | **982k** |
| `SADD` / `SPOP` | 521k | **990k** |
| `HSET` / `HGET` | 528k | **968k** |
| `ZADD` / `ZPOPMIN` | 485k | **843k** |
| `INCR` | 559k | **1,006k** |
| `LRANGE key 0 99` | 312k | **530k** |
| 128 MiB limit, every write evicts (`allkeys-lru`) | 524k, 166 MiB peak | **959k**, 173 MiB peak |
| authenticated clients, pipeline 16 | 4.68M | **7.95M** |

Single-key collections (every request on one key), skewed access with LRU and LFU,
and p99 for every row are in [benchmarks/cache.md](benchmarks/cache.md#0120-against-0110).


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
