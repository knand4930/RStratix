# Cache guide

This guide shows how to use the RStratix cache from your applications: how to connect,
common patterns with working examples, how to size and tune it, and what to do when
something goes wrong. For the complete command list, configuration keys, metrics and
internals, see the [cache reference](CACHE.md).

**In short.** The cache is an in-memory key-value store built into every RStratix node.
It speaks the Redis protocol, so Redis clients, libraries and `redis-cli` work with it
unchanged. It listens on the broker port (default **7420**), so there is no extra port,
service or process to run.

> **In memory, and separate on every node.** The cache is not replicated: each node of a
> cluster holds different keys, also where queues and streams are replicated. By default a
> restart, a crash or a failover empties it. [Snapshots](CACHE.md#snapshots) (on the development
> branch for 0.19, off by default) let a restarted node fill its cache again, but they are not
> durability: a crash loses what was written since the last one. Keep only what can be rebuilt
> from elsewhere; durable data belongs in streams and queues.

Contents:

1. [Quick start](#1-quick-start)
2. [Connecting from your application](#2-connecting-from-your-application)
3. [Common patterns](#3-common-patterns)
4. [Transactions and blocking commands](#4-transactions-and-blocking-commands)
5. [Sizing memory and choosing an eviction policy](#5-sizing-memory-and-choosing-an-eviction-policy)
6. [Configuration cheat sheet](#6-configuration-cheat-sheet)
7. [Dashboard, HTTP API and monitoring](#7-dashboard-http-api-and-monitoring)
8. [Security: tokens, roles and tenants](#8-security-tokens-roles-and-tenants)
9. [Troubleshooting](#9-troubleshooting)
10. [What is not supported](#10-what-is-not-supported)
11. [Coming from Redis: differences to know](#11-coming-from-redis-differences-to-know)

---

## 1. Quick start

The cache is on by default. With a node running on this machine:

```bash
redis-cli -p 7420 PING                       # PONG
redis-cli -p 7420 SET greeting "hello" EX 60 # OK (expires in 60 s)
redis-cli -p 7420 GET greeting               # "hello"
redis-cli -p 7420 TTL greeting               # 57
```

If the node requires authentication (`auth_required = true`, the default for
production installs), create a token for your application once:

```bash
rstratix token create --name my-app --role cache_client
```

The token is printed once. Store it in your secret manager, then pass it as the
password:

```bash
export RSTRATIX_TOKEN=...                   # the token printed above
redis-cli -p 7420 -a "$RSTRATIX_TOKEN" SET user:1 alice
redis-cli -p 7420 -a "$RSTRATIX_TOKEN" GET user:1
```

Without a valid token, every command except `PING`, `HELLO`, `AUTH` and `QUIT` answers
`NOAUTH Authentication required.`

## 2. Connecting from your application

Use your language's usual Redis client. Set the port to the RStratix broker port and
the password to the token. Leave the username empty or set it to `default`.

**Python** ([redis-py](https://github.com/redis/redis-py)):

```python
import os, redis

r = redis.Redis(host="localhost", port=7420, password=os.environ["RSTRATIX_TOKEN"],
                decode_responses=True)          # protocol=3 also works
r.set("user:1", "alice", ex=3600)
print(r.get("user:1"))
```

**Node.js** ([ioredis](https://github.com/redis/ioredis)):

```js
const Redis = require("ioredis");
const r = new Redis({ host: "localhost", port: 7420, password: process.env.RSTRATIX_TOKEN });
await r.set("user:1", "alice", "EX", 3600);
console.log(await r.get("user:1"));
```

**Go** ([go-redis v9](https://github.com/redis/go-redis)):

```go
rdb := redis.NewClient(&redis.Options{
    Addr:     "localhost:7420",
    Password: os.Getenv("RSTRATIX_TOKEN"),
})
rdb.Set(ctx, "user:1", "alice", time.Hour)
val, err := rdb.Get(ctx, "user:1").Result()
```

**Java** (Jedis), **.NET** (StackExchange.Redis), **Rust** (redis-rs) and others work the
same way: host, port 7420, the token as the password, database 0.

**HTTP**, for scripts and tools that do not speak Redis:

```bash
H="Authorization: Bearer $RSTRATIX_TOKEN"
curl -X PUT -H "$H" -H 'Content-Type: application/json' \
     localhost:7480/api/v1/cache/keys/user:1 -d '{"value":"alice","ttl_ms":3600000}'
curl -H "$H" localhost:7480/api/v1/cache/keys/user:1      # {"key":"user:1","ttl_ms":...,"value":"alice"}
curl -X DELETE -H "$H" localhost:7480/api/v1/cache/keys/user:1
```

**Connection tips**

- Use a connection pool and keep connections open. The server handles thousands of
  connections, and each idle one costs little.
- Pipelining (sending many commands before reading the replies) is supported and is the
  fastest way to do bulk work. Most clients expose it as `pipeline()`.
- Both RESP2 and RESP3 work. Clients that send `HELLO 3` get RESP3 maps, sets and doubles.
- Only database 0 exists. Leave the client's `db` setting at 0.
- With TLS on the broker port (`tls_cert` / `tls_key`), enable TLS in the client
  (`rediss://` URLs, `ssl=True` in redis-py).

## 3. Common patterns

The examples use redis-py; the commands are the same in every client.

### Cache-aside (read-through caching)

Read from the cache first. On a miss, load from the database and store the result with
a TTL, so stale entries age out on their own.

```python
def get_user(user_id):
    key = f"user:{user_id}"
    if (cached := r.get(key)) is not None:
        return json.loads(cached)
    user = db.load_user(user_id)
    r.set(key, json.dumps(user), ex=300)   # 5 minutes
    return user

def update_user(user):
    db.save_user(user)
    r.delete(f"user:{user['id']}")         # invalidate; the next read refills it
```

To stop many clients from rebuilding the same expired entry at once (a *cache
stampede*), let one client take a short lock with `SET ... NX`:

```python
if r.set(f"lock:{key}", "1", nx=True, ex=10):   # only one client wins
    try:
        value = rebuild()
        r.set(key, value, ex=300)
    finally:
        r.delete(f"lock:{key}")
else:
    time.sleep(0.05)                            # others wait briefly, then read again
```

### Sessions

```python
r.hset("session:abc123", mapping={"user": "42", "role": "admin"})
r.expire("session:abc123", 1800)               # 30 minutes
r.hgetall("session:abc123")
r.getex("token:xyz", ex=1800)                  # read a string and extend its TTL
```

### Counters and rate limiting

`INCR` is atomic, so concurrent requests never lose a count. A fixed-window limit of 100
requests a minute per client:

```python
def allowed(client_id):
    key = f"rate:{client_id}:{int(time.time() // 60)}"
    p = r.pipeline()                     # MULTI ... EXEC
    p.incr(key)
    p.expire(key, 60, nx=True)           # set the TTL on the first hit only
    count, _ = p.execute()
    return count <= 100
```

### Leaderboards (sorted sets)

```python
r.zincrby("scores", 10, "alice")
r.zadd("scores", {"bob": 25, "carol": 40})
r.zrevrange("scores", 0, 9, withscores=True)   # top 10
r.zrevrank("scores", "alice")                  # 0-based position
r.zunionstore("scores:week", ["scores:mon", "scores:tue", "scores:wed"])  # combine days
```

### Job queues (lists)

Producers push, workers block until a job arrives, with no polling:

```python
r.lpush("jobs", json.dumps({"task": "resize", "img": 7}))

while True:                                     # worker
    item = r.brpop("jobs", timeout=5)           # None after 5 s with no job
    if item:
        _, payload = item
        handle(json.loads(payload))
```

For at-least-once processing, move each job to a per-worker "processing" list
atomically, and remove it once it is done:

```python
job = r.blmove("jobs", "jobs:processing:w1", timeout=5, src="RIGHT", dest="LEFT")
if job:
    handle(job)
    r.lrem("jobs:processing:w1", 1, job)
```

For durable queues that survive restarts, with acknowledgements, retries and dead
letters, use RStratix **queues** instead of cache lists (see the main README). The
cache lives in memory; [snapshots](CACHE.md#snapshots) only make it warm again after a restart.

### Unique visitors and feature flags (bitmaps)

```python
day = "visits:2026-12-03"
r.setbit(day, user_id, 1)          # mark user_id as seen today
r.getbit(day, user_id)             # 1
r.bitcount(day)                    # distinct users today
```

### Counting unique items (HyperLogLog)

A bitmap needs one bit per possible ID. A HyperLogLog counts distinct items of any kind
(user IDs, IP addresses, search terms) in a fixed 12 KB per key, with about 0.8% error:

```python
r.pfadd("uniq:2026-12-03", "user:17", "user:42", "user:17")
r.pfcount("uniq:2026-12-03")                          # 2
r.pfcount("uniq:2026-12-02", "uniq:2026-12-03")       # distinct across both days
r.pfmerge("uniq:week49", "uniq:2026-12-01", "uniq:2026-12-02", "uniq:2026-12-03")
```

Use a set instead when you need the exact count or the members themselves.

### Nearby places (geo)

```python
r.geoadd("stores", (77.5946, 12.9716, "blr-1"), (77.6408, 12.9784, "blr-2"))
r.geodist("stores", "blr-1", "blr-2", unit="km")     # 5.0647
r.geosearch("stores", longitude=77.60, latitude=12.97,
            radius=3, unit="km", withdist=True, sort="ASC")
# [['blr-1', 0.6119]]
```

A geo key is a sorted set, so `ZREM stores blr-2` removes a place and `ZCARD stores`
counts them.

### Compact counters (bit fields)

`BITFIELD` packs many small integers into one string, for example 8-bit counters
per hour of the day in 24 bytes:

```python
r.bitfield("hits:page:7").incrby("u8", "#13", 1).execute()   # hour 13; [1]
r.bitfield("hits:page:7", default_overflow="SAT").incrby("u8", "#13", 500).execute()  # [255]
r.bitfield_ro("hits:page:7", "u8", "#13")                   # [255]
```

`OVERFLOW SAT` stops at the type's limit, `WRAP` (the default) wraps around, and `FAIL`
leaves the value unchanged and returns nil.

### Sorting by another key (SORT)

```python
r.rpush("cart:1", "sku:9", "sku:3", "sku:5")
r.mset({"price:sku:9": 20, "price:sku:3": 5, "price:sku:5": 12})
r.sort("cart:1", by="price:*", get=["#", "price:*"])
# ['sku:3', '5', 'sku:5', '12', 'sku:9', '20']
```

`SORT` reads one key per element for every `BY` and `GET` pattern, so keep it to lists
of thousands of elements. For rankings that change often, keep a sorted set instead.

### Live notifications (Pub/Sub)

```python
p = r.pubsub()
p.subscribe("orders.created")
p.psubscribe("orders.*")                  # every channel starting with "orders."
r.publish("orders.created", "order:981")  # returns 2: one channel and one pattern match

for msg in p.listen():
    if msg["type"] in ("message", "pmessage"):
        print(msg["channel"], msg["data"])
```

Messages are not stored. A subscriber that is offline, or connected to another node,
misses them. Use RStratix streams or subjects when every message must arrive.

### Tags and set algebra

```python
r.sadd("tag:python", "post:1", "post:7")
r.sadd("tag:redis", "post:7", "post:9")
r.sinter("tag:python", "tag:redis")       # {'post:7'}
r.sintercard(2, ["tag:python", "tag:redis"])
```

### Iterating over keys safely

Never use `KEYS *` on a large cache: it walks every key in one call. Use `SCAN`, which
returns a page at a time:

```python
for key in r.scan_iter(match="session:*", count=500):
    ...
for key in r.scan_iter(_type="hash"):      # only hashes
    ...
```

## 4. Transactions and blocking commands

### MULTI / EXEC

Commands sent between `MULTI` and `EXEC` are queued, then run together. While they run,
no other client's command touches the keys involved, so other clients never see a
half-applied transaction. `DISCARD` drops the queue. If a queued command was invalid
(wrong number of arguments, unknown command), `EXEC` refuses the whole transaction with
`EXECABORT`.

```python
p = r.pipeline()          # redis-py wraps the commands in MULTI / EXEC
p.decrby("account:a", 30)
p.incrby("account:b", 30)
p.execute()
```

As in Redis, there is no rollback. If a command fails while `EXEC` runs (for example
`INCR` on a non-number), the other commands still apply and that command's slot in the
reply holds the error.

### Optimistic locking with WATCH

`WATCH` makes the next `EXEC` fail (it returns nil, and redis-py raises `WatchError`) if
any watched key changed after the `WATCH`. Retry in a loop:

```python
def add_to_balance(key, amount):
    with r.pipeline() as p:
        while True:
            try:
                p.watch(key)
                balance = int(p.get(key) or 0)
                p.multi()
                p.set(key, balance + amount)
                p.execute()
                return
            except redis.WatchError:
                continue          # someone else changed it: read again
```

The same approach gives a safe "release the lock only if I still own it", which in
Redis is usually done with a Lua script:

```python
def release(lock_key, my_token):
    with r.pipeline() as p:
        try:
            p.watch(lock_key)
            if p.get(lock_key) == my_token:
                p.multi()
                p.delete(lock_key)
                p.execute()
        except redis.WatchError:
            pass                  # it changed under us: it is not ours any more
```

### Blocking pops

`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX` and `BZMPOP`
wait until an element arrives or the timeout (in seconds, decimals allowed; `0` waits
forever) passes. A timeout returns nil. Inside `MULTI`, they never wait: they behave
like their non-blocking forms. While a connection waits, it does not run other
commands, so use separate connections for blocking workers and for ordinary traffic.

## 5. Sizing memory and choosing an eviction policy

**How much memory does the cache get?** `cache_max_memory`. The default, `0`, means a
quarter of the node's `max_memory`, or a quarter of the machine's RAM when `max_memory`
is not set. Set it explicitly in production:

```bash
rstratix config set cache_max_memory 4GB      # takes effect at once, no restart
```

Memory is measured from real allocations, including the per-key overhead and hash
tables. To see what a key costs: `MEMORY USAGE <key>`. A small string key with a short
value takes about 25–40 bytes, and a 1 KB value about 1.3 KB.

Leave headroom above the limit for the rest of the process: the broker, connection
buffers, and partly used allocator pages. In the
[benchmarks](benchmarks/cache.md#0120-against-0110), a 128 MiB limit with every write
evicting peaked at 173 MiB resident. Plan on the limit plus about 50 MiB, and more with
many connections or a busy broker on the same node.

**What happens when it is full?** Before each write that needs memory, the cache evicts
keys according to `cache_eviction_policy`. If it still cannot get under the limit, the
write fails with `OOM command not allowed when used memory > 'maxmemory'`. Reads and
deletes always work.

| Your workload | Policy |
|---|---|
| A general-purpose cache: everything can be rebuilt | `allkeys-lru` (default) |
| Some keys are much more popular than others, over long periods | `allkeys-lfu` |
| Mixed: some keys must never be evicted (give them no TTL), others are disposable (give them a TTL) | `volatile-lru` or `volatile-lfu` |
| Short-lived data where the soonest-to-expire should go first | `volatile-ttl` |
| The cache is a primary store: refuse writes instead of losing data | `noeviction` |

Raising `cache_eviction_samples` (default 5) from 5 to 10 makes LRU and LFU choose
victims more precisely, at a little extra CPU per eviction.

**Compact collections.** Small hashes, sets, sorted sets and lists are stored in a packed
form that uses a few bytes per element. A collection switches to the faster hash table
form once it has more than `cache_compact_max_entries` elements (128), or holds an
element longer than `cache_compact_max_value_bytes` (64). Raise them to save memory on
many small collections; lower them if commands on mid-sized collections are slow.
`OBJECT ENCODING <key>` shows which form a key uses.

**Keeping the cache warm across restarts** (since 0.19). By default a
restarted node starts with an empty cache, and the database behind it takes the full load.
With these two settings the node writes its cache to disk every five minutes, and once more
when it stops, and fills it again at start:

```bash
rstratix config set cache_snapshot_interval_s 300
rstratix config set cache_snapshot_on_shutdown true
```

Before you turn it on, know what it does not do:

- **It is not durability.** A crash loses what was written since the last snapshot began:
  up to the interval plus the time two snapshots take.
- **Old values can return.** A key that you deleted or changed after the last snapshot has its
  old value again after a crash. If your application invalidates keys, give them a TTL as well.
- **It uses the disk of your streams and queues.** Each snapshot writes the whole cache, and
  two copies exist for a moment.
- While a large cache is loaded, cache commands answer `LOADING`. Streams and queues work.

The details, and what is true for several keys that change together, are in the
[reference](CACHE.md#snapshots).

## 6. Configuration cheat sheet

Set these in `rstratix.conf`, or change them while the node runs with
`rstratix config set <key> <value>` (or `CONFIG SET` from a Redis client, for the
`maxmemory*` names). Every key has a working default; change only what you need.

| Key | Default | When to change it |
|---|---|---|
| `cache_enabled` | `true` | `false` turns the cache off; Redis clients then get an error. Needs a restart. |
| `cache_max_memory` | `0` (a quarter of the node or RAM) | always set it in production, for example `4GB` |
| `cache_eviction_policy` | `allkeys-lru` | see the table in section 5 |
| `cache_eviction_samples` | `5` | 10 for more precise LRU / LFU |
| `cache_max_value_bytes` | `536870912` (512 MiB) | lower it to stop clients from storing huge values by mistake |
| `cache_expiry_interval_ms` | `100` | lower it when many keys expire and memory must come back sooner |
| `cache_lfu_log_factor` | `10` | LFU: higher values make the hit counter grow more slowly |
| `cache_lfu_decay_minutes` | `1` | LFU: how quickly old popularity fades |
| `cache_compact_max_entries` | `128` | see "Compact collections" above |
| `cache_compact_max_value_bytes` | `64` | see "Compact collections" above |
| `cache_shards` | `0` (automatic) | leave it alone unless support asks; needs a restart |
| `cache_threading` | `auto` | `single` keeps the cache on one core, for small or shared machines; `multi` uses all its threads from the start. `auto` adds threads while the cache is busy. See [threading modes](CACHE.md#threading-modes). Needs a restart. |
| `cache_io_threads` | `0` (one per core) | event loops serving cache connections; with `auto`, the most it may use. Lower it, for example to half the cores, on a node where the broker also carries heavy traffic, so cache clients cannot take every core. Needs a restart. |
| `cache_snapshot_interval_s` | `0` (off) | 300 keeps the cache warm across restarts, see section 5 |
| `cache_snapshot_on_shutdown` | `false` | `true` to lose nothing in a planned restart |
| `cache_snapshot_load` | `true` | `false` to start empty although there is a snapshot. Needs a restart. |
| `cache_snapshot_max_mb_per_s` | `200` | lower it when snapshots slow down streams and queues on the same disk |

The settings for memory, eviction and packed collections are also editable in the dashboard's **Cache** section.

## 7. Dashboard, HTTP API and monitoring

**Dashboard.** Open the dashboard (`http://<node>:7480/`) and choose **Cache**. It
shows:

- live commands per second, memory use against the limit, and the hit ratio;
- keys by type (strings, hashes, lists, sets, sorted sets);
- the settings, which you can edit there;
- a key browser with a pattern and type filter. Selecting a key shows its value, TTL,
  size and encoding; collections open in a side panel.

Administrators also get a **Flush** button.

**From a Redis client.** `INFO` (sections `server`, `clients`, `memory`, `persistence`,
`stats`, `keyspace`), `DBSIZE`, `MEMORY USAGE <key>`, `OBJECT ENCODING <key>`, `CLIENT LIST`.

**HTTP.** `GET /api/v1/cache` returns keys, memory, hits, misses, hit ratio, evictions,
expirations and connections. `GET /api/v1/cache/keys?match=user:*&type=hash` lists
keys. See the [reference](CACHE.md#http-api) for every endpoint.

**Prometheus.** The node's `/metrics` endpoint exports `rstratix_cache_*` metrics. Good
alerts to set:

| Alert when | Means |
|---|---|
| `rstratix_cache_memory_bytes / rstratix_cache_max_memory_bytes > 0.9` for 10 minutes | the cache is full; evictions are about to rise |
| `rate(rstratix_cache_evicted_total[5m])` is high | the cache is too small for the working set |
| `rate(rstratix_cache_oom_rejections_total[5m]) > 0` | writes are being refused (`noeviction`, or nothing can be evicted) |
| `rstratix_cache_snapshot_failures_total` rises, or `time() - rstratix_cache_snapshot_timestamp_seconds` is far above your interval while keys change | snapshots fail (the log says why: often too little disk space) |
| the hit ratio drops: `rate(hits) / (rate(hits) + rate(misses))` | keys expire too early, or the cache is too small |

## 8. Security: tokens, roles and tenants

| Capability | Allows |
|---|---|
| `cache.read` | reading keys (`GET`, `HGETALL`, `SCAN`, ...) |
| `cache.write` | everything in `cache.read`, plus writing and deleting keys |
| `cache.admin` | `FLUSHALL`, `FLUSHDB`, `SAVE`, `BGSAVE`, `LASTSAVE`, `CONFIG SET`, `CONFIG RESETSTAT` |

- Give applications the built-in `cache_client` role (`cache.read` and `cache.write`).
- Give a read-only reporting job a custom role with only `cache.read`:
  `rstratix role create cache-reader --cap cache.read`.
- **Tenants.** A token that belongs to a tenant (`--tenant acme`) can only use keys that
  start with `acme.`, in every command, including multi-key commands such as `MGET`,
  `SINTERCARD` and `ZUNIONSTORE`. It cannot run administrative commands, `DBSIZE` or
  `RANDOMKEY`. Name your keys `acme.user:1`, `acme.session:abc`, and so on.
  Pub/Sub channels and patterns follow the same rule (`acme.orders.*`), as do the `BY`,
  `GET` and `STORE` keys of `SORT`.
- Revoking a token (`rstratix token revoke`), or its expiry, also closes the cache
  connections already signed in with it.

## 9. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `NOAUTH Authentication required.` | Authentication is on. Pass the token as the client's password. |
| `WRONGPASS invalid username-password pair` | The token is wrong, expired or revoked. Create a new one. |
| `NOPERM ... (needs cache.write)` | The token's role lacks the capability. Use the `cache_client` role. |
| `NOPERM ... (tenant keys must start with 'acme.')` | A tenant token used a key outside its prefix. |
| `OOM command not allowed when used memory > 'maxmemory'` | The cache is full and nothing could be evicted. Raise `cache_max_memory`, switch from `noeviction`, or set TTLs on keys under a `volatile-*` policy. |
| `WRONGTYPE Operation against a key holding the wrong kind of value` | The key holds another type, for example `HGET` on a string. Check with `TYPE <key>`. |
| `ERR ... is not supported by the RStratix cache` | See [What is not supported](#10-what-is-not-supported). |
| The connection closes right after connecting | `cache_enabled = false` on that node, or the client sent a request larger than 16 KiB before authenticating. |
| `ERR Can't execute '...': only (P\|S)SUBSCRIBE / ... are allowed in this context` | A RESP2 connection that is subscribed can only manage subscriptions. Use a second connection for other commands, or `HELLO 3`. |
| A subscriber is disconnected while messages are flowing | It fell more than `max_pending_bytes` behind (log: `slow cache subscriber disconnected`). Read faster, or raise `max_pending_bytes`. |
| `WRONGTYPE Key is not a valid HyperLogLog string value.` | `PF*` on a string that is not a HyperLogLog. |
| `EXEC` returns nil | A watched key changed. Retry the transaction; see section 4. |
| `EXECABORT Transaction discarded` | A command queued after `MULTI` was invalid. Fix it; nothing ran. |
| A `BLPOP` never returns | Nothing was pushed to those keys and the timeout is `0` (wait forever). Use a timeout. |
| All keys are gone after a restart | Expected, unless snapshots are on (section 5). If they are, look in the log for `cache snapshot`. |
| Keys are back with old values after a crash | They come from the last snapshot. Use a TTL, a shorter interval, or `FLUSHALL`. |
| `LOADING the cache is loading its snapshot` | The node has just started. Try again; most clients do so by themselves. |
| A low hit ratio | Keys expire too soon, or the cache is too small (check evictions). |

## 10. What is not supported

These commands return a clear error rather than a wrong answer:

| Feature | Commands | Use instead |
|---|---|---|
| Lua scripting and functions | `EVAL`, `EVALSHA`, `SCRIPT`, `FUNCTION`, `FCALL` | `MULTI` / `EXEC` with `WATCH` (section 4) |
| Append-only file, single-key dumps | `BGREWRITEAOF`, `DUMP`, `RESTORE` | Keep durable data in RStratix streams and queues. [Snapshots](CACHE.md#snapshots) are supported. |
| Multiple databases | `SELECT 1`, `MOVE`, `SWAPDB` | key prefixes, or tenants |
| Replication between nodes | (each node has its own cache) | point clients that must share data at the same node |

Other Redis commands not implemented yet answer `ERR unknown command`. These are
Redis streams (`X*`; RStratix has its own streams), hash-field expiry (`HEXPIRE`),
`WAIT`, `CLIENT TRACKING`, keyspace notifications, `PFDEBUG` / `PFSELFTEST` and the
`ACL` commands (use tokens and roles).

## 11. Coming from Redis: differences to know

- **All cores are used.** Commands on different keys run in parallel, so throughput keeps
  growing with the CPUs you give the node. Each single command is still atomic, as in
  Redis.
- **`MGET`, `MSET` and transactions are atomic** across all their keys, as in Redis.
  Other multi-key commands (`DEL k1 k2`, `EXISTS k1 k2`, `SUNION`, ...) handle their keys
  one by one. Wrap them in `MULTI` / `EXEC` if you need one consistent snapshot.
- **`WATCH` can abort when nothing you watch changed.** Version counters are shared by
  groups of keys, so a write to an unrelated key in the same group also fails the
  `EXEC`. This is rare, and the usual retry loop handles it.
- **A transaction with a whole-keyspace command** (`KEYS`, `SCAN`, `DBSIZE`, `FLUSHALL`,
  `INFO`, `CONFIG`) holds the entire cache while it runs. Keep such transactions short.
- **Blocking pops are not strictly first-come, first-served.** When several clients wait
  on the same list, each push wakes them all and one of them gets the element.
- **Lexicographic ranges** (`ZRANGEBYLEX` and similar) walk the whole sorted set. They
  are fine for sets of thousands of members, but slow on millions.
- **Snapshots, but no append-only file and no replication.** Snapshots are off by default, so
  a restarted node starts with an empty cache. The file has its own format: Redis cannot read
  it, and an RDB file cannot be loaded. A Redis snapshot is one instant for all keys (`fork`).
  Here each key is from its own moment while the snapshot was written. Two nodes do not share
  keys.
- **`FLUSHALL` removes the snapshot**, with or without a timer.
- **Pub/Sub stays on one node.** A message reaches the subscribers connected to the node
  it was published on. `SPUBLISH` / `SSUBSCRIBE` work, but on RStratix they are plain
  channels kept apart from the others, not tied to a cluster slot.
- **A HyperLogLog is 12 KB from its first element.** Redis keeps small ones in a sparse
  form of a few hundred bytes. RStratix reads that form but always writes the dense one,
  so many tiny HyperLogLogs use more memory than in Redis.
- **`SORT` with `BY` or `GET` inside `MULTI`** holds the entire cache while the
  transaction runs, like a whole-keyspace command.
