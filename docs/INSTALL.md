# Installing and running RStratix

Audience: administrators installing RStratix on Linux servers.

The primary installation method is a **native package plus systemd**. A default install
runs one process with the minimal profile: broker, task queues, storage and a management
API bound to loopback. Docker and Kubernetes support are optional packages, and nothing
optional is installed or running unless you choose it.

Supported platforms: Linux (x86-64, aarch64) with glibc 2.38+ and OpenSSL 3. Windows
and macOS are **not supported**, because the node relies on Linux facilities such as
`/proc`, epoll and systemd.

## 1. Install the package

Current release: **0.19.0**. Its files are in [`dist/v0.19.0/`](../dist/v0.19.0/) and on
the [Releases page](https://github.com/knand4930/RStratix/releases), which also keeps
every earlier tagged release. Download the
package into a folder every user can read, such as `/tmp`; from your home folder apt
prints a harmless `_apt ... Permission denied` notice.

On Ubuntu 24.04, 26.04 and 26.10 the easiest way is the PPA; `apt upgrade` then installs
new releases:

```bash
sudo add-apt-repository ppa:knand4930/rstratix
sudo apt update && sudo apt install rstratix   # add-ons: rstratix-monitoring, rstratix-logging, ...
```

Otherwise:

```bash
# Debian / Ubuntu / Mint
cd /tmp && curl -LO https://github.com/knand4930/RStratix/raw/main/dist/v0.19.0/rstratix_0.19.0_amd64.deb
sudo apt install ./rstratix_0.19.0_amd64.deb             # includes the web dashboard
# RHEL / Rocky / Alma / Fedora (packages built where rpmbuild is available)
sudo dnf install ./rstratix-0.19.0-1.x86_64.rpm
# Arch: build from packaging/arch/PKGBUILD with makepkg
```

The core package `rstratix` installs only:

| Path | Content |
|---|---|
| `/usr/bin/rstratixd`, `/usr/bin/rstratix`, `/usr/bin/rsxctl`, `/usr/bin/rstratix-connect` | daemon, admin CLI, messaging CLI, [connectors](CONNECTORS.md) |
| `/usr/lib/systemd/system/rstratix.service`, `rstratix@.service` | systemd units (not started or enabled automatically) |
| `/etc/rstratix/rstratix.conf` | configuration (conffile: your edits survive upgrades) |
| `/etc/rstratix/conf.d/50-dashboard.conf`, `/usr/share/rstratix/dashboard/` | web dashboard (on by default, loopback only; disable with `rstratix component remove dashboard`) |
| `/usr/share/doc/rstratix/` | documentation |

The install script creates the system user `rstratix` and the directories
`/var/lib/rstratix` (data) and `/var/log/rstratix`. Runtime dependencies are `libc6`
(2.38 or newer), `libssl3` and `libjemalloc2`; apt installs them. The libstdc++ runtime is
linked statically. The binary tarball ships its own jemalloc and needs only glibc and
OpenSSL 3.

### Optional component packages

Each package adds a drop-in to `/etc/rstratix/conf.d/` (plus assets) and turns on exactly
one feature. Without them those features do not run and cost no memory or CPU.

| Package | Adds |
|---|---|
| `rstratix-monitoring` | `/metrics`, monitoring API, alert engine, Grafana dashboard + Prometheus config |
| `rstratix-logging` | structured log store with search, trace/request-id lookup, export and live tail; without it logs go to journald only |
| `rstratix-cluster-tools` | `rstratix-bench` and a cluster configuration template |
| `rstratix-docker` | Dockerfile and Compose stack (`/usr/share/rstratix/docker`) |
| `rstratix-kubernetes` | manifests and Helm chart (`/usr/share/rstratix/kubernetes`) |

After adding a component package, run `sudo rstratix restart`, because listeners bind at
startup.

## 2. First start

```bash
sudo rstratix config                    # optional: interactive editor (validates, backs up)
sudo rstratix start                     # = systemctl start rstratix, then a health check
sudo rstratix generate --token --data-dir /var/lib/rstratix
sudo rstratix enable                    # start at boot (= systemctl enable rstratix)
rstratix status
```

`generate --token` uses the one-time bootstrap token written on first start, creates your
administrator token, saves it for the CLI in `~/.config/rstratix/credentials.json` (mode
0600), and prints it once. Revoke the bootstrap token afterwards, as the command suggests.

## 3. systemd is the process supervisor

`rstratix start|stop|restart|enable|disable|reload|status` call `systemctl` for
`rstratix.service` when the unit is installed, so there is never a second process
manager. Inside the process, RStratix supervises only its own worker threads (it
restarts a crashed scheduler thread, for example). `systemctl` and `journalctl` work as
usual:

```bash
sudo systemctl status rstratix
sudo journalctl -u rstratix -f
sudo systemctl reload rstratix   # SIGHUP: re-read rstratix.conf + conf.d, apply dynamic keys
```

With a service name, the same commands act on the internal services of the running
node, for example `rstratix restart scheduler` or `rstratix start dashboard`.

**Second instance on one host** (for example a dedicated management server next to a data
node): create `/etc/rstratix/mgmt.conf` (profile `management`, its own `data_dir` and
ports), then `sudo systemctl enable --now rstratix@mgmt`.

**Resource limits** are not capped in the shipped unit. Add a drop-in with
`systemctl edit rstratix`, for example:

```ini
[Service]
MemoryMax=900M
CPUAffinity=0-1
```

The unit sets `LimitNOFILE=1048576` and `MALLOC_ARENA_MAX=2`.

## 4. Profiles

A profile supplies starting values; every key can still be overridden.

| Profile | Runs |
|---|---|
| `minimal` (package default) | broker, task queues, storage, management API on loopback; 2 I/O threads, 4 KB read buffers, journald logging. No monitoring endpoint, log store, WebSocket, alerting or pipelines. The dashboard comes from the `50-dashboard.conf` drop-in that the package and `rstratix install` add. |
| `standard` | minimal + metrics endpoint, alerting, pipelines, all cores |
| `full` | every surface (dashboard, monitoring, logging, WebSocket, pipelines) |
| `cluster` | binds 0.0.0.0 with required auth; add `cluster_secret` and seeds |
| `production` | cluster + JSON logs, crash dumps, exposed management/monitoring with auth |
| `management` | dedicated management server: no client listener |
| `custom` | defaults; you choose everything |

Create a starting file with `rstratix config init --profile standard --file /etc/rstratix/rstratix.conf`.

## 5. Install without a package manager

From a source build or the `rstratix-<ver>-linux-<arch>.tar.gz` binary archive:

```bash
sudo ./bin/rstratix install                          # wizard: standalone / cluster / production / docker / kubernetes / custom
sudo ./bin/rstratix install --profile minimal --component monitoring --enable --start
./bin/rstratix install --prefix ~/rstratix --profile full   # per-user, no root (systemd --user unit when available)
rstratix install --profile standard --dry-run        # show the plan only
```

`install` copies the binaries, writes the configuration and component drop-ins, creates
the service user, installs a systemd unit with the real paths, validates the result and
records an `install.json` manifest (used by `uninstall` and `update`). With
`--type docker` or `--type kubernetes` it only writes deployment files; nothing is
installed on the host.

Building from source:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr
cmake --build build && sudo cmake --install build --component core
# packages:  cmake -B build-pkg ... -DRSTRATIX_STATIC_LIBSTDCXX=ON -DRSTRATIX_BUILD_TESTS=OFF && (cd build-pkg && cpack)
# archive:   cmake --build build-pkg --target binary-tarball
# The release files are built on Ubuntu 24.04, the oldest supported system: a package built on a
# newer one asks for newer libraries and does not install there.
# Build them where libboost-dev is not installed: Boost is then downloaded and linked in. With the
# system's Boost, the archive does not start on machines without that Boost version.
```

### Publishing to the Launchpad PPA (maintainers)

`debian/` builds RStratix as an Ubuntu source package, and
[`.github/workflows/launchpad.yml`](../.github/workflows/launchpad.yml) publishes it to a
Launchpad PPA. Launchpad compiles it for each Ubuntu release, so users get updates with
`apt upgrade`. The packages contain the same files as the release `.deb`s. They are built
with the system Boost, so the build needs no network access.

One-time setup:

1. **Launchpad account and signing key.** Sign in at <https://launchpad.net>. Create a
   GPG key if you have none (`gpg --full-generate-key`, RSA 4096). Publish it with
   `gpg --keyserver keyserver.ubuntu.com --send-keys <KEYID>`. Add its fingerprint at
   <https://launchpad.net/~/+editpgpkeys>, then confirm the encrypted email Launchpad
   sends. Launchpad accepts only uploads signed by this key.
2. **The PPA.** At <https://launchpad.net/~/+activate-ppa>, create a PPA named
   `rstratix`. Its address is `ppa:<your-launchpad-id>/rstratix`. Builds are for amd64.
   For arm64 too, tick it under the PPA's *Change details* → *Processors*. Also tick
   **amd64v3**: on Ubuntu 26.04 and later, recent x86-64 machines (for example AWS c7i and
   m7a) use the `amd64v3` apt architecture and do not find packages built only for
   `amd64`.
3. **The project page (optional).** At <https://launchpad.net/projects/+new>, register
   `rstratix` with the licence *Apache Licence*. Under *Code*, import
   `https://github.com/knand4930/RStratix.git` so Launchpad mirrors the repository.
4. **GitHub settings.** In the repository, open *Settings* → *Secrets and variables* →
   *Actions*. Add these secrets:
   - `LAUNCHPAD_GPG_PRIVATE_KEY`, the output of `gpg --armor --export-secret-keys <KEYID>`;
   - `LAUNCHPAD_GPG_PASSPHRASE`.

   Add the variable `LAUNCHPAD_PPA` = `ppa:<your-launchpad-id>/rstratix`. Optionally set
   `PPA_SERIES` (default `noble resolute stonking`, that is Ubuntu 24.04, 26.04 and 26.10), and
   `DEBFULLNAME` / `DEBEMAIL` for the changelog author.

Each release:

```bash
# CMakeLists.txt: project(rstratix VERSION 0.19.0 ...)
# debian/changelog: a new first entry "rstratix (0.19.0)" with the release notes
# README.md, docs/INSTALL.md, deploy/, packaging/arch/PKGBUILD: the new version
# dist/v0.19.0/: the release packages, the tarball and SHA256SUMS (see "Building")
git commit -am "release: version 0.19.0" && git push       # 1. tests, then the PPA upload
git tag -a v0.19.0 -m "RStratix 0.19.0" && git push origin v0.19.0   # 2. the GitHub Release
```

Push the commit first and the tag once its run has uploaded. Then the tag's run finds the
version in the PPA and skips the upload.

On the tag, the workflow first builds the packages on every listed Ubuntu release,
installs them and runs the test suite. Only then does it upload one signed source package
per release, versioned `0.19.0~noble1`, `0.19.0~resolute1`, `0.19.0~stonking1`, with the
notes of the matching `debian/changelog` entry (without one, a link to the tagged source).
Launchpad mails the result and builds within minutes to hours. The upload is refused if
the tag and the CMake version differ.

Every push to `main` also runs the build and test part, then uploads each release
whose version the PPA does not hold yet: a push that raises the version in
`CMakeLists.txt` publishes it, any other push uploads nothing. Pull requests only build
and test. A push that changes only documentation is skipped. To run it by hand, use
*Actions* → *launchpad* → *Run workflow*, with *upload* off to only build and test. To
upload the same version again after a fix, run it with *upload* on and *revision* `2`.
Launchpad never accepts the same version twice.

## 6. Components (any installation type)

```bash
rstratix component list                       # what is enabled, and by what (profile, package, CLI)
sudo rstratix component install dashboard     # writes conf.d/50-dashboard.conf, validates
sudo rstratix component install cluster --secret "$SECRET" --seeds http://node-2:7480
sudo rstratix component remove dashboard
sudo rstratix restart
```

Components: `task-engine` (dedicated task listener with its own auth policy),
`management`, `dashboard`, `monitoring`, `logging`, `stream-engine`, `cluster`.
Replication is not a component. It is configured with `replication_id`,
`replication_peers` and `replication_clients` (see [REPLICATION.md](REPLICATION.md)).
`rstratix auth status` shows its mode: disabled, HMAC only, or mutual TLS.
Components that came from a package must be removed with the package manager.

## 7. Configuration

Precedence, from lowest to highest:

1. profile;
2. `rstratix.conf`;
3. `conf.d/*.conf` in name order;
4. `RSTRATIX_*` environment variables;
5. `--key=value` flags;
6. runtime changes made through the API (persisted, and listed by `rstratix config overrides`).

| Command | Effect |
|---|---|
| `rstratix config` / `config edit` | interactive editor for the local file |
| `config file get\|set\|unset\|validate\|backup\|restore` | scripted edits of the local file |
| `config show` | effective local file |
| `config validate` | local file if present, otherwise the running node |
| `config set KEY VALUE` | live change on the running node (dynamic keys) |
| `config history`, `overrides`, `reset KEY`, `backup`, `backups`, `restore NAME` | node-side history and snapshots |
| `backup start [NAME] [--wait]`, `backup status`, `backup list` | backup of the running node into its `backup_dir` ([OPERATIONS.md](OPERATIONS.md)) |
| `backup restore DIR --new-cluster [--replica-id N]` | makes a new one-node cluster of the backup of one replica |
| `rstratix reload` | apply file edits without restarting |
| `rstratixd --check-config --config=FILE` | validate before deploying (exit code 2 if invalid) |

Validation runs at every start and reload. It rejects port conflicts, invalid addresses,
TLS mismatches, unauthenticated surfaces on exposed addresses, and cluster settings
without a secret.

## 8. Upgrades and rollback

Check the installed version with `rstratix version`.

- **Package installs:** install the new `.deb` (`sudo apt install ./rstratix_<version>_amd64.deb`),
  or `sudo apt upgrade rstratix`, or `rstratix update`, which calls apt or dnf.
  - Data, tokens and users are kept.
  - A node that is running is **restarted** with the new version; a stopped node stays
    stopped.
  - `/etc/rstratix/rstratix.conf` is a conffile: if you changed it, apt asks whether to keep
    your version; if you did not, it is replaced by the new default. Settings you changed
    at runtime (`rstratix config set`) are stored in the data directory and kept either way.
  - Installing the same version again needs `sudo apt install --reinstall ./rstratix_<version>_amd64.deb`.
- **Tarball installs:** unpack the new tarball and run `sudo ./bin/rstratix install` from it.
  It replaces the binaries (safe while the node runs), keeps the existing configuration and
  restarts a running node.
- **Binary installs:** `rstratix update --check --url https://…/releases.json`, then
  `sudo rstratix update [--version X]`. The command:
  1. downloads the release;
  2. verifies its SHA-256 against the manifest;
  3. checks that the new binary accepts the current configuration (`--check-config`);
  4. backs up the current binaries;
  5. swaps them atomically and restarts through systemd;
  6. **rolls back automatically** if the node is not healthy.

  `update --history` and `update --rollback` are available. The release manifest format
  is `{"channels": {"stable": {"version", "url", "sha256"}}}`.
- **Storage format:** `data_dir/FORMAT` records the on-disk format. An older binary
  refuses to open data written by a newer format, so rolling back never corrupts data.
  No storage migration has been needed so far, and destructive migrations will never run
  implicitly.
  The format is 1. It becomes 2 when the node is started with `tier_dir` (0.17), because
  older versions would not find the moved segments. It becomes 3 when a cluster node is started with
  `replication_write_once` (0.19, on by default), because older versions would cut a segment at the first payload
  that was written before its message. It becomes 4 when `encryption_key_file` is set or the first
  segment is compressed (0.19), because older versions would take such files for damaged ones.
- **Duplicate instances:** a `flock` on `data_dir/.lock` prevents two daemons from using
  the same data.

### Upgrading to 0.19

- No data migration.
- **Clusters: upgrade every node, then do not go back to 0.18.** Soon after the last node runs 0.19 the
  replicas agree on a feature level ([REPLICATION.md](REPLICATION.md#mixed-versions)). 0.18 does not
  understand that record.
- **A cluster node also refuses to go back by itself:** its storage format becomes 3 at the first start. To keep the
  way back open while you try 0.19 on the first node, set `replication_write_once = false` before that start. The way back
  ends when all nodes run 0.19.
- **A single node** without replication can go back to 0.18.1 by installing its package, as long as compression and encryption
  were never on: they raise the storage format to 4.
- Tested from 0.18.1: one node with data there and back, and a cluster of three under load
  ([report](benchmarks/reliability.md#release-check-of-0190-2026-12-31)).
- **Replicated queues and streams stay on every node**, as before. To give them fewer copies:
  [REPLICATION.md](REPLICATION.md#which-nodes-hold-a-copy).
- A node that finds an entry it does not know now stops the group concerned and logs it. Before, it skipped it.

### Upgrading to 0.18.1

No data migration, no new settings. Upgrade a cluster one node at a time. You can go back to 0.18.0 by
installing its package.

0.18.1 corrects three faults that 0.18.0 has:

- **A login that was not asked for.** *Affected:* a node that sets a surface (for example the broker,
  management or the dashboard) to `required`, but has neither `auth_required = true` nor `auth_file`. It let every
  caller in on that surface as an administrator. Now only tokens and accounts of the node open it. **Clients that came in without a
  valid login are refused after the upgrade:** create tokens or accounts for them first.
  On a node that cannot be upgraded yet, set `auth_required = true`.
- **A tenant that was not confined.** *Affected:* clusters with tenants. A management call that one node passed on to
  another lost the mark that keeps its user inside the tenant, so a tenant's user with a strong role could
  act outside the tenant. The node that receives the call now checks this itself, so a cluster is protected
  once all of its nodes are upgraded.
- **Too much memory counted.** *Affected:* nodes from which much stored data is read. Pages of stored files
  counted as the node's own memory, so the overload protection could slow producers down or refuse them. Now only the
  node's own memory counts. The metrics and `diagnostics` show it as `own_memory_bytes`.

### Upgrading to 0.18

- No data migration: data directories and configuration files from 0.17 work unchanged.
- **Upgrade a cluster one node at a time.** Tested from 0.17.0 while in use: nothing confirmed was
  lost; a few publishes failed during the restarts and were reported to the sender.
- **Upgrade every node before you use what is new for clusters:** changing or emptying a replicated
  queue ([REPLICATION.md](REPLICATION.md#change-or-empty-a-queue)), shared exchanges
  ([REPLICATION.md](REPLICATION.md#shared-exchanges)), and shared tenants and schemas
  ([REPLICATION.md](REPLICATION.md#shared-tenants-and-schemas)). Older nodes that answer are detected and
  the change is refused; do not use these while a node with an older version is down.
- **Going back to 0.17:** it does not understand these changes. If you used one of them, do not only
  replace the binaries. Sharing tenants and schemas cannot be switched off.
- **Publishing to an exchange fails when every destination refuses the message.** Before, the
  answer was a success with empty lists. Over HTTP, `errors` names the destinations that refused
  when only some did ([API.md](API.md)).
- **Over HTTP and WebSocket, only the leader hands out jobs** of a replicated queue. Other nodes
  answer 503 with `not_leader`. Before, every node handed them out, so jobs were worked on several times
  ([REPLICATION.md](REPLICATION.md#replicated-queues-over-http-and-websocket)).
- **A node that starts or stops** refuses some requests for about a tenth of a second with
  `unavailable` ([REPLICATION.md](REPLICATION.md#while-a-node-starts-or-stops)). Try again.

### Upgrading to 0.17

0.16 was not released, so these notes cover everything since 0.15.

- No data migration: data directories and configuration files from 0.15 work unchanged.
- **Going back to 0.15:** messages stored by a transaction of 0.17 carry a mark that older
  versions do not know, and `tier_dir` changes the storage format. If you used either, restore a
  backup instead of only replacing the binaries.
- **Transactions** no longer add an `x-txn` header to messages. A consumer that read it
  needs another way to group them.
- **QUIC** (`quic_port`) needs a build against OpenSSL 3.5 or newer. The PPA packages for Ubuntu
  26.04 and 26.10 have it. The files in `dist/` and the packages for Ubuntu 24.04 do not; the
  configuration check says so. `quic_port` and `udp_port` are off by default and use
  UDP: open the port in the firewall.
- **Cluster features need every node upgraded first:** streams with several `leaders`
  ([REPLICATION.md](REPLICATION.md#several-leaders-for-one-stream)) and `publish_txn` on
  replicated streams and queues ([REPLICATION.md](REPLICATION.md#transactions)), and the first
  replicated stream.
- **The cache starts with one thread** and adds more while it is busy (`cache_threading = auto`).
  Before, it started one per core with the first connection. `cache_threading = multi` keeps
  that. `cache_io_threads` is now the most `auto` may use.
- **Logins with an unknown tenant are refused** on cluster members, and on nodes where a
  tenant was ever registered ([TENANTS.md](TENANTS.md#model)). Before the upgrade, create
  each tenant on every node. If you use the `tenant` of tokens as a label only, set
  `unknown_tenant = label`.
- **Dead letters stay in their queue until the target has stored them**
  ([REPLICATION.md](REPLICATION.md#dead-letters)). A target that is missing or unreachable
  now makes the source queue grow; `dead_letters_waiting` in the queue's information shows it.
- `cache_threading = single` is new: the whole cache on one thread
  ([CACHE.md](CACHE.md#threading-modes)).
- **I/O threads rest at low load.** New setting `io_threads_min` (default 1). `0` keeps every thread
  awake, as before.
- **`sync_threads` automatic** is now one per core, 4 to 16 (was cores / 4, at most 4). A value you set stays.
- **Open files:** the server raises its own soft limit to the hard limit. Started from a shell with the
  usual limit of 1,024, it used to refuse the 769th connection.

### Upgrading to 0.15

- No data migration: data directories and configuration files from 0.14 work unchanged,
  and the wire and replication protocols are unchanged. Upgrade a cluster one node at a
  time.
- **Fixed: a `msg_id` repeated inside one stream batch** was stored twice; it is now
  stored once and the repeats come back with `duplicate: true` and the first copy's
  partition and offset.
- **`dedup_max_entries`** on streams is now enforced in 16 shards of
  `ceil(dedup_max_entries / 16)` ids each, so the number of ids kept can exceed the
  setting by up to 15. Windows set by time (`dedup_window_ms`) behave as before.

### Upgrading to 0.14

- No data migration: data directories and configuration files from 0.13 work unchanged.
- The replication protocol is unchanged. Upgrade a replicated cluster one node at a
  time. A cluster mixing 0.13 and 0.14 nodes for longer was not tested.
- **Fixed: acks with `multiple` on replicated queues.** 0.13 settled only the named job;
  the others were redelivered after `ack_wait`. After the upgrade, every job up to the
  tag is settled on all replicas. No client change is needed.
- **Clusters:** `rstratixd --check-config` now warns when `cluster_seeds` or
  `advertise_url` names another host while HTTP listens on loopback. Set
  `http_host = 0.0.0.0` on cluster nodes ([REPLICATION.md](REPLICATION.md#cluster-membership-and-the-control-plane)).
- **Raft links** detect a dead peer in about 2 s and reconnect with at most 500 ms
  backoff. No setting changes.
- **C++ client:** `connect_timeout` now bounds the TCP connect. New option
  `dead_peer_timeout` (default 2 s) fails a connection to a server whose machine died;
  set it to `0` for the old behaviour. Recompile applications that use the client
  library.
- From 0.12 or older, the notes below also apply.

### Upgrading to 0.13

- No data migration and no new settings: data directories and configuration files from
  0.12 work unchanged.
- New cache commands: Pub/Sub, HyperLogLog, geospatial, `BITOP`, `BITFIELD`, `SORT` and
  `LCS`. See the [cache guide](CACHE-GUIDE.md). Commands that answered
  `ERR ... is not supported` (`PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`) or
  `ERR unknown command` now run.
- A cache subscriber more than `max_pending_bytes` behind is disconnected, as broker
  subscribers are.
- New metrics: `rstratix_cache_pubsub_channels`, `rstratix_cache_pubsub_patterns`,
  `rstratix_cache_pubsub_published_total`.
- From 0.11 or older, the notes below also apply.

### Upgrading to 0.12

- No data migration: data directories and configuration files from 0.11 work unchanged.
- New setting `cache_io_threads` (default 0: one cache event loop per core of the node's
  budget). Redis-protocol connections move onto these loops after their first bytes.
  Broker connections stay on `io_threads`.
- The process uses about 8–10 MiB more memory at rest for the cache loops, which start with
  the first cache connection.
- The cache is 1.6–2.0× faster than 0.11.0 and stays closer to `cache_max_memory` under
  eviction. See [benchmarks/cache.md](benchmarks/cache.md).
- From 0.10 or older, the notes below also apply.

### Upgrading to 0.11

- No data migration and no new settings: data directories and configuration files from
  0.10 work unchanged.
- New cache commands: transactions (`MULTI` / `EXEC` / `WATCH`), blocking pops, sorted-set
  algebra, lexicographic ranges and bitmaps. See the [cache guide](CACHE-GUIDE.md).
- Behaviour changes: `MGET` now reads its keys atomically, and tenant-confined tokens are
  refused by `SINTERCARD` on keys outside their prefix (it was not checked before).
- From 0.9 or older, the notes below also apply.

### Upgrading to 0.10

- No data migration: data directories from 0.5 and later open unchanged.
- New: the cache on the broker port (Redis protocol) and at `/api/v1/cache`, enabled by
  default with a memory limit of a quarter of `max_memory`. It uses memory only when
  clients store keys. Set `cache_enabled = false` to turn it off (restart required).
  Settings: `cache_max_memory`, `cache_eviction_policy`, and the other `cache_*` keys in
  [CACHE.md](CACHE.md#configuration).
- New capabilities `cache.read`, `cache.write`, `cache.admin` and role `cache_client`.
  Existing tokens keep their permissions; `operations` and administrators get the cache
  capabilities automatically.
- From 0.8 or older, the notes below also apply.

### Upgrading to 0.9

- No data migration: data directories from 0.5 and later open unchanged.
- One new setting, with a working default: `subscriber_backpressure_ms` (2000). A subscriber
  more than half of `max_pending_bytes` behind now makes publishers wait for it, for up to
  this long, before `slow_consumer_policy` applies. Set it to `0` to keep the 0.8 behaviour
  (slow subscribers never slow publishers). See [OPERATIONS.md](OPERATIONS.md#tuning).
- The dashboard signs in with a session cookie instead of keeping the token in the tab:
  sign in once after the upgrade. New settings `session_idle_ms` (2 h), `session_ttl_ms`
  (24 h), `session_max`, `session_cookie_secure` ([API.md](API.md#browser-sessions)).
- From 0.7 or older, the notes below also apply.

### Upgrading to 0.8

- No data migration: data directories from 0.5, 0.6 and 0.7 open unchanged.
- From 0.7.0: no setting changes. 0.8.0 fixes installation and upgrades only.
- From 0.6 or older, the 0.7 changes also apply. New settings, all with working defaults (see [OPERATIONS.md](OPERATIONS.md#tuning)):
  `zero_copy_min_bytes`, `fsync_write_ahead_bytes`, `host_memory_low_pct`,
  `host_memory_critical_own_pct`. The default `io_threads` (0 = automatic) now gives
  min(cores, 4) threads; set `io_threads = 2` to keep the old count on 4–8 cores.
- A host short of memory because of other processes now slows producers instead of
  refusing them.
- Upgrading to 0.8.0 restarts a running node automatically. Upgrades done with packages up
  to 0.7.0 did not, and left the old version running: if you upgraded that way, run
  `sudo rstratix restart` once, then check `rstratix version`.

## 9. Uninstalling

| Command | Removes |
|---|---|
| `sudo apt remove rstratix` | the program; configuration, data and logs stay |
| `sudo apt purge rstratix` | the program, configuration, data, logs and the service user |
| `rstratix uninstall` | binaries + systemd unit of a CLI install; keeps configuration, data and logs |
| `rstratix uninstall --services` | the unit only |
| `rstratix uninstall --config` / `--logs` | additionally the configuration / the logs |
| `rstratix uninstall --purge` | everything, including **all message data** |
| `rstratix uninstall --component dashboard` | one component drop-in |

Every uninstall prints the exact paths first and asks for confirmation (`--yes` for
automation). In non-interactive mode it refuses without `--yes`.

## 10. Sizing and resource use (measured)

Measured on Ubuntu 26.04, i7-12700F, stripped release build, `minimal` profile:

| Measurement | Result |
|---|---|
| idle node | **13.7 MiB RSS, 8 threads** (with the monitoring component: 15.5 MiB, 9 threads) |
| per idle client connection (CONNECT + PING completed) | **≈ 8.8–9.5 KB** of server RSS (20,000 and 1,000 connections) |
| memory returned after 20,000 connections closed | 191 MiB → 100 MiB with `malloc_trim` (unit also sets `MALLOC_ARENA_MAX=2`) |
| package size | core `.deb` 7.3 MB including the dashboard (installed 23 MB); other components < 4 KB |

What this means for the targets:

- **A 1 GB server** comfortably runs a node with tens of thousands of idle connections
  (≈ 100k connections ≈ 0.9 GB of application memory before kernel socket buffers).
- **One million concurrent connections** need roughly 9–10 GB of application memory plus
  kernel socket buffers (typically a few KB per socket). In practice that means several
  nodes behind a load balancer or a large single host, with `fs.file-max`,
  `net.ipv4.ip_local_port_range` and `LimitNOFILE` raised.
- These are idle-connection numbers. Active traffic adds per-connection outbound
  buffering, which is bounded by `max_pending_bytes`.
- Reproduce the measurements with
  `rstratix-bench --only=connections --connections=N --server=host:7420 --server-pid=PID`.
  One client IP can open only ~28k connections to one port (ephemeral port range), so use
  several client hosts for larger runs.
