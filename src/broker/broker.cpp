#include "rstratix/storage/object_store.hpp"
#include "rstratix/broker/broker.hpp"

#include "rstratix/storage/capture.hpp"
#include "rstratix/storage/survey.hpp"
#include <fstream>
#include <iterator>
#include <cstring>
#include <tuple>

#include <unistd.h>

#include <fcntl.h>
#include <random>

#include <condition_variable>
#include <format>
#include <future>
#include <set>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"

namespace rstratix {

namespace json = boost::json;
namespace fs = std::filesystem;

namespace {
auto& m_published = metrics::Registry::global().counter("rstratix_messages_published_total", "", "Messages accepted by the broker");
auto& m_published_bytes = metrics::Registry::global().counter("rstratix_bytes_published_total", "", "Payload bytes accepted");
auto& m_delivered_core = metrics::Registry::global().counter("rstratix_core_deliveries_total", "", "Core pub/sub deliveries");
auto& m_unroutable = metrics::Registry::global().counter("rstratix_unroutable_total", "", "Messages that matched no destination");
auto& m_dead = metrics::Registry::global().counter("rstratix_dead_lettered_total", "", "Messages dead-lettered by queues");
auto& m_pub_latency = metrics::Registry::global().histogram("rstratix_publish_latency_seconds", "", "Broker-side publish latency");

// Resource names become directory names: keep them safe.
std::string safe_dir(const std::string& n) {
  std::string out;
  for (unsigned char c : n) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.') out.push_back(static_cast<char>(c));
    else out += std::format("%{:02X}", c);
  }
  if (out == "." || out == "..") out = "%2E" + out.substr(1);
  return out;
}
}  // namespace

Broker::Broker(Config cfg) : node_id_(cfg.node_id), cfg_(std::move(cfg)) {
  crypt_ = {storage::Keyring::open(cfg_.encryption_key_file), cfg_.encryption_new_files};
  cache_ = std::make_unique<cache::Cache>(cfg_.cache_shards, cfg_.cache_threading == "single");
  snapshots_ = std::make_unique<cache::Snapshots>(*cache_, fs::path(cfg_.data_dir) / "cache" / "snapshot.rsc", crypt_);
  apply_cache_settings();
  if (cfg_.cache_enabled) cache_->start();
  register_builtin_strategies();
  register_builtin_processors();
  fs::create_directories(cfg_.data_dir);
  if (crypt_.key_for_new()) storage::raise_format(cfg_.data_dir, storage::kFormatCoded);
  meta_ = std::make_unique<storage::MetaStore>(fs::path(cfg_.data_dir) / "meta" / "journal");
  schemas_ = std::make_shared<SchemaRegistry>((fs::path(cfg_.data_dir) / "meta" / "schemas.json").string());
  tenants_ = std::make_unique<TenantStore>((fs::path(cfg_.data_dir) / "meta" / "tenants.json").string(),
      cfg_.unknown_tenant == "label" ? TenantStore::Unknown::label
      : cfg_.unknown_tenant == "refuse" || !cfg_.cluster_secret.empty() || !cfg_.replication_peers.empty() ? TenantStore::Unknown::refuse
                                                                                                          : TenantStore::Unknown::automatic);
  groups_ = std::make_unique<GroupCoordinator>(
      [this](const std::string& s) -> std::optional<std::uint32_t> {
        if (auto st = stream(s)) return st->partition_count();
        return std::nullopt;
      },
      meta_.get());
  replay_metadata();
  open_txn_log();  // after streams and queues are open: recovery re-applies into them
  // Last, and in the background: the disk belongs to the recovery first, and streams and queues
  // are served while the cache still answers that it is loading.
  if (cfg_.cache_enabled && cfg_.cache_snapshot_load) snapshots_->load_in_background();

  auto& reg = metrics::Registry::global();
  collector_id_ = reg.add_collector([this](std::string& out) {
    out += "# TYPE rstratix_queue_depth gauge\n# TYPE rstratix_queue_unacked gauge\n";
    for (auto& q : queues()) {
      auto i = q->info();
      auto name = jsonu::str(i["config"].as_object(), "name");
      out += std::format("rstratix_queue_depth{{queue=\"{}\"}} {}\n", name, jsonu::num<std::uint64_t>(i, "ready") + jsonu::num<std::uint64_t>(i, "delayed"));
      out += std::format("rstratix_queue_unacked{{queue=\"{}\"}} {}\n", name, jsonu::num<std::uint64_t>(i, "unacked"));
    }
    out += "# TYPE rstratix_stream_messages gauge\n# TYPE rstratix_stream_bytes gauge\n";
    for (auto& s : streams()) {
      auto i = s->info();
      auto name = jsonu::str(i["config"].as_object(), "name");
      out += std::format("rstratix_stream_messages{{stream=\"{}\"}} {}\n", name, jsonu::num<std::uint64_t>(i, "messages"));
      out += std::format("rstratix_stream_bytes{{stream=\"{}\"}} {}\n", name, jsonu::num<std::uint64_t>(i, "bytes"));
    }
    out += std::format("# TYPE rstratix_subscriptions gauge\nrstratix_subscriptions {}\n", subs_.size());
    auto cs = cache_->stats();
    out += std::format(
        "# TYPE rstratix_cache_keys gauge\nrstratix_cache_keys {}\n"
        "# TYPE rstratix_cache_keys_with_ttl gauge\nrstratix_cache_keys_with_ttl {}\n"
        "# TYPE rstratix_cache_memory_bytes gauge\nrstratix_cache_memory_bytes {}\n"
        "# TYPE rstratix_cache_max_memory_bytes gauge\nrstratix_cache_max_memory_bytes {}\n"
        "# TYPE rstratix_cache_hits_total counter\nrstratix_cache_hits_total {}\n"
        "# TYPE rstratix_cache_misses_total counter\nrstratix_cache_misses_total {}\n"
        "# TYPE rstratix_cache_writes_total counter\nrstratix_cache_writes_total {}\n"
        "# TYPE rstratix_cache_expired_total counter\nrstratix_cache_expired_total {}\n"
        "# TYPE rstratix_cache_evicted_total counter\nrstratix_cache_evicted_total {}\n"
        "# TYPE rstratix_cache_oom_rejections_total counter\nrstratix_cache_oom_rejections_total {}\n"
        "# TYPE rstratix_cache_pubsub_channels gauge\nrstratix_cache_pubsub_channels {}\n"
        "# TYPE rstratix_cache_pubsub_patterns gauge\nrstratix_cache_pubsub_patterns {}\n"
        "# TYPE rstratix_cache_pubsub_published_total counter\nrstratix_cache_pubsub_published_total {}\n",
        cs.keys, cs.keys_with_ttl, cs.used_memory, cs.max_memory, cs.hits, cs.misses, cs.writes, cs.expired, cs.evicted, cs.oom_rejections,
        cache_->pubsub().channel_count(false) + cache_->pubsub().channel_count(true), cache_->pubsub().patterns(), cache_->pubsub().published());
    auto sn = snapshots_->info();
    out += std::format(
        "# TYPE rstratix_cache_loading gauge\nrstratix_cache_loading {}\n"
        "# TYPE rstratix_cache_loaded_keys gauge\nrstratix_cache_loaded_keys {}\n"
        "# TYPE rstratix_cache_snapshot_in_progress gauge\nrstratix_cache_snapshot_in_progress {}\n"
        "# TYPE rstratix_cache_snapshots_total counter\nrstratix_cache_snapshots_total {}\n"
        "# TYPE rstratix_cache_snapshot_failures_total counter\nrstratix_cache_snapshot_failures_total {}\n"
        "# TYPE rstratix_cache_snapshot_timestamp_seconds gauge\nrstratix_cache_snapshot_timestamp_seconds {}\n"
        "# TYPE rstratix_cache_snapshot_duration_seconds gauge\nrstratix_cache_snapshot_duration_seconds {}\n"
        "# TYPE rstratix_cache_snapshot_bytes gauge\nrstratix_cache_snapshot_bytes {}\n"
        "# TYPE rstratix_cache_snapshot_keys gauge\nrstratix_cache_snapshot_keys {}\n",
        sn.loading ? 1 : 0, sn.loaded_keys, sn.saving ? 1 : 0, sn.saves, sn.failures, sn.last_content_ms / 1000,
        static_cast<double>(std::max<std::int64_t>(0, sn.last_took_ms)) / 1000.0, sn.last_bytes, sn.last_keys);
  });
}

Broker::~Broker() {
  metrics::Registry::global().remove_collector(collector_id_);
  stop();
  if (txn_fd_ >= 0) ::close(txn_fd_);
}

storage::LogConfig Broker::log_defaults() const {
  std::lock_guard lk(cfg_mu_);
  storage::LogConfig lc;
  lc.segment_bytes = cfg_.segment_bytes;
  lc.fsync = cfg_.fsync;
  lc.fsync_interval_ms = cfg_.fsync_interval_ms;
  lc.index_interval = cfg_.index_interval_bytes;
  lc.max_record_bytes = cfg_.max_record_bytes;
  lc.read_chunk_bytes = cfg_.read_chunk_bytes;
  lc.write_ahead_bytes = cfg_.fsync_write_ahead_bytes;
  lc.tier_dir = cfg_.tier_dir;
  lc.crypt = crypt_;
  return lc;
}

fs::path Broker::stream_dir(const std::string& n) const {
  std::lock_guard lk(cfg_mu_);
  return fs::path(cfg_.data_dir) / "streams" / safe_dir(n);
}
fs::path Broker::queue_dir(const std::string& n) const {
  std::lock_guard lk(cfg_mu_);
  return fs::path(cfg_.data_dir) / "queues" / safe_dir(n);
}

void Broker::persist(const std::string& kind, json::object v) {
  try {
    meta_->append(kind, std::move(v));
  } catch (const std::exception& e) {
    log::error("metadata journal write failed ({}): {}", kind, e.what());
    throw;
  }
}

// ------------------------------------------------------------------ metadata replay
void Broker::replay_metadata() {
  auto entries = meta_->load();
  std::map<std::string, json::object> streams, queues, exchanges, pipelines;
  std::map<std::string, std::vector<json::object>> bindings, shared_bindings;
  std::map<std::string, json::object> shared;
  std::map<std::string, std::map<std::uint32_t, std::uint64_t>> pipe_pos;
  for (auto& [kind, v] : entries) {
    auto name = jsonu::str(v, "name");
    if (kind == "stream.put") streams[name] = v;
    else if (kind == "stream.delete") streams.erase(name);
    else if (kind == "queue.put") queues[name] = v;
    else if (kind == "queue.delete") queues.erase(name);
    else if (kind == "exchange.put") exchanges[name] = v;
    else if (kind == "exchange.delete") exchanges.erase(name), bindings.erase(name);
    else if (kind == "binding.add") bindings[jsonu::str(v, "exchange")].push_back(jsonu::obj(v, "binding"));
    else if (kind == "binding.remove") {
      auto& vec = bindings[jsonu::str(v, "exchange")];
      auto b = jsonu::obj(v, "binding");
      std::erase(vec, b);
    } else if (kind == "shared_exchange.put") shared[name] = v;
    else if (kind == "shared_exchange.delete") shared.erase(name), shared_bindings.erase(name);
    else if (kind == "shared_binding.add") shared_bindings[jsonu::str(v, "exchange")].push_back(jsonu::obj(v, "binding"));
    else if (kind == "shared_binding.remove") std::erase(shared_bindings[jsonu::str(v, "exchange")], jsonu::obj(v, "binding"));
    else if (kind == "pipeline.put") pipelines[name] = v;
    else if (kind == "pipeline.delete") pipelines.erase(name), pipe_pos.erase(name);
    else if (kind == "pipeline.offset")
      pipe_pos[name][jsonu::num<std::uint32_t>(v, "p")] = jsonu::num<std::uint64_t>(v, "o");
    else groups_->apply(kind, v);
  }
  std::unique_lock lk(mu_);
  for (auto& [name, v] : streams) {
    auto c = StreamConfig::from_json(v);
    if (!c) {
      log::error("skipping stream {}: {}", name, c.error().message);
      continue;
    }
    if (auto r = open_stream_locked(*c); !r) {
      log::error("stream {} failed to open: {}", name, r.error().message);
      unopened_[{false, name}] = v;  // its data stays, and so do its settings
    }
  }
  for (auto& [name, v] : queues) {
    auto c = QueueConfig::from_json(v);
    if (!c) continue;
    if (auto r = open_queue_locked(*c); !r) {
      log::error("queue {} failed to open: {}", name, r.error().message);
      unopened_[{true, name}] = v;
    }
  }
  auto restore = [&](const std::string& name, const json::object& v, const std::vector<json::object>& bs) {
    auto c = ExchangeConfig::from_json(v);
    if (!c) return;
    auto ex = std::make_shared<Exchange>(*c);
    for (auto& bo : bs)
      if (auto b = Binding::from_json(bo)) (void)ex->bind(*b);
    if (auto it = exchanges_.find(name); it != exchanges_.end()) set_aside_[name] = it->second;
    exchanges_[name] = ex;
  };
  for (auto& [name, v] : exchanges) restore(name, v, bindings[name]);
  for (auto& [name, v] : shared) restore(name, v, shared_bindings[name]);  // the metadata group corrects them
  lk.unlock();
  for (auto& [name, v] : pipelines) {
    auto c = PipelineConfig::from_json(v);
    if (!c) continue;
    auto st = std::make_unique<PipelineState>();
    st->cfg = *c;
    bool ok = true;
    for (auto& s : c->steps) {
      auto p = Processors::instance().create(s.processor, s.params);
      if (!p) {
        log::error("pipeline {}: step '{}' cannot be created from its stored parameters; pipeline not started", name, s.processor);
        ok = false;
        break;
      }
      st->chain.push_back(std::move(p));
    }
    if (!ok) continue;
    st->positions = pipe_pos[name];
    std::lock_guard pl(pipe_mu_);
    pipelines_[name] = std::move(st);
  }
  log::info("metadata recovered: {} streams, {} queues, {} exchanges, {} pipelines ({} journal entries)",
            streams_.size(), queues_.size(), exchanges_.size(), pipelines.size(), entries.size());
  compact_metadata();
}

Broker::Captured Broker::capture_settled(storage::Capture& c) {
  {
    std::unique_lock lk(txn_mu_);
    txn_cv_.wait(lk, [&] { return !txn_truncating_; });
    txn_hold_ = true;
  }
  Captured out;
  {
    std::shared_lock lk(mu_);  // nothing is created or deleted between the list and the journal
    for (auto& [_, s] : streams_)
      if (!s->replicated() && s->config().replicas <= 1) out.streams.push_back({s, s->partition_count()});
    for (auto& [_, q] : queues_)
      if (q->config().replicas <= 1) out.queues.push_back(q);
    c.file_if_exists(fs::path(c.data_dir()) / "meta" / "journal");
  }
  for (auto& q : out.queues) q->capture_settled(c);
  return out;
}

void Broker::capture_messages(storage::Capture& c, const Captured& what) {
  for (auto& s : what.streams) s.s->capture(c, s.partitions);
  for (auto& q : what.queues) q->capture_messages(c);
  // Last: a transaction of which some messages were captured is here, and is completed when
  // the restored node starts. The file is emptied in place later: its contents are taken now.
  std::lock_guard lk(txn_mu_);
  if (txn_fd_ < 0) return;
  auto path = fs::path(c.data_dir()) / "meta" / "txn.wal";
  std::ifstream in(path, std::ios::binary);
  std::string data((std::istreambuf_iterator<char>(in)), {});
  data.resize(std::min<std::size_t>(data.size(), txn_bytes_));
  c.replace(path, data);
}

void Broker::release_capture() {
  std::lock_guard lk(txn_mu_);
  txn_hold_ = false;
}

void Broker::compact_metadata() {
  std::vector<storage::MetaStore::Entry> snap;
  {
    std::shared_lock lk(mu_);
    for (auto& [_, s] : streams_) snap.emplace_back("stream.put", s->config().to_json());
    for (auto& [_, q] : queues_) {
      auto c = q->config();
      if (c.durable) snap.emplace_back("queue.put", c.to_json());
    }
    for (auto& [what, v] : unopened_)
      if (!(what.first ? queues_.contains(what.second) : streams_.contains(what.second))) snap.emplace_back(what.first ? "queue.put" : "stream.put", v);
    for (auto* all : {&exchanges_, &set_aside_})
      for (auto& [name, ex] : *all) {
        if (!ex->config().durable) continue;
        std::string of = ex->config().shared ? "shared_" : "";
        snap.emplace_back(of + "exchange.put", ex->config().to_json());
        for (auto& b : ex->bindings()) snap.emplace_back(of + "binding.add", json::object{{"exchange", name}, {"binding", b.to_json()}});
      }
  }
  {
    std::lock_guard pl(pipe_mu_);
    for (auto& [name, p] : pipelines_) {
      snap.emplace_back("pipeline.put", p->cfg.to_json());
      for (auto& [part, off] : p->positions)
        snap.emplace_back("pipeline.offset", json::object{{"name", name}, {"p", part}, {"o", off}});
    }
  }
  auto g = groups_->snapshot();
  snap.insert(snap.end(), g.begin(), g.end());
  meta_->compact(snap);
}

// ------------------------------------------------------------------ lifecycle
void Broker::start() {
  stopped_ = false;
  ticker_ = std::jthread([this](std::stop_token st) { tick_loop(st); });
  processor_ = std::jthread([this](std::stop_token st) { processing_loop(st); });
}

void Broker::stop() {
  if (stopped_.exchange(true)) return;
  if (snapshots_) snapshots_->stop();
  if (cache_) cache_->stop();
  if (ticker_.joinable()) {
    ticker_.request_stop();
    ticker_.join();
  }
  if (processor_.joinable()) {
    processor_.request_stop();
    pipe_cv_.notify_all();
    processor_.join();
  }
  for (auto& s : streams()) {
    try {
      s->flush();
      s->save_state();
    } catch (const std::exception& e) {
      log::error("flush failed: {}", e.what());
    }
  }
  for (auto& q : queues()) q->flush();
  try {
    compact_metadata();
  } catch (const std::exception& e) {
    log::error("metadata compaction on shutdown failed: {}", e.what());
  }
  log::info("broker stopped cleanly");
}

void Broker::run_timers(std::int64_t now) {
  // A different queue first each time: queues of one tenant share its delivery rate, and
  // the first one served would always take all of it.
  auto qs = queues();
  for (std::size_t i = 0, first = qs.empty() ? 0 : timer_round_++ % qs.size(); i < qs.size(); ++i) qs[(first + i) % qs.size()]->tick(now);
  for (auto& s : streams()) s->tick(now);
  if (now - last_tenant_refresh_ >= 1000) {
    last_tenant_refresh_ = now;
    refresh_tenant_usage();
  }
}

void Broker::refresh_tenant_usage() {
  auto names = tenants_->names();
  if (names.empty() && !had_tenants_) return;
  had_tenants_ = !names.empty();  // one more round after the last is deleted
  struct Acc {
    std::uint64_t queues = 0, streams = 0, storage = 0, inflight = 0, consumers = 0;
  };
  std::map<std::string, Acc> acc;
  for (auto& n : names) acc[n];
  for (auto& q : queues()) {
    q->set_meter(tenants_->meter_of(q->name()));  // the tenant may be newer than the queue, or gone
    auto i = q->info();
    auto t = tenants_->owner_of(jsonu::str(i["config"].as_object(), "name"));
    if (t.empty()) continue;
    auto& a = acc[t];
    ++a.queues;
    a.storage += jsonu::num<std::uint64_t>(i, "bytes", 0);
    a.inflight += jsonu::num<std::uint64_t>(i, "unacked", 0);
    a.consumers += jsonu::num<std::uint64_t>(i, "consumers", 0);
  }
  for (auto& s : streams()) {
    auto i = s->info();
    auto t = tenants_->owner_of(jsonu::str(i["config"].as_object(), "name"));
    if (t.empty()) continue;
    ++acc[t].streams;
    acc[t].storage += jsonu::num<std::uint64_t>(i, "bytes", 0);
  }
  for (auto& [t, a] : acc) tenants_->set_usage(t, a.queues, a.streams, a.storage, a.inflight, a.consumers);
}

std::size_t Broker::purge_tenant(const std::string& tenant) {
  auto prefix = tenant + ".";
  std::size_t n = 0;
  for (auto& q : queues())
    if (auto name = q->name(); name.starts_with(prefix) && !q->replicated() && delete_queue(name)) ++n;
  for (auto& s : streams())
    if (auto name = s->config().name; name.starts_with(prefix) && delete_stream(name)) ++n;
  return n;
}

void Broker::move_segments(std::int64_t now, std::stop_token st) {
  try {
    storage::ObjectStore::instance().remove_due();
  } catch (const std::exception& e) {
    if (!st.stop_requested()) log::error("deleting expired segments from the object store failed, it is tried again: {}", e.what());
  }
  for (auto& s : streams()) s->move_segments(now, st, codec_for(*s));
}

storage::Codec Broker::codec_for(const Stream& s) {
  auto c = s.compression(config().storage_compression);
  // Older versions would take the file for a damaged one: they must not open the directory.
  if (c != storage::Codec::none && !format_raised_) storage::raise_format(config().data_dir, storage::kFormatCoded), format_raised_ = true;
  return c;
}

void Broker::rewrite_segments(std::stop_token st) {
  auto begun = std::chrono::steady_clock::now();
  std::uint64_t done = 0;
  std::uint64_t paced = 0;  // the limit that `done` was counted with
  std::shared_ptr<Stream> at;
  std::mutex m;
  std::condition_variable_any cv;
  // Waits as long as the bytes so far should have taken.
  auto pace = [&](std::size_t n) {
    if (st.stop_requested()) throw std::runtime_error("the node is stopping");
    if (storage::copy_progress) storage::copy_progress();
    std::uint64_t limit = config().storage_rewrite_mb_per_s;
    if (limit != paced) begun = std::chrono::steady_clock::now(), done = 0, paced = limit;  // a new limit is not for what was written before
    done += n;
    if (!limit || !n) return;
    auto due = begun + std::chrono::microseconds(done / limit);
    auto now = std::chrono::steady_clock::now();
    if (now - due > std::chrono::seconds(1)) begun = now, done = 0;  // it was idle, or the disk slower: no catching up
    // Not longer than until somebody wants to change the stream, whose lock is held here.
    std::unique_lock lk(m);
    for (; due > now && !st.stop_requested() && !(at && at->changing()); now = std::chrono::steady_clock::now())
      cv.wait_until(lk, st, std::min(due, now + std::chrono::milliseconds(20)), [] { return false; });
  };
  // In turns: one that is written to all the time always has another segment to give.
  for (std::size_t n = 1; n && !st.stop_requested();) {
    n = 0;
    bool keys = config().encryption_rewrite;
    for (auto& s : streams()) {
      at = s;
      if (auto codec = codec_for(*s); keys || codec != storage::Codec::none) n += s->rewrite_segments({keys, codec, pace}, st);
    }
    at.reset();
    if (!keys) continue;
    for (auto& q : queues()) n += q->rewrite_segments(pace, st);
  }
}

void Broker::run_housekeeping(std::int64_t now, bool compact_streams, bool move_segments) {
  last_retention_ = now;
  {
    // Before retention and compaction: once the destinations are flushed, no
    // transaction needs re-applying, and none can then point at removed data.
    truncate_txn_log();
  }
  groups_->expire(now);
  for (auto& s : streams()) {
    auto name = s->config().name;
    if (!s->replicated()) {
      // A copy of another cluster's stream follows the source, which knows all the groups.
      if (!s->config().mirror.empty()) s->enforce_retention(now, nullptr);
      else s->enforce_retention(now, [&](std::uint32_t p) { return groups_->min_committed(name, p); });
    } else {
      // Age and size limits apply to each copy by itself. Interest depends on the group
      // members, which only the leader knows: it decides, through the stream's Raft group.
      s->enforce_retention(now, nullptr);
      auto rep = s->replicator();
      if (rep && rep->leading() && s->config().retention == StreamRetention::interest && s->config().mirror.empty()) {
        std::vector<std::pair<std::uint32_t, std::uint64_t>> upto;
        for (std::uint32_t p = 0; p < s->partition_count(); ++p)
          if (auto floor = groups_->min_committed(name, p); floor && *floor > s->start_offset(p)) upto.emplace_back(p, *floor);
        if (!upto.empty()) rep->truncate(std::move(upto));
      }
    }
    if (move_segments) s->move_segments(now);  // after retention: what is about to go is not copied first
    s->save_state();
    if (compact_streams) s->compact();  // deferred under resource pressure (CPU/disk heavy, optional)
  }
  std::vector<std::string> doomed;
  for (auto& q : queues()) {
    q->compact();
    if (q->idle_expired(now) || q->auto_delete_due()) doomed.push_back(q->name());
  }
  for (auto& n : doomed) {
    log::info("queue {} expired/auto-deleted", n);
    (void)delete_queue(n);
  }
  if (meta_->entries_since_compact() > 100'000) compact_metadata();
}

void Broker::tick_loop(std::stop_token st) {
  log::set_thread_service("scheduler");
  while (!st.stop_requested()) {
    std::uint32_t tick_ms, retention_ms;
    {
      std::lock_guard lk(cfg_mu_);
      tick_ms = std::max<std::uint32_t>(1, cfg_.tick_interval_ms);
      retention_ms = cfg_.retention_check_ms;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(tick_ms));
    auto now = now_ms();
    try {
      run_timers(now);
      if (now - last_retention_ >= retention_ms) run_housekeeping(now);
    } catch (const std::exception& e) {
      log::error("tick failed: {}", e.what());
    }
  }
}

// ------------------------------------------------------------------ core publish
Result<PublishResult> Broker::publish(Message m) {
  if (!valid_subject(m.subject)) return err(Errc::invalid_argument, "invalid subject: " + m.subject);
  {
    std::lock_guard lk(cfg_mu_);
    if (cfg_.max_payload && m.payload.size() > cfg_.max_payload)
      return err(Errc::limit_exceeded, "payload exceeds max_payload");
  }
  auto t0 = mono_us();
  if (!m.timestamp_ms) m.timestamp_ms = now_ms();
  PublishResult r;
  std::vector<SubscriptionPtr> targets;
  captures_.match(m.subject, targets);
  std::set<std::string> seen;
  for (auto& t : targets) {
    if (!seen.insert(t->target).second) continue;
    auto kind = t->target.substr(0, 2);
    auto name = t->target.substr(2);
    if (kind == "s:") {
      if (auto s = stream(name)) {
        auto a = s->publish(m);
        if (a) r.stream_acks.push_back(*a);
        else r.errors.push_back(a.error());
      }
    } else if (kind == "q:") {
      if (auto q = queue(name)) {
        auto a = queue_publish(q, m);
        if (a) r.queued.emplace_back(name, *a);
        else r.errors.push_back(a.error());
      }
    }
  }
  std::vector<SubscriptionPtr> subs;
  subs_.match(m.subject, subs);
  for (auto& s : subs) {
    auto n = s->delivered.fetch_add(1) + 1;
    if (s->max_msgs && n > s->max_msgs) continue;
    s->deliver(m);
    ++r.subscribers;
    if (s->max_msgs && n == s->max_msgs) subs_.remove(s->id);
  }
  m_published.inc();
  m_published_bytes.inc(m.payload.size());
  m_delivered_core.inc(r.subscribers);
  if (!r.routed()) m_unroutable.inc();
  m_pub_latency.observe_us(static_cast<std::uint64_t>(mono_us() - t0));
  if (!r.errors.empty() && !r.routed()) return std::unexpected(r.errors.front());
  return r;
}

std::vector<Result<std::uint32_t>> Broker::publish_batch(std::vector<Message> ms) {
  std::vector<Result<std::uint32_t>> out(ms.size(), 0u);
  std::size_t max_payload, zero_copy_min;
  {
    std::lock_guard lk(cfg_mu_);
    max_payload = cfg_.max_payload;
    zero_copy_min = cfg_.zero_copy_min_bytes;
  }
  auto now = now_ms();
  // Per distinct subject (a batch usually repeats a few): validity, capture targets and
  // subscribers are worked out once.
  struct Route {
    bool valid = false;
    std::vector<std::string> captures;
    std::vector<SubscriptionPtr> subs;
  };
  std::map<std::string, Route, std::less<>> routes;
  std::vector<const Route*> route_of(ms.size(), nullptr);
  std::vector<SubscriptionPtr> targets;
  for (std::size_t i = 0; i < ms.size(); ++i) {
    auto& m = ms[i];
    auto it = routes.find(m.subject);
    if (it == routes.end()) {
      Route r;
      r.valid = valid_subject(m.subject);
      if (r.valid) {
        targets.clear();
        captures_.match(m.subject, targets);
        for (auto& t : targets)
          if (std::find(r.captures.begin(), r.captures.end(), t->target) == r.captures.end()) r.captures.push_back(t->target);
        subs_.match(m.subject, r.subs);
      }
      it = routes.emplace(m.subject, std::move(r)).first;
    }
    if (!it->second.valid) {
      out[i] = err(Errc::invalid_argument, "invalid subject: " + m.subject);
      continue;
    }
    if (max_payload && m.payload.size() > max_payload) {
      out[i] = err(Errc::limit_exceeded, "payload exceeds max_payload");
      continue;
    }
    if (!m.timestamp_ms) m.timestamp_ms = now;
    route_of[i] = &it->second;
  }
  // 1. live subscribers, in publish order (they encode their own copy). Subscribers
  // with deliver_batch get all their messages of this batch in one call; large payloads
  // (zero_copy_min_bytes) go to them as one shared message instead of one copy each.
  std::uint64_t delivered = 0, bytes = 0;
  std::vector<std::pair<Subscription*, std::vector<Subscription::Item>>> batched;
  for (std::size_t i = 0; i < ms.size(); ++i) {
    if (!route_of[i]) continue;
    std::uint32_t n = 0;
    for (auto& sp : route_of[i]->subs) {
      if (sp->deliver_batch && !sp->max_msgs) {
        auto it = std::find_if(batched.begin(), batched.end(), [&](auto& e) { return e.first == sp.get(); });
        if (it == batched.end()) it = batched.insert(batched.end(), {sp.get(), {}});
        it->second.push_back({&ms[i], nullptr});
        ++n;
        continue;
      }
      auto k = sp->delivered.fetch_add(1) + 1;
      if (sp->max_msgs && k > sp->max_msgs) continue;
      sp->deliver(ms[i]);
      ++n;
      if (sp->max_msgs && k == sp->max_msgs) subs_.remove(sp->id);
    }
    out[i] = n;
    delivered += n;
    bytes += ms[i].payload.size();
    if (zero_copy_min && ms[i].payload.size() >= zero_copy_min && n) {
      // Moved when nothing captures it (no copy at all), else copied once for everyone.
      std::shared_ptr<const Message> shared =
          route_of[i]->captures.empty() ? std::make_shared<const Message>(std::move(ms[i])) : std::make_shared<const Message>(ms[i]);
      for (auto& [sp, list] : batched)
        if (!list.empty() && (list.back().m == &ms[i])) list.back() = {shared.get(), shared};
    }
  }
  for (auto& [sp, list] : batched) {  // before captures move the messages
    sp->delivered.fetch_add(list.size());
    sp->deliver_batch(list);
  }
  // 2. captures: one batched append per stream / queue; a message captured once is
  // moved, not copied
  std::map<std::string, std::vector<std::size_t>> to_stream, to_queue;
  for (std::size_t i = 0; i < ms.size(); ++i)
    if (route_of[i])
      for (auto& t : route_of[i]->captures) (t[0] == 's' ? to_stream : to_queue)[t.substr(2)].push_back(i);
  auto take = [&](std::size_t i) {
    return route_of[i]->captures.size() == 1 ? std::move(ms[i]) : Message(ms[i]);
  };
  for (auto& [name, idx] : to_stream) {
    auto s = stream(name);
    if (!s) continue;
    std::vector<Message> part;
    part.reserve(idx.size());
    for (auto i : idx) part.push_back(take(i));
    if (auto r = s->publish_batch(std::move(part)); !r)
      for (auto i : idx) out[i] = std::unexpected(r.error());
  }
  for (auto& [name, idx] : to_queue) {
    auto q = queue(name);
    if (!q) continue;
    std::vector<Message> part;
    part.reserve(idx.size());
    for (auto i : idx) part.push_back(take(i));
    auto rs = queue_publish_batch(q, std::move(part));
    for (std::size_t k = 0; k < idx.size() && k < rs.size(); ++k)
      if (!rs[k]) out[idx[k]] = std::unexpected(rs[k].error());
  }
  m_published.inc(ms.size());
  m_published_bytes.inc(bytes);
  m_delivered_core.inc(delivered);
  return out;
}

std::uint64_t Broker::subscribe(SubscriptionPtr sub) { return subs_.add(std::move(sub)); }
bool Broker::unsubscribe(std::uint64_t id) { return subs_.remove(id) != nullptr; }
bool Broker::has_responders(std::string_view subject) const { return subs_.has_interest(subject); }

// ------------------------------------------------------------------ captures
void Broker::add_capture_locked(const std::string& target, const std::vector<std::string>& filters) {
  for (auto& f : filters) {
    auto s = std::make_shared<Subscription>();
    s->filter = f;
    s->target = target;
    s->deliver = [](const Message&) {};
    capture_subs_.emplace(target, captures_.add(s));
  }
}

void Broker::remove_capture_locked(const std::string& target) {
  auto [b, e] = capture_subs_.equal_range(target);
  for (auto it = b; it != e; ++it) captures_.remove(it->second);
  capture_subs_.erase(b, e);
}

// ------------------------------------------------------------------ streams
Result<void> Broker::open_stream_locked(const StreamConfig& cfg) {
  auto s = Stream::open(cfg, stream_dir(cfg.name), log_defaults());
  if (!s) return std::unexpected(s.error());
  std::shared_ptr<Stream> sp = std::move(*s);
  sp->set_schema_registry(schemas_);
  auto name = cfg.name;
  sp->set_append_hook([this, name](std::uint32_t p, std::uint64_t end) { on_stream_append(name, p, end); });
  if (!sp->replicated()) add_capture_locked("s:" + name, sp->config().subjects);
  streams_[name] = std::move(sp);
  unopened_.erase({false, name});
  return {};
}

Result<void> Broker::check_tier(const StreamConfig& cfg) const {
  std::lock_guard lk(cfg_mu_);
  if (cfg.tiered() && cfg_.tier_dir.empty()) return err(Errc::invalid_argument, "tier_after_ms and tier_after_bytes need a second volume: set tier_dir on the node");
  return {};
}

Result<void> Broker::create_stream(const StreamConfig& cfg) {
  if (auto r = check_tier(cfg); !r) return r;
  {
    std::unique_lock lk(mu_);
    if (auto it = streams_.find(cfg.name); it != streams_.end()) {
      auto cur = it->second->config();
      auto want = cfg;
      if (want.subjects.empty()) want.subjects = {want.name};
      want.mirror = cur.mirror, want.epoch = cur.epoch;  // not a setting: programs create their streams again at each start
      if (cur.to_json() == want.to_json()) return {};  // idempotent create
      return err(Errc::already_exists, "stream " + cfg.name + " already exists with a different configuration");
    }
    std::size_t limit;
    {
      std::lock_guard cl(cfg_mu_);
      limit = cfg_.max_streams;
    }
    if (limit && streams_.size() >= limit) return err(Errc::limit_exceeded, "max_streams reached");
    if (auto r = open_stream_locked(cfg); !r) return r;
  }
  persist("stream.put", stream(cfg.name)->config().to_json());
  log::info("stream {} created ({} partitions, storage={})", cfg.name, cfg.partitions, cfg.storage);
  return {};
}

namespace {
Error replicated_only(const std::string& name) {
  return {Errc::unavailable, "stream " + name + " is replicated: this change goes through its leader, and replication is not running on this node"};
}
}  // namespace

Result<void> Broker::update_stream(const StreamConfig& cfg, bool replicated) {
  auto s = stream(cfg.name);
  if (!s) return err(Errc::not_found, "unknown stream " + cfg.name);
  if (s->replicated() && !replicated) return std::unexpected(replicated_only(cfg.name));
  if (!replicated) {
    auto cur = s->config();
    if (!cur.mirror.empty())
      return err(Errc::rejected, "stream " + cfg.name + " is a copy kept by the federation link " + cur.mirror + ": its settings follow the source until it is promoted");
    auto next = cfg;
    next.mirror.clear(), next.epoch = cur.epoch;
    return change_stream(s, next, false);
  }
  return change_stream(s, cfg, true);
}

Result<void> Broker::update_mirror(const StreamConfig& cfg) {
  auto s = stream(cfg.name);
  if (!s) return err(Errc::not_found, "unknown stream " + cfg.name);
  if (s->replicated()) return std::unexpected(replicated_only(cfg.name));
  if (auto cur = s->config(); cur.mirror != cfg.mirror || cur.epoch != cfg.epoch) return err(Errc::conflict, "stream " + cfg.name + " is no longer a copy kept by the link " + cfg.mirror);
  return change_stream(s, cfg, false);
}

Result<std::uint64_t> Broker::promote_stream(const std::string& name) {
  auto s = stream(name);
  if (!s) return err(Errc::not_found, "unknown stream " + name);
  if (s->replicated()) return std::unexpected(replicated_only(name));
  auto cfg = s->config();
  if (cfg.mirror.empty()) return cfg.epoch;
  cfg.mirror.clear();
  ++cfg.epoch;
  if (auto r = change_stream(s, cfg, true); !r) return std::unexpected(r.error());
  // The link is out now, and the end is final. After a power cut the copy can be shorter than
  // when the positions of the groups were copied: none may wait beyond what comes next.
  for (auto& o : groups_->offsets_of(name))
    if (auto end = s->end_offset(o.partition); o.offset > end)
      if (auto r = groups_->commit(o.group, name, o.partition, end); !r) return std::unexpected(r.error());
  try {
    s->flush();
    meta_->sync();
  } catch (const std::exception& e) {
    return err(Errc::internal, std::string("the promotion is not safe on disk: ") + e.what());
  }
  return cfg.epoch;
}

// `checked`: the change was accepted elsewhere, or does not touch storage tiers.
Result<void> Broker::change_stream(const std::shared_ptr<Stream>& s, const StreamConfig& cfg, bool checked) {
  if (!checked)
    if (auto r = check_tier(cfg); !r) return r;
  if (auto r = s->update(cfg); !r) return r;
  {
    std::unique_lock lk(mu_);
    remove_capture_locked("s:" + cfg.name);
    if (!s->replicated()) add_capture_locked("s:" + cfg.name, s->config().subjects);
  }
  persist("stream.put", s->config().to_json());
  groups_->on_stream_changed(cfg.name);
  return {};
}

Result<void> Broker::delete_stream(const std::string& name, bool replicated) {
  std::shared_ptr<Stream> s;
  {
    std::unique_lock lk(mu_);
    auto it = streams_.find(name);
    if (it == streams_.end()) {
      if (!unopened_.erase({false, name})) return err(Errc::not_found, "unknown stream " + name);
      lk.unlock();
      persist("stream.delete", json::object{{"name", name}});
      std::error_code ec;
      fs::remove_all(stream_dir(name), ec);
      log::info("stream {} deleted; it could not be opened", name);
      return {};
    }
    s = it->second;
    if (s->replicated() && !replicated) return std::unexpected(replicated_only(name));
    streams_.erase(it);
    remove_capture_locked("s:" + name);
    for (auto& [_, ex] : exchanges_) ex->remove_destination(DestKind::stream, name);
  }
  persist("stream.delete", json::object{{"name", name}});
  s->destroy();
  groups_->on_stream_changed(name);
  log::info("stream {} deleted", name);
  return {};
}

Result<void> Broker::purge_stream(const std::string& name) {
  auto s = stream(name);
  if (!s) return err(Errc::not_found, "unknown stream " + name);
  if (s->replicated()) return std::unexpected(replicated_only(name));
  return s->purge();
}

std::shared_ptr<Stream> Broker::stream(const std::string& name) const {
  std::shared_lock lk(mu_);
  auto it = streams_.find(name);
  return it == streams_.end() ? nullptr : it->second;
}

std::vector<std::shared_ptr<Stream>> Broker::streams() const {
  std::shared_lock lk(mu_);
  std::vector<std::shared_ptr<Stream>> v;
  for (auto& [_, s] : streams_) v.push_back(s);
  return v;
}

Result<PublishAck> Broker::publish_stream(const std::string& name, Message m, std::optional<std::uint32_t> partition) {
  auto s = stream(name);
  if (!s) return err(Errc::not_found, "unknown stream " + name);
  {
    std::lock_guard lk(cfg_mu_);
    if (cfg_.max_payload && m.payload.size() > cfg_.max_payload)
      return err(Errc::limit_exceeded, "payload exceeds max_payload");
  }
  if (m.subject.empty()) m.subject = name;
  m_published.inc();
  m_published_bytes.inc(m.payload.size());
  return s->publish(std::move(m), partition);
}

Result<std::vector<Message>> Broker::fetch(const std::string& name, std::uint32_t p, std::uint64_t offset,
                                           std::size_t max_msgs, std::size_t max_bytes) const {
  auto s = stream(name);
  if (!s) return err(Errc::not_found, "unknown stream " + name);
  if (auto e = s->read_refusal(p)) return std::unexpected(std::move(*e));
  return s->fetch(p, offset, max_msgs, max_bytes);
}

std::uint64_t Broker::add_waiter(const std::string& stream_name, std::uint32_t p, std::uint64_t offset,
                                 std::function<void()> fn) {
  auto s = stream(stream_name);
  if (s && s->end_offset(p) > offset) {
    fn();
    return 0;
  }
  std::uint64_t id;
  {
    std::lock_guard lk(wait_mu_);
    id = next_waiter_++;
    waiters_[{stream_name, p}].push_back({id, offset, std::move(fn)});
    waiter_index_[id] = {stream_name, p};
  }
  // Re-check to close the race with an append between the first check and registration.
  if (s && s->end_offset(p) > offset) on_stream_append(stream_name, p, s->end_offset(p));
  return id;
}

void Broker::cancel_waiter(std::uint64_t id) {
  std::lock_guard lk(wait_mu_);
  auto it = waiter_index_.find(id);
  if (it == waiter_index_.end()) return;
  auto w = waiters_.find(it->second);
  if (w != waiters_.end()) {
    std::erase_if(w->second, [&](auto& x) { return x.id == id; });
    if (w->second.empty()) waiters_.erase(w);
  }
  waiter_index_.erase(it);
}

void Broker::on_stream_append(const std::string& name, std::uint32_t p, std::uint64_t end) {
  std::vector<std::function<void()>> fire;
  {
    std::lock_guard lk(wait_mu_);
    auto it = waiters_.find({name, p});
    if (it != waiters_.end()) {
      std::erase_if(it->second, [&](Waiter& w) {
        if (w.offset >= end) return false;
        fire.push_back(std::move(w.fn));
        waiter_index_.erase(w.id);
        return true;
      });
      if (it->second.empty()) waiters_.erase(it);
    }
  }
  for (auto& f : fire) f();
  pipe_dirty_ = true;
  pipe_cv_.notify_one();
}

// ------------------------------------------------------------------ queues
void Broker::wire_queue(const std::shared_ptr<Queue>& q) {
  q->set_admission(admission_);
  q->set_meter(tenants_->meter_of(q->name()));
  q->set_dead_letter([this, w = std::weak_ptr<Queue>(q)](const QueueConfig& from, Message m, const std::string& reason, std::uint64_t id) {
    return dead_letter(w, from, std::move(m), reason, id);
  });
}

// A replicated target is reached from every node through the transaction log: its leader may
// be elsewhere, and an exchange may lead to several.
Queue::DeadResult Broker::dead_letter(const std::weak_ptr<Queue>& source, const QueueConfig& from, Message m, const std::string& reason,
                                      std::uint64_t id) {
  using R = Queue::DeadResult;
  auto count = [queue = from.name, target = !from.dead_letter_queue.empty() ? from.dead_letter_queue : from.dead_letter_exchange, reason,
                msg_id = m.msg_id] {
    m_dead.inc();
    log::emit(log::Level::info, "delivery", "message dead-lettered", {{"queue", queue}, {"reason", reason}, {"msg_id", msg_id}, {"target", target}});
  };
  auto wait = [queue = from.name](const std::string& why) {
    static std::atomic<std::int64_t> last{0};
    auto now = now_ms();
    if (auto l = last.load(); now - l > 5'000 && last.compare_exchange_strong(l, now))
      log::emit(log::Level::warn, "delivery", "dead letters wait for their target", {{"queue", queue}, {"reason", why}});
  };
  Route route;
  auto& items = route.replicated;
  if (!from.dead_letter_queue.empty() && from.dead_letter_queue != from.name) {
    auto q = queue(from.dead_letter_queue);
    if (!q && from.replicas > 1) {
      wait("queue " + from.dead_letter_queue + " does not exist on this node");
      return R::retry;
    }
    if (!q || !q->replicated()) {
      count();
      if (!q)
        log::warn("queue {}: dead-letter queue {} does not exist; dropping ({})", from.name, from.dead_letter_queue, reason);
      else if (auto r = queue_publish(q, std::move(m)); !r)
        log::warn("dead-letter to queue {} failed: {}", from.dead_letter_queue, r.error().message);
      return R::stored;
    }
    items.push_back({true, from.dead_letter_queue, std::nullopt, m});
  } else if (!from.dead_letter_exchange.empty()) {
    if (!from.dead_letter_routing_key.empty()) m.subject = from.dead_letter_routing_key;
    std::vector<std::string> visited;
    if (auto r = route_exchange(from.dead_letter_exchange, m, 0, visited, &route); r && !r->errors.empty()) {
      wait(r->errors.front().message);
      return R::retry;
    }
    if (items.empty()) {
      count();
      if (auto r = publish_exchange(from.dead_letter_exchange, std::move(m)); !r)
        log::warn("dead-letter via exchange {} failed: {}", from.dead_letter_exchange, r.error().message);
      return R::stored;
    }
  } else {
    count();
    return R::stored;
  }
  auto ext = txn_extension_for(items);
  if (!ext) {
    wait("replication is not running");
    return R::retry;
  }
  ext(std::move(items), [this, source, id, count, wait, local = Route{{}, std::move(route.local)}, replicated = from.replicas > 1,
                         m = std::move(m)](Result<std::vector<TxnAck>> r) mutable {
    bool stored = true;
    if (r) {
      count();
      (void)store_local(local, m);
    } else if (auto c = r.error().code; c == Errc::invalid_argument || c == Errc::limit_exceeded || (c == Errc::not_found && !replicated)) {
      count();
      log::warn("dead-letter refused by its target, dropping: {}", r.error().message);  // it would be every time
    } else {
      wait(r.error().message);
      stored = false;
    }
    if (auto q = source.lock()) q->dead_letter_done(id, stored);
  });
  return R::waiting;
}

Result<void> Broker::open_queue_locked(const QueueConfig& cfg) {
  auto q = Queue::open(cfg, queue_dir(cfg.name), log_defaults());
  if (!q) return std::unexpected(q.error());
  std::shared_ptr<Queue> sp = std::move(*q);
  sp->set_schema_registry(schemas_);
  wire_queue(sp);
  // Replicated: refuse local publishes from the start; replication attaches the real
  // removal hook once its Raft group runs.
  if (cfg.replicas > 1) sp->set_replicated([](std::vector<std::uint64_t>) {});
  if (!cfg.subjects.empty()) add_capture_locked("q:" + cfg.name, cfg.subjects);
  queues_[cfg.name] = std::move(sp);
  unopened_.erase({true, cfg.name});
  return {};
}

Result<void> Broker::create_queue(const QueueConfig& cfg) {
  {
    std::unique_lock lk(mu_);
    if (auto it = queues_.find(cfg.name); it != queues_.end()) {
      if (it->second->config().to_json() == cfg.to_json()) return {};  // idempotent declare
      return err(Errc::already_exists, "queue " + cfg.name + " already exists with a different configuration");
    }
    std::size_t limit;
    {
      std::lock_guard cl(cfg_mu_);
      limit = cfg_.max_queues;
    }
    if (limit && queues_.size() >= limit) return err(Errc::limit_exceeded, "max_queues reached");
    if (auto r = open_queue_locked(cfg); !r) return r;
    for (std::uint32_t k = 1; k < cfg.shards; ++k) {  // the other shards: same settings, no capture
      auto sc = cfg;
      sc.name = std::format("{}#{}", cfg.name, k);
      sc.shard_of = cfg.name;
      sc.shards = 1;
      sc.subjects.clear();
      if (queues_.contains(sc.name)) continue;
      if (auto r = open_queue_locked(sc); !r) return r;
      if (sc.durable) persist("queue.put", sc.to_json());
    }
  }
  if (cfg.durable) persist("queue.put", cfg.to_json());
  log::info("queue {} declared (durable={})", cfg.name, cfg.durable);
  return {};
}

Result<void> Broker::update_queue(const QueueConfig& cfg) {
  auto q = queue(cfg.name);
  if (!q) return err(Errc::not_found, "unknown queue " + cfg.name);
  if (auto r = q->update(cfg); !r) return r;
  for (std::uint32_t k = 1; k < cfg.shards; ++k)
    if (auto sq = queue(std::format("{}#{}", cfg.name, k))) {
      auto sc = cfg;
      sc.name = sq->name();
      sc.shard_of = cfg.name;
      sc.shards = 1;
      sc.subjects.clear();
      if (sq->update(sc)) persist("queue.put", sc.to_json());
    }
  {
    std::unique_lock lk(mu_);
    remove_capture_locked("q:" + cfg.name);
    if (!cfg.subjects.empty()) add_capture_locked("q:" + cfg.name, cfg.subjects);
  }
  if (cfg.durable) persist("queue.put", cfg.to_json());
  return {};
}

Result<void> Broker::delete_queue(const std::string& name) {
  if (auto q0 = queue(name); q0 && q0->shard_count() > 1)
    for (std::uint32_t k = 1; k < q0->shard_count(); ++k) (void)delete_queue(std::format("{}#{}", name, k));
  std::shared_ptr<Queue> q;
  {
    std::unique_lock lk(mu_);
    auto it = queues_.find(name);
    if (it == queues_.end()) {
      if (!unopened_.erase({true, name})) return err(Errc::not_found, "unknown queue " + name);
      lk.unlock();
      persist("queue.delete", json::object{{"name", name}});
      std::error_code ec;
      fs::remove_all(queue_dir(name), ec);
      log::info("queue {} deleted; it could not be opened", name);
      return {};
    }
    q = it->second;
    queues_.erase(it);
    remove_capture_locked("q:" + name);
    for (auto& [_, ex] : exchanges_) ex->remove_destination(DestKind::queue, name);
  }
  if (q->config().durable) persist("queue.delete", json::object{{"name", name}});
  q->destroy();
  return {};
}

Result<void> Broker::empty_copy(bool stream, const std::string& name) {
  std::unique_lock lk(mu_);
  if (stream) {
    auto it = streams_.find(name);
    if (it == streams_.end()) return err(Errc::not_found, "unknown stream " + name);
    auto s = it->second;
    auto cfg = s->config();
    streams_.erase(it);
    s->destroy();
    return open_stream_locked(cfg);
  }
  auto it = queues_.find(name);
  if (it == queues_.end()) return err(Errc::not_found, "unknown queue " + name);
  auto q = it->second;
  auto cfg = q->config();
  queues_.erase(it);
  q->destroy();
  return open_queue_locked(cfg);
}

Result<std::size_t> Broker::purge_queue(const std::string& name) {
  auto all = shards(name);
  if (all.empty()) return err(Errc::not_found, "unknown queue " + name);
  std::size_t n = 0;
  for (auto& q : all) n += q->purge();
  return n;
}

std::shared_ptr<Queue> Broker::queue(const std::string& name) const {
  std::shared_lock lk(mu_);
  auto it = queues_.find(name);
  return it == queues_.end() ? nullptr : it->second;
}

std::vector<std::shared_ptr<Queue>> Broker::shards(const std::string& name) const {
  std::shared_lock lk(mu_);
  auto it = queues_.find(name);
  if (it == queues_.end()) return {};
  std::vector<std::shared_ptr<Queue>> v{it->second};
  auto n = it->second->shard_count();
  for (std::uint32_t k = 1; k < n; ++k)
    if (auto s = queues_.find(std::format("{}#{}", name, k)); s != queues_.end()) v.push_back(s->second);
  return v;
}

std::pair<std::shared_ptr<Queue>, std::uint64_t> Broker::shard_of_tag(const std::string& name, std::uint64_t tag) const {
  auto q = queue(name);
  if (!q || q->shard_count() <= 1) return {q, tag};
  auto k = tag_shard(tag);
  if (k == 0) return {q, tag_seq(tag)};
  return {queue(std::format("{}#{}", name, k)), tag_seq(tag)};
}

namespace {
std::uint32_t pick_shard(const Message& m, std::uint32_t n, std::uint64_t rr) {
  // same message id -> same shard (deduplication), same key -> same shard (order per key)
  if (!m.msg_id.empty()) return static_cast<std::uint32_t>(std::hash<std::string>{}(m.msg_id) % n);
  if (!m.key.empty()) return static_cast<std::uint32_t>(std::hash<std::string>{}(m.key) % n);
  return static_cast<std::uint32_t>(rr % n);
}
}  // namespace

Result<std::uint64_t> Broker::queue_publish(const std::shared_ptr<Queue>& q, Message m) {
  if (!cluster_ready() && q->replicated()) return std::unexpected(cluster_not_ready());
  auto n = q->shard_count();
  if (n <= 1) return q->publish(std::move(m));
  auto k = pick_shard(m, n, shard_rr_.fetch_add(1, std::memory_order_relaxed));
  auto sh = k == 0 ? q : queue(std::format("{}#{}", q->name(), k));
  if (!sh) return err(Errc::internal, "queue shard missing");
  auto r = sh->publish(std::move(m));
  if (!r) return r;
  return shard_tag(k, *r);
}

std::vector<Result<std::uint64_t>> Broker::queue_publish_batch(const std::shared_ptr<Queue>& q, std::vector<Message> ms) {
  if (!cluster_ready() && q->replicated()) return std::vector<Result<std::uint64_t>>(ms.size(), std::unexpected(cluster_not_ready()));
  auto n = q->shard_count();
  if (n <= 1) return q->publish_batch(std::move(ms));
  auto all = shards(q->name());
  std::vector<Result<std::uint64_t>> out(ms.size(), err(Errc::internal, "queue shard missing"));
  auto rr = shard_rr_.fetch_add(1, std::memory_order_relaxed);  // keyless messages of a batch stay together
  std::vector<std::uint32_t> to(ms.size());
  bool one = true;
  for (std::size_t i = 0; i < ms.size(); ++i) one = (to[i] = pick_shard(ms[i], n, rr)) == to[0] && one;
  if (one && !ms.empty() && to[0] < all.size()) {  // keyless batches land on one shard: hand it over whole
    auto k = to[0];
    auto rs = all[k]->publish_batch(std::move(ms));
    for (std::size_t j = 0; j < rs.size() && j < out.size(); ++j) out[j] = rs[j] ? Result<std::uint64_t>(shard_tag(k, *rs[j])) : std::move(rs[j]);
    return out;
  }
  std::vector<std::vector<std::size_t>> idx(n);
  for (std::size_t i = 0; i < ms.size(); ++i) idx[to[i]].push_back(i);
  for (std::uint32_t k = 0; k < n && k < all.size(); ++k) {
    if (idx[k].empty()) continue;
    std::vector<Message> part;
    part.reserve(idx[k].size());
    for (auto i : idx[k]) part.push_back(std::move(ms[i]));
    auto rs = all[k]->publish_batch(std::move(part));
    for (std::size_t j = 0; j < idx[k].size() && j < rs.size(); ++j)
      out[idx[k][j]] = rs[j] ? Result<std::uint64_t>(shard_tag(k, *rs[j])) : std::move(rs[j]);
  }
  return out;
}

std::vector<std::shared_ptr<Queue>> Broker::queues() const {
  std::shared_lock lk(mu_);
  std::vector<std::shared_ptr<Queue>> v;
  for (auto& [_, q] : queues_) v.push_back(q);
  return v;
}

Result<std::uint64_t> Broker::publish_queue(const std::string& name, Message m) {
  auto q = queue(name);
  if (!q) return err(Errc::not_found, "unknown queue " + name);
  {
    std::lock_guard lk(cfg_mu_);
    if (cfg_.max_payload && m.payload.size() > cfg_.max_payload)
      return err(Errc::limit_exceeded, "payload exceeds max_payload");
  }
  if (m.subject.empty()) m.subject = name;
  m_published.inc();
  m_published_bytes.inc(m.payload.size());
  return queue_publish(q, std::move(m));
}

std::vector<Result<std::uint64_t>> Broker::publish_queue_batch(const std::string& name, std::vector<Message> ms) {
  auto q = queue(name);
  if (!q) {
    std::vector<Result<std::uint64_t>> all;
    for (std::size_t i = 0; i < ms.size(); ++i) all.push_back(err(Errc::not_found, "unknown queue " + name));
    return all;
  }
  std::size_t max_payload;
  {
    std::lock_guard lk(cfg_mu_);
    max_payload = cfg_.max_payload;
  }
  // Oversized messages are refused individually; the rest go in as one batch.
  std::vector<Result<std::uint64_t>> out(ms.size(), err(Errc::internal, "not processed"));
  std::uint64_t bytes = 0;
  bool all_ok = true;
  for (auto& m : ms) {
    if (max_payload && m.payload.size() > max_payload) all_ok = false;
    if (m.subject.empty()) m.subject = name;
    bytes += m.payload.size();
  }
  if (all_ok) {  // the common case: the batch goes through as is
    m_published.inc(ms.size());
    m_published_bytes.inc(bytes);
    return queue_publish_batch(q, std::move(ms));
  }
  bytes = 0;
  std::vector<Message> ok;
  std::vector<std::size_t> idx;
  ok.reserve(ms.size());
  for (std::size_t i = 0; i < ms.size(); ++i) {
    if (max_payload && ms[i].payload.size() > max_payload) {
      out[i] = err(Errc::limit_exceeded, "payload exceeds max_payload");
      continue;
    }
    if (ms[i].subject.empty()) ms[i].subject = name;
    bytes += ms[i].payload.size();
    idx.push_back(i);
    ok.push_back(std::move(ms[i]));
  }
  m_published.inc(ok.size());
  m_published_bytes.inc(bytes);
  auto rs = queue_publish_batch(q, std::move(ok));
  for (std::size_t k = 0; k < rs.size(); ++k) out[idx[k]] = std::move(rs[k]);
  return out;
}

// ------------------------------------------------------------------ exchanges
namespace {
Error shared_only(const std::string& name) {
  return {Errc::unavailable, "exchange " + name + " is shared by the cluster, and replication is not running on this node"};
}
}  // namespace

Result<void> Broker::declare_exchange(const ExchangeConfig& cfg) {
  if (cfg.name.empty()) return err(Errc::invalid_argument, "the default exchange cannot be redeclared");
  if (cfg.shared) return err(Errc::invalid_argument, "a shared exchange needs a cluster with replication running");
  {
    std::unique_lock lk(mu_);
    if (auto it = exchanges_.find(cfg.name); it != exchanges_.end()) {
      if (it->second->config().to_json() == cfg.to_json()) return {};
      return err(Errc::already_exists, "exchange " + cfg.name + " already exists with a different configuration");
    }
    std::size_t limit;
    {
      std::lock_guard cl(cfg_mu_);
      limit = cfg_.max_exchanges;
    }
    if (limit && exchanges_.size() >= limit) return err(Errc::limit_exceeded, "max_exchanges reached");
    exchanges_[cfg.name] = std::make_shared<Exchange>(cfg);
  }
  if (cfg.durable) persist("exchange.put", cfg.to_json());
  return {};
}

Result<void> Broker::delete_exchange(const std::string& name) {
  bool durable;
  {
    std::unique_lock lk(mu_);
    auto it = exchanges_.find(name);
    if (it == exchanges_.end()) return err(Errc::not_found, "unknown exchange " + name);
    if (it->second->config().shared) return std::unexpected(shared_only(name));
    durable = it->second->config().durable;
    exchanges_.erase(it);
    for (auto& [_, ex] : exchanges_) ex->remove_destination(DestKind::exchange, name);
  }
  if (durable) persist("exchange.delete", json::object{{"name", name}});
  return {};
}

Result<void> Broker::bind(const std::string& exchange_name, const Binding& b) {
  auto ex = exchange(exchange_name);
  if (!ex) return err(Errc::not_found, "unknown exchange " + exchange_name);
  bool exists = b.kind == DestKind::queue      ? queue(b.destination) != nullptr
                : b.kind == DestKind::stream   ? stream(b.destination) != nullptr
                                               : exchange(b.destination) != nullptr;
  if (!exists) return err(Errc::not_found, std::format("unknown {} {}", to_string(b.kind), b.destination));
  if (ex->config().shared) return std::unexpected(shared_only(exchange_name));
  if (auto r = ex->bind(b); !r) return r;
  if (ex->config().durable) persist("binding.add", json::object{{"exchange", exchange_name}, {"binding", b.to_json()}});
  return {};
}

Result<void> Broker::unbind(const std::string& exchange_name, const Binding& b) {
  auto ex = exchange(exchange_name);
  if (!ex) return err(Errc::not_found, "unknown exchange " + exchange_name);
  if (ex->config().shared) return std::unexpected(shared_only(exchange_name));
  if (!ex->unbind(b)) return err(Errc::not_found, "binding not found");
  if (ex->config().durable) persist("binding.remove", json::object{{"exchange", exchange_name}, {"binding", b.to_json()}});
  if (ex->config().auto_delete && ex->empty()) (void)delete_exchange(exchange_name);
  return {};
}

void Broker::put_shared_exchange(const ExchangeConfig& cfg, const std::vector<Binding>& bindings) {
  auto ex = std::make_shared<Exchange>(cfg);
  for (auto& b : bindings) (void)ex->bind(b);
  bool hides = false;
  {
    std::unique_lock lk(mu_);
    auto& now = exchanges_[cfg.name];
    if (now && now->config().shared && now->config().to_json() == cfg.to_json() && now->bindings() == ex->bindings()) return;
    if (now && !now->config().shared) set_aside_[cfg.name] = now, hides = true;
    now = std::move(ex);
  }
  if (hides) log::warn("exchange {}: the cluster now shares an exchange of this name; the one that only this node had is set aside", cfg.name);
  persist("shared_exchange.delete", json::object{{"name", cfg.name}});
  persist("shared_exchange.put", cfg.to_json());
  for (auto& b : bindings) persist("shared_binding.add", json::object{{"exchange", cfg.name}, {"binding", b.to_json()}});
}

void Broker::bind_shared(const std::string& name, const Binding& b, bool add) {
  auto ex = exchange(name);
  if (!ex || !ex->config().shared) return;
  if (add) (void)ex->bind(b);
  else ex->unbind(b);
  persist(add ? "shared_binding.add" : "shared_binding.remove", json::object{{"exchange", name}, {"binding", b.to_json()}});
}

void Broker::drop_shared_exchange(const std::string& name) {
  {
    std::unique_lock lk(mu_);
    auto it = exchanges_.find(name);
    if (it == exchanges_.end() || !it->second->config().shared) return;
    exchanges_.erase(it);
    if (auto own = set_aside_.extract(name)) exchanges_.insert(std::move(own));
    else
      for (auto& [_, ex] : exchanges_) ex->remove_destination(DestKind::exchange, name);
  }
  persist("shared_exchange.delete", json::object{{"name", name}});
}

std::shared_ptr<Exchange> Broker::exchange(const std::string& name) const {
  std::shared_lock lk(mu_);
  auto it = exchanges_.find(name);
  return it == exchanges_.end() ? nullptr : it->second;
}

std::vector<std::shared_ptr<Exchange>> Broker::exchanges() const {
  std::shared_lock lk(mu_);
  std::vector<std::shared_ptr<Exchange>> v;
  for (auto& [_, e] : exchanges_) v.push_back(e);
  return v;
}

Result<PublishResult> Broker::publish_exchange(const std::string& name, Message m) {
  {
    std::lock_guard lk(cfg_mu_);
    if (cfg_.max_payload && m.payload.size() > cfg_.max_payload)
      return err(Errc::limit_exceeded, "payload exceeds max_payload");
  }
  if (!m.timestamp_ms) m.timestamp_ms = now_ms();
  m_published.inc();
  m_published_bytes.inc(m.payload.size());
  if (name.empty()) {  // default exchange: routing key = queue name
    PublishResult r;
    auto q = queue(m.subject);
    if (!q) {
      m_unroutable.inc();
      return r;
    }
    auto seq = queue_publish(q, std::move(m));
    if (!seq) return std::unexpected(seq.error());
    r.queued.emplace_back(q->name(), *seq);
    return r;
  }
  auto ex = exchange(name);
  if (!ex) return err(Errc::not_found, "unknown exchange " + name);
  if (ex->config().internal) return err(Errc::forbidden, "exchange " + name + " is internal");
  std::vector<std::string> visited;
  auto r = route_exchange(name, m, 0, visited);
  if (r && !r->errors.empty() && !r->routed()) return std::unexpected(r->errors.front());  // as publish()
  return r;
}

bool Broker::replicates() const {
  std::lock_guard lk(txn_mu_);
  return txn_ext_ != nullptr;
}

bool Broker::publish_exchange_replicated(const std::string& name, Message& m, ExchangeDone done) {
  if (!cluster_ready()) return done(std::unexpected(cluster_not_ready())), true;
  if (!replicates()) return false;
  Route route;
  if (name.empty()) {
    if (auto q = queue(m.subject); q && q->replicated()) route.replicated.push_back({true, m.subject, std::nullopt, m});
  } else {
    auto ex = exchange(name);
    if (!ex || ex->config().internal) return false;  // the usual path has the error
    std::vector<std::string> visited;
    if (auto r = route_exchange(name, m, 0, visited, &route); r && !r->errors.empty()) return done(std::unexpected(r->errors.front())), true;
  }
  return publish_planned(std::move(route), m, std::move(done));
}

bool Broker::publish_queue_replicated(const std::string& name, Message& m, ExchangeDone done) {
  if (!cluster_ready())
    if (auto q = queue(name); !q || q->replicated()) return done(std::unexpected(cluster_not_ready())), true;
  if (!replicates()) return false;
  Route route;
  if (auto q = queue(name); q && q->replicated()) route.replicated.push_back({true, name, std::nullopt, m});
  return publish_planned(std::move(route), m, std::move(done));
}

bool Broker::publish_planned(Route route, Message& m, ExchangeDone done) {
  if (route.replicated.empty()) return false;
  {
    std::lock_guard lk(cfg_mu_);
    if (cfg_.max_payload && m.payload.size() > cfg_.max_payload) return false;
  }
  auto ext = txn_extension_for(route.replicated);
  if (!ext) return false;
  if (route.local.empty()) {  // else the answer stores in local queues, which is not for a replication thread
    std::lock_guard lk(txn_mu_);
    if (routed_ext_) ext = routed_ext_;
  }
  if (!m.timestamp_ms) m.timestamp_ms = now_ms();
  m_published.inc();
  m_published_bytes.inc(m.payload.size());
  std::vector<std::pair<bool, std::string>> to;
  for (auto& it : route.replicated) it.msg.timestamp_ms = m.timestamp_ms, to.emplace_back(it.queue, it.name);
  auto items = std::move(route.replicated);
  if (route.local.empty()) m = Message();  // not needed again
  ext(std::move(items), [this, to = std::move(to), route = std::move(route), m = std::move(m), done = std::move(done)](Result<std::vector<TxnAck>> a) mutable {
    if (!a) return done(std::unexpected(a.error()));
    std::vector<storage::SyncTicket> tickets;
    PublishResult r;
    if (!route.local.empty()) {
      storage::DeferScope ds;  // this thread serves every transaction: it does not wait for the disk
      r = store_local(route, m);
      tickets = ds.take();
    }
    for (std::size_t i = 0; i < to.size() && i < a->size(); ++i) {
      auto& x = (*a)[i];
      if (to[i].first) r.queued.emplace_back(to[i].second, x.offset);
      else r.stream_acks.push_back({to[i].second, x.partition, x.offset, x.duplicate});
    }
    if (tickets.empty()) return done(std::move(r));
    storage::SyncService::instance().request(std::move(tickets), [r = std::move(r), done = std::move(done)](int e) mutable {
      if (e) done(err(Errc::internal, std::format("outcome unknown: durable write failed: {}", std::strerror(e))));
      else done(std::move(r));
    });
  });
  return true;
}

PublishResult Broker::store_local(const Route& route, const Message& m) {
  PublishResult r;
  for (auto& [kind, name] : route.local) {
    if (kind == DestKind::queue) {
      auto q = queue(name);
      if (!q) continue;
      if (auto s = queue_publish(q, m)) r.queued.emplace_back(name, *s);
      else r.errors.push_back(s.error());
    } else if (auto st = stream(name); st && !st->replicated()) {
      if (auto a = st->publish(m)) r.stream_acks.push_back(std::move(*a));
      else r.errors.push_back(a.error());
    }
  }
  return r;
}

Result<PublishResult> Broker::route_exchange(const std::string& name, Message& m, int depth,
                                             std::vector<std::string>& visited, Route* plan) {
  PublishResult r;
  if (std::find(visited.begin(), visited.end(), name) != visited.end()) return r;  // cycle
  visited.push_back(name);
  auto ex = exchange(name);
  if (!ex) return r;
  std::vector<Binding> targets;
  ex->route(m.subject, m.headers, targets);
  std::set<std::pair<int, std::string>> done;
  for (auto& b : targets) {
    if (!done.insert({static_cast<int>(b.kind), b.destination}).second) continue;
    auto missing = [&](const Binding& to) {  // the cluster has it, and this node is just opening it
      r.errors.push_back({Errc::unavailable, std::format("{} {} is not open on this node yet, nothing was stored; retry", to_string(to.kind), to.destination)});
    };
    auto planned = [&](bool replicated) {
      if (!replicated) {
        std::pair to{b.kind, b.destination};
        if (std::ranges::find(plan->local, to) == plan->local.end()) plan->local.push_back(std::move(to));
      } else if (std::ranges::none_of(plan->replicated, [&](auto& x) { return x.queue == (b.kind == DestKind::queue) && x.name == b.destination; })) {
        plan->replicated.push_back({b.kind == DestKind::queue, b.destination, std::nullopt, m});
      }
    };
    switch (b.kind) {
      case DestKind::queue:
        if (auto q = queue(b.destination)) {
          if (plan) {
            planned(q->replicated());
            r.queued.emplace_back(b.destination, 0);
            break;
          }
          auto s = queue_publish(q, m);
          if (s) r.queued.emplace_back(b.destination, *s);
          else r.errors.push_back(s.error());
        } else if (ex->config().shared) {
          missing(b);
        }
        break;
      case DestKind::stream:
        if (auto s = stream(b.destination)) {
          if (plan) {
            planned(s->replicated());
            r.stream_acks.push_back({b.destination, 0, 0, false});
            break;
          }
          // never waits for a Raft majority on an event loop (a stream of that name may
          // have been re-created as replicated after the binding)
          auto a = s->replicated() ? Result<PublishAck>(err(Errc::invalid_argument, "stream " + b.destination +
                                                                " is replicated: publish to it directly, through its leader"))
                                   : s->publish(m);
          if (a) r.stream_acks.push_back(*a);
          else r.errors.push_back(a.error());
        } else if (ex->config().shared) {
          missing(b);
        }
        break;
      case DestKind::exchange: {
        auto sub = route_exchange(b.destination, m, depth + 1, visited, plan);
        if (sub) {
          r.queued.insert(r.queued.end(), sub->queued.begin(), sub->queued.end());
          r.stream_acks.insert(r.stream_acks.end(), sub->stream_acks.begin(), sub->stream_acks.end());
          r.errors.insert(r.errors.end(), sub->errors.begin(), sub->errors.end());
        }
        break;
      }
    }
  }
  if (!r.routed()) {
    auto ae = ex->config().alternate_exchange;
    if (!ae.empty()) return route_exchange(ae, m, depth + 1, visited, plan);
    if (depth == 0 && !plan) m_unroutable.inc();
  }
  return r;
}

// ------------------------------------------------------------------ pipelines
Result<void> Broker::create_pipeline(const PipelineConfig& cfg) {
  auto src = stream(cfg.source_stream);
  if (!src) return err(Errc::not_found, "unknown source stream " + cfg.source_stream);
  if (!cfg.output_stream.empty() && !stream(cfg.output_stream))
    return err(Errc::not_found, "unknown output stream " + cfg.output_stream);
  auto st = std::make_unique<PipelineState>();
  st->cfg = cfg;
  for (auto& s : cfg.steps) {
    auto p = Processors::instance().create(s.processor, s.params);
    if (!p) return err(Errc::invalid_argument, "unknown processor " + s.processor);
    st->chain.push_back(std::move(p));
  }
  if (cfg.start == "latest")
    for (std::uint32_t p = 0; p < src->partition_count(); ++p) st->positions[p] = src->end_offset(p);
  {
    std::lock_guard lk(pipe_mu_);
    if (pipelines_.contains(cfg.name)) return err(Errc::already_exists, "pipeline " + cfg.name + " exists");
    pipelines_[cfg.name] = std::move(st);
  }
  persist("pipeline.put", cfg.to_json());
  pipe_dirty_ = true;
  pipe_cv_.notify_one();
  return {};
}

Result<void> Broker::delete_pipeline(const std::string& name) {
  {
    std::lock_guard lk(pipe_mu_);
    if (!pipelines_.erase(name)) return err(Errc::not_found, "unknown pipeline " + name);
  }
  persist("pipeline.delete", json::object{{"name", name}});
  return {};
}

json::array Broker::pipelines() const {
  std::lock_guard lk(pipe_mu_);
  json::array a;
  for (auto& [name, p] : pipelines_) {
    json::object o;
    o["config"] = p->cfg.to_json();
    json::object pos;
    for (auto& [part, off] : p->positions) pos[std::to_string(part)] = off;
    o["positions"] = std::move(pos);
    o["processed"] = p->processed;
    o["emitted"] = p->emitted;
    o["last_error"] = p->last_error;
    a.push_back(std::move(o));
  }
  return a;
}

bool Broker::run_pipeline(PipelineState& p) {
  auto src = stream(p.cfg.source_stream);
  if (!src) {
    p.last_error = "source stream missing";
    return false;
  }
  bool progressed = false;
  for (std::uint32_t part = 0; part < src->partition_count(); ++part) {
    auto& pos = p.positions[part];
    pos = std::max(pos, src->start_offset(part));
    auto batch = src->fetch(part, pos, p.cfg.batch_size, 8 << 20);
    if (!batch || batch->empty()) continue;
    for (auto& in : *batch) {
      auto src_offset = in.offset;
      std::vector<Message> cur{std::move(in)};
      for (auto& step : p.chain) {
        std::vector<Message> next;
        for (auto& m : cur) {
          auto out = step->process(std::move(m));
          next.insert(next.end(), std::make_move_iterator(out.begin()), std::make_move_iterator(out.end()));
        }
        cur = std::move(next);
      }
      for (std::size_t i = 0; i < cur.size(); ++i) {
        auto& m = cur[i];
        if (p.cfg.exactly_once) m.msg_id = std::format("{}:{}:{}:{}", p.cfg.name, part, src_offset, i);
        if (!p.cfg.output_subject.empty()) m.subject = p.cfg.output_subject;
        m.offset = 0;
        Result<void> res;
        if (!p.cfg.output_stream.empty()) {
          auto a = publish_stream(p.cfg.output_stream, m, std::nullopt);
          if (!a) res = std::unexpected(a.error());
        } else if (src->captures(m.subject)) {
          res = err(Errc::invalid_argument, "output subject " + m.subject + " would loop back into source stream");
        } else {
          auto a = publish(m);
          if (!a) res = std::unexpected(a.error());
        }
        if (!res) {
          p.last_error = res.error().message;
          return progressed;  // retry from this offset next round (at-least-once)
        }
        ++p.emitted;
      }
      ++p.processed;
      pos = src_offset + 1;
      progressed = true;
    }
    try {
      persist("pipeline.offset", json::object{{"name", p.cfg.name}, {"p", part}, {"o", pos}});
    } catch (...) {
    }
  }
  return progressed;
}

bool Broker::run_pipelines_once() {
  bool again = false;
  std::lock_guard lk(pipe_mu_);
  for (auto& [_, p] : pipelines_) {
    try {
      again |= run_pipeline(*p);
    } catch (const std::exception& e) {
      p->last_error = e.what();
      log::emit(log::Level::error, "pipeline", "pipeline step failed", {{"pipeline", p->cfg.name}, {"error", e.what()}});
    }
  }
  return again;
}

void Broker::wait_pipeline_work(std::chrono::milliseconds max, std::stop_token st) {
  std::unique_lock lk(pipe_cv_mu_);
  pipe_cv_.wait_for(lk, st, max, [&] { return pipe_dirty_.load(); });
  pipe_dirty_ = false;
}

void Broker::wake_pipelines() {
  pipe_dirty_ = true;
  pipe_cv_.notify_all();
}

void Broker::processing_loop(std::stop_token st) {
  log::set_thread_service("pipeline-worker");
  while (!st.stop_requested()) {
    wait_pipeline_work(std::chrono::milliseconds(100), st);
    while (!st.stop_requested() && run_pipelines_once()) {
    }
  }
}

// ------------------------------------------------------------------ connections & admin
void Broker::on_disconnect(std::uint64_t owner) {
  subs_.remove_owner(owner);
  for (auto& q : queues()) q->remove_owner(owner);
  groups_->remove_owner(owner);
}

Config Broker::config() const {
  std::lock_guard lk(cfg_mu_);
  return cfg_;
}

// The cache's settings from the node configuration. cache_max_memory 0: a quarter of the
// node's memory budget (max_memory when set, else physical RAM).
void Broker::apply_cache_settings() {
  cache::Settings s;
  std::uint64_t budget = cfg_.max_memory;
  if (!budget) {
    auto pages = ::sysconf(_SC_PHYS_PAGES), page = ::sysconf(_SC_PAGESIZE);
    if (pages > 0 && page > 0) budget = static_cast<std::uint64_t>(pages) * static_cast<std::uint64_t>(page);
  }
  s.max_memory = cfg_.cache_max_memory ? cfg_.cache_max_memory : budget / 4;
  if (auto p = cache::parse_policy(cfg_.cache_eviction_policy)) s.policy = *p;
  else log::warn("cache_eviction_policy '{}' is not known; using allkeys-lru", cfg_.cache_eviction_policy);
  s.max_value = cfg_.cache_max_value_bytes;
  s.samples = cfg_.cache_eviction_samples;
  s.lfu_log_factor = cfg_.cache_lfu_log_factor;
  s.lfu_decay_minutes = cfg_.cache_lfu_decay_minutes;
  s.compact_max_entries = cfg_.cache_compact_max_entries;
  s.compact_max_value = cfg_.cache_compact_max_value_bytes;
  s.expiry_interval_ms = cfg_.cache_expiry_interval_ms;
  cache_->configure(s);
  snapshots_->configure({.interval_s = cfg_.cache_enabled ? cfg_.cache_snapshot_interval_s : 0,
                         .on_shutdown = cfg_.cache_enabled && cfg_.cache_snapshot_on_shutdown,
                         .max_mb_per_s = cfg_.cache_snapshot_max_mb_per_s});
}

Result<void> Broker::set_config(const std::string& key, const std::string& value) {
  if (!Config::is_dynamic(key)) return err(Errc::invalid_argument, key + " is not a dynamic setting (restart required)");
  if (key == "cache_eviction_policy" && !cache::parse_policy(value))
    return err(Errc::invalid_argument, "cache_eviction_policy must be one of noeviction, allkeys-lru, allkeys-lfu, allkeys-random, volatile-lru, volatile-lfu, volatile-random, volatile-ttl");
  if (key == "storage_compression" && !storage::codec_of(value)) return err(Errc::invalid_argument, "storage_compression must be off|lz4");
  std::lock_guard lk(cfg_mu_);
  if (!cfg_.set(key, value)) return err(Errc::invalid_argument, "invalid value for " + key);
  if (key.starts_with("cache_") || key == "max_memory") apply_cache_settings();
  if (key == "log_level") log::set_level(log::parse_level(value));
  if (key == "audit_log") log::set_audit(cfg_.audit_log);
  log::info("config {} changed to {}", key, value);
  return {};
}

json::object Broker::overview() const {
  json::object o;
  o["node_id"] = node_id_;
  o["version"] = RSTRATIX_VERSION;
  json::array s, q, e;
  for (auto& x : streams()) s.push_back(x->info());
  for (auto& x : queues()) q.push_back(x->info());
  for (auto& x : exchanges()) {
    auto c = x->config().to_json();
    json::array b;
    for (auto& bi : x->bindings()) b.push_back(bi.to_json());
    c["bindings"] = std::move(b);
    e.push_back(std::move(c));
  }
  o["streams"] = std::move(s);
  o["queues"] = std::move(q);
  o["exchanges"] = std::move(e);
  o["groups"] = groups_->list();
  o["pipelines"] = pipelines();
  o["subscriptions"] = subs_.size();
  return o;
}

json::object Broker::verify() {
  json::object o;
  bool ok = true;
  for (auto& s : streams()) {
    auto r = s->verify();
    json::array errs;
    for (auto& e : r.errors) errs.emplace_back(e);
    ok = ok && r.ok();
    o[s->config().name] = json::object{{"segments", r.segments}, {"records", r.records}, {"bytes", r.bytes}, {"errors", errs}};
  }
  o["ok"] = ok;
  return o;
}


void Broker::set_admin_extension(AdminExtension fn) { set_admin_extension("default", std::move(fn)); }

void Broker::set_admin_extension(const std::string& name, AdminExtension fn) {
  std::lock_guard lk(ext_mu_);
  if (fn) admin_ext_[name] = std::move(fn);
  else admin_ext_.erase(name);
}

std::vector<Broker::AdminExtension> Broker::admin_extensions() const {
  std::lock_guard lk(ext_mu_);
  std::vector<AdminExtension> v;
  for (auto& [_, f] : admin_ext_) v.push_back(f);
  return v;
}

// ------------------------------------------------------------------ transactions
namespace {
constexpr std::uint32_t kTxnMagic = 0x52535854;  // "RSXT"
std::string txn_tag(std::uint64_t id, std::size_t i) { return std::format("{:016x}:{}", id, i); }
}  // namespace

void Broker::open_txn_log() {
  auto path = fs::path(cfg_.data_dir) / "meta" / "txn.wal";
  fs::create_directories(path.parent_path());
  std::string data;
  if (int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
    char buf[1 << 16];
    for (ssize_t r; (r = ::read(fd, buf, sizeof buf)) > 0;) data.append(buf, static_cast<std::size_t>(r));
    ::close(fd);
  }
  txn_bytes_ = data.size();
  if (!storage::CodedFile::cut_short(data) && storage::CodedFile::is_coded(std::string_view(data).substr(0, storage::CodedFile::kHeader), path.string())) {
    auto c = storage::CodedFile::open(data, crypt_.keys.get(), path.string());
    data = storage::decode_all(data, *c);
  }
  txn_fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (txn_fd_ < 0) throw std::system_error(errno, std::generic_category(), "open " + path.string());
  std::random_device rd;
  txn_next_ = (static_cast<std::uint64_t>(rd()) << 32 | rd()) & 0x7fffffffffff0000ull;
  txn_sync_ = std::make_shared<storage::SyncHandle>(path.string());
  txn_sync_->set_fd(txn_fd_);
  data.resize(data.empty() ? 0 : recover_txns(data));
  truncate_txn_log();
  if (!txn_bytes_) return;
  // It could not be emptied. What comes next must not stand behind a torn record, nor at the end
  // of a file that is encrypted in another way.
  std::string file = data;
  if (auto key = crypt_.key_for_new()) {
    txn_coded_ = storage::CodedFile::create(key.get(), path.string());
    file.clear();
    txn_coded_->commit(txn_coded_->encode(data, file));
  }
  write_durable(path, file);
  int fd = ::open(path.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC);
  if (fd < 0) throw std::system_error(errno, std::generic_category(), "open " + path.string());
  ::close(txn_fd_);
  txn_fd_ = fd;
  txn_sync_->set_fd(fd);
  txn_bytes_ = file.size();
}

// Record: u32 magic | u32 len | u32 crc32c(body) | body
// body: u64 id | varint n | n x (u8 queue | str name | varint partition | message)
//       | varint m | m x (u8 queue | str name | varint partition | varint position)
std::size_t Broker::recover_txns(const std::string& data) {
  struct Txn {
    std::uint64_t id;
    std::vector<TxnItem> items;
    std::vector<TxnOffset> offsets;
  };
  std::vector<Txn> txns;
  std::map<std::tuple<bool, std::string, std::uint32_t>, std::uint64_t> from;  // scan start per destination
  std::size_t pos = 0;
  while (pos + 12 <= data.size()) {
    Reader h(std::string_view(data).substr(pos, 12));
    if (h.fixed<std::uint32_t>() != kTxnMagic) break;
    auto len = h.fixed<std::uint32_t>();
    auto crc = h.fixed<std::uint32_t>();
    if (pos + 12 + len > data.size() || crc32c(0, data.data() + pos + 12, len) != crc) break;
    Reader r(std::string_view(data).substr(pos + 12, len));
    Txn t;
    t.id = r.fixed<std::uint64_t>();
    auto n = r.varint();
    for (std::uint64_t i = 0; i < n; ++i) {
      TxnItem it;
      it.queue = r.u8() != 0;
      it.name = r.str();
      it.partition = static_cast<std::uint32_t>(r.varint());
      it.msg = decode_message(r);
      t.items.push_back(std::move(it));
    }
    auto m = r.varint();
    for (std::uint64_t i = 0; i < m; ++i) {
      bool q = r.u8() != 0;
      auto name = r.str();
      auto p = static_cast<std::uint32_t>(r.varint());
      auto at = r.varint();
      auto key = std::make_tuple(q, name, p);
      if (auto it = from.find(key); it == from.end() || at < it->second) from[key] = at;
    }
    if (!r.empty())  // since 0.17
      for (auto k = r.varint(); k; --k) {
        TxnOffset o;
        o.group = r.str();
        o.stream = r.str();
        o.partition = static_cast<std::uint32_t>(r.varint());
        o.offset = r.varint();
        t.offsets.push_back(std::move(o));
      }
    txns.push_back(std::move(t));
    pos += 12 + len;
  }
  // Which transaction messages are already stored: one scan per destination.
  std::set<std::string> present;
  for (auto& [key, at] : from) {
    auto& [isq, name, p] = key;
    auto collect = [&](std::vector<Message>&& ms) {
      for (auto& m : ms)
        if (m.txn_id) present.insert(name + "\n" + txn_tag(m.txn_id, m.txn_item));
        else if (auto* t = m.header("x-txn")) present.insert(name + "\n" + *t);  // written by 0.15 or earlier
    };
    if (isq) {
      auto q = queue(name);
      if (!q) continue;
      for (auto off = at;;) {
        auto ms = q->read_stored(off, 4096);
        if (ms.empty()) break;
        off = ms.back().offset + 1;
        collect(std::move(ms));
      }
    } else {
      auto s = stream(name);
      if (!s) continue;
      for (auto off = std::max(at, s->start_offset(p)); off < s->end_offset(p);) {
        auto ms = s->fetch(p, off, 4096, 16 << 20);
        if (!ms || ms->empty()) break;
        off = ms->back().offset + 1;
        collect(std::move(*ms));
      }
    }
  }
  std::uint64_t reapplied = 0;
  for (auto& t : txns) {
    for (std::size_t i = 0; i < t.items.size(); ++i) {
      auto& it = t.items[i];
      auto tag = txn_tag(t.id, i);
      if (present.contains(it.name + "\n" + tag)) continue;
      it.msg.txn_id = t.id;
      it.msg.txn_item = static_cast<std::uint32_t>(i);
      if (it.queue) {
        if (auto q = queue(it.name)) {
          std::vector<Message> one;
          one.push_back(it.msg);
          q->apply_publish(std::move(one));
          ++reapplied;
        }
      } else if (auto s = stream(it.name)) {
        if (s->publish(it.msg, it.partition)) ++reapplied;
      }
      txn_touched_.emplace(it.queue, it.name);
    }
    // Only forward: a commit made after this transaction may already be in the journal.
    for (auto& o : t.offsets)
      if (auto cur = groups_->committed(o.group, o.stream, o.partition); stream(o.stream) && (!cur || *cur < o.offset))
        (void)groups_->commit(o.group, o.stream, o.partition, o.offset);
    txn_offsets_ |= !t.offsets.empty();
  }
  txn_recovered_ = reapplied;
  if (!txns.empty())
    log::emit(log::Level::info, "recovery", "transaction log recovered",
              {{"transactions", std::to_string(txns.size())}, {"messages_reapplied", std::to_string(reapplied)}});
  return pos;
}

void Broker::truncate_txn_log() {
  std::unique_lock lk(txn_mu_);
  if (txn_fd_ < 0 || txn_hold_ || txn_keep_ || (!txn_bytes_ && txn_touched_.empty())) return;
  txn_truncating_ = true;  // new transactions wait, so this cannot be starved
  txn_cv_.wait(lk, [&] { return txn_active_ == 0; });
  try {
    for (auto& [isq, name] : txn_touched_) {
      if (isq) {
        if (auto q = queue(name)) q->flush();
      } else if (auto s = stream(name)) {
        s->flush();
      }
    }
    if (txn_offsets_) meta_->sync();
    txn_offsets_ = false;
    txn_touched_.clear();
    if (::ftruncate(txn_fd_, 0) == 0) txn_bytes_ = 0, txn_coded_.reset();  // the next file has a key of its own
    (void)::fdatasync(txn_fd_);
  } catch (const std::exception& e) {  // the log stays: recovery can still re-apply it
    log::error("transaction log kept: flushing its destinations failed: {}", e.what());
  }
  std::erase_if(txn_queue_mu_, [&](auto& kv) { return !queue(kv.first); });
  txn_truncating_ = false;
  lk.unlock();
  txn_cv_.notify_all();
}

void Broker::set_txn_extension(TxnExtension fn, TxnExtension routed) {
  std::lock_guard lk(txn_mu_);
  txn_ext_ = std::move(fn);
  routed_ext_ = std::move(routed);
}

Broker::TxnExtension Broker::txn_extension_for(const std::vector<TxnItem>& items) const {
  {
    std::lock_guard lk(txn_mu_);
    if (!txn_ext_) return nullptr;
  }
  for (auto& it : items) {
    if (it.queue) {
      if (auto q = queue(it.name); !q || !q->replicated()) continue;
    } else if (auto s = stream(it.name); !s || !s->replicated()) {
      continue;
    }
    std::lock_guard lk(txn_mu_);
    return txn_ext_;
  }
  return nullptr;
}

Result<std::vector<Broker::TxnAck>> Broker::publish_txn(std::vector<TxnItem> items, std::vector<TxnOffset> offsets) {
  if (items.empty() && offsets.empty()) return std::vector<TxnAck>{};
  if (auto ext = txn_extension_for(items); ext && offsets.empty()) {
    auto p = std::make_shared<std::promise<Result<std::vector<TxnAck>>>>();
    auto f = p->get_future();
    ext(std::move(items), [p](Result<std::vector<TxnAck>> r) { p->set_value(std::move(r)); });
    return f.get();
  }
  std::uint64_t id;
  std::vector<std::shared_ptr<std::mutex>> queue_mus;  // by queue name: one order for everyone
  {
    std::set<std::string> names;
    for (auto& it : items)
      if (it.queue) names.insert(it.name);
    std::unique_lock lk(txn_mu_);
    if (txn_fd_ < 0) return err(Errc::unavailable, "transactions are not available on this node");
    txn_cv_.wait(lk, [&] { return !txn_truncating_; });
    ++txn_active_;
    id = ++txn_next_;
    for (auto& n : names) {
      auto& m = txn_queue_mu_[n];
      if (!m) m = std::make_shared<std::mutex>();
      queue_mus.push_back(m);
    }
  }
  struct Active {
    Broker& b;
    ~Active() {
      {
        std::lock_guard lk(b.txn_mu_);
        --b.txn_active_;
      }
      b.txn_cv_.notify_all();
    }
  } active{*this};
  // A queue's limits and deduplication are checked now and must still hold when the
  // messages are applied: one transaction at a time per queue.
  std::vector<std::unique_lock<std::mutex>> queue_locks;
  for (auto& m : queue_mus) queue_locks.emplace_back(*m);
  std::size_t max_payload;
  {
    std::lock_guard cl(cfg_mu_);
    max_payload = cfg_.max_payload;
  }
  // 1. check everything before writing anything
  std::map<std::string, std::shared_ptr<Queue>> qs;
  std::map<std::string, std::shared_ptr<Stream>> ss;
  for (std::size_t i = 0; i < items.size(); ++i) {
    auto& it = items[i];
    if (max_payload && it.msg.payload.size() > max_payload) return err(Errc::limit_exceeded, std::format("item {}: payload exceeds max_payload", i));
    if (it.queue) {
      auto q = queue(it.name);
      if (!q) return err(Errc::not_found, std::format("item {}: unknown queue {}", i, it.name));
      if (q->replicated()) return err(Errc::invalid_argument, std::format("item {}: queue {} is replicated, and replication is not running here", i, it.name));
      qs[it.name] = q;
    } else {
      auto s = stream(it.name);
      if (!s) return err(Errc::not_found, std::format("item {}: unknown stream {}", i, it.name));
      if (s->replicated())
        return err(Errc::invalid_argument, std::format("item {}: stream {} is replicated, and replication is not running here", i, it.name));
      auto c = s->config();
      if (auto no = s->write_refusal()) return err(no->code, std::format("item {}: {}", i, no->message));
      if (c.sealed) return err(Errc::rejected, std::format("item {}: stream {} is sealed", i, it.name));
      if (c.max_msg_size && it.msg.payload.size() > c.max_msg_size)
        return err(Errc::limit_exceeded, std::format("item {}: message exceeds stream {} max_msg_size", i, it.name));
      if (it.partition && *it.partition >= s->partition_count())
        return err(Errc::invalid_argument, std::format("item {}: partition out of range for stream {}", i, it.name));
      if (auto v = s->validate(it.msg); !v) return err(v.error().code, std::format("item {}: {}", i, v.error().message));
      if (!it.partition) it.partition = s->select_partition(it.msg);
      if (it.msg.subject.empty()) it.msg.subject = it.name;
      ss[it.name] = s;
    }
  }
  for (auto& o : offsets) {
    auto s = stream(o.stream);
    if (!s || o.partition >= s->partition_count()) return err(Errc::not_found, std::format("offset commit: unknown stream or partition {}/{}", o.stream, o.partition));
    if (s->replicated()) return err(Errc::invalid_argument, "offset commit: stream " + o.stream + " is replicated; transactions cover local streams only");
  }
  std::vector<TxnAck> acks(items.size());
  std::vector<bool> skip(items.size(), false);
  for (auto& [name, q] : qs) {  // queue limits, dedup, TTL stamping
    std::vector<std::size_t> idx;
    std::vector<Message> ms;
    for (std::size_t i = 0; i < items.size(); ++i)
      if (items[i].queue && items[i].name == name) idx.push_back(i), ms.push_back(items[i].msg);
    auto pre = q->prepare_replicated(ms);
    for (std::size_t k = 0; k < idx.size(); ++k) {
      if (!pre[k]) {
        items[idx[k]].msg = std::move(ms[k]);
        continue;
      }
      if (!*pre[k]) return err(pre[k]->error().code, std::format("item {}: {}", idx[k], pre[k]->error().message));
      acks[idx[k]] = TxnAck{0, **pre[k], true};  // duplicate id: already stored
      skip[idx[k]] = true;
    }
  }
  for (std::size_t i = 0; i < items.size(); ++i) {
    items[i].msg.txn_id = id;
    items[i].msg.txn_item = static_cast<std::uint32_t>(i);
  }
  // 2. commit point: the whole transaction, durable
  std::string body;
  Writer w(body);
  w.fixed(id);
  w.varint(items.size());
  for (auto& it : items) {
    w.u8(it.queue);
    w.str(it.name);
    w.varint(it.partition.value_or(0));
    encode_message(w, it.msg);
  }
  std::set<std::tuple<bool, std::string, std::uint32_t>> dests;
  for (auto& it : items) dests.emplace(it.queue, it.name, it.queue ? 0 : *it.partition);
  w.varint(dests.size());
  for (auto& [isq, name, p] : dests) {
    w.u8(isq);
    w.str(name);
    w.varint(p);
    w.varint(isq ? qs[name]->next_seq() : ss[name]->end_offset(p));
  }
  if (!offsets.empty()) {
    w.varint(offsets.size());
    for (auto& o : offsets) {
      w.str(o.group);
      w.str(o.stream);
      w.varint(o.partition);
      w.varint(o.offset);
    }
  }
  std::string rec;
  Writer hw(rec);
  hw.fixed(kTxnMagic);
  hw.fixed(static_cast<std::uint32_t>(body.size()));
  hw.fixed(crc32c(0, body.data(), body.size()));
  rec += body;
  std::uint64_t ticket;
  {
    std::lock_guard lk(txn_mu_);
    std::optional<storage::CodedFile::Pending> coded;
    if (!txn_bytes_)
      if (auto key = crypt_.key_for_new()) txn_coded_ = storage::CodedFile::create(key.get(), "meta/txn.wal");
    if (txn_coded_) {
      std::string enc;
      coded = txn_coded_->encode(rec, enc);
      rec = std::move(enc);
    }
    auto n = ::write(txn_fd_, rec.data(), rec.size());
    if (n != static_cast<ssize_t>(rec.size())) {
      int e = n < 0 ? errno : ENOSPC;
      // a torn record would hide every later one from recovery
      if (n > 0 && ::ftruncate(txn_fd_, static_cast<off_t>(txn_bytes_)) != 0) {
        ::close(txn_fd_);
        txn_fd_ = -1;  // no transactions until a restart
      }
      return err(Errc::internal, std::string("transaction log write failed: ") + std::strerror(e));
    }
    if (coded) txn_coded_->commit(std::move(*coded));
    txn_bytes_ += rec.size();
    ticket = txn_sync_->note_write();
    for (auto& [isq, name, p] : dests) txn_touched_.emplace(isq, name);
    txn_offsets_ |= !offsets.empty();
  }
  // one fdatasync covers every transaction written before it starts
  if (int e = storage::SyncService::instance().wait({txn_sync_, ticket}))
    return err(Errc::internal, std::string("transaction log write failed: ") + std::strerror(e));
  // 3. apply (cannot be refused: everything was checked above). The log record is what
  // makes the transaction durable until the destinations are flushed, so with
  // fsync=always there is nothing more to wait for: the tickets are dropped.
  storage::DeferScope deferred;
  for (auto& [name, q] : qs) {
    std::vector<std::size_t> idx;
    std::vector<Message> ms;
    for (std::size_t i = 0; i < items.size(); ++i)
      if (items[i].queue && items[i].name == name && !skip[i]) idx.push_back(i), ms.push_back(std::move(items[i].msg));
    if (ms.empty()) continue;
    auto first = q->apply_publish(std::move(ms));
    for (std::size_t k = 0; k < idx.size(); ++k) acks[idx[k]] = TxnAck{0, first + k, false};
  }
  for (std::size_t i = 0; i < items.size(); ++i) {
    auto& it = items[i];
    if (it.queue) continue;
    auto r = ss[it.name]->publish(std::move(it.msg), it.partition);
    if (!r) {
      // only an I/O failure gets here; the transaction log re-applies it at recovery
      {
        std::lock_guard lk(txn_mu_);
        txn_keep_ = true;
      }
      log::emit(log::Level::error, "storage", "transaction item not applied; recovery will retry", {{"stream", it.name}, {"error", r.error().message}});
      return err(Errc::internal, std::format("item {}: {} (committed; re-applied at recovery)", i, r.error().message));
    }
    acks[i] = TxnAck{r->partition, r->offset, r->duplicate};
  }
  for (auto& o : offsets)
    if (auto r = groups_->commit(o.group, o.stream, o.partition, o.offset); !r) {
      {
        std::lock_guard lk(txn_mu_);
        txn_keep_ = true;
      }
      return err(Errc::internal, r.error().message + " (committed; re-applied at recovery)");
    }
  m_published.inc(items.size());
  return acks;
}

}  // namespace rstratix
