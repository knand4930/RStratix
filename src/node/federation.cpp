#include "rstratix/node/federation.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <deque>
#include <format>
#include <fstream>
#include <random>
#include <stop_token>
#include <thread>

#include "rstratix/auth/auth.hpp"
#include "rstratix/broker/subject.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/node/mirror.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix {

namespace json = boost::json;
using namespace std::chrono_literals;

// ------------------------------------------------------------------ configuration
json::object FederationLink::to_json(bool secrets) const {
  json::object o{{"name", name},
                 {"host", host},
                 {"port", port},
                 {"user", user},
                 {"tls", tls},
                 {"tls_ca", tls_ca},
                 {"tls_verify", tls_verify},
                 {"source_kind", source_queue ? "queue" : "stream"},
                 {"source", source},
                 {"destination_kind", dest_queue ? "queue" : "stream"},
                 {"destination", destination},
                 {"start", start},
                 {"subjects", jsonu::to_array(subjects)},
                 {"batch", batch}};
  if (secrets) {
    o["token"] = token;
    o["password"] = password;
  } else {
    o["token"] = token.empty() ? "" : "********";
    o["password"] = password.empty() ? "" : "********";
  }
  if (mirror) {
    o["mode"] = "mirror";
    o["hosts"] = jsonu::to_array(hosts);
    o["replicas"] = replicas;
    o["poll_ms"] = poll_ms;
    if (promoted) o["promoted"] = true;
  }
  return o;
}

Result<FederationLink> FederationLink::from_json(const json::object& o) {
  FederationLink l;
  l.name = jsonu::str(o, "name");
  if (l.name.empty() || l.name.find_first_of(" /\\") != std::string::npos) return err(Errc::invalid_argument, "federation link needs a name without spaces or slashes");
  l.host = jsonu::str(o, "host", "127.0.0.1");
  l.port = jsonu::num<std::uint16_t>(o, "port", 7420);
  l.token = jsonu::str(o, "token");
  l.user = jsonu::str(o, "user");
  l.password = jsonu::str(o, "password");
  l.tls = jsonu::boolean(o, "tls", false);
  l.tls_ca = jsonu::str(o, "tls_ca");
  l.tls_verify = jsonu::boolean(o, "tls_verify", true);
  auto sk = jsonu::str(o, "source_kind", "stream");
  auto dk = jsonu::str(o, "destination_kind", "stream");
  if ((sk != "stream" && sk != "queue") || (dk != "stream" && dk != "queue"))
    return err(Errc::invalid_argument, "source_kind and destination_kind are stream or queue");
  l.source_queue = sk == "queue";
  l.dest_queue = dk == "queue";
  l.source = jsonu::str(o, "source");
  l.destination = jsonu::str(o, "destination");
  auto mode = jsonu::str(o, "mode");
  if (!mode.empty() && mode != "mirror") return err(Errc::invalid_argument, "mode is mirror, or left out");
  l.mirror = mode == "mirror";
  if (l.mirror) {
    bool one = l.source.find('*') == std::string::npos;
    if (l.destination.empty()) l.destination = l.source;
    if (l.source_queue || l.dest_queue) return err(Errc::invalid_argument, "a mirror link copies streams, not queues");
    if (o.contains("start") || !jsonu::strs(o, "subjects").empty())
      if (jsonu::str(o, "start", "earliest") != "earliest" || !jsonu::strs(o, "subjects").empty())
        return err(Errc::invalid_argument, "a mirror link copies whole streams: start and subjects do not apply");
    if (!one && l.destination != l.source) return err(Errc::invalid_argument, "a mirror link of several streams keeps their names: leave destination out");
    if (l.source.starts_with("__")) return err(Errc::invalid_argument, "streams that the server keeps for itself are not mirrored");
    if (l.name.find_first_of("\"\n") != std::string::npos) return err(Errc::invalid_argument, "the name of a mirror link must not contain quotes");
    l.hosts = jsonu::strs(o, "hosts");
    l.replicas = jsonu::num<std::uint32_t>(o, "replicas", 0);
    l.poll_ms = std::clamp<std::uint32_t>(jsonu::num<std::uint32_t>(o, "poll_ms", 200), 20, 60'000);
    l.promoted = jsonu::boolean(o, "promoted", false);
  }
  if (l.source.empty() || l.destination.empty()) return err(Errc::invalid_argument, "source and destination are required");
  l.start = jsonu::str(o, "start", "earliest");
  if (l.start != "earliest" && l.start != "latest") return err(Errc::invalid_argument, "start is earliest or latest");
  l.subjects = jsonu::strs(o, "subjects");
  for (auto& f : l.subjects)
    if (!valid_filter(f)) return err(Errc::invalid_argument, "invalid subject filter: " + f);
  if (l.source_queue && !l.subjects.empty())
    return err(Errc::invalid_argument, "subject filters apply to stream sources (a queue link forwards every job)");
  l.batch = std::clamp<std::uint32_t>(jsonu::num<std::uint32_t>(o, "batch", l.mirror ? 5000 : 500), 1, 10'000);
  return l;
}

// ------------------------------------------------------------------ runtime state
namespace {

struct LinkState {
  FederationLink cfg;
  std::unique_ptr<Mirror> mirror;  // cfg.mirror
  bool shared = false;             // of the cluster: not in this node's file
  std::mutex mu;  // positions, state, last_error, remote_node
  std::map<std::uint32_t, std::uint64_t> positions;
  std::string state = "starting", last_error, remote_node, remote_region;
  std::atomic<std::uint64_t> forwarded{0}, filtered{0}, loops{0}, reconnects{0}, failures{0}, lag{0};
  std::atomic<std::int64_t> last_forward_ms{0};
  std::jthread thread;
  std::condition_variable_any cv;  // interruptible sleeps
  std::mutex sleep_mu;

  void set_state(std::string s, std::string e = {}) {
    std::lock_guard lk(mu);
    state = std::move(s);
    if (!e.empty()) last_error = std::move(e);
  }
  bool sleep(std::stop_token st, std::chrono::milliseconds d) {
    std::unique_lock lk(sleep_mu);
    cv.wait_for(lk, st, d, [] { return false; });
    return !st.stop_requested();
  }
};

const std::string* header_of(const Message& m, std::string_view k) { return m.header(k); }
void set_header(Message& m, const std::string& k, std::string v) {
  for (auto& [hk, hv] : m.headers)
    if (hk == k) {
      hv = std::move(v);
      return;
    }
  m.headers.emplace_back(k, std::move(v));
}

}  // namespace

struct Federation::Impl : std::enable_shared_from_this<Federation::Impl> {
  Broker& broker;
  std::filesystem::path file;
  std::string local;
  mutable std::mutex mu;
  std::map<std::string, std::shared_ptr<LinkState>> links;
  bool started = false;
  std::uint64_t collector = 0;
  std::mutex save_mu;
  std::int64_t last_save = 0;
  Replication* repl = nullptr;
  KafkaPositions kafka;  // read for links of other clusters
  std::map<std::string, Mirror::SeenMap> seen;  // mu: from the file, for mirror links that did not start yet
  std::mutex change_mu;  // one change of the links at a time
  std::jthread syncer;   // on a cluster: starts and stops the links that the cluster has

  Impl(Broker& b, std::filesystem::path f, std::string l) : broker(b), file(std::move(f)), local(std::move(l)) {}

  // ---------------------------------------------------------------- persistence
  bool save(bool force) {
    std::lock_guard sl(save_mu);
    auto now = now_ms();
    if (!force && now - last_save < 500) return true;
    last_save = now;
    json::array arr;
    json::object mirrors;
    {
      std::lock_guard lk(mu);
      for (auto& [n, l] : links) {
        if (l->mirror) seen[n] = l->mirror->seen();
        if (l->shared) continue;
        json::object pos;
        {
          std::lock_guard ll(l->mu);
          for (auto& [p, v] : l->positions) pos[std::to_string(p)] = v;
        }
        arr.push_back(json::object{{"link", l->cfg.to_json(true)}, {"positions", std::move(pos)}});
      }
      for (auto& [n, m] : seen) {
        json::object o;
        for (auto& [s, x] : m) o[s] = json::array{x.synced_at_ms, x.seen_at_ms, x.lag};
        mirrors[n] = std::move(o);
      }
    }
    json::object root{{"links", std::move(arr)}};
    if (!mirrors.empty()) root["mirrors"] = std::move(mirrors);
    auto body = json::serialize(root);
    std::filesystem::create_directories(file.parent_path());
    try {
      write_durable(file, body, 0600);  // holds credentials
    } catch (const std::exception& e) {
      log::error("federation links not saved: {}", e.what());
      return false;
    }
    return true;
  }
  void load() {
    std::error_code ec;
    if (!std::filesystem::exists(file, ec)) return;
    std::ifstream in(file);
    std::string body((std::istreambuf_iterator<char>(in)), {});
    json::value v;
    try {
      v = json::parse(body);
    } catch (...) {
      log::emit(log::Level::error, "federation", "cannot parse the federation state file", {{"file", file.string()}});
      return;
    }
    auto root = v.is_object() ? v.as_object() : json::object{};
    for (auto& [n, m] : jsonu::obj(root, "mirrors"))
      if (m.is_object())
        for (auto& [s, x] : m.get_object())
          if (x.is_array() && x.get_array().size() == 3)
            seen[std::string(n)][std::string(s)] = {x.get_array()[0].to_number<std::int64_t>(), x.get_array()[1].to_number<std::int64_t>(), x.get_array()[2].to_number<std::uint64_t>()};
    auto lit = root.find("links");
    if (lit == root.end() || !lit->value().is_array()) return;
    for (auto& x : lit->value().as_array()) {
      if (!x.is_object()) continue;
      auto& o = x.as_object();
      auto cfg = FederationLink::from_json(jsonu::obj(o, "link"));
      if (!cfg) continue;
      auto st = std::make_shared<LinkState>();
      st->cfg = *cfg;
      for (auto& kv : jsonu::obj(o, "positions"))
        st->positions[static_cast<std::uint32_t>(std::stoul(std::string(kv.key())))] = kv.value().to_number<std::uint64_t>();
      links[cfg->name] = st;
    }
  }

  // ---------------------------------------------------------------- link runner
  void launch(const std::shared_ptr<LinkState>& st) {
    std::weak_ptr<Impl> weak = shared_from_this();
    if (st->cfg.mirror) {
      Mirror::SeenMap known;
      {
        std::lock_guard lk(mu);
        known = seen[st->cfg.name];
      }
      auto m = std::make_unique<Mirror>(broker, repl, st->cfg, std::move(known), [weak] {
        if (auto self = weak.lock()) self->save(false);
      });
      auto* p = m.get();
      {
        std::lock_guard lk(mu);
        st->mirror = std::move(m);
      }
      if (!st->cfg.promoted) p->start();
      return;
    }
    st->thread = std::jthread([weak, st](std::stop_token stop) {
      auto backoff = 100ms;
      std::mt19937_64 rng(std::random_device{}());
      while (!stop.stop_requested()) {
        auto self = weak.lock();
        if (!self) return;
        st->set_state("connecting");
        client::Options o;
        o.host = st->cfg.host;
        o.port = st->cfg.port;
        o.token = st->cfg.token;
        o.user = st->cfg.user;
        o.password = st->cfg.password;
        o.tls = st->cfg.tls;
        o.tls_ca = st->cfg.tls_ca;
        o.tls_verify = st->cfg.tls_verify;
        o.client_id = "federation-" + st->cfg.name;
        o.connect_timeout = 5s;
        o.request_timeout = 10s;
        std::string error;
        if (auto c = client::Client::connect(o)) {
          backoff = 100ms;
          error = self->run(**c, *st, stop);
        } else {
          error = c.error().message;
        }
        if (stop.stop_requested()) break;
        ++st->reconnects;
        ++st->failures;
        st->set_state("retrying", error);
        log::emit(log::Level::warn, "federation", "link interrupted; retrying", {{"link", st->cfg.name}, {"error", error}});
        self.reset();
        // bounded exponential backoff with jitter
        auto jitter = std::chrono::milliseconds(rng() % (backoff.count() / 2 + 1));
        if (!st->sleep(stop, backoff + jitter)) break;
        backoff = std::min<std::chrono::milliseconds>(backoff * 2, 5s);
      }
      st->set_state("stopped");
    });
  }

  // Returns the reason it stopped ("" when asked to stop).
  std::string run(client::Client& c, LinkState& st, std::stop_token stop) {
    auto ping = c.admin({{"op", "ping"}});
    if (!ping) return "remote ping: " + ping.error().message;
    auto remote = jsonu::str(ping->as_object(), "node_id");
    {
      std::lock_guard lk(st.mu);
      st.remote_node = remote;
      st.remote_region = jsonu::str(ping->as_object(), "region");
    }
    st.set_state("running");
    return st.cfg.source_queue ? run_queue(c, st, stop, remote) : run_stream(c, st, stop, remote);
  }

  // Prepares a remote message for the local side; false = drop (loop).
  bool stamp(LinkState& st, Message& m, const std::string& remote, const std::string& src_ref, const std::string& id_suffix) {
    std::string path;
    if (auto* p = header_of(m, "x-fed-path")) path = *p;
    auto has = [&](const std::string& node) {
      std::size_t pos = 0;
      while (pos <= path.size()) {
        auto e = path.find(',', pos);
        if (path.substr(pos, e == std::string::npos ? std::string::npos : e - pos) == node) return true;
        if (e == std::string::npos) break;
        pos = e + 1;
      }
      return false;
    };
    if (has(local)) {
      ++st.loops;
      return false;
    }
    if (path.empty()) path = remote;
    else if (!has(remote)) path += "," + remote;
    path += "," + local;
    set_header(m, "x-fed-path", std::move(path));
    set_header(m, "x-fed-link", st.cfg.name);
    set_header(m, "x-fed-src", src_ref);
    if (m.msg_id.empty()) m.msg_id = "fed:" + st.cfg.name + ":" + id_suffix;
    m.offset = 0;
    return true;
  }

  // Into a replicated queue, whichever node leads it: in steps that are stored whole or not
  // at all. When its leader refuses one (the queue is nearly full, two messages have the same
  // id), smaller ones store what can be.
  std::pair<std::size_t, std::string> write_replicated(const std::string& queue, const std::vector<Message>& ms) {
    std::size_t done = 0, step = 1000;
    while (done < ms.size()) {
      std::vector<Broker::TxnItem> items;
      for (std::size_t i = done, bytes = 0; i < ms.size() && items.size() < step; ++i) {
        bytes += ms[i].approx_bytes();
        if (!items.empty() && bytes > (4u << 20)) break;
        items.push_back({true, queue, std::nullopt, ms[i]});
      }
      auto n = items.size();
      auto r = broker.publish_txn(std::move(items));
      if (r) {
        done += n;
        continue;
      }
      if (n == 1 || r.error().code == Errc::unavailable) return {done, r.error().message};
      step = n / 2;
    }
    return {done, {}};
  }

  // Writes locally; returns how many were written before the first failure, and the error.
  std::pair<std::size_t, std::string> write_local(LinkState& st, std::vector<Message>& ms, std::optional<std::uint32_t> partition) {
    if (st.cfg.dest_queue) {
      if (auto q = broker.queue(st.cfg.destination); q && q->replicated()) return write_replicated(st.cfg.destination, ms);
      auto res = broker.publish_queue_batch(st.cfg.destination, ms);
      for (std::size_t i = 0; i < res.size(); ++i)
        if (!res[i]) return {i, res[i].error().message};
      return {ms.size(), {}};
    }
    auto s = broker.stream(st.cfg.destination);
    if (!s) return {0, "unknown local stream " + st.cfg.destination};
    for (std::size_t i = 0; i < ms.size(); ++i) {
      auto r = s->publish(ms[i], partition);
      if (!r) return {i, r.error().message};
    }
    return {ms.size(), {}};
  }

  // Resume position from the local data itself: the last message this link wrote to
  // local partition p carries the remote offset it came from.
  std::optional<std::uint64_t> derive(LinkState& st, Stream& s, std::uint32_t p) {
    auto end = s.end_offset(p), start = s.start_offset(p);
    auto from = end > 10'000 ? std::max(start, end - 10'000) : start;
    std::optional<std::uint64_t> found;
    for (auto off = from; off < end;) {
      auto ms = s.fetch(p, off, 2048, 16 << 20);
      if (!ms || ms->empty()) break;
      for (auto& m : *ms) {
        off = m.offset + 1;
        auto* link = m.header("x-fed-link");
        auto* src = m.header("x-fed-src");
        if (!link || !src || *link != st.cfg.name) continue;
        auto slash = src->rfind('/');
        if (slash == std::string::npos) continue;
        try {
          found = std::stoull(src->substr(slash + 1)) + 1;
        } catch (...) {
        }
      }
    }
    return found;
  }

  std::string run_stream(client::Client& c, LinkState& st, std::stop_token stop, const std::string& remote) {
    auto o0 = c.offsets(st.cfg.source, 0, -2);
    if (!o0) return "remote stream " + st.cfg.source + ": " + o0.error().message;
    auto parts = std::max<std::uint32_t>(1, o0->partitions);
    std::shared_ptr<Stream> local_stream;
    if (!st.cfg.dest_queue) {
      local_stream = broker.stream(st.cfg.destination);
      if (!local_stream) return "unknown local stream " + st.cfg.destination;
    }
    bool same = local_stream && local_stream->partition_count() == parts;
    for (std::uint32_t p = 0; p < parts; ++p) {
      std::optional<std::uint64_t> pos;
      if (same) pos = derive(st, *local_stream, p);  // the local data is authoritative
      if (!pos) {
        std::lock_guard lk(st.mu);
        if (auto it = st.positions.find(p); it != st.positions.end()) pos = it->second;
      }
      if (!pos) {
        auto o = c.offsets(st.cfg.source, p, st.cfg.start == "earliest" ? -1 : -2);
        if (!o) return "remote offsets: " + o.error().message;
        pos = o->at;
      }
      std::lock_guard lk(st.mu);
      st.positions[p] = *pos;
    }
    save(true);
    std::int64_t last_lag = 0;
    std::uint32_t rr = 0;
    while (!stop.stop_requested()) {
      bool any = false;
      for (std::uint32_t i = 0; i < parts && !stop.stop_requested(); ++i) {
        auto p = (rr + i) % parts;
        std::uint64_t pos;
        {
          std::lock_guard lk(st.mu);
          pos = st.positions[p];
        }
        auto ms = c.fetch(st.cfg.source, p, pos, st.cfg.batch, 4u << 20, 0);
        if (!ms) return "remote fetch: " + ms.error().message;
        if (ms->empty()) continue;
        any = true;
        std::vector<Message> out;
        out.reserve(ms->size());
        auto next = pos;
        for (auto& m : *ms) {
          auto off = m.offset;
          next = off + 1;
          if (!st.cfg.subjects.empty() &&
              std::none_of(st.cfg.subjects.begin(), st.cfg.subjects.end(), [&](const std::string& f) { return subject_matches(f, m.subject); })) {
            ++st.filtered;
            continue;
          }
          if (!stamp(st, m, remote, std::format("{}/{}/{}/{}", remote, st.cfg.source, p, off), std::format("{}:{}", p, off))) continue;
          out.push_back(std::move(m));
        }
        auto [written, error] = write_local(st, out, same ? std::optional<std::uint32_t>(p) : std::nullopt);
        if (!error.empty()) {
          // advance only past what was written: resume exactly there
          if (written) {
            auto* src = out[written - 1].header("x-fed-src");
            if (src) {
              std::lock_guard lk(st.mu);
              st.positions[p] = std::stoull(src->substr(src->rfind('/') + 1)) + 1;
            }
          }
          st.forwarded += written;
          return "local write: " + error;
        }
        st.forwarded += written;
        if (written) st.last_forward_ms = now_ms();
        {
          std::lock_guard lk(st.mu);
          st.positions[p] = next;
        }
        save(false);
      }
      rr = (rr + 1) % parts;
      if (now_ms() - last_lag > 1000) {  // lag: remote end minus position, all partitions
        last_lag = now_ms();
        std::uint64_t lag = 0;
        for (std::uint32_t p = 0; p < parts; ++p)
          if (auto o = c.offsets(st.cfg.source, p, -2)) {
            std::lock_guard lk(st.mu);
            if (o->at > st.positions[p]) lag += o->at - st.positions[p];
          }
        st.lag = lag;
      }
      if (!any) {  // idle: long-poll one partition instead of spinning
        std::uint64_t pos;
        {
          std::lock_guard lk(st.mu);
          pos = st.positions[rr];
        }
        auto w = c.fetch(st.cfg.source, rr, pos, 1, 1, 250);
        if (!w) return "remote fetch: " + w.error().message;
      }
    }
    save(true);
    return {};
  }

  std::string run_queue(client::Client& c, LinkState& st, std::stop_token stop, const std::string& remote) {
    struct Inbox {  // shared: a delivery may still be on its way in when this function returns
      std::mutex mu;
      std::condition_variable cv;
      std::deque<client::Delivery> buf;
    };
    auto inbox = std::make_shared<Inbox>();
    auto& [mu, cv, buf] = *inbox;
    auto cid = c.consume(st.cfg.source, st.cfg.batch, [inbox](client::Delivery d) {
      {
        std::lock_guard lk(inbox->mu);
        inbox->buf.push_back(std::move(d));
      }
      inbox->cv.notify_one();
    });
    if (!cid) return "remote consume: " + cid.error().message;
    std::string error;
    std::vector<client::Delivery> batch;
    while (!stop.stop_requested() && error.empty()) {
      {
        std::unique_lock lk(mu);
        cv.wait_for(lk, 200ms, [&] { return !buf.empty(); });
        while (!buf.empty() && batch.size() < st.cfg.batch) batch.push_back(std::move(buf.front())), buf.pop_front();
      }
      if (batch.empty()) continue;
      // (tag, message to write); loop-dropped jobs have no message and are just acked
      std::vector<std::pair<std::uint64_t, std::optional<Message>>> items;
      for (auto& d : batch) {
        auto m = d.msg;
        if (stamp(st, m, remote, std::format("{}/{}/q/{}", remote, st.cfg.source, d.tag), std::format("q:{}", d.tag)))
          items.emplace_back(d.tag, std::move(m));
        else
          items.emplace_back(d.tag, std::nullopt);
      }
      // Write locally until everything is written, acking on the remote exactly what has
      // been written so far; the unacked rest holds the remote prefetch window.
      std::size_t done = 0;  // items[0, done) written (or dropped) and acked
      for (auto delay = 50ms; done < items.size() && !stop.stop_requested() && error.empty();) {
        std::vector<Message> out;
        std::vector<std::size_t> idx;
        for (auto i = done; i < items.size(); ++i)
          if (items[i].second) out.push_back(*items[i].second), idx.push_back(i);
        auto [written, werr] = write_local(st, out, std::nullopt);
        // everything before the first unwritten message is settled
        auto upto = written < idx.size() ? idx[written] : items.size();
        std::vector<std::uint64_t> tags;
        for (auto i = done; i < upto; ++i) tags.push_back(items[i].first);
        if (!tags.empty())
          if (auto a = c.ack_batch(st.cfg.source, tags, true); !a) error = "remote ack: " + a.error().message;
        st.forwarded += written;
        if (written) st.last_forward_ms = now_ms();
        done = upto;
        if (werr.empty()) break;
        st.set_state("blocked", "local write: " + werr);
        if (!st.sleep(stop, delay)) break;
        delay = std::min<std::chrono::milliseconds>(delay * 2, 2s);
      }
      if (error.empty() && !stop.stop_requested()) st.set_state("running");
      batch.clear();
      std::lock_guard lk(mu);
      st.lag = buf.size();
    }
    (void)c.cancel(st.cfg.source, *cid);
    return error;
  }

  // ---------------------------------------------------------------- admin
  std::optional<Result<json::value>> admin(const void* whop, const json::object& req) {
    auto op = jsonu::str(req, "op");
    if (!op.starts_with("federation.")) return std::nullopt;
    auto& who = *static_cast<const auth::Principal*>(whop);
    if (op == "federation.create") {
      auto cfg = FederationLink::from_json(jsonu::obj(req, "config"));
      if (!cfg) return Result<json::value>(std::unexpected(cfg.error()));
      cfg->promoted = false;
      if (!who.can_manage(cfg->destination)) return Result<json::value>(err(Errc::forbidden, "not permitted: manage " + cfg->destination));
      if (auto r = create(*cfg); !r) return Result<json::value>(std::unexpected(r.error()));
      return Result<json::value>(json::value(json::object{{"ok", true}}));
    }
    if (op == "federation.delete") {
      auto name = jsonu::str(req, "name");
      std::string dest;
      {
        std::lock_guard lk(mu);
        if (auto it = links.find(name); it != links.end()) dest = it->second->cfg.destination;
      }
      if (!dest.empty() && !who.can_manage(dest)) return Result<json::value>(err(Errc::forbidden, "not permitted: manage " + dest));
      if (auto r = remove(name); !r) return Result<json::value>(std::unexpected(r.error()));
      return Result<json::value>(json::value(json::object{{"ok", true}}));
    }
    if (op == "federation.source") {
      try {
        return Mirror::source(broker, repl, kafka, who, req);
      } catch (const std::exception& e) {
        return Result<json::value>(err(Errc::internal, e.what()));
      }
    }
    if (op == "federation.promote") {
      auto stream = jsonu::str(req, "stream");
      auto link = jsonu::str(req, "link");
      if (stream.empty() && link.empty() && !jsonu::boolean(req, "all"))
        return Result<json::value>(err(Errc::invalid_argument, "say what to promote: a stream, all streams of a link, or all (\"all\": true)"));
      if (!stream.empty() && (jsonu::boolean(req, "all") || !link.empty())) return Result<json::value>(err(Errc::invalid_argument, "promote one stream, or all of them"));
      std::vector<std::string> names{stream};
      if (stream.empty()) {
        names = copies(link);
        std::lock_guard lk(mu);
        for (auto& [n, l] : links)
          if (l->cfg.mirror && (link.empty() || n == link)) names.push_back(l->cfg.destination);
      }
      for (auto& n : names) {
        bool may = who.can_manage(n);
        log::audit(who.name, op, n, may);
        if (!may) return Result<json::value>(err(Errc::forbidden, "not permitted: manage " + n));
      }
      auto r = promote(stream, link);
      if (!r) return Result<json::value>(std::unexpected(r.error()));
      return Result<json::value>(json::value(std::move(*r)));
    }
    if (op == "federation.list" || op == "federation.status") {
      if (!who.has(auth::cap::messaging_read) && !who.can_manage("*"))
        return Result<json::value>(err(Errc::forbidden, "not permitted"));
      return Result<json::value>(json::value(status()));
    }
    return Result<json::value>(err(Errc::invalid_argument, "unknown federation op " + op));
  }

  // ---------------------------------------------------------------- mirror links
  bool shares(const FederationLink& l) const { return repl && l.mirror && l.replicas != 1; }

  std::vector<std::string> copies(const std::string& link) const {  // that are not promoted yet
    std::vector<std::string> out;
    for (auto& s : broker.streams())
      if (auto c = s->config(); !c.mirror.empty() && (link.empty() || c.mirror == link)) out.push_back(c.name);
    return out;
  }

  static void end(const std::shared_ptr<LinkState>& st) {
    if (st->mirror) st->mirror->stop();
    st->thread.request_stop();
    st->cv.notify_all();
    if (st->thread.joinable()) st->thread.join();
  }

  // What the cluster decided, on this node.
  void sync_links() {
    std::lock_guard cl(change_mu);
    if (!started) return;
    auto want = repl->links();
    std::vector<std::shared_ptr<LinkState>> stop, run;
    {
      std::lock_guard lk(mu);
      for (auto it = links.begin(); it != links.end();) {
        auto w = want.find(it->first);
        if (it->second->shared && (w == want.end() || w->second != it->second->cfg.to_json(true))) {
          if (w == want.end()) seen.erase(it->first);
          else if (it->second->mirror) seen[it->first] = it->second->mirror->seen();
          stop.push_back(it->second);
          it = links.erase(it);
        } else {
          ++it;
        }
      }
      for (auto& [n, o] : want) {
        if (links.contains(n)) continue;
        auto cfg = FederationLink::from_json(o);
        if (!cfg) continue;
        auto st = std::make_shared<LinkState>();
        st->cfg = std::move(*cfg);
        st->shared = true;
        links[n] = st;
        run.push_back(st);
      }
    }
    for (auto& s : stop) end(s);
    for (auto& s : run) launch(s);
  }

  using Lags = std::map<std::string, Mirror::Seen>;
  Result<json::object> promote(const std::string& stream, const std::string& link) {
    std::vector<std::string> names;
    std::vector<std::unique_ptr<Mirror::Hold>> holds;
    std::vector<std::shared_ptr<LinkState>> kept;  // as long as their holds
    if (!stream.empty()) {
      auto s = broker.stream(stream);
      if (!s) return err(Errc::not_found, "unknown stream " + stream);
      auto c = s->config();
      if (c.mirror.empty() && !c.epoch) return err(Errc::invalid_argument, "stream " + stream + " is not a copy kept by a mirror link");
      if (c.mirror.empty()) return json::object{{"promoted", json::array{}}, {"failed", json::array{}}, {"already", json::array{json::object{{"stream", stream}, {"epoch", c.epoch}}}}};
      names.push_back(stream);
      {
        std::lock_guard lk(mu);
        if (auto it = links.find(c.mirror); it != links.end()) kept.push_back(it->second);
      }
      for (auto& l : kept)
        if (l->mirror) holds.push_back(std::make_unique<Mirror::Hold>(*l->mirror));
    } else {
      // The links end first, for good: nothing new is copied, and the old source coming back
      // changes nothing here.
      std::lock_guard cl(change_mu);
      std::vector<std::shared_ptr<LinkState>> ls;
      {
        std::lock_guard lk(mu);
        for (auto& [n, l] : links)
          if (l->cfg.mirror && (link.empty() || n == link)) ls.push_back(l);
      }
      if (!link.empty() && ls.empty() && copies(link).empty()) return err(Errc::not_found, "unknown mirror link " + link);
      for (auto& l : ls) {
        if (l->cfg.promoted) continue;
        auto cfg = l->cfg;
        cfg.promoted = true;
        if (l->shared)
          if (auto r = repl->put_link(cfg.name, json::value(cfg.to_json(true))); !r) return std::unexpected(r.error());
        {
          std::lock_guard lk(mu);
          l->cfg.promoted = true;
        }
      }
      if (!save(true)) return err(Errc::internal, "the promotion cannot be stored on this node, nothing was opened for writing; see its log");
      for (auto& l : ls) end(l);
      names = copies(link);
      kept = std::move(ls);
    }
    Lags lags;
    for (auto& l : kept)
      if (l->mirror)
        for (auto& [n, x] : l->mirror->seen()) lags[n] = x;
    auto began = now_ms();
    std::mutex out_mu;
    std::map<std::string, Result<std::uint64_t>> done;
    std::atomic<std::size_t> next{0};
    auto work = [&] {
      for (std::size_t i; (i = next++) < names.size();) {
        Result<std::uint64_t> r = std::uint64_t{0};
        auto s = broker.stream(names[i]);
        if (!s) continue;
        auto epoch = s->config().epoch + 1;
        try {
          if (s->replicated() && !repl) r = err(Errc::unavailable, "replication is not running on this node");
          else if (!s->replicated()) r = broker.promote_stream(names[i]);
          else if (auto p = promote_replicated(names[i]); p) r = epoch;
          else r = std::unexpected(p.error());
        } catch (const std::exception& e) {
          r = err(Errc::internal, e.what());
        }
        std::lock_guard lk(out_mu);
        done.emplace(names[i], std::move(r));
      }
    };
    {
      std::vector<std::jthread> threads;
      for (std::size_t i = 1; i < std::min<std::size_t>(16, names.size()); ++i) threads.emplace_back(work);
      work();
    }
    json::array ok, failed;
    for (auto& [n, r] : done) {
      json::object o{{"stream", n}};
      if (!r) {
        o["error"] = r.error().message;
        failed.push_back(std::move(o));
        log::emit(log::Level::error, "federation", "a stream was not promoted; repeat the call", {{"stream", n}, {"error", r.error().message}});
        continue;
      }
      o["epoch"] = *r;
      if (auto it = lags.find(n); it != lags.end()) {
        auto& x = it->second;
        o["lag"] = x.lag;
        o["seen_at_ms"] = x.seen_at_ms;
        o["synced_at_ms"] = x.synced_at_ms;
        if (x.synced_at_ms) o["lag_ms"] = std::max<std::int64_t>(0, began - x.synced_at_ms);
        else o["lag_ms"] = nullptr;
      }
      ok.push_back(std::move(o));
      log::emit(log::Level::warn, "federation", "a stream was promoted and takes messages now", {{"stream", n}, {"epoch", std::to_string(*r)}});
    }
    return json::object{{"promoted", std::move(ok)}, {"failed", std::move(failed)}, {"ms", now_ms() - began}};
  }

  // The leader of a stream may be changing at this very moment.
  Result<void> promote_replicated(const std::string& name) {
    Result<void> r;
    for (int i = 0; i < 40; ++i) {
      r = repl->promote_stream(name);
      if (r || r.error().code != Errc::unavailable) break;
      std::this_thread::sleep_for(250ms);
    }
    return r;
  }

  Result<void> create(FederationLink cfg) {
    if (cfg.mirror && cfg.destination.empty()) cfg.destination = cfg.source;
    if (shares(cfg)) {
      {
        std::lock_guard lk(mu);
        if (links.contains(cfg.name)) return err(Errc::already_exists, "federation link " + cfg.name + " exists");
      }
      if (repl->links().contains(cfg.name)) return err(Errc::already_exists, "federation link " + cfg.name + " exists");
      if (auto r = repl->put_link(cfg.name, json::value(cfg.to_json(true))); !r) return r;
      sync_links();
      return {};
    }
    auto st = std::make_shared<LinkState>();
    st->cfg = std::move(cfg);
    {
      std::lock_guard lk(mu);
      if (links.contains(st->cfg.name)) return err(Errc::already_exists, "federation link " + st->cfg.name + " exists");
      links[st->cfg.name] = st;
    }
    save(true);
    if (started) launch(st);
    log::emit(log::Level::info, "federation", "link created", {{"link", st->cfg.name}, {"source", st->cfg.source}, {"destination", st->cfg.destination}});
    return {};
  }
  Result<void> remove(const std::string& name) {
    std::shared_ptr<LinkState> st;
    {
      std::lock_guard lk(mu);
      auto it = links.find(name);
      if (it == links.end()) return err(Errc::not_found, "unknown federation link " + name);
      st = it->second;
      if (!st->shared) links.erase(it), seen.erase(name);
    }
    if (st->shared) {
      if (auto r = repl->put_link(name, nullptr); !r) return r;
      sync_links();
      return {};
    }
    end(st);
    save(true);
    return {};
  }
  json::array status() const {
    json::array a;
    std::lock_guard lk(mu);
    for (auto& [_, l] : links) {
      if (l->cfg.mirror) {
        json::object o{{"name", l->cfg.name}, {"config", l->cfg.to_json(false)}, {"mode", "mirror"}, {"cluster", l->shared}, {"local_region", broker.config().region}};
        if (l->mirror)
          for (auto& [k, v] : l->mirror->status()) o[k] = v;
        if (l->cfg.promoted) {
          o["state"] = "promoted";
          for (auto* k : {"lag", "lag_ms", "streams", "nodes", "last_error"}) o.erase(k);
        }
        a.push_back(std::move(o));
        continue;
      }
      json::object pos;
      json::object o;
      {
        std::lock_guard ll(l->mu);
        for (auto& [p, v] : l->positions) pos[std::to_string(p)] = v;
        o = json::object{{"name", l->cfg.name}, {"config", l->cfg.to_json(false)}, {"state", l->state}, {"last_error", l->last_error},
                         {"remote_node", l->remote_node}, {"remote_region", l->remote_region}, {"local_region", broker.config().region}};
      }
      o["positions"] = std::move(pos);
      o["forwarded"] = l->forwarded.load();
      o["filtered"] = l->filtered.load();
      o["loops_prevented"] = l->loops.load();
      o["reconnects"] = l->reconnects.load();
      o["failures"] = l->failures.load();
      o["lag"] = l->lag.load();
      o["last_forward_ms"] = l->last_forward_ms.load();
      a.push_back(std::move(o));
    }
    return a;
  }
};

// ------------------------------------------------------------------ public API
Federation::Federation(Broker& broker, std::filesystem::path state_file, std::string local_node)
    : impl_(std::make_shared<Impl>(broker, std::move(state_file), std::move(local_node))) {}

Federation::~Federation() { stop(); }

void Federation::start() {
  auto& I = *impl_;
  {
    std::lock_guard lk(I.mu);
    if (I.started) return;
    I.load();
    I.started = true;
  }
  std::vector<std::shared_ptr<LinkState>> ls;
  {
    std::lock_guard lk(I.mu);
    for (auto& [_, l] : I.links) ls.push_back(l);
  }
  for (auto& l : ls) I.launch(l);
  if (I.repl) {
    I.sync_links();
    I.syncer = std::jthread([p = impl_.get()](std::stop_token st) {
      while (!st.stop_requested()) {
        std::this_thread::sleep_for(100ms);
        p->sync_links();
      }
    });
  }
  std::weak_ptr<Impl> weak = impl_;
  I.broker.set_admin_extension("federation", [weak](const void* who, const json::object& req) -> std::optional<Result<json::value>> {
    auto self = weak.lock();
    if (!self) return std::nullopt;
    return self->admin(who, req);
  });
  I.collector = metrics::Registry::global().add_collector([weak](std::string& out) {
    auto self = weak.lock();
    if (!self) return;
    out += "# TYPE rstratix_federation_up gauge\n# TYPE rstratix_federation_forwarded_total counter\n"
           "# TYPE rstratix_federation_lag gauge\n# TYPE rstratix_federation_reconnects_total counter\n"
           "# TYPE rstratix_federation_loops_prevented_total counter\n";
    std::lock_guard lk(self->mu);
    bool head = false;
    for (auto& [name, l] : self->links) {
      if (l->cfg.mirror) {
        if (!l->mirror || l->cfg.promoted) continue;
        if (!std::exchange(head, true)) Mirror::metrics_head(out);
        l->mirror->metrics(out);
        continue;
      }
      bool up;
      {
        std::lock_guard ll(l->mu);
        up = l->state == "running";
      }
      out += std::format("rstratix_federation_up{{link=\"{}\"}} {}\n", name, up ? 1 : 0);
      out += std::format("rstratix_federation_forwarded_total{{link=\"{}\"}} {}\n", name, l->forwarded.load());
      out += std::format("rstratix_federation_lag{{link=\"{}\"}} {}\n", name, l->lag.load());
      out += std::format("rstratix_federation_reconnects_total{{link=\"{}\"}} {}\n", name, l->reconnects.load());
      out += std::format("rstratix_federation_loops_prevented_total{{link=\"{}\"}} {}\n", name, l->loops.load());
    }
  });
}

void Federation::stop() {
  auto& I = *impl_;
  std::vector<std::shared_ptr<LinkState>> ls;
  I.syncer.request_stop();
  if (I.syncer.joinable()) I.syncer.join();
  {
    std::lock_guard lk(I.mu);
    if (!I.started) return;
    I.started = false;
    for (auto& [_, l] : I.links) ls.push_back(l);
  }
  I.broker.set_admin_extension("federation", nullptr);
  if (I.collector) metrics::Registry::global().remove_collector(I.collector), I.collector = 0;
  for (auto& l : ls) {
    l->thread.request_stop();
    l->cv.notify_all();
  }
  for (auto& l : ls) Impl::end(l);
  I.save(true);
}

Result<void> Federation::create(FederationLink link) { return impl_->create(std::move(link)); }
Result<void> Federation::remove(const std::string& name) { return impl_->remove(name); }
json::array Federation::status() const { return impl_->status(); }
Result<json::object> Federation::promote(const std::string& stream, const std::string& link) { return impl_->promote(stream, link); }
void Federation::set_replication(Replication* r) { impl_->repl = r; }

}  // namespace rstratix
