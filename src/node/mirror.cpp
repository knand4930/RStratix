#include "rstratix/node/mirror.hpp"

#include <algorithm>
#include <atomic>
#include <format>
#include <functional>
#include <future>
#include <random>
#include <set>
#include <stop_token>
#include <thread>

#include "rstratix/client/client.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix {

namespace json = boost::json;
using namespace std::chrono_literals;

namespace {

constexpr std::size_t kWorkers = 8;            // partitions copied at the same time
constexpr std::size_t kCreates = 16;           // streams made in one round
constexpr std::uint32_t kFetchBytes = 4u << 20;
constexpr std::int64_t kSliceMs = 2'000;       // one partition of many: then the others get their turn
constexpr std::int64_t kGroupsMs = 1'000;      // how often the positions of the groups are copied
constexpr std::int64_t kSaveMs = 1'000;
constexpr int kStuck = 20;                     // refused appends in a row that are more than a leader change

// One node of the source, as it described itself at one moment.
struct SourceStream {
  json::object config;
  std::uint64_t epoch = 0;
  bool replicated = false, leads = false;
  std::vector<std::uint64_t> start, end;
  std::vector<bool> lead;
  std::vector<GroupCoordinator::StoredOffset> groups;
};
struct View {
  std::int64_t asked_ms = 0;
  std::string node_id, region;
  bool cluster = false;
  std::map<std::string, SourceStream> streams;
  bool kafka_leads = false;
  KafkaPositions::Map kafka;
  std::shared_ptr<client::Client> client;
};
using ViewPtr = std::shared_ptr<const View>;

std::uint64_t u64(const json::value& v) { return v.to_number<std::uint64_t>(); }

View parse_view(const json::object& o) {
  View v;
  v.node_id = jsonu::str(o, "node_id");
  v.region = jsonu::str(o, "region");
  v.cluster = jsonu::boolean(o, "cluster");
  for (auto& x : o.at("streams").as_array()) {
    auto& so = x.as_object();
    SourceStream s;
    s.config = so.at("config").as_object();
    s.epoch = jsonu::num<std::uint64_t>(s.config, "epoch", 0);
    s.replicated = so.at("replicated").as_bool();
    s.leads = so.at("leads").as_bool();
    for (auto& e : so.at("start").as_array()) s.start.push_back(u64(e));
    for (auto& e : so.at("end").as_array()) s.end.push_back(u64(e));
    for (auto& e : so.at("lead").as_array()) s.lead.push_back(e.as_bool());
    if (s.start.size() != s.end.size() || s.lead.size() != s.end.size()) throw std::runtime_error("partition lists of different length");
    for (auto& g : so.at("groups").as_array()) {
      auto& a = g.as_array();
      s.groups.push_back({std::string(a.at(0).as_string()), static_cast<std::uint32_t>(u64(a.at(1))), u64(a.at(2))});
    }
    v.streams.emplace(jsonu::str(s.config, "name"), std::move(s));
  }
  if (auto* k = o.if_contains("kafka"); k && k->is_array()) {
    v.kafka_leads = true;
    for (auto& g : k->get_array()) {
      auto& a = g.as_array();
      v.kafka[{std::string(a.at(1).as_string()), std::string(a.at(0).as_string()), static_cast<std::uint32_t>(u64(a.at(2)))}] = u64(a.at(3));
    }
  }
  return v;
}

// Off the event loops and the Raft threads.
Result<void> await(const std::function<void(Replication::Done)>& start) {
  auto p = std::make_shared<std::promise<Result<void>>>();
  auto f = p->get_future();
  start([p](Result<void> r) { p->set_value(std::move(r)); });
  if (f.wait_for(15s) != std::future_status::ready) return err(Errc::unavailable, "no majority of this cluster answered in time");
  return f.get();
}

bool same_message(const Message& a, const Message& b) {
  return a.timestamp_ms == b.timestamp_ms && a.msg_id == b.msg_id && a.key == b.key && a.subject == b.subject && a.payload == b.payload;
}

}  // namespace

// ------------------------------------------------------------------ positions of Kafka clients
const KafkaPositions::Map& KafkaPositions::refresh(const std::shared_ptr<Stream>& s) {
  if (of_.lock() != s) of_ = s, next_ = 0, map_.clear();
  auto end = s->end_offset(0);
  next_ = std::max(next_, s->start_offset(0));
  while (next_ < end) {
    auto ms = s->fetch(0, next_, 10'000, 8 << 20);
    if (!ms) break;
    if (ms->empty()) {
      next_ = end;
      break;
    }
    for (auto& m : *ms) {
      next_ = m.offset + 1;
      try {
        Reader r(m.key);
        Key k;
        k.group = r.str();
        k.stream = r.str();
        k.partition = static_cast<std::uint32_t>(r.varint());
        if (m.payload.empty()) map_.erase(k);
        else map_[k] = std::stoull(m.payload);
      } catch (const std::exception&) {  // not a position
      }
    }
  }
  return map_;
}

Message KafkaPositions::record(const Key& k, std::uint64_t offset) {
  Message m;
  m.subject = kStream;
  Writer w(m.key);
  w.str(k.group);
  w.str(k.stream);
  w.varint(k.partition);
  m.payload = std::to_string(offset);
  return m;
}

// ------------------------------------------------------------------ the source's side
bool Mirror::selects(std::string_view pattern, std::string_view name) {
  auto star = pattern.find('*');
  if (star == std::string_view::npos) return pattern == name;
  if (!name.starts_with(pattern.substr(0, star))) return false;
  auto rest = pattern.substr(star + 1);
  for (auto at = star; at <= name.size(); ++at)
    if (selects(rest, name.substr(at))) return true;
  return false;
}

Result<json::value> Mirror::source(Broker& b, const Replication* r, KafkaPositions& kafka, const auth::Principal& who, const json::object& req) {
  auto patterns = jsonu::strs(req, "streams");
  auto wanted = [&](const std::string& n) {
    if (n.starts_with("__")) return false;  // the server's own
    if (std::ranges::none_of(patterns, [&](auto& p) { return selects(p, n); })) return false;
    return who.can_consume(n) || who.can_manage(n) || who.has(auth::cap::messaging_read);
  };
  json::array ss;
  for (auto& s : b.streams()) {
    auto cfg = s->config();
    if (!wanted(cfg.name)) continue;
    auto rep = s->replicator();
    json::array start, end, lead, groups;
    // Who leads is asked first: what a leader has by then includes all that was confirmed.
    bool leads = !s->replicated() || (rep && rep->leading());
    for (std::uint32_t p = 0; p < s->partition_count(); ++p) {
      lead.push_back(!s->replicated() || (rep && rep->leading(p)));
      end.push_back(s->end_offset(p));
      start.push_back(s->start_offset(p));
    }
    if (leads)
      for (auto& g : b.groups().offsets_of(cfg.name)) groups.push_back(json::array{g.group, g.partition, g.offset});
    ss.push_back(json::object{{"config", cfg.to_json()}, {"replicated", s->replicated()}, {"leads", leads}, {"start", std::move(start)},
                              {"end", std::move(end)}, {"lead", std::move(lead)}, {"groups", std::move(groups)}});
  }
  json::object out{{"node_id", b.node_id()}, {"region", b.config().region}, {"cluster", r != nullptr}, {"streams", std::move(ss)}};
  if (r) {
    json::array nodes;
    for (auto& [_, a] : r->clients())
      if (!a.empty()) nodes.push_back(json::value(a));
    out["nodes"] = std::move(nodes);
    if (auto s = b.stream(KafkaPositions::kStream); s && r->stream_leader(KafkaPositions::kStream).local) {
      json::array ks;
      std::lock_guard lk(kafka.mu);
      for (auto& [k, off] : kafka.refresh(s))
        if (wanted(k.stream)) ks.push_back(json::array{k.group, k.stream, k.partition, off});
      out["kafka"] = std::move(ks);
    }
  }
  return json::value(std::move(out));
}

// ------------------------------------------------------------------ this side
struct Mirror::Impl {
  Broker& b;
  Replication* repl;  // nullptr: the copies are on this node only
  const FederationLink link;
  std::function<void()> save;
  KafkaPositions kafka;  // of this cluster

  // One node of the source: a thread that asks it again and again.
  struct Node {
    std::string address;
    ViewPtr view;       // mu
    std::string error;  // mu
    std::jthread thread;
  };
  struct Part {
    std::uint64_t pos = 0;         // the copy ends here
    std::int64_t moved_ms = 0;     // when that was found, or changed
    std::uint64_t seen_end = 0;    // of the source
    std::uint64_t cut = 0;         // the beginning asked for last
    int refused = 0;               // appends in a row
    std::weak_ptr<client::Client> checked;  // the last message was compared with the source's
  };
  struct Copy {
    std::string source;
    std::weak_ptr<Stream> of;
    std::vector<Part> parts;  // coordinator thread, and the worker of that partition
    // ---- shown to others (mu)
    std::string state = "waiting", error, settings_error;
    bool elsewhere = false;  // this node holds no copy, others tell how far it is
    std::uint64_t copied = 0;
    Seen seen;
  };

  mutable std::mutex mu;
  std::condition_variable_any cv;
  std::map<std::string, std::unique_ptr<Node>> nodes;
  std::map<std::string, Copy> copies;  // by name here; changed by the coordinator only
  bool fresh = false;                  // a node said something new
  std::uint64_t reconnects = 0, copied = 0, positions = 0;
  int holds = 0;
  bool busy = false;
  std::atomic<bool> yield{false};
  std::int64_t last_groups = 0, last_save = 0;
  std::size_t create_from = 0;
  std::int64_t last_copy_ms = 0;
  std::jthread thread;

  Impl(Broker& br, Replication* r, FederationLink l, SeenMap seen, std::function<void()> s)
      : b(br), repl(l.replicas == 1 ? nullptr : r), link(std::move(l)), save(std::move(s)) {
    for (auto& [n, x] : seen) copies[n].seen = x;
  }

  bool single() const { return link.source.find('*') == std::string::npos; }
  std::string name_here(const std::string& source) const { return single() ? link.destination : source; }

  // ---------------------------------------------------------------- asking the source
  void add_node(const std::string& address) {  // mu
    if (address.empty() || nodes.contains(address)) return;
    auto n = std::make_unique<Node>();
    n->address = address;
    auto* p = n.get();
    nodes.emplace(address, std::move(n));
    p->thread = std::jthread([this, p](std::stop_token st) { ask(*p, st); });
  }

  bool sleep(std::stop_token st, std::chrono::milliseconds d) {
    std::unique_lock lk(mu);
    cv.wait_for(lk, st, d, [] { return false; });
    return !st.stop_requested();
  }

  void ask(Node& n, std::stop_token st) {
    client::Options o;
    auto colon = n.address.rfind(':');
    o.host = n.address.substr(0, colon);
    if (colon != std::string::npos) o.port = static_cast<std::uint16_t>(std::atoi(n.address.c_str() + colon + 1));
    o.token = link.token;
    o.user = link.user;
    o.password = link.password;
    o.tls = link.tls;
    o.tls_ca = link.tls_ca;
    o.tls_verify = link.tls_verify;
    o.client_id = "federation-" + link.name;
    o.connect_timeout = 3s;
    o.request_timeout = 5s;
    const json::object request{{"op", "federation.source"}, {"streams", json::array{json::value(link.source)}}};
    std::mt19937_64 rng(std::random_device{}());
    auto backoff = 100ms;
    while (!st.stop_requested()) {
      std::string error;
      if (auto c = client::Client::connect(o)) {
        std::shared_ptr<client::Client> cl = std::move(*c);
        while (!st.stop_requested()) {
          auto asked = now_ms();
          auto a = cl->admin(request);
          if (!a) {
            error = a.error().message;
            if (error.find("unknown federation op") != std::string::npos) error = "the source runs a version that cannot be mirrored: install the version of this node there";
            break;
          }
          try {
            auto v = std::make_shared<View>(parse_view(a->as_object()));
            v->asked_ms = asked;
            v->client = cl;
            std::lock_guard lk(mu);
            if (auto* ns = a->as_object().if_contains("nodes"); ns && ns->is_array() && !st.stop_requested())
              for (auto& x : ns->get_array()) add_node(std::string(x.as_string()));
            n.view = std::move(v);
            n.error.clear();
            fresh = true;
          } catch (const std::exception& e) {
            error = std::string("unreadable answer: ") + e.what();
            break;
          }
          cv.notify_all();
          backoff = 100ms;
          // A source with very many streams is not kept busy with answering.
          auto took = std::chrono::milliseconds(now_ms() - asked);
          if (!sleep(st, std::clamp<std::chrono::milliseconds>(took * 5, std::chrono::milliseconds(link.poll_ms), 5s))) break;
        }
      } else {
        error = c.error().message;
      }
      if (st.stop_requested()) break;
      {
        std::lock_guard lk(mu);
        if (n.view) ++reconnects, log::emit(log::Level::warn, "federation", "a node of the source was lost", {{"link", link.name}, {"node", n.address}, {"error", error}});
        n.view.reset();
        n.error = error;
        fresh = true;
      }
      cv.notify_all();
      auto jitter = std::chrono::milliseconds(rng() % static_cast<std::uint64_t>(backoff.count() / 2 + 1));
      if (!sleep(st, backoff + jitter)) break;
      backoff = std::min<std::chrono::milliseconds>(backoff * 2, 3s);
    }
  }

  // ---------------------------------------------------------------- one round
  // What all nodes together say about one stream.
  struct Merged {
    const SourceStream* home = nullptr;  // from the node that leads it: settings and groups
    std::vector<std::pair<ViewPtr, const SourceStream*>> all;
    bool twice = false;  // independent streams of the same name on several nodes
    std::pair<ViewPtr, const SourceStream*> at(std::uint32_t p) const {
      std::pair<ViewPtr, const SourceStream*> best{};
      for (auto& x : all)
        if (p < x.second->end.size() && x.second->lead[p] && (!best.second || x.second->end[p] > best.second->end[p])) best = x;
      return best;
    }
  };
  struct Task {
    Copy* c = nullptr;
    std::string name;
    std::shared_ptr<Stream> s;
    std::uint64_t epoch = 0;
    std::uint32_t p = 0;
    ViewPtr v;
    std::uint64_t start = 0, end = 0;
    // ---- outcome
    std::string error;
    bool refused = false, more = false;
    std::uint64_t copied = 0;
  };

  void run(std::stop_token st) {
    {
      std::lock_guard lk(mu);
      add_node(std::format("{}:{}", link.host, link.port));
      for (auto& h : link.hosts) add_node(h.find(':') == std::string::npos ? h + ":7420" : h);
    }
    bool more = false;
    while (!st.stop_requested()) {
      {
        std::unique_lock lk(mu);
        if (!more) cv.wait_for(lk, st, 500ms, [&] { return fresh; });
        cv.wait(lk, st, [&] { return holds == 0; });
        if (st.stop_requested()) return;
        fresh = false;
        busy = true;
      }
      try {
        more = round(st);
      } catch (const std::exception& e) {
        more = false;
        log::emit(log::Level::error, "federation", "mirror link: a round failed", {{"link", link.name}, {"error", e.what()}});
        (void)sleep(st, 500ms);
      }
      {
        std::lock_guard lk(mu);
        busy = false;
      }
      cv.notify_all();
      if (auto now = now_ms(); now - last_save > kSaveMs) last_save = now, save();
    }
  }

  void show(Copy& c, const std::string& name, const std::string& state, const std::string& error) {
    std::lock_guard lk(mu);
    if (c.error != error && !error.empty())
      log::emit(log::Level::warn, "federation", "a stream is not copied", {{"link", link.name}, {"stream", name}, {"state", state}, {"error", error}});
    if (c.state != state && state == "copying") log::emit(log::Level::info, "federation", "a stream is being copied", {{"link", link.name}, {"stream", name}});
    c.state = state;
    c.error = error;
  }

  // The settings that the copy should have now. What belongs to a place stays: replicas,
  // storage tiers, and what cannot change once a stream exists.
  Result<StreamConfig> settings(const SourceStream& src, const std::string& source, const std::string& name, const Stream* here) const {
    auto j = src.config;
    for (auto* k : {"tier_after_ms", "tier_after_bytes", "mirror"}) j.erase(k);
    auto c = StreamConfig::from_json(j);
    if (!c) return c;
    c->name = name;
    c->mirror = link.name;
    c->epoch = src.epoch;
    if (c->subjects.empty() || c->subjects == std::vector<std::string>{source}) c->subjects = {name};
    if (here) {
      auto cur = here->config();
      c->replicas = cur.replicas;
      c->leaders = cur.leaders;
      c->storage = cur.storage;
      c->tier_after_ms = cur.tier_after_ms;
      c->tier_after_bytes = cur.tier_after_bytes;
    } else {
      c->replicas = !repl ? 1 : link.replicas ? link.replicas : static_cast<std::uint32_t>(repl->clients().size());
      if (c->replicas < 2) c->leaders = 1;
      if (c->storage == "memory") return err(Errc::invalid_argument, "a stream kept in memory cannot be mirrored: its offsets do not survive a restart");
    }
    return StreamConfig::from_json(c->to_json());  // checks the combination
  }

  void create(Copy& c, const std::string& name, const Merged& m) {
    if (yield) return;
    auto cfg = settings(*m.home, c.source, name, nullptr);
    if (!cfg) return show(c, name, "failed", cfg.error().message);
    if (repl && !repl->metadata_leader().local) return show(c, name, "waiting", {});  // another node creates it
    auto r = repl ? repl->create_stream(cfg->to_json()) : b.create_stream(*cfg);
    if (!r) show(c, name, "failed", "cannot create the copy: " + r.error().message);
    else if (!b.stream(name)) show(c, name, "waiting", {});
  }

  // Opens the copy or brings its settings up to date. The stream when it can be continued.
  std::shared_ptr<Stream> prepare(Copy& c, const std::string& name, const Merged& m, bool& runs) {
    auto no = [&](const char* state, const std::string& why) {
      show(c, name, state, why);
      return nullptr;
    };
    auto s = b.stream(name);
    if (s) {
      auto cfg = s->config();
      if (cfg.mirror.empty()) return no("refused", "a stream of this name exists here and is not a copy: delete it, and the link makes one");
      if (cfg.mirror != link.name) return no("refused", "this stream is the copy of another link, " + cfg.mirror);
    }
    if (m.twice) return no("refused", "several nodes of the source have a stream of this name of their own: link to one of them");
    if (!m.home) return s ? s : no("waiting", "the stream has no leader at the source now");
    if (!s) return nullptr;  // create() said why
    auto cfg = s->config();
    if (cfg.epoch != m.home->epoch)
      return no("refused", std::format("the source was promoted since this copy was made (epoch {} there, {} here): both sides may have messages of their own. Delete this copy to make a new one", m.home->epoch, cfg.epoch));
    if (m.home->end.size() < s->partition_count())
      return no("refused", "the source has fewer partitions than the copy: it is not the stream that was copied");
    runs = !s->replicated() || (s->replicator() && s->replicator()->leading());
    if (runs && !yield) {
      std::string error;
      auto want = settings(*m.home, c.source, name, s.get());
      if (!want) error = want.error().message;
      else if (want->to_json() != cfg.to_json())
        if (auto r = s->replicated() ? repl->mirror_config(*want) : b.update_mirror(*want); !r) error = r.error().message;
      std::lock_guard lk(mu);
      if (c.settings_error != error && !error.empty())
        log::emit(log::Level::warn, "federation", "the settings of a copy do not follow its source", {{"link", link.name}, {"stream", name}, {"error", error}});
      c.settings_error = std::move(error);
    }
    return s;
  }

  static void in_parallel(std::size_t n, std::stop_token st, const std::function<void(std::size_t)>& one) {
    std::atomic<std::size_t> next{0};
    std::mutex failed;
    std::exception_ptr failure;
    auto work = [&] {
      try {
        for (std::size_t i; (i = next++) < n && !st.stop_requested();) one(i);
      } catch (...) {
        std::lock_guard lk(failed);
        failure = std::current_exception();
      }
    };
    {
      std::vector<std::jthread> threads;
      for (std::size_t i = 1; i < std::min(kWorkers, n); ++i) threads.emplace_back(work);
      work();
    }
    if (failure) std::rethrow_exception(failure);
  }

  bool round(std::stop_token st) {
    std::vector<ViewPtr> views;
    {
      std::lock_guard lk(mu);
      for (auto& [_, n] : nodes)
        if (n->view) views.push_back(n->view);
    }
    std::map<std::string, Merged> found;
    std::set<std::string> asked;  // the same node under two addresses
    for (auto& v : views) {
      if (!asked.insert(v->node_id).second) continue;
      for (auto& [n, s] : v->streams) {
        auto& m = found[n];
        if (!s.replicated && std::ranges::any_of(m.all, [](auto& x) { return !x.second->replicated; })) m.twice = true;
        m.all.emplace_back(v, &s);
        if (s.leads) m.home = &s;
      }
    }
    {
      std::lock_guard lk(mu);
      for (auto& [n, _] : found) copies[name_here(n)].source = n;
    }
    // At the same time, since a replicated stream first elects its leader; and not all of them in
    // one round, so that the streams that are here already do not wait long.
    std::vector<std::pair<const std::string*, Copy*>> missing;
    for (auto& [name, c] : copies)
      if (auto f = found.find(c.source); f != found.end() && f->second.home && !f->second.twice && !b.stream(name)) missing.emplace_back(&name, &c);
    if (missing.size() > kCreates) {
      std::ranges::rotate(missing, missing.begin() + static_cast<std::ptrdiff_t>(create_from++ * kCreates % missing.size()));
      missing.resize(kCreates);
    }
    in_parallel(missing.size(), st, [&](std::size_t i) { create(*missing[i].second, *missing[i].first, found.at(missing[i].second->source)); });
    struct Active {
      Copy* c;
      const std::string* name;
      const Merged* m;
      std::shared_ptr<Stream> s;
      bool runs = false;
    };
    std::vector<Active> active;
    std::vector<Task> tasks;
    for (auto& [name, c] : copies) {
      if (auto s = b.stream(name); s && s->config().mirror.empty() && s->config().epoch) {
        show(c, name, "promoted", {});
        continue;
      }
      auto f = found.find(c.source);
      if (f == found.end()) {
        if (!views.empty()) show(c, name, "waiting", "the source does not have this stream now");
        continue;
      }
      Active a{&c, &name, &f->second, nullptr};
      a.s = prepare(c, name, f->second, a.runs);
      if (!a.s) continue;
      bool elsewhere = a.s->replicated() && a.s->replicator() && !a.s->replicator()->held();
      {
        std::lock_guard lk(mu);
        c.elsewhere = elsewhere;
      }
      if (elsewhere) {
        c.parts.clear();
        show(c, name, "elsewhere", {});
        continue;
      }
      if (c.of.lock() != a.s) c.of = a.s, c.parts.clear();
      c.parts.resize(a.s->partition_count());
      auto now = now_ms();
      std::string refused;
      auto epoch = a.s->config().epoch;
      for (std::uint32_t p = 0; p < c.parts.size(); ++p) {
        auto& part = c.parts[p];
        if (auto end = a.s->end_offset(p); end > part.pos || !part.moved_ms) part.pos = std::max(part.pos, end), part.moved_ms = now;
        auto [v, src] = f->second.at(p);
        if (!src) continue;
        part.seen_end = src->end[p];
        if (part.seen_end < part.pos && v->asked_ms > part.moved_ms) {
          refused = std::format("partition {} ends at {} at the source and at {} here: the source lost messages or was made anew. Delete this copy to make a new one, or promote it", p, part.seen_end, part.pos);
          break;
        }
        if (!a.runs || yield) continue;
        if (part.seen_end > part.pos || src->start[p] > std::max(part.cut, a.s->start_offset(p)) || part.checked.lock() != v->client)
          tasks.push_back({&c, name, a.s, epoch, p, v, src->start[p], part.seen_end});
      }
      if (!refused.empty()) {
        std::erase_if(tasks, [&](auto& t) { return t.c == &c; });
        show(c, name, "refused", refused);
        continue;
      }
      active.push_back(std::move(a));
    }

    in_parallel(tasks.size(), st, [&](std::size_t i) { copy(tasks[i], st); });
    bool more = false;
    std::map<Copy*, const Task*> bad;
    {
      std::lock_guard lk(mu);
      for (auto& t : tasks) {
        t.c->copied += t.copied;
        copied += t.copied;
        if (t.copied) last_copy_ms = now_ms();
        more |= t.more && t.error.empty();
        if (!t.error.empty() && (!bad[t.c] || t.refused)) bad[t.c] = &t;
      }
    }
    for (auto& a : active) {
      if (auto* t = bad.contains(a.c) ? bad[a.c] : nullptr) show(*a.c, *a.name, t->refused ? "refused" : "failed", std::format("partition {}: {}", t->p, t->error));
      else if (!a.s->config().mirror.empty()) show(*a.c, *a.name, "copying", {});
      observe(*a.c, *a.m);
    }
    if (auto now = now_ms(); now - last_groups >= kGroupsMs && !st.stop_requested() && !yield) {
      last_groups = now;
      std::vector<std::pair<const std::string*, const Merged*>> here;
      for (auto& a : active) {
        if (!a.runs) continue;
        here.emplace_back(a.name, a.m);
        copy_groups(*a.name, *a.m, a.s, views);
      }
      copy_kafka(here, views);
    }
    return more;
  }

  void observe(Copy& c, const Merged& m) {
    std::uint64_t lag = 0;
    bool complete = true;
    std::int64_t oldest = 0;
    for (std::uint32_t p = 0; p < m.all.front().second->end.size(); ++p) {
      auto [v, src] = m.at(p);
      auto pos = p < c.parts.size() ? c.parts[p].pos : 0;
      auto end = src ? src->end[p] : p < c.parts.size() ? c.parts[p].seen_end : 0;
      if (end > pos) lag += end - pos;
      if (!src) complete = false;
      else oldest = oldest ? std::min(oldest, v->asked_ms) : v->asked_ms;
    }
    std::lock_guard lk(mu);
    c.seen.lag = lag;
    if (oldest) c.seen.seen_at_ms = std::max(c.seen.seen_at_ms, oldest);
    if (complete && !lag) c.seen.synced_at_ms = std::max(c.seen.synced_at_ms, oldest);
  }

  // ---------------------------------------------------------------- messages
  Result<void> append(const Task& t, std::uint64_t from, std::uint64_t to, std::vector<Message> ms) {
    if (!t.s->replicated()) return t.s->mirror_append(link.name, t.epoch, t.p, from, to, std::move(ms));
    return await([&](Replication::Done d) { repl->mirror_append(t.name, {t.p, t.epoch, from, to, std::move(ms)}, std::move(d)); });
  }

  void copy(Task& t, std::stop_token st) {
    auto& part = t.c->parts[t.p];
    auto until = now_ms() + kSliceMs;
    auto store = [&](std::uint64_t to, std::vector<Message> ms) {
      auto n = ms.size();
      auto r = append(t, part.pos, to, std::move(ms));
      if (r) {
        part.pos = to;
        part.moved_ms = now_ms();
        part.refused = 0;
        t.copied += n;
        return true;
      }
      if (r.error().code == Errc::conflict && ++part.refused < kStuck) {
        // Another node went on with it, or this copy has not heard of all that is stored yet.
        part.pos = t.s->end_offset(t.p);
        part.moved_ms = now_ms();
        return false;
      }
      t.error = "not stored: " + r.error().message;
      if (r.error().code == Errc::conflict) t.error += ". When a promotion was not finished: repeat it";
      return false;
    };
    // The same stream as before? A source that was made anew, or lost its end in a power cut,
    // can have grown past the copy meanwhile: its messages must not continue this one.
    if (part.checked.lock() != t.v->client) {
      auto end = t.s->end_offset(t.p);
      if (end != part.pos) {  // this node is behind the partition's leader: next time
        part.pos = std::max(part.pos, end);
        return;
      }
      if (end > t.s->start_offset(t.p) && t.end >= end) {
        auto mine = t.s->fetch(t.p, end - 1, 1, 64 << 20);
        if (!mine) return void(t.error = mine.error().message);
        if (!mine->empty() && mine->front().offset == end - 1) {
          auto theirs = t.v->client->fetch(t.c->source, t.p, end - 1, 1, 64 << 20, 0);
          if (!theirs) return void(t.error = "source: " + theirs.error().message);
          if (!theirs->empty() && theirs->front().offset == end - 1 && !same_message(mine->front(), theirs->front())) {
            t.refused = true;
            t.error = std::format("the source has another message at offset {}: it is not the stream that was copied. Delete this copy to make a new one, or promote it", end - 1);
            return;
          }
        }
      }
      part.checked = t.v->client;
    }
    if (t.start > part.pos && !store(t.start, {})) return;
    if (t.start > part.cut && t.start > t.s->start_offset(t.p)) {
      if (!t.s->replicated()) t.s->apply_truncate(t.p, t.start);
      else if (auto r = await([&](Replication::Done d) { repl->truncate_stream(t.name, t.p, t.start, std::move(d)); }); !r) return void(t.error = "not stored: " + r.error().message);
      part.cut = t.start;
    }
    for (bool full = false; full || part.pos < t.end;) {
      if (st.stop_requested() || yield) return;
      if (now_ms() > until) return void(t.more = true);
      auto ms = t.v->client->fetch(t.c->source, t.p, part.pos, link.batch, kFetchBytes, 0);
      if (!ms) return void(t.error = "source: " + ms.error().message);
      std::erase_if(*ms, [&](auto& m) { return m.offset < part.pos; });
      full = ms->size() >= link.batch;
      // Nothing between here and the end that this node of the source had before: it was
      // compacted away. The end itself stays the same, so that later offsets agree.
      auto to = ms->empty() ? t.end : ms->back().offset + 1;
      if (to <= part.pos) return;
      if (!store(to, std::move(*ms))) return;
    }
  }

  // ---------------------------------------------------------------- positions of the groups
  void copy_groups(const std::string& name, const Merged& m, const std::shared_ptr<Stream>& s, const std::vector<ViewPtr>& views) {
    if (!m.home) return;
    std::map<std::pair<std::string, std::uint32_t>, std::uint64_t> want;
    for (auto& g : m.home->groups) want[{g.group, g.partition}] = g.offset;
    if (!repl)  // one store for both kinds of groups here. The same name in both: the lower one skips nothing
      for (auto& v : views)
        for (auto it = v->kafka.lower_bound({m.home ? jsonu::str(m.home->config, "name") : name, {}, 0}); it != v->kafka.end() && it->first.stream == jsonu::str(m.home->config, "name"); ++it) {
          auto [at, added] = want.try_emplace({it->first.group, it->first.partition}, it->second);
          if (!added) at->second = std::min(at->second, it->second);
        }
    std::vector<std::shared_ptr<std::promise<void>>> sent;
    auto errors = std::make_shared<std::atomic<int>>(0);
    std::uint64_t changed = 0;
    for (auto& [k, at] : want) {
      auto& [group, p] = k;
      if (p >= s->partition_count()) continue;
      auto off = std::min(at, s->end_offset(p));  // never beyond what is here
      if (b.groups().committed(group, name, p) == off) continue;
      ++changed;
      if (!s->replicated()) {
        if (auto r = b.groups().commit(group, name, p, off); !r) ++*errors;
        continue;
      }
      auto pr = sent.emplace_back(std::make_shared<std::promise<void>>());
      repl->mirror_offset(link.name, group, name, p, off, [pr, errors](Result<void> r) {
        if (!r) ++*errors;
        pr->set_value();
      });
    }
    for (auto& p : sent)
      if (p->get_future().wait_for(15s) != std::future_status::ready) ++*errors;
    if (*errors) log::emit(log::Level::warn, "federation", "some positions of groups were not copied; tried again", {{"link", link.name}, {"stream", name}, {"count", std::to_string(errors->load())}});
    std::lock_guard lk(mu);
    positions += changed;
  }

  // Kafka clients of a cluster. By the node that leads the copy, which knows where it ends; the
  // positions go to the leader of their stream, and this node reads them from its own copy.
  void copy_kafka(const std::vector<std::pair<const std::string*, const Merged*>>& streams, const std::vector<ViewPtr>& views) {
    if (!repl || streams.empty()) return;
    auto store = b.stream(KafkaPositions::kStream);
    if (!store) return;
    std::vector<Message> ms;
    {
      std::lock_guard lk(kafka.mu);
      auto& have = kafka.refresh(store);
      for (auto& [name, m] : streams) {
        auto s = b.stream(*name);
        if (!s || !m->home || s->config().mirror != link.name) continue;
        auto source = jsonu::str(m->home->config, "name");
        auto put = [&](const std::string& group, std::uint32_t p, std::uint64_t at) {
          if (p >= s->partition_count()) return;
          KafkaPositions::Key k{*name, group, p};
          auto off = std::min(at, s->end_offset(p));
          if (auto it = have.find(k); it == have.end() || it->second != off) ms.push_back(KafkaPositions::record(k, off));
        };
        bool cluster = false;
        for (auto& v : views) {
          cluster |= v->cluster;
          for (auto it = v->kafka.lower_bound({source, {}, 0}); it != v->kafka.end() && it->first.stream == source; ++it) put(it->first.group, it->first.partition, it->second);
        }
        if (!cluster)  // a node of its own has one store for both kinds of groups
          for (auto& g : m->home->groups) put(g.group, g.partition, g.offset);
      }
    }
    for (std::size_t i = 0; i < ms.size(); i += 1000) {
      std::vector<Message> some(std::make_move_iterator(ms.begin() + static_cast<std::ptrdiff_t>(i)),
                                std::make_move_iterator(ms.begin() + static_cast<std::ptrdiff_t>(std::min(ms.size(), i + 1000))));
      auto n = some.size();
      auto r = await([&](Replication::Done d) {
        repl->publish_stream(KafkaPositions::kStream, std::move(some), 0u, [d](Result<std::vector<PublishAck>> a) { a ? d({}) : d(std::unexpected(a.error())); }, {}, true);
      });
      if (!r) {
        log::emit(log::Level::warn, "federation", "positions of Kafka groups were not copied; tried again", {{"link", link.name}, {"error", r.error().message}});
        return;
      }
      std::lock_guard lk(mu);
      positions += n;
    }
  }
};

// ------------------------------------------------------------------ public API
Mirror::Mirror(Broker& b, Replication* r, FederationLink link, SeenMap seen, std::function<void()> save)
    : impl_(std::make_unique<Impl>(b, r, std::move(link), std::move(seen), std::move(save))) {}
Mirror::~Mirror() { stop(); }

void Mirror::start() {
  impl_->thread = std::jthread([I = impl_.get()](std::stop_token st) { I->run(st); });
}

void Mirror::stop() {
  auto& I = *impl_;
  I.thread.request_stop();
  I.cv.notify_all();
  if (I.thread.joinable()) I.thread.join();
  {
    std::lock_guard lk(I.mu);
    for (auto& [_, n] : I.nodes) n->thread.request_stop();
  }
  I.cv.notify_all();
  // No node is added any more: each looks at its own stop request before it adds one.
  for (auto& [_, n] : I.nodes)
    if (n->thread.joinable()) n->thread.join();
}

Mirror::Hold::Hold(Mirror& m) : m_(m) {
  auto& I = *m_.impl_;
  std::unique_lock lk(I.mu);
  ++I.holds;
  I.yield = true;
  I.cv.wait(lk, [&] { return !I.busy; });
}
Mirror::Hold::~Hold() {
  auto& I = *m_.impl_;
  {
    std::lock_guard lk(I.mu);
    if (!--I.holds) I.yield = false;
  }
  I.cv.notify_all();
}

Mirror::SeenMap Mirror::seen() const {
  std::lock_guard lk(impl_->mu);
  SeenMap out;
  for (auto& [n, c] : impl_->copies)
    if (!c.elsewhere) out[n] = c.seen;
  return out;
}

json::object Mirror::status() const {
  auto& I = *impl_;
  auto now = now_ms();
  std::lock_guard lk(I.mu);
  json::object o;
  json::array nodes, streams;
  bool up = false;
  std::string error, node, region;
  for (auto& [a, n] : I.nodes) {
    up |= n->view != nullptr;
    if (n->view) node = n->view->node_id, region = n->view->region;
    else if (error.empty()) error = n->error;
    nodes.push_back(json::object{{"address", a}, {"connected", n->view != nullptr}, {"error", n->error}});
  }
  std::uint64_t lag = 0;
  std::int64_t worst = 0;
  bool never = false, bad = false;
  for (auto& [n, c] : I.copies) {
    json::object s{{"stream", n}, {"source", c.source}, {"state", c.state}, {"error", c.error}, {"copied", c.copied}};
    if (!c.settings_error.empty()) s["settings_error"] = c.settings_error;
    bad |= c.state == "refused" || c.state == "failed" || !c.settings_error.empty();
    if (c.state != "promoted" && c.state != "refused" && !c.elsewhere) {
      s["lag"] = c.seen.lag;
      s["seen_at_ms"] = c.seen.seen_at_ms;
      s["synced_at_ms"] = c.seen.synced_at_ms;
      lag += c.seen.lag;
      if (c.seen.synced_at_ms) {
        auto ms = std::max<std::int64_t>(0, now - c.seen.synced_at_ms);
        s["lag_ms"] = ms;
        worst = std::max(worst, ms);
      } else {
        s["lag_ms"] = nullptr;  // the first copy is not complete yet
        never = true;
      }
    }
    streams.push_back(std::move(s));
  }
  o["state"] = I.nodes.empty() ? "starting" : up ? (bad ? "degraded" : "running") : error.empty() ? "connecting" : "retrying";
  o["last_error"] = up ? "" : error;
  o["remote_node"] = node;
  o["remote_region"] = region;
  o["nodes"] = std::move(nodes);
  o["streams"] = std::move(streams);
  o["forwarded"] = I.copied;
  o["positions_copied"] = I.positions;
  o["reconnects"] = I.reconnects;
  o["last_forward_ms"] = I.last_copy_ms;
  o["lag"] = lag;
  if (never) o["lag_ms"] = nullptr;
  else o["lag_ms"] = worst;
  return o;
}

void Mirror::metrics_head(std::string& out) {
  out += "# TYPE rstratix_federation_lag_seconds gauge\n# TYPE rstratix_federation_stream_lag gauge\n"
         "# TYPE rstratix_federation_stream_lag_seconds gauge\n# TYPE rstratix_federation_stream_copying gauge\n";
}

void Mirror::metrics(std::string& out) const {
  auto st = status();
  auto& name = impl_->link.name;
  auto state = jsonu::str(st, "state");
  auto seconds = [](const json::value& v) { return v.is_null() ? std::string("+Inf") : std::format("{:.3f}", v.to_number<double>() / 1000); };
  out += std::format("rstratix_federation_up{{link=\"{}\"}} {}\n", name, state == "running" || state == "degraded" ? 1 : 0);
  out += std::format("rstratix_federation_forwarded_total{{link=\"{}\"}} {}\n", name, st["forwarded"].to_number<std::uint64_t>());
  out += std::format("rstratix_federation_reconnects_total{{link=\"{}\"}} {}\n", name, st["reconnects"].to_number<std::uint64_t>());
  out += std::format("rstratix_federation_lag{{link=\"{}\"}} {}\n", name, st["lag"].to_number<std::uint64_t>());
  out += std::format("rstratix_federation_lag_seconds{{link=\"{}\"}} {}\n", name, seconds(st["lag_ms"]));
  for (auto& x : st["streams"].as_array()) {
    auto& s = x.as_object();
    if (jsonu::str(s, "state") == "elsewhere") continue;
    auto labels = std::format("{{link=\"{}\",stream=\"{}\"}}", name, jsonu::str(s, "stream"));
    out += std::format("rstratix_federation_stream_copying{} {}\n", labels, jsonu::str(s, "state") == "copying" ? 1 : 0);
    if (!s.contains("lag")) continue;
    out += std::format("rstratix_federation_stream_lag{} {}\n", labels, s["lag"].to_number<std::uint64_t>());
    out += std::format("rstratix_federation_stream_lag_seconds{} {}\n", labels, seconds(s["lag_ms"]));
  }
}

}  // namespace rstratix
