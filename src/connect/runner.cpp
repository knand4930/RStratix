#include <algorithm>
#include <condition_variable>
#include <format>
#include <random>
#include <set>

#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/connect/connector.hpp"

namespace rstratix::connect {

namespace json = boost::json;
using namespace std::chrono_literals;

namespace {
struct Stopped {};  // leaves the consumer loop: the message at hand is not done
}  // namespace

Result<ConnectorConfig> ConnectorConfig::from_json(const json::object& o) {
  static const std::set<std::string_view> known{"name", "type", "stream", "settings", "key", "batch", "group", "tasks", "dead_letter_stream", "retry_min_ms", "retry_max_ms",
                                                "inputs", "state_stream", "time_field", "grace_ms", "max_state_bytes"};
  for (auto& kv : o)
    if (!known.contains(kv.key())) return err(Errc::invalid_argument, "connector: unknown setting " + std::string(kv.key()));
  ConnectorConfig c;
  c.name = jsonu::str(o, "name");
  c.type = jsonu::str(o, "type");
  c.stream = jsonu::str(o, "stream");
  auto bad = [&](const std::string& why) { return err(Errc::invalid_argument, std::format("connector {}: {}", c.name, why)); };
  // The name becomes part of message ids.
  if (c.name.empty() || c.name.size() > 100 || c.name.find_first_of(": \t\r\n") != std::string::npos) return bad("a name without spaces and colons is needed");
  if (c.stream.empty()) return bad("stream is needed");
  if (!c.type.starts_with("source:") && !c.type.starts_with("sink:") && !c.type.starts_with("process:"))
    return bad("type must be source:<kind>, sink:<kind> or process:<kind>");
  if (auto* s = o.if_contains("settings")) {
    if (!s->is_object()) return bad("settings must be an object");
    c.settings = s->as_object();
  }
  c.key = jsonu::str(o, "key", c.name);
  c.batch = std::clamp<std::size_t>(jsonu::num<std::size_t>(o, "batch", 500), 1, 10'000);
  c.group = jsonu::str(o, "group", "connect-" + c.name);
  c.tasks = std::clamp<std::uint32_t>(jsonu::num<std::uint32_t>(o, "tasks", 1), 1, 64);
  c.dead_letter_stream = jsonu::str(o, "dead_letter_stream");
  c.retry_min = std::chrono::milliseconds(std::max<std::int64_t>(1, jsonu::num<std::int64_t>(o, "retry_min_ms", 100)));
  c.retry_max = std::max(c.retry_min, std::chrono::milliseconds(jsonu::num<std::int64_t>(o, "retry_max_ms", 30'000)));
  if (c.processor()) {
    auto& p = c.process;
    p.name = c.name;
    p.kind = c.kind();
    p.settings = c.settings;
    p.output = c.stream;
    p.batch = c.batch;
    p.inputs = jsonu::strs(o, "inputs");
    if (p.inputs.empty()) return bad("inputs is needed");
    p.state_stream = jsonu::str(o, "state_stream", c.stream + "-state-" + c.name);
    for (auto& s : p.inputs)
      if (s == p.output || s == p.state_stream) return bad("an input is also the output");
    if (p.state_stream == p.output) return bad("the state needs a stream of its own");
    p.time_field = jsonu::str(o, "time_field");
    p.grace_ms = jsonu::num<std::int64_t>(o, "grace_ms", 0);
    if (p.grace_ms < 0 || p.grace_ms > 1'000'000'000'000) return bad("grace_ms is out of range");
    p.max_state_bytes = jsonu::num<std::size_t>(o, "max_state_bytes", p.max_state_bytes);
  }
  return c;
}

void Runner::check(const std::vector<ConnectorConfig>& connectors) {
  register_builtin_connectors();
  register_builtin_stateful_processors();
  std::set<std::string> names;
  for (auto& c : connectors) {
    if (!names.insert(c.name).second) throw std::runtime_error("two connectors are called " + c.name);
    // Settings are checked now, not when the first record comes.
    if (c.processor()) {
      auto p = ProcessorKinds::instance().create(c.kind(), c.settings);
      if (!p) throw std::runtime_error(std::format("connector {}: unknown type {}", c.name, c.type));
      if (p->inputs() != c.process.inputs.size()) throw std::runtime_error(std::format("connector {}: {} needs {} input(s)", c.name, c.type, p->inputs()));
    } else if (c.source() ? !Sources::instance().create(c.kind(), c.settings) : !Sinks::instance().create(c.kind(), c.settings))
      throw std::runtime_error(std::format("connector {}: unknown type {}", c.name, c.type));
  }
}

Runner::Runner(client::ClusterOptions brokers, std::vector<ConnectorConfig> connectors) : brokers_(std::move(brokers)) {
  check(connectors);
  for (auto& c : connectors) {
    tasks_.push_back(std::make_unique<Task>());
    tasks_.back()->cfg = std::move(c);
  }
  for (auto& t : tasks_)
    for (std::uint32_t i = 0; i < (t->cfg.source() ? 1 : t->cfg.tasks); ++i)
      t->threads.emplace_back([this, i, p = t.get()](std::stop_token st) { supervise(*p, i, st); });
}
Runner::~Runner() { stop(); }
void Runner::stop() {
  for (auto& t : tasks_)
    for (auto& th : t->threads) th.request_stop();
  for (auto& t : tasks_) t->threads.clear();
}

bool Runner::pause(std::chrono::milliseconds d, std::stop_token st) {
  std::mutex m;
  std::condition_variable_any cv;
  std::unique_lock lk(m);
  cv.wait_for(lk, st, d, [] { return false; });
  return !st.stop_requested();
}

void Runner::supervise(Task& t, std::uint32_t number, std::stop_token st) {
  auto wait = t.cfg.retry_min;
  while (!st.stop_requested()) {
    auto began = std::chrono::steady_clock::now();
    Result<void> r;
    try {
      auto c = client::ClusterClient::connect(brokers_);
      if (!c) r = std::unexpected(c.error());
      else if (t.cfg.processor()) r = run_processor(t, number, **c, st);
      else r = t.cfg.source() ? run_source(t, **c, st) : run_sink(t, **c, st);
    } catch (const Stopped&) {
      return;
    } catch (const std::exception& e) {
      r = err(Errc::internal, e.what());
    }
    if (st.stop_requested()) return;
    if (r) r = err(Errc::unavailable, "connection closed");
    {
      std::lock_guard lk(t.mu);
      t.error = r.error().message;
    }
    log::emit(log::Level::error, "connect", "connector failed, it will be started again", {{"connector", t.cfg.name}, {"error", r.error().message}});
    if (std::chrono::steady_clock::now() - began > 1min) wait = t.cfg.retry_min;
    if (!pause(wait, st)) return;
    wait = std::min(t.cfg.retry_max, wait * 2);
  }
}

Result<void> Runner::run_source(Task& t, client::ClusterClient& c, std::stop_token st) {
  auto& cfg = t.cfg;
  auto producer = "connect-" + cfg.name;
  auto info = c.admin({{"op", "stream.info"}, {"name", cfg.stream}});
  if (!info) return std::unexpected(info.error());
  auto& io = info->as_object();
  auto& sc = io.contains("config") ? io.at("config").as_object() : io;
  if (!jsonu::boolean(sc, "producer_sequences", false))
    return err(Errc::invalid_argument, "stream " + cfg.stream + " needs producer_sequences = true: it records how far the source got");
  // Where the stream says this source is.
  auto have = c.admin({{"op", "stream.producers"}, {"name", cfg.stream}, {"producer", producer}});
  if (!have) return std::unexpected(have.error());
  std::uint64_t at = 0;
  for (auto& p : have->as_object().at("producers").as_array())
    at = std::max(at, jsonu::num<std::uint64_t>(p.as_object(), "sequence"));
  bool keyed = jsonu::num<std::uint32_t>(sc, "partitions", 1) > 1;
  auto src = Sources::instance().create(cfg.kind(), cfg.settings);
  if (auto o = src->open(at); !o) return o;
  t.position = at;
  auto ok = [&] {
    std::lock_guard lk(t.mu);
    t.error.clear();
  };
  ok();
  while (!st.stop_requested()) {
    auto rs = src->read(cfg.batch);
    if (!rs) return std::unexpected(rs.error());
    if (rs->empty()) {
      if (!pause(200ms, st)) break;
      continue;
    }
    std::vector<Message> ms;
    for (auto& r : *rs) {
      if (r.position <= at) return err(Errc::internal, "the source repeats positions");
      at = r.position;
      r.message.msg_id = std::format("{}:{}", producer, r.position);
      if (r.message.subject.empty()) r.message.subject = cfg.stream;
      if (keyed) r.message.key = cfg.key;
      ms.push_back(std::move(r.message));
    }
    // One batch at a time, into one partition: a later record is never stored without the
    // earlier ones, because its position says that everything before it is there.
    auto n = ms.size();
    if (auto sent = c.publish_batch(cfg.stream, std::move(ms)); !sent) return std::unexpected(sent.error());
    t.records += n;
    t.position = at;
  }
  return {};
}

Result<void> Runner::run_sink(Task& t, client::ClusterClient& c, std::stop_token st) {
  auto& cfg = t.cfg;
  auto sink = Sinks::instance().create(cfg.kind(), cfg.settings);
  client::GroupConsumerOptions o;
  o.group = cfg.group;
  o.streams = {cfg.stream};
  o.max_batch = cfg.batch;
  o.max_handler_ms = 0;  // while the receiver is away the message stays with this member
  std::mt19937 rng{std::random_device{}()};
  std::optional<Error> fatal;
  auto r = c.run_group_consumer(o, [&](const Message& m, std::uint32_t p) {
    auto id = std::format("{}/{}/{}", cfg.stream, p, m.offset);
    for (auto wait = cfg.retry_min;; wait = std::min(cfg.retry_max, wait * 2)) {
      if (st.stop_requested()) throw Stopped{};
      auto d = sink->deliver(m, id);
      if (d.what == Delivered::What::done) break;
      if (d.what == Delivered::What::refused) {
        if (cfg.dead_letter_stream.empty())
          throw std::runtime_error(std::format("message {} was refused ({}) and there is no dead_letter_stream", id, d.why));
        Message dead = m;
        dead.subject = cfg.dead_letter_stream;
        dead.msg_id = "dead-" + cfg.name + "-" + id;
        dead.headers.emplace_back("x-connect-source", id);
        dead.headers.emplace_back("x-connect-error", d.why);
        if (auto s = c.publish_stream(cfg.dead_letter_stream, std::move(dead)); !s)
          throw std::runtime_error("the dead letter stream does not take messages: " + s.error().message);
        ++t.refused;
        break;
      }
      ++t.retries;
      {
        std::lock_guard lk(t.mu);
        t.error = d.why;
      }
      // Not in step with other tasks that wait for the same receiver.
      auto ms = wait.count() / 2 + static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(wait.count() / 2 + 1));
      if (!pause(std::chrono::milliseconds(ms), st)) throw Stopped{};
    }
    ++t.records;
    t.position = m.offset + 1;
    std::lock_guard lk(t.mu);
    t.error.clear();
    return true;
  }, st);
  return r;
}

Result<void> Runner::run_processor(Task& t, std::uint32_t number, client::ClusterClient& c, std::stop_token st) {
  auto partitions = prepare(t.cfg.process, c);
  if (!partitions) return std::unexpected(partitions.error());
  struct Part {
    std::unique_ptr<Worker> w;
    std::uint64_t consumed = 0, late = 0, skipped = 0, bytes = 0;  // as counted in the status
  };
  std::vector<Part> parts;
  // The status shows the sum over all partitions.
  auto count = [&](Part& p) {
    auto add = [](std::atomic<std::uint64_t>& sum, std::uint64_t& had, std::uint64_t now) {
      sum += now - had;  // may go down: the difference wraps, and the sum with it
      had = now;
    };
    add(t.records, p.consumed, p.w->consumed());
    add(t.late, p.late, p.w->late());
    add(t.skipped, p.skipped, p.w->skipped());
    add(t.state_bytes, p.bytes, p.w->state_bytes());
  };
  struct Forget {  // what this run added, except the messages processed
    Task& t;
    std::vector<Part>& parts;
    ~Forget() {
      for (auto& p : parts) {
        t.late -= p.late;
        t.skipped -= p.skipped;
        t.state_bytes -= p.bytes;
      }
    }
  } forget{t, parts};
  for (auto p = number; p < *partitions; p += t.cfg.tasks) {
    if (st.stop_requested()) return {};
    auto& part = parts.emplace_back();
    part.w = std::make_unique<Worker>(t.cfg.process, c, p);
    if (auto r = part.w->load(); !r) return r;
    count(part);
  }
  if (parts.empty()) {  // more tasks than partitions
    while (pause(1s, st)) {}
    return {};
  }
  {
    std::lock_guard lk(t.mu);
    t.error.clear();
  }
  while (!st.stop_requested()) {
    bool any = false;
    for (auto& p : parts) {
      if (st.stop_requested()) break;
      auto r = p.w->step();
      if (!r) return std::unexpected(r.error());
      any |= *r;
      count(p);
    }
    if (!any && !pause(100ms, st)) break;
  }
  return {};
}

json::array Runner::status() const {
  json::array a;
  for (auto& t : tasks_) {
    std::lock_guard lk(t->mu);
    json::object o{{"name", t->cfg.name}, {"type", t->cfg.type}, {"stream", t->cfg.stream}, {"state", t->error.empty() ? "running" : "failing"},
                   {"records", t->records.load()}, {"error", t->error}};
    if (t->cfg.processor()) {
      o["late"] = t->late.load();
      o["skipped"] = t->skipped.load();
      o["state_bytes"] = t->state_bytes.load();
    } else {
      o["retries"] = t->retries.load();
      o["refused"] = t->refused.load();
      o["position"] = t->position.load();
    }
    a.push_back(std::move(o));
  }
  return a;
}

}  // namespace rstratix::connect
