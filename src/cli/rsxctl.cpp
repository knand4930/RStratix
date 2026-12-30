// rsxctl — command-line client and administration tool for RStratix.
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <map>
#include <set>
#include <thread>

#include "rstratix/auth/auth.hpp"
#include "rstratix/client/client.hpp"
#include "rstratix/client/cluster_client.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/config.hpp"
#include "rstratix/common/json_util.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {

std::atomic<bool> g_stop{false};

struct Args {
  std::vector<std::string> pos;
  std::multimap<std::string, std::string> flags;
  bool has(const std::string& k) const { return flags.contains(k); }
  std::string get(const std::string& k, std::string def = {}) const {
    auto it = flags.find(k);
    return it == flags.end() ? def : it->second;
  }
  long long num(const std::string& k, long long def) const {
    auto v = get(k);
    return v.empty() ? def : std::stoll(v);
  }
  std::vector<std::string> all(const std::string& k) const {
    std::vector<std::string> v;
    auto [b, e] = flags.equal_range(k);
    for (auto it = b; it != e; ++it) v.push_back(it->second);
    return v;
  }
};

const std::set<std::string> kBoolFlags = {"tls", "quic", "producer-sequences", "insecure", "compact", "follow", "no-ack", "nack", "durable", "transient",
                                          "lazy", "auto-delete", "exclusive", "internal", "multiple", "help", "raw",
                                          "deny-purge", "sealed", "all"};

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    if (s.starts_with("--")) {
      auto eq = s.find('=');
      auto k = s.substr(2, eq == std::string::npos ? std::string::npos : eq - 2);
      if (eq != std::string::npos) a.flags.emplace(k, s.substr(eq + 1));
      else if (kBoolFlags.contains(k) || i + 1 >= argc) a.flags.emplace(k, "true");
      else a.flags.emplace(k, argv[++i]);
    } else {
      a.pos.push_back(s);
    }
  }
  return a;
}

[[noreturn]] void die(const std::string& m, int code = 1) {
  std::cerr << "rsxctl: " << m << "\n";
  std::exit(code);
}

template <class T>
T must(Result<T> r) {
  if (!r) die(std::string(errc_name(r.error().code)) + ": " + r.error().message);
  if constexpr (!std::is_void_v<T>) return std::move(*r);
}

void pretty(const json::value& v, std::ostream& os, int indent = 0) {
  auto pad = std::string(indent, ' ');
  if (v.is_object()) {
    auto& o = v.as_object();
    if (o.empty()) return void(os << "{}");
    os << "{\n";
    std::size_t i = 0;
    for (auto& [k, x] : o) {
      os << pad << "  " << json::serialize(json::value(k)) << ": ";
      pretty(x, os, indent + 2);
      os << (++i < o.size() ? ",\n" : "\n");
    }
    os << pad << "}";
  } else if (v.is_array()) {
    auto& a = v.as_array();
    if (a.empty()) return void(os << "[]");
    os << "[\n";
    for (std::size_t i = 0; i < a.size(); ++i) {
      os << pad << "  ";
      pretty(a[i], os, indent + 2);
      os << (i + 1 < a.size() ? ",\n" : "\n");
    }
    os << pad << "]";
  } else {
    os << json::serialize(v);
  }
}
void print(const json::value& v) {
  pretty(v, std::cout);
  std::cout << "\n";
}

Headers headers_from(const Args& a) {
  Headers h;
  for (auto& kv : a.all("header")) {
    auto eq = kv.find('=');
    if (eq == std::string::npos) die("--header expects name=value");
    h.emplace_back(kv.substr(0, eq), kv.substr(eq + 1));
  }
  return h;
}

Message message_from(const Args& a, std::string subject, std::string data) {
  Message m;
  m.subject = std::move(subject);
  m.payload = std::move(data);
  m.key = a.get("key");
  m.msg_id = a.get("msg-id");
  m.reply_to = a.get("reply-to");
  m.headers = headers_from(a);
  m.priority = static_cast<std::uint8_t>(a.num("priority", 0));
  if (auto d = a.num("delay-ms", 0)) m.deliver_at_ms = now_ms() + d;
  if (auto t = a.num("ttl-ms", 0)) m.expires_at_ms = now_ms() + t;
  return m;
}

void print_msg(const Message& m, const std::string& prefix = {}) {
  std::cout << prefix << "[" << m.subject << "]";
  if (m.offset) std::cout << " #" << m.offset;
  if (!m.key.empty()) std::cout << " key=" << m.key;
  for (auto& [k, v] : m.headers) std::cout << " " << k << "=" << v;
  std::cout << "\n" << m.payload << "\n";
  std::cout.flush();
}

json::object parse_json_flag(const Args& a) {
  auto s = a.get("json");
  if (s.empty()) return {};
  boost::system::error_code ec;
  auto v = json::parse(s, ec);
  if (ec || !v.is_object()) die("--json must be a JSON object");
  return v.as_object();
}

client::Options client_options(const Args& a) {
  client::Options o;
  auto server = a.get("server", std::getenv("RSTRATIX_SERVER") ? std::getenv("RSTRATIX_SERVER") : "127.0.0.1:7420");
  auto colon = server.rfind(':');
  o.host = server.substr(0, colon);
  if (colon != std::string::npos) o.port = static_cast<std::uint16_t>(std::stoi(server.substr(colon + 1)));
  auto env = [](const char* k) { auto* v = std::getenv(k); return v ? std::string(v) : std::string(); };
  o.user = a.get("user", env("RSTRATIX_USER"));
  o.password = a.get("password", env("RSTRATIX_PASSWORD"));
  o.token = a.get("token", env("RSTRATIX_TOKEN"));
  o.client_id = a.get("client-id", "rsxctl");
  o.tls = a.has("tls");
  o.quic = a.has("quic");
  o.tls_ca = a.get("tls-ca");
  o.tls_cert = a.get("tls-cert");
  o.tls_key = a.get("tls-key");
  o.tls_verify = !a.has("insecure");
  return o;
}

std::unique_ptr<client::Client> connect(const Args& a) {
  return must(client::Client::connect(client_options(a)));
}

void usage() {
  std::cout << R"(rsxctl - RStratix command-line client

Global flags: --server host:port (env RSTRATIX_SERVER)  --user/--password/--token
              --tls --tls-ca FILE --tls-cert FILE --tls-key FILE --insecure
              --quic (server = host:quic_port; takes the --tls-* files)

Messaging
  pub <subject> <data> [--key K --header k=v --msg-id ID --count N]
  sub <subject> [--group G --count N]
  req <subject> <data> [--timeout-ms 5000]
  reply <subject> <response>                    serve requests (echo-style responder)

Streams (Kafka / Redpanda / Pulsar / JetStream style logs)
  stream create <name> [--subjects a.>,b] [--partitions N] [--storage file|memory]
                [--retention-ms MS] [--retention-bytes B] [--max-msgs N] [--retention limits|interest]
                [--compact] [--compression off|lz4] [--dedup-window-ms MS] [--partitioner hash|round_robin|random|header]
                [--replicas N (2 up to the number of nodes)] [--producer-sequences]
                [--json '{...full config...}']
  stream update <name> --json '{...}'      stream ls | info <name> | rm <name> | purge <name>
  stream pub <name> <data> [--key K --partition P --msg-id ID --count N]
  stream read <name> [--partition P] [--from earliest|latest|OFFSET] [--since-ms TS] [--count N] [--follow]

Queues (RabbitMQ / task queue style)
  queue create <name> [--transient] [--lazy] [--dlq Q] [--max-deliveries N] [--ack-wait-ms MS]
               [--max-priority P] [--ttl-ms MS] [--max-length N] [--overflow drop_head|reject_publish|reject_publish_dlx]
               [--backoff fixed|linear|exponential|schedule] [--dispatch round_robin|least_loaded|key_shared|single_active]
               [--subjects a.>] [--expires-ms MS] [--auto-delete] [--json '{...}']
  queue update <name> [the options of create]   (what is not named keeps its value)
  queue ls | info <name> | rm <name> | purge <name>
  queue pub <name> <data> [--priority P --delay-ms MS --ttl-ms MS --msg-id ID --count N]
  queue consume <name> [--prefetch N --count N --nack --no-ack]
  queue get <name> [--count N]

Exchanges
  exchange declare <name> <direct|topic|fanout|headers|consistent_hash> [--alternate X] [--internal]
                           [--shared]       the same on every node of the cluster
  exchange ls | rm <name>
  exchange bind|unbind <exchange> <queue|stream|exchange>:<dest> [--key K] [--arg k=v] [--match all|any]
  exchange pub <exchange> <routing-key> <data> [--header k=v]

Consumer groups
  group ls | describe <g> | rm <g>
  group reset <g> <stream> <partition> --to earliest|latest|OFFSET
  group consume <g> <stream[,stream]> [--assignor range|round_robin|sticky|failover] [--count N]

Pipelines (stream processing / mirroring)
  pipeline create --json '{"name":..,"source_stream":..,"steps":[..],"output_stream"|"output_subject":..}'
  pipeline ls | rm <name>

Administration
  overview | verify | whoami | strategies | config get | config set <key> <value>
  definitions [info]                         whether the cluster shares its tenants and schemas
  definitions share [--force]                share them from now on; refused while nodes have different ones
                                             (--force: the ones of the node that leads the metadata)
  replicas [list]                            replicas of the cluster and a change in progress
  replicas add ID --raft H:P --client H:P    add a node started with replication_join=true
  replicas remove ID                         take a replica (dead or alive) out of the cluster
  replicas place queue|stream NAME --replicas N | --nodes 1,2,4 | --all
                                             which nodes hold a copy; the data moves while in use
  replicas rebalance                         share the leaderships of queues and streams between the nodes
  federation [status]                        links to other clusters and how far they are behind
  federation create --json '{...}' | rm <name>
  federation promote <stream> | --all | --link NAME
                                             end the copying and open the copies for writing
  admin '<json request>'                    raw management call
  hash-password <secret>                     produce a hash for the auth file (offline)
)";
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, [](int) { g_stop = true; });
  if (argc == 2 && (std::string_view(argv[1]) == "--version" || std::string_view(argv[1]) == "-V")) {
    std::cout << "rsxctl " << RSTRATIX_VERSION << "\n";
    return 0;
  }
  auto a = parse(argc, argv);
  if (a.pos.empty() || a.has("help")) return usage(), a.pos.empty() ? 1 : 0;
  auto cmd = a.pos[0];
  auto P = [&](std::size_t i, const char* what) -> std::string {
    if (a.pos.size() <= i) die(std::string("missing argument: ") + what);
    return a.pos[i];
  };

  if (cmd == "hash-password") {
    std::cout << auth::hash_password(P(1, "secret")) << "\n";
    return 0;
  }

  auto c = connect(a);
  auto count = a.num("count", 0);

  if (cmd == "pub") {
    auto n = std::max<long long>(1, count);
    for (long long i = 0; i < n; ++i) {
      auto r = must(c->publish(message_from(a, P(1, "subject"), P(2, "data"))));
      if (n == 1) {
        std::cout << "published: " << r.subscribers << " subscriber(s)";
        for (auto& s : r.streams) std::cout << ", stream " << s.stream << "/" << s.partition << "@" << s.offset << (s.duplicate ? " (duplicate)" : "");
        for (auto& [q, seq] : r.queued) std::cout << ", queue " << q << "#" << seq;
        std::cout << "\n";
      }
    }
    if (n > 1) std::cout << "published " << n << " messages\n";
    return 0;
  }
  if (cmd == "sub") {
    std::atomic<long long> got{0};
    must(c->subscribe(P(1, "subject"), [&](Message m) { print_msg(m), ++got; }, a.get("group")));
    std::cerr << "listening on " << a.pos[1] << " (Ctrl-C to stop)\n";
    while (!g_stop && c->connected() && (!count || got < count)) std::this_thread::sleep_for(std::chrono::milliseconds(50));
    return 0;
  }
  if (cmd == "req") {
    auto r = must(c->request(P(1, "subject"), P(2, "data"), std::chrono::milliseconds(a.num("timeout-ms", 5000)), headers_from(a)));
    print_msg(r);
    return 0;
  }
  if (cmd == "reply") {
    auto response = P(2, "response");
    auto* cp = c.get();
    must(c->subscribe(P(1, "subject"), [cp, response](Message m) {
      if (m.reply_to.empty()) return;
      Message r;
      r.subject = m.reply_to;
      r.payload = response;
      (void)cp->publish_async(std::move(r));
    }, a.get("group")));
    std::cerr << "replying on " << a.pos[1] << " (Ctrl-C to stop)\n";
    while (!g_stop && c->connected()) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    return 0;
  }

  if (cmd == "stream") {
    auto sub = P(1, "stream command");
    if (sub == "ls") return print(must(c->admin({{"op", "stream.list"}}))), 0;
    if (sub == "info") return print(must(c->admin({{"op", "stream.info"}, {"name", P(2, "name")}}))), 0;
    if (sub == "rm") return print(must(c->admin({{"op", "stream.delete"}, {"name", P(2, "name")}}))), 0;
    if (sub == "purge") return print(must(c->admin({{"op", "stream.purge"}, {"name", P(2, "name")}}))), 0;
    if (sub == "create" || sub == "update") {
      auto cfg = parse_json_flag(a);
      cfg["name"] = P(2, "name");
      if (a.has("subjects")) cfg["subjects"] = jsonu::to_array(split(a.get("subjects"), ','));
      if (a.has("partitions")) cfg["partitions"] = a.num("partitions", 1);
      if (a.has("storage")) cfg["storage"] = a.get("storage");
      if (a.has("retention-ms")) cfg["retention_ms"] = a.num("retention-ms", 0);
      if (a.has("retention-bytes")) cfg["retention_bytes"] = a.num("retention-bytes", 0);
      if (a.has("max-msgs")) cfg["max_msgs"] = a.num("max-msgs", 0);
      if (a.has("retention")) cfg["retention"] = a.get("retention");
      if (a.has("compact")) cfg["compact"] = true;
      if (a.has("compression")) cfg["compression"] = a.get("compression");
      if (a.has("deny-purge")) cfg["deny_purge"] = true;
      if (a.has("sealed")) cfg["sealed"] = true;
      if (a.has("replicas")) cfg["replicas"] = a.num("replicas", 1);
      if (a.has("producer-sequences")) cfg["producer_sequences"] = true;
      if (a.has("dedup-window-ms")) cfg["dedup_window_ms"] = a.num("dedup-window-ms", 0);
      if (a.has("partitioner")) cfg["partitioner"] = a.get("partitioner");
      if (sub == "update" && !a.has("json")) {  // merge onto current config
        auto cur = must(c->admin({{"op", "stream.info"}, {"name", a.pos[2]}}));
        auto base = cur.as_object()["config"].as_object();
        for (auto& [k, v] : cfg) base[k] = v;
        cfg = base;
      }
      return print(must(c->admin({{"op", "stream." + sub}, {"config", cfg}}))), 0;
    }
    if (sub == "pub") {
      auto name = P(2, "name");
      std::optional<std::uint32_t> part;
      if (a.has("partition")) part = static_cast<std::uint32_t>(a.num("partition", 0));
      auto n = std::max<long long>(1, count);
      for (long long i = 0; i < n; ++i) {
        auto r = must(c->publish_stream(name, message_from(a, name, P(3, "data")), part));
        if (n == 1)
          for (auto& s : r.streams) std::cout << "stored at " << s.stream << "/" << s.partition << "@" << s.offset << (s.duplicate ? " (duplicate)" : "") << "\n";
      }
      if (n > 1) std::cout << "published " << n << " messages\n";
      return 0;
    }
    if (sub == "read") {
      auto name = P(2, "name");
      auto part = static_cast<std::uint32_t>(a.num("partition", 0));
      auto from = a.get("from", "earliest");
      std::uint64_t off;
      if (a.has("since-ms")) off = must(c->offsets(name, part, a.num("since-ms", 0))).at;
      else if (from == "earliest") off = must(c->offsets(name, part, -1)).at;
      else if (from == "latest") off = must(c->offsets(name, part, -2)).at;
      else off = std::stoull(from);
      long long shown = 0;
      bool follow = a.has("follow");
      while (!g_stop) {
        auto msgs = must(c->fetch(name, part, off, 500, 4 << 20, follow ? 1000 : 0));
        for (auto& m : msgs) {
          print_msg(m, std::to_string(part) + "@" + std::to_string(m.offset) + " ");
          off = m.offset + 1;
          if (count && ++shown >= count) return 0;
        }
        if (msgs.empty() && !follow) break;
      }
      return 0;
    }
  }

  if (cmd == "queue") {
    auto sub = P(1, "queue command");
    if (sub == "ls") return print(must(c->admin({{"op", "queue.list"}}))), 0;
    if (sub == "info") return print(must(c->admin({{"op", "queue.info"}, {"name", P(2, "name")}}))), 0;
    if (sub == "rm") return print(must(c->admin({{"op", "queue.delete"}, {"name", P(2, "name")}}))), 0;
    if (sub == "purge") return print(must(c->admin({{"op", "queue.purge"}, {"name", P(2, "name")}}))), 0;
    if (sub == "create" || sub == "update") {
      auto cfg = parse_json_flag(a);
      cfg["name"] = P(2, "name");
      if (a.has("transient")) cfg["durable"] = false;
      if (a.has("lazy")) cfg["lazy"] = true;
      if (a.has("auto-delete")) cfg["auto_delete"] = true;
      if (a.has("dlq")) cfg["dead_letter_queue"] = a.get("dlq");
      if (a.has("dlx")) cfg["dead_letter_exchange"] = a.get("dlx");
      if (a.has("dlx-routing-key")) cfg["dead_letter_routing_key"] = a.get("dlx-routing-key");
      if (a.has("max-deliveries")) cfg["max_deliveries"] = a.num("max-deliveries", 0);
      if (a.has("ack-wait-ms")) cfg["ack_wait_ms"] = a.num("ack-wait-ms", 30000);
      if (a.has("max-priority")) cfg["max_priority"] = a.num("max-priority", 0);
      if (a.has("ttl-ms")) cfg["message_ttl_ms"] = a.num("ttl-ms", 0);
      if (a.has("expires-ms")) cfg["expires_ms"] = a.num("expires-ms", 0);
      if (a.has("max-length")) cfg["max_length"] = a.num("max-length", 0);
      if (a.has("max-length-bytes")) cfg["max_length_bytes"] = a.num("max-length-bytes", 0);
      if (a.has("overflow")) cfg["overflow"] = a.get("overflow");
      if (a.has("backoff")) cfg["backoff"] = a.get("backoff");
      if (a.has("dispatch")) cfg["dispatch"] = a.get("dispatch");
      if (a.has("subjects")) cfg["subjects"] = jsonu::to_array(split(a.get("subjects"), ','));
      if (a.has("dedup-window-ms")) cfg["dedup_window_ms"] = a.num("dedup-window-ms", 0);
      if (sub == "update") {  // what is not named keeps its value
        auto cur = must(c->admin({{"op", "queue.info"}, {"name", a.pos[2]}}));
        auto base = cur.as_object()["config"].as_object();
        for (auto& [k, v] : cfg) base[k] = v;
        cfg = base;
      }
      return print(must(c->admin({{"op", "queue." + sub}, {"config", cfg}}))), 0;
    }
    if (sub == "pub") {
      auto name = P(2, "name");
      auto n = std::max<long long>(1, count);
      for (long long i = 0; i < n; ++i) {
        auto seq = must(c->publish_queue(name, message_from(a, name, P(3, "data"))));
        if (n == 1) std::cout << "queued as #" << seq << "\n";
      }
      if (n > 1) std::cout << "queued " << n << " messages\n";
      return 0;
    }
    if (sub == "get") {
      auto name = P(2, "name");
      for (auto& d : must(c->get(name, static_cast<std::uint32_t>(std::max<long long>(1, count))))) {
        print_msg(d.msg, "tag=" + std::to_string(d.tag) + " deliveries=" + std::to_string(d.delivery_count) + " ");
        if (!a.has("no-ack")) must(c->ack(name, d.tag, false, true));
      }
      return 0;
    }
    if (sub == "consume") {
      auto name = P(2, "name");
      std::atomic<long long> got{0};
      auto* cp = c.get();
      bool nack = a.has("nack"), noack = a.has("no-ack");
      if (count > 0) {  // fetched, not pushed: a consumer would take and settle more than it was asked for
        auto batch = std::max<long long>(1, a.num("prefetch", 10));
        while (!g_stop && c->connected() && got < count) {
          auto ds = must(c->get(name, static_cast<std::uint32_t>(std::min(batch, count - got))));
          for (auto& d : ds) {
            print_msg(d.msg, "tag=" + std::to_string(d.tag) + (d.redelivered ? " (redelivered)" : "") + " ");
            if (nack) must(c->nack(name, d.tag, true));
            else if (!noack) must(c->ack(name, d.tag, false, true));
            ++got;
          }
          if (ds.empty()) std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return 0;
      }
      must(c->consume(name, static_cast<std::uint32_t>(a.num("prefetch", 10)), [&, cp, name](client::Delivery d) {
        print_msg(d.msg, "tag=" + std::to_string(d.tag) + (d.redelivered ? " (redelivered)" : "") + " ");
        if (nack) (void)cp->nack(name, d.tag, true);
        else if (!noack) (void)cp->ack(name, d.tag);
        ++got;
      }));
      std::cerr << "consuming " << name << " (Ctrl-C to stop)\n";
      while (!g_stop && c->connected()) std::this_thread::sleep_for(std::chrono::milliseconds(50));
      return 0;
    }
  }

  // a change of what the cluster shares goes to the replica that leads the metadata
  auto change = [&](const json::object& req) {
    client::ClusterOptions co;
    co.client = client_options(a);
    co.endpoints = {a.get("server", std::getenv("RSTRATIX_SERVER") ? std::getenv("RSTRATIX_SERVER") : "127.0.0.1:7420")};
    print(must(must(client::ClusterClient::connect(co))->admin(req)));
    return 0;
  };
  if (cmd == "federation") {
    auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("status");
    if (sub == "status" || sub == "ls") return print(must(c->admin({{"op", "federation.status"}}))), 0;
    if (sub == "create") {
      auto cfg = parse_json_flag(a);
      if (cfg.empty()) die("usage: rsxctl federation create --json '{\"name\":...,\"mode\":\"mirror\",\"host\":...,\"source\":\"*\"}'");
      return change({{"op", "federation.create"}, {"config", cfg}});
    }
    if (sub == "rm") return change({{"op", "federation.delete"}, {"name", P(2, "name")}});
    if (sub == "promote") {
      json::object req{{"op", "federation.promote"}};
      if (a.pos.size() > 2) req["stream"] = a.pos[2];
      else if (a.has("link")) req["link"] = a.get("link");
      else if (a.has("all")) req["all"] = true;
      else die("usage: rsxctl federation promote <stream> | --all | --link NAME");
      client::ClusterOptions co;
      co.client = client_options(a);
      co.client.request_timeout = std::chrono::minutes(5);  // many streams, and leaders that may be changing
      co.retry_timeout = std::chrono::minutes(5);
      co.retry_ambiguous = true;  // promoted streams stay as they are when it is asked again
      co.endpoints = {a.get("server", std::getenv("RSTRATIX_SERVER") ? std::getenv("RSTRATIX_SERVER") : "127.0.0.1:7420")};
      auto r = must(must(client::ClusterClient::connect(co))->admin(req));
      print(r);
      auto* failed = r.as_object().if_contains("failed");
      return failed && failed->is_array() && !failed->get_array().empty() ? 1 : 0;
    }
    die("usage: rsxctl federation [status] | create --json '{...}' | rm NAME | promote <stream> | --all | --link NAME");
  }
  if (cmd == "definitions") {
    auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("info");
    if (sub == "info") return print(must(c->admin({{"op", "definitions.info"}}))), 0;
    if (sub == "share") return change({{"op", "definitions.share"}, {"force", a.has("force")}});
    die("usage: rsxctl definitions [info] | share [--force]");
  }
  if (cmd == "exchange") {
    auto sub = P(1, "exchange command");
    if (sub == "ls") return print(must(c->admin({{"op", "exchange.list"}}))), 0;
    if (sub == "rm") return change({{"op", "exchange.delete"}, {"name", P(2, "name")}});
    if (sub == "declare") {
      json::object cfg{{"name", P(2, "name")}, {"type", P(3, "type")}, {"alternate_exchange", a.get("alternate")},
                       {"internal", a.has("internal")}, {"durable", !a.has("transient")}};
      if (a.has("shared")) cfg["shared"] = true;
      return change({{"op", "exchange.declare"}, {"config", cfg}});
    }
    if (sub == "bind" || sub == "unbind") {
      auto dest = P(3, "kind:destination");
      auto colon = dest.find(':');
      if (colon == std::string::npos) die("destination must be queue:<name>, stream:<name> or exchange:<name>");
      json::object args;
      for (auto& kv : a.all("arg")) {
        auto eq = kv.find('=');
        args[kv.substr(0, eq)] = eq == std::string::npos ? "" : kv.substr(eq + 1);
      }
      json::object b{{"kind", dest.substr(0, colon)}, {"destination", dest.substr(colon + 1)}, {"key", a.get("key")},
                     {"args", args}, {"match", a.get("match", "all")}};
      return change({{"op", sub}, {"exchange", P(2, "exchange")}, {"binding", b}});
    }
    if (sub == "pub") {
      auto r = must(c->publish_exchange(P(2, "exchange"), message_from(a, P(3, "routing key"), P(4, "data"))));
      std::cout << "routed to " << r.queued.size() << " queue(s), " << r.streams.size() << " stream(s)\n";
      return 0;
    }
  }

  if (cmd == "group") {
    auto sub = P(1, "group command");
    if (sub == "ls") return print(must(c->admin({{"op", "group.list"}}))), 0;
    if (sub == "describe") return print(must(c->admin({{"op", "group.describe"}, {"group", P(2, "group")}}))), 0;
    if (sub == "rm") return print(must(c->admin({{"op", "group.delete"}, {"group", P(2, "group")}}))), 0;
    if (sub == "reset") {
      json::object req{{"op", "group.reset_offset"}, {"group", P(2, "group")}, {"stream", P(3, "stream")},
                       {"partition", std::stoll(P(4, "partition"))}};
      auto to = a.get("to", "earliest");
      if (to == "earliest" || to == "latest") req["to"] = to;
      else req["offset"] = std::stoull(to);
      return print(must(c->admin(req))), 0;
    }
    if (sub == "consume") {
      client::GroupConsumerOptions o;
      o.group = P(2, "group");
      o.streams = split(P(3, "streams"), ',');
      o.assignor = a.get("assignor", "range");
      o.start = a.get("start", "earliest");
      long long got = 0;
      std::stop_source ss;
      std::thread watcher([&] {
        while (!g_stop && !ss.stop_requested()) std::this_thread::sleep_for(std::chrono::milliseconds(100));
        ss.request_stop();
      });
      auto r = c->run_group_consumer(o, [&](const Message& m, std::uint32_t p) {
        print_msg(m, std::to_string(p) + "@" + std::to_string(m.offset) + " ");
        return !count || ++got < count;
      }, ss.get_token());
      ss.request_stop();
      watcher.join();
      must(r);
      return 0;
    }
  }

  if (cmd == "pipeline") {
    auto sub = P(1, "pipeline command");
    if (sub == "ls") return print(must(c->admin({{"op", "pipeline.list"}}))), 0;
    if (sub == "rm") return print(must(c->admin({{"op", "pipeline.delete"}, {"name", P(2, "name")}}))), 0;
    if (sub == "create") return print(must(c->admin({{"op", "pipeline.create"}, {"config", parse_json_flag(a)}}))), 0;
  }

  if (cmd == "config") {
    auto sub = P(1, "config command");
    if (sub == "get") return print(must(c->admin({{"op", "config.get"}}))), 0;
    if (sub == "set") return print(must(c->admin({{"op", "config.set"}, {"key", P(2, "key")}, {"value", P(3, "value")}}))), 0;
  }
  if (cmd == "replicas") {
    auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("list");
    json::object req{{"op", "replicas." + sub}};
    if (sub == "add" || sub == "remove") {
      try {
        req["id"] = std::stoull(P(2, "replica id"));
      } catch (const std::logic_error&) {
        die("the replica id is a number (its replication_id)");
      }
      if (sub == "add") {
        if (!a.has("raft") || !a.has("client")) die("usage: rsxctl replicas add ID --raft HOST:PORT --client HOST:PORT");
        req["raft"] = a.get("raft");
        req["client"] = a.get("client");
      }
    } else if (sub == "place") {
      req["kind"] = P(2, "queue or stream"), req["name"] = P(3, "name");
      if (a.has("all")) {
        req["all"] = true;
      } else if (a.has("nodes")) {
        json::array ids;
        std::stringstream in(a.get("nodes"));
        for (std::string x; std::getline(in, x, ',');) ids.push_back(std::strtoull(x.c_str(), nullptr, 10));
        req["nodes"] = std::move(ids);
      } else if (a.has("replicas")) {
        req["replicas"] = a.num("replicas", 0);
      } else {
        die("usage: rsxctl replicas place queue|stream NAME --replicas N | --nodes 1,2,4 | --all");
      }
    } else if (sub != "list" && sub != "rebalance") {
      die("usage: rsxctl replicas [list] | rebalance | place queue|stream NAME --replicas N | add ID --raft HOST:PORT --client HOST:PORT | remove ID");
    }
    // changes go to the replica that leads the metadata, whichever was asked
    client::ClusterOptions co;
    co.client = client_options(a);
    co.endpoints = {a.get("server", std::getenv("RSTRATIX_SERVER") ? std::getenv("RSTRATIX_SERVER") : "127.0.0.1:7420")};
    return print(must(must(client::ClusterClient::connect(co))->admin(req))), 0;
  }
  if (cmd == "overview" || cmd == "verify" || cmd == "whoami") return print(must(c->admin({{"op", cmd}}))), 0;
  if (cmd == "strategies") return print(must(c->admin({{"op", "strategies.list"}}))), 0;
  if (cmd == "admin") {
    boost::system::error_code ec;
    auto v = json::parse(P(1, "json"), ec);
    if (ec || !v.is_object()) die("admin expects a JSON object");
    auto op = jsonu::str(v.as_object(), "op");
    if (op.starts_with("tenant.") || op.starts_with("schema.") || op.starts_with("definitions.")) return change(v.as_object());
    return print(must(c->admin(v.as_object()))), 0;
  }
  usage();
  return 1;
}
