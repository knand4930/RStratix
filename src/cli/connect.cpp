// rstratix-connect — runs connectors: files into streams, streams to HTTP receivers.
#include <algorithm>
#include <csignal>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <poll.h>
#include <sstream>
#include <unistd.h>

#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/connect/connector.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {

int g_wake[2];
extern "C" void on_signal(int) {
  char c = 0;
  (void)!::write(g_wake[1], &c, 1);
}

std::string read_file(const std::string& path) {
  std::ifstream f(path);
  if (!f) throw std::runtime_error("cannot read " + path);
  std::stringstream s;
  s << f.rdbuf();
  return s.str();
}

int usage(int rc) {
  (rc ? std::cerr : std::cout) << R"(usage: rstratix-connect CONFIG.json [--check]

Runs the connectors of the file until it gets SIGINT or SIGTERM. --check only reads the file.
Prints the state of every connector as one JSON line each minute.

{
  "endpoints": ["10.0.0.1:7420", "10.0.0.2:7420"],
  "token_file": "/etc/rstratix/connect.token",
  "connectors": [
    {"name": "access-log", "type": "source:file", "stream": "access",
     "settings": {"path": "/var/log/app/access.log"}},
    {"name": "billing", "type": "sink:http", "stream": "orders", "tasks": 2,
     "dead_letter_stream": "orders-refused",
     "settings": {"url": "https://billing.example/events"}}
  ]
}

Everything is described in docs/CONNECTORS.md.
)";
  return rc;
}

}  // namespace

int main(int argc, char** argv) {
  std::string path;
  bool check = false;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--help" || a == "-h") return usage(0);
    if (a == "--check") check = true;
    else if (a.starts_with("-") || !path.empty()) return usage(2);
    else path = a;
  }
  if (path.empty()) return usage(2);
  try {
    auto root = json::parse(read_file(path)).as_object();
    for (auto& kv : root) {
      static constexpr std::string_view known[]{"endpoints", "token", "token_file", "user", "password_file", "tls", "tls_ca", "tls_cert", "tls_key", "connectors"};
      if (std::ranges::find(known, std::string_view(kv.key())) == std::end(known)) throw std::runtime_error("unknown setting " + std::string(kv.key()));
    }
    auto secret = [&](const char* key) {
      auto s = jsonu::str(root, key);
      if (s.empty()) return s;
      s = read_file(s);
      while (!s.empty() && (s.back() == '\n' || s.back() == '\r' || s.back() == ' ')) s.pop_back();
      return s;
    };
    client::ClusterOptions o;
    o.endpoints = jsonu::strs(root, "endpoints");
    if (o.endpoints.empty()) o.endpoints = {"127.0.0.1:7420"};
    o.client.token = root.contains("token_file") ? secret("token_file") : jsonu::str(root, "token");
    o.client.user = jsonu::str(root, "user");
    o.client.password = secret("password_file");
    o.client.client_id = "rstratix-connect";
    o.client.tls = jsonu::boolean(root, "tls");
    o.client.tls_ca = jsonu::str(root, "tls_ca");
    o.client.tls_cert = jsonu::str(root, "tls_cert");
    o.client.tls_key = jsonu::str(root, "tls_key");
    std::vector<connect::ConnectorConfig> cs;
    if (auto* a = root.if_contains("connectors"); a && a->is_array())
      for (auto& c : a->as_array()) {
        auto r = connect::ConnectorConfig::from_json(c.as_object());
        if (!r) throw std::runtime_error(r.error().message);
        cs.push_back(std::move(*r));
      }
    if (cs.empty()) throw std::runtime_error("no connectors");
    if (::pipe2(g_wake, O_CLOEXEC | O_NONBLOCK) != 0) throw std::runtime_error("pipe failed");
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::signal(SIGPIPE, SIG_IGN);
    if (check) {
      connect::Runner::check(cs);
      std::cout << "ok: " << cs.size() << " connector(s)\n";
      return 0;
    }
    connect::Runner r(o, std::move(cs));
    pollfd p{g_wake[0], POLLIN, 0};
    while (::poll(&p, 1, 60'000) <= 0) std::cout << json::serialize(r.status()) << std::endl;
    r.stop();
    std::cout << json::serialize(r.status()) << std::endl;
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "rstratix-connect: " << path << ": " << e.what() << "\n";
    return 1;
  }
}
