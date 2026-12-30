#pragma once
#include <atomic>
#include <chrono>
#include <map>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"

namespace rstratix::net {

struct HttpClientRequest {
  std::string url;  // http://host:port/path or https://...
  std::string method = "GET";
  std::string body;
  std::vector<std::pair<std::string, std::string>> headers;
  std::chrono::milliseconds timeout{3000};  // whole exchange: resolve + connect + TLS + I/O
  std::string ca_file;                      // https: CA bundle (empty = system default)
  bool verify_tls = true;
  std::uint64_t max_body = 256u << 20;      // a longer answer is an error
  const std::atomic<bool>* cancel = nullptr;  // set to true: give up within 100 ms
};

struct HttpClientResponse {
  unsigned status = 0;
  std::string body;
  std::map<std::string, std::string> headers;  // lower-case names
  double elapsed_ms = 0;
};

// Blocking request on a private io_context with a hard deadline. Safe to call from any
// non-I/O thread (cluster agent, alert engine, CLI).
Result<HttpClientResponse> http_fetch(const HttpClientRequest& req);

struct ParsedUrl {
  bool tls = false;
  std::string host, port, target;
};
Result<ParsedUrl> parse_url(const std::string& url);

}  // namespace rstratix::net
