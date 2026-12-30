#include "rstratix/net/http_client.hpp"

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <format>

namespace rstratix::net {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
using tcp = asio::ip::tcp;

Result<ParsedUrl> parse_url(const std::string& url) {
  ParsedUrl u;
  std::string rest;
  if (url.starts_with("https://")) u.tls = true, rest = url.substr(8);
  else if (url.starts_with("http://")) rest = url.substr(7);
  else return err(Errc::invalid_argument, "URL must start with http:// or https://: " + url);
  auto slash = rest.find('/');
  auto hostport = rest.substr(0, slash);
  u.target = slash == std::string::npos ? "/" : rest.substr(slash);
  if (hostport.starts_with("[")) {  // [ipv6]:port
    auto close = hostport.find(']');
    u.host = hostport.substr(1, close - 1);
    u.port = close + 1 < hostport.size() && hostport[close + 1] == ':' ? hostport.substr(close + 2) : "";
  } else {
    auto colon = hostport.rfind(':');
    u.host = hostport.substr(0, colon);
    u.port = colon == std::string::npos ? "" : hostport.substr(colon + 1);
  }
  if (u.port.empty()) u.port = u.tls ? "443" : "80";
  if (u.host.empty()) return err(Errc::invalid_argument, "URL has no host: " + url);
  return u;
}

namespace {
template <class Stream>
asio::awaitable<void> exchange(Stream& s, const ParsedUrl& u, const HttpClientRequest& r, HttpClientResponse& out) {
  http::request<http::string_body> req{http::string_to_verb(r.method), u.target, 11};
  req.set(http::field::host, u.host);
  req.set(http::field::user_agent, "rstratix");
  for (auto& [k, v] : r.headers) req.set(k, v);
  if (!r.body.empty()) {
    if (req[http::field::content_type].empty()) req.set(http::field::content_type, "application/json");
    req.body() = r.body;
  }
  req.prepare_payload();
  co_await http::async_write(s, req, asio::use_awaitable);
  beast::flat_buffer buf;
  http::response_parser<http::string_body> parser;
  parser.body_limit(r.max_body);
  co_await http::async_read(s, buf, parser, asio::use_awaitable);
  auto res = parser.release();
  out.status = res.result_int();
  out.body = std::move(res.body());
  for (auto& f : res) {
    std::string n(f.name_string());
    std::transform(n.begin(), n.end(), n.begin(), [](unsigned char c) { return std::tolower(c); });
    out.headers[n] = std::string(f.value());
  }
}
}  // namespace

Result<HttpClientResponse> http_fetch(const HttpClientRequest& r) {
  auto u = parse_url(r.url);
  if (!u) return std::unexpected(u.error());
  asio::io_context io;
  HttpClientResponse out;
  std::exception_ptr failure;
  bool done = false;
  auto t0 = std::chrono::steady_clock::now();
  std::unique_ptr<asio::ssl::context> ctx;
  if (u->tls) {
    ctx = std::make_unique<asio::ssl::context>(asio::ssl::context::tls_client);
    if (!r.ca_file.empty()) ctx->load_verify_file(r.ca_file);
    else ctx->set_default_verify_paths();
  }
  asio::co_spawn(io, [&]() -> asio::awaitable<void> {
    tcp::resolver resolver(io);
    auto eps = co_await resolver.async_resolve(u->host, u->port, asio::use_awaitable);
    if (u->tls) {
      beast::ssl_stream<beast::tcp_stream> s(io, *ctx);
      s.set_verify_mode(r.verify_tls ? asio::ssl::verify_peer : asio::ssl::verify_none);
      if (r.verify_tls) s.set_verify_callback(asio::ssl::host_name_verification(u->host));
      SSL_set_tlsext_host_name(s.native_handle(), u->host.c_str());
      co_await beast::get_lowest_layer(s).async_connect(eps, asio::use_awaitable);
      co_await s.async_handshake(asio::ssl::stream_base::client, asio::use_awaitable);
      co_await exchange(s, *u, r, out);
    } else {
      beast::tcp_stream s(io);
      co_await s.async_connect(eps, asio::use_awaitable);
      co_await exchange(s, *u, r, out);
    }
    done = true;
  }, [&](std::exception_ptr e) { failure = e; });
  if (r.cancel) {
    for (auto end = t0 + r.timeout; !io.stopped() && !*r.cancel && std::chrono::steady_clock::now() < end;) io.run_for(std::chrono::milliseconds(100));
  } else {
    io.run_for(r.timeout);
  }
  out.elapsed_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
  if (!done) {
    if (failure) {
      try {
        std::rethrow_exception(failure);
      } catch (const std::exception& e) {
        return err(Errc::unavailable, std::format("{} {}: {}", r.method, r.url, e.what()));
      }
    }
    return err(Errc::unavailable, std::format("{} {}: timed out after {} ms", r.method, r.url, r.timeout.count()));
  }
  return out;
}

}  // namespace rstratix::net
