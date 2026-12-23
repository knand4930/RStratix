// The connectors that come with RStratix: files into streams, streams to HTTP receivers.
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <format>
#include <stdexcept>
#include <sys/stat.h>
#include <unistd.h>

#include "rstratix/common/json_util.hpp"
#include "rstratix/connect/connector.hpp"
#include "rstratix/net/http_client.hpp"

namespace rstratix::connect {

namespace json = boost::json;

namespace {

void only(const json::object& o, std::initializer_list<std::string_view> known) {
  for (auto& kv : o)
    if (std::ranges::find(known, std::string_view(kv.key())) == known.end()) throw std::runtime_error("unknown setting " + std::string(kv.key()));
}

// One message per line of a file that only grows. The position is the offset behind the line.
// Settings: path, max_line_bytes (default 1 MiB).
class FileSource final : public Source {
 public:
  explicit FileSource(const json::object& s) : path_(jsonu::str(s, "path")), max_line_(jsonu::num<std::size_t>(s, "max_line_bytes", 1 << 20)) {
    only(s, {"path", "max_line_bytes"});
    if (path_.empty()) throw std::runtime_error("source:file needs the setting path");
  }
  ~FileSource() override {
    if (fd_ >= 0) ::close(fd_);
  }
  Result<void> open(std::uint64_t position) override {
    if (fd_ >= 0) ::close(fd_);
    fd_ = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd_ < 0) return err(Errc::unavailable, std::format("{}: {}", path_, std::strerror(errno)));
    at_ = position;
    return check();
  }
  Result<std::vector<Record>> read(std::size_t max) override {
    if (auto c = check(); !c) return std::unexpected(c.error());
    std::vector<Record> out;
    std::string buf;
    auto from = at_;  // of buf
    std::size_t begin = 0;
    while (out.size() < max) {
      auto nl = buf.find('\n', begin);
      if (nl == std::string::npos) {
        if (!out.empty() && buf.size() > kRead) break;
        if (buf.size() - begin > max_line_) return err(Errc::limit_exceeded, std::format("{}: the line at offset {} is longer than max_line_bytes", path_, from + begin));
        auto old = buf.size();
        buf.resize(old + kRead);
        auto n = ::pread(fd_, buf.data() + old, kRead, static_cast<off_t>(from + old));
        if (n < 0) return err(Errc::internal, std::format("{}: {}", path_, std::strerror(errno)));
        buf.resize(old + static_cast<std::size_t>(n));
        if (n == 0) break;  // the last line is not finished yet: it is read when it is
        continue;
      }
      auto end = nl;
      if (end > begin && buf[end - 1] == '\r') --end;
      if (end > begin) {
        Record r;
        r.message.payload = buf.substr(begin, end - begin);
        r.position = from + nl + 1;
        out.push_back(std::move(r));
      }
      begin = nl + 1;
      at_ = from + begin;
    }
    return out;
  }

 private:
  static constexpr std::size_t kRead = 256 << 10;
  // The file must still be the one that was read, and at least as long.
  Result<void> check() {
    struct stat now{}, mine{};
    if (::fstat(fd_, &mine) != 0) return err(Errc::internal, std::format("{}: {}", path_, std::strerror(errno)));
    if (::stat(path_.c_str(), &now) == 0 && (now.st_ino != mine.st_ino || now.st_dev != mine.st_dev))
      return err(Errc::conflict, path_ + " was replaced by another file: this source follows one file that only grows. Give a new file a connector with a new name");
    if (static_cast<std::uint64_t>(mine.st_size) < at_)
      return err(Errc::conflict, std::format("{} has {} bytes, but {} were read already: it was cut or replaced", path_, mine.st_size, at_));
    return {};
  }
  std::string path_;
  std::size_t max_line_;
  int fd_ = -1;
  std::uint64_t at_ = 0;
};

// One request per message, with the payload as the body.
// Settings: url, method (POST), headers {}, timeout_ms (10000), ca_file, verify_tls (true).
class HttpSink final : public Sink {
 public:
  explicit HttpSink(const json::object& s) {
    only(s, {"url", "method", "headers", "timeout_ms", "ca_file", "verify_tls"});
    req_.url = jsonu::str(s, "url");
    if (auto u = net::parse_url(req_.url); !u) throw std::runtime_error("sink:http needs a valid url: " + u.error().message);
    req_.method = jsonu::str(s, "method", "POST");
    req_.timeout = std::chrono::milliseconds(jsonu::num<std::int64_t>(s, "timeout_ms", 10'000));
    req_.ca_file = jsonu::str(s, "ca_file");
    req_.verify_tls = jsonu::boolean(s, "verify_tls", true);
    bool type = false;
    if (auto* h = s.if_contains("headers")) {
      if (!h->is_object()) throw std::runtime_error("headers must be an object");
      for (auto& kv : h->as_object()) {
        if (!kv.value().is_string()) throw std::runtime_error("header values must be strings");
        std::string k(kv.key()), v(kv.value().as_string());
        if ((k + v).find_first_of("\r\n") != std::string::npos) throw std::runtime_error("headers must not contain line breaks");
        type |= k == "Content-Type" || k == "content-type";
        req_.headers.emplace_back(std::move(k), std::move(v));
      }
    }
    if (!type) req_.headers.emplace_back("Content-Type", "application/octet-stream");
  }
  Delivered deliver(const Message& m, const std::string& id) override {
    auto r = req_;
    r.body = m.payload;
    r.headers.emplace_back("Idempotency-Key", id);
    if (!m.key.empty() && m.key.find_first_of(std::string_view("\r\n\0", 3)) == std::string::npos) r.headers.emplace_back("X-Message-Key", m.key);
    auto a = net::http_fetch(r);
    if (!a) return {Delivered::What::retry, a.error().message};
    if (a->status >= 200 && a->status < 300) return {};
    auto why = std::format("HTTP status {}", a->status);
    // Too early, too many requests, a timeout: later it may work. So may a redirect or a
    // login that somebody has to repair: the message is not at fault.
    static constexpr unsigned later[]{401, 403, 404, 407, 408, 421, 425, 429};
    if (a->status >= 400 && a->status < 500 && std::ranges::find(later, a->status) == std::end(later)) return {Delivered::What::refused, why};
    return {Delivered::What::retry, why};
  }

 private:
  net::HttpClientRequest req_;
};

}  // namespace

void register_builtin_connectors() {
  Sources::instance().add("file", [](const json::object& s) { return std::make_unique<FileSource>(s); });
  Sinks::instance().add("http", [](const json::object& s) { return std::make_unique<HttpSink>(s); });
}

}  // namespace rstratix::connect
