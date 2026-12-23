#include "rstratix/storage/object_store.hpp"

#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <algorithm>
#include <cstdlib>
#include <ctime>
#include <format>
#include <fstream>
#include <stdexcept>
#include <thread>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/metrics.hpp"
#include "rstratix/storage/segment.hpp"

namespace rstratix::storage {

using namespace std::chrono_literals;

namespace {

std::string hex(std::string_view s) {
  std::string o;
  for (unsigned char c : s) o += std::format("{:02x}", c);
  return o;
}
std::string sha256(std::string_view s) {
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned n = 0;
  if (EVP_Digest(s.data(), s.size(), md, &n, EVP_sha256(), nullptr) != 1) throw std::runtime_error("SHA-256 failed");
  return {reinterpret_cast<char*>(md), n};
}
std::string hmac(std::string_view key, std::string_view data) {
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned n = 0;
  if (!HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()), reinterpret_cast<const unsigned char*>(data.data()), data.size(), md, &n))
    throw std::runtime_error("HMAC failed");
  return {reinterpret_cast<char*>(md), n};
}
std::string encode_path(std::string_view s) {
  std::string o;
  for (unsigned char c : s)
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~' || c == '/') o += static_cast<char>(c);
    else o += std::format("%{:02X}", c);
  return o;
}
std::string trim(std::string s) {
  auto b = s.find_first_not_of(" \t\r\""), e = s.find_last_not_of(" \t\r\"");
  return b == std::string::npos ? "" : s.substr(b, e - b + 1);
}
std::string env(const char* name) {
  auto* v = std::getenv(name);
  return v ? v : "";
}
S3Signature credentials(const ObjectStoreConfig& c) {
  S3Signature s{env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY"), env("AWS_SESSION_TOKEN"), c.region};
  if (!c.credentials_file.empty()) {  // read every time: keys are replaced without a restart
    s.access_key = s.secret_key = s.session_token = "";
    std::ifstream f(c.credentials_file);
    if (!f) throw std::runtime_error("cannot read tier_s3_credentials_file " + c.credentials_file);
    for (std::string line; std::getline(f, line);) {
      auto eq = line.find('=');
      if (eq == std::string::npos) continue;
      auto k = trim(line.substr(0, eq)), v = trim(line.substr(eq + 1));
      if (k == "aws_access_key_id") s.access_key = v;
      else if (k == "aws_secret_access_key") s.secret_key = v;
      else if (k == "aws_session_token") s.session_token = v;
    }
  }
  if (s.access_key.empty() || s.secret_key.empty()) throw std::runtime_error("no credentials for the object store: set tier_s3_credentials_file");
  return s;
}
// The text of the first <name> element.
std::string element(const std::string& xml, const std::string& name) {
  auto a = xml.find("<" + name + ">");
  if (a == std::string::npos) return {};
  a += name.size() + 2;
  auto b = xml.find("</" + name + ">", a);
  return b == std::string::npos ? "" : xml.substr(a, b - a);
}
[[noreturn]] void refused(const std::string& method, const std::filesystem::path& object, const net::HttpClientResponse& r) {
  auto code = element(r.body, "Code");
  throw std::runtime_error(std::format("{} {}: HTTP {}{}{}", method, object.string(), r.status, code.empty() ? "" : " ", code));
}

}  // namespace

std::vector<std::pair<std::string, std::string>> s3_sign(const S3Signature& s, const std::string& method, const std::string& host, const std::string& path,
                                                         const std::string& query, const std::string& body, const std::string& amz_date) {
  auto day = amz_date.substr(0, 8), hash = hex(sha256(body));
  std::vector<std::pair<std::string, std::string>> h{{"x-amz-content-sha256", hash}, {"x-amz-date", amz_date}};
  if (!s.session_token.empty()) h.emplace_back("x-amz-security-token", s.session_token);
  std::string canonical = method + "\n" + path + "\n" + query + "\nhost:" + host + "\n", names = "host";
  for (auto& [k, v] : h) {
    canonical += k + ":" + v + "\n";
    names += ";" + k;
  }
  canonical += "\n" + names + "\n" + hash;
  auto scope = day + "/" + s.region + "/s3/aws4_request";
  auto text = "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + hex(sha256(canonical));
  auto key = hmac(hmac(hmac(hmac("AWS4" + s.secret_key, day), s.region), "s3"), "aws4_request");
  h.emplace_back("Authorization", std::format("AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}", s.access_key, scope, names, hex(hmac(key, text))));
  return h;
}

ObjectStore& ObjectStore::instance() {
  static ObjectStore s;
  return s;
}

void ObjectStore::configure(ObjectStoreConfig c) {
  while (c.endpoint.ends_with('/')) c.endpoint.pop_back();
  if (c.endpoint.empty()) c.endpoint = "https://s3." + c.region + ".amazonaws.com";
  std::lock_guard lk(mu_);
  cfg_ = std::move(c);
  failed_at_ = 0;
  blocks_.clear();  // perhaps another store with the same names
  order_.clear();
  held_ = 0;
  cv_.notify_all();
}

net::HttpClientResponse ObjectStore::request(const std::string& method, const std::filesystem::path& object, const std::string& query, std::string body,
                                             std::vector<std::pair<std::string, std::string>> headers) {
  static auto& requests = metrics::Registry::global().counter("rstratix_tier_requests_total", "", "Requests to the object store of the second storage tier");
  static auto& errors = metrics::Registry::global().counter("rstratix_tier_request_errors_total", "", "Requests to the object store that failed (each attempt)");
  ObjectStoreConfig cfg;
  {
    std::lock_guard lk(mu_);
    cfg = cfg_;
    // While the store does not answer, callers do not queue up behind time limits.
    if (failed_at_ && mono_us() - failed_at_ < 1'000'000) throw std::runtime_error(failure_);
  }
  if (cfg.endpoint.empty()) throw std::runtime_error("the object store is not configured");
  auto url = net::parse_url(cfg.endpoint);
  if (!url) throw std::runtime_error(url.error().message);
  auto name = object.string().substr(std::string_view("s3:/").size());  // "/bucket/key"
  auto path = encode_path(name);
  std::string why;
  for (int attempt = 0; attempt < 3; ++attempt) {
    if (attempt) std::this_thread::sleep_for(200ms * attempt);
    char date[32];
    auto now = std::time(nullptr);
    std::tm tm{};
    ::gmtime_r(&now, &tm);
    std::strftime(date, sizeof date, "%Y%m%dT%H%M%SZ", &tm);
    net::HttpClientRequest r;
    r.url = cfg.endpoint + path + (query.empty() ? "" : "?" + query);
    r.method = method;
    r.headers = headers;
    r.ca_file = cfg.ca_file;
    r.timeout = 10s + std::chrono::milliseconds(body.size() / 1000);  // at least 1 MB/s
    for (auto& h : s3_sign(credentials(cfg), method, url->host, path, query, body, date)) r.headers.push_back(std::move(h));
    r.body = body;
    requests.inc();
    auto a = net::http_fetch(r);
    if (a && a->status < 500 && a->status != 429 && a->status != 408) return std::move(*a);
    errors.inc();
    why = a ? std::format("{} {}: HTTP {}", method, object.string(), a->status) : a.error().message;
  }
  std::lock_guard lk(mu_);
  failed_at_ = mono_us();
  failure_ = "the object store does not answer: " + why;
  throw std::runtime_error(failure_);
}

void ObjectStore::put(const std::filesystem::path& object, const std::string& body) {
  if (auto a = request("PUT", object, "", body, {{"Content-Type", "application/octet-stream"}}); a.status != 200) refused("PUT", object, a);
}

void ObjectStore::put(const std::filesystem::path& object, std::uint64_t size, const Read& read) {
  forget(object);
  {
    std::lock_guard lk(mu_);
    due_.erase(object.string());
  }
  std::string part;
  if (size <= kPart) {
    read(0, size, part);
    return put(object, part);
  }
  auto begun = request("POST", object, "uploads=", "");
  auto id = element(begun.body, "UploadId");
  if (begun.status != 200 || id.empty()) refused("POST", object, begun);
  auto query = "uploadId=" + encode_path(id);
  for (std::size_t at = 0; (at = query.find('/', at)) != std::string::npos;) query.replace(at, 1, "%2F");
  try {
    std::string list = "<CompleteMultipartUpload>";
    int n = 1;
    for (std::uint64_t pos = 0; pos < size; pos += kPart, ++n) {
      part.clear();
      read(pos, std::min<std::uint64_t>(kPart, size - pos), part);
      auto a = request("PUT", object, std::format("partNumber={}&{}", n, query), part);
      if (a.status != 200) refused("PUT", object, a);
      list += std::format("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", n, a.headers["etag"]);
    }
    auto done = request("POST", object, query, list + "</CompleteMultipartUpload>", {{"Content-Type", "application/xml"}});
    // An error can come with status 200 here.
    if (done.status != 200 || done.body.contains("<Error>")) refused("POST", object, done);
  } catch (...) {
    try {
      request("DELETE", object, query, "");
    } catch (const std::exception&) {  // the parts stay until a rule of the bucket removes them
    }
    throw;
  }
}

std::optional<std::string> ObjectStore::get(const std::filesystem::path& object) {
  auto a = request("GET", object, "", "");
  if (a.status == 404 && element(a.body, "Code") != "NoSuchBucket") return std::nullopt;
  if (a.status != 200) refused("GET", object, a);
  return std::move(a.body);
}

std::string ObjectStore::get(const std::filesystem::path& object, std::uint64_t pos, std::size_t len) {
  static auto& bytes = metrics::Registry::global().counter("rstratix_tier_read_bytes_total", "", "Bytes read from the object store");
  auto a = request("GET", object, "", "", {{"Range", std::format("bytes={}-{}", pos, pos + len - 1)}});
  if (a.status != 206 && a.status != 200) refused("GET", object, a);
  if (a.status == 200 && a.body.size() > pos + len) a.body = a.body.substr(pos, len);  // a store without ranges
  if (a.body.size() != len) throw std::runtime_error(std::format("{} is damaged: {} bytes at {} instead of {}", object.string(), a.body.size(), pos, len));
  bytes.inc(len);
  return std::move(a.body);
}

void ObjectStore::remove(const std::filesystem::path& object) {
  forget(object);
  if (auto a = request("DELETE", object, "", ""); a.status >= 300 && a.status != 404) refused("DELETE", object, a);
}

void ObjectStore::remove_later(const std::filesystem::path& object) {
  forget(object);
  std::lock_guard lk(mu_);
  due_.insert(object.string());
}

void ObjectStore::remove_due() {
  std::set<std::string> now;
  {
    std::lock_guard lk(mu_);
    now = due_;
  }
  for (auto& o : now) {
    if (copy_progress) copy_progress();
    remove(o);
    std::lock_guard lk(mu_);
    due_.erase(o);
  }
}

void ObjectStore::forget(const std::filesystem::path& object) {
  auto prefix = object.string() + "#";
  std::lock_guard lk(mu_);
  std::erase_if(blocks_, [&](auto& kv) {
    if (!kv.first.starts_with(prefix)) return false;
    if (!kv.second.loading) {
      held_ -= kv.second.data->size();
      order_.erase(kv.second.used);
    }
    return true;
  });
  cv_.notify_all();
}

std::shared_ptr<const std::string> ObjectStore::block(const std::filesystem::path& object, std::uint64_t size, std::uint64_t index) {
  auto key = std::format("{}#{}", object.string(), index);
  std::unique_lock lk(mu_);
  for (;;) {
    auto it = blocks_.find(key);
    if (it == blocks_.end()) break;
    if (!it->second.loading) {
      order_.splice(order_.begin(), order_, it->second.used);
      return it->second.data;
    }
    cv_.wait(lk);
  }
  auto load = ++loads_;
  blocks_[key].load = load;
  lk.unlock();
  std::shared_ptr<const std::string> data;
  try {
    data = std::make_shared<const std::string>(get(object, index * kBlock, std::min<std::uint64_t>(kBlock, size - index * kBlock)));
  } catch (...) {
    lk.lock();
    if (auto it = blocks_.find(key); it != blocks_.end() && it->second.load == load) blocks_.erase(it);
    cv_.notify_all();
    throw;
  }
  lk.lock();
  auto mine = blocks_.find(key);
  if (mine == blocks_.end() || mine->second.load != load) return data;  // forgotten meanwhile
  auto& b = mine->second;
  b.loading = false;
  b.data = data;
  order_.push_front(key);
  b.used = order_.begin();
  held_ += data->size();
  while (held_ > cfg_.cache_bytes && order_.size() > 1) {
    auto last = blocks_.find(order_.back());
    held_ -= last->second.data->size();
    blocks_.erase(last);
    order_.pop_back();
  }
  cv_.notify_all();
  return data;
}

void ObjectStore::read(const std::filesystem::path& object, std::uint64_t size, std::uint64_t pos, std::size_t len, std::string& out) {
  while (len) {
    auto b = block(object, size, pos / kBlock);
    auto at = pos % kBlock;
    auto n = std::min<std::size_t>(len, b->size() - at);
    out.append(*b, at, n);
    pos += n;
    len -= n;
  }
}

}  // namespace rstratix::storage
