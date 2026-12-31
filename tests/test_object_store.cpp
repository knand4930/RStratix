// Stream segments in an S3-compatible store, against a small one in this process that can
// fail, hang up, damage and forget.
#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <fstream>
#include <mutex>

#include "encrypted.hpp"
#include "fixture.hpp"
#include "node_fixture.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/storage/log.hpp"
#include "rstratix/storage/object_store.hpp"

using namespace rstratix;
using namespace rstratix::storage;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
namespace json = boost::json;
namespace bhttp = boost::beast::http;

namespace {

struct FakeS3 {
  using Request = bhttp::request<bhttp::string_body>;
  using Response = bhttp::response<bhttp::string_body>;
  std::mutex mu;
  std::map<std::string, std::string> objects;                              // "/bucket/key"
  std::map<std::string, std::pair<std::string, std::map<int, std::string>>> uploads;  // id -> object, parts
  std::function<unsigned(const Request&)> fault = [](const Request&) { return 0u; };  // a status, 1 = hang up, 0 = none
  std::map<std::string, int> count;                                        // by method
  std::atomic<int> active{0};
  asio::io_context io;
  asio::ip::tcp::acceptor acc{io, {asio::ip::make_address("127.0.0.1"), 0}};
  std::vector<std::thread> threads;

  FakeS3() {
    for (int i = 0; i < 4; ++i) accept();
    for (int i = 0; i < 4; ++i) threads.emplace_back([this] { io.run(); });
  }
  ~FakeS3() {
    io.stop();
    for (auto& t : threads) t.join();
  }
  std::string url() const { return std::format("http://127.0.0.1:{}", acc.local_endpoint().port()); }
  std::size_t segments() {
    std::lock_guard lk(mu);
    return static_cast<std::size_t>(std::ranges::count_if(objects, [](auto& kv) { return kv.first.ends_with(".log"); }));
  }
  void accept() {
    auto s = std::make_shared<asio::ip::tcp::socket>(io);
    acc.async_accept(*s, [this, s](boost::system::error_code e) {
      if (e) return;
      boost::system::error_code ec;
      boost::beast::flat_buffer buf;
      bhttp::request_parser<bhttp::string_body> p;
      p.body_limit(64u << 20);
      bhttp::read(*s, buf, p, ec);
      if (!ec) {
        auto rs = answer(p.get());
        if (rs.result_int() != 1) {
          rs.prepare_payload();
          bhttp::write(*s, rs, ec);
        }
      }
      accept();
    });
  }
  Response answer(const Request& rq) {
    std::lock_guard lk(mu);
    ++count[std::string(rq.method_string())];
    Response rs{bhttp::status::ok, 11};
    if (auto f = fault(rq)) {
      if (f == 1) {
        rs.result(1u);
        return rs;
      }
      rs.result(f);
      return rs;
    }
    if (!rq["Authorization"].starts_with("AWS4-HMAC-SHA256 Credential=key/")) {
      rs.result(403);
      rs.body() = "<Error><Code>AccessDenied</Code></Error>";
      return rs;
    }
    std::string target(rq.target());
    auto q = target.find('?');
    auto name = target.substr(0, q), query = q == std::string::npos ? "" : target.substr(q + 1);
    auto id = query.contains("uploadId=") ? query.substr(query.find("uploadId=") + 9) : "";
    if (rq.method() == bhttp::verb::post && query == "uploads=") {
      id = "up" + std::to_string(uploads.size() + 1);
      uploads[id] = {name, {}};
      rs.body() = "<InitiateMultipartUploadResult><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>";
    } else if (rq.method() == bhttp::verb::put && !id.empty()) {
      auto n = std::stoi(query.substr(query.find("partNumber=") + 11));
      uploads.at(id).second[n] = rq.body();
      rs.set(bhttp::field::etag, "\"p" + std::to_string(n) + "\"");
    } else if (rq.method() == bhttp::verb::post) {
      std::string all;
      for (auto& [n, part] : uploads.at(id).second) {
        if (!rq.body().contains(std::format("<Part><PartNumber>{}</PartNumber><ETag>\"p{}\"</ETag></Part>", n, n))) rs.body() = "<Error><Code>InvalidPart</Code></Error>";
        all += part;
      }
      if (rs.body().empty()) objects[uploads.at(id).first] = all, uploads.erase(id);
    } else if (rq.method() == bhttp::verb::put) {
      objects[name] = rq.body();
    } else if (rq.method() == bhttp::verb::delete_) {
      if (!id.empty()) uploads.erase(id);
      else objects.erase(name);
      rs.result(204);
    } else if (auto it = objects.find(name); it == objects.end()) {
      rs.result(404);
      rs.body() = "<Error><Code>NoSuchKey</Code></Error>";
    } else if (auto r = std::string(rq["Range"]); !r.empty()) {
      auto from = std::stoull(r.substr(6)), to = std::stoull(r.substr(r.find('-') + 1));
      if (from < it->second.size()) rs.body() = it->second.substr(from, to - from + 1);
      rs.result(from < it->second.size() ? 206 : 416);
    } else {
      rs.body() = it->second;
    }
    return rs;
  }
};

struct Setup {
  FakeS3 s3;
  rtest::TempDir dir;
  explicit Setup(std::size_t cache = 64 << 20) { configure(cache); }
  void configure(std::size_t cache) { ObjectStore::instance().configure({s3.url(), "eu-central-1", credentials().string(), "", cache}); }
  fs::path credentials() const {
    auto f = dir.path / "credentials";
    std::ofstream(f) << "[default]\naws_access_key_id = key\naws_secret_access_key = secret\n";
    return f;
  }
};
LogConfig config(std::size_t segment) {
  LogConfig c;
  c.crypt = rtest::maybe_crypt();
  c.segment_bytes = segment;
  c.fsync = FsyncPolicy::never;
  c.index_interval = 256;
  c.tier_dir = "s3://bucket/node 1/streams/a%2Fb/0";
  c.tier_after_bytes = 1;
  return c;
}
void fill(Log& log, int from, int to, std::size_t size = 90) {
  for (int i = from; i < to; ++i) {
    Message m;
    m.subject = "s";
    m.payload = std::to_string(i) + ":" + std::string(size, static_cast<char>('a' + i % 26));
    m.timestamp_ms = 1000 + i;
    log.append(m);
  }
  log.flush();  // full segments are sealed
}
bool complete(Log& log, int n, std::size_t size = 90) {
  int i = 0;
  while (i < n) {
    auto ms = log.read(static_cast<std::uint64_t>(i), 1000, 8 << 20);
    if (ms.empty()) return false;
    for (auto& m : ms) {
      if (m.payload != std::to_string(i) + ":" + std::string(size, static_cast<char>('a' + i % 26))) return false;
      ++i;
    }
  }
  return true;
}
template <class F>
bool throws(F f) {
  try {
    f();
    return false;
  } catch (const std::exception&) {
    return true;
  }
}

}  // namespace

TEST("object store/requests are signed as Amazon documents it") {
  // "GET Bucket Lifecycle" of the examples for Signature Version 4.
  auto h = s3_sign({"AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "", "us-east-1"}, "GET", "examplebucket.s3.amazonaws.com", "/", "lifecycle=", "", "20130524T000000Z");
  CHECK_EQ(h.back().second, "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
                            "Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543");
}

TEST("object store/segments move, stay readable, survive a restart, and expire") {
  Setup s;
  rtest::TempDir d;
  auto cfg = config(4096);
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 600);
  auto size = log->size_bytes();
  while (log->move_segment(now_ms())) {}
  CHECK(log->tier_info().segments > 5);
  CHECK_EQ(s.s3.segments(), log->tier_info().segments);
  CHECK(log->slow(0));
  CHECK(!log->slow(log->end_offset() - 1));
  CHECK(complete(*log, 600));
  CHECK(log->verify().ok());
  CHECK_EQ(*log->offset_for_timestamp(1005), std::uint64_t{5});
  log.reset();
  log = Log::open(d.path, cfg);
  s.s3.count.clear();
  CHECK_EQ(log->read(300, 1).front().offset, 300u);  // the index is still here: one block, not the whole log
  CHECK(s.s3.count["GET"] <= 1);
  CHECK(complete(*log, 600));
  auto before = s.s3.segments();
  log->set_retention(size / 2, 0);
  CHECK(log->enforce_retention(now_ms()) > 0);
  s.s3.fault = [](auto&) { return 503u; };  // expires all the same, and is deleted when it can be
  CHECK(throws([&] { ObjectStore::instance().remove_due(); }));
  s.s3.fault = [](auto&) { return 0u; };
  std::this_thread::sleep_for(1100ms);
  ObjectStore::instance().remove_due();
  CHECK(s.s3.segments() < before);
  CHECK(log->truncate_prefix(log->end_offset()) > 0);
  ObjectStore::instance().remove_due();
  CHECK_EQ(s.s3.segments(), std::size_t{0});
  for (auto& e : fs::directory_iterator(d.path))  // no index is left behind
    if (e.path().extension() == ".idx") CHECK(fs::exists(fs::path(e.path()).replace_extension(".log")));
  // The same names again, after a stream was deleted and created: nothing of the old one.
  log->destroy();
  log.reset();
  fs::remove_all(d.path);
  log = Log::open(d.path, cfg);
  fill(*log, 0, 300, 80);
  while (log->move_segment(now_ms())) {}
  ObjectStore::instance().remove_due();
  CHECK(complete(*log, 300, 80));
}

TEST("object store/large segments go up in parts, and a failed upload leaves nothing") {
  Setup s(6 << 20);  // room for one block and a half
  rtest::TempDir d;
  auto cfg = config(40 << 20);
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 110, 1 << 20);
  auto segments = log->segment_count() - 1;
  int puts = 0;
  s.s3.fault = [&](const FakeS3::Request& r) { return r.method() == bhttp::verb::put && ++puts >= 2 ? 403u : 0u; };
  CHECK(throws([&] { log->move_segment(now_ms()); }));
  CHECK_EQ(s.s3.segments(), std::size_t{0});
  CHECK(s.s3.uploads.empty());
  CHECK_EQ(log->tier_info().segments, 0u);
  s.s3.fault = [](auto&) { return 0u; };
  while (log->move_segment(now_ms())) {}
  CHECK_EQ(s.s3.segments(), segments);
  std::vector<std::jthread> readers;
  std::atomic<int> good{0};
  for (int i = 0; i < 4; ++i) readers.emplace_back([&] { good += complete(*log, 110, 1 << 20); });
  readers.clear();
  CHECK_EQ(good.load(), 4);
}

TEST("object store/failures are tried again; an outage gives errors, never a gap") {
  Setup s(1);  // hardly any cache
  rtest::TempDir d;
  auto cfg = config(4096);
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 400);
  std::mt19937 rng(4);
  s.s3.fault = [&](auto&) { return rng() % 10 == 0 ? 503u : rng() % 10 == 0 ? 1u : 0u; };
  for (int i = 0; i < 200 && log->tier_info().segments < log->segment_count() - 1; ++i) (void)throws([&] { log->move_segment(now_ms()); });
  CHECK_EQ(log->tier_info().segments, log->segment_count() - 1);
  s.s3.fault = [](auto&) { return 503u; };
  std::this_thread::sleep_for(1100ms);
  CHECK(throws([&] { log->read(0, 1000); }));
  CHECK(log->tier_info().unreachable > 0);
  auto end = log->end_offset();
  fill(*log, 400, 500);  // writing goes on, and what is here can be read
  CHECK_EQ(log->read(end, 1).front().offset, end);
  CHECK(throws([&] { log->move_segment(now_ms()); }));
  log.reset();
  log = Log::open(d.path, cfg);  // so does a restart
  CHECK(throws([&] { log->read(0, 1000); }));
  s.s3.fault = [](auto&) { return 0u; };
  std::this_thread::sleep_for(1100ms);
  CHECK(complete(*log, 500));
  CHECK_EQ(log->tier_info().unreachable, 0u);
  while (log->move_segment(now_ms())) {}
  // Damaged, cut and missing objects.
  auto victim = s.s3.objects.begin();
  auto good = victim->second;
  s.configure(1);
  (void)log->read(200, 1);  // another block in the cache
  victim->second[good.size() / 2] ^= 1;
  CHECK(throws([&] {
    for (std::uint64_t at = 0; at < 30;) at = log->read(at, 1000).back().offset + 1;
  }));
  (void)log->read(200, 1);
  victim->second = good.substr(0, good.size() / 2);
  CHECK(throws([&] { log->read(0, 1000); }));
  s.s3.objects.erase(victim);
  CHECK(throws([&] { log->read(0, 1000); }));
}

TEST("object store/a slow upload holds up nothing else, and a node stops during one, also with compression") {
 for (std::string compression : {"off", "lz4"}) {
  Setup s;
  rtest::TempDir d;
  std::atomic<bool> slow{true};
  s.s3.fault = [&](const FakeS3::Request& r) {
    if (slow && r.method() == bhttp::verb::put && r.target().contains(".log")) std::this_thread::sleep_for(2500ms);
    return 0u;
  };
  TestNode n([&](Config& c) {
    c.data_dir = d.path.string();
    c.tier_dir = "s3://bucket/slow";
    c.storage_compression = compression;
    c.tier_s3_endpoint = s.s3.url();
    c.tier_s3_credentials_file = s.credentials().string();
    c.retention_check_ms = 50;
    c.auth_required = false;
  });
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "a"}, {"segment_bytes", 4096}, {"tier_after_bytes", 1}}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "b"}, {"segment_bytes", 4096}, {"max_msgs", 50}}}}));
  std::vector<Message> ms(20);
  for (auto& m : ms) m.payload = std::string(300, 'x');
  for (int i = 0; i < 10; ++i) REQUIRE_OK(c->publish_batch("a", ms));
  std::this_thread::sleep_for(200ms);
  for (int i = 0; i < 10; ++i) REQUIRE_OK(c->publish_batch("b", ms));
  CHECK(rtest::eventually([&] { return n.rt->broker().stream("b")->start_offset(0) > 0; }, 1500ms));  // retention goes on
  auto t0 = now_ms();
  c.reset();
  n.rt->stop();
  auto took = now_ms() - t0;
  std::printf("    stopped after %lld ms\n", static_cast<long long>(took));
  CHECK(took < 6000);  // the segment on its way, not all of them
  slow = false;
 }
}

TEST("object store/a copy that differs does not replace the local segment") {
  Setup s;
  rtest::TempDir d;
  auto log = Log::open(d.path, config(4096));
  fill(*log, 0, 100);
  int gets = 0;
  s.s3.fault = [&](const FakeS3::Request& r) {
    if (r.method() == bhttp::verb::get && ++gets == 1) s.s3.objects.begin()->second[100] ^= 1;
    return 0u;
  };
  CHECK(throws([&] { log->move_segment(now_ms()); }));
  CHECK_EQ(log->tier_info().segments, 0u);
  CHECK(complete(*log, 100));
  while (log->move_segment(now_ms())) {}  // written again
  CHECK(complete(*log, 100));
}

TEST("object store/a node: every protocol reads moved messages, backup includes them, a prefix has one owner") {
  Setup s;
  rtest::TempDir d;
  auto conf = [&](const char* dir) {
    return [&s, dir = (d.path / dir).string()](Config& c) {
      c.data_dir = dir;
      c.tier_dir = "s3://bucket/n1";
      c.tier_s3_endpoint = s.s3.url();
      c.tier_s3_region = "eu-central-1";
      c.tier_s3_credentials_file = s.credentials().string();
      c.retention_check_ms = 50;
      c.auth_required = false;
      c.log_stderr = std::getenv("RSTRATIX_TEST_LOG") != nullptr;
    };
  };
  auto client = [](TestNode& n) {
    client::Options o;
    o.port = n.rt->tcp_port();
    return REQUIRE_OK(client::Client::connect(o));
  };
  auto all = [](client::Client& c) {
    std::vector<std::string> v;
    while (v.size() < 500) {
      auto ms = REQUIRE_OK(c.fetch("log", 0, v.size(), 200));
      if (ms.empty()) break;
      for (auto& m : ms) v.push_back(m.payload);
    }
    return v;
  };
  std::vector<std::string> want;
  {
    TestNode n(conf("node"));
    auto c = client(n);
    REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "log"}, {"segment_bytes", 8192}, {"tier_after_bytes", 10'000}}}}));
    std::vector<Message> ms(500);
    for (int i = 0; i < 500; ++i) want.push_back(ms[static_cast<std::size_t>(i)].payload = std::format("{:05}", i) + std::string(200, 'x'));
    for (std::size_t i = 0; i < 500; i += 10) REQUIRE_OK(c->publish_batch("log", {ms.begin() + static_cast<std::ptrdiff_t>(i), ms.begin() + static_cast<std::ptrdiff_t>(i + 10)}));  // a batch stays in one segment
    CHECK(rtest::eventually([&] { return n.rt->broker().stream("log")->slow(0, 0) && s.s3.segments() > 5; }));
    CHECK(all(*c) == want);
    auto t = n.rt->broker().stream("log")->fetch(0, 100, 1, 1000)->front().timestamp_ms;
    CHECK(REQUIRE_OK(c->offsets("log", 0, t)).at <= 100u);
    REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "gone"}, {"segment_bytes", 8192}, {"tier_after_bytes", 1}}}}));
    for (int i = 0; i < 20; ++i) REQUIRE_OK(c->publish_batch("gone", {ms.begin(), ms.begin() + 40}));
    auto of_gone = [&] {
      std::lock_guard lk(s.s3.mu);
      return std::ranges::count_if(s.s3.objects, [](auto& kv) { return kv.first.contains("/gone/"); });
    };
    CHECK(rtest::eventually([&] { return of_gone() > 5; }));
    REQUIRE_OK(c->admin({{"op", "stream.delete"}, {"name", "gone"}}));
    CHECK(rtest::eventually([&] { return of_gone() == 0; }));
    std::string why;
    try {
      TestNode other(conf("other"));
    } catch (const std::exception& e) {
      why = e.what();
    }
    CHECK(why.contains("every node needs a prefix of its own"));
  }
  {  // starts while the store is away
    s.s3.fault = [](auto&) { return 503u; };
    TestNode n(conf("node"));
    auto c = client(n);
    CHECK(!c->fetch("log", 0, 0, 10));
    CHECK_EQ(REQUIRE_OK(c->fetch("log", 0, 499, 10)).size(), std::size_t{1});
    s.s3.fault = [](auto&) { return 0u; };
  }
  s.configure(1 << 20);
  auto b = ops::create_backup(d.path / "node", d.path / "backup");
  CHECK(b.has_value());
  CHECK(ops::verify_backup(d.path / "backup").has_value());
  CHECK(ops::restore_backup(d.path / "backup", d.path / "restored").has_value());
  {
    std::lock_guard lk(s.s3.mu);
    s.s3.objects.clear();
  }
  TestNode r([&](Config& c) { c.data_dir = (d.path / "restored").string(); });
  auto c = client(r);
  CHECK(all(*c) == want);
}
