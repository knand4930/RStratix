// Compression of closed segments (storage/coded_file.hpp, common/lz4.hpp; docs/ENGINEERING.md).
#include <atomic>
#include <cstring>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <thread>

#include "encrypted.hpp"
#include "node_fixture.hpp"
#include "rstratix/common/bytes.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/decompress.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/lz4.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/storage/log.hpp"
#include "rstratix/storage/survey.hpp"
#include "trio_fixture.hpp"

using namespace trio;
using namespace rstratix::storage;
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
std::string slurp(const fs::path& f) {
  std::ifstream in(f, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), {});
}
void put(const fs::path& f, std::string_view s) { std::ofstream(f, std::ios::binary | std::ios::trunc) << s; }
std::map<std::string, std::string> image(const fs::path& dir) {
  std::map<std::string, std::string> m;
  for (auto& e : fs::recursive_directory_iterator(dir))
    if (e.is_regular_file() && e.path().filename() != ".lock") m[e.path().lexically_relative(dir).string()] = slurp(e.path());
  return m;
}
std::uint64_t logs_size(const fs::path& dir) {
  std::uint64_t n = 0;
  for (auto& e : fs::recursive_directory_iterator(dir))
    if (e.path().extension() == ".log") n += e.file_size();
  return n;
}

// Events as services write them: the names and the structure repeat, ids, times and numbers do not.
std::string event(std::uint64_t i) {
  std::mt19937_64 r(i);
  auto hex = [&] { return std::format("{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}", r() & 0xffffffff, r() & 0xffff, r() & 0xfff, r() & 0xfff, r() & 0xffffffffffff); };
  if (i % 3 == 0)
    return std::format(R"({{"ts":{},"request_id":"{}","method":"{}","path":"/api/v1/orders/{}","status":{},"duration_ms":{}.{},"bytes":{},"client_ip":"{}.{}.{}.{}","session":"{}"}})",
                       1798600000000 + i * 7, hex(), r() % 4 ? "GET" : "POST", r() % 1000000, r() % 5 ? 200 : 404, r() % 300, r() % 1000, r() % 50000, r() % 256, r() % 256, r() % 256, r() % 256, hex());
  std::string items;
  for (auto n = r() % 4 + 1; n; --n) items += std::format(R"({}{{"sku":"SKU-{:06}","quantity":{},"unit_price":{}.{:02},"currency":"EUR"}})", items.empty() ? "" : ",", r() % 100000, r() % 5 + 1, r() % 200, r() % 100);
  return std::format(R"({{"event_id":"{}","type":"order.created","occurred_at":"2026-12-30T{:02}:{:02}:{:02}.{:03}Z","customer":{{"id":{},"email":"user{}@example.com","country":"DE"}},"items":[{}],"status":"pending"}})",
                     hex(), r() % 24, r() % 60, r() % 60, r() % 1000, r() % 10000000, r() % 1000000, items);
}
std::string noise(std::uint64_t i, std::size_t n) {
  std::mt19937_64 r(i);
  std::string s(n, '\0');
  for (auto& c : s) c = static_cast<char>(r());
  return s;
}
LogConfig config(std::size_t segment) {
  LogConfig l;
  l.crypt = rtest::maybe_crypt();
  l.segment_bytes = segment;
  l.fsync = FsyncPolicy::never;
  l.index_interval = 256;
  l.read_chunk_bytes = 4096;
  return l;
}
void fill(Log& log, std::uint64_t from, std::uint64_t to, const std::function<std::string(std::uint64_t)>& text = event) {
  for (auto i = from; i < to; ++i) {
    Message m;
    m.subject = "s";
    m.key = "key" + std::to_string(i % 1000);
    m.payload = text(i);
    m.timestamp_ms = 1000 + static_cast<std::int64_t>(i);
    CHECK_EQ(log.append(m), i);
  }
}
void check(const Log& log, std::uint64_t to, const std::function<std::string(std::uint64_t)>& text = event) {
  CHECK_EQ(log.end_offset(), to);
  for (auto at = log.start_offset(); at < to;) {
    auto ms = log.read(at, 1000, 1 << 20);
    CHECK(!ms.empty());
    for (auto& m : ms) {
      CHECK_EQ(m.offset, at);
      CHECK(m.payload == text(at));
      ++at;
    }
  }
}
const Rewrite kPack{false, Codec::lz4, nullptr};
int pack(Log& log) {
  log.flush();
  int n = 0;
  while (log.rewrite_segment(kPack)) ++n;
  return n;
}
}  // namespace

TEST("compression/LZ4 blocks: round trips, the limit, and damaged input that is never read or written past its end") {
  Lz4Encoder lz4;
  std::mt19937_64 r(7);
  std::uint64_t damaged = 0;
  for (int i = 0; i < 4000; ++i) {
    std::size_t len = r() % 4 ? r() % 3000 + 1 : r() % 65536 + 1;
    unsigned alphabet = r() % 4 ? r() % 20 + 1 : 256;
    std::string d;
    while (d.size() < len) {
      if (!d.empty() && r() % 3) {
        auto off = r() % d.size() + 1, n = r() % (r() % 5 ? 40 : 900);
        for (std::size_t k = 0; k < n; ++k) d += d[d.size() - off];
      } else {
        for (auto k = r() % 20 + 1; k; --k) d += static_cast<char>(r() % alphabet);
      }
    }
    d.resize(len);
    std::string b = "before";
    CHECK(lz4.encode(d, b, 1 << 20));
    CHECK(b.starts_with("before"));
    b.erase(0, 6);
    auto decode = [](const std::string& block, std::size_t size) -> std::optional<std::string> {
      // Exact allocations: the sanitizers see one byte too many.
      std::unique_ptr<char[]> in(new char[block.size()]), out(new char[size]);
      std::memcpy(in.get(), block.data(), block.size());
      if (!lz4_decode({in.get(), block.size()}, out.get(), size)) return std::nullopt;
      return std::string(out.get(), size);
    };
    CHECK(decode(b, len) == d);
    CHECK(!decode(b, len + 1));
    if (len > 1) CHECK(!decode(b, len - 1));
    // The decoder for blocks of Kafka clients was written on its own, and agrees.
    std::string frame("\x04\x22\x4D\x18\x60\x40\x00", 7);
    Writer(frame).fixed(static_cast<std::uint32_t>(b.size()));
    frame += b + std::string(4, '\0');
    CHECK(lz4_decompress(frame, 1 << 20) == d);
    std::string none = "x";
    CHECK(!lz4.encode(d, none, b.size() - 1));
    CHECK_EQ(none, std::string("x"));
    for (int k = 0; k < 6; ++k) {
      auto x = b;
      for (auto m = r() % 4 + 1; m && !x.empty(); --m) {
        auto at = r() % x.size();
        switch (r() % 4) {
          case 0: x[at] = static_cast<char>(r()); break;
          case 1: x.erase(at, r() % 5 + 1); break;
          case 2: x.insert(at, 1, static_cast<char>(r())); break;
          default: x.resize(at);
        }
      }
      (void)decode(x, r() % 3 ? len : r() % len + 1);  // may be another valid block; must stay inside
      ++damaged;
    }
  }
  CHECK_EQ(damaged, 24'000u);
  std::string out;
  CHECK(!lz4.encode("", out, 100));
  CHECK(!lz4.encode(std::string(65537, 'a'), out, 1 << 20));
  char to[1];
  CHECK(!lz4_decode("", to, 0));
}

TEST("compression/a log of JSON events takes at most 40 % of the space; reads, times, restarts, compaction and retention go on") {
  rtest::TempDir d;
  auto cfg = config(1 << 20);
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 20'000);
  log->flush();
  auto before = log->size_bytes(), active = std::uint64_t{0};
  auto segments = log->segment_count();
  CHECK(segments > 5);
  CHECK_EQ(pack(*log), static_cast<int>(segments) - 1);  // never the one that is written to
  CHECK_EQ(pack(*log), 0);
  auto info = log->coding_info();
  CHECK_EQ(info.compressed, segments - 1);
  active = log->size_bytes() - info.disk;
  auto share = static_cast<double>(info.disk) / static_cast<double>(before - active);
  std::printf("    closed segments: %.1f %% of %llu bytes\n", share * 100, static_cast<unsigned long long>(before - active));
  CHECK(share <= 0.40);
  CHECK_EQ(logs_size(d.path), log->size_bytes());
  auto all = [&](std::uint64_t to) {
    check(*log, to);
    for (auto at = log->start_offset(); at < to; at += 97) {
      auto ms = log->read(at, 1);
      CHECK(ms.size() == 1 && ms[0].offset == at && ms[0].payload == event(at));
    }
    CHECK_EQ(*log->offset_for_timestamp(1000 + 12'345), 12'345u);
    auto v = log->verify();
    CHECK(v.ok());
    CHECK_EQ(v.records, to - log->start_offset());
  };
  all(20'000);
  log.reset();
  log = Log::open(d.path, cfg);
  all(20'000);
  log.reset();
  for (auto& e : fs::directory_iterator(d.path))
    if (e.path().extension() == ".idx") fs::remove(e.path());
  log = Log::open(d.path, cfg);
  all(20'000);
  CHECK_EQ(log->coding_info().compressed, info.compressed);
  fill(*log, 20'000, 20'600);
  all(20'600);
  // Retention counts what the files take.
  auto size = log->size_bytes();
  log->set_retention(size - 1, 0);
  CHECK_EQ(log->enforce_retention(now_ms()), 1u);
  CHECK(log->size_bytes() < size);
  log->set_retention(0, 0);
  auto start = log->start_offset();
  CHECK(start > 0 && start < 12'000);
  all(20'600);
  // Compaction reads compressed segments; what it writes is compressed again later. The last 1000
  // events, those that stay, begin in a closed segment.
  CHECK(log->compact() > 10'000);
  CHECK(log->verify().ok());
  // Encrypted files are longer, segments end earlier, and all of the last 1000 may be in the active one.
  CHECK(pack(*log) > 0 || !rtest::key_file().empty());
  std::set<std::string> keys;
  for (std::uint64_t at = log->start_offset(); at < 20'600;) {
    auto ms = log->read(at, 1000);
    CHECK(!ms.empty());
    for (auto& m : ms) {
      CHECK(m.payload == event(m.offset));
      keys.insert(m.key), at = m.offset + 1;
    }
  }
  CHECK_EQ(keys.size(), 1000u);
}

TEST("compression/what does not get smaller is left as it is") {
  rtest::TempDir d;
  auto log = Log::open(d.path, config(300'000));
  auto text = [](std::uint64_t i) { return noise(i, 3000); };
  fill(*log, 0, 400, text);
  auto before = image(d.path);
  CHECK_EQ(pack(*log), 0);
  log->flush();
  for (auto& [f, s] : image(d.path))
    if (before.contains(f) && f.ends_with(".log")) CHECK(s == before[f]);
  check(*log, 400, text);
  // Half and half: only the blocks that shrink are compressed.
  auto mixed = [](std::uint64_t i) { return i / 20 % 10 ? event(i) : noise(i, 3000); };
  rtest::TempDir e;
  log = Log::open(e.path, config(300'000));
  fill(*log, 0, 2000, mixed);
  CHECK(pack(*log) > 2);
  check(*log, 2000, mixed);
  CHECK(log->verify().ok());
}

TEST("compression/every changed byte of a compressed segment is noticed") {
  rtest::TempDir d;
  auto cfg = config(100'000);
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 500);
  CHECK(pack(*log) > 0);
  log.reset();
  auto file = d.path / Segment::file_name(0, ".log");
  auto whole = slurp(file);
  log = Log::open(d.path, cfg);
  std::uint64_t end = 0;
  for (std::uint64_t o = 0; o < 500; ++o)
    if (o == log->read(o, 1).at(0).offset) end = o;
  CHECK_EQ(end, 499u);
  int tried = 0, noticed = 0, wrong = 0;
  auto with = [&](std::size_t i, char c) {
    std::fstream f(file, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(static_cast<std::streamoff>(i));
    f.put(c);
  };
  for (std::size_t i = 0; i < whole.size(); ++i) {
    with(i, static_cast<char>(whole[i] ^ (1 << i % 8)));
    ++tried;
    noticed += !log->verify().ok();
    if (i % 16 == 0 && i >= CodedFile::kHeader) {  // and no read gives anything else than what was written
      for (std::uint64_t o = 0; o < 200; o += 10) try {
          wrong += log->read(o, 1).at(0).payload != event(o);
        } catch (const std::exception&) {
        }
    }
    with(i, whole[i]);
  }
  std::printf("    %d of %d changed bytes noticed\n", noticed, tried);
  CHECK_EQ(noticed, tried);
  CHECK_EQ(wrong, 0);
  CHECK(log->verify().ok());
  check(*log, 500);
}

TEST("compression/a rewrite that ends at any point: the old or the new file, never both and never neither") {
  rtest::TempDir d, e;
  auto cfg = config(100'000);
  {
    auto log = Log::open(d.path, cfg);
    fill(*log, 0, 800);
    log->flush();
  }
  auto old = image(d.path);
  fs::copy(d.path, e.path, fs::copy_options::recursive | fs::copy_options::overwrite_existing);
  {
    auto log = Log::open(e.path, cfg);
    CHECK(log->rewrite_segment(kPack));
  }
  auto packed = image(e.path);
  const std::string first = Segment::file_name(0, ".log"), idx = Segment::file_name(0, ".idx");
  CHECK(packed[first].size() < old[first].size() / 2);
  auto open = [&](const std::map<std::string, std::string>& files) {
    fs::remove_all(e.path);
    fs::create_directories(e.path);
    for (auto& [f, s] : files) put(e.path / f, s);
    auto log = Log::open(e.path, cfg);
    check(*log, 800);
    CHECK(log->verify().ok());
    CHECK(!fs::exists(e.path / (first + ".tmp")));
    log->rewrite_segment(kPack);
    check(*log, 800);
  };
  auto& whole = packed[first];
  for (std::size_t n = 0; n <= whole.size(); n += n + 97 > whole.size() && n < whole.size() ? whole.size() - n : 97) {
    auto at = old;  // the copy is there up to some byte
    at[first + ".tmp"] = whole.substr(0, n);
    open(at);
  }
  auto at = old;
  at.erase(idx);
  at[first + ".tmp"] = whole;
  open(at);  // before the rename
  at.erase(first + ".tmp");
  at[first] = whole;
  open(at);  // after it
  at[idx] = old[idx];
  open(at);  // the removal of the old index did not reach the disk
  at[idx] = packed[idx].substr(0, packed[idx].size() / 2);
  open(at);
  at[idx] = packed[idx];
  open(at);
}

TEST("compression/payloads written once: segments that the Raft log needs keep their places, also in held/") {
  rtest::TempDir d;
  auto log = Log::open(d.path, config(200'000));
  std::vector<Block> blocks;
  std::uint64_t n = 0;
  auto body = [](std::uint64_t i) { return event(i) + event(i + 7) + event(i + 9); };
  for (std::uint64_t index = 1; index <= 200; ++index) {
    std::vector<Message> ms(8);
    std::vector<std::string_view> ps;
    std::vector<PayloadAt> at;
    for (std::size_t i = 0; i < ms.size(); ++i) ms[i].payload = body(n + i), ps.push_back(ms[i].payload);
    auto b = log->write_block(ps, index);
    auto pos = b.pos;
    for (auto& m : ms) at.push_back({b.segment, pos}), pos += m.payload.size();
    CHECK_EQ(log->append(ms, false, at), n);
    n += ms.size();
    blocks.push_back(b);
  }
  auto blocks_right = [&](std::size_t from) {
    for (auto i = from; i < blocks.size(); ++i) {
      std::string got, want;
      log->read_block(blocks[i], i + 1, got);
      for (std::uint64_t k = 0; k < 8; ++k) want += body(i * 8 + k);
      CHECK(got == want);
    }
  };
  auto before = log->size_bytes();
  CHECK(pack(*log) > 3);
  CHECK(log->size_bytes() < before / 2);
  blocks_right(0);
  check(*log, n, body);
  log->set_retention(log->size_bytes() / 2, 0);
  CHECK(log->enforce_retention(now_ms()) > 0);
  CHECK(fs::exists(d.path / "held"));
  blocks_right(0);
  log.reset();
  log = Log::open(d.path, config(200'000));
  blocks_right(20);
  log->release_blocks(200);
  CHECK(fs::is_empty(d.path / "held"));
  check(*log, n, body);
  CHECK(log->verify().ok());
}

TEST("compression/tiering: what moves is compressed, with a setting that comes before or after") {
  rtest::TempDir d, t;
  auto cfg = config(100'000);
  cfg.tier_dir = t.path / "far";
  cfg.tier_after_bytes = 1;
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 2000);
  log->flush();
  auto before = log->size_bytes();
  CHECK(log->move_segment(now_ms()));  // as it is
  auto plain = logs_size(t.path);
  while (log->move_segment(now_ms(), Codec::lz4)) {}
  CHECK(log->tier_info().segments > 5);
  CHECK(logs_size(t.path) - plain < (before - plain) * 4 / 10);
  auto same = [&] {
    check(*log, 2000);
    CHECK(log->verify().ok());
    for (std::uint64_t o = 0; o < 2000; o += 77) CHECK(log->read(o, 1).at(0).payload == event(o));
  };
  same();
  log.reset();
  log = Log::open(d.path, cfg);
  same();
  CHECK_EQ(log->size_bytes(), logs_size(d.path) + logs_size(t.path));
}

TEST("compression/an almost full disk: nothing is written twice, and segments still move away") {
  rtest::TempDir d, t;
  auto cfg = config(100'000);
  cfg.tier_dir = t.path / "far";
  cfg.tier_after_bytes = 1;
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 2000);
  log->flush();
  struct Full {
    Full() { test_disk_full = true; }
    ~Full() { test_disk_full = false; }
  } full;
  Rewrite what;
  what.codec = Codec::lz4;
  bool refused = false;
  try {
    log->rewrite_segment(what);
  } catch (const std::runtime_error&) {
    refused = true;
  }
  CHECK(refused);
  CHECK_EQ(log->coding_info().compressed, 0u);
  while (log->move_segment(now_ms(), Codec::lz4)) {}
  CHECK(log->tier_info().segments > 5);
  check(*log, 2000);
  CHECK(log->verify().ok());
}

TEST("compression/a node: per stream and by default, while it runs, with readers, writers, purge, deletion and a backup") {
  rtest::TempDir out;
  TestNode n([&](Config& c) {
    c.auth_required = false;
    c.segment_bytes = 200'000;
    c.backup_dir = out.str();
    c.storage_compression = "off";  // also with RSTRATIX_TEST_COMPRESS=1: it is turned on below
    c.retention_check_ms = 100;
  });
  CHECK(!n.rt->broker().set_config("storage_compression", "zip").has_value());
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o));
  auto create = [&](const std::string& name, const std::string& compression) {
    json::object cfg{{"name", name}};
    if (!compression.empty()) cfg["compression"] = compression;
    return c->admin({{"op", "stream.create"}, {"config", cfg}});
  };
  CHECK(!create("bad", "zip").has_value());
  auto format = [&] { return slurp(n.dir.path / "FORMAT"); };
  if (rtest::key_file().empty()) CHECK_EQ(format(), std::string("rstratix-storage 1\n"));
  REQUIRE_OK(create("on", "lz4"));
  REQUIRE_OK(create("off", "off"));
  REQUIRE_OK(create("default", ""));
  std::atomic<bool> stop{false};
  std::atomic<std::uint64_t> sent{0};
  std::string failed;
  std::thread load([&] {
    try {
      auto mine = REQUIRE_OK(client::Client::connect(o));
      for (std::uint64_t i = 0; !stop; i += 100) {
        for (auto* s : {"on", "off", "default"}) {
          std::vector<Message> ms(100);
          for (std::uint64_t k = 0; k < 100; ++k) ms[k].payload = event(i + k);
          REQUIRE_OK(mine->publish_batch(s, std::move(ms)));
        }
        sent = i + 100;
      }
    } catch (const std::exception& e) {
      failed = e.what();
    }
  });
  std::thread reader([&] {
    try {
      auto mine = REQUIRE_OK(client::Client::connect(o));
      std::uint64_t at = 0;
      while (!stop) {
        auto ms = REQUIRE_OK(mine->fetch("on", 0, at, 500, 1 << 20));
        for (auto& m : ms) {
          if (m.offset != at || m.payload != event(at)) throw rtest::Failure("wrong message at " + std::to_string(at));
          ++at;
        }
        if (ms.empty()) at = at > 3000 ? at - 3000 : 0;  // back into closed segments
      }
    } catch (const std::exception& e) {
      failed = e.what();
    }
  });
  struct Join {  // also when a check fails
    std::atomic<bool>& stop;
    std::thread &a, &b;
    ~Join() {
      stop = true;
      if (a.joinable()) a.join();
      if (b.joinable()) b.join();
    }
  } join{stop, load, reader};
  auto info = [&](const std::string& s) { return n.rt->broker().stream(s)->info(); };
  auto packed = [&](const std::string& s) { auto i = info(s); return i.contains("compressed_bytes"); };
  CHECK(rtest::eventually([&] { return packed("on") || !failed.empty(); }, 30s));
  CHECK_EQ(format(), std::string("rstratix-storage 4\n"));  // before the first such file
  CHECK(!packed("off") && !packed("default"));
  REQUIRE_OK(n.rt->broker().set_config("storage_compression", "lz4"));
  CHECK(rtest::eventually([&] { return packed("default") || !failed.empty(); }, 30s));
  CHECK(!packed("off"));
  REQUIRE_OK(c->admin({{"op", "backup.create"}, {"name", "b"}}));
  json::object st;
  CHECK(rtest::eventually([&] { st = REQUIRE_OK(c->admin({{"op", "backup.status"}})).as_object(); return st["state"] == "done" || st["state"] == "failed"; }, 60s));
  CHECK_EQ(st["state"].as_string(), "done");
  // Changes and deletions do not wait for a rewrite that is slow on purpose.
  REQUIRE_OK(n.rt->broker().set_config("storage_rewrite_mb_per_s", "1"));
  auto t0 = std::chrono::steady_clock::now();
  auto took = [&](const char* what) {
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    std::printf("    %s after %lld ms\n", what, static_cast<long long>(ms));
    return ms;
  };
  REQUIRE_OK(c->admin({{"op", "stream.update"}, {"config", {{"name", "off"}, {"compression", "lz4"}}}}));
  took("compression on");
  std::this_thread::sleep_for(300ms);
  REQUIRE_OK(c->admin({{"op", "stream.update"}, {"config", {{"name", "off"}, {"compression", "off"}}}}));
  took("compression off");
  REQUIRE_OK(c->admin({{"op", "stream.delete"}, {"name", "default"}}));
  CHECK(took("deleted") < 2500);
  stop = true;  // the writer ends with an error for the deleted stream, or before
  load.join();
  reader.join();
  CHECK(failed.empty() || failed.contains("default"));
  auto all = [&](Broker& b, const std::string& name, std::uint64_t least) {
    auto s = b.stream(name);
    std::uint64_t at = 0;
    while (at < s->end_offset(0))
      for (auto& m : REQUIRE_OK(s->fetch(0, at, 1000, 1 << 20))) {
        CHECK_EQ(m.offset, at);
        CHECK(m.payload == event(at));
        ++at;
      }
    CHECK(at >= least);
    CHECK(s->verify().ok());
  };
  all(n.rt->broker(), "on", sent);
  all(n.rt->broker(), "off", sent);
  c.reset();
  n.rt->stop();
  n.rt.reset();
  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  all(n.rt->broker(), "on", sent);
  all(n.rt->broker(), "off", sent);
  auto to = out.path / "restored";
  REQUIRE_OK(ops::verify_backup(out.path / "b"));
  REQUIRE_OK(ops::restore_backup(out.path / "b", to));
  auto cfg = n.cfg;
  cfg.data_dir = to.string();
  node::Runtime r(cfg);
  r.start();
  all(r.broker(), "on", 1);
  all(r.broker(), "default", 1);
  r.stop();
}

TEST("compression/a cluster: nodes stop, come back and start empty while segments are compressed; the copies stay the same") {
  Trio t(60, [&](Config& c, int i) {
    c.storage_compression = i == 1 ? "off" : "lz4";  // one of them without
    c.segment_bytes = 200'000;
    c.retention_check_ms = 100;
    c.replication_write_once = true;
  });
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 2}, {"leaders", 2}, {"replicas", 3}}}}));
  std::uint64_t n = 0;
  auto send = [&](int batches) {
    for (int b = 0; b < batches; ++b) {
      std::vector<Message> ms(50);
      for (auto& m : ms) m.msg_id = "m" + std::to_string(n), m.key = std::to_string(n), m.payload = event(n) + event(n + 1) + event(n + 2) + event(n + 3), ++n;
      CHECK(rtest::eventually([&] { return c->publish_batch("s", ms).has_value(); }, 30s));
    }
  };
  auto packed = [&](int i) { return t.stream(i, "s")->info().contains("compressed_bytes"); };
  send(60);
  CHECK(rtest::eventually([&] { return packed(0) && packed(2); }, 30s));
  CHECK(!packed(1));
  for (int down : {0, 2, 1}) {
    t.stop(down);
    send(20);
    if (down == 2) {
      fs::remove_all(t.dirs[2].path);
      fs::create_directories(t.dirs[2].path);
    }
    t.start(down);
    // A node that starts empty does not count before it has everything: until then the next one must not stop.
    if (down == 2) CHECK(t.converged("s"));
    send(20);
  }
  CHECK(t.converged("s"));
  CHECK(rtest::eventually([&] { return packed(0) && packed(2); }, 30s));
  CHECK(t.converged("s"));
  std::set<std::string> have;
  for (int i = 0; i < 3; ++i) {
    auto s = t.stream(i, "s");
    CHECK(s->verify().ok());
    for (std::uint32_t p = 0; p < 2; ++p)
      for (std::uint64_t at = 0; at < s->end_offset(p);)
        for (auto& m : REQUIRE_OK(s->fetch(p, at, 1000, 1 << 20))) {
          at = m.offset + 1;
          auto k = std::stoull(m.msg_id.substr(1));
          CHECK(m.payload == event(k) + event(k + 1) + event(k + 2) + event(k + 3));
          have.insert(m.msg_id);
        }
  }
  CHECK_EQ(have.size(), n);
}

TEST("compression/with encryption: compressed first, then encrypted; a new key keeps it compressed") {
  rtest::TempDir d;
  auto cfg = config(200'000);
  cfg.crypt = {Keyring::of({std::string(64, 'a')}), true};
  auto log = Log::open(d.path, cfg);
  fill(*log, 0, 3000);
  CHECK(pack(*log) > 3);
  auto i = log->coding_info();
  CHECK(i.plain == 0 && i.compressed > 3 && i.disk * 10 < i.logical * 4);
  check(*log, 3000);
  for (auto& [f, s] : image(d.path)) CHECK(!s.contains("order.created") && !s.contains("request_id"));
  log.reset();
  cfg.crypt = {Keyring::of({std::string(64, 'b'), std::string(64, 'a')}), true};
  log = Log::open(d.path, cfg);
  while (log->rewrite_segment()) {}
  auto k = log->coding_info();
  CHECK(k.old_key == 0 && k.compressed >= i.compressed && k.disk * 10 < k.logical * 4);
  check(*log, 3000);
  log.reset();
  cfg.crypt = {};
  bool threw = false;
  try {
    (void)Log::open(d.path, cfg);
  } catch (const KeyMissing&) {
    threw = true;
  }
  CHECK(threw);
}
