// Large payloads of replicated queues and streams, written once per node: into the partition's
// file, with the Raft log saying where (storage::Log::write_block, raft::BlockSink).
#include <fstream>
#include <random>
#include <set>

#include "encrypted.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/raft/storage.hpp"
#include "rstratix/storage/capture.hpp"
#include "rstratix/storage/log.hpp"
#include "trio_fixture.hpp"

using namespace trio;
using namespace rstratix::storage;
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
std::string text(std::uint64_t i, std::size_t n) {
  auto s = std::to_string(i) + ":";
  std::mt19937_64 rng(i);
  while (s.size() < n) s.push_back(static_cast<char>('a' + rng() % 26));
  return s;
}
LogConfig config(std::size_t segment) {
  LogConfig c;
  c.crypt = rtest::maybe_crypt();
  c.segment_bytes = segment;
  c.fsync = FsyncPolicy::never;
  c.index_interval = 256;
  c.read_chunk_bytes = 4096;
  return c;
}
Message message(std::uint64_t i, std::size_t n, const std::string& key = {}) {
  Message m;
  m.subject = "s";
  m.key = key;
  m.payload = text(i, n);
  m.timestamp_ms = 1000 + static_cast<std::int64_t>(i);
  return m;
}
// As a replicated group does it: the payloads when the entry is written, the messages later.
struct Entry {
  std::vector<Message> ms;
  std::vector<PayloadAt> at;
};
Entry write(Log& log, std::uint64_t index, std::uint64_t from, int n, std::size_t size, const std::string& key = {}) {
  Entry e;
  std::vector<std::string_view> ps;
  for (int i = 0; i < n; ++i) e.ms.push_back(message(from + static_cast<std::uint64_t>(i), i % 5 == 4 ? 20 : size, key));  // every fifth is small and has no place
  for (int i = 0; i < n; ++i)
    if (i % 5 != 4) ps.push_back(e.ms[static_cast<std::size_t>(i)].payload);
  auto b = log.write_block(ps, index);
  auto pos = b.pos;
  for (int i = 0; i < n; ++i) {
    e.at.push_back(i % 5 != 4 ? PayloadAt{b.segment, pos} : PayloadAt{});
    if (i % 5 != 4) pos += e.ms[static_cast<std::size_t>(i)].payload.size();
  }
  return e;
}
void read_all(const Log& log, std::uint64_t from, std::uint64_t to, std::size_t size, std::size_t max_bytes = 1 << 20) {
  for (auto at = from; at < to;) {
    auto ms = log.read(at, 1000, max_bytes);
    CHECK(!ms.empty());
    for (auto& m : ms) {
      CHECK_EQ(m.offset, at);
      CHECK(m.payload == text(at, at % 5 == 4 ? 20 : size));
      ++at;
    }
  }
}
std::uint64_t disk(const fs::path& dir) {
  std::uint64_t n = 0;
  for (auto& e : fs::recursive_directory_iterator(dir))
    if (e.is_regular_file()) n += e.file_size();
  return n;
}
}  // namespace

TEST("write once/the log: read from anywhere, reopen, verify; several entries under way; what does not fit is written again") {
  for (std::size_t segment : {20'000u, 300'000u, 64u << 20}) {
    rtest::TempDir d;
    auto log = Log::open(d.path, config(segment));
    std::uint64_t n = 0;
    std::deque<Entry> way;
    for (std::uint64_t i = 1; i <= 60; ++i) {
      way.push_back(write(*log, i, (i - 1) * 10, 10, 3000));
      if (i % 7 == 0) {  // small ones are decided between them, as an entry of their own
        while (!way.empty()) {
          CHECK_EQ(log->append(way.front().ms, false, way.front().at), n);
          n += 10;
          way.pop_front();
        }
      }
    }
    while (!way.empty()) log->append(way.front().ms, false, way.front().at), n += 10, way.pop_front();
    CHECK_EQ(log->end_offset(), 600u);
    auto check = [&] {
      read_all(*log, 0, n, 3000);
      read_all(*log, 0, n, 3000, 5000);
      for (std::uint64_t at = 0; at < n; at += 13) CHECK(log->read(at, 1).at(0).payload == text(at, at % 5 == 4 ? 20 : 3000));
      CHECK_EQ(*log->offset_for_timestamp(1000 + 333), 333u);
      auto v = log->verify();
      CHECK(v.ok());
      CHECK_EQ(v.records, n);
    };
    check();
    if (segment > 1'000'000) CHECK(disk(d.path) < 480 * 3000 * 11 / 10);  // once, not twice
    log.reset();
    log = Log::open(d.path, config(segment));
    check();
    fs::remove_all(d.path / "none");
    for (auto& e : fs::directory_iterator(d.path))  // without the index files
      if (e.path().extension() == ".idx") fs::remove(e.path());
    log.reset();
    log = Log::open(d.path, config(segment));
    check();
  }
}

TEST("write once/the log: cut off at any byte, damaged at any byte: what is left is right") {
  rtest::TempDir d;
  auto cfg = config(1 << 20);
  cfg.crypt = {};  // encrypted: tests/test_encryption.cpp
  {
    auto log = Log::open(d.path, cfg);
    for (std::uint64_t i = 1; i <= 2; ++i) {
      auto e = write(*log, i, (i - 1) * 5, 5, 100);
      log->append(e.ms, false, e.at);
    }
  }
  auto file = d.path / Segment::file_name(0, ".log");
  std::string whole;
  {
    std::ifstream in(file, std::ios::binary);
    whole.assign(std::istreambuf_iterator<char>(in), {});
  }
  std::uint64_t last = 0;
  auto put = [&](const std::string& s) { std::ofstream(file, std::ios::binary | std::ios::trunc) << s; };
  for (std::size_t n = 0; n <= whole.size(); ++n) {
    put(whole.substr(0, n));
    auto log = Log::open(d.path, cfg);
    auto end = log->end_offset();
    CHECK(end >= last && end <= last + 1);
    last = end;
    read_all(*log, 0, end, 100);
  }
  CHECK_EQ(last, 10u);
  for (std::size_t i = 0; i < whole.size(); ++i) {
    auto bad = whole;
    bad[i] = static_cast<char>(bad[i] ^ 0x10);
    put(bad);
    auto log = Log::open(d.path, cfg);
    CHECK(log->end_offset() < 10);
    read_all(*log, 0, log->end_offset(), 100);
  }
  // Damage that comes later is noticed when it is read, and what precedes it is given.
  put(whole);
  auto log = Log::open(d.path, cfg);
  auto at = whole.find(text(6, 100));
  {
    std::fstream f(file, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(static_cast<std::streamoff>(at + 50));
    f.put('!');
  }
  read_all(*log, 0, 5, 100, 1);
  bool threw = false;
  try {
    (void)log->read(6, 1);
  } catch (const std::exception&) {
    threw = true;
  }
  CHECK(threw);
}

TEST("write once/the log: a file that the Raft log needs outlives retention, removal, compaction and tiering") {
  for (int how = 0; how < 4; ++how) {
    rtest::TempDir d, tier;
    auto cfg = config(8'000);
    if (how == 3) cfg.tier_dir = tier.path / "t", cfg.tier_after_bytes = 1;
    auto log = Log::open(d.path, cfg);
    std::vector<std::pair<Block, std::string>> blocks;
    for (std::uint64_t i = 1; i <= 8; ++i) {
      std::string p = text(i, 5000);
      std::string_view v = p;
      auto b = log->write_block({&v, 1}, i);
      std::vector<Message> ms{message(i, 5000, "same key")};
      PayloadAt at{b.segment, b.pos};
      log->append(ms, false, {&at, 1});
      blocks.emplace_back(b, p);
    }
    log->flush();
    auto readable = [&](std::size_t i) {
      std::string out;
      try {
        log->read_block(blocks[i].first, i + 1, out);
      } catch (const std::exception&) {
        return false;
      }
      return out == blocks[i].second;
    };
    log->release_blocks(2);
    if (how == 0) {
      log->set_retention(1, 0);
      CHECK(log->enforce_retention(now_ms()) > 3);
    }
    if (how == 1) CHECK(log->truncate_prefix(8) > 3);
    if (how == 2) CHECK(log->compact() > 3);
    if (how == 3)
      while (log->move_segment(now_ms())) {}
    for (std::size_t i = 2; i < 8; ++i) CHECK(readable(i));
    CHECK(fs::exists(d.path / "held"));
    log.reset();
    log = Log::open(d.path, cfg);  // as after a restart: the Raft log is read, then says what it needs
    for (std::size_t i = 3; i < 8; ++i) CHECK(readable(i));
    log->release_blocks(3);
    if (how != 3) CHECK(!readable(2) || log->start_offset() <= 2);
    log->release_blocks(8);
    CHECK(fs::is_empty(d.path / "held"));
    if (how == 2 || how == 3) {
      auto ms = log->read(0, 100);
      CHECK(!ms.empty());
      for (auto& m : ms) CHECK(m.payload == text(m.offset + 1, 5000));
      CHECK_EQ(ms.back().offset, 7u);
    }
    CHECK(log->verify().ok());
  }
}

namespace {
struct Sink final : raft::BlockSink {
  std::unique_ptr<Log> log;
  std::map<std::uint64_t, std::vector<Placed>> where;
  std::vector<Piece> pieces(const std::string& e) override {
    if (e.size() < 1000) return {};
    return {{0, 10, 300}, {0, 400, e.size() - 450}};  // two pieces, with bytes before, between and after
  }
  Block write(std::uint32_t, std::span<const std::string_view> p, std::uint64_t i) override { return log->write_block(p, i); }
  void read(std::uint32_t, const Block& b, std::uint64_t i, std::string& out) override { log->read_block(b, i, out); }
  void start_flush() override { log->start_block_flush(); }
  void flush() override { log->flush_blocks(); }
  void placed(std::uint64_t i, std::vector<Placed> p) override { where[i] = std::move(p); }
  void dropped_from(std::uint64_t i) override { where.erase(where.lower_bound(i), where.end()); }
  void release(std::uint64_t i) override { log->release_blocks(i); }
};
}  // namespace

TEST("write once/the Raft log: entries come back whole; a block that is not complete ends the log, not the vote") {
  rtest::TempDir d;
  auto data = d.path / "p", rdir = d.path / "raft";
  auto open = [&](Sink& s) {
    s.log = Log::open(data, config(1 << 20));
    return raft::DiskStorage::open(rdir.string(), true, &s, rtest::maybe_crypt());
  };
  auto entry = [](std::uint64_t term, std::uint64_t i) {
    raft::Entry e;
    e.term = term, e.index = i, e.data = text(term * 1000 + i, i % 3 ? 150'000 : 100);
    return e;
  };
  std::vector<std::uint64_t> sizes;
  {
    Sink s;
    auto st = open(s);
    st->load();
    for (std::uint64_t i = 1; i <= 9; ++i) {
      raft::Ready r;
      r.entries = {entry(1, i)};
      r.hard_state = raft::HardState{1, 2, i - 1};
      st->save(r);
      sizes.push_back(fs::file_size(data / Segment::file_name(0, ".log")));
    }
    raft::Ready r;  // another leader replaces the last two
    r.entries = {entry(2, 8), entry(2, 9), entry(2, 10)};
    r.hard_state = raft::HardState{2, 3, 7};
    st->save(r);
    CHECK(st->bytes() < 5'000);
    st->compact(4, 1, {1, 2, 3}, {}, "snap");
  }
  auto check = [&](std::uint64_t last) {
    Sink s;
    auto st = open(s);
    auto got = st->load();
    CHECK_EQ(got.hard_state.term, 2u);
    CHECK_EQ(got.hard_state.vote, 3u);
    CHECK_EQ(got.entries.size(), last - 4);
    for (auto& e : got.entries) {
      CHECK(e.data == entry(e.index >= 8 ? 2 : 1, e.index).data);
      CHECK_EQ(s.where.contains(e.index), e.index % 3 != 0);
      if (e.index % 3)
        for (auto& p : s.where[e.index]) {
          if (rtest::maybe_crypt().keys) break;
          std::ifstream in(data / Segment::file_name(p.where.segment, ".log"), std::ios::binary);
          in.seekg(static_cast<std::streamoff>(p.where.pos));
          std::string x(20, 0);
          in.read(x.data(), 20);
          CHECK(e.data.substr(p.at, 20) == x);
        }
    }
  };
  check(10);
  fs::resize_file(data / Segment::file_name(0, ".log"), sizes[6] - 1);  // a power failure took the end of block 7
  check(6);
  check(6);  // and it stays so
}

TEST("write once/the Raft log: a write with little in it stays in the log; several entries count together") {
  rtest::TempDir d;
  Sink s;
  s.log = Log::open(d.path / "p", config(1 << 20));
  auto st = raft::DiskStorage::open((d.path / "raft").string(), true, &s, rtest::maybe_crypt());
  st->load();
  std::uint64_t next = 1;
  auto save = [&](int n, std::size_t size) {
    raft::Ready r;
    for (int i = 0; i < n; ++i) {
      raft::Entry e;
      e.term = 1, e.index = next++, e.data = text(e.index, size);
      r.entries.push_back(e);
    }
    r.hard_state = raft::HardState{1, 1, 0};
    st->save(r);
  };
  save(1, 60'000);
  CHECK(s.where.empty());
  save(3, 60'000);
  CHECK_EQ(s.where.size(), 3u);
  CHECK(!s.where.contains(1));
  st.reset();
  st = raft::DiskStorage::open((d.path / "raft").string(), true, &s, rtest::maybe_crypt());
  auto got = st->load();
  CHECK_EQ(got.entries.size(), 4u);
  for (auto& e : got.entries) CHECK(e.data == text(e.index, 60'000));
}

namespace {
void config_large(Config& c) {
  c.segment_bytes = 1 << 20;
  c.replication_snapshot_every = 40;
}
Message big(int k, int i) {
  Message m;
  m.msg_id = std::format("{}-{}", k, i);
  m.key = m.msg_id;
  m.payload = text(static_cast<std::uint64_t>(k * 100'000 + i), i % 7 == 3 ? 50 : 4096);
  return m;
}
bool right(const Message& m) {
  auto dash = m.msg_id.find('-');
  return m.payload == big(std::stoi(m.msg_id.substr(0, dash)), std::stoi(m.msg_id.substr(dash + 1))).payload;
}
}  // namespace

TEST("write once/a cluster with 4 KiB messages: nodes stop and come back, nothing is lost or damaged, and it is written once") {
  std::atomic<bool> once{true};
  Trio t(40, [&](Config& c, int i) {
    config_large(c);
    c.replication_write_once = i != 1 || once;  // node 2 changes its mind in between
  });
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 4}, {"leaders", 2}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "one"}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}, {"dedup_window_ms", 600'000}}}}));
  std::set<std::string> in_s, in_q;
  auto send = [&](int k) {
    std::vector<Message> ms;
    for (int i = 0; i < 60; ++i) ms.push_back(big(k, i));
    for (auto* name : {"s", "one"})
      CHECK(rtest::eventually([&] { return c->publish_batch(name, ms).has_value(); }, 30s));
    // a transaction over all of them
    std::vector<client::Client::TxnItem> items;
    for (int i = 60; i < 80; ++i)
      for (auto* name : {"s", "one", "q"}) items.push_back({name[0] == 'q', name, -1, big(k, i)});
    CHECK(rtest::eventually([&] { return c->publish_txn(items).has_value(); }, 30s));
    for (int i = 0; i < 80; ++i) in_s.insert(big(k, i).msg_id);
    for (int i = 60; i < 80; ++i) in_q.insert(big(k, i).msg_id);
  };
  int k = 0;
  for (int round = 0; round < 6; ++round) {
    int down = round % 3;
    send(k++);
    t.stop(down);
    once = round % 2;
    for (int j = 0; j < 4; ++j) send(k++);
    t.start(down);
    send(k++);
  }
  auto stored = [&](const std::string& name) {
    std::set<std::string> have;
    for (int i = 0; i < 3; ++i) {
      auto s = t.stream(i, name);
      std::set<std::string> mine;
      for (std::uint32_t p = 0; p < s->partition_count(); ++p)
        for (auto at = s->start_offset(p); at < s->end_offset(p);) {
          auto ms = REQUIRE_OK(s->fetch(p, at, 1000, 1 << 20));
          CHECK(!ms.empty());
          for (auto& m : ms) {
            CHECK(right(m));
            mine.insert(m.msg_id);
          }
          at = ms.back().offset + 1;
        }
      if (!i) have = mine;
      CHECK(mine == have);
    }
    return have;
  };
  for (auto* name : {"s", "one"}) {
    CHECK(rtest::eventually([&] {  // also what transactions still have to bring
      std::size_t n = 0;
      auto s = t.stream(0, name);
      for (std::uint32_t p = 0; p < s->partition_count(); ++p) n += s->end_offset(p) - s->start_offset(p);
      return n >= in_s.size();
    }, 30s));
    CHECK(t.converged(name));
    CHECK(stored(name) == in_s);
  }
  // Truncated while the Raft log still needs the files, then a restart that reads it again.
  REQUIRE_OK(c->admin({{"op", "stream.purge"}, {"name", "one"}}));
  send(k++);
  for (int i = 0; i < 3; ++i) t.stop(i), t.start(i);
  t.leader("one");
  CHECK(t.converged("one"));
  CHECK(t.converged("s"));
  CHECK(stored("s") == in_s);
  std::set<std::string> got;
  std::vector<std::unique_ptr<client::Client>> at;  // kept: what a lost connection held is given out again
  for (int i = 0; i < 3; ++i) at.push_back(t.direct(i));
  CHECK(rtest::eventually([&] {
    for (int i = 0; i < 3; ++i) {
      auto x = at[static_cast<std::size_t>(i)]->get("q", 500);
      if (x)
        for (auto& j : *x) {
          CHECK(right(j.msg));
          got.insert(j.msg.msg_id);
        }
    }
    return got.size() >= in_q.size();
  }, 30s));
  CHECK(got == in_q);
}

TEST("write once/the Raft log holds no large payloads, and a backup of one replica restores them") {
  rtest::TempDir out;
  Trio t(10'000, [&](Config& c, int i) {
    c.segment_bytes = 4 << 20;
    c.backup_dir = out.str() + "/b" + std::to_string(i);
  });
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"replicas", 3}}}}));
  std::uint64_t bytes = 0;
  for (int k = 0; k < 40; ++k) {
    std::vector<Message> ms;
    for (int i = 0; i < 50; ++i) ms.push_back(big(k, i)), bytes += ms.back().payload.size();
    REQUIRE_OK(c->publish_batch("s", ms));
  }
  CHECK(t.converged("s"));
  for (int i = 0; i < 3; ++i) {
    auto used = disk(t.dirs[i].path);
    std::printf("    node %d: %.2f bytes on disk for each byte sent\n", i + 1, static_cast<double>(used) / static_cast<double>(bytes));
    CHECK(used < bytes * 13 / 10);
  }
  auto d = t.direct(1);
  REQUIRE_OK(d->admin({{"op", "backup.create"}, {"name", "x"}}));
  CHECK(rtest::eventually([&] { return REQUIRE_OK(d->admin({{"op", "backup.status"}})).as_object()["state"] == "done"; }, 60s));
  auto from = out.path / "b1" / "x", to = out.path / "new";
  REQUIRE_OK(ops::verify_backup(from));
  REQUIRE_OK(ops::restore_backup(from, to, [&](const ops::BackupInfo& x) { ops::make_new_cluster(to / "raft", x.replica, {}, rtest::maybe_crypt()); }));
  std::vector<asio::ip::udp::socket> reserved;
  auto ports = free_ports(2, &reserved);
  Config n;
  rtest::maybe_encrypt(n);
  n.node_id = "new", n.data_dir = to.string();
  n.tcp_host = n.http_host = "127.0.0.1";
  n.tcp_port = static_cast<std::uint16_t>(ports[0]), n.http_port = 0, n.io_threads = 2;
  n.crash_dumps = n.log_stderr = n.auth_required = false;
  n.cluster_secret = "test-secret-0123456789";
  n.replication_id = 2, n.replication_port = static_cast<std::uint16_t>(ports[1]), n.replication_tick_ms = 20;
  n.replication_peers = std::format("2=127.0.0.1:{}", ports[1]), n.replication_clients = std::format("2=127.0.0.1:{}", ports[0]);
  node::Runtime r(n);
  r.start();
  CHECK(rtest::eventually([&] { auto s = r.broker().stream("s"); return s && s->end_offset(0) == 2000; }, 20s));
  auto s = r.broker().stream("s");
  for (std::uint64_t at = 0; at < 2000;) {
    auto ms = REQUIRE_OK(s->fetch(0, at, 1000, 1 << 20));
    CHECK(!ms.empty());
    for (auto& m : ms) CHECK(right(m));
    at = ms.back().offset + 1;
  }
  r.stop();
}
