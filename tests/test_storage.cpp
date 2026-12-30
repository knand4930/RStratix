#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <fstream>
#include <iostream>
#include <thread>

#include "encrypted.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/storage/log.hpp"
#include "rstratix/storage/meta_store.hpp"
#include "rstratix/storage/partition_store.hpp"
#include "rstratix/storage/sync.hpp"
#include "test.hpp"

using namespace rstratix;
using namespace rstratix::storage;
namespace fs = std::filesystem;

namespace {
Message msg(std::string payload, std::string key = {}) {
  Message m;
  m.subject = "s";
  m.payload = std::move(payload);
  m.key = std::move(key);
  return m;
}
LogConfig small() {
  LogConfig c;
  c.crypt = rtest::maybe_crypt();
  c.segment_bytes = 4096;
  c.fsync = FsyncPolicy::never;
  c.index_interval = 256;
  return c;
}
LogConfig tiny() {
  auto c = small();
  c.segment_bytes = 1024;
  return c;
}
fs::path last_segment(const fs::path& dir) {
  fs::path best;
  for (auto& e : fs::directory_iterator(dir))
    if (e.path().extension() == ".log" && (best.empty() || e.path() > best)) best = e.path();
  return best;
}
}  // namespace

TEST("storage/append read across segments") {
  rtest::TempDir d;
  auto log = Log::open(d.path, small());
  for (int i = 0; i < 500; ++i) {
    auto m = msg("payload-" + std::to_string(i));
    CHECK_EQ(log->append(m), static_cast<std::uint64_t>(i));
  }
  CHECK(log->segment_count() >= 3);
  CHECK_EQ(log->end_offset(), 500u);
  auto all = log->read(0, 1000, 1 << 30);
  CHECK_EQ(all.size(), 500u);
  for (int i = 0; i < 500; ++i) CHECK_EQ(all[i].payload, "payload-" + std::to_string(i));
  auto mid = log->read(337, 5, 1 << 20);
  CHECK_EQ(mid.size(), 5u);
  CHECK_EQ(mid.front().offset, 337u);
  // max_bytes respected but always at least one message
  CHECK_EQ(log->read(10, 100, 1).size(), 1u);
  CHECK(log->verify().ok());
}

TEST("storage/batch append is contiguous") {
  rtest::TempDir d;
  auto log = Log::open(d.path, small());
  std::vector<Message> batch;
  for (int i = 0; i < 50; ++i) batch.push_back(msg(std::to_string(i)));
  CHECK_EQ(log->append(batch), 0u);
  CHECK_EQ(batch.back().offset, 49u);
  CHECK_EQ(log->read(0, 100).size(), 50u);
}

TEST("storage/large payloads written in place read back, verify and recover") {
  // Payloads >= 4 KiB go to the file through pwritev (not copied into the record buffer);
  // the records must be byte-identical to the copied form: CRCs verify, recovery keeps them.
  rtest::TempDir d;
  auto cfg = small();
  cfg.segment_bytes = 1 << 20;
  std::vector<std::string> want;
  {
    auto log = Log::open(d.path, cfg);
    std::vector<Message> batch;
    for (int i = 0; i < 40; ++i) {  // mixed sizes in one batch: inline, external, inline, ...
      std::size_t n = i % 3 == 0 ? 10 + i : (i % 3 == 1 ? 4096 + i * 977 : 70'000 + i);
      std::string p(n, '\0');
      for (std::size_t k = 0; k < n; ++k) p[k] = static_cast<char>('a' + (k * 7 + i) % 26);
      want.push_back(p);
      auto m = msg(std::move(p), i % 2 ? "k" + std::to_string(i) : "");
      batch.push_back(std::move(m));
    }
    CHECK_EQ(log->append(batch), 0u);
    auto single = msg(std::string(5000, 'z'));
    want.push_back(single.payload);
    CHECK_EQ(log->append(single), 40u);
    CHECK(log->segment_count() >= 2);  // rolled with external pieces in the batch
    CHECK(log->verify().ok());
  }
  auto log = Log::open(d.path, cfg);  // recovery scan re-checks every CRC
  CHECK_EQ(log->end_offset(), 41u);
  auto all = log->read(0, 100, 1 << 30);
  CHECK_EQ(all.size(), 41u);
  for (std::size_t i = 0; i < all.size() && i < want.size(); ++i) {
    CHECK_EQ(all[i].offset, i);
    CHECK(all[i].payload == want[i]);
  }
  CHECK_EQ(all[1].key, "k1");
  CHECK(log->verify().ok());
}

TEST("storage/fsync=always writes zeros ahead: invisible to readers, recovered after a crash, trimmed on seal and close") {
  rtest::TempDir d, crash;
  LogConfig cfg;
  cfg.fsync = FsyncPolicy::always;
  cfg.segment_bytes = 64 * 1024;
  cfg.write_ahead_bytes = 16 * 1024;
  auto data_size = [](const fs::path& dir) {
    std::uintmax_t n = 0;
    for (auto& e : fs::directory_iterator(dir))
      if (e.path().extension() == ".log") n += fs::file_size(e.path());
    return n;
  };
  {
    auto log = Log::open(d.path, cfg);
    for (int i = 0; i < 300; ++i) {
      auto m = msg(std::string(400 + i, static_cast<char>('a' + i % 26)));
      CHECK_EQ(log->append(m), static_cast<std::uint64_t>(i));
    }
    CHECK(log->segment_count() >= 2);
    log->flush();  // full segments are on disk, their index files written
    auto seg = last_segment(d.path);
    std::uintmax_t sealed_total = 0;  // sealed files were trimmed: their size is their data
    for (auto& e : fs::directory_iterator(d.path))
      if (e.path().extension() == ".log" && e.path() != seg) sealed_total += fs::file_size(e.path());
    CHECK(sealed_total < log->size_bytes());
    // the active segment holds zeros ahead of its data
    CHECK(fs::file_size(seg) > log->size_bytes() - sealed_total);
    auto all = log->read(0, 1000, 1 << 30);
    CHECK_EQ(all.size(), 300u);
    CHECK(log->verify().ok());
    // a crash now: the files as they are on disk, zeros included
    for (auto& e : fs::directory_iterator(d.path)) fs::copy(e.path(), crash.path / e.path().filename());
  }
  CHECK_EQ(data_size(d.path), Log::open(d.path, cfg)->size_bytes());  // clean close trimmed the zeros
  auto rec = Log::open(crash.path, cfg);  // recovery stops at the zeros, keeps every record
  CHECK_EQ(rec->end_offset(), 300u);
  CHECK_EQ(data_size(crash.path), rec->size_bytes());
  auto m = msg("after-crash");
  CHECK_EQ(rec->append(m), 300u);
  auto back = rec->read(0, 1000, 1 << 30);
  CHECK_EQ(back.size(), 301u);
  if (back.size() == 301u) {
    CHECK_EQ(back[299].payload, std::string(699, static_cast<char>('a' + 299 % 26)));
    CHECK_EQ(back[300].payload, "after-crash");
  }
  CHECK(rec->verify().ok());
}

TEST("storage/zeros ahead: large flushes use what costs less time, small ones always zeros") {
  auto run = [](double with, double without, std::uint64_t bytes, int flushes) {
    storage::ZerosRule z;
    int on = 0;
    for (int i = 0; i < flushes; ++i) {
      bool o = z.on;
      on += o;
      z.flushed(bytes, static_cast<std::uint64_t>(static_cast<double>(bytes) * (o ? with : without)));
    }
    return static_cast<double>(on) / flushes;
  };
  CHECK(run(2, 1, 1 << 20, 20'000) < 0.12);   // a full disk: only the trials write zeros
  CHECK(run(1, 2, 1 << 20, 20'000) > 0.88);   // bandwidth to spare
  CHECK_EQ(run(2, 1, 400 << 10, 20'000), 1.0);  // small flushes are not experimented with
  storage::ZerosRule z;
  auto flush = [&](std::uint64_t bytes, int n, double with, double without) {
    for (int i = 0; i < n; ++i) z.flushed(bytes, static_cast<std::uint64_t>(static_cast<double>(bytes) * (z.on ? with : without)));
  };
  flush(1 << 20, 600, 2, 1);
  CHECK(!z.on);
  flush(1 << 20, 4600, 1, 2);  // the disk has less to do now: noticed at the next trial
  CHECK(z.on);
}

TEST("storage/zeros ahead are tried and left out for large flushes and return with small ones; a crash in either state keeps all") {
  rtest::TempDir d, crash;
  LogConfig cfg;
  cfg.fsync = FsyncPolicy::always;
  cfg.write_ahead_bytes = 256 * 1024;
  auto log = Log::open(d.path, cfg);
  std::uint64_t n = 0;
  auto add = [&](int times, std::size_t bytes) {  // without a DeferScope: each append is one flush
    for (int i = 0; i < times; ++i) {
      auto m = msg(std::string(bytes, static_cast<char>('a' + n % 26)));
      CHECK_EQ(log->append(m), n++);
    }
  };
  auto ahead = [&] { return fs::file_size(last_segment(d.path)) - log->size_bytes(); };
  auto crashed = [&] {
    for (auto& e : fs::directory_iterator(crash.path)) fs::remove(e.path());
    for (auto& e : fs::directory_iterator(d.path)) fs::copy(e.path(), crash.path / e.path().filename());
    auto rec = Log::open(crash.path, cfg);
    CHECK_EQ(rec->end_offset(), n);
    CHECK_EQ(rec->read(0, 1000, 1 << 30).size(), n);
    CHECK(rec->verify().ok());
  };
  add(3, 100);
  CHECK(ahead() > 0);
  add(20, 2 << 20);
  crashed();
  for (int i = 0; i < 200 && ahead(); ++i) add(1, 2 << 20);  // until it tries without
  CHECK_EQ(ahead(), 0u);                                       // the file ends with the data
  crashed();
  add(80, 100);
  CHECK(ahead() > 0);
  crashed();
}

TEST("storage/a full segment is flushed in the background: reads, timestamps, retention and restart see one log") {
  for (auto policy : {FsyncPolicy::never, FsyncPolicy::interval, FsyncPolicy::always}) {
    rtest::TempDir d;
    auto cfg = tiny();
    cfg.fsync = policy;
    {
      auto log = Log::open(d.path, cfg);
      std::atomic<bool> stop{false};
      std::atomic<int> bad{0};
      std::thread reader([&] {  // always a gapless prefix, also across segments not sealed yet
        while (!stop) {
          auto end = log->end_offset();
          auto all = log->read(0, 1'000'000, 1 << 30);
          if (all.size() < end) ++bad;
          for (std::size_t i = 0; i < all.size(); ++i)
            if (all[i].offset != i || all[i].payload != "p" + std::to_string(i)) ++bad;
        }
      });
      for (int i = 0; i < 2000; ++i) {
        auto m = msg("p" + std::to_string(i));
        m.timestamp_ms = 1000 + i;
        CHECK_EQ(log->append(m), static_cast<std::uint64_t>(i));
        if (i % 97 == 0) CHECK_EQ(log->offset_for_timestamp(1000 + i / 2).value_or(~0ull), static_cast<std::uint64_t>(i / 2));
      }
      stop = true;
      reader.join();
      CHECK_EQ(bad.load(), 0);
      CHECK(log->segment_count() > 10);
      CHECK(log->verify().ok());
      log->flush();
      for (auto& e : fs::directory_iterator(d.path)) CHECK(e.path().extension() != ".rolling");
      auto before = log->segment_count();
      log->truncate_prefix(1500);
      CHECK(log->segment_count() < before / 2);
    }
    auto log = Log::open(d.path, cfg);
    CHECK_EQ(log->end_offset(), 2000u);
    CHECK(log->verify().ok());
  }
}

TEST("storage/a full segment is sealed by the tick when nothing more is written, whatever the fsync policy") {
  for (auto policy : {FsyncPolicy::never, FsyncPolicy::interval, FsyncPolicy::always}) {
    rtest::TempDir d, t;
    auto cfg = tiny();
    cfg.fsync = policy;
    cfg.tier_dir = t.path / "tier";
    cfg.tier_after_bytes = 1;
    auto log = Log::open(d.path, cfg);
    while (log->segment_count() < 2) {
      auto m = msg("p");
      log->append(m);
    }
    bool moved = false;  // only sealed segments move
    for (int i = 0; i < 500 && !moved; ++i) {
      log->tick(now_ms());
      moved = log->move_segment(now_ms());
      if (!moved) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    CHECK(moved);
  }
}

TEST("storage/a power failure while a full segment is flushed never leaves a gap in the log") {
  rtest::TempDir d;
  std::vector<fs::path> segs;
  {
    auto log = Log::open(d.path, tiny());
    for (int i = 0; i < 300; ++i) {
      auto m = msg("p" + std::to_string(i));
      log->append(m);
    }
  }
  for (auto& e : fs::directory_iterator(d.path))
    if (e.path().extension() == ".log") segs.push_back(e.path());
  std::ranges::sort(segs);
  CHECK(segs.size() >= 4);
  if (segs.size() < 4) return;
  auto& hit = segs[segs.size() - 3];
  auto mark = fs::path(hit).replace_extension(".rolling"), idx = fs::path(hit).replace_extension(".idx");
  auto base = [](const fs::path& p) { return std::stoull(p.stem().string()); };
  {  // the marker alone (complete on disk, the crash came before it was removed): nothing happens
    std::ofstream{mark};
    fs::remove(idx);
    auto log = Log::open(d.path, tiny());
    CHECK_EQ(log->end_offset(), 300u);
    CHECK(!fs::exists(mark));
    CHECK(log->verify().ok());
  }
  // its last bytes never reached the disk, the segments after it did
  std::ofstream{mark};
  fs::remove(idx);
  fs::resize_file(hit, fs::file_size(hit) - 10);
  auto log = Log::open(d.path, tiny());
  auto end = base(segs[segs.size() - 2]) - 1;
  CHECK_EQ(log->end_offset(), end);
  auto all = log->read(0, 1000, 1 << 30);
  CHECK_EQ(all.size(), end);
  CHECK(fs::exists(fs::path(segs.back()).concat(".lost")));  // kept for inspection, not part of the log
  CHECK(!fs::exists(mark));
  auto m = msg("next");
  CHECK_EQ(log->append(m), end);
  log.reset();
  log = Log::open(d.path, tiny());
  CHECK_EQ(log->end_offset(), end + 1);
  CHECK_EQ(log->read(end, 1).at(0).payload, "next");
}

TEST("storage/fsync=always: writes cut at piece boundaries keep every byte, across segments and a crash") {
  rtest::TempDir d, crash;
  LogConfig cfg;
  cfg.fsync = FsyncPolicy::always;
  cfg.segment_bytes = 3 << 20;
  auto body = [](std::uint64_t i) {
    // around 0, the in-place limit (4 KiB), one piece (64 KiB) and several of them
    static constexpr std::size_t sizes[] = {0, 1, 300, 4095, 4096, 5000, 65'500, 65'536, 65'537, 131'072, 200'003};
    std::string s(sizes[i % std::size(sizes)] + i % 3, '\0');
    for (std::size_t k = 0; k < s.size(); ++k) s[k] = static_cast<char>(i * 31 + k * 7 + k / 251);
    return s;
  };
  std::uint64_t n = 0;
  auto check = [&](const Log& log) {
    CHECK_EQ(log.end_offset(), n);
    CHECK(log.verify().ok());
    std::uint64_t i = 0;
    while (i < n) {
      auto got = log.read(i, 100, 4 << 20);
      if (got.empty()) break;
      for (auto& m : got) {
        CHECK(m.offset == i && m.payload == body(i));
        ++i;
      }
    }
    CHECK_EQ(i, n);
  };
  {
    auto log = Log::open(d.path, cfg);
    for (std::size_t count : {1, 2, 11, 40, 3, 100, 1, 25}) {
      std::vector<Message> batch;
      for (std::size_t k = 0; k < count; ++k) batch.push_back(msg(body(n + k)));
      CHECK_EQ(log->append(batch), n);
      n += count;
    }
    CHECK(log->segment_count() >= 2);
    check(*log);
    log->flush();
    for (auto& e : fs::directory_iterator(d.path)) fs::copy(e.path(), crash.path / e.path().filename());
  }
  check(*Log::open(d.path, cfg));
  check(*Log::open(crash.path, cfg));
}

TEST("storage/a sync covers the file before a change of files first") {
  rtest::TempDir d;
  auto open = [&](const char* n) { return ::open((d.path / n).c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644); };
  int a = open("a"), b = open("b");
  SyncHandle h("test");
  h.set_fd(a);
  auto first = h.note_write();
  auto turn = h.rotate(b);
  auto second = h.note_write();
  CHECK(!h.durable(first));
  CHECK_EQ(h.sync_now(), 0);
  CHECK(h.durable(first) && h.durable(turn) && h.durable(second));
  // a writer that does not wait for each write is held within a number of bytes
  h.note_bytes(100);
  (void)h.note_write();
  CHECK_EQ(h.keep_within(100), 0);
  CHECK_EQ(h.unsynced_bytes(), 100u);
  h.note_bytes(1);
  (void)h.note_write();
  CHECK_EQ(h.keep_within(100), 0);
  CHECK_EQ(h.unsynced_bytes(), 0u);
  // the old file cannot be synced: nothing written later is reported durable either
  int p[2];
  CHECK_EQ(::pipe(p), 0);
  h.set_fd(p[1]);
  (void)h.note_write();
  h.rotate(b);
  auto third = h.note_write();
  CHECK(h.sync_now() != 0);
  CHECK(!h.durable(third));
  h.set_fd(-1);
  for (int fd : {a, b, p[0], p[1]}) ::close(fd);
}

TEST("storage/reopen recovers state and index") {
  rtest::TempDir d;
  {
    auto log = Log::open(d.path, small());
    for (int i = 0; i < 300; ++i) {
      auto m = msg(std::string(40, 'a' + i % 26));
      log->append(m);
    }
  }
  auto log = Log::open(d.path, small());
  CHECK_EQ(log->end_offset(), 300u);
  CHECK_EQ(log->read(299, 1).at(0).offset, 299u);
  auto m = msg("after");
  CHECK_EQ(log->append(m), 300u);
  CHECK_EQ(log->read(300, 1).at(0).payload, "after");
  CHECK_EQ(log->read(0, 1).at(0).payload, std::string(40, 'a'));  // head not overwritten
  CHECK(log->verify().ok());
}

TEST("storage/torn write at tail is truncated on recovery") {
  rtest::TempDir d;
  {
    auto log = Log::open(d.path, small());
    for (int i = 0; i < 20; ++i) {
      auto m = msg("x" + std::to_string(i));
      log->append(m);
    }
  }
  auto seg = last_segment(d.path);
  auto size = fs::file_size(seg);
  {  // simulate a crash mid-write: half a record header + garbage
    std::ofstream f(seg, std::ios::app | std::ios::binary);
    f.write("\x40\x00\x00\x00\x11\x22", 6);
  }
  auto log = Log::open(d.path, small());
  CHECK_EQ(fs::file_size(seg), size);
  CHECK_EQ(log->end_offset(), 20u);
  auto m = msg("new");
  CHECK_EQ(log->append(m), 20u);
  CHECK_EQ(log->read(20, 1).at(0).payload, "new");
}

TEST("storage/corrupt record detected and truncated") {
  rtest::TempDir d;
  {
    auto log = Log::open(d.path, small());
    for (int i = 0; i < 10; ++i) {
      auto m = msg("record-" + std::to_string(i));
      log->append(m);
    }
  }
  auto seg = last_segment(d.path);
  {  // flip a byte inside the 6th record's payload
    int fd = ::open(seg.c_str(), O_RDWR);
    auto size = fs::file_size(seg);
    char c;
    auto pos = static_cast<off_t>(size * 6 / 10);
    CHECK(::pread(fd, &c, 1, pos) == 1);
    c ^= 0x5a;
    CHECK(::pwrite(fd, &c, 1, pos) == 1);
    ::close(fd);
  }
  auto log = Log::open(d.path, small());
  CHECK(log->end_offset() < 10u);
  CHECK(log->end_offset() >= 4u);
  CHECK(log->verify().ok());
}

TEST("storage/retention by size and prefix truncation") {
  rtest::TempDir d;
  auto cfg = small();
  cfg.retention_bytes = 8192;
  auto log = Log::open(d.path, cfg);
  for (int i = 0; i < 1000; ++i) {
    auto m = msg(std::string(30, 'z'));
    log->append(m);
  }
  CHECK(log->enforce_retention(now_ms()) > 0);
  CHECK(log->size_bytes() <= 8192 + 4096);
  CHECK(log->start_offset() > 0);
  CHECK_EQ(log->read(0, 1).at(0).offset, log->start_offset());
  auto before = log->segment_count();
  log->truncate_prefix(log->end_offset() - 10);
  CHECK(log->segment_count() <= before);
  CHECK(log->start_offset() >= log->end_offset() - 10);
}

TEST("storage/retention by age") {
  rtest::TempDir d;
  auto cfg = small();
  cfg.retention_ms = 1000;
  auto log = Log::open(d.path, cfg);
  for (int i = 0; i < 300; ++i) {
    auto m = msg(std::string(30, 'q'));
    m.timestamp_ms = now_ms() - 10'000;  // old
    log->append(m);
  }
  for (int i = 0; i < 5; ++i) {
    auto m = msg("fresh");
    log->append(m);
  }
  CHECK(log->enforce_retention(now_ms()) > 0);
  CHECK_EQ(log->read(log->end_offset() - 1, 1).at(0).payload, "fresh");
}

TEST("storage/key compaction keeps newest per key") {
  rtest::TempDir d;
  auto cfg = small();
  cfg.segment_bytes = 512;  // only sealed segments are compacted (as in Kafka)
  auto log = Log::open(d.path, cfg);
  for (int round = 0; round < 20; ++round)
    for (int k = 0; k < 5; ++k) {
      auto m = msg("v" + std::to_string(round), "key" + std::to_string(k));
      log->append(m);
    }
  auto removed = log->compact();
  CHECK(removed > 0);
  auto all = log->read(0, 1000, 1 << 30);
  CHECK(all.size() < 100u);
  std::map<std::string, std::string> latest;
  for (auto& m : all) latest[m.key] = m.payload;
  CHECK_EQ(latest.size(), 5u);
  for (auto& [k, v] : latest) CHECK_EQ(v, "v19");
  for (std::size_t i = 1; i < all.size(); ++i) CHECK(all[i].offset > all[i - 1].offset);
  CHECK_EQ(log->end_offset(), 100u);  // offsets are preserved, never reused
  auto reopened = Log::open(d.path, cfg);  // compacted segments must recover
  CHECK_EQ(reopened->read(0, 1000, 1 << 30).size(), all.size());
}

TEST("storage/offset for timestamp") {
  rtest::TempDir d;
  auto log = Log::open(d.path, small());
  for (int i = 0; i < 100; ++i) {
    auto m = msg("t");
    m.timestamp_ms = 1000 + i * 10;
    log->append(m);
  }
  CHECK_EQ(*log->offset_for_timestamp(1500), 50u);
  CHECK_EQ(*log->offset_for_timestamp(0), 0u);
  CHECK(!log->offset_for_timestamp(99999));
}

TEST("storage/memory backend") {
  rtest::TempDir d;
  LogConfig c;
  c.retention_bytes = 2000;
  auto s = StorageBackends::instance().create("memory", d.path, c);
  for (int i = 0; i < 100; ++i) {
    auto m = msg(std::string(50, 'm'));
    s->append(std::span<Message>(&m, 1));
  }
  CHECK(!s->persistent());
  CHECK(s->size_bytes() <= 2000);
  CHECK(s->start_offset() > 0);
  CHECK_EQ(s->end_offset(), 100u);
  CHECK_EQ(s->read(s->start_offset(), 1, 1 << 20).at(0).offset, s->start_offset());
}

TEST("storage/metastore journal replay, torn tail, compaction") {
  rtest::TempDir d;
  auto file = d.path / "meta" / "journal";
  {
    MetaStore m(file);
    CHECK(m.load().empty());
    m.append("a", {{"x", 1}});
    m.append("b", {{"y", "two"}});
  }
  {
    std::ofstream f(file, std::ios::app | std::ios::binary);
    f.write("\x10\x00\x00\x00garbage", 11);
  }
  {
    MetaStore m(file);
    auto e = m.load();
    CHECK_EQ(e.size(), 2u);
    CHECK_EQ(e[1].first, "b");
    m.append("c", {});
    m.compact({{"only", {{"z", true}}}});
    m.append("after", {});
  }
  MetaStore m(file);
  auto e = m.load();
  CHECK_EQ(e.size(), 2u);
  CHECK_EQ(e[0].first, "only");
  CHECK_EQ(e[1].first, "after");
}

TEST("storage/a fully settled log gives back the space of its active segment") {
  rtest::TempDir d;
  auto c = small();
  c.segment_bytes = 1 << 20;  // everything stays in the active segment
  {
    auto log = Log::open(d.path, c);
    for (int i = 0; i < 100; ++i) {
      auto m = msg(std::string(1000, 'x'));
      log->append(m);
    }
    CHECK_EQ(log->segment_count(), 1u);
    CHECK(fs::file_size(last_segment(d.path)) > 100'000u);
    log->truncate_prefix(log->end_offset());  // every message settled
    CHECK_EQ(log->segment_count(), 1u);
    CHECK_EQ(fs::file_size(last_segment(d.path)), 0u);  // the old data file is gone
    CHECK_EQ(log->start_offset(), 100u);
    CHECK_EQ(log->end_offset(), 100u);
    auto m = msg("after");
    CHECK_EQ(log->append(m), 100u);  // offsets continue
    log->truncate_prefix(50);        // below start: nothing to do
    CHECK_EQ(log->end_offset(), 101u);
  }
  auto log = Log::open(d.path, c);  // reopen: same state
  CHECK_EQ(log->start_offset(), 100u);
  CHECK_EQ(log->end_offset(), 101u);
  auto r = log->read(100, 10, 1 << 20);
  CHECK_EQ(r.size(), 1u);
  CHECK_EQ(r[0].payload, "after");
}

// ------------------------------------------------------------------ second tier
namespace {
std::vector<std::string> payloads(const Log& log) {
  std::vector<std::string> out;
  for (auto at = log.start_offset(); at < log.end_offset();) {
    auto ms = log.read(at, 100);
    if (ms.empty()) break;
    for (auto& m : ms) out.push_back(m.payload);
    at = ms.back().offset + 1;
  }
  return out;
}
std::size_t logs_in(const fs::path& d) {
  std::size_t n = 0;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(d, ec)) n += e.path().extension() == ".log";
  return n;
}
}  // namespace

TEST("storage/tier: old segments move, stay readable, survive a restart, and expire") {
  rtest::TempDir d, t;
  auto cfg = small();
  cfg.tier_dir = t.path / "s" / "0";
  cfg.tier_after_bytes = 10'000;
  auto log = Log::open(d.path, cfg);
  for (int i = 0; i < 600; ++i) {
    auto m = msg(std::to_string(i) + std::string(90, 'x'));
    m.timestamp_ms = 1000 + i;
    log->append(m);
  }
  auto before = payloads(*log);
  CHECK_EQ(before.size(), std::size_t{600});
  auto size = log->size_bytes();
  auto segments = log->segment_count();
  log->flush();  // full segments are sealed
  while (log->move_segment(now_ms())) {}
  CHECK(log->tier_info().segments > 5);
  CHECK_EQ(logs_in(d.path) + logs_in(cfg.tier_dir), segments);
  CHECK(logs_in(d.path) <= 3);  // 10,000 bytes of 4,096-byte segments
  CHECK_EQ(log->size_bytes(), size);
  CHECK(payloads(*log) == before);
  CHECK(log->verify().ok());
  CHECK_EQ(*log->offset_for_timestamp(1005), std::uint64_t{5});
  CHECK_EQ(log->read(7, 1).front().payload, before[7]);

  log.reset();
  log = Log::open(d.path, cfg);
  CHECK_EQ(log->start_offset(), std::uint64_t{0});
  CHECK(payloads(*log) == before);
  auto more = msg("after");
  CHECK_EQ(log->append(more), std::uint64_t{600});

  // By age: everything sealed goes, the segment being written stays.
  log->set_tiering(1, 0);
  log->flush();  // full segments are sealed
  while (log->move_segment(now_ms())) {}
  CHECK_EQ(logs_in(d.path), std::size_t{1});
  // Retention removes the oldest, from the tier too.
  auto held = logs_in(cfg.tier_dir);
  log->set_retention(size / 2, 0);
  CHECK(log->enforce_retention(now_ms()) > 0);
  CHECK(logs_in(cfg.tier_dir) < held);
  auto start = log->start_offset();
  CHECK(start > 0);
  log.reset();
  log = Log::open(d.path, cfg);
  CHECK_EQ(log->start_offset(), start);
  CHECK_EQ(payloads(*log).back(), std::string("after"));
  CHECK(log->truncate_prefix(log->end_offset()) > 0);
  CHECK_EQ(logs_in(cfg.tier_dir), std::size_t{0});
}

TEST("storage/tier: a volume that is missing or damaged gives errors, never a gap, and recovers") {
  rtest::TempDir d, t;
  auto cfg = small();
  cfg.tier_dir = t.path / "tier";
  cfg.tier_after_bytes = 1;
  auto log = Log::open(d.path, cfg);
  for (int i = 0; i < 300; ++i) {
    auto m = msg(std::to_string(i) + std::string(90, 'x'));
    log->append(m);
  }
  auto before = payloads(*log);
  log->flush();  // full segments are sealed
  while (log->move_segment(now_ms())) {}
  log.reset();
  auto throws = [&](std::uint64_t at) {
    try {
      (void)log->read(at, 10);
    } catch (const std::exception&) {
      return true;
    }
    return false;
  };
  fs::rename(cfg.tier_dir, t.path / "elsewhere");  // not mounted
  log = Log::open(d.path, cfg);
  CHECK_EQ(log->start_offset(), std::uint64_t{0});  // nothing is passed over silently
  CHECK_EQ(log->end_offset(), std::uint64_t{300});
  CHECK(throws(0));
  CHECK(log->tier_info().unreachable == log->tier_info().segments);
  auto m = msg("written meanwhile");
  CHECK_EQ(log->append(m), std::uint64_t{300});
  CHECK_EQ(log->read(300, 1).front().payload, std::string("written meanwhile"));
  fs::rename(t.path / "elsewhere", cfg.tier_dir);  // back, without a restart
  before.push_back("written meanwhile");
  CHECK(payloads(*log) == before);
  log.reset();
  // Mounted under another path: the configured directory is looked at as well.
  fs::rename(cfg.tier_dir, t.path / "new");
  cfg.tier_dir = t.path / "new";
  log = Log::open(d.path, cfg);
  CHECK(payloads(*log) == before);
  // One damaged byte: this segment is refused, the others are served.
  auto victim = cfg.tier_dir / Segment::file_name(0, ".log");
  {
    std::fstream f(victim, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(cfg.crypt.keys ? 200 : 40);  // encrypted: behind the header, which was read already
    f.put('#');
  }
  CHECK(throws(0));
  CHECK(!log->verify().ok());
  CHECK_EQ(log->read(200, 1).front().payload, before[200]);
}

TEST("storage/tier: a crash at any step of a move leaves one complete copy") {
  auto cfg = small();
  // The states a kill can leave behind, built from a finished move and its beginning.
  for (int step = 0; step < 4; ++step) {
    rtest::TempDir d, t, keep;
    cfg.tier_dir = t.path / "tier";
    cfg.tier_after_bytes = 1;
    auto log = Log::open(d.path, cfg);
    for (int i = 0; i < 100; ++i) {
      auto m = msg(std::to_string(i) + std::string(90, 'x'));
      log->append(m);
    }
    log->flush();  // full segments are sealed
    auto before = payloads(*log);
    auto name = Segment::file_name(0, ".log"), idx = Segment::file_name(0, ".idx");
    fs::copy(d.path / name, keep.path / name);
    fs::copy(d.path / idx, keep.path / idx);
    CHECK(log->move_segment(now_ms()));
    log.reset();
    auto local = [&] { fs::copy(keep.path / name, d.path / name), fs::copy(keep.path / idx, d.path / idx); };
    if (step == 0) {  // while copying: a part of a temporary file
      fs::remove_all(cfg.tier_dir), fs::create_directories(cfg.tier_dir);
      std::ofstream(cfg.tier_dir / (name + ".tmp")) << "part";
      fs::remove(d.path / "tiered.json");
      local();
    } else if (step == 1) {  // copied, not yet listed
      fs::remove(d.path / "tiered.json");
      local();
    } else if (step == 2) {  // listed, the local file still there
      local();
    } else {  // the local file gone, its index left
      fs::copy(keep.path / idx, d.path / idx);
    }
    log = Log::open(d.path, cfg);
    CHECK(payloads(*log) == before);
    CHECK(log->verify().ok());
    while (log->move_segment(now_ms())) {}  // carries on
    CHECK(payloads(*log) == before);
    CHECK(!fs::exists(d.path / name));
    CHECK(!fs::exists(cfg.tier_dir / (name + ".tmp")));
  }
}

TEST("storage/tier: readers and writers go on while segments move and expire") {
  rtest::TempDir d, t;
  auto cfg = small();
  cfg.tier_dir = t.path / "tier";
  cfg.tier_after_bytes = 8192;
  auto log = Log::open(d.path, cfg);
  std::atomic<bool> stop{false};
  std::atomic<int> bad{0};
  std::jthread writer([&] {
    for (int i = 0; i < 20'000; ++i) {
      auto m = msg(std::to_string(i) + "/" + std::string(60, 'x'));
      log->append(m);
    }
    stop = true;
  });
  std::jthread mover([&] {
    while (!stop) (void)log->move_segment(now_ms()), log->enforce_retention(now_ms());
  });
  std::vector<std::jthread> readers;
  for (int r = 0; r < 3; ++r)
    readers.emplace_back([&, r] {
      while (!stop) {
        auto at = r == 0 ? log->start_offset() : log->end_offset() / (r + 1);
        try {
          for (auto& m : log->read(at, 200)) bad += m.payload.substr(0, m.payload.find('/')) != std::to_string(m.offset);
        } catch (const std::exception& e) {
          ++bad;
          std::cerr << "reading from " << at << ": " << e.what() << "\n";
        }
      }
    });
  log->set_retention(400'000, 0);
  writer.join();
  mover.join();
  readers.clear();
  CHECK_EQ(bad.load(), 0);
  while (log->move_segment(now_ms())) {}
  auto ps = payloads(*log);
  CHECK_EQ(ps.size(), log->end_offset() - log->start_offset());
}
