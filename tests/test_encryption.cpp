// Encryption at rest (storage/coded_file.hpp, storage/keyring.hpp; docs/ENGINEERING.md).
#include <sys/stat.h>

#include <atomic>
#include <cstring>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <thread>

#include "encrypted.hpp"
#include "node_fixture.hpp"
#include "rstratix/common/clock.hpp"
#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/raft/storage.hpp"
#include "rstratix/storage/capture.hpp"
#include "rstratix/storage/coded_file.hpp"
#include "rstratix/storage/log.hpp"
#include "rstratix/storage/survey.hpp"
#include "trio_fixture.hpp"

using namespace trio;
using namespace rstratix::storage;
namespace fs = std::filesystem;
namespace json = boost::json;

namespace {
const std::string kA(64, 'a'), kB(64, 'b'), kC(64, 'c');
Crypt crypt(const std::vector<std::string>& keys, bool write = true) { return {Keyring::of(keys), write}; }

std::string slurp(const fs::path& f) {
  std::ifstream in(f, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), {});
}
void put(const fs::path& f, std::string_view s) { std::ofstream(f, std::ios::binary | std::ios::trunc) << s; }

// Everything below a directory by path, to see that nothing was changed.
std::map<std::string, std::string> image(const fs::path& dir) {
  std::map<std::string, std::string> m;
  for (auto& e : fs::recursive_directory_iterator(dir))
    if (e.is_regular_file() && e.path().filename() != ".lock") m[e.path().lexically_relative(dir).string()] = slurp(e.path());
  return m;
}
// The files that hold the text.
std::string found_in(const fs::path& dir, const std::vector<std::string>& needles) {
  std::string out;
  for (auto& [f, s] : image(dir))
    for (auto& n : needles)
      if (s.find(n) != s.npos) out += f + " has " + n + "; ";
  return out;
}

LogConfig config(Crypt c, std::size_t segment = 1 << 20) {
  LogConfig l;
  l.segment_bytes = segment;
  l.fsync = FsyncPolicy::never;
  l.index_interval = 256;
  l.read_chunk_bytes = 4096;
  l.crypt = std::move(c);
  return l;
}
std::string text(std::uint64_t i, std::size_t n) {
  auto s = "NEEDLE-" + std::to_string(i) + ":";
  std::mt19937_64 rng(i);
  while (s.size() < n) s.push_back(static_cast<char>('a' + rng() % 26));
  return s;
}
void fill(Log& log, std::uint64_t from, std::uint64_t to, std::size_t n = 300) {
  for (auto i = from; i < to; ++i) {
    Message m;
    m.subject = "s";
    m.key = "KEYNEEDLE" + std::to_string(i);
    m.payload = text(i, n);
    m.timestamp_ms = 1000 + static_cast<std::int64_t>(i);
    CHECK_EQ(log.append(m), i);
  }
}
void check(const Log& log, std::uint64_t to, std::size_t n = 300) {
  CHECK_EQ(log.end_offset(), to);
  for (auto at = log.start_offset(); at < to;) {
    auto ms = log.read(at, 1000, 1 << 20);
    CHECK(!ms.empty());
    for (auto& m : ms) {
      CHECK_EQ(m.offset, at);
      CHECK(m.payload == text(at, n));
      ++at;
    }
  }
}
template <class E, class F>
bool throws(F f) {
  try {
    f();
  } catch (const E&) {
    return true;
  }
  return false;
}
CodedFile::Fetch from(const std::string& file) {
  return [&file](std::uint64_t pos, std::size_t len, std::string&) { return pos >= file.size() ? std::string_view() : std::string_view(file).substr(pos, len); };
}
std::vector<fs::path> segments(const fs::path& dir) {
  std::vector<fs::path> v;
  for (auto& e : fs::directory_iterator(dir))
    if (e.path().extension() == ".log") v.push_back(e.path());
  std::ranges::sort(v);
  return v;
}
}  // namespace

TEST("encryption/the format: appends, cuts, torn ends and restarts in any order give back what was written; no nonce comes twice") {
  auto keys = Keyring::of({kA});
  for (std::uint64_t seed = 1; seed <= 60; ++seed) {
    std::mt19937_64 rng(seed);
    std::string file, want;
    auto c = CodedFile::create(keys->current().get(), "f");
    std::set<std::pair<std::string, std::uint64_t>> used;  // salt of the epoch, counter
    std::string salt = "first";
    std::size_t last = 0;  // bytes of the last append
    // The frames of what was just encoded.
    auto note = [&](std::string_view out, bool head) {
      if (head) out.remove_prefix(CodedFile::kHeader);
      while (!out.empty()) {
        std::uint32_t word;
        std::uint64_t counter;
        std::memcpy(&word, out.data(), 4), std::memcpy(&counter, out.data() + 8, 8);
        auto stored = word & 0xffffff;
        if (word & 1u << 28) salt = std::string(out.substr(16, 32));
        CHECK(used.emplace(salt, counter).second);
        out.remove_prefix(16 + stored + 16);
      }
    };
    for (int step = 0; step < 40; ++step) {
      switch (rng() % 6) {
        case 0: {  // the process ends, and the file with it at some byte that was written last
          if (file.size() <= CodedFile::kHeader) break;
          // Only through the last append: what truncate() hid before it would come back.
          auto cut = rng() % 2 || last < 300 ? file.size() : std::max<std::size_t>(CodedFile::kHeader, file.size() - rng() % 300);
          file.resize(cut);
          last = 0;
          c = CodedFile::open(std::string_view(file).substr(0, CodedFile::kHeader), keys.get(), "f");
          auto end = c->walk(file.size(), from(file));
          CHECK(end == CodedFile::End::clean || cut < c->physical() + 100000);
          CHECK(c->logical() <= want.size());
          want.resize(c->logical());
          file.resize(c->physical());
          break;
        }
        case 2: {  // a write that failed: its bytes are gone, its counters are not used again
          std::string out;
          bool head = c->physical() == 0;
          (void)c->encode(std::string(rng() % 500 + 1, 'z'), out);
          note(out, head);
          break;
        }
        case 1: {  // only so much counts, and something follows
          if (want.empty()) break;
          auto n = rng() % want.size();
          auto at = c->truncate(n, from(file));
          file.resize(at);
          want.resize(n);
          if (!at) c = CodedFile::create(keys->current().get(), "f"), salt = "again" + std::to_string(step);
          [[fallthrough]];
        }
        default: {
          std::string add(rng() % 5 ? rng() % 900 + 1 : rng() % 200'000 + 1, '\0'), out;
          for (auto& x : add) x = static_cast<char>(rng());
          CHECK_EQ(c->physical(), file.size());
          bool head = file.empty();
          auto p = c->encode(add, out);
          note(out, head);
          file += out, want += add, last = add.size();
          c->commit(std::move(p));
          CHECK_EQ(c->logical(), want.size());
        }
      }
      if (want.empty()) continue;
      auto at = rng() % want.size();
      auto len = std::min<std::size_t>(rng() % 100'000 + 1, want.size() - at);
      std::string got;
      CHECK_EQ(c->read(at, len, got, from(file)), len);
      CHECK(got == want.substr(at, len));
      if (step % 8 == 0) {
        auto o = CodedFile::open(std::string_view(file).substr(0, CodedFile::kHeader), keys.get(), "f");
        CHECK(o->walk(file.size(), from(file)) == CodedFile::End::clean);
        CHECK_EQ(o->logical(), want.size());
        got.clear();
        o->read(0, want.size(), got, from(file));
        CHECK(got == want);
        std::string saved;
        Writer w(saved);
        o->save(w);
        Reader r(saved);
        auto l = CodedFile::load(r, keys.get(), "f");
        got.clear();
        l->read(at, len, got, from(file));
        CHECK(got == want.substr(at, len));
      }
    }
  }
}

TEST("encryption/the format: a changed byte anywhere, and a block in another place or file, is noticed") {
  auto keys = Keyring::of({kA});
  auto make = [&](char fill) {
    std::string file;
    auto c = CodedFile::create(keys->current().get(), "f");
    for (int i = 0; i < 5; ++i) c->commit(c->encode(std::string(200, static_cast<char>(fill + i)), file));
    return file;
  };
  auto good = make('a'), other = make('p');
  std::string want;
  for (int i = 0; i < 5; ++i) want += std::string(200, static_cast<char>('a' + i));
  auto read = [&](const std::string& f) {  // what is read before damage; false: nothing was noticed
    auto c = CodedFile::open(std::string_view(f).substr(0, CodedFile::kHeader), keys.get(), "f");
    auto end = c->walk(f.size(), from(f));
    std::string got;
    bool damaged = false;
    c->read(0, c->logical(), got, from(f), &damaged);
    CHECK(want.starts_with(got));
    return damaged || end != CodedFile::End::clean;
  };
  CHECK(!read(good));
  for (std::size_t i = 0; i < good.size(); ++i)
    for (unsigned char bit : {0x01, 0x80}) {
      auto bad = good;
      bad[i] = static_cast<char>(bad[i] ^ bit);
      if (i < CodedFile::kHeader) {
        CHECK(throws<Damaged>([&] {
          if (!CodedFile::is_coded(std::string_view(bad).substr(0, CodedFile::kHeader), "f")) throw rtest::Failure(std::format("byte {} makes it a file without encryption", i));
          read(bad);
        }));
      } else {
        CHECK(read(bad));
      }
    }
  const std::size_t frame = 200 + CodedFile::kOverhead, at = CodedFile::kHeader;
  auto swapped = good;
  std::swap_ranges(swapped.begin() + at, swapped.begin() + at + frame, swapped.begin() + at + frame);
  CHECK(read(swapped));
  auto repeated = good.substr(0, at + frame) + good.substr(at);
  CHECK(read(repeated));
  auto missing = good.substr(0, at) + good.substr(at + frame);
  CHECK(read(missing));
  auto foreign = good;
  foreign.replace(at + frame, frame, other, at + frame, frame);
  CHECK(read(foreign));
  auto headed = other.substr(0, at) + good.substr(at);
  CHECK(read(headed));
}

TEST("encryption/the key file: what it may hold, who may read it, and the names of its keys") {
  rtest::TempDir d;
  auto f = d.path / "keys";
  auto fails = [&](const std::string& with) {
    try {
      (void)Keyring::names_in(f.string());
    } catch (const std::exception& e) {
      CHECK(std::string(e.what()).contains(with));
      CHECK(!std::string(e.what()).contains("aaaaaaaa"));  // never a key in a message
      return true;
    }
    return false;
  };
  CHECK(fails("No such file"));
  rtest::write_keys(f, {"# comment", "", "  " + kA + " # the first", kB});
  auto names = Keyring::names_in(f.string());
  CHECK_EQ(names.size(), 2u);
  CHECK(names[0] != names[1] && names[0].size() == 16);
  ::chmod(f.c_str(), 0640);
  CHECK(fails("chmod 600"));
  ::chmod(f.c_str(), 0600);
  for (auto& bad : {std::vector<std::string>{"aaaa"}, {kA + "a"}, {std::string(64, 'g')}, {kA, kA}, {"# nothing"}}) {
    rtest::write_keys(f, bad);
    CHECK(fails("keys"));
  }
  Config c;
  c.encryption_key_file = f.string();
  CHECK(!c.validate().ok());
  // The command: a new file, then a new key before the old one.
  fs::remove(f);
  auto one = Keyring::add_key(f.string()), two = Keyring::add_key(f.string());
  CHECK((Keyring::names_in(f.string()) == std::vector{two, one}));
  struct stat st {};
  CHECK(::stat(f.c_str(), &st) == 0 && (st.st_mode & 0777) == 0600);
  put(f, "something else\n");
  CHECK(throws<std::runtime_error>([&] { (void)Keyring::add_key(f.string()); }));
  CHECK_EQ(slurp(f), std::string("something else\n"));
}

TEST("encryption/a log: nothing readable on disk, restart with and without the index files, blocks, compaction, retention, a second tier") {
  for (std::size_t segment : {20'000u, 1u << 20}) {
    rtest::TempDir d, t;
    auto cfg = config(crypt({kA}), segment);
    auto log = Log::open(d.path, cfg);
    fill(*log, 0, 300);
    std::vector<Message> ms(4);
    std::vector<std::string_view> ps;
    std::vector<PayloadAt> at;
    std::uint64_t n = 300;
    for (std::uint64_t index = 1; index <= 20; ++index) {
      ps.clear(), at.clear();
      for (std::size_t i = 0; i < ms.size(); ++i) ms[i] = {}, ms[i].payload = text(n + i, 3000), ps.push_back(ms[i].payload);
      auto b = log->write_block(ps, index);
      for (std::size_t i = 0; i < ms.size(); ++i) at.push_back({b.segment, b.pos + i * 3000});
      CHECK_EQ(log->append(ms, false, at), n);
      std::string back;
      log->read_block(b, index, back);
      CHECK(back.starts_with(text(n, 3000)));
      n += ms.size();
    }
    auto all = [&] {
      CHECK_EQ(log->end_offset(), n);
      for (auto o = log->start_offset(); o < n; o += 7) CHECK(log->read(o, 1).at(0).payload == text(o, o < 300 ? 300 : 3000));
      auto v = log->verify();
      CHECK(v.ok());
      CHECK_EQ(*log->offset_for_timestamp(1000 + 123), 123u);
      CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
      auto k = log->coding_info();
      CHECK(k.plain == 0 && k.old_key == 0 && k.encrypted == log->segment_count() - log->tier_info().segments);
    };
    all();
    log.reset();
    log = Log::open(d.path, cfg);
    all();
    log.reset();
    for (auto& e : fs::directory_iterator(d.path))
      if (e.path().extension() == ".idx") fs::remove(e.path());
    log = Log::open(d.path, cfg);
    all();
    // Every key once more: compaction removes the first ones, also where payloads are in blocks.
    for (std::uint64_t i = 0; i < 100; ++i) {
      Message m;
      m.key = "KEYNEEDLE" + std::to_string(i), m.payload = text(n, 3000);
      CHECK_EQ(log->append(m), n++);
    }
    log->release_blocks(20);
    log->flush();
    auto gone = log->compact();
    if (segment < 100'000) CHECK(gone >= 60);
    CHECK(log->verify().ok());
    CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
    if (segment > 100'000) continue;
    cfg.tier_dir = t.path / "far";
    cfg.tier_after_bytes = 1;
    log.reset();
    log = Log::open(d.path, cfg);
    log->flush();
    while (log->move_segment(now_ms())) {}
    CHECK(log->tier_info().segments > 5);
    CHECK_EQ(found_in(t.path, {"NEEDLE"}), std::string());
    auto last = log->read(n - 1, 1).at(0).payload;
    CHECK(last == text(n - 1, 3000));
    CHECK(log->read(300, 1).at(0).payload == text(300, 3000));
    CHECK(log->verify().ok());
    log.reset();
    log = Log::open(d.path, cfg);
    CHECK(log->read(300, 1).at(0).payload == text(300, 3000));
    log->set_retention(100'000, 0);
    CHECK(log->enforce_retention(now_ms()) > 0);
    CHECK(log->read(log->start_offset(), 1).at(0).payload == text(log->start_offset(), 3000));
  }
}

TEST("encryption/a log: cut off at any byte, damaged at any byte: what is left is right, and is written on") {
  rtest::TempDir d;
  auto cfg = config(crypt({kA}));
  {
    auto log = Log::open(d.path, cfg);
    fill(*log, 0, 6, 100);
  }
  auto file = segments(d.path).at(0);
  auto whole = slurp(file);
  std::uint64_t last = 0;
  auto reset = [&](std::string_view s) {
    fs::remove_all(d.path);
    fs::create_directories(d.path);
    put(file, s);
  };
  for (std::size_t n = 0; n <= whole.size(); ++n) {
    reset(std::string_view(whole).substr(0, n));
    {
      auto log = Log::open(d.path, cfg);
      auto end = log->end_offset();
      CHECK(end >= last && end <= last + 1);
      last = end;
      check(*log, end, 100);
      if (n % 5 == 0) {  // what comes behind the torn end stays readable
        fill(*log, end, end + 3, 100);
        check(*log, end + 3, 100);
      }
    }
    if (n % 5) continue;
    auto log = Log::open(d.path, cfg);
    check(*log, last + 3, 100);
    CHECK(log->verify().ok());
  }
  CHECK_EQ(last, 6u);
  for (std::size_t i = 0; i < whole.size(); ++i) {
    auto bad = whole;
    bad[i] = static_cast<char>(bad[i] ^ 0x10);
    reset(bad);
    if (i < CodedFile::kHeader) {  // the whole file depends on these: refused, and left as it is
      CHECK(throws<Damaged>([&] { (void)Log::open(d.path, cfg); }));
      CHECK(slurp(file) == bad);
      continue;
    }
    auto log = Log::open(d.path, cfg);
    CHECK(log->end_offset() < 6);
    check(*log, log->end_offset(), 100);
  }
  // Damage that comes later is noticed when it is read and by verify(), in every byte.
  reset(whole);
  auto log = Log::open(d.path, cfg);
  for (std::size_t i = CodedFile::kHeader; i < whole.size(); i += 3) {
    auto flip = [&] {
      std::fstream f(file, std::ios::binary | std::ios::in | std::ios::out);
      f.seekg(static_cast<std::streamoff>(i));
      auto c = f.get();
      f.seekp(static_cast<std::streamoff>(i));
      f.put(static_cast<char>(c ^ 1));
    };
    flip();
    bool threw = throws<std::exception>([&] {
      for (std::uint64_t o = 0; o < 6; ++o) CHECK(log->read(o, 1).at(0).payload == text(o, 100));
    });
    CHECK(threw);
    CHECK(!log->verify().ok());
    flip();
  }
  CHECK(log->verify().ok());
  // The header was read long ago: verify() looks at it again.
  put(file, whole.substr(0, 40) + '#' + whole.substr(41));
  CHECK(!log->verify().ok());
}

TEST("encryption/a wrong or missing key refuses and changes nothing; damage and a key are not mistaken for each other") {
  rtest::TempDir d;
  auto keys = d.path / "keys", data = d.path / "data";
  rtest::write_keys(keys, {kA});
  Config c;
  c.data_dir = data.string();
  c.tcp_host = c.http_host = "127.0.0.1";
  c.tcp_port = c.http_port = 0;
  c.fsync = FsyncPolicy::never;
  c.crash_dumps = c.log_stderr = c.auth_required = false;
  c.log_level = "error";
  c.encryption_key_file = keys.string();
  auto run = [&](const std::function<void(node::Runtime&)>& f) {
    node::Runtime rt(c);
    rt.start();
    f(rt);
    rt.stop();
  };
  Message m;
  m.payload = text(1, 100);
  run([&](auto& rt) {
    StreamConfig s;
    s.name = "s";
    REQUIRE_OK(rt.broker().create_stream(s));
    QueueConfig q;
    q.name = "q", q.durable = true;
    REQUIRE_OK(rt.broker().create_queue(q));
    REQUIRE_OK(rt.broker().publish_stream("s", m, {}));
    REQUIRE_OK(rt.broker().publish_queue("q", m));
  });
  CHECK_EQ(slurp(data / "FORMAT"), std::string("rstratix-storage 4\n"));
  CHECK_EQ(found_in(data, {"NEEDLE"}), std::string());
  auto before = image(data);
  auto refused = [&](const std::string& with) {
    try {
      node::Runtime rt(c);
      rt.start();
      rt.stop();
    } catch (const std::exception& e) {
      if (!std::string(e.what()).contains(with)) throw rtest::Failure(e.what());
      return image(data) == before;
    }
    return false;
  };
  auto name = Keyring::names_in(keys.string()).front();
  c.encryption_key_file.clear();
  CHECK(refused(name));
  CHECK(refused("encryption_key_file"));
  c.encryption_key_file = keys.string();
  rtest::write_keys(keys, {kB});
  CHECK(refused(name));
  fs::remove(keys);
  CHECK(refused("No such file"));
  rtest::write_keys(keys, {kB, kA});  // the first is for new files
  run([&](auto& rt) {
    CHECK_EQ(REQUIRE_OK(rt.broker().fetch("s", 0, 0, 10, 1 << 20)).at(0).payload, m.payload);
    CHECK_EQ(rt.broker().queue("q")->next_seq(), 1u);
    REQUIRE_OK(rt.broker().publish_stream("s", m, {}));
  });
  before = image(data);
  rtest::write_keys(keys, {kB});
  CHECK(refused(name));  // still needed by the older files
  // Below the runtime: the log says the same, before it cuts anything.
  auto dir = data / "streams" / "s" / "0";
  CHECK(throws<KeyMissing>([&] { (void)Log::open(dir, config(crypt({kC}))); }));
  CHECK(throws<KeyMissing>([&] { (void)Log::open(dir, config({})); }));
  CHECK(image(data) == before);
}

TEST("encryption/turned on for existing data: it stays readable, the rewrite encrypts it, also with another key and back") {
  rtest::TempDir d;
  {
    auto log = Log::open(d.path, config({}, 20'000));
    fill(*log, 0, 300);
  }
  auto step = [&](Crypt c, std::uint64_t n) {
    auto cfg = config(c, 20'000);
    auto log = Log::open(d.path, cfg);
    check(*log, n);
    fill(*log, n, n + 20);
    log->flush();
    int rounds = 0;
    while (log->rewrite_segment()) ++rounds;
    CHECK(rounds > 3);
    check(*log, n + 20);
    CHECK(log->verify().ok());
    auto k = log->coding_info();
    CHECK(c.write ? k.plain == 0 && k.old_key == 0 : k.encrypted == 0);
    for (auto& e : fs::directory_iterator(d.path)) CHECK(e.path().extension() == ".log" || e.path().extension() == ".idx");
    log.reset();
    log = Log::open(d.path, cfg);
    check(*log, n + 20);
    log.reset();
    return found_in(d.path, {"NEEDLE"}).empty();
  };
  CHECK(step(crypt({kA}), 300));
  CHECK(step(crypt({kB, kA}), 320));
  auto log = Log::open(d.path, config(crypt({kB}), 20'000));  // the first key is needed no more
  check(*log, 340);
  log.reset();
  CHECK(!step(crypt({kB}, false), 340));
  log = Log::open(d.path, config({}, 20'000));
  check(*log, 360);
}

TEST("encryption/a rewrite that ends at any point leaves one complete segment, and readers go on") {
  rtest::TempDir d;
  {
    auto log = Log::open(d.path, config({}, 20'000));
    fill(*log, 0, 200);
    log->flush();
  }
  auto plain = image(d.path);
  rtest::TempDir e;
  std::map<std::string, std::string> coded;
  {
    fs::copy(d.path, e.path, fs::copy_options::recursive | fs::copy_options::overwrite_existing);
    auto log = Log::open(e.path, config(crypt({kA}), 20'000));
    CHECK(log->rewrite_segment());
    coded = image(e.path);
  }
  std::string first, idx;
  for (auto& [f, s] : plain)
    if (f.ends_with(".log") && s != coded[f]) first = f;
  CHECK(!first.empty());
  idx = first.substr(0, first.size() - 4) + ".idx";
  auto open = [&](std::map<std::string, std::string> files) {
    fs::remove_all(e.path);
    fs::create_directories(e.path);
    for (auto& [f, s] : files) put(e.path / f, s);
    auto log = Log::open(e.path, config(crypt({kA}), 20'000));
    check(*log, 200);
    CHECK(log->verify().ok());
    CHECK(log->rewrite_segment());
    check(*log, 200);
  };
  auto at = plain;  // a part of the copy
  at[first + ".tmp"] = coded[first].substr(0, coded[first].size() / 2);
  open(at);
  at[first + ".tmp"] = coded[first];
  open(at);
  at = plain;  // in place, with the index of the old file, with none, with its own
  at[first] = coded[first];
  open(at);
  at.erase(idx);
  open(at);
  at[idx] = coded[idx];
  open(at);
  at = plain;  // the new index with the old file
  at[idx] = coded[idx];
  open(at);

  // One that gives up changes nothing; readers go on during the others.
  auto log = Log::open(d.path, config(crypt({kA}), 20'000));
  std::atomic<bool> stop{false};
  std::string failed;
  std::thread reader([&] {
    try {
      while (!stop) check(*log, 200);
    } catch (const std::exception& x) {
      failed = x.what();
    }
  });
  CHECK(throws<std::runtime_error>([&] { log->rewrite_segment([](std::size_t) { throw std::runtime_error("enough"); }); }));
  while (log->rewrite_segment()) {}
  stop = true;
  reader.join();
  CHECK_EQ(failed, std::string());
  CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
  check(*log, 200);
}

TEST("encryption/the Raft log: cut or damaged at any byte, snapshots, a key that is missing, one that changes") {
  rtest::TempDir d;
  auto c = crypt({kA});
  auto entry = [](std::uint64_t i) { return raft::Entry{1, i, raft::EntryType::normal, text(i, 120)}; };
  auto open = [&](const fs::path& dir, const Crypt& k) { return raft::DiskStorage::open(dir.string(), true, nullptr, k); };
  auto right = [&](const raft::InitialState& st, std::uint64_t first) {
    for (std::size_t i = 0; i < st.entries.size(); ++i) CHECK(st.entries[i].index == first + i && st.entries[i].data == text(first + i, 120));
    return st.entries.size();
  };
  std::uint64_t end = 0;
  {
    auto s = open(d.path, c);
    s->load();
    for (std::uint64_t i = 1; i <= 8; ++i) {
      raft::Ready r;
      r.entries = {entry(i)};
      r.hard_state = raft::HardState{1, 1, i - 1};
      s->save(r);
    }
    end = s->bytes();
  }
  auto whole = slurp(d.path / "log");
  CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
  std::size_t last = 0;
  for (std::size_t n = 0; n <= std::min<std::size_t>(whole.size(), end); ++n) {
    rtest::TempDir e;
    put(e.path / "log", std::string_view(whole).substr(0, n));
    auto k = right(open(e.path, c)->load(), 1);
    CHECK(k >= last && k <= last + 1);
    last = k;
    auto s = open(e.path, c);
    CHECK_EQ(right(s->load(), 1), k);
    raft::Ready r;
    r.entries = {entry(k + 1)};
    s->save(r);
    s.reset();
    CHECK_EQ(right(open(e.path, c)->load(), 1), k + 1);
  }
  CHECK_EQ(last, 8u);
  for (std::size_t i = 0; i < std::min<std::size_t>(whole.size(), end); ++i) {
    rtest::TempDir e;
    auto bad = whole;
    bad[i] = static_cast<char>(bad[i] ^ 4);
    put(e.path / "log", bad);
    if (i < CodedFile::kHeader) {
      CHECK(throws<Damaged>([&] { (void)open(e.path, c)->load(); }));
      CHECK(slurp(e.path / "log") == bad);
    } else {
      CHECK(right(open(e.path, c)->load(), 1) < 8);
    }
  }
  for (auto& k : {crypt({kB}), Crypt{}}) {
    CHECK(throws<KeyMissing>([&] { (void)open(d.path, k)->load(); }));
    CHECK(slurp(d.path / "log") == whole);
  }
  {
    auto s = open(d.path, c);
    CHECK_EQ(right(s->load(), 1), 8u);
    s->compact(5, 1, {1}, {}, "SNAPNEEDLE" + std::string(100, 'x'));
  }
  CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
  auto snap = slurp(d.path / "snapshot");
  CHECK(!snap.empty());
  CHECK(throws<KeyMissing>([&] { (void)open(d.path, crypt({kB}))->load(); }));
  for (std::size_t i = 0; i < snap.size(); i += 3) {
    auto bad = snap;
    bad[i] = static_cast<char>(bad[i] ^ 4);
    put(d.path / "snapshot", bad);
    CHECK(throws<std::exception>([&] { (void)open(d.path, c)->load(); }));
  }
  put(d.path / "snapshot", snap);
  // Another key, then none: load() writes both files again.
  for (auto& k : {crypt({kB, kA}), crypt({kB}), crypt({kB}, false), Crypt{}, c}) {
    auto st = open(d.path, k)->load();
    CHECK_EQ(right(st, 6), 3u);
    CHECK(st.snapshot.data.starts_with("SNAPNEEDLE"));
    CHECK_EQ(found_in(d.path, {"NEEDLE"}).empty(), k.write && k.keys);
  }
}

TEST("encryption/a node under load: the key changes, everything is written again, the old key goes") {
  rtest::TempDir k;
  auto keys = k.path / "keys";
  rtest::write_keys(keys, {kA});
  TestNode n([&](Config& c) {
    c.auth_required = false;
    c.encryption_key_file = keys.string();
    c.segment_bytes = 1 << 20;
    c.retention_check_ms = 100;
  });
  auto connect = [&] {
    client::Options o;
    o.port = n.rt->tcp_port();
    return REQUIRE_OK(client::Client::connect(o));
  };
  auto c = connect();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 2}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"durable", true}}}}));
  std::atomic<bool> stop{false};
  std::atomic<int> sent{0};
  std::string failed;
  std::thread load([&] {
    try {
      auto mine = connect();
      for (int i = 0; !stop; ++i) {
        std::vector<client::Client::TxnItem> items;
        Message m;
        m.key = "KEYNEEDLE", m.msg_id = "m" + std::to_string(i);
        m.payload = text(static_cast<std::uint64_t>(i), 3000);
        items.push_back({false, "s", i % 2, m});
        items.push_back({true, "q", -1, m});
        if (i % 10 == 0) REQUIRE_OK(mine->publish_txn(items));
        else REQUIRE_OK(mine->publish_stream("s", m, static_cast<std::uint32_t>(i % 2))), REQUIRE_OK(mine->publish_queue("q", m));
        ++sent;
      }
    } catch (const std::exception& e) {
      failed = e.what();
    }
  });
  auto more = [&](int by) {
    auto until = sent + by;
    CHECK(rtest::eventually([&] { return sent >= until || !failed.empty(); }, 60s));
    CHECK_EQ(failed, std::string());
  };
  auto status = [&] { return n.api("GET", "/api/v1/encryption").second.as_object(); };
  auto files = [&](const std::string& key) {
    auto st = status();
    for (auto& x : st["keys"].as_array())
      if (x.at("key").as_string() == key) return x.at("files").to_number<int>();
    return -1;
  };
  more(1000);
  auto a = Keyring::names_in(keys.string()).at(0);
  CHECK_EQ(status()["current_key"].as_string(), a);
  CHECK(files(a) > 5);
  CHECK_EQ(found_in(n.dir.path, {"NEEDLE"}), std::string());
  for (auto& [next, had] : {std::pair{kB, kA}, std::pair{kC, kB}}) {
    auto old = Keyring::names_in(keys.string()).at(0);
    rtest::write_keys(keys, {next});  // the old one is still needed
    auto [code, why] = n.api("POST", "/api/v1/config/reload");
    CHECK(code >= 400 && json::serialize(why).contains(old));
    rtest::write_keys(keys, {next, had});
    CHECK_EQ(n.api("POST", "/api/v1/config/reload").first, 200u);
    auto now = Keyring::names_in(keys.string()).at(0);
    CHECK_EQ(status()["current_key"].as_string(), now);
    more(300);
    CHECK(files(old) > 0 && files(now) > 0);
    REQUIRE_OK(n.rt->broker().set_config("encryption_rewrite", "true"));
    CHECK(rtest::eventually([&] { return files(old) == 0; }, 60s));
    more(100);
    CHECK_EQ(files(old), 0);
    REQUIRE_OK(n.rt->broker().set_config("encryption_rewrite", "false"));
    rtest::write_keys(keys, {next});
    CHECK_EQ(n.api("POST", "/api/v1/config/reload").first, 200u);
    more(100);
  }
  stop = true;
  load.join();
  CHECK_EQ(failed, std::string());
  c.reset();
  n.rt->stop();
  n.rt.reset();
  CHECK_EQ(found_in(n.dir.path, {"NEEDLE"}), std::string());
  n.cfg.encryption_key_file = keys.string();  // only the last key now
  n.rt = std::make_unique<node::Runtime>(n.cfg);
  n.rt->start();
  auto s = n.rt->broker().stream("s");
  std::uint64_t total = 0;
  for (std::uint32_t p = 0; p < 2; ++p)
    for (std::uint64_t at = 0; at < s->end_offset(p);)
      for (auto& m : REQUIRE_OK(s->fetch(p, at, 1000, 1 << 20))) {
        CHECK_EQ(m.offset, at++);
        CHECK(m.payload == text(std::stoull(m.msg_id.substr(1)), 3000));
        ++total;
      }
  CHECK_EQ(total, static_cast<std::uint64_t>(sent.load()));
  CHECK_EQ(n.rt->broker().queue("q")->next_seq(), static_cast<std::uint64_t>(sent.load()));
}

TEST("encryption/a cluster: one node encrypted, then all; blocks, snapshots and resync; nothing readable on that node") {
  rtest::TempDir k;
  auto keys = k.path / "keys";
  rtest::write_keys(keys, {kA});
  std::atomic<int> encrypted{1};
  Trio t(60, [&](Config& c, int i) {
    c.encryption_key_file = i < encrypted ? keys.string() : "";
    c.encryption_rewrite = true;
    c.retention_check_ms = 100;
    c.segment_bytes = 1 << 20;
    c.replication_write_once = true;
  });
  auto c = t.client();
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"partitions", 2}, {"replicas", 3}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"replicas", 3}}}}));
  int n = 0;
  auto send = [&](int batches) {
    for (int b = 0; b < batches; ++b) {
      std::vector<Message> ms;
      std::vector<client::Client::TxnItem> items;
      for (int i = 0; i < 20; ++i, ++n) {
        Message m;
        m.msg_id = "m" + std::to_string(n), m.key = "KEYNEEDLE" + std::to_string(n);
        m.payload = text(static_cast<std::uint64_t>(n), n % 7 == 3 ? 100 : 5000);
        ms.push_back(m);
        if (i < 3) items.push_back({true, "q", -1, m});
      }
      CHECK(rtest::eventually([&] { return c->publish_batch("s", ms).has_value(); }, 30s));
      CHECK(rtest::eventually([&] { return c->publish_txn(items).has_value(); }, 30s));
    }
  };
  send(30);
  CHECK(t.converged("s"));
  CHECK_EQ(found_in(t.dirs[0].path, {"NEEDLE"}), std::string());
  CHECK(!found_in(t.dirs[1].path, {"NEEDLE"}).empty());
  t.stop(0);
  send(20);  // it catches up, also from a snapshot
  t.start(0);
  send(5);
  CHECK(t.converged("s"));
  CHECK_EQ(found_in(t.dirs[0].path, {"NEEDLE"}), std::string());
  // The others follow: one keeps its data and writes it again, one begins empty.
  encrypted = 3;
  t.stop(1);
  t.start(1);
  t.stop(2);
  fs::remove_all(t.dirs[2].path);
  fs::create_directories(t.dirs[2].path);
  t.start(2);
  send(10);
  CHECK(t.converged("s"));
  for (int i = 0; i < 3; ++i) {
    // The segment that is written to stays until it is full or the node starts again.
    CHECK(rtest::eventually([&] { return survey(t.dirs[i].path).plain.files == 0; }, 60s));
    CHECK_EQ(found_in(t.dirs[i].path, {"NEEDLE"}), std::string());
  }
  for (int i = 0; i < 3; ++i) t.stop(i), t.start(i);
  t.leader("s");
  send(5);
  CHECK(t.converged("s"));
  auto s = t.stream(1, "s");
  std::set<std::string> have;
  for (std::uint32_t p = 0; p < 2; ++p)
    for (std::uint64_t at = 0; at < s->end_offset(p);)
      for (auto& m : REQUIRE_OK(s->fetch(p, at, 1000, 1 << 20))) {
        at = m.offset + 1;
        auto i = std::stoull(m.msg_id.substr(1));
        CHECK(m.payload == text(i, i % 7 == 3 ? 100 : 5000));
        have.insert(m.msg_id);
      }
  CHECK_EQ(have.size(), static_cast<std::size_t>(n));
}

TEST("encryption/backup: of a running and of a stopped node, encrypted, says the key; restored it needs that key") {
  rtest::TempDir k, out, far;
  auto keys = k.path / "keys";
  rtest::write_keys(keys, {kA});
  TestNode n([&](Config& c) {
    c.auth_required = false;
    c.encryption_key_file = keys.string();
    c.backup_dir = (out.path / "b").string();
    c.tier_dir = far.str();
    c.segment_bytes = 200'000;
    c.retention_check_ms = 50;
  });
  client::Options o;
  o.port = n.rt->tcp_port();
  auto c = REQUIRE_OK(client::Client::connect(o));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "s"}, {"tier_after_bytes", 300'000}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "q"}, {"durable", true}}}}));
  auto send = [&](int from, int to) {
    for (int i = from; i < to; ++i) {
      Message m;
      m.msg_id = "m" + std::to_string(i), m.payload = text(static_cast<std::uint64_t>(i), 3000);
      if (i % 3) REQUIRE_OK(c->publish_stream("s", m));
      else REQUIRE_OK(c->publish_txn({{false, "s", -1, m}, {true, "q", -1, m}}));
    }
  };
  send(0, 400);
  CHECK(rtest::eventually([&] { return !found_in(far.path, {""}).empty(); }, 20s));  // some are on the second tier
  auto take = [&](const std::string& name) {
    REQUIRE_OK(c->admin({{"op", "backup.create"}, {"name", name}}));
    json::object st;
    CHECK(rtest::eventually([&] { st = REQUIRE_OK(c->admin({{"op", "backup.status"}})).as_object(); return st["state"] == "done" || st["state"] == "failed"; }, 60s));
    CHECK_EQ(st["state"].as_string(), "done");
    return st;
  };
  std::atomic<bool> stop{false};
  std::thread load([&] {
    client::Options lo;
    lo.port = n.rt->tcp_port();
    auto l = client::Client::connect(lo);
    for (int i = 0; l && !stop; ++i) {
      Message m;
      m.msg_id = "x" + std::to_string(i), m.payload = text(static_cast<std::uint64_t>(i), 3000);
      (void)(*l)->publish_stream("s", m);
    }
  });
  auto a = Keyring::names_in(keys.string()).at(0);
  auto st = take("one");
  CHECK_EQ(json::serialize(st["keys"]), json::serialize(json::array{a}));
  rtest::write_keys(keys, {kB, kA});
  CHECK_EQ(n.api("POST", "/api/v1/config/reload").first, 200u);
  std::this_thread::sleep_for(200ms);
  auto st2 = take("two");
  CHECK_EQ(st2["keys"].as_array().size(), 2u);
  CHECK(st2["bytes_shared"].to_number<std::uint64_t>() > 0);  // closed segments are linked to the first
  stop = true;
  load.join();
  c.reset();
  n.rt->stop();
  n.rt.reset();
  auto cold = REQUIRE_OK(ops::create_backup(n.dir.path, out.path / "cold"));
  CHECK_EQ(cold.keys.size(), 2u);
  for (auto* name : {"b/one", "b/two", "cold"}) {
    auto from = out.path / name, to = out.path / "restored";
    CHECK_EQ(found_in(from, {"NEEDLE"}), std::string());
    CHECK(REQUIRE_OK(ops::verify_backup(from)).keys == REQUIRE_OK(ops::read_backup_info(from)).keys);
    CHECK_EQ(REQUIRE_OK(ops::restore_backup(from, to)).keys.size(), name == std::string("b/one") ? 1u : 2u);
    auto cfg = n.cfg;
    cfg.data_dir = to.string();
    cfg.tier_dir.clear();
    cfg.encryption_key_file.clear();
    auto before = image(to);
    CHECK(throws<std::runtime_error>([&] { node::Runtime rt(cfg); rt.start(); }));
    CHECK(image(to) == before);
    rtest::TempDir k2;
    rtest::write_keys(k2.path / "keys", {kC, kB, kA});  // it goes on with a key of its own
    cfg.encryption_key_file = (k2.path / "keys").string();
    node::Runtime rt(cfg);
    rt.start();
    std::set<std::string> have;
    auto s = rt.broker().stream("s");
    for (std::uint64_t at = 0; at < s->end_offset(0);)
      for (auto& m : REQUIRE_OK(s->fetch(0, at, 1000, 1 << 20))) {
        CHECK_EQ(m.offset, at++);
        CHECK(m.payload == text(std::stoull(m.msg_id.substr(1)), 3000));
        have.insert(m.msg_id);
      }
    for (int i = 0; i < 400; ++i) CHECK(have.contains("m" + std::to_string(i)));
    CHECK_EQ(rt.broker().queue("q")->next_seq(), 134u);
    rt.stop();
    fs::remove_all(to);
  }
}

TEST("encryption/the transaction log: a crash before its messages are in their destinations, encrypted and with another key") {
  rtest::TempDir d, copy;
  Config c;
  c.data_dir = d.str();
  c.fsync = FsyncPolicy::never;
  c.tick_interval_ms = 5;
  rtest::TempDir k;
  rtest::write_keys(k.path / "keys", {kA});
  c.encryption_key_file = (k.path / "keys").string();
  Broker b(c);
  StreamConfig sc;
  sc.name = "s";
  REQUIRE_OK(b.create_stream(sc));
  for (int i = 0; i < 5; ++i) {
    std::vector<Broker::TxnItem> items(2);
    for (int j = 0; j < 2; ++j) items[static_cast<std::size_t>(j)].name = "s", items[static_cast<std::size_t>(j)].msg.payload = text(static_cast<std::uint64_t>(i * 2 + j), 200);
    REQUIRE_OK(b.publish_txn(items));
  }
  auto wal = slurp(d.path / "meta" / "txn.wal");
  CHECK(wal.size() > 2000);
  CHECK_EQ(found_in(d.path, {"NEEDLE"}), std::string());
  // As if the stream's own data had not reached the disk.
  for (std::size_t cut : {wal.size(), wal.size() - 1, wal.size() - 700, CodedFile::kHeader, std::size_t{50}, std::size_t{0}}) {
    fs::remove_all(copy.path);
    fs::copy(d.path, copy.path, fs::copy_options::recursive);
    fs::remove(copy.path / ".lock");
    for (auto& f : segments(copy.path / "streams" / "s" / "0")) fs::remove(f);
    put(copy.path / "meta" / "txn.wal", std::string_view(wal).substr(0, cut));
    rtest::TempDir k2;
    rtest::write_keys(k2.path / "keys", {kB, kA});
    auto c2 = c;
    c2.data_dir = copy.str(), c2.encryption_key_file = (k2.path / "keys").string();
    Broker r(c2);
    auto n = r.stream("s")->end_offset(0);
    CHECK_EQ(n, cut == wal.size() ? 10u : cut == wal.size() - 1 ? 8u : cut > 1000 ? 6u : 0u);
    for (std::uint64_t i = 0; i < n; ++i) CHECK(REQUIRE_OK(r.fetch("s", 0, i, 1, 1 << 20)).at(0).payload == text(i, 200));
    CHECK_EQ(found_in(copy.path, {"NEEDLE"}), std::string());
  }
}
