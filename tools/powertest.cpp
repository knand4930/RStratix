// rstratix-powertest: is everything there after a power cut?
//
// SIGKILL keeps the page cache, so rstratix-crashtest cannot tell what was really on disk.
// Here the server runs on a device-mapper device, and a copy-on-write snapshot of that device,
// taken at full load without freezing the file system, is what a power cut would have left.
// bench/reliability/run_power_cut.sh does the device part (as root) and calls this program:
//
//   rstratix-powertest load <port> <file> [payload bytes] [shards of the queue, 0: only the stream]
//       publishes to a stream and a queue, and acknowledges four of five jobs. First SIGUSR1
//       (before the snapshot): writes what the server had confirmed. Second SIGUSR1 (after
//       it): writes which acknowledgements had been sent.
//   rstratix-powertest verify <port> <file> <strict 0|1>
//       compares a server that was started on the snapshot. Always: a stream without gaps, each
//       producer's messages in order, no job twice. strict (fsync=always): also no confirmed
//       message missing and no job back whose acknowledgement was confirmed.
//
// Exit code of verify: 0 passed, 1 failed, 4 the server did not answer.
#include <signal.h>

#include <array>
#include <atomic>
#include <boost/json.hpp>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <mutex>
#include <semaphore>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "rstratix/client/client.hpp"

using namespace rstratix;
using namespace std::chrono_literals;

namespace json = boost::json;

namespace {
constexpr std::size_t kProducers = 3;  // for the stream, and as many for the queue
constexpr std::ptrdiff_t kWindow = 1000;
using Id = std::pair<std::size_t, std::uint64_t>;  // producer, its message number

std::atomic<bool> g_write{false};

std::unique_ptr<client::Client> connect(std::uint16_t port) {
  client::Options o;
  o.port = port;
  for (int i = 0; i < 300; ++i) {
    if (auto c = client::Client::connect(o)) return std::move(*c);
    std::this_thread::sleep_for(100ms);
  }
  std::cerr << "no connection to port " << port << "\n";
  std::exit(4);
}

Id parse(const std::string& s) {
  Id id{};
  auto [p, _] = std::from_chars(s.data(), s.data() + s.size(), id.first);
  std::from_chars(p + 1, s.data() + s.size(), id.second);
  return id;
}

[[noreturn]] void load(std::uint16_t port, const std::string& file, std::size_t bytes, std::int64_t shards) {
  ::signal(SIGUSR1, [](int) { g_write = true; });
  auto admin = connect(port);
  for (json::object req : {json::object{{"op", "stream.create"}, {"config", {{"name", "s"}, {"storage", "file"}, {"partitions", 1}}}},
                           json::object{{"op", "queue.create"}, {"config", {{"name", "q"}, {"shards", std::max<std::int64_t>(shards, 1)}}}}})
    if (auto r = admin->admin(req); !r) {
      std::cerr << r.error().message << "\n";
      std::exit(4);
    }
  std::mutex mu;
  std::set<Id> stream, queue, acked, sent;
  std::uint64_t errors = 0;
  std::vector<std::jthread> threads;
  for (std::size_t p = 0; p < kProducers; ++p)
    for (bool jobs : {false, true})
      if (shards || !jobs) threads.emplace_back([&, p, jobs] {
        auto c = connect(port);
        auto to_stream = c->stream_producer("s");
        auto to_queue = c->queue_producer("q");
        std::counting_semaphore<> window(kWindow);
        for (std::uint64_t n = 0;; ++n) {
          window.acquire();
          Message m;
          m.subject = "power";
          m.payload = std::format("{} {} ", p, n) + std::string(bytes, 'x');
          auto done = [&, p, jobs, n](bool ok) {
            {
              std::lock_guard lk(mu);
              if (ok) (jobs ? queue : stream).emplace(p, n);
              else ++errors;
            }
            window.release();
          };
          if (jobs) to_queue->publish(std::move(m), [done](auto r) { done(r.has_value()); });
          else to_stream->publish(std::move(m), [done](auto r) { done(r.has_value()); });
        }
      });
  for (int w = 0; shards && w < 2; ++w)
    threads.emplace_back([&] {
      auto c = connect(port);
      for (;;) {
        auto got = c->get("q", 400);
        if (!got || got->empty()) {
          std::this_thread::sleep_for(1ms);
          continue;
        }
        std::vector<std::uint64_t> tags;
        std::vector<Id> ids;
        for (std::size_t i = 0; i < got->size(); ++i)
          if (i % 5) tags.push_back((*got)[i].tag), ids.push_back(parse((*got)[i].msg.payload));
        {
          std::lock_guard lk(mu);
          sent.insert(ids.begin(), ids.end());
        }
        if (!c->ack_batch("q", tags, true)) continue;
        std::lock_guard lk(mu);
        acked.insert(ids.begin(), ids.end());
      }
    });
  for (int turn = 0;; std::this_thread::sleep_for(1ms)) {
    if (!g_write.exchange(false)) continue;
    std::lock_guard lk(mu);
    auto name = file + (turn++ ? ".sent" : "");
    {
      std::ofstream f(name + ".tmp");
      auto put = [&](char kind, const std::set<Id>& ids) {
        for (auto& [p, n] : ids) f << kind << ' ' << p << ' ' << n << '\n';
      };
      if (turn == 1) put('s', stream), put('q', queue), put('a', acked), f << "e 0 " << errors << "\nj 0 " << shards << '\n';
      else put('t', sent);
    }
    std::filesystem::rename(name + ".tmp", name);  // complete once it is there
  }
}

int verify(std::uint16_t port, const std::string& file, bool strict) {
  std::set<Id> stream, queue, acked, sent;
  std::uint64_t errors = 0, shards = 1;
  for (auto& name : {file, file + ".sent"}) {
    std::ifstream f(name);
    char kind;
    Id id;
    while (f >> kind >> id.first >> id.second) {
      if (kind == 'e') errors = id.second;
      else if (kind == 'j') shards = id.second;
      else (kind == 's' ? stream : kind == 'q' ? queue : kind == 'a' ? acked : sent).insert(id);
    }
  }
  auto c = connect(port);
  auto unanswered = [](const Error& e) {
    std::cout << "no answer: " << e.message << std::endl;
    return 4;
  };
  auto end = c->offsets("s", 0);
  if (!end) return unanswered(end.error());
  std::set<Id> have;
  std::array<std::uint64_t, kProducers> next{};
  std::uint64_t at = 0, gaps = 0, disorder = 0;
  for (;;) {
    auto got = c->fetch("s", 0, at, 5000, 16 << 20);
    if (!got) return unanswered(got.error());
    if (got->empty()) break;
    for (auto& m : *got) {
      gaps += m.offset != at;
      at = m.offset + 1;
      auto id = parse(m.payload);
      disorder += id.second != std::exchange(next.at(id.first), id.second + 1);
      have.insert(id);
    }
  }
  gaps += at != end->end;
  std::set<Id> jobs;
  std::uint64_t doubled = 0;
  for (int idle = 0; idle < 3;) {
    auto got = c->get("q", 2000);
    if (!got) return unanswered(got.error());
    if (got->empty()) {
      ++idle;
      std::this_thread::sleep_for(50ms);
      continue;
    }
    idle = 0;
    for (auto& d : *got) doubled += !jobs.insert(parse(d.msg.payload)).second;
  }
  std::uint64_t lost = 0, lost_jobs = 0, back = 0;
  for (auto& id : stream) lost += !have.contains(id);
  for (auto& id : queue) lost_jobs += !jobs.contains(id) && !sent.contains(id);
  for (auto& id : acked) back += jobs.contains(id);
  bool ok = !gaps && !disorder && !doubled && !stream.empty() && (!shards || (!queue.empty() && !acked.empty())) && (!strict || (!lost && !lost_jobs && !back));
  std::cout << std::format("{} stream: {} confirmed, {} lost, {} gaps, {} out of order; queue: {} confirmed, {} lost, {} doubled, {} acknowledged, {} of them back; {} refused\n",
                           ok ? "ok  " : "FAIL", stream.size(), lost, gaps, disorder, queue.size(), lost_jobs, doubled, acked.size(), back, errors)
            << std::flush;
  return ok ? 0 : 1;
}
}  // namespace

int main(int argc, char** argv) {
  std::string mode = argc > 3 ? argv[1] : "";
  if (mode != "load" && mode != "verify") {
    std::cerr << "usage: rstratix-powertest load <port> <file> [payload bytes] [shards] | verify <port> <file> <strict 0|1>\n";
    return 2;
  }
  auto port = static_cast<std::uint16_t>(std::atoi(argv[2]));
  if (mode == "load") load(port, argv[3], argc > 4 ? static_cast<std::size_t>(std::atol(argv[4])) : 200, argc > 5 ? std::atol(argv[5]) : 1);
  return verify(port, argv[3], argc > 4 && std::atoi(argv[4]));
}
