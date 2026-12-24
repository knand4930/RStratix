#pragma once
#include <boost/json.hpp>
#include <atomic>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace rstratix::storage {

// Durable metadata journal (streams, queues, exchanges, bindings, consumer offsets,
// users). Each entry is a CRC-framed JSON object {"k": kind, "v": {...}}. The journal
// is replayed at startup and compacted into a snapshot when it grows.
class MetaStore {
 public:
  using Entry = std::pair<std::string, boost::json::object>;

  explicit MetaStore(std::filesystem::path file, bool sync_writes = true);
  ~MetaStore();

  // Returns every intact entry in order; truncates a torn tail left by a crash.
  std::vector<Entry> load();
  void append(const std::string& kind, boost::json::object value);
  void sync();  // everything appended so far is on disk (no-op with sync_writes)
  // Atomically replaces the journal with `snapshot` (write temp, fsync, rename).
  void compact(const std::vector<Entry>& snapshot);
  std::size_t entries_since_compact() const { return since_compact_; }

 private:
  void open_for_append();
  std::filesystem::path file_;
  bool sync_;
  int fd_ = -1;
  std::atomic<std::size_t> since_compact_{0};
  std::mutex mu_;
};

}  // namespace rstratix::storage
