#include "rstratix/storage/partition_store.hpp"

#include <deque>
#include <shared_mutex>

#include "rstratix/common/clock.hpp"

namespace rstratix::storage {

namespace {

class FileStore final : public PartitionStore {
 public:
  explicit FileStore(std::unique_ptr<Log> l) : log_(std::move(l)) {}
  std::uint64_t append(std::span<Message> m) override { return log_->append(m); }
  bool replicable() const override { return true; }
  bool keeps_blocks() const override { return true; }
  Block write_block(std::span<const std::string_view> ps, std::uint64_t i) override { return log_->write_block(ps, i); }
  void read_block(const Block& b, std::uint64_t i, std::string& out) override { log_->read_block(b, i, out); }
  void start_block_flush() override { log_->start_block_flush(); }
  void flush_blocks() override { log_->flush_blocks(); }
  void release_blocks(std::uint64_t upto) override { log_->release_blocks(upto); }
  std::uint64_t append_placed(std::span<Message> m, std::span<const PayloadAt> at) override { return log_->append(m, false, at); }
  void append_at(std::span<Message> m) override { log_->append(m, true); }
  void advance_to(std::uint64_t o) override { log_->advance_to(o); }
  std::vector<Message> read(std::uint64_t f, std::size_t n, std::size_t b) const override { return log_->read(f, n, b); }
  std::optional<std::uint64_t> offset_for_timestamp(std::int64_t ts) const override { return log_->offset_for_timestamp(ts); }
  std::uint64_t start_offset() const override { return log_->start_offset(); }
  std::uint64_t end_offset() const override { return log_->end_offset(); }
  std::uint64_t size_bytes() const override { return log_->size_bytes(); }
  void tick(std::int64_t now) override { log_->tick(now); }
  void flush() override { log_->flush(); }
  std::size_t enforce_retention(std::int64_t now) override { return log_->enforce_retention(now); }
  std::size_t truncate_prefix(std::uint64_t o) override { return log_->truncate_prefix(o); }
  std::size_t compact() override { return log_->compact(); }
  VerifyReport verify() const override { return log_->verify(); }
  bool move_segment(std::int64_t now) override { return log_->move_segment(now); }
  void set_tiering(std::int64_t ms, std::uint64_t bytes) override { log_->set_tiering(ms, bytes); }
  TierInfo tier_info() const override { return log_->tier_info(); }
  bool slow(std::uint64_t from) const override { return log_->slow(from); }
  bool rewrite_segment(const std::function<void(std::size_t)>& pace) override { return log_->rewrite_segment(pace); }
  CodingInfo coding_info() const override { return log_->coding_info(); }
  void set_retention(std::uint64_t b, std::int64_t ms) override { log_->set_retention(b, ms); }
  void capture(Capture& c) const override { log_->capture(c); }
  bool persistent() const override { return true; }
  void destroy() override {
    auto dir = log_->dir();
    log_->destroy();
    log_.reset();
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  }

 private:
  std::unique_ptr<Log> log_;
};

class MemoryStore final : public PartitionStore {
 public:
  explicit MemoryStore(const LogConfig& c) : retention_bytes_(c.retention_bytes), retention_ms_(c.retention_ms) {}
  std::uint64_t append(std::span<Message> msgs) override {
    std::unique_lock lk(mu_);
    auto first = base_ + q_.size();
    auto ts = now_ms();
    for (auto& m : msgs) {
      m.offset = base_ + q_.size();
      if (!m.timestamp_ms) m.timestamp_ms = ts;
      bytes_ += m.approx_bytes();
      q_.push_back(m);
    }
    trim_bytes_locked();
    return first;
  }
  std::vector<Message> read(std::uint64_t from, std::size_t n, std::size_t max_bytes) const override {
    std::shared_lock lk(mu_);
    std::vector<Message> out;
    if (from < base_) from = base_;
    std::size_t bytes = 0;
    for (auto i = from - base_; i < q_.size() && out.size() < n; ++i) {
      auto sz = q_[i].approx_bytes();
      if (!out.empty() && bytes + sz > max_bytes) break;
      bytes += sz;
      out.push_back(q_[i]);
    }
    return out;
  }
  std::optional<std::uint64_t> offset_for_timestamp(std::int64_t ts) const override {
    std::shared_lock lk(mu_);
    for (auto& m : q_)
      if (m.timestamp_ms >= ts) return m.offset;
    return std::nullopt;
  }
  std::uint64_t start_offset() const override {
    std::shared_lock lk(mu_);
    return base_;
  }
  std::uint64_t end_offset() const override {
    std::shared_lock lk(mu_);
    return base_ + q_.size();
  }
  std::uint64_t size_bytes() const override {
    std::shared_lock lk(mu_);
    return bytes_;
  }
  std::size_t enforce_retention(std::int64_t now) override {
    std::unique_lock lk(mu_);
    std::size_t n = 0;
    while (retention_ms_ && !q_.empty() && q_.front().timestamp_ms < now - retention_ms_) pop_locked(), ++n;
    return n + trim_bytes_locked();
  }
  std::size_t truncate_prefix(std::uint64_t o) override {
    std::unique_lock lk(mu_);
    std::size_t n = 0;
    while (!q_.empty() && base_ < o) pop_locked(), ++n;
    return n;
  }
  void set_retention(std::uint64_t b, std::int64_t ms) override {
    std::unique_lock lk(mu_);
    retention_bytes_ = b;
    retention_ms_ = ms;
  }
  bool persistent() const override { return false; }
  void destroy() override {
    std::unique_lock lk(mu_);
    q_.clear();
    bytes_ = 0;
  }

 private:
  void pop_locked() {
    bytes_ -= q_.front().approx_bytes();
    q_.pop_front();
    ++base_;
  }
  std::size_t trim_bytes_locked() {
    std::size_t n = 0;
    while (retention_bytes_ && bytes_ > retention_bytes_ && q_.size() > 1) pop_locked(), ++n;
    return n;
  }
  mutable std::shared_mutex mu_;
  std::deque<Message> q_;
  std::uint64_t base_ = 0, bytes_ = 0, retention_bytes_;
  std::int64_t retention_ms_;
};

}  // namespace

StorageBackends::StorageBackends() {
  f_["file"] = [](const std::filesystem::path& dir, const LogConfig& c) -> std::unique_ptr<PartitionStore> {
    return std::make_unique<FileStore>(Log::open(dir, c));
  };
  f_["memory"] = [](const std::filesystem::path&, const LogConfig& c) -> std::unique_ptr<PartitionStore> {
    return std::make_unique<MemoryStore>(c);
  };
}

StorageBackends& StorageBackends::instance() {
  static StorageBackends s;
  return s;
}

void StorageBackends::add(const std::string& name, StoreFactory f) {
  std::lock_guard lk(mu_);
  f_[name] = std::move(f);
}

std::unique_ptr<PartitionStore> StorageBackends::create(const std::string& name, const std::filesystem::path& dir,
                                                        const LogConfig& cfg) const {
  StoreFactory f;
  {
    std::lock_guard lk(mu_);
    auto it = f_.find(name);
    if (it == f_.end()) return nullptr;
    f = it->second;
  }
  return f(dir, cfg);
}

bool StorageBackends::contains(const std::string& name) const {
  std::lock_guard lk(mu_);
  return f_.contains(name);
}

std::vector<std::string> StorageBackends::names() const {
  std::lock_guard lk(mu_);
  std::vector<std::string> v;
  for (auto& [k, _] : f_) v.push_back(k);
  return v;
}

}  // namespace rstratix::storage
