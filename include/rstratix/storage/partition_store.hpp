#pragma once
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "rstratix/common/message.hpp"
#include "rstratix/storage/log.hpp"

namespace rstratix::storage {

// Storage backend for one stream partition / durable queue. Built-ins: "file"
// (segmented WAL on disk) and "memory" (non-persistent). Additional backends can be
// registered by plugins (e.g. tiered/object storage).
class PartitionStore {
 public:
  virtual ~PartitionStore() = default;
  virtual std::uint64_t append(std::span<Message> msgs) = 0;
  // For replicas copying another copy's records (see Log). Only backends that support
  // both can hold replicated streams.
  virtual bool replicable() const { return false; }
  virtual void append_at(std::span<Message>) { throw std::logic_error("storage backend cannot hold replicated streams"); }
  // Payloads written once (see Log): only where keeps_blocks() is true.
  virtual bool keeps_blocks() const { return false; }
  virtual Block write_block(std::span<const std::string_view>, std::uint64_t) { throw std::logic_error("storage backend keeps no blocks"); }
  virtual void read_block(const Block&, std::uint64_t, std::string&) { throw std::logic_error("storage backend keeps no blocks"); }
  virtual void start_block_flush() {}
  virtual void flush_blocks() {}
  virtual void release_blocks(std::uint64_t) {}
  virtual std::uint64_t append_placed(std::span<Message> msgs, std::span<const PayloadAt>) { return append(msgs); }
  virtual void advance_to(std::uint64_t) { throw std::logic_error("storage backend cannot hold replicated streams"); }
  virtual std::vector<Message> read(std::uint64_t from, std::size_t max_msgs, std::size_t max_bytes) const = 0;
  virtual std::optional<std::uint64_t> offset_for_timestamp(std::int64_t ts) const = 0;
  virtual std::uint64_t start_offset() const = 0;
  virtual std::uint64_t end_offset() const = 0;
  virtual std::uint64_t size_bytes() const = 0;
  virtual void tick(std::int64_t now_ms) {}
  virtual void flush() {}
  virtual std::size_t enforce_retention(std::int64_t now_ms) = 0;
  virtual std::size_t truncate_prefix(std::uint64_t offset) = 0;
  virtual std::size_t compact() { return 0; }
  virtual VerifyReport verify() const { return {}; }
  // For a backup of the running node. Backends that keep nothing on disk have nothing to add.
  virtual void capture(Capture&) const {}
  // Tiered storage (see Log): backends without it ignore the settings.
  virtual bool move_segment(std::int64_t) { return false; }
  virtual void set_tiering(std::int64_t, std::uint64_t) {}
  virtual TierInfo tier_info() const { return {}; }
  virtual bool slow(std::uint64_t) const { return false; }
  // Encryption at rest (see Log).
  virtual bool rewrite_segment(const std::function<void(std::size_t)>&) { return false; }
  virtual CodingInfo coding_info() const { return {}; }
  virtual void set_retention(std::uint64_t bytes, std::int64_t ms) = 0;
  virtual bool persistent() const = 0;
  // Close and delete all data.
  virtual void destroy() = 0;
};

using StoreFactory =
    std::function<std::unique_ptr<PartitionStore>(const std::filesystem::path& dir, const LogConfig& cfg)>;

class StorageBackends {
 public:
  static StorageBackends& instance();
  void add(const std::string& name, StoreFactory f);
  std::unique_ptr<PartitionStore> create(const std::string& name, const std::filesystem::path& dir,
                                         const LogConfig& cfg) const;
  bool contains(const std::string& name) const;
  std::vector<std::string> names() const;

 private:
  StorageBackends();
  mutable std::mutex mu_;
  std::map<std::string, StoreFactory> f_;
};

}  // namespace rstratix::storage
