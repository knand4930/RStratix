#pragma once
// Backs up a node while it runs, into <backup_dir>/<name>: `backup.create`, `backup.status`,
// `backup.list`. One at a time, on a thread of its own.
//
// The node only stops for moments, one queue, partition or Raft group after the other, while
// the files are linked (storage/capture.hpp); copying them takes the time, at most
// backup_max_mb_per_s. The result has the format of an offline backup (ops/backup.hpp) and is
// verified and restored with the same commands. In a cluster one replica is enough: it first
// catches up with the leaders, and its backup holds everything confirmed before it began.
#include <boost/json.hpp>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>

#include "rstratix/broker/broker.hpp"
#include "rstratix/node/replication.hpp"

namespace rstratix::node {

class OnlineBackup {
 public:
  OnlineBackup(Broker& b, Replication* r) : broker_(b), repl_(r) {}
  ~OnlineBackup() { stop(); }
  // Removes the links that a backup left which was interrupted by a crash. Before the node opens its data.
  static void clean(const std::filesystem::path& data_dir);

  // Empty name: the time. Returns at once; status() tells how it goes.
  Result<boost::json::object> start(std::string name, const std::string& actor);
  boost::json::object status() const;
  Result<boost::json::array> list() const;
  void stop();  // gives up a running backup

 private:
  void run(std::stop_token st, std::filesystem::path dest, std::string actor);
  Broker& broker_;
  Replication* repl_;
  mutable std::mutex mu_;
  boost::json::object state_{{"state", "none"}};
  bool running_ = false;
  std::jthread thread_;
};

}  // namespace rstratix::node
