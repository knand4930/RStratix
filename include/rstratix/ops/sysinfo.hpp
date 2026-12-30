#pragma once
// Operating-system runtime information read from /proc, /sys and statvfs (Linux).
#include <cstdint>
#include <string>
#include <vector>

namespace rstratix::ops {

struct ProcessStats {
  int pid = 0;
  std::int64_t start_time_ms = 0;  // unix ms
  std::uint64_t utime_ticks = 0, stime_ticks = 0;
  std::uint64_t rss_bytes = 0, vsize_bytes = 0;
  int threads = 0;
  std::uint64_t open_fds = 0, fd_limit = 0;
  std::uint64_t io_read_bytes = 0, io_write_bytes = 0;  // actual storage I/O
};

struct ThreadStat {
  std::uint32_t tid = 0;
  std::string name;
  char state = '?';  // R running, S sleeping, D disk wait, Z zombie...
  std::uint64_t utime_ticks = 0, stime_ticks = 0;
};

struct SystemStats {
  std::string hostname, kernel;
  int cpus = 0;
  std::uint64_t cpu_total_ticks = 0, cpu_idle_ticks = 0;
  std::uint64_t mem_total = 0, mem_available = 0;
  std::uint64_t cgroup_mem_limit = 0;  // 0 = no limit
  double load1 = 0, load5 = 0, load15 = 0;
  double uptime_s = 0;
};

struct DiskStats {
  std::uint64_t total = 0, free = 0, available = 0;
  double used_pct() const { return total ? 100.0 * static_cast<double>(total - available) / static_cast<double>(total) : 0; }
};

ProcessStats process_stats();
struct MemoryUse {
  std::uint64_t resident = 0;
  // Without pages of files. Mapped segments count as resident too, but they are page cache:
  // the system takes them back when it needs memory, nothing here has to give way for that.
  std::uint64_t own = 0;
};
MemoryUse memory_use();  // one small read, no allocator walk
std::vector<ThreadStat> thread_stats();
SystemStats system_stats();
DiskStats disk_stats(const std::string& path);
std::uint64_t dir_size(const std::string& path);
long clock_ticks_per_second();
std::uint32_t current_tid();
void set_thread_name(const std::string& name);  // truncated to 15 chars (kernel limit)

}  // namespace rstratix::ops
