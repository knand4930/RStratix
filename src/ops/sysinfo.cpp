#include "rstratix/ops/sysinfo.hpp"

#include <pthread.h>
#include <sys/resource.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <sstream>

namespace rstratix::ops {

namespace fs = std::filesystem;

namespace {
std::string slurp(const std::string& p) {
  std::ifstream in(p);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}
// Parses /proc/<..>/stat: "pid (comm) state f4 f5 ..." - comm may contain spaces/parens.
bool parse_stat(const std::string& s, std::string& comm, char& state, std::vector<std::string>& rest) {
  auto open = s.find('('), close = s.rfind(')');
  if (open == std::string::npos || close == std::string::npos || close + 2 >= s.size()) return false;
  comm = s.substr(open + 1, close - open - 1);
  std::istringstream is(s.substr(close + 2));
  std::string st;
  is >> st;
  state = st.empty() ? '?' : st[0];
  rest.clear();
  for (std::string f; is >> f;) rest.push_back(f);
  return true;
}
std::uint64_t u64(const std::vector<std::string>& v, std::size_t i) { return i < v.size() ? std::stoull(v[i]) : 0; }
}  // namespace

long clock_ticks_per_second() {
  static long t = ::sysconf(_SC_CLK_TCK);
  return t > 0 ? t : 100;
}

std::uint32_t current_tid() { return static_cast<std::uint32_t>(::syscall(SYS_gettid)); }

void set_thread_name(const std::string& name) { ::pthread_setname_np(::pthread_self(), name.substr(0, 15).c_str()); }

MemoryUse memory_use() {
  std::FILE* f = std::fopen("/proc/self/statm", "r");
  if (!f) return {};
  unsigned long size = 0, resident = 0, shared = 0;
  int n = std::fscanf(f, "%lu %lu %lu", &size, &resident, &shared);
  std::fclose(f);
  if (n != 3) return {};
  auto page = static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE));
  return {resident * page, (resident - std::min(shared, resident)) * page};
}

ProcessStats process_stats() {
  ProcessStats p;
  p.pid = ::getpid();
  std::string comm;
  char state;
  std::vector<std::string> f;  // fields after state: index 0 = ppid (field 4)
  if (parse_stat(slurp("/proc/self/stat"), comm, state, f)) {
    p.utime_ticks = u64(f, 10);    // field 14
    p.stime_ticks = u64(f, 11);    // field 15
    p.threads = static_cast<int>(u64(f, 16));  // field 20
    auto start_ticks = u64(f, 18);  // field 22, ticks since boot
    p.vsize_bytes = u64(f, 19);
    p.rss_bytes = u64(f, 20) * static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE));
    double up = 0;
    std::istringstream(slurp("/proc/uptime")) >> up;
    auto boot_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count() -
                   static_cast<std::int64_t>(up * 1000);
    p.start_time_ms = boot_ms + static_cast<std::int64_t>(start_ticks * 1000 / static_cast<std::uint64_t>(clock_ticks_per_second()));
  }
  std::error_code ec;
  for (auto it = fs::directory_iterator("/proc/self/fd", ec); !ec && it != fs::directory_iterator(); it.increment(ec)) p.open_fds++;
  rlimit rl{};
  if (::getrlimit(RLIMIT_NOFILE, &rl) == 0) p.fd_limit = rl.rlim_cur;
  std::istringstream io(slurp("/proc/self/io"));
  for (std::string k; io >> k;) {
    std::uint64_t v = 0;
    io >> v;
    if (k == "read_bytes:") p.io_read_bytes = v;
    else if (k == "write_bytes:") p.io_write_bytes = v;
  }
  return p;
}

std::vector<ThreadStat> thread_stats() {
  std::vector<ThreadStat> out;
  std::error_code ec;
  for (auto& e : fs::directory_iterator("/proc/self/task", ec)) {
    ThreadStat t;
    t.tid = static_cast<std::uint32_t>(std::stoul(e.path().filename().string()));
    std::vector<std::string> f;
    if (!parse_stat(slurp(e.path().string() + "/stat"), t.name, t.state, f)) continue;
    t.utime_ticks = u64(f, 10);
    t.stime_ticks = u64(f, 11);
    out.push_back(std::move(t));
  }
  return out;
}

SystemStats system_stats() {
  SystemStats s;
  char host[256] = {};
  ::gethostname(host, sizeof host - 1);
  s.hostname = host;
  utsname u{};
  if (::uname(&u) == 0) s.kernel = std::string(u.sysname) + " " + u.release;
  s.cpus = static_cast<int>(::sysconf(_SC_NPROCESSORS_ONLN));
  std::istringstream st(slurp("/proc/stat"));
  std::string cpu;
  st >> cpu;
  if (cpu == "cpu") {
    std::uint64_t v, i = 0;
    while (st >> v && i < 10) {
      s.cpu_total_ticks += v;
      if (i == 3 || i == 4) s.cpu_idle_ticks += v;  // idle + iowait
      ++i;
    }
  }
  std::istringstream mi(slurp("/proc/meminfo"));
  for (std::string k; mi >> k;) {
    std::uint64_t v = 0;
    std::string unit;
    mi >> v >> unit;
    if (k == "MemTotal:") s.mem_total = v * 1024;
    else if (k == "MemAvailable:") s.mem_available = v * 1024;
  }
  auto cg = slurp("/sys/fs/cgroup/memory.max");
  if (!cg.empty() && cg.rfind("max", 0) != 0) s.cgroup_mem_limit = std::stoull(cg);
  std::istringstream(slurp("/proc/loadavg")) >> s.load1 >> s.load5 >> s.load15;
  std::istringstream(slurp("/proc/uptime")) >> s.uptime_s;
  return s;
}

DiskStats disk_stats(const std::string& path) {
  DiskStats d;
  struct statvfs v {};
  if (::statvfs(path.c_str(), &v) == 0) {
    d.total = static_cast<std::uint64_t>(v.f_blocks) * v.f_frsize;
    d.free = static_cast<std::uint64_t>(v.f_bfree) * v.f_frsize;
    d.available = static_cast<std::uint64_t>(v.f_bavail) * v.f_frsize;
  }
  return d;
}

std::uint64_t dir_size(const std::string& path) {
  std::uint64_t n = 0;
  std::error_code ec;
  for (auto it = fs::recursive_directory_iterator(path, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec))
    if (it->is_regular_file(ec)) n += it->file_size(ec);
  return n;
}

}  // namespace rstratix::ops
