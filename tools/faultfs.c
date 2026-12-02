/* librstratix_faultfs.so: storage fault injection for tests (LD_PRELOAD), no root needed.
 *
 *   LD_PRELOAD=librstratix_faultfs.so RSX_FAULT_PATH=/data/dir RSX_FAULT_CTL=/tmp/ctl \
 *   RSX_FAULT_DELAY_MS=200 rstratixd ...
 *
 * Faults apply only to file descriptors whose path contains RSX_FAULT_PATH. The mode is
 * read from the control file RSX_FAULT_CTL (re-read at most every 50 ms), so a test can
 * switch it while the process runs:
 *   ok      no fault (also when the file is missing)
 *   eio     write/pwrite/writev/fsync/fdatasync fail with EIO
 *   enospc  writes fail with ENOSPC
 *   slow    each write and each fsync/fdatasync first sleeps RSX_FAULT_DELAY_MS
 * Counters of injected faults are appended to RSX_FAULT_CTL ".log" is not kept: the
 * process sees the errors exactly as from a failing disk.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

enum mode { M_OK, M_EIO, M_ENOSPC, M_SLOW };

static const char* g_path;
static const char* g_ctl;
static long g_delay_ms = 100;
static enum mode g_mode = M_OK;
static long long g_checked_ns;

static long long now_ns(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (long long)t.tv_sec * 1000000000LL + t.tv_nsec;
}

static void init(void) {
  static int done;
  if (done) return;
  done = 1;
  g_path = getenv("RSX_FAULT_PATH");
  g_ctl = getenv("RSX_FAULT_CTL");
  const char* d = getenv("RSX_FAULT_DELAY_MS");
  if (d) g_delay_ms = atol(d);
}

static enum mode current_mode(void) {
  init();
  if (!g_ctl) return M_OK;
  long long n = now_ns();
  if (n - g_checked_ns > 50000000LL) {
    g_checked_ns = n;
    /* raw syscalls: no recursion into the wrappers below */
    int fd = open(g_ctl, O_RDONLY | O_CLOEXEC);
    enum mode m = M_OK;
    if (fd >= 0) {
      char b[16] = {0};
      ssize_t r = read(fd, b, sizeof b - 1);
      close(fd);
      if (r > 0) {
        if (!strncmp(b, "eio", 3)) m = M_EIO;
        else if (!strncmp(b, "enospc", 6)) m = M_ENOSPC;
        else if (!strncmp(b, "slow", 4)) m = M_SLOW;
      }
    }
    g_mode = m;
  }
  return g_mode;
}

static int targeted(int fd) {
  init();
  if (!g_path || !*g_path) return 0;
  char link[64], buf[4096];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, buf, sizeof buf - 1);
  if (n <= 0) return 0;
  buf[n] = 0;
  return strstr(buf, g_path) != NULL;
}

static void sleep_ms(long ms) {
  struct timespec t = {ms / 1000, (ms % 1000) * 1000000L};
  nanosleep(&t, NULL);
}

/* returns -1 with errno set when the call must fail; 0 to proceed */
static int fault_write(int fd) {
  enum mode m = current_mode();
  if (m == M_OK || !targeted(fd)) return 0;
  if (m == M_EIO) return errno = EIO, -1;
  if (m == M_ENOSPC) return errno = ENOSPC, -1;
  sleep_ms(g_delay_ms);
  return 0;
}
static int fault_sync(int fd) {
  enum mode m = current_mode();
  if (m == M_OK || !targeted(fd)) return 0;
  if (m == M_EIO) return errno = EIO, -1;
  if (m == M_SLOW) sleep_ms(g_delay_ms);
  return 0;
}

#define REAL(name, ret, ...)                              \
  static ret (*real_##name)(__VA_ARGS__);                 \
  if (!real_##name) real_##name = dlsym(RTLD_NEXT, #name)

ssize_t write(int fd, const void* b, size_t n) {
  REAL(write, ssize_t, int, const void*, size_t);
  if (fault_write(fd)) return -1;
  return real_write(fd, b, n);
}
ssize_t pwrite(int fd, const void* b, size_t n, off_t o) {
  REAL(pwrite, ssize_t, int, const void*, size_t, off_t);
  if (fault_write(fd)) return -1;
  return real_pwrite(fd, b, n, o);
}
ssize_t pwrite64(int fd, const void* b, size_t n, off_t o) {
  REAL(pwrite64, ssize_t, int, const void*, size_t, off_t);
  if (fault_write(fd)) return -1;
  return real_pwrite64(fd, b, n, o);
}
ssize_t writev(int fd, const struct iovec* v, int c) {
  REAL(writev, ssize_t, int, const struct iovec*, int);
  if (fault_write(fd)) return -1;
  return real_writev(fd, v, c);
}
ssize_t pwritev(int fd, const struct iovec* v, int c, off_t o) {
  REAL(pwritev, ssize_t, int, const struct iovec*, int, off_t);
  if (fault_write(fd)) return -1;
  return real_pwritev(fd, v, c, o);
}
int fsync(int fd) {
  REAL(fsync, int, int);
  if (fault_sync(fd)) return -1;
  return real_fsync(fd);
}
int fdatasync(int fd) {
  REAL(fdatasync, int, int);
  if (fault_sync(fd)) return -1;
  return real_fdatasync(fd);
}
