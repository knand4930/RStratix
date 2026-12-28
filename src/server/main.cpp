// rstratixd - the RStratix node daemon.
#include <signal.h>
#include <sys/resource.h>

#include <iostream>

#include "rstratix/common/log.hpp"
#include "rstratix/node/runtime.hpp"

using namespace rstratix;

namespace {
void print_help() {
  std::cout << "rstratixd - RStratix messaging, task distribution and streaming node\n\n"
               "usage: rstratixd [--config=FILE] [--key=value ...]\n"
               "       rstratixd --version | --help | --check-config\n\n"
               "Every setting can also be given as RSTRATIX_<KEY> in the environment.\n"
               "Settings marked * can be changed at runtime (rstratix config set / PUT /api/v1/config/<key>).\n\n";
  for (auto& k : Config::keys()) std::cout << "  --" << k.name << (k.dynamic ? " *" : "") << "\n      " << k.description << "\n";
}
}  // namespace

int main(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a == "--help" || a == "-h") return print_help(), 0;
    if (a == "--version" || a == "-V" || a == "version") {
      std::cout << "rstratixd " << RSTRATIX_VERSION << "\n";
      return 0;
    }
  }

  bool check_only = false;
  std::vector<const char*> args;
  for (int i = 0; i < argc; ++i) {
    if (std::string_view(argv[i]) == "--check-config") check_only = true;
    else args.push_back(argv[i]);
  }
  argc = static_cast<int>(args.size());
  Config cfg;
  if (auto e = Config::load(cfg, argc, args.data())) {
    std::cerr << "rstratixd: " << *e << "\n(see --help)\n";
    return 2;
  }
  if (check_only) {  // validate and exit (packaging, upgrades, CI)
    auto r = cfg.validate();
    for (auto& w : r.warnings) std::cout << "warning: " << w << "\n";
    for (auto& e : r.errors) std::cout << "error: " << e << "\n";
    std::cout << (r.ok() ? "configuration OK\n" : "configuration INVALID\n");
    return r.ok() ? 0 : 2;
  }
  // As many open files as the system allows this process. A shell's usual soft limit of 1024 is
  // there for programs that use select() and would turn away the 769th client.
  if (rlimit f{}; ::getrlimit(RLIMIT_NOFILE, &f) == 0 && f.rlim_cur < f.rlim_max) {
    f.rlim_cur = f.rlim_max;
    (void)::setrlimit(RLIMIT_NOFILE, &f);
  }
  // Block termination signals in every thread; the main thread receives them via sigwait.
  sigset_t set;
  sigemptyset(&set);
  for (int s : {SIGINT, SIGTERM, SIGHUP}) sigaddset(&set, s);
  pthread_sigmask(SIG_BLOCK, &set, nullptr);
  ::signal(SIGPIPE, SIG_IGN);
  // A write beyond RLIMIT_FSIZE must fail with EFBIG (handled like a full disk), not
  // kill the broker.
  ::signal(SIGXFSZ, SIG_IGN);

  std::unique_ptr<node::Runtime> rt;
  try {
    rt = std::make_unique<node::Runtime>(cfg);
    rt->set_shutdown_hook([] { ::kill(::getpid(), SIGTERM); });  // handled by sigwait below
    rt->start();
  } catch (const std::exception& e) {
    log::emit(log::Level::error, "node", "startup failed", {{"error", e.what()}});
    log::flush();
    std::cerr << "rstratixd: startup failed: " << e.what() << "\n";
    return 1;
  }
  for (;;) {
    int sig = 0;
    if (sigwait(&set, &sig) != 0) continue;
    if (sig == SIGHUP) {
      log::emit(log::Level::info, "node", "SIGHUP: reloading configuration and authentication");
      auto r = rt->reload_config("signal:SIGHUP");
      if (!r) {
        log::emit(log::Level::warn, "config", "configuration reload skipped", {{"reason", r.error().message}});
        if (auto a = rt->auth().reload(); !a) log::emit(log::Level::error, "auth", "reload failed", {{"error", a.error().message}});
      }
      continue;
    }
    log::emit(log::Level::info, "node", "termination signal received", {{"signal", sig == SIGINT ? "SIGINT" : "SIGTERM"}});
    break;
  }
  rt->stop();
  rt.reset();
  return 0;
}
