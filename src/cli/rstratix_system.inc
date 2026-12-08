// Included by rstratix.cpp: native installation, components, systemd-backed lifecycle,
// updates, recovery. systemd is the process supervisor; RStratix only supervises worker
// threads inside its own process, so the two never compete.

struct CmdResult {
  int rc = 0;
  std::string out;
};

CmdResult run_capture(const std::vector<std::string>& argv) {
  std::string cmd;
  for (auto& a : argv) {
    cmd += cmd.empty() ? "" : " ";
    cmd += "'";
    for (char c : a) cmd += c == '\'' ? std::string("'\\''") : std::string(1, c);
    cmd += "'";
  }
  cmd += " 2>&1";
  CmdResult r;
  FILE* p = ::popen(cmd.c_str(), "r");
  if (!p) return {127, "cannot run " + argv.front()};
  char buf[4096];
  while (auto n = std::fread(buf, 1, sizeof buf, p)) r.out.append(buf, n);
  int st = ::pclose(p);
  r.rc = WIFEXITED(st) ? WEXITSTATUS(st) : 128;
  return r;
}

int run_inherit(const std::vector<std::string>& argv) {  // streams output (journalctl -f, systemctl status)
  pid_t pid = ::fork();
  if (pid == 0) {
    std::vector<char*> v;
    for (auto& s : argv) v.push_back(const_cast<char*>(s.c_str()));
    v.push_back(nullptr);
    ::execvp(v[0], v.data());
    ::_exit(127);
  }
  int st = 0;
  ::waitpid(pid, &st, 0);
  return WIFEXITED(st) ? WEXITSTATUS(st) : 128;
}

bool is_root() { return ::geteuid() == 0; }
bool have_systemd() { return fs::is_directory("/run/systemd/system"); }

// ------------------------------------------------------------------ layout & manifest
struct Layout {
  std::string bindir, confdir, datadir, logdir, unitdir, sharedir;
  bool user_mode = false;  // per-user install (systemctl --user), no root needed
  json::object to_json() const {
    return {{"bindir", bindir}, {"confdir", confdir}, {"datadir", datadir}, {"logdir", logdir}, {"unitdir", unitdir},
            {"sharedir", sharedir}, {"user_mode", user_mode}};
  }
};

Layout layout_for(const Args& a) {
  Layout l;
  std::string home = std::getenv("HOME") ? std::getenv("HOME") : "/tmp";
  if (a.has("prefix")) {
    auto p = fs::absolute(a.get("prefix")).string();
    l.bindir = p + "/bin";
    l.confdir = p + "/etc/rstratix";
    l.datadir = p + "/var/lib/rstratix";
    l.logdir = p + "/var/log/rstratix";
    l.sharedir = p + "/share/rstratix";
    l.user_mode = !is_root();
    l.unitdir = is_root() ? "/etc/systemd/system" : home + "/.config/systemd/user";
  } else if (is_root()) {
    l = {"/usr/local/bin", "/etc/rstratix", "/var/lib/rstratix", "/var/log/rstratix", "/etc/systemd/system", "/usr/local/share/rstratix", false};
  } else {
    l = {home + "/.local/bin", home + "/.config/rstratix", home + "/.local/share/rstratix/data", home + "/.local/state/rstratix/log",
         home + "/.config/systemd/user", home + "/.local/share/rstratix", true};
  }
  if (a.has("confdir")) l.confdir = a.get("confdir");
  if (a.has("datadir")) l.datadir = a.get("datadir");
  if (a.has("logdir")) l.logdir = a.get("logdir");
  if (a.has("unitdir")) l.unitdir = a.get("unitdir");
  return l;
}

std::string confdir_guess(const Args& a) {
  if (a.has("confdir")) return a.get("confdir");
  if (a.has("prefix")) return layout_for(a).confdir;
  if (fs::exists("/etc/rstratix/rstratix.conf")) return "/etc/rstratix";
  return layout_for(a).confdir;
}

json::object read_manifest(const std::string& confdir) {
  std::ifstream in(confdir + "/install.json");
  if (!in) return {};
  std::stringstream ss;
  ss << in.rdbuf();
  boost::system::error_code ec;
  auto v = json::parse(ss.str(), ec);
  return !ec && v.is_object() ? v.as_object() : json::object{};
}

void write_manifest(const std::string& confdir, const json::object& m) {
  fs::create_directories(confdir);
  std::ofstream(confdir + "/install.json") << json::serialize(m);
}

// Package manager that owns a file ("" = not package-managed)
std::string owning_package(const std::string& path) {
  if (!fs::exists(path)) return {};
  if (auto r = run_capture({"dpkg", "-S", path}); r.rc == 0) return "deb:" + r.out.substr(0, r.out.find(':'));
  if (auto r = run_capture({"rpm", "-qf", path}); r.rc == 0 && r.out.find("not owned") == std::string::npos) return "rpm:" + trim(r.out);
  return {};
}

std::string self_dir() {
  std::error_code ec;
  auto self = fs::read_symlink("/proc/self/exe", ec);
  return ec ? std::string(".") : self.parent_path().string();
}

// ------------------------------------------------------------------ components
struct Component {
  std::string name, description;
  std::vector<std::pair<std::string, std::string>> settings;  // drop-in content
  bool available = true;
  std::string note;
};

const std::vector<Component>& components() {
  static const std::vector<Component> c = {
      {"broker", "core broker, queues, streams, storage engine (always installed)", {}, true, "part of the core package"},
      {"task-engine", "dedicated task-distribution listener (port 7421) with its own auth policy", {{"task_enabled", "true"}, {"task_port", "7421"}}},
      {"management", "management API (used by the CLI and dashboard)", {{"management_enabled", "true"}}},
      {"dashboard", "web administration dashboard + WebSocket gateway", {{"dashboard_enabled", "true"}, {"websocket_enabled", "true"}}},
      {"monitoring", "Prometheus /metrics, monitoring API, alert engine", {{"monitoring_enabled", "true"}, {"alerts_enabled", "true"}, {"metrics_interval_ms", "2000"}, {"metrics_history", "900"}}},
      {"logging", "structured log store: search, export, live tail (instead of journald only)", {{"logging_enabled", "true"}, {"log_files", "true"}, {"log_stderr", "false"}}},
      {"stream-engine", "stream processing pipelines worker", {{"pipelines_enabled", "true"}}},
      {"cluster", "cluster membership (requires --secret and --seeds)", {}},
      {"replication", "configured per queue: \"replicas\": 3 (Raft, needs the cluster component)", {}, false,
       "not a separate component"},
  };
  return c;
}

const Component* find_component(const std::string& n) {
  for (auto& c : components())
    if (c.name == n) return &c;
  return nullptr;
}

std::string dropin_path(const std::string& confdir, const std::string& comp) { return confdir + "/conf.d/50-" + comp + ".conf"; }

Result<std::string> write_component(const std::string& confdir, const std::string& comp, const Args& a, bool dry) {
  auto* c = find_component(comp);
  if (!c) return err(Errc::not_found, "unknown component " + comp + " (see `rstratix component list`)");
  if (!c->available) return err(Errc::unavailable, comp + ": " + c->note);
  if (comp == "broker") return std::string("core component: always installed");
  std::string body = "# RStratix component '" + comp + "': " + c->description + "\n# managed by `rstratix component` - remove with `rstratix component remove " + comp + "`\n";
  for (auto& [k, v] : c->settings) body += k + " = " + v + "\n";
  if (comp == "dashboard") {
    for (auto& f : {confdir + "/../../share/rstratix/dashboard/index.html", std::string("/usr/share/rstratix/dashboard/index.html")})
      if (fs::exists(f)) body += "dashboard_file = " + fs::canonical(f).string() + "\n";
  }
  if (comp == "cluster") {
    auto secret = a.get("secret");
    if (secret.size() < 16) return err(Errc::invalid_argument, "cluster needs --secret (16+ chars, same on every node) and --seeds http://peer:7480,...");
    body += "cluster_secret = " + secret + "\ncluster_seeds = " + a.get("seeds") + "\n";
    if (a.has("node-id")) body += "node_id = " + a.get("node-id") + "\n";
    if (a.has("advertise")) body += "advertise_url = " + a.get("advertise") + "\n";
  }
  auto path = dropin_path(confdir, comp);
  if (dry) return path;
  fs::create_directories(confdir + "/conf.d");
  {
    std::ofstream f(path);
    f << body;
  }
  ::chmod(path.c_str(), comp == "cluster" ? 0600 : 0644);
  return path;
}

// Loads <confdir>/rstratix.conf + conf.d (like rstratixd) for validation.
bool load_installed_config(const std::string& confdir, Config& c, std::vector<std::string>& errors) {
  bool ok = load_config_file(confdir + "/rstratix.conf", c, errors);
  std::vector<std::string> drops;
  std::error_code ec;
  for (auto& e : fs::directory_iterator(confdir + "/conf.d", ec))
    if (e.path().extension() == ".conf") drops.push_back(e.path().string());
  std::sort(drops.begin(), drops.end());
  for (auto& d : drops) {
    std::ifstream in(d);
    for (std::string line; std::getline(in, line);) {
      line = trim(line);
      if (line.empty() || line[0] == '#') continue;
      auto eq = line.find('=');
      if (eq != std::string::npos && !c.set(trim(line.substr(0, eq)), trim(line.substr(eq + 1))))
        errors.push_back(d + ": invalid setting " + trim(line.substr(0, eq)));
    }
  }
  return ok;
}

// ------------------------------------------------------------------ systemd helpers
struct Unit {
  std::string name;
  bool user = false;
  bool exists = false;
};

Unit find_unit(const Args& a) {
  Unit u;
  u.name = a.has("instance") ? "rstratix@" + a.get("instance") + ".service" : "rstratix.service";
  if (!have_systemd()) return u;
  for (bool user : {false, true}) {
    std::vector<std::string> cmd{"systemctl"};
    if (user) cmd.push_back("--user");
    cmd.insert(cmd.end(), {"list-unit-files", u.name, "--no-legend"});
    auto r = run_capture(cmd);
    if (r.rc == 0 && r.out.find("rstratix") != std::string::npos) {
      u.user = user;
      u.exists = true;
      return u;
    }
  }
  return u;
}

int systemctl(const Unit& u, const std::string& verb, bool quiet = false) {
  std::vector<std::string> cmd{"systemctl"};
  if (u.user) cmd.push_back("--user");
  cmd.insert(cmd.end(), {verb, u.name});
  auto r = run_capture(cmd);
  if (r.rc != 0 && !quiet) {
    std::cerr << trim(r.out) << "\n";
    if (!u.user && !is_root() && r.out.find("ccess") != std::string::npos) std::cerr << "hint: run with sudo\n";
  }
  return r.rc;
}

std::map<std::string, std::string> unit_props(const Unit& u) {
  std::vector<std::string> cmd{"systemctl"};
  if (u.user) cmd.push_back("--user");
  cmd.insert(cmd.end(), {"show", u.name, "--property=ActiveState,SubState,MainPID,ExecMainStartTimestamp,UnitFileState,MemoryCurrent,NRestarts,Result"});
  std::map<std::string, std::string> m;
  for (auto& line : split(run_capture(cmd).out, '\n')) {
    auto eq = line.find('=');
    if (eq != std::string::npos) m[line.substr(0, eq)] = line.substr(eq + 1);
  }
  return m;
}

bool node_healthy(const Profile& p, int attempts = 1) {
  for (int i = 0; i < attempts; ++i) {
    auto h = net::http_fetch({p.server + "/healthz", "GET", "", {}, std::chrono::milliseconds(800), p.ca, !p.insecure});
    if (h && h->status == 200) return true;
    if (i + 1 < attempts) std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  return false;
}

// ------------------------------------------------------------------ install
std::string unit_text(const Layout& l, const std::string& user) {
  return std::format(R"([Unit]
Description=RStratix messaging, streaming and task-distribution node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
{}ExecStart={}/rstratixd --config={}/rstratix.conf --config_dir={}/conf.d
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=3
TimeoutStopSec=60
LimitNOFILE=1048576
WorkingDirectory={}
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy={}
)", user.empty() ? "" : "User=" + user + "\nGroup=" + user + "\n", l.bindir, l.confdir, l.confdir, l.datadir,
                     l.user_mode ? "default.target" : "multi-user.target");
}

int cmd_install(const Args& a) {
  auto l = layout_for(a);
  bool dry = a.has("dry-run");
  std::string type = a.get("type"), prof = a.get("profile");
  auto comps = a.all("component");
  if (type.empty() && prof.empty() && comps.empty()) {
    if (!::isatty(0)) die("non-interactive: pass --profile minimal|standard|full|custom or --type");
    std::cout << "RStratix Installation Manager\n\nSelect Installation Type:\n\n"
                 "[1] Standalone (minimal: broker + tasks + storage + CLI)\n[2] Distributed Cluster\n[3] Production Server\n"
                 "[4] Docker Deployment (optional extension)\n[5] Kubernetes Deployment (optional extension)\n[6] Custom Installation\n\n";
    auto c = prompt("Select installation", "1");
    static const char* types[] = {"standalone", "cluster", "production", "docker", "kubernetes", "custom"};
    int n = std::clamp(std::atoi(c.c_str()), 1, 6);
    type = types[n - 1];
    if (type == "custom") {
      std::cout << "\nComponents (broker is always installed):\n";
      for (auto& cp : components())
        if (cp.name != "broker" && cp.available) std::cout << "  " << cp.name << " - " << cp.description << "\n";
      for (auto& x : split(prompt("Components (comma separated)", "management"), ',')) if (!trim(x).empty()) comps.push_back(trim(x));
    }
  }
  if (type == "docker" || type == "kubernetes") {
    auto out = a.get("output", type == "docker" ? "rstratix-docker" : "rstratix-kubernetes");
    std::vector<std::string> sources = {"/usr/share/rstratix/" + type, l.sharedir + "/" + type, self_dir() + "/../share/rstratix/" + type,
                                        self_dir() + "/../deploy/" + (type == "docker" ? "docker" : "helm")};
    for (auto& s : sources)
      if (fs::is_directory(s)) {
        if (dry) return std::cout << "would copy " << s << " -> " << out << "\n", 0;
        fs::create_directories(out);
        fs::copy(s, out, fs::copy_options::recursive | fs::copy_options::overwrite_existing);
        std::cout << type << " deployment files written to " << out << "/ (" << (type == "docker" ? "docker compose up -d" : "helm install rstratix " + out) << ")\n";
        return 0;
      }
    die(type + " deployment files are not installed: install the optional package rstratix-" + type);
  }
  if (prof.empty()) prof = type == "standalone" || type.empty() || type == "binary" ? "minimal" : type == "production" ? "production" : type == "cluster" ? "cluster" : "minimal";
  if (std::find(Config::profiles().begin(), Config::profiles().end(), prof) == Config::profiles().end()) die("unknown profile " + prof);
  if (std::find(comps.begin(), comps.end(), "all") != comps.end()) {
    comps.clear();
    for (auto& c : components())
      if (c.available && c.name != "cluster" && c.name != "broker") comps.push_back(c.name);
  }
  if (prof == "full")
    for (auto* c : {"management", "dashboard", "monitoring", "logging", "stream-engine"})
      if (std::find(comps.begin(), comps.end(), c) == comps.end()) comps.push_back(c);
  // the dashboard is part of every install (as in the core package); opt out with --no-dashboard
  if (!a.has("no-dashboard") && std::find(comps.begin(), comps.end(), "dashboard") == comps.end()) comps.push_back("dashboard");
  if (prof == "standard")
    for (auto* c : {"management", "monitoring"})
      if (std::find(comps.begin(), comps.end(), c) == comps.end()) comps.push_back(c);

  // A package provides the binaries only in /usr/bin: an install elsewhere (--prefix)
  // still copies its own.
  auto pkg = fs::path(l.bindir) == fs::path("/usr/bin") ? owning_package("/usr/bin/rstratixd") : std::string();
  bool use_systemd = have_systemd() && !a.has("no-systemd") && (is_root() || l.user_mode);
  std::string svc_user = (!l.user_mode && is_root()) ? a.get("user", "rstratix") : std::string();
  // ---- plan
  std::vector<std::string> plan;
  bool copy_bins = pkg.empty() && fs::path(self_dir()) != fs::path(l.bindir);
  if (!pkg.empty()) plan.push_back("binaries already provided by package " + pkg.substr(4) + " (left unchanged)");
  else if (copy_bins) plan.push_back("copy rstratixd, rstratix, rsxctl from " + self_dir() + " to " + l.bindir);
  if (copy_bins && fs::exists(fs::path(self_dir()) / ".." / "lib" / "libjemalloc.so.2"))
    plan.push_back("copy the bundled jemalloc library to " + (fs::path(l.bindir).parent_path() / "lib").string());
  plan.push_back("create " + l.confdir + "/conf.d, " + l.datadir + ", " + l.logdir);
  auto conf = l.confdir + "/rstratix.conf";
  bool keep_conf = fs::exists(conf) && !a.has("force");
  plan.push_back(keep_conf ? "keep existing " + conf + " (use --force to regenerate; the old file is backed up)" : "write " + conf + " (profile " + prof + ")");
  for (auto& c : comps) plan.push_back("enable component " + c + " (" + dropin_path(l.confdir, c) + ")");
  if (!svc_user.empty()) plan.push_back("create system user '" + svc_user + "' if missing and give it " + l.datadir + " and " + l.logdir);
  if (use_systemd) plan.push_back(std::string("install systemd ") + (l.user_mode ? "user " : "") + "unit " + l.unitdir + "/rstratix.service");
  else plan.push_back("no systemd unit (systemd unavailable or --no-systemd): use `rstratix start` / `rstratix stop`");
  if (a.has("enable")) plan.push_back("enable automatic start at boot");
  if (a.has("start")) plan.push_back("start the node");
  std::cout << "RStratix installation plan (" << (l.user_mode ? "per-user" : "system") << "):\n";
  for (auto& p : plan) std::cout << "  - " << p << "\n";
  if (dry) return std::cout << "(dry run: nothing changed)\n", 0;
  if (!l.user_mode && !is_root() && !a.has("prefix")) die("system installation requires root: run with sudo (or use --prefix DIR)");

  json::array files, dirs;
  for (auto& d : {l.confdir, l.confdir + "/conf.d", l.datadir, l.logdir}) {
    if (!fs::exists(d)) dirs.push_back(json::string(d));
    fs::create_directories(d);
  }
  // A node already running from this installation is restarted at the end, so that it runs
  // the binaries just installed (a reinstall or upgrade over a running node).
  Unit svc{"rstratix.service", l.user_mode, true};
  bool was_active = use_systemd && copy_bins &&
                    run_capture(l.user_mode ? std::vector<std::string>{"systemctl", "--user", "is-active", "--quiet", svc.name}
                                            : std::vector<std::string>{"systemctl", "is-active", "--quiet", svc.name})
                            .rc == 0;
  // Copies through a temporary file and a rename: overwriting the file of a running program in
  // place fails with "Text file busy", and the rename leaves the running process its old copy.
  auto install_file = [](const fs::path& src, const fs::path& dst) {
    auto tmp = dst;
    tmp += ".new";
    fs::copy_file(src, tmp, fs::copy_options::overwrite_existing);
    fs::permissions(tmp, fs::perms::owner_all | fs::perms::group_read | fs::perms::group_exec | fs::perms::others_read | fs::perms::others_exec);
    fs::rename(tmp, dst);
  };
  if (copy_bins) {
    fs::create_directories(l.bindir);
    for (auto* b : {"rstratixd", "rstratix", "rsxctl"}) {
      auto src = fs::path(self_dir()) / b;
      if (!fs::exists(src)) {
        std::cerr << "warning: " << src.string() << " not found, skipped\n";
        continue;
      }
      auto dst = fs::path(l.bindir) / b;
      install_file(src, dst);
      files.push_back(json::string(dst.string()));
    }
    // The binary tarball bundles the jemalloc library rstratixd needs; the binaries find it in
    // ../lib next to their own directory, so it goes to <bindir>/../lib.
    if (auto lib = fs::path(self_dir()) / ".." / "lib" / "libjemalloc.so.2"; fs::exists(lib)) {
      auto libdir = fs::path(l.bindir).parent_path() / "lib";
      fs::create_directories(libdir);
      install_file(lib, libdir / "libjemalloc.so.2");
      files.push_back(json::string((libdir / "libjemalloc.so.2").string()));
    }
  }
  if (!keep_conf) {
    Config c;
    Config::apply_profile(c, prof);
    c.data_dir = l.datadir;
    c.log_dir = l.logdir;
    c.auth_required = true;
    if (a.has("tcp-port")) c.set("tcp_port", a.get("tcp-port"));
    if (a.has("http-port")) c.set("http_port", a.get("http-port"));
    if (a.has("bind")) c.tcp_host = c.http_host = a.get("bind");
    auto r = c.validate();
    if (!r.ok()) die("generated configuration is invalid: " + r.errors.front());
    write_config_file(conf, c);
    files.push_back(json::string(conf));
  }
  for (auto& c : comps) {
    auto r = write_component(l.confdir, c, a, false);
    if (!r) die(r.error().message);
    files.push_back(json::string(*r));
  }
  Config check;
  std::vector<std::string> errs;
  load_installed_config(l.confdir, check, errs);
  for (auto& e : errs) std::cerr << "warning: " << e << "\n";
  if (!print_report(check)) die("the installed configuration does not validate; fix it with `rstratix config --file " + conf + "`");
  if (!svc_user.empty()) {
    if (run_capture({"getent", "passwd", svc_user}).rc != 0)
      if (auto r = run_capture({"useradd", "--system", "--home-dir", l.datadir, "--shell", "/usr/sbin/nologin", "--user-group", svc_user}); r.rc != 0)
        die("useradd failed: " + r.out);
    run_capture({"chown", "-R", svc_user + ":" + svc_user, l.datadir, l.logdir});
    run_capture({"chgrp", svc_user, conf});
    ::chmod(conf.c_str(), 0640);
  }
  std::string unit_path;
  if (use_systemd) {
    fs::create_directories(l.unitdir);
    unit_path = l.unitdir + "/rstratix.service";
    std::ofstream(unit_path) << unit_text(l, svc_user);
    files.push_back(json::string(unit_path));
    Unit u{"rstratix.service", l.user_mode, true};
    run_capture(l.user_mode ? std::vector<std::string>{"systemctl", "--user", "daemon-reload"} : std::vector<std::string>{"systemctl", "daemon-reload"});
    if (a.has("enable")) systemctl(u, "enable");
    if (was_active) {
      systemctl(u, "restart");
      std::cout << "the running node was restarted with the new binaries\n";
    } else if (a.has("start")) systemctl(u, "start");
  }
  json::object m{{"version", RSTRATIX_VERSION}, {"profile", prof}, {"components", jsonu::to_array(comps)}, {"layout", l.to_json()},
                 {"files", std::move(files)}, {"dirs", std::move(dirs)}, {"unit", unit_path}, {"package", pkg},
                 {"installed_at", std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()}};
  write_manifest(l.confdir, m);
  std::cout << "\nInstalled. Next steps:\n";
  std::cout << "  " << (use_systemd ? std::string(l.user_mode ? "" : "sudo ") + "rstratix start" : "rstratix start --file " + conf) << "\n";
  std::cout << "  " << (l.user_mode ? "" : "sudo ") << "rstratix generate --token --data-dir " << l.datadir << "\n";
  if (use_systemd && !a.has("enable")) std::cout << "  " << (l.user_mode ? "" : "sudo ") << "rstratix enable        # start at boot\n";
  return 0;
}

int cmd_uninstall(const Args& a) {
  auto confdir = confdir_guess(a);
  auto m = read_manifest(confdir);
  auto pkg = owning_package("/usr/bin/rstratixd");
  if (a.has("component")) {
    std::vector<std::string> paths;
    for (auto& c : a.all("component")) {
      auto p = dropin_path(confdir, c);
      if (!fs::exists(p)) die("component " + c + " is not installed (" + p + ")");
      if (auto o = owning_package(p); !o.empty()) {
        if (o.substr(4) == "rstratix") {  // shipped inside the core package (dashboard): disable, keep the conffile
          std::cout << "Will disable " << c << " in " << p << " (the file belongs to the core package and is kept)\n";
          if (!confirm("Proceed?", a)) return 1;
          std::ofstream f(p, std::ios::trunc);
          f << "# " << c << " disabled with `rstratix component remove " << c << "`; re-enable with `rstratix component install " << c << "`.\n"
            << c << "_enabled = false\n";
          if (c == "dashboard") f << "websocket_enabled = false\n";
          if (!f) die("cannot write " + p);
          std::cout << "disabled; apply with `rstratix restart`\n";
          return 0;
        }
        die(c + " was installed by package " + o.substr(4) + ": remove it with your package manager (e.g. sudo apt remove " + o.substr(4) + ")");
      }
      paths.push_back(p);
    }
    std::cout << "Will delete:\n";
    for (auto& p : paths) std::cout << "  " << p << "\n";
    if (!confirm("Proceed?", a)) return 1;
    for (auto& p : paths) fs::remove(p);
    std::cout << "removed; apply with `rstratix restart`\n";
    return 0;
  }
  if (!pkg.empty() && m.empty()) {
    auto name = pkg.substr(4);
    std::cout << "RStratix was installed by the package manager (" << name << ").\n  keep data/config:  sudo "
              << (pkg.starts_with("deb") ? "apt remove " : "dnf remove ") << name << "\n  remove everything: sudo "
              << (pkg.starts_with("deb") ? "apt purge " : "dnf remove ") << name << (pkg.starts_with("rpm") ? " && sudo rm -rf /var/lib/rstratix /etc/rstratix /var/log/rstratix" : "") << "\n";
    return 0;
  }
  if (m.empty()) die("no RStratix installation manifest in " + confdir + " (pass --confdir or --prefix)");
  auto layout = jsonu::obj(m, "layout");
  bool purge = a.has("purge");
  bool only_services = a.has("services");
  std::vector<std::string> remove;
  auto unit = jsonu::str(m, "unit");
  if (!unit.empty()) remove.push_back(unit);
  if (!only_services)
    for (auto& f : m["files"].as_array()) {
      auto p = std::string(f.as_string());
      if (p.starts_with(jsonu::str(layout, "bindir"))) remove.push_back(p);
    }
  if (a.has("config") || purge) remove.push_back(jsonu::str(layout, "confdir") + "  (configuration)");
  if (a.has("logs") || purge) remove.push_back(jsonu::str(layout, "logdir") + "  (logs)");
  if (purge) remove.push_back(jsonu::str(layout, "datadir") + "  (ALL MESSAGE DATA)");
  std::cout << "Will " << (unit.empty() ? "" : "stop and disable rstratix.service, then ") << "delete:\n";
  for (auto& r : remove) std::cout << "  " << r << "\n";
  if (!purge) std::cout << "Preserved: " << jsonu::str(layout, "datadir") << " (data)" << (a.has("config") ? "" : ", " + jsonu::str(layout, "confdir") + " (config)")
                        << (a.has("logs") ? "" : ", " + jsonu::str(layout, "logdir") + " (logs)") << "\n";
  if (!confirm(purge ? "Permanently delete RStratix AND all its data?" : "Proceed?", a)) return 1;
  if (!unit.empty() && have_systemd()) {
    Unit u{"rstratix.service", jsonu::boolean(layout, "user_mode"), true};
    systemctl(u, "stop", true);
    systemctl(u, "disable", true);
  }
  std::error_code ec;
  if (!unit.empty()) fs::remove(unit, ec);
  if (!only_services)
    for (auto& f : m["files"].as_array()) {
      auto p = std::string(f.as_string());
      if (p.starts_with(jsonu::str(layout, "bindir"))) fs::remove(p, ec);
    }
  if (a.has("logs") || purge) fs::remove_all(jsonu::str(layout, "logdir"), ec);
  if (purge) fs::remove_all(jsonu::str(layout, "datadir"), ec);
  if (a.has("config") || purge) fs::remove_all(jsonu::str(layout, "confdir"), ec);
  else if (!only_services) {
    m["uninstalled_at"] = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    write_manifest(jsonu::str(layout, "confdir"), m);
  }
  if (have_systemd() && !unit.empty()) run_capture(jsonu::boolean(layout, "user_mode") ? std::vector<std::string>{"systemctl", "--user", "daemon-reload"} : std::vector<std::string>{"systemctl", "daemon-reload"});
  std::cout << "uninstalled\n";
  return 0;
}

int cmd_component(const Args& a) {
  auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("list");
  auto confdir = confdir_guess(a);
  if (sub == "list") {
    Config eff;
    std::vector<std::string> errs;
    bool have_conf = load_installed_config(confdir, eff, errs);
    auto enabled = [&](const std::string& n) -> std::string {
      if (!have_conf) return "?";
      bool on = n == "broker" ? eff.listener("broker").enabled
                : n == "task-engine" ? eff.task_enabled
                : n == "management" ? eff.listener("management").enabled
                : n == "dashboard" ? eff.listener("dashboard").enabled
                : n == "monitoring" ? eff.listener("monitoring").enabled && eff.alerts_enabled
                : n == "logging" ? eff.listener("logging").enabled && eff.log_files
                : n == "stream-engine" ? eff.pipelines_enabled
                : n == "cluster" ? !eff.cluster_secret.empty() : false;
      return on ? "yes" : "no";
    };
    json::array rows;
    for (auto& c : components()) {
      auto p = dropin_path(confdir, c.name);
      bool dropin = fs::exists(p);
      auto owner = dropin ? owning_package(p) : std::string();
      std::string source = c.name == "broker" ? "core" : dropin ? (owner.empty() ? "rstratix component" : "package " + owner.substr(4))
                                                                : enabled(c.name) == "yes" ? "profile " + eff.profile : "";
      rows.push_back(json::object{{"component", c.name}, {"enabled", c.available ? enabled(c.name) : "n/a"}, {"source", source},
                                  {"description", c.available ? c.description : c.description + " (" + c.note + ")"}});
    }
    table(rows, {{"COMPONENT", "component"}, {"ENABLED", "enabled"}, {"SOURCE", "source"}, {"DESCRIPTION", "description"}}, a);
    std::cout << "\nconfiguration directory: " << confdir << "\n";
    return 0;
  }
  if (a.pos.size() < 3) die("usage: rstratix component install|remove NAME");
  if (sub == "install" || sub == "add") {
    for (std::size_t i = 2; i < a.pos.size(); ++i) {
      auto r = write_component(confdir, a.pos[i], a, a.has("dry-run"));
      if (!r) die(r.error().message);
      std::cout << a.pos[i] << ": " << (a.has("dry-run") ? "would write " : "") << *r << "\n";
    }
    Config c;
    std::vector<std::string> errs;
    if (load_installed_config(confdir, c, errs) && !print_report(c)) std::cerr << "the configuration does not validate yet; adjust it before restarting\n";
    std::cout << "activate with: rstratix restart   (listeners bind at startup)\n";
    return 0;
  }
  if (sub == "remove" || sub == "uninstall") {
    Args b = a;
    b.flags.emplace("component", a.pos[2]);
    return cmd_uninstall(b);
  }
  die("unknown component command " + sub);
}

// ------------------------------------------------------------------ lifecycle
int cmd_lifecycle(const std::string& verb, Api& api, const Args& a) {
  std::vector<std::string> names(a.pos.begin() + 1, a.pos.end());
  auto u = find_unit(a);
  if (!names.empty()) {  // component-level: internal services of the running node
    if (verb == "reload") {
      print_json(api.call("POST", "/api/v1/config/reload"));
      return 0;
    }
    auto action = verb == "enable" ? "enable" : verb == "disable" ? "disable" : verb;
    for (auto& n : names) {
      auto v = api.call("POST", "/api/v1/services/" + n + "/" + action);
      std::cout << n << ": " << action << " -> " << scalar(v.as_object().contains("status") ? v.as_object().at("status") : v.as_object().at("services")) << "\n";
    }
    return 0;
  }
  if (u.exists) {
    int rc = systemctl(u, verb);
    if (rc != 0) return rc;
    if (verb == "start" || verb == "restart") {
      if (!node_healthy(api.p, 50)) {
        std::cerr << "systemd started the unit but the node is not healthy at " << api.p.server << "; recent logs:\n";
        run_inherit({"journalctl", u.user ? "--user-unit" : "-u", u.name, "-n", "30", "--no-pager"});
        return 2;
      }
      std::cout << u.name << " " << verb << "ed and healthy\n";
    } else {
      std::cout << u.name << ": " << verb << " done\n";
    }
    return 0;
  }
  // no systemd unit: development / --prefix-less runs
  if (verb == "start") return cmd_start(a);
  if (verb == "stop") return cmd_stop(api, a);
  if (verb == "restart") {
    if (node_healthy(api.p)) {
      Args yes = a;
      yes.flags.emplace("yes", "true");
      cmd_stop(api, yes);
      for (int i = 0; i < 100 && node_healthy(api.p); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return cmd_start(a);
  }
  if (verb == "reload") return print_json(api.call("POST", "/api/v1/config/reload")), 0;
  die("no systemd unit " + u.name + " installed: run `sudo rstratix install` (or use `rstratix service " + verb + " NAME` for internal services)");
}

int cmd_status(Api& api, const Args& a) {
  std::vector<std::string> names(a.pos.begin() + 1, a.pos.end());
  if (!names.empty()) {
    for (auto& n : names) {
      auto v = api.call("GET", "/api/v1/services/" + n);
      kv(v, a, {{"Service", "name"}, {"Status", "status"}, {"Healthy", "healthy"}, {"Health", "health_detail"}, {"PID", "pid"},
                {"CPU %", "cpu_pct"}, {"Restarts", "restarts"}, {"Started", "started_at"}, {"Last error", "last_error"}});
    }
    return 0;
  }
  auto u = find_unit(a);
  json::object out;
  if (u.exists) {
    auto p = unit_props(u);
    std::cout << std::format("{}: {} ({})   boot: {}   pid: {}   since: {}   restarts: {}   memory: {}\n", u.name, state_color(p["ActiveState"]),
                             p["SubState"], p["UnitFileState"], p["MainPID"], p["ExecMainStartTimestamp"], p["NRestarts"],
                             p["MemoryCurrent"].empty() || p["MemoryCurrent"] == "[not set]" ? "-" : fmt_bytes(std::stod(p["MemoryCurrent"])));
  } else {
    std::cout << "systemd unit: not installed (" << (have_systemd() ? "run `sudo rstratix install`" : "no systemd") << ")\n";
  }
  if (!node_healthy(api.p)) {
    std::cout << "node: not reachable at " << api.p.server << "\n";
    return 3;  // LSB: program is not running
  }
  auto info = api.call("GET", "/api/v1/system", {}, true);
  if (info.is_object() && info.as_object().contains("version"))
    std::cout << std::format("node: running   version {}   pid {}   profile {}   data {}\n", jsonu::str(info.as_object(), "version"),
                             jsonu::num<int>(info.as_object(), "pid"), jsonu::str(info.as_object(), "profile"), jsonu::str(info.as_object(), "data_dir"));
  auto svcs = api.call("GET", "/api/v1/services", {}, true);
  if (svcs.is_array()) {
    if (!a.has("all")) {
      json::array filtered;
      for (auto& s : svcs.as_array())
        if (s.as_object().at("status") != "disabled") filtered.push_back(s);
      svcs = filtered;
    }
    table(svcs, {{"SERVICE", "name"}, {"STATUS", "status", colored}, {"HEALTHY", "healthy"}, {"CPU", "cpu_pct", pct_col},
                 {"RESTARTS", "restarts"}, {"STARTED", "started_at", time_col}, {"LAST ERROR", "last_error"}}, a);
  }
  return 0;
}

int cmd_journal_logs(const Args& a) {
  auto u = find_unit(a);
  if (!u.exists) die("the log API is not available and no systemd unit is installed");
  std::vector<std::string> cmd{"journalctl", u.user ? "--user-unit" : "-u", u.name, "--no-pager", "-o", "short-iso"};
  if (a.has("follow")) cmd.push_back("-f");
  cmd.insert(cmd.end(), {"-n", a.get("tail", "200")});
  if (a.has("since")) {
    auto s = a.get("since");
    if (!s.empty() && std::isdigit(static_cast<unsigned char>(s[0])) && !std::isdigit(static_cast<unsigned char>(s.back()))) {
      auto unit = s.back();
      s = "-" + s.substr(0, s.size() - 1) + (unit == 'h' ? "h" : unit == 'm' ? "min" : unit == 'd' ? "d" : "s");
    }
    cmd.insert(cmd.end(), {"--since", s});
  }
  if (a.has("level")) {
    auto l = a.get("level");
    cmd.insert(cmd.end(), {"-p", l == "error" ? "err" : l == "warn" ? "warning" : l == "debug" || l == "trace" ? "debug" : "info"});
  }
  if (a.has("search")) cmd.insert(cmd.end(), {"--grep", a.get("search")});
  if (a.pos.size() > 1) cmd.insert(cmd.end(), {"--grep", a.pos[1]});
  std::cerr << "(log store not enabled: reading journald; install the logging component for search by trace/request id)\n";
  return run_inherit(cmd);
}

// ------------------------------------------------------------------ update / version / recover
std::vector<int> parse_version(const std::string& v) {
  std::vector<int> out;
  for (auto& p : split(v, '.')) out.push_back(std::atoi(p.c_str()));
  while (out.size() < 3) out.push_back(0);
  return out;
}

int cmd_version(Api& api, const Args& a) {
  std::cout << "rstratix CLI " << RSTRATIX_VERSION << "\n";
  auto pkg = owning_package("/usr/bin/rstratixd");
  std::cout << "installation: " << (pkg.empty() ? "binary/source" : "package " + pkg.substr(4)) << "\n";
  if (node_healthy(api.p)) {
    auto info = api.call("GET", "/api/v1/system", {}, true);
    if (info.is_object() && info.as_object().contains("version"))
      std::cout << "node " << api.p.server << ": " << jsonu::str(info.as_object(), "version") << " (storage format "
                << jsonu::num<int>(info.as_object(), "storage_format") << ")\n";
  }
  return 0;
}

int cmd_update(const Args& a) {
  auto pkg = owning_package("/usr/bin/rstratixd");
  bool check = a.has("check");
  if (!pkg.empty()) {
    auto name = pkg.substr(4);
    if (pkg.starts_with("deb")) {
      if (check) {
        auto r = run_capture({"apt-cache", "policy", name});
        std::cout << r.out;
        return 0;
      }
      std::vector<std::string> cmd{"apt-get", "install", "-y", "--only-upgrade", a.has("version") ? name + "=" + a.get("version") : name};
      if (!is_root()) die("run: sudo apt-get install --only-upgrade " + name + "   (or sudo rstratix update)");
      return run_inherit(cmd);
    }
    if (check) return run_inherit({"dnf", "check-update", name});
    if (!is_root()) die("run: sudo dnf upgrade " + name);
    return run_inherit({"dnf", "upgrade", "-y", a.has("version") ? name + "-" + a.get("version") : name});
  }
  // binary installation: release manifest {"channels":{"stable":{"version","url","sha256"}}}
  auto confdir = confdir_guess(a);
  auto m = read_manifest(confdir);
  if (a.has("history")) {
    print_json(m.contains("upgrades") ? m["upgrades"] : json::value(json::array{}));
    return 0;
  }
  auto layout = jsonu::obj(m, "layout");
  auto bindir = jsonu::str(layout, "bindir", self_dir());
  if (a.has("rollback")) {
    auto ups = m.contains("upgrades") ? m["upgrades"].as_array() : json::array{};
    if (ups.empty()) die("no previous version to roll back to");
    auto last = ups.back().as_object();
    auto backup = jsonu::str(last, "backup");
    if (!confirm("Restore binaries of version " + jsonu::str(last, "from") + " from " + backup + "?", a)) return 1;
    for (auto* b : {"rstratixd", "rstratix", "rsxctl"})
      if (fs::exists(backup + "/" + b)) fs::copy_file(backup + "/" + b, bindir + "/" + b, fs::copy_options::overwrite_existing);
    std::cout << "rolled back to " << jsonu::str(last, "from") << "; restart with `rstratix restart`\n";
    return 0;
  }
  auto url = a.get("url", jsonu::str(m, "update_url", std::getenv("RSTRATIX_UPDATE_URL") ? std::getenv("RSTRATIX_UPDATE_URL") : ""));
  if (url.empty()) die("binary installation without a release channel: pass --url https://.../releases.json (or set RSTRATIX_UPDATE_URL)");
  auto res = net::http_fetch({url, "GET", "", {}, std::chrono::milliseconds(15000)});
  if (!res || res->status != 200) die("cannot fetch release manifest " + url + ": " + (res ? std::to_string(res->status) : res.error().message));
  boost::system::error_code ec;
  auto mv = json::parse(res->body, ec);
  if (ec || !mv.is_object()) die("malformed release manifest");
  auto channel = a.get("channel", a.has("stable") ? "stable" : "stable");
  json::object rel;
  if (a.has("version")) {
    for (auto& [ch, r] : jsonu::obj(mv.as_object(), "channels"))
      if (r.is_object() && jsonu::str(r.as_object(), "version") == a.get("version")) rel = r.as_object();
    for (auto& r : mv.as_object().contains("releases") ? mv.as_object().at("releases").as_array() : json::array{})
      if (jsonu::str(r.as_object(), "version") == a.get("version")) rel = r.as_object();
  } else {
    rel = jsonu::obj(jsonu::obj(mv.as_object(), "channels"), channel.c_str());
  }
  if (rel.empty()) die("no release found for " + (a.has("version") ? "version " + a.get("version") : "channel " + channel));
  auto target = jsonu::str(rel, "version");
  bool newer = parse_version(target) > parse_version(RSTRATIX_VERSION);
  std::cout << std::format("installed {}, {} {} {}\n", RSTRATIX_VERSION, a.has("version") ? "requested" : channel, target,
                           newer ? "(update available)" : "(up to date)");
  if (check || (!newer && !a.has("version"))) return 0;
  if (!confirm("Install RStratix " + target + "? (binaries are backed up first; data is not modified)", a)) return 1;
  auto tar = net::http_fetch({jsonu::str(rel, "url"), "GET", "", {}, std::chrono::milliseconds(300000)});
  if (!tar || tar->status != 200) die("download failed");
  auto got = auth::TokenStore::sha256_hex(tar->body);
  if (got != jsonu::str(rel, "sha256")) die("checksum mismatch: expected " + jsonu::str(rel, "sha256") + ", got " + got + " - aborting");
  auto stage = fs::temp_directory_path() / ("rstratix-update-" + target);
  fs::remove_all(stage);
  fs::create_directories(stage);
  std::ofstream(stage / "release.tar.gz", std::ios::binary) << tar->body;
  if (auto r = run_capture({"tar", "-xzf", (stage / "release.tar.gz").string(), "-C", stage.string()}); r.rc != 0) die("cannot unpack release: " + r.out);
  std::string newbin;
  for (auto& e : fs::recursive_directory_iterator(stage))
    if (e.path().filename() == "rstratixd") newbin = e.path().parent_path().string();
  if (newbin.empty()) die("release archive does not contain rstratixd");
  // verify the new binary accepts the current configuration before switching
  auto conf = confdir + "/rstratix.conf";
  if (fs::exists(conf))
    if (auto r = run_capture({newbin + "/rstratixd", "--config=" + conf, "--config_dir=" + confdir + "/conf.d", "--check-config"}); r.rc != 0)
      die("the new version rejects the current configuration; not updated:\n" + r.out);
  auto backup = jsonu::str(layout, "datadir", "/var/lib/rstratix") + "/../rstratix-upgrades/" + std::string(RSTRATIX_VERSION);
  fs::create_directories(backup);
  for (auto* b : {"rstratixd", "rstratix", "rsxctl"})
    if (fs::exists(bindir + "/" + b)) fs::copy_file(bindir + "/" + b, backup + "/" + b, fs::copy_options::overwrite_existing);
  auto u = find_unit(a);
  if (u.exists) systemctl(u, "stop");
  for (auto* b : {"rstratixd", "rstratix", "rsxctl"})
    if (fs::exists(newbin + "/" + b)) {
      auto tmp = bindir + "/." + b + ".new";
      fs::copy_file(newbin + "/" + b, tmp, fs::copy_options::overwrite_existing);
      fs::rename(tmp, bindir + "/" + b);  // atomic replace
    }
  bool ok = true;
  if (u.exists) {
    systemctl(u, "start");
    ok = node_healthy(profile(a), 75);
    if (!ok) {
      std::cerr << "new version failed its health check: rolling back\n";
      for (auto* b : {"rstratixd", "rstratix", "rsxctl"})
        if (fs::exists(backup + "/" + b)) fs::copy_file(backup + "/" + b, bindir + "/" + b, fs::copy_options::overwrite_existing);
      systemctl(u, "restart");
    }
  }
  auto ups = m.contains("upgrades") ? m["upgrades"].as_array() : json::array{};
  ups.push_back(json::object{{"from", RSTRATIX_VERSION}, {"to", target}, {"ok", ok}, {"backup", backup},
                             {"at", std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()}});
  m["upgrades"] = std::move(ups);
  m["update_url"] = url;
  write_manifest(confdir, m);
  std::cout << (ok ? "updated to " + target + (u.exists ? "" : " (restart the node to run it)") : std::string("update rolled back")) << "\n";
  return ok ? 0 : 2;
}

int cmd_recover(Api& api, const Args& a) {
  if (!node_healthy(api.p)) {
    auto u = find_unit(a);
    std::cout << "node not reachable at " << api.p.server << "\n";
    if (u.exists) {
      std::cout << "starting " << u.name << " (storage crash recovery runs automatically on startup)\n";
      if (systemctl(u, "start") != 0 || !node_healthy(api.p, 75)) {
        run_inherit({"journalctl", u.user ? "--user-unit" : "-u", u.name, "-n", "40", "--no-pager"});
        return 2;
      }
    } else {
      return cmd_start(a);
    }
  }
  int recovered = 0;
  auto services = api.call("GET", "/api/v1/services");  // named: a member of a temporary dies before the loop body
  for (auto& s : services.as_array()) {
    auto& o = s.as_object();
    if (o.at("status") == "failed" || (o.at("status") == "running" && !o.at("healthy").as_bool())) {
      auto r = api.call("POST", "/api/v1/services/" + jsonu::str(o, "name") + "/recover", {}, true);
      std::cout << jsonu::str(o, "name") << ": " << (r.is_object() && r.as_object().contains("error") ? "recovery failed: " + jsonu::str(r.as_object(), "message") : std::string("recovered")) << "\n";
      ++recovered;
    }
  }
  if (!recovered) std::cout << "no failed services\n";
  auto v = api.call("GET", "/api/v1/diagnostics?verify_storage=true&probe_peers=true");
  std::cout << "diagnostics: " << state_color(jsonu::str(v.as_object(), "status")) << "\n";
  for (auto& c : v.as_object()["checks"].as_array())
    if (jsonu::str(c.as_object(), "status") != "ok")
      std::cout << "  " << jsonu::str(c.as_object(), "check") << ": " << jsonu::str(c.as_object(), "summary") << "\n     fix: " << jsonu::str(c.as_object(), "recommendation") << "\n";
  return 0;
}
