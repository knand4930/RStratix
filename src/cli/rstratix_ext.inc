// Included by rstratix.cpp (inside its anonymous namespace): token generation, auth
// and user management, local configuration editor, dashboard and lifecycle commands.

std::string prompt(const std::string& q, const std::string& def = {}) {
  std::cerr << q << (def.empty() ? "" : " [" + def + "]") << ": ";
  std::string s;
  if (!std::getline(std::cin, s)) return def;
  s = trim(s);
  return s.empty() ? def : s;
}

bool confirm(const std::string& q, const Args& a) {
  if (a.has("yes")) return true;
  if (!::isatty(0)) die(q + " (non-interactive: pass --yes)");
  auto ans = prompt(q + " [y/N]");
  return ans == "y" || ans == "Y" || ans == "yes";
}

std::string role_alias(std::string r) {
  if (r == "admin" || r == "administrator") return "super_admin";
  if (r == "readonly" || r == "read-only" || r == "viewer") return "read_only";
  if (r == "operator" || r == "ops") return "operations";
  if (r == "monitor" || r == "monitoring") return "monitoring_admin";
  if (r == "cluster-admin") return "cluster_admin";
  if (r == "node-admin") return "node_admin";
  if (r == "cache" || r == "cache-client") return "cache_client";
  return r;
}

std::string read_password_twice(const Args& a, const std::string& who) {
  if (a.has("password-stdin")) {
    std::string pw;
    std::getline(std::cin, pw);
    return trim(pw);
  }
  auto p1 = read_secret("New password for " + who + ": ");
  auto p2 = read_secret("Repeat password: ");
  if (p1 != p2) die("passwords do not match");
  return p1;
}

// ------------------------------------------------------------------ local config file
std::string config_file_path(const Args& a) {
  if (a.has("file")) return a.get("file");
  if (auto* e = std::getenv("RSTRATIX_CONFIG")) return e;
  return "rstratix.conf";
}

// Loads key = value lines (profile first, like rstratixd). Environment is NOT applied:
// the editor works on exactly what is in the file.
bool load_config_file(const std::string& path, Config& c, std::vector<std::string>& errors) {
  std::ifstream in(path);
  if (!in) return false;
  std::vector<std::pair<std::string, std::string>> kvs;
  int n = 0;
  for (std::string line; std::getline(in, line);) {
    ++n;
    line = trim(line);
    if (line.empty() || line[0] == '#') continue;
    auto eq = line.find('=');
    if (eq == std::string::npos) {
      errors.push_back(std::format("{}:{}: expected key = value", path, n));
      continue;
    }
    kvs.emplace_back(trim(line.substr(0, eq)), trim(line.substr(eq + 1)));
  }
  for (auto& [k, v] : kvs)
    if (k == "profile" && !Config::apply_profile(c, v)) errors.push_back("unknown profile " + v);
  for (auto& [k, v] : kvs)
    if (k != "profile" && !c.set(k, v)) errors.push_back("invalid setting " + k + " = " + v);
  return true;
}

void write_config_file(const std::string& path, const Config& c) {
  if (fs::exists(path)) {
    auto bak = std::format("{}.bak-{}", path, std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    fs::copy_file(path, bak, fs::copy_options::overwrite_existing);
    ::chmod(bak.c_str(), 0600);
    std::cout << "previous file backed up to " << bak << "\n";
  }
  auto tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);  // may contain cluster_secret
  if (fd < 0) die("cannot write " + tmp);
  auto text = c.to_file();
  if (::write(fd, text.data(), text.size()) != static_cast<ssize_t>(text.size())) die("write failed");
  ::fsync(fd);
  ::close(fd);
  fs::rename(tmp, path);
}

bool print_report(const Config& c) {
  auto r = c.validate();
  for (auto& w : r.warnings) std::cout << (g_color ? "\033[33mwarning:\033[0m " : "warning: ") << w << "\n";
  for (auto& e : r.errors) std::cout << (g_color ? "\033[31merror:\033[0m " : "error: ") << e << "\n";
  if (r.ok()) std::cout << "configuration is valid\n";
  return r.ok();
}

void print_listeners(const Config& c) {
  std::cout << std::format("\n  {:<12} {:<9} {:<16} {:<6} {:<9} {:<5} {}\n", "SURFACE", "ENABLED", "HOST", "PORT", "AUTH", "TLS", "ALLOW");
  auto row = [&](const std::string& s, const ListenerConfig& l, const std::string& auth) {
    std::cout << std::format("  {:<12} {:<9} {:<16} {:<6} {:<9} {:<5} {}\n", s, l.enabled ? "yes" : "no", l.host,
                             l.port ? std::to_string(l.port) : std::string("auto"), auth, l.tls && !c.tls_cert.empty() ? "yes" : "no",
                             l.allow.empty() ? "-" : l.allow);
  };
  row("broker", c.listener("broker"), c.auth_mode("broker"));
  if (c.task_enabled) row("task", c.listener("task"), c.auth_mode("task"));
  for (auto& s : http_surfaces()) row(s, c.listener(s), s == "internal" ? std::string("hmac") : c.auth_mode(s));
  std::cout << "\n";
}

// Interactive editor (rstratix config).
int cmd_config_interactive(const Args& a) {
  auto path = config_file_path(a);
  Config c;
  std::vector<std::string> errors;
  bool existed = load_config_file(path, c, errors);
  for (auto& e : errors) std::cout << "warning: " << e << "\n";
  bool dirty = false;
  struct Section {
    std::string title;
    std::vector<std::string> keys;
  };
  auto surface_keys = [](const std::string& s) {
    return std::vector<std::string>{s + "_enabled", s + "_host", s + "_port", s + "_allow", s + "_tls", "auth_" + s, "auth_methods_" + s};
  };
  std::vector<Section> sections = {
      {"Management Server", surface_keys("management")},
      {"Dashboard", {"dashboard_enabled", "dashboard_host", "dashboard_port", "dashboard_allow", "dashboard_tls", "auth_dashboard", "dashboard_enabled"}},
      {"Monitoring Server", surface_keys("monitoring")},
      {"Logging Server", [&] { auto v = surface_keys("logging"); v.insert(v.end(), {"log_level", "log_dir", "log_retention_ms", "log_max_files", "log_file_max_bytes", "log_json"}); return v; }()},
      {"Broker Configuration", {"tcp_enabled", "tcp_host", "tcp_port", "quic_port", "udp_port", "kafka_port", "kafka_advertised", "kafka_auto_create_partitions", "kafka_topic_leaders", "kafka_topic_replicas", "kafka_max_txn_bytes", "broker_allow", "broker_tls", "auth_broker", "auth_producer", "auth_consumer",
                                "auth_methods_broker", "max_connections", "max_payload", "publish_rate", "max_pending_bytes", "fsync", "data_dir"}},
      {"Task Distribution Configuration", {"task_enabled", "task_host", "task_port", "task_allow", "task_tls", "auth_task", "auth_methods_task"}},
      {"Replication / Cluster Configuration", {"node_id", "cluster_name", "cluster_secret", "cluster_seeds", "advertise_url", "internal_enabled",
                                               "internal_host", "internal_port", "internal_allow", "heartbeat_interval_ms", "suspect_after_ms", "dead_after_ms"}},
      {"Authentication Settings", {"auth_required", "auth_file", "bootstrap_token", "auth_lockout_failures", "auth_lockout_ms", "password_memory_kib",
                                   "password_iterations", "auth_scram_iterations", "trace_endpoint", "trace_headers", "trace_ca", "trace_sample_per_million", "tls_cert", "tls_key", "tls_ca", "tls_verify_client", "allow_unauthenticated_exposure",
                                   "auth_websocket", "auth_methods_websocket"}},
  };
  auto describe = [](const std::string& k) {
    for (auto& ki : Config::keys())
      if (ki.name == k) return ki.description;
    return std::string();
  };
  auto edit_section = [&](const Section& sec) {
    for (;;) {
      std::cout << "\n" << sec.title << (sec.title.starts_with("Replication") ? "  (cluster membership; queues are replicated per queue with \"replicas\": 3, see docs/REPLICATION.md)" : "") << "\n";
      std::vector<std::string> keys;
      for (auto& k : sec.keys)
        if (std::find(keys.begin(), keys.end(), k) == keys.end()) keys.push_back(k);
      for (std::size_t i = 0; i < keys.size(); ++i) {
        auto v = c.get(keys[i]).value_or("?");
        if ((keys[i] == "cluster_secret" || keys[i] == "trace_headers") && !v.empty()) v = "********";
        std::cout << std::format("  {:>2}. {:<28} = {:<22}  {}\n", i + 1, keys[i], v, describe(keys[i]));
      }
      auto choice = prompt("Setting number to change (Enter = back)");
      if (choice.empty() || choice == "b") return;
      std::size_t idx = 0;
      try {
        idx = std::stoul(choice);
      } catch (...) {
        continue;
      }
      if (idx < 1 || idx > keys.size()) continue;
      auto& key = keys[idx - 1];
      std::string value = key == "cluster_secret" ? read_secret("New value for cluster_secret (hidden): ") : prompt("New value for " + key, c.get(key).value_or(""));
      Config next = c;
      if (!next.set(key, value)) {
        std::cout << "invalid value for " << key << "\n";
        continue;
      }
      c = next;
      dirty = true;
      auto r = c.validate();
      for (auto& e : r.errors) std::cout << "  ! " << e << "\n";
    }
  };
  for (;;) {
    std::cout << std::format("\nRStratix Server Configuration   file: {}{}   profile: {}{}\n\n", path, existed ? "" : " (new)", c.profile, dirty ? "   * unsaved changes" : "");
    for (std::size_t i = 0; i < sections.size(); ++i) std::cout << std::format("  {:>2}. {}\n", i + 1, sections[i].title);
    std::cout << "   9. User Management (running node)\n  10. Network & Port Configuration\n  11. Save Configuration\n  12. Exit\n\n";
    auto choice = prompt("Select an option");
    int n = 0;
    try {
      n = std::stoi(choice);
    } catch (...) {
      continue;
    }
    if (n >= 1 && n <= 8) edit_section(sections[static_cast<std::size_t>(n - 1)]);
    else if (n == 9) {
      std::cout << "User management runs against the node you are logged in to (rstratix auth user ...).\n";
      Api api{profile(a), ""};
      table(api.call("GET", "/api/v1/users"), {{"USER", "username"}, {"STATUS", "status", colored}, {"ROLES", "roles"}, {"SERVICES", "services"},
                                                {"LAST LOGIN", "last_login_at", time_col}, {"FAILED", "failed_attempts"}}, a, "(no users)");
      auto act = prompt("add / disable USER / enable USER / delete USER / Enter = back");
      auto parts = split(act, ' ');
      if (parts.empty() || parts[0].empty()) continue;
      if (parts[0] == "add") {
        auto user = prompt("Username");
        auto roles = prompt("Roles (comma separated)", "read_only");
        auto services = prompt("Allowed services (comma separated, empty = all)");
        auto pw = read_password_twice(a, user);
        json::array r;
        for (auto& x : split(roles, ',')) if (!trim(x).empty()) r.push_back(json::string(role_alias(trim(x))));
        json::array sv;
        for (auto& x : split(services, ',')) if (!trim(x).empty()) sv.push_back(json::string(trim(x)));
        api.call("POST", "/api/v1/users", json::object{{"username", user}, {"password", pw}, {"roles", r}, {"services", sv}});
        std::cout << "user " << user << " created\n";
      } else if (parts.size() > 1 && (parts[0] == "disable" || parts[0] == "enable")) {
        api.call("POST", "/api/v1/users/" + parts[1] + "/" + parts[0]);
      } else if (parts.size() > 1 && parts[0] == "delete") {
        if (confirm("Delete user " + parts[1] + "?", a)) api.call("DELETE", "/api/v1/users/" + parts[1]);
      }
    } else if (n == 10) {
      print_listeners(c);
      print_report(c);
      std::cout << "Shared host/port settings: http_host, http_port (HTTP surfaces without their own port), tcp_host, tcp_port.\n";
      auto k = prompt("Change http_host / http_port / tcp_host / tcp_port? (key name or Enter)");
      if (!k.empty()) {
        auto v = prompt("New value for " + k, c.get(k).value_or(""));
        if (c.set(k, v)) dirty = true;
        else std::cout << "invalid\n";
      }
    } else if (n == 11) {
      if (!print_report(c)) {
        std::cout << "not saved: fix the errors above first\n";
        continue;
      }
      write_config_file(path, c);
      dirty = false;
      std::cout << "saved " << path << " (mode 0600). Apply with `rstratix start --file " << path << "` or restart the node; dynamic keys can also be applied live with `rstratix config set KEY VALUE`.\n";
    } else if (n == 12) {
      if (dirty && !confirm("Discard unsaved changes?", a)) continue;
      return 0;
    }
  }
}

int cmd_config_file(const Args& a) {
  auto path = config_file_path(a);
  auto sub = a.pos.size() > 2 ? a.pos[2] : std::string("get");
  Config c;
  std::vector<std::string> errors;
  bool exists = load_config_file(path, c, errors);
  if (!exists && sub != "set") die("no config file at " + path + " (create one with `rstratix config init --profile standalone`)");
  for (auto& e : errors) std::cerr << "warning: " << e << "\n";
  if (sub == "get") {
    if (a.pos.size() > 3) {
      auto v = c.get(a.pos[3]);
      if (!v) die("unknown key " + a.pos[3]);
      std::cout << *v << "\n";
      return 0;
    }
    std::cout << c.to_file();
    return 0;
  }
  if (sub == "validate") {
    print_listeners(c);
    return print_report(c) ? 0 : 2;
  }
  if (sub == "set" || sub == "unset") {
    if (a.pos.size() < 4) die("usage: rstratix config file " + sub + " KEY" + (sub == "set" ? " VALUE" : ""));
    auto key = a.pos[3];
    auto value = sub == "set" ? (a.pos.size() > 4 ? a.pos[4] : std::string()) : Config{}.get(key).value_or("");
    if (!c.get(key)) die("unknown key " + key);
    if (!c.set(key, value)) die("invalid value for " + key);
    if (!print_report(c) && !a.has("force")) die("not saved (use --force to save an invalid configuration)");
    write_config_file(path, c);
    return 0;
  }
  if (sub == "backup") {
    auto bak = std::format("{}.bak-{}", path, std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    fs::copy_file(path, bak, fs::copy_options::overwrite_existing);
    ::chmod(bak.c_str(), 0600);
    std::cout << "backed up to " << bak << "\n";
    return 0;
  }
  if (sub == "restore") {
    if (a.pos.size() < 4) die("usage: rstratix config file restore BACKUP_FILE");
    Config r;
    std::vector<std::string> e2;
    if (!load_config_file(a.pos[3], r, e2) || !e2.empty()) die("backup is unreadable or invalid");
    if (!print_report(r)) die("backup does not validate; not restored");
    write_config_file(path, r);
    return 0;
  }
  die("unknown config file command " + sub);
}

int cmd_new_key(const Args& a) {
  if (a.pos.size() < 3) die("usage: rstratix encryption new-key FILE");
  auto file = a.pos[2];
  try {
    auto name = storage::Keyring::add_key(file);
    std::cout << "key " << name << " is the first in " << file << ": new files are encrypted with it.\n"
              << "The node must be able to read it: it belongs to its user, mode 600. A running node takes it with `rstratix reload`.\n"
              << "Keep a copy of the file in another place: without it nothing can be read, by nobody.\n";
  } catch (const std::exception& e) {
    die(e.what());
  }
  return 0;
}

int cmd_backup(const Args& a) {
  auto sub = a.pos.size() > 1 ? a.pos[1] : std::string();
  if (a.pos.size() < 3 || (sub != "create" && sub != "verify" && sub != "restore"))
    die("usage: rstratix backup create|restore DIR [--data-dir D | --file CONF], or rstratix backup verify DIR");
  std::string data = a.get("data-dir");
  Config c;
  if (sub != "verify" && (data.empty() || !a.get("file").empty())) {
    std::vector<std::string> e;
    auto path = config_file_path(a);
    if (!load_config_file(path, c, e)) die("cannot read " + path + ": give --data-dir or --file");
    if (data.empty()) data = c.data_dir;
  }
  // Segments in an object store belong into the backup: --file says how to reach it.
  storage::ObjectStore::instance().configure({c.tier_s3_endpoint, c.tier_s3_region, c.tier_s3_credentials_file, c.tier_s3_ca_file, c.tier_cache_bytes});
  std::vector<std::string> problems;
  std::function<void(const ops::BackupInfo&)> finish;
  if (a.has("new-cluster"))
    finish = [&](const ops::BackupInfo& i) {
      auto id = a.has("replica-id") ? std::strtoull(a.get("replica-id").c_str(), nullptr, 10) : i.replica;
      if (!id) throw std::runtime_error("--replica-id N is needed: the replication_id of the node that this backup is from");
      storage::Crypt crypt{storage::Keyring::open(c.encryption_key_file), c.encryption_new_files};
      storage::require_keys(data, crypt.keys.get());
      ops::make_new_cluster(fs::path(data) / "raft", id, i.elsewhere, crypt);
      std::cout << "replica " << id << " is now a cluster of its own. Start it with replication_id=" << id
                << " and only itself in\nreplication_peers and replication_clients; then add the others: rstratix replicas add (they start empty)\n";
    };
  auto r = sub == "create" ? ops::create_backup(data, a.pos[2]) : sub == "verify" ? ops::verify_backup(a.pos[2], &problems) : ops::restore_backup(a.pos[2], data, finish);
  for (auto& p : problems) std::cerr << "  " << p << "\n";
  if (!r) die(r.error().message);
  if (a.get("output") == "json") {
    std::cout << json::serialize(json::object{{"files", r->files}, {"bytes", r->bytes}, {"created_ms", r->created_ms}, {"version", r->version},
                                              {"clean", r->clean}, {"replicated", r->replicated}, {"keys", json::array(r->keys.begin(), r->keys.end())}}) << "\n";
    return 0;
  }
  auto what = std::format("{} files, {} bytes", r->files, r->bytes);
  if (sub == "create") std::cout << "backed up " << data << " to " << a.pos[2] << " (" << what << ")\n";
  if (sub == "verify") std::cout << "backup is intact (" << what << ", written by RStratix " << r->version << ")\n";
  if (sub == "restore") std::cout << "restored " << a.pos[2] << " to " << data << " (" << what << "); the files belong to the user that ran this\n";
  if (!r->keys.empty()) {
    std::string names;
    for (auto& k : r->keys) names += (names.empty() ? "" : ", ") + k;
    std::cout << "note: it is encrypted and needs the master key " << names << " (encryption_key_file), which is not in the backup\n";
  }
  if (!r->clean) std::cout << "note: the node had not shut down cleanly; it recovers when it starts\n";
  if (r->replicated && sub != "verify" && !finish)
    std::cout << "note: this node replicates data. Restore the backups of all replicas together; to replace one\n"
                 "replica, start it with an empty data directory instead and it copies the data from the others\n";
  return 0;
}

int cmd_config_init(const Args& a) {
  auto path = config_file_path(a);
  auto prof = a.get("profile", "standalone");
  if (fs::exists(path) && !a.has("force")) die(path + " already exists (use --force to replace; the old file is backed up)");
  Config c;
  if (!Config::apply_profile(c, prof)) die("unknown profile " + prof + " (standalone|cluster|production|management|custom)");
  if (a.has("data-dir")) c.set("data_dir", a.get("data-dir"));
  if (prof == "cluster" || prof == "production" || prof == "management") {
    unsigned char b[24];
    std::ifstream ur("/dev/urandom", std::ios::binary);
    ur.read(reinterpret_cast<char*>(b), sizeof b);
    std::string sec;
    for (auto x : b) sec += std::format("{:02x}", x);
    c.cluster_secret = sec;  // share the same file / secret with every node of the cluster
  }
  print_listeners(c);
  bool valid = print_report(c);
  write_config_file(path, c);
  std::cout << std::format("wrote {} for profile '{}'{}\n", path, prof, valid ? "" : " (fix the errors above before starting)");
  return 0;
}

// ------------------------------------------------------------------ generate --token
int cmd_generate(const Args& a) {
  if (!a.has("token")) die("usage: rstratix generate --token [--name N] [--role R] [--ttl 30d]");
  auto p = profile(a);
  auto role = role_alias(a.get("role", "admin"));
  auto name = a.get("name", "");
  auto ttl = a.get("ttl", "");
  auto create = [&](Api& api, const std::string& tname) {
    json::object body{{"name", tname}, {"roles", json::array{json::string(role)}}, {"ttl", ttl}, {"description", "generated by rstratix generate --token"}};
    return api.call("POST", "/api/v1/tokens", body).as_object();
  };
  auto save = [&](const std::string& token, const json::object& rec) {
    auto creds = load_creds();
    auto profs = jsonu::obj(creds, "profiles");
    profs[p.name] = json::object{{"server", p.server}, {"token", token}, {"ca", p.ca}, {"insecure", p.insecure},
                                 {"principal", rec.at("name")}, {"token_id", rec.at("id")}, {"cluster", ""},
                                 {"logged_in_at", std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()}};
    creds["profiles"] = std::move(profs);
    creds["current"] = p.name;
    save_creds(creds);
  };
  auto show_once = [&](const json::object& rec, bool stored) {
    std::cout << std::format("\nNew token {} ({}), roles {}, expires {}\n\n  {}\n\n", jsonu::str(rec, "id"), jsonu::str(rec, "name"),
                             scalar(rec.at("roles")), jsonu::num<std::int64_t>(rec, "expires_at") ? fmt_time(jsonu::num<std::int64_t>(rec, "expires_at")) : "never",
                             jsonu::str(rec, "token"));
    std::cout << "Copy it now: the secret is shown only once and is not stored on the server.\n";
    if (stored) std::cout << "It is also saved for this CLI context (" << cred_file().string() << ", mode 0600).\n";
  };
  auto choice_of = [&](int max) {
    if (a.has("choice")) return std::stoi(a.get("choice"));
    if (!::isatty(0)) die("a token already exists; choose non-interactively with --choice 1..4");
    for (;;) {
      auto c = prompt("Select");
      try {
        int n = std::stoi(c);
        if (n >= 1 && n <= max) return n;
      } catch (...) {
      }
    }
  };

  if (!p.token.empty()) {
    Api api{p, ""};
    auto who = api.call("GET", "/api/v1/whoami", {}, true);
    bool valid = who.is_object() && who.as_object().contains("name") && !who.as_object().contains("error");
    std::string id = valid ? jsonu::str(who.as_object(), "token_id") : p.token.substr(4, 16);
    json::object meta;
    if (valid) {
      auto t = api.call("GET", "/api/v1/tokens/" + id, {}, true);
      if (t.is_object() && !t.as_object().contains("error")) meta = t.as_object();
    }
    std::cout << "RStratix Authentication Manager\n\nAn authentication token already exists.\n\nExisting configuration:\n";
    std::cout << std::format("  Token:       rsx_{}_… (context {}, {})\n", id, p.name, p.server);
    std::cout << std::format("  Status:      {}\n", !valid ? "Invalid (revoked, expired or unknown to this server)" : meta.empty() ? "Active" : std::string(jsonu::str(meta, "status") == "active" ? "Active" : jsonu::str(meta, "status")));
    if (!meta.empty()) {
      std::cout << std::format("  Created:     {}\n", fmt_time(jsonu::num<std::int64_t>(meta, "created_at")));
      std::cout << std::format("  Expires:     {}\n", jsonu::num<std::int64_t>(meta, "expires_at") ? fmt_time(jsonu::num<std::int64_t>(meta, "expires_at")) : "Never");
    }
    if (valid) std::cout << std::format("  Permissions: {}\n", scalar(who.as_object().at("roles")));
    std::cout << "\nWhat would you like to do?\n\n[1] Use existing token\n[2] Generate a new token and replace existing\n[3] Generate an additional token\n[4] Cancel\n\n";
    int c = choice_of(4);
    if (c == 4) return std::cout << "cancelled\n", 1;
    if (c == 1) {
      if (!valid) die("the existing token is not valid on " + p.server + "; choose 2 to replace it");
      std::cout << "Keeping the existing token for context " << p.name << ".\n";
      return 0;
    }
    if (!valid) die("the existing token is not valid; log in with a working token first (`rstratix login --token -`) or remove it (`rstratix logout`)");
    auto rec = create(api, name.empty() ? (c == 2 ? jsonu::str(meta, "name", "admin-cli") : "additional-" + random_hex(3)) : name);
    if (c == 2) {
      save(jsonu::str(rec, "token"), rec);
      if (!id.empty()) api.call("POST", "/api/v1/tokens/" + id + "/revoke", {}, true);
      std::cout << "Replaced token rsx_" << id << "_… (revoked).\n";
      show_once(rec, true);
    } else {
      show_once(rec, false);
      std::cout << "The stored token for context " << p.name << " is unchanged.\n";
    }
    return 0;
  }
  // No stored token: authenticate the creator with env token, the node's bootstrap file, or a user/password.
  Api api{p, ""};
  std::string bootstrap_id, unreadable_bootstrap;
  if (api.p.token.empty()) {
    std::vector<std::string> candidates;
    if (a.has("bootstrap-file")) candidates.push_back(a.get("bootstrap-file"));
    if (a.has("data-dir")) candidates.push_back(a.get("data-dir") + "/bootstrap.token");
    Config local;
    std::vector<std::string> e;
    if (load_config_file(config_file_path(a), local, e)) candidates.push_back(local.data_dir + "/bootstrap.token");
    candidates.push_back("/var/lib/rstratix/bootstrap.token");  // packaged default (the config may be unreadable without sudo)
    candidates.push_back("./data/bootstrap.token");
    for (auto& f : candidates) {
      std::error_code ec;
      if (std::filesystem::exists(f, ec) && ::access(f.c_str(), R_OK) != 0) {
        // Fresh installs have no users yet: the bootstrap token is the only credential,
        // and it is readable by the service account only.
        unreadable_bootstrap = f;
        continue;
      }
      std::ifstream in(f);
      std::string t;
      if (in && std::getline(in, t) && t.starts_with("rsx_")) {
        api.p.token = trim(t);
        bootstrap_id = api.p.token.substr(4, 16);
        std::cerr << "authenticating with the node's bootstrap token from " << f << "\n";
        break;
      }
    }
  }
  if (api.p.token.empty()) {
    auto probe = api.call("GET", "/api/v1/whoami", {}, true);
    bool open_node = probe.is_object() && probe.as_object().contains("name") && !probe.as_object().contains("error");
    if (!open_node) {
      if (!unreadable_bootstrap.empty())
        die("the node's bootstrap token " + unreadable_bootstrap +
            " is readable only by the service account.\n  On a new installation there are no users yet: run `sudo rstratix generate --token`");
      if (!::isatty(0)) die("no credentials: set RSTRATIX_TOKEN, pass --data-dir (bootstrap token), or run interactively");
      api.p.user = prompt("Administrator username");
      api.p.password = read_secret("Password: ");
    }
  }
  auto rec = create(api, name.empty() ? "admin-cli" : name);
  save(jsonu::str(rec, "token"), rec);
  show_once(rec, true);
  if (!bootstrap_id.empty())
    std::cout << "\nThe bootstrap token is no longer needed: revoke it with `rstratix auth token revoke " << bootstrap_id
              << "` and delete the bootstrap.token file.\n";
  return 0;
}

// ------------------------------------------------------------------ auth & users
int cmd_auth(Api& api, const Args& a) {
  auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("status");
  auto arg = [&](std::size_t i, const char* what) -> std::string {
    if (a.pos.size() <= i) die(std::string("missing argument: ") + what);
    return a.pos[i];
  };
  if (sub == "status") {
    auto v = api.call("GET", "/api/v1/auth/status");
    if (want_json(a)) return print_json(v), 0;
    auto& o = v.as_object();
    std::cout << std::format("Node {} (cluster {})   tokens: {} active   users: {}   hashing: {}\n\n", jsonu::str(o, "node"), jsonu::str(o, "cluster"),
                             jsonu::num<int>(o["tokens"].as_object(), "active"), scalar(o["users"]), jsonu::str(o, "password_hashing"));
    table(o["surfaces"], {{"SURFACE", "surface"}, {"MODE", "mode", colored}, {"CONFIGURED", "configured"}, {"METHODS", "methods"},
                          {"LISTENER", "listener"}, {"ENDPOINT", "endpoint"}, {"TLS", "tls"}, {"ALLOW", "allow"}}, a);
    return 0;
  }
  if (sub == "methods") return table(api.call("GET", "/api/v1/auth/methods"), {{"METHOD", "method"}, {"DESCRIPTION", "description"}}, a), 0;
  if (sub == "enable" || sub == "disable") {
    auto surface = arg(2, "surface (management, dashboard, monitoring, logging, websocket, broker, producer, consumer, task)");
    if (surface == "task-distribution") surface = "task";
    json::object body{{"mode", sub == "enable" ? "required" : (a.has("optional") ? "optional" : "none")}};
    if (a.has("methods")) {
      json::array m;
      for (auto& x : split(a.get("methods"), ',')) m.push_back(json::string(trim(x)));
      body["methods"] = std::move(m);
    }
    auto v = api.call("PUT", "/api/v1/auth/policies/" + surface, body);
    std::cout << std::format("{}: authentication {} (methods {}). Applies immediately; persisted across restarts.\n", surface,
                             jsonu::str(v.as_object(), "mode"), scalar(v.as_object().at("methods")));
    return 0;
  }
  if (sub == "configure") {
    auto v = api.call("GET", "/api/v1/auth/status");
    for (auto& s : v.as_object()["surfaces"].as_array()) {
      auto& so = s.as_object();
      auto surface = jsonu::str(so, "surface");
      if (surface == "internal" || surface == "replication") continue;
      auto mode = prompt(std::format("{:<11} authentication (required/optional/none)", surface), jsonu::str(so, "mode"));
      if (mode == jsonu::str(so, "mode")) continue;
      auto r = api.call("PUT", "/api/v1/auth/policies/" + surface, json::object{{"mode", mode}}, true);
      if (r.is_object() && r.as_object().contains("error")) std::cout << "  rejected: " << jsonu::str(r.as_object(), "message") << "\n";
      else std::cout << "  " << surface << " -> " << mode << "\n";
    }
    return 0;
  }
  if (sub == "token") return -1;  // handled by the token command
  if (sub == "user") {
    auto us = a.pos.size() > 2 ? a.pos[2] : std::string("list");
    if (us == "list") {
      table(api.call("GET", "/api/v1/users"), {{"USER", "username"}, {"STATUS", "status", colored}, {"ROLES", "roles"}, {"SERVICES", "services"},
                                                {"TENANT", "tenant"}, {"HASH", "hash_algorithm"}, {"CREATED", "created_at", time_col},
                                                {"LAST LOGIN", "last_login_at", time_col}, {"FAILED", "failed_attempts"}}, a, "(no users)");
      return 0;
    }
    auto user = arg(3, "username");
    auto roles = [&] {
      json::array r;
      for (auto& x : a.all("role")) r.push_back(json::string(role_alias(x)));
      return r;
    };
    if (us == "add") {
      json::array sv;
      for (auto& x : a.all("service")) sv.push_back(json::string(x));
      auto r = roles();
      if (r.empty()) r.push_back("read_only");
      auto pw = read_password_twice(a, user);
      api.call("POST", "/api/v1/users", json::object{{"username", user}, {"password", pw}, {"roles", r}, {"services", sv},
                                                     {"description", a.get("description")}, {"tenant", a.get("tenant")}});
      std::cout << "user " << user << " created (Argon2id)\n";
      return 0;
    }
    if (us == "inspect") {
      kv(api.call("GET", "/api/v1/users/" + user), a, {{"User", "username"}, {"Status", "status"}, {"Roles", "roles"}, {"Permissions", "permissions"},
                                                       {"Services", "services"}, {"Tenant", "tenant"}, {"Hash", "hash_algorithm"},
                                                       {"Created", "created_at"}, {"Created by", "created_by"}, {"Password changed", "password_changed_at"},
                                                       {"Last login", "last_login_at"}, {"Last IP", "last_ip"}, {"Logins", "logins"},
                                                       {"Failed attempts", "failed_attempts"}, {"Locked until", "locked_until"}});
      return 0;
    }
    if (us == "permissions") {
      json::object body;
      if (a.has("role")) body["roles"] = roles();
      if (a.has("service")) body["services"] = jsonu::to_array(a.all("service"));
      if (a.has("cap") || a.has("publish") || a.has("consume"))
        body["permissions"] = json::object{{"capabilities", jsonu::to_array(a.all("cap"))}, {"publish", jsonu::to_array(a.all("publish"))},
                                           {"subscribe", jsonu::to_array(a.all("subscribe"))}, {"consume", jsonu::to_array(a.all("consume"))},
                                           {"manage", jsonu::to_array(a.all("manage"))}};
      if (body.empty()) die("nothing to change: pass --role, --service, --cap, --publish, --consume ...");
      api.call("PUT", "/api/v1/users/" + user, body);
      std::cout << "permissions of " << user << " updated\n";
      return 0;
    }
    if (us == "passwd" || us == "password") {
      api.call("POST", "/api/v1/users/" + user + "/password", json::object{{"password", read_password_twice(a, user)}});
      std::cout << "password of " << user << " rotated\n";
      return 0;
    }
    if (us == "disable" || us == "enable") {
      api.call("POST", "/api/v1/users/" + user + "/" + us);
      std::cout << "user " << user << " " << us << "d\n";
      return 0;
    }
    if (us == "delete") {
      if (!confirm("Delete user " + user + "?", a)) return 1;
      api.call("DELETE", "/api/v1/users/" + user);
      std::cout << "user " << user << " deleted\n";
      return 0;
    }
  }
  die("unknown auth command " + sub + " (see rstratix --help)");
}

// ------------------------------------------------------------------ dashboard / lifecycle
int cmd_dashboard(Api& api, const Args& a) {
  auto sub = a.pos.size() > 1 ? a.pos[1] : std::string("open");
  auto health = net::http_fetch({api.p.server + "/healthz", "GET", "", {}, std::chrono::milliseconds(3000), api.p.ca, !api.p.insecure});
  if (!health || health->status != 200) die("the management server at " + api.p.server + " is not responding; start it with `rstratix start management`");
  std::string url = api.p.server + "/";
  auto ep = api.call("GET", "/api/v1/endpoints", {}, true);
  if (ep.is_object() && ep.as_object().contains("listeners"))
    for (auto& l : ep.as_object()["listeners"].as_array())
      for (auto& s : l.as_object().at("surfaces").as_array())
        if (s == "dashboard") url = jsonu::str(l.as_object(), "url") + "/";
  std::cout << "dashboard: " << url << "\n";
  if (sub == "url") return 0;
  if (!std::getenv("DISPLAY") && !std::getenv("WAYLAND_DISPLAY") && std::string(OPENER) != "open") {
    std::cout << "(no graphical session detected: open the URL in your browser; log in with an access token)\n";
    return 0;
  }
  pid_t pid = ::fork();
  if (pid == 0) {
    ::setsid();
    int devnull = ::open("/dev/null", O_RDWR);
    ::dup2(devnull, 1), ::dup2(devnull, 2);
    ::execlp(OPENER, OPENER, url.c_str(), nullptr);
    ::_exit(127);
  }
  return 0;
}

std::string find_daemon() {
  std::error_code ec;
  auto self = fs::read_symlink("/proc/self/exe", ec);
  if (!ec) {
    auto sib = self.parent_path() / "rstratixd";
    if (fs::exists(sib)) return sib.string();
  }
  return "rstratixd";
}

int cmd_start(const Args& a) {
  std::vector<std::string> names(a.pos.begin() + 1, a.pos.end());
  auto p = profile(a);
  auto file = config_file_path(a);
  Config c;
  std::vector<std::string> errors;
  bool have_file = load_config_file(file, c, errors);
  // 1. A node is already running: start the requested services there.
  auto probe = net::http_fetch({p.server + "/healthz", "GET", "", {}, std::chrono::milliseconds(1500), p.ca, !p.insecure});
  if (probe && probe->status == 200) {
    if (names.empty()) return std::cout << "node at " << p.server << " is already running\n", 0;
    Api api{p, a.get("node")};
    for (auto& n : names) {
      auto v = api.call("POST", "/api/v1/services/" + n + "/start");
      std::cout << n << ": started" << (v.as_object().contains("services") ? " (" + scalar(v.as_object().at("services")) + ")" : "") << "\n";
    }
    return 0;
  }
  // 2. Start a local node with the requested services.
  if (!have_file) std::cerr << "no config file at " << file << ": starting with defaults (create one with `rstratix config init`)\n";
  for (auto& e : errors) std::cerr << "warning: " << e << "\n";
  if (!names.empty()) {
    std::string list;
    for (auto& n : names) list += (list.empty() ? "" : ",") + n;
    c.set("enabled_services", list);
  }
  if (!print_report(c)) die("refusing to start with an invalid configuration");
  fs::create_directories(c.data_dir);
  auto log_path = (fs::path(c.data_dir) / "rstratixd.out").string();
  std::vector<std::string> args{find_daemon()};
  if (have_file) args.push_back("--config=" + fs::absolute(file).string());
  if (!names.empty()) args.push_back("--enabled_services=" + c.enabled_services);
  pid_t pid = ::fork();
  if (pid == 0) {
    ::setsid();
    int fd = ::open(log_path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0600);
    ::dup2(fd, 1), ::dup2(fd, 2);
    std::vector<char*> argv;
    for (auto& s2 : args) argv.push_back(s2.data());
    argv.push_back(nullptr);
    ::execvp(argv[0], argv.data());
    ::_exit(127);
  }
  auto host = c.listener("management").host;
  if (host == "0.0.0.0" || host.empty()) host = "127.0.0.1";
  auto url = std::format("{}://{}:{}", c.tls_cert.empty() ? "http" : "https", host, c.listener("management").port);
  for (int i = 0; i < 100; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    int status = 0;
    if (::waitpid(pid, &status, WNOHANG) == pid) die("rstratixd exited during startup; see " + log_path);
    auto h = net::http_fetch({url + "/healthz", "GET", "", {}, std::chrono::milliseconds(500), p.ca, !p.insecure});
    if (h && h->status == 200) {
      std::cout << std::format("rstratixd started (pid {}), management at {}\nlogs: {}\n", pid, url, log_path);
      if (fs::exists(fs::path(c.data_dir) / "bootstrap.token"))
        std::cout << "first start: run `rstratix generate --token --data-dir " << c.data_dir << "` to create your administrator token\n";
      return 0;
    }
  }
  die("rstratixd did not become ready at " + url + "; see " + log_path);
}

int cmd_stop(Api& api, const Args& a) {
  auto v = api.call("GET", "/api/v1/whoami");
  auto node = a.get("node", jsonu::str(v.as_object(), "node_id"));
  if (!confirm("Shut down node " + node + "?", a)) return 1;
  api.call("POST", "/api/v1/nodes/" + node + "/shutdown");
  std::cout << "node " << node << " is shutting down gracefully\n";
  return 0;
}
