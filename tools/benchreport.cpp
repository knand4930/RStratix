// rstratix-benchreport: turns bench/matrix/run_matrix.sh output (JSON lines) into
//   results.csv      one row per run (every recorded run, including failures)
//   summary.json     medians and run-to-run spread per configuration
//   REPORT.md        reports A-G (throughput, CPU, memory, disk, network, reliability)
//   charts/*.svg     CPU and RAM scaling, heatmaps, comparisons
//
//   rstratix-benchreport <out-dir> <results.jsonl>... [--ref-cpus 4] [--ref-ram 4]
//
// Latency is deliberately absent from every output (diagnostic data stays in the raw
// JSON lines). Medians come only from runs that completed; failures are listed, never
// estimated. Untested configurations appear as "not run".
#include <algorithm>
#include <boost/json.hpp>
#include <cmath>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <vector>

namespace json = boost::json;
namespace fs = std::filesystem;

namespace {

struct Run {
  std::string broker, workload, status, reason, config, durability;
  int cpus = 0, ram = 0, size = 0, run = 0;
  double rate = 0, cpu_s = 0, wall_s = 0, mem_peak = 0, anon_peak = 0, cache_peak = 0, disk_w = 0, disk_r = 0, ios = 0, lo = 0;
  std::uint64_t messages = 0, subscribers = 0, lost = 0, dup = 0, oom = 0, errors = 0, throttled = 0, swap = 0;
  bool complete = false;
  double duration() const { return rate > 0 ? static_cast<double>(messages) / rate : wall_s; }
  // cores consumed over the sampled window (the whole client run, including connection setup)
  double cores() const { return wall_s > 0 ? cpu_s / wall_s : 0; }
};

double num(const json::object& o, const char* k) {
  auto it = o.find(k);
  if (it == o.end() || !it->value().is_number()) return 0;
  return it->value().to_number<double>();
}
std::string str(const json::object& o, const char* k) {
  auto it = o.find(k);
  return it != o.end() && it->value().is_string() ? std::string(it->value().as_string()) : std::string();
}

std::vector<Run> load(const std::vector<std::string>& files) {
  std::vector<Run> out;
  for (auto& f : files) {
    std::ifstream in(f);
    for (std::string line; std::getline(in, line);) {
      boost::system::error_code ec;
      auto v = json::parse(line, ec);
      if (ec || !v.is_object()) continue;
      auto& o = v.as_object();
      Run r;
      r.broker = str(o, "broker");
      r.workload = str(o, "workload");
      r.status = str(o, "status");
      r.reason = str(o, "reason");
      r.config = str(o, "broker_config");
      r.durability = str(o, "durability");
      if (r.durability.empty()) {  // result files written before the field existed: the runner's fixed class per broker
        if (r.broker == "rstratix" || r.broker == "kafka" || r.broker == "nats-js") r.durability = "ack-then-fsync<=50ms";
        else if (r.broker == "nats-core") r.durability = "memory";
        else if (!r.broker.empty()) r.durability = "fsync-before-ack";
      }
      r.throttled = static_cast<std::uint64_t>(num(o, "cpu_throttled_periods"));
      r.swap = static_cast<std::uint64_t>(num(o, "swap_peak_bytes"));
      // producer/consumer variant: "events" stays "events"; P=4 C=4 becomes "events p4c4"
      if (auto pv = str(o, "producers"), cv = str(o, "consumers"); !r.workload.empty() && ((!pv.empty() && pv != "default") || (!cv.empty() && cv != "default")))
        r.workload += std::format(" p{}c{}", pv == "default" ? "-" : pv, cv == "default" ? "-" : cv);
      r.cpus = static_cast<int>(num(o, "cpus"));
      r.ram = static_cast<int>(num(o, "ram_gb"));
      r.size = static_cast<int>(num(o, "payload_bytes"));
      r.run = static_cast<int>(num(o, "run"));
      r.cpu_s = num(o, "broker_cpu_s");
      r.wall_s = num(o, "wall_s");
      r.mem_peak = num(o, "mem_peak_bytes");
      r.anon_peak = num(o, "anon_peak_bytes");
      r.cache_peak = num(o, "page_cache_peak_bytes");
      r.disk_w = num(o, "disk_write_bytes");
      r.disk_r = num(o, "disk_read_bytes");
      r.ios = num(o, "device_ios");
      r.lo = num(o, "loopback_bytes");
      r.oom = static_cast<std::uint64_t>(num(o, "oom_kills"));
      if (auto it = o.find("result"); it != o.end() && it->value().is_object()) {
        auto& res = it->value().as_object();
        r.rate = num(res, "end_to_end_rate_per_s");
        r.messages = static_cast<std::uint64_t>(num(res, "messages"));
        r.subscribers = static_cast<std::uint64_t>(num(res, "subscribers"));
        r.lost = static_cast<std::uint64_t>(num(res, "lost"));
        r.dup = static_cast<std::uint64_t>(num(res, "duplicates"));
        r.errors = static_cast<std::uint64_t>(num(res, "publish_errors"));
        r.complete = res.contains("complete") && res.at("complete").is_bool() && res.at("complete").as_bool();
      }
      out.push_back(std::move(r));
    }
  }
  return out;
}

struct Key {
  std::string broker, workload;
  int cpus, ram, size;
  auto operator<=>(const Key&) const = default;
};
struct Agg {
  int ok = 0, total = 0;
  std::vector<double> rate, cpu_per_m, cores, mem, anon, cache, disk_per_msg, net_per_msg, iops, disk_bw, net_bw;
  std::uint64_t lost = 0, dup = 0, oom = 0, errors = 0, throttled = 0, swap = 0;
  std::vector<std::string> failures;
  std::string config, durability;
};
double median(std::vector<double> v) {
  if (v.empty()) return NAN;
  std::sort(v.begin(), v.end());
  auto n = v.size();
  return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2;
}
double vmin(const std::vector<double>& v) { return v.empty() ? NAN : *std::min_element(v.begin(), v.end()); }
double vmax(const std::vector<double>& v) { return v.empty() ? NAN : *std::max_element(v.begin(), v.end()); }

std::map<Key, Agg> aggregate(const std::vector<Run>& runs) {
  std::map<Key, Agg> m;
  for (auto& r : runs) {
    if (r.workload.empty()) {  // broker failed to start for this configuration
      for (auto w : {"events", "jobs"}) {
        auto& a = m[{r.broker, w, r.cpus, r.ram, 256}];
        ++a.total;
        a.failures.push_back("start failed: " + r.reason.substr(0, 160));
        a.config = r.config;
        a.durability = r.durability;
      }
      continue;
    }
    auto& a = m[{r.broker, r.workload, r.cpus, r.ram, r.size}];
    ++a.total;
    a.config = r.config;
    if (!r.durability.empty()) a.durability = r.durability;
    if (r.status == "unsupported") {
      a.failures.push_back("unsupported: " + r.reason);
      continue;
    }
    a.oom += r.oom;
    if (r.status != "ok") {
      a.failures.push_back(r.status + (r.reason.empty() ? "" : ": " + r.reason.substr(0, 160)));
      a.lost += r.lost;
      continue;
    }
    ++a.ok;
    a.rate.push_back(r.rate);
    if (r.messages) {
      a.cpu_per_m.push_back(r.cpu_s / static_cast<double>(r.messages) * 1e6);
      a.disk_per_msg.push_back(r.disk_w / static_cast<double>(r.messages));
      a.net_per_msg.push_back(r.lo / static_cast<double>(r.messages));
    }
    a.cores.push_back(r.cores());
    a.mem.push_back(r.mem_peak / 1048576.0);
    a.anon.push_back(r.anon_peak / 1048576.0);
    a.cache.push_back(r.cache_peak / 1048576.0);
    if (r.wall_s > 0) {
      a.iops.push_back(r.ios / r.wall_s);
      a.disk_bw.push_back(r.disk_w / r.wall_s / 1048576.0);
      a.net_bw.push_back(r.lo / r.wall_s / 1048576.0);
    }
    a.lost += r.lost;
    a.dup += r.dup;
    a.errors += r.errors;
    a.throttled += r.throttled;
    a.swap = std::max(a.swap, r.swap);
  }
  return m;
}

std::string fmt_rate(double v) {
  if (std::isnan(v)) return "–";
  if (v >= 1e6) return std::format("{:.2f}M", v / 1e6);
  if (v >= 1e3) return std::format("{:.0f}k", v / 1e3);
  return std::format("{:.0f}", v);
}
std::string fmt(double v, int prec = 1) { return std::isnan(v) ? "–" : std::format("{:.{}f}", v, prec); }

// ------------------------------------------------------------------ SVG charts
const char* kColors[] = {"#0072B2", "#E69F00", "#009E73", "#D55E00", "#CC79A7", "#56B4E9", "#F0E442", "#000000"};
std::string color_of(const std::string& broker) {
  static std::map<std::string, int> idx;
  if (!idx.contains(broker)) idx[broker] = static_cast<int>(idx.size());
  return kColors[idx[broker] % 8];
}

struct Series {
  std::string name;
  std::vector<std::pair<double, double>> pts;
};

std::string line_chart(const std::string& title, const std::string& xlabel, const std::string& ylabel, const std::vector<Series>& ss,
                       bool rate_axis) {
  const double W = 760, H = 420, L = 80, R = 170, T = 40, B = 50;
  double xmin = 1e300, xmax = -1e300, ymax = 0;
  for (auto& s : ss)
    for (auto [x, y] : s.pts) xmin = std::min(xmin, x), xmax = std::max(xmax, x), ymax = std::max(ymax, y);
  if (xmin > xmax) xmin = 0, xmax = 1;
  if (xmax == xmin) xmax = xmin + 1;
  if (ymax <= 0) ymax = 1;
  ymax *= 1.08;
  auto X = [&](double x) { return L + (x - xmin) / (xmax - xmin) * (W - L - R); };
  auto Y = [&](double y) { return H - B - y / ymax * (H - T - B); };
  std::ostringstream o;
  o << std::format(R"(<svg xmlns="http://www.w3.org/2000/svg" width="{}" height="{}" font-family="sans-serif" font-size="12">)", W, H)
    << std::format(R"(<rect width="100%" height="100%" fill="white"/><text x="{}" y="22" font-size="15" font-weight="bold">{}</text>)", L, title);
  for (int i = 0; i <= 5; ++i) {
    double y = ymax * i / 5;
    o << std::format(R"(<line x1="{}" x2="{}" y1="{:.1f}" y2="{:.1f}" stroke="#e5e5e5"/><text x="{}" y="{:.1f}" text-anchor="end" fill="#555">{}</text>)", L,
                     W - R, Y(y), Y(y), L - 6, Y(y) + 4, rate_axis ? fmt_rate(y) : fmt(y, y < 10 ? 2 : 0));
  }
  std::set<double> xs;
  for (auto& s : ss)
    for (auto [x, y] : s.pts) xs.insert(x);
  for (auto x : xs) o << std::format(R"(<text x="{:.1f}" y="{}" text-anchor="middle" fill="#555">{}</text>)", X(x), H - B + 16, fmt(x, 0));
  o << std::format(R"(<line x1="{}" x2="{}" y1="{}" y2="{}" stroke="#333"/><line x1="{}" x2="{}" y1="{}" y2="{}" stroke="#333"/>)", L, W - R, H - B, H - B, L, L,
                   T, H - B)
    << std::format(R"(<text x="{}" y="{}" text-anchor="middle">{}</text>)", (L + W - R) / 2, H - 10, xlabel)
    << std::format(R"~(<text transform="translate(16,{}) rotate(-90)" text-anchor="middle">{}</text>)~", (T + H - B) / 2, ylabel);
  int li = 0;
  for (auto& s : ss) {
    auto c = color_of(s.name);
    std::string d;
    for (auto [x, y] : s.pts) d += std::format("{}{:.1f},{:.1f} ", d.empty() ? "M" : "L", X(x), Y(y));
    if (!d.empty()) o << std::format(R"(<path d="{}" fill="none" stroke="{}" stroke-width="2.2"/>)", d, c);
    for (auto [x, y] : s.pts) o << std::format(R"(<circle cx="{:.1f}" cy="{:.1f}" r="3.2" fill="{}"/>)", X(x), Y(y), c);
    o << std::format(R"(<rect x="{}" y="{}" width="12" height="12" fill="{}"/><text x="{}" y="{}">{}</text>)", W - R + 14, T + li * 20, c, W - R + 32,
                     T + li * 20 + 10, s.name);
    ++li;
  }
  o << "</svg>\n";
  return o.str();
}

std::string bar_chart(const std::string& title, const std::string& ylabel, const std::vector<std::pair<std::string, double>>& bars, bool rate_axis) {
  const double W = 760, H = 380, L = 80, T = 40, B = 60;
  double ymax = 0;
  for (auto& [_, v] : bars)
    if (!std::isnan(v)) ymax = std::max(ymax, v);
  if (ymax <= 0) ymax = 1;
  ymax *= 1.12;
  auto Y = [&](double y) { return H - B - y / ymax * (H - T - B); };
  double bw = (W - L - 20) / std::max<std::size_t>(1, bars.size());
  std::ostringstream o;
  o << std::format(R"(<svg xmlns="http://www.w3.org/2000/svg" width="{}" height="{}" font-family="sans-serif" font-size="12">)", W, H)
    << std::format(R"(<rect width="100%" height="100%" fill="white"/><text x="{}" y="22" font-size="15" font-weight="bold">{}</text>)", L, title)
    << std::format(R"~(<text transform="translate(16,{}) rotate(-90)" text-anchor="middle">{}</text>)~", (T + H - B) / 2, ylabel);
  for (int i = 0; i <= 4; ++i) {
    double y = ymax * i / 4;
    o << std::format(R"(<line x1="{}" x2="{}" y1="{:.1f}" y2="{:.1f}" stroke="#e5e5e5"/><text x="{}" y="{:.1f}" text-anchor="end" fill="#555">{}</text>)", L,
                     W - 20, Y(y), Y(y), L - 6, Y(y) + 4, rate_axis ? fmt_rate(y) : fmt(y, y < 10 ? 2 : 0));
  }
  for (std::size_t i = 0; i < bars.size(); ++i) {
    auto& [name, v] = bars[i];
    double x = L + i * bw + bw * 0.15;
    auto base = name.substr(0, name.find(' '));
    if (std::isnan(v)) {
      o << std::format(R"(<text x="{:.1f}" y="{}" text-anchor="middle" fill="#999">not run</text>)", x + bw * 0.35, H - B - 6);
    } else {
      o << std::format(R"(<rect x="{:.1f}" y="{:.1f}" width="{:.1f}" height="{:.1f}" fill="{}"/>)", x, Y(v), bw * 0.7, H - B - Y(v), color_of(base))
        << std::format(R"(<text x="{:.1f}" y="{:.1f}" text-anchor="middle">{}</text>)", x + bw * 0.35, Y(v) - 4, rate_axis ? fmt_rate(v) : fmt(v, v < 10 ? 2 : 0));
    }
    o << std::format(R"(<text x="{:.1f}" y="{}" text-anchor="middle">{}</text>)", x + bw * 0.35, H - B + 16, name);
  }
  o << "</svg>\n";
  return o.str();
}

std::string heatmap(const std::string& title, const std::vector<int>& cpus, const std::vector<int>& rams, const std::map<std::pair<int, int>, double>& v) {
  const double cw = 74, ch = 30, L = 70, T = 50;
  double vmx = 0;
  for (auto& [_, x] : v)
    if (!std::isnan(x)) vmx = std::max(vmx, x);
  std::ostringstream o;
  double W = L + cw * cpus.size() + 20, H = T + ch * rams.size() + 40;
  o << std::format(R"(<svg xmlns="http://www.w3.org/2000/svg" width="{}" height="{}" font-family="sans-serif" font-size="12">)", W, H)
    << std::format(R"(<rect width="100%" height="100%" fill="white"/><text x="10" y="22" font-size="15" font-weight="bold">{}</text>)", title);
  for (std::size_t i = 0; i < cpus.size(); ++i)
    o << std::format(R"(<text x="{:.1f}" y="{}" text-anchor="middle">{} CPU</text>)", L + cw * i + cw / 2, T - 6, cpus[i]);
  for (std::size_t j = 0; j < rams.size(); ++j) {
    o << std::format(R"(<text x="{}" y="{:.1f}" text-anchor="end">{} GB</text>)", L - 6, T + ch * j + ch / 2 + 4, rams[j]);
    for (std::size_t i = 0; i < cpus.size(); ++i) {
      auto it = v.find({cpus[i], rams[j]});
      double x = it == v.end() ? NAN : it->second;
      std::string fill = "#f2f2f2";
      if (!std::isnan(x) && vmx > 0) {
        int t = static_cast<int>(255 - 200 * (x / vmx));
        fill = std::format("rgb({},{},255)", t, t);
      }
      o << std::format(R"(<rect x="{:.1f}" y="{:.1f}" width="{}" height="{}" fill="{}" stroke="white"/>)", L + cw * i, T + ch * j, cw, ch, fill)
        << std::format(R"(<text x="{:.1f}" y="{:.1f}" text-anchor="middle" fill="{}">{}</text>)", L + cw * i + cw / 2, T + ch * j + ch / 2 + 4,
                       !std::isnan(x) && x > vmx * 0.6 ? "white" : "#222", std::isnan(x) ? "not run" : fmt_rate(x));
    }
  }
  o << "</svg>\n";
  return o.str();
}

void write(const fs::path& p, const std::string& s) {
  fs::create_directories(p.parent_path());
  std::ofstream(p) << s;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    std::cerr << "usage: rstratix-benchreport <out-dir> <results.jsonl>... [--ref-cpus N] [--ref-ram GB] [--ref-size B] [--free-gb GB]\n";
    return 2;
  }
  fs::path out = argv[1];
  std::vector<std::string> files;
  int ref_cpus = 4, ref_ram = 4, ref_size = 256, free_gb = 0;
  for (int i = 2; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--ref-cpus" && i + 1 < argc) ref_cpus = std::stoi(argv[++i]);
    else if (a == "--ref-ram" && i + 1 < argc) ref_ram = std::stoi(argv[++i]);
    else if (a == "--ref-size" && i + 1 < argc) ref_size = std::stoi(argv[++i]);
    else if (a == "--free-gb" && i + 1 < argc) free_gb = std::stoi(argv[++i]);  // RAM limits above this were not binding
    else files.push_back(a);
  }
  auto runs = load(files);
  auto agg = aggregate(runs);
  std::set<std::string> brokers;
  std::set<int> cpus_set, rams_set, sizes_set;
  for (auto& [k, _] : agg) brokers.insert(k.broker), cpus_set.insert(k.cpus), rams_set.insert(k.ram), sizes_set.insert(k.size);
  std::vector<int> cpus(cpus_set.begin(), cpus_set.end()), rams(rams_set.begin(), rams_set.end());

  // ---------------------------------------------------------------- CSV (every run)
  {
    std::ostringstream c;
    c << "broker,workload,cpus,ram_gb,payload_bytes,run,status,messages,throughput_per_s,broker_cpu_s,cores_consumed,cpu_util_pct_of_allotted,"
         "cpu_s_per_million,mem_peak_mib,anon_peak_mib,page_cache_peak_mib,oom_kills,disk_write_bytes,disk_read_bytes,disk_bytes_per_msg,device_ios,"
         "iops,loopback_bytes,net_bytes_per_msg,disk_write_mib_per_s,loopback_mib_per_s,lost,duplicates,publish_errors,cpu_throttled_periods,swap_peak_bytes,"
         "durability,broker_config,reason\n";
    for (auto& r : runs) {
      auto q = [](std::string s) {
        for (auto& ch : s)
          if (ch == '"') ch = '\'';
        return "\"" + s + "\"";
      };
      double msgs = static_cast<double>(r.messages);
      c << std::format("{},{},{},{},{},{},{},{},{:.0f},{:.3f},{:.3f},{:.1f},{:.3f},{:.1f},{:.1f},{:.1f},{},{:.0f},{:.0f},{:.1f},{:.0f},{:.0f},{:.0f},{:.1f},{:.2f},{:.2f},{},{},{},{},{},{},{},{}\n",
                       r.broker, r.workload, r.cpus, r.ram, r.size, r.run, r.status, r.messages, r.rate, r.cpu_s, r.cores(),
                       r.cpus ? 100 * r.cores() / r.cpus : 0.0, msgs ? r.cpu_s / msgs * 1e6 : 0.0, r.mem_peak / 1048576, r.anon_peak / 1048576,
                       r.cache_peak / 1048576, r.oom, r.disk_w, r.disk_r, msgs ? r.disk_w / msgs : 0.0, r.ios, r.wall_s > 0 ? r.ios / r.wall_s : 0.0,
                       r.lo, msgs ? r.lo / msgs : 0.0, r.wall_s > 0 ? r.disk_w / r.wall_s / 1048576 : 0.0, r.wall_s > 0 ? r.lo / r.wall_s / 1048576 : 0.0, r.lost,
                       r.dup, r.errors, r.throttled, r.swap, q(r.durability), q(r.config), q(r.reason));
    }
    write(out / "results.csv", c.str());
  }
  // ---------------------------------------------------------------- summary.json
  {
    json::array a;
    for (auto& [k, v] : agg)
      a.push_back(json::object{{"broker", k.broker},
                               {"workload", k.workload},
                               {"cpus", k.cpus},
                               {"ram_gb", k.ram},
                               {"payload_bytes", k.size},
                               {"runs_ok", v.ok},
                               {"runs_total", v.total},
                               {"throughput_median", std::isnan(median(v.rate)) ? json::value(nullptr) : json::value(median(v.rate))},
                               {"throughput_min", std::isnan(vmin(v.rate)) ? json::value(nullptr) : json::value(vmin(v.rate))},
                               {"throughput_max", std::isnan(vmax(v.rate)) ? json::value(nullptr) : json::value(vmax(v.rate))},
                               {"cpu_s_per_million", std::isnan(median(v.cpu_per_m)) ? json::value(nullptr) : json::value(median(v.cpu_per_m))},
                               {"cores_consumed", std::isnan(median(v.cores)) ? json::value(nullptr) : json::value(median(v.cores))},
                               {"mem_peak_mib", std::isnan(median(v.mem)) ? json::value(nullptr) : json::value(median(v.mem))},
                               {"anon_peak_mib", std::isnan(median(v.anon)) ? json::value(nullptr) : json::value(median(v.anon))},
                               {"page_cache_peak_mib", std::isnan(median(v.cache)) ? json::value(nullptr) : json::value(median(v.cache))},
                               {"disk_bytes_per_msg", std::isnan(median(v.disk_per_msg)) ? json::value(nullptr) : json::value(median(v.disk_per_msg))},
                               {"net_bytes_per_msg", std::isnan(median(v.net_per_msg)) ? json::value(nullptr) : json::value(median(v.net_per_msg))},
                               {"lost", v.lost},
                               {"duplicates", v.dup},
                               {"oom_kills", v.oom},
                               {"publish_errors", v.errors},
                               {"cpu_throttled_periods", v.throttled},
                               {"swap_peak_bytes", v.swap},
                               {"durability", v.durability},
                               {"disk_write_mib_per_s", std::isnan(median(v.disk_bw)) ? json::value(nullptr) : json::value(median(v.disk_bw))},
                               {"loopback_mib_per_s", std::isnan(median(v.net_bw)) ? json::value(nullptr) : json::value(median(v.net_bw))},
                               {"failures", [&] {
                                  json::array f;
                                  for (auto& s : v.failures) f.push_back(json::value(s));
                                  return f;
                                }()},
                               {"broker_config", v.config}});
    write(out / "summary.json", json::serialize(a));
  }

  auto get = [&](const std::string& b, const std::string& w, int c, int r, int s) -> const Agg* {
    auto it = agg.find({b, w, c, r, s});
    return it == agg.end() ? nullptr : &it->second;
  };
  auto cell = [&](const Agg* a) -> std::string {
    if (!a) return "not run";
    if (!a->ok) return a->failures.empty() ? "failed" : (a->failures.front().starts_with("unsupported") ? "unsupported" : "failed");
    return std::format("{} [{}–{}]", fmt_rate(median(a->rate)), fmt_rate(vmin(a->rate)), fmt_rate(vmax(a->rate)));
  };
  std::set<std::string> workloads;
  for (auto& [k, _] : agg) workloads.insert(k.workload);
  auto slug = [](std::string w) {
    for (auto& ch : w)
      if (ch == ' ') ch = '_';
    return w;
  };
  std::map<std::string, std::string> dur;  // broker -> durability class
  for (auto& [k, v] : agg)
    if (!v.durability.empty()) dur[k.broker] = v.durability;
  auto dur_of = [&](const std::string& b) { return dur.contains(b) ? dur[b] : std::string("unrecorded"); };
  std::set<std::string> classes;
  for (auto& b : brokers) classes.insert(dur_of(b));
  auto ram_note = [&](int gb) { return free_gb > 0 && gb > free_gb ? std::string(" †") : std::string(); };

  std::ostringstream md;
  md << "# Broker scaling and resource benchmark\n\n";
  md << "Generated by `rstratix-benchreport` from " << runs.size() << " recorded runs (" << files.size() << " result file(s)).\n\n"
     << "- Each cell shows the **median of the completed runs**, with the min–max range in brackets.\n"
     << "- Throughput is messages per second, end to end. For events, a message counts once it reaches every subscriber; for jobs, once it is processed.\n"
     << "- **Latency is not reported** (by design).\n"
     << "- \"not run\" means there is no recorded run. \"unsupported\" means the broker lacks the workload. \"failed\" runs are listed in report G.\n"
     << "- Workload names: `events` and `jobs` use the default producer and consumer counts (events: 1 producer, 2 subscribers; jobs: 4 producers, 4 workers). "
        "`p4c8` means 4 producers and 8 consumers.\n";
  if (free_gb > 0) md << "- † marks a RAM limit above the memory the host had free (" << free_gb << " GB), so that limit did not actually constrain the broker.\n";
  md << "\n**Durability classes.** Compare throughput only within one class:\n\n| Broker | Durability class | Configuration |\n|---|---|---|\n";
  for (auto& b : brokers) {
    std::string cfg;
    for (auto& [k, v] : agg)
      if (k.broker == b && !v.config.empty()) cfg = v.config;
    md << std::format("| {} | {} | {} |\n", b, dur_of(b), cfg);
  }
  md << "\nReference configuration for reports D–F: " << ref_cpus << " CPU, " << ref_ram << " GB RAM, " << ref_size << "-byte payloads.\n\n";

  auto scaling_table = [&](const std::string& w, bool by_cpu, int fixed) {
    md << "| Broker | Class |";
    auto& axis = by_cpu ? cpus : rams;
    for (auto x : axis) md << " " << x << (by_cpu ? " CPU" : " GB" + ram_note(x)) << " |";
    md << "\n|---|---|";
    for (std::size_t i = 0; i < axis.size(); ++i) md << "---|";
    md << "\n";
    for (auto& b : brokers) {
      md << "| " << b << " | " << dur_of(b) << " |";
      for (auto x : axis) md << " " << cell(by_cpu ? get(b, w, x, fixed, ref_size) : get(b, w, fixed, x, ref_size)) << " |";
      md << "\n";
    }
    md << "\n";
  };
  auto series = [&](const std::string& w, bool by_cpu, int fixed, auto metric) {
    std::vector<Series> ss;
    for (auto& b : brokers) {
      Series s{b, {}};
      for (auto x : by_cpu ? cpus : rams) {
        auto* a = by_cpu ? get(b, w, x, fixed, ref_size) : get(b, w, fixed, x, ref_size);
        if (a && a->ok) {
          auto v = metric(*a, x);
          if (!std::isnan(v)) s.pts.emplace_back(x, v);
        }
      }
      if (!s.pts.empty()) ss.push_back(std::move(s));
    }
    return ss;
  };
  auto has_axis = [&](const std::string& w, bool by_cpu, int fixed) {
    int n = 0;
    for (auto x : by_cpu ? cpus : rams)
      for (auto& b : brokers)
        if (by_cpu ? get(b, w, x, fixed, ref_size) : get(b, w, fixed, x, ref_size)) {
          ++n;
          break;
        }
    return n >= 2;
  };
  // ---------------------------------------------------------------- Report A: CPU
  md << "## Report A — CPU scalability (" << ref_ram << " GB RAM)\n\n"
     << "*Cores consumed* is the broker's measured CPU time divided by the run's duration. If a broker uses less than its allotment, "
        "the clients or the protocol set the limit, not the CPU count.\n\n";
  for (auto& w : workloads) {
    if (!has_axis(w, true, ref_ram)) continue;
    md << "### " << w << ": throughput by CPU count\n\n";
    scaling_table(w, true, ref_ram);
    md << "Cores consumed (median):\n\n| Broker |";
    for (auto x : cpus) md << " " << x << " CPU |";
    md << "\n|---|";
    for (std::size_t i = 0; i < cpus.size(); ++i) md << "---|";
    md << "\n";
    for (auto& b : brokers) {
      md << "| " << b << " |";
      for (auto x : cpus) {
        auto* a = get(b, w, x, ref_ram, ref_size);
        md << " " << (a && a->ok ? fmt(median(a->cores), 2) : "–") << " |";
      }
      md << "\n";
    }
    md << "\n";
    auto sw = slug(w);
    write(out / "charts" / std::format("cpu_vs_throughput_{}.svg", sw),
          line_chart(std::format("{} throughput vs CPU ({} GB RAM)", w, ref_ram), "CPU cores (logical)", "messages/s",
                     series(w, true, ref_ram, [](const Agg& a, int) { return median(a.rate); }), true));
    write(out / "charts" / std::format("cpu_vs_utilization_{}.svg", sw),
          line_chart(std::format("{}: broker cores consumed vs allotted ({} GB RAM)", w, ref_ram), "CPU cores allotted", "cores consumed",
                     series(w, true, ref_ram, [](const Agg& a, int) { return median(a.cores); }), false));
    write(out / "charts" / std::format("cpu_efficiency_{}.svg", sw),
          line_chart(std::format("{}: messages per broker CPU-second ({} GB RAM)", w, ref_ram), "CPU cores allotted", "messages per core-second",
                     series(w, true, ref_ram, [](const Agg& a, int) { return 1e6 / median(a.cpu_per_m); }), true));
    md << std::format("![](charts/cpu_vs_throughput_{0}.svg) ![](charts/cpu_vs_utilization_{0}.svg) ![](charts/cpu_efficiency_{0}.svg)\n\n", sw);
  }
  // ---------------------------------------------------------------- Report B: RAM
  md << "## Report B — Memory scalability (" << ref_cpus << " CPU)\n\n";
  for (auto& w : workloads) {
    if (!has_axis(w, false, ref_cpus)) continue;
    md << "### " << w << ": throughput by RAM limit\n\n";
    scaling_table(w, false, ref_cpus);
    md << "Peak memory in MiB: cgroup peak (broker anonymous memory / page cache). OOM kills are marked:\n\n| Broker |";
    for (auto x : rams) md << " " << x << " GB" << ram_note(x) << " |";
    md << "\n|---|";
    for (std::size_t i = 0; i < rams.size(); ++i) md << "---|";
    md << "\n";
    for (auto& b : brokers) {
      md << "| " << b << " |";
      for (auto x : rams) {
        auto* a = get(b, w, ref_cpus, x, ref_size);
        md << " " << (a && a->ok ? std::format("{} ({} / {})", fmt(median(a->mem), 0), fmt(median(a->anon), 0), fmt(median(a->cache), 0)) : cell(a))
           << (a && a->oom ? std::format(" OOM×{}", a->oom) : "") << " |";
      }
      md << "\n";
    }
    md << "\n";
    auto sw = slug(w);
    write(out / "charts" / std::format("ram_vs_throughput_{}.svg", sw),
          line_chart(std::format("{} throughput vs RAM limit ({} CPU)", w, ref_cpus), "RAM limit (GB)", "messages/s",
                     series(w, false, ref_cpus, [](const Agg& a, int) { return median(a.rate); }), true));
    write(out / "charts" / std::format("ram_vs_memory_{}.svg", sw),
          line_chart(std::format("{}: peak memory vs RAM limit ({} CPU)", w, ref_cpus), "RAM limit (GB)", "peak MiB (incl. page cache)",
                     series(w, false, ref_cpus, [](const Agg& a, int) { return median(a.mem); }), false));
    md << std::format("![](charts/ram_vs_throughput_{0}.svg) ![](charts/ram_vs_memory_{0}.svg)\n\n", sw);
  }
  // ---------------------------------------------------------------- Report C: matrix
  md << "## Report C — Combined CPU × RAM\n\nEach cell shows median throughput; \"not run\" marks a configuration without a recorded run.\n\n";
  for (auto& w : workloads)
    for (auto& b : brokers) {
      std::map<std::pair<int, int>, double> hv;
      std::set<int> cs, rs;
      for (auto c : cpus)
        for (auto r : rams)
          if (auto* a = get(b, w, c, r, ref_size); a && a->ok) hv[{c, r}] = median(a->rate), cs.insert(c), rs.insert(r);
      if (cs.size() < 2 || rs.size() < 2) continue;
      auto f = std::format("charts/heatmap_{}_{}.svg", slug(w), b);
      write(out / f, heatmap(std::format("{}: {} throughput (CPU × RAM)", b, w), cpus, rams, hv));
      md << std::format("![]({})\n\n", f);
    }
  // ---------------------------------------------------------------- Reports D/E
  auto compare = [&](const std::string& w) {
    md << "### " << w << "\n\n| Broker | Class | Throughput | Broker CPU-s / million | Cores consumed | Peak MiB | Disk write MiB/s | Disk B / msg | "
          "Network MiB/s | Network B / msg | Lost | Duplicates | Publish errors | Runs ok |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n";
    std::vector<std::pair<std::string, double>> bars, disk_bars, net_bars;
    for (auto& b : brokers) {
      auto* a = get(b, w, ref_cpus, ref_ram, ref_size);
      if (!a) {
        md << "| " << b << " | " << dur_of(b) << " | not run | | | | | | | | | | | |\n";
        continue;
      }
      md << std::format("| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {}/{} |\n", b, dur_of(b), cell(a), fmt(median(a->cpu_per_m), 2),
                        fmt(median(a->cores), 2), fmt(median(a->mem), 0), fmt(median(a->disk_bw), 1), fmt(median(a->disk_per_msg), 0), fmt(median(a->net_bw), 1),
                        fmt(median(a->net_per_msg), 0), a->lost, a->dup, a->errors, a->ok, a->total);
      if (a->ok) {
        bars.emplace_back(b, median(a->rate));
        disk_bars.emplace_back(b, median(a->disk_bw));
        net_bars.emplace_back(b, median(a->net_bw));
      }
    }
    md << "\n";
    if (bars.empty()) return;
    auto sw = slug(w);
    write(out / "charts" / std::format("{}_throughput.svg", sw),
          bar_chart(std::format("{} throughput ({} CPU, {} GB, {} B)", w, ref_cpus, ref_ram, ref_size), "messages/s", bars, true));
    write(out / "charts" / std::format("{}_disk_bandwidth.svg", sw),
          bar_chart(std::format("{}: broker disk write bandwidth", w), "MiB/s", disk_bars, false));
    write(out / "charts" / std::format("{}_network_bandwidth.svg", sw),
          bar_chart(std::format("{}: loopback network bandwidth", w), "MiB/s", net_bars, false));
    md << std::format("![](charts/{0}_throughput.svg) ![](charts/{0}_disk_bandwidth.svg) ![](charts/{0}_network_bandwidth.svg)\n\n", sw);
    if (sizes_set.size() > 1) {
      md << "Throughput by payload size (" << ref_cpus << " CPU, " << ref_ram << " GB):\n\n| Broker |";
      for (auto sz : sizes_set) md << " " << sz << " B |";
      md << "\n|---|";
      for (std::size_t i = 0; i < sizes_set.size(); ++i) md << "---|";
      md << "\n";
      for (auto& b : brokers) {
        md << "| " << b << " |";
        for (auto sz : sizes_set) md << " " << cell(get(b, w, ref_cpus, ref_ram, sz)) << " |";
        md << "\n";
      }
      md << "\n";
    }
  };
  md << "## Report D — Events (" << ref_cpus << " CPU, " << ref_ram << " GB)\n\n";
  for (auto& w : workloads)
    if (w.starts_with("events")) compare(w);
  md << "## Report E — Jobs (" << ref_cpus << " CPU, " << ref_ram << " GB)\n\n";
  for (auto& w : workloads)
    if (w.starts_with("jobs")) compare(w);
  // ---------------------------------------------------------------- Report F
  md << "## Report F — Resource efficiency (" << ref_cpus << " CPU, " << ref_ram << " GB)\n\n| Broker | Class | Workload | Messages per broker core-second | "
        "Messages/s per GB of peak memory | Broker CPU-s per million | Disk B / msg | Network B / msg |\n|---|---|---|---|---|---|---|---|\n";
  for (auto& w : workloads)
    for (auto& b : brokers)
      if (auto* a = get(b, w, ref_cpus, ref_ram, ref_size); a && a->ok)
        md << std::format("| {} | {} | {} | {} | {} | {} | {} | {} |\n", b, dur_of(b), w, fmt_rate(1e6 / median(a->cpu_per_m)),
                          fmt_rate(median(a->rate) / (median(a->mem) / 1024)), fmt(median(a->cpu_per_m), 2), fmt(median(a->disk_per_msg), 0),
                          fmt(median(a->net_per_msg), 0));
  md << "\n";
  // ---------------------------------------------------------------- Report G
  md << "## Report G — Reliability in these runs\n\nCounts cover every recorded run in every configuration.\n\n| Broker | Class | Workload | Runs ok / total | "
        "Messages lost | Duplicates | Publish errors | OOM kills | Swap peak | Failures |\n|---|---|---|---|---|---|---|---|---|---|\n";
  std::map<std::pair<std::string, std::string>, Agg> rel;
  for (auto& [k, v] : agg) {
    auto& r = rel[{k.broker, k.workload}];
    r.ok += v.ok, r.total += v.total, r.lost += v.lost, r.dup += v.dup, r.oom += v.oom, r.errors += v.errors, r.swap = std::max(r.swap, v.swap);
    for (auto& f : v.failures) r.failures.push_back(std::format("{}C/{}G/{}B: {}", k.cpus, k.ram, k.size, f));
  }
  std::vector<std::pair<std::string, double>> rel_bars;
  for (auto& [k, r] : rel) {
    std::string f;
    std::set<std::string> uniq(r.failures.begin(), r.failures.end());
    int shown = 0;
    for (auto& x : uniq)
      if (shown++ < 4) f += (f.empty() ? "" : "; ") + x.substr(0, 110);
    if (uniq.size() > 4) f += std::format("; … {} more", uniq.size() - 4);
    md << std::format("| {} | {} | {} | {}/{} | {} | {} | {} | {} | {} | {} |\n", k.first, dur_of(k.first), k.second, r.ok, r.total, r.lost, r.dup, r.errors, r.oom,
                      r.swap, f.empty() ? "–" : f);
    bool unsupported = !uniq.empty() && uniq.begin()->find("unsupported") != std::string::npos && r.ok == 0;
    if (!unsupported && r.total) rel_bars.emplace_back(k.first + " " + k.second.substr(0, k.second.find(' ') == std::string::npos ? k.second.size() : k.second.find(' ')),
                                                       100.0 * r.ok / r.total);
  }
  if (rel_bars.size() > 16) rel_bars.resize(16);
  write(out / "charts" / "reliability_runs_completed.svg", bar_chart("Runs completed without loss or failure (%)", "% of runs", rel_bars, false));
  md << "\n![](charts/reliability_runs_completed.svg)\n\n"
     << "Crash, restart, replica-failure, failover, backlog-recovery and disk-full results come from separate tools: `rstratix-crashtest`, "
        "`rstratix-repltest` and `rstratix-scaletest` (see docs/benchmarks/replication.md and scale.md). Those tests have been run for RStratix only, "
        "not for the other brokers.\n\n";
  // ---------------------------------------------------------------- leaders
  md << "## Leaders by category\n\nOnly measured configurations count, at the reference configuration unless the row says otherwise. "
        "Each durability class has its own column: a broker that acknowledges before fsync is not compared with one that fsyncs first.\n\n| Category |";
  for (auto& c : classes) md << " " << c << " |";
  md << "\n|---|";
  for (std::size_t i = 0; i < classes.size(); ++i) md << "---|";
  md << "\n";
  std::map<std::string, std::map<std::string, int>> wins;  // class -> broker -> efficiency category wins
  auto leader = [&](const std::string& cat, const std::string& w, auto metric, bool higher, auto show, bool efficiency = false) {
    md << "| " << cat << " |";
    for (auto& cls : classes) {
      std::string best;
      double bv = higher ? -1 : 1e300;
      for (auto& b : brokers) {
        if (dur_of(b) != cls) continue;
        if (auto* a = get(b, w, ref_cpus, ref_ram, ref_size); a && a->ok) {
          auto v = metric(*a);
          if (!std::isnan(v) && (higher ? v > bv : v < bv)) bv = v, best = b;
        }
      }
      if (efficiency && !best.empty()) ++wins[cls][best];
      md << " " << (best.empty() ? "–" : best + " (" + show(bv) + ")") << " |";
    }
    md << "\n";
  };
  for (auto& w : workloads) {
    auto kind = w.starts_with("events") ? "Event" : "Job";
    leader(std::format("{} throughput ({})", kind, w), w, [](const Agg& a) { return median(a.rate); }, true, [](double v) { return fmt_rate(v) + "/s"; });
  }
  for (auto& w : workloads)
    leader(std::format("CPU efficiency ({})", w), w, [](const Agg& a) { return median(a.cpu_per_m); }, false,
           [](double v) { return fmt(v, 2) + " CPU-s/M"; }, true);
  for (auto& w : workloads)
    leader(std::format("Memory efficiency ({})", w), w, [](const Agg& a) { return median(a.rate) / median(a.mem); }, true,
           [](double v) { return fmt_rate(v * 1024) + "/s per GB"; }, true);
  for (auto& w : workloads) {
    if (!has_axis(w, true, ref_ram)) continue;
    md << "| Scaling across CPU cores (" << w << ", " << cpus.front() << "→" << cpus.back() << " CPU) |";
    for (auto& cls : classes) {
      std::string best;
      double bv = -1;
      for (auto& b : brokers) {
        if (dur_of(b) != cls) continue;
        auto* lo = get(b, w, cpus.front(), ref_ram, ref_size);
        auto* hi = get(b, w, cpus.back(), ref_ram, ref_size);
        if (lo && hi && lo->ok && hi->ok) {
          double g = median(hi->rate) / median(lo->rate);
          if (g > bv) bv = g, best = b;
        }
      }
      md << " " << (best.empty() ? "–" : std::format("{} (×{:.2f})", best, bv)) << " |";
    }
    md << "\n";
  }
  for (auto& w : workloads) {
    if (!has_axis(w, false, ref_cpus)) continue;
    md << "| Throughput kept under RAM constraint (" << w << ", " << rams.front() << " GB vs " << rams.back() << " GB) |";
    for (auto& cls : classes) {
      std::string best;
      double bv = -1;
      for (auto& b : brokers) {
        if (dur_of(b) != cls) continue;
        auto* lo = get(b, w, ref_cpus, rams.front(), ref_size);
        auto* hi = get(b, w, ref_cpus, rams.back(), ref_size);
        if (lo && hi && lo->ok && hi->ok) {
          double g = median(lo->rate) / median(hi->rate);
          if (g > bv) bv = g, best = b;
        }
      }
      md << " " << (best.empty() ? "–" : std::format("{} ({:.0f}%)", best, bv * 100)) << " |";
    }
    md << "\n";
  }
  md << "| Persistence and durability: strictest class, zero loss and zero duplicates in every run |";
  for (auto& cls : classes) {
    std::string list;
    for (auto& b : brokers) {
      if (dur_of(b) != cls) continue;
      std::uint64_t lost = 0, dup = 0, ok = 0;
      for (auto& [k, r] : rel)
        if (k.first == b) lost += r.lost, dup += r.dup, ok += r.ok;
      if (ok && !lost && !dup) list += (list.empty() ? "" : ", ") + b;
    }
    md << " " << (list.empty() ? "–" : list) << " |";
  }
  md << "\n| Overall resource efficiency: most wins across the CPU- and memory-efficiency rows above |";
  for (auto& cls : classes) {
    std::string best;
    int bw = 0;
    for (auto& [b, n] : wins[cls])
      if (n > bw) bw = n, best = b;
    md << " " << (best.empty() ? "–" : std::format("{} ({} of {} rows)", best, bw, 2 * workloads.size())) << " |";
  }
  md << "\n\nThe durability row is qualitative, not a throughput measure. The strictest class is fsync-before-ack, then ack-then-fsync≤50ms, then memory. "
        "No overall winner is declared: each row is a separate measurement.\n";
  write(out / "REPORT.md", md.str());
  std::cout << std::format("{} runs, {} configurations -> {}\n", runs.size(), agg.size(), out.string());
}
