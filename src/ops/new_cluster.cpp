#include <boost/json.hpp>
#include <filesystem>
#include <format>
#include <stdexcept>

#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/ops/backup.hpp"
#include "rstratix/raft/storage.hpp"

namespace rstratix::ops {

namespace fs = std::filesystem;
namespace json = boost::json;

void make_new_cluster(const fs::path& dir, std::uint64_t self, const std::vector<std::string>& without, const storage::Crypt& crypt) {
  if (!fs::exists(dir / "meta" / "log")) throw std::runtime_error(dir.string() + " holds no replicated data");
  // The old members and their addresses go: this node must never call them.
  std::uint64_t epoch = 0;
  auto missing = [&](bool stream, const std::string& name) { return std::ranges::find(without, (stream ? "s:" : "q:") + name) != without.end(); };
  auto members = [&](raft::Entry& e) {
    if (e.type != raft::EntryType::normal || e.data.empty()) return;
    boost::system::error_code ec;
    auto v = json::parse(e.data, ec);
    if (ec || !v.is_object()) return;
    auto& o = v.as_object();
    auto op = jsonu::str(o, "op");
    if (op == "replicas") {
      epoch = std::max(epoch, jsonu::num<std::uint64_t>(o, "epoch", 0));
      e.data.clear();
    } else if (op == "place") {  // everything is on this node now, and on those that join
      e.data.clear();
    } else if (op == "create" || op == "stream.create") {
      if (missing(op != "create", jsonu::str(jsonu::obj(o, "config"), "name"))) e.data.clear();
      else if (o.erase("members")) e.data = json::serialize(o);
    } else if (op == "exchange.bind") {
      auto b = jsonu::obj(o, "binding");
      if (missing(jsonu::str(b, "kind") == "stream", jsonu::str(b, "destination"))) e.data.clear();
    }
  };
  auto image = [&](std::string text) {
    boost::system::error_code ec;
    auto v = json::parse(text, ec);
    if (ec || !v.is_object()) return text;
    auto& o = v.as_object();
    epoch = std::max(epoch, jsonu::num<std::uint64_t>(o, "epoch", 0));
    o.erase("epoch");
    o.erase("replicas");
    if (auto* a = o.if_contains("resources"); a && a->is_array()) {
      json::array kept;
      for (auto& x : a->get_array()) {
        auto& r = x.as_object();
        if (missing(jsonu::str(r, "kind") == "stream", jsonu::str(jsonu::obj(r, "config"), "name"))) continue;
        r.erase("members"), r.erase("moved");
        kept.push_back(r);
      }
      *a = std::move(kept);
    }
    if (auto* a = o.if_contains("exchanges"); a && a->is_array())
      for (auto& x : a->get_array()) {
        json::array kept;
        for (auto& b : x.as_object()["bindings"].as_array())
          if (!missing(jsonu::str(b.as_object(), "kind") == "stream", jsonu::str(b.as_object(), "destination"))) kept.push_back(b);
        x.as_object()["bindings"] = std::move(kept);
      }
    return json::serialize(o);
  };
  // How often the list was changed is known only after everything was read.
  auto state = raft::DiskStorage::open((dir / "meta").string(), false, nullptr, crypt)->load();
  if (!state.snapshot.empty()) (void)raft::snapshot_without_addresses(state.snapshot.data, image);
  for (auto& e : state.entries) members(e);
  json::object list;
  list[std::to_string(self)] = json::object{{"raft", ""}, {"client", ""}, {"runtime", false}};  // its addresses: the configuration's
  auto last = json::serialize(json::object{{"op", "replicas"}, {"epoch", epoch + 1}, {"replicas", list}});
  for (auto& d : fs::directory_iterator(dir)) {
    if (!d.is_directory() || !fs::exists(d.path() / "log")) continue;
    bool meta = d.path().filename() == "meta";
    raft::make_single_voter(d.path().string(), self, [&](raft::Entry& e) { if (meta) members(e); },
                            [&](const std::string& s) { return raft::snapshot_without_addresses(s, meta ? std::function<std::string(std::string)>(image) : [](std::string x) { return x; }); },
                            meta ? last : std::string(), crypt);
  }
  // The broker's own journal still has their settings: the node removes them when it starts.
  std::string gone;
  for (auto& x : without) gone += x + "\n";
  if (!gone.empty()) write_durable((dir / "without").string(), gone);
  write_durable((dir / "first-members").string(), std::format("{}\n", self));
}

}  // namespace rstratix::ops
