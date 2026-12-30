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

void make_new_cluster(const fs::path& dir, std::uint64_t self) {
  if (!fs::exists(dir / "meta" / "log")) throw std::runtime_error(dir.string() + " holds no replicated data");
  // The old members and their addresses go: this node must never call them.
  std::uint64_t epoch = 0;
  auto members = [&](raft::Entry& e) {
    if (e.type != raft::EntryType::normal || e.data.empty()) return;
    boost::system::error_code ec;
    auto v = json::parse(e.data, ec);
    if (ec || !v.is_object() || jsonu::str(v.as_object(), "op") != "replicas") return;
    epoch = std::max(epoch, jsonu::num<std::uint64_t>(v.as_object(), "epoch", 0));
    e.data.clear();
  };
  auto image = [&](std::string text) {
    boost::system::error_code ec;
    auto v = json::parse(text, ec);
    if (ec || !v.is_object()) return text;
    auto& o = v.as_object();
    epoch = std::max(epoch, jsonu::num<std::uint64_t>(o, "epoch", 0));
    o.erase("epoch");
    o.erase("replicas");
    return json::serialize(o);
  };
  // How often the list was changed is known only after everything was read.
  auto state = raft::DiskStorage::open((dir / "meta").string(), false)->load();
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
                            meta ? last : std::string());
  }
  write_durable((dir / "first-members").string(), std::format("{}\n", self));
}

}  // namespace rstratix::ops
