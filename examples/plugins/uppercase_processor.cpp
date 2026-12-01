// Example plugin: registers a stream processor "uppercase" and a partitioner
// "tenant" (partition by the `tenant` header). Build:
//   cmake --build build --target rstratix_example_plugin
// then start rstratixd with --plugin_dir=<dir containing librstratix_example_plugin.so>.
#include <algorithm>
#include <cctype>

#include "rstratix/plugin.hpp"

namespace {

struct Uppercase : rstratix::StreamProcessor {
  std::vector<rstratix::Message> process(rstratix::Message m) override {
    std::transform(m.payload.begin(), m.payload.end(), m.payload.begin(),
                   [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return {std::move(m)};
  }
};

struct TenantPartitioner : rstratix::Partitioner {
  std::uint32_t select(const rstratix::Message& m, std::uint32_t n) override {
    auto* t = m.header("tenant");
    return t ? (rstratix::murmur2(*t) & 0x7fffffff) % n : 0;
  }
};

}  // namespace

extern "C" int rstratix_plugin_init(rstratix::PluginHost* host) {
  if (host->api_version != RSTRATIX_PLUGIN_API_VERSION) return 1;
  rstratix::Processors::instance().add("uppercase", [](const boost::json::object&) { return std::make_unique<Uppercase>(); });
  rstratix::Partitioners::instance().add("tenant", [](const boost::json::object&) { return std::make_unique<TenantPartitioner>(); });
  return 0;
}
