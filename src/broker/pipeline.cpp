#include "rstratix/compute/aggregate.hpp"
#include "rstratix/broker/pipeline.hpp"

#include <algorithm>
#include <mutex>

#include "rstratix/broker/subject.hpp"
#include "rstratix/common/json_util.hpp"

namespace rstratix {

namespace json = boost::json;

json::object PipelineConfig::to_json() const {
  json::object o;
  o["name"] = name;
  o["source_stream"] = source_stream;
  o["start"] = start;
  json::array st;
  for (auto& s : steps) st.push_back(json::object{{"processor", s.processor}, {"params", s.params}});
  o["steps"] = std::move(st);
  o["output_stream"] = output_stream;
  o["output_subject"] = output_subject;
  o["batch_size"] = batch_size;
  o["exactly_once"] = exactly_once;
  return o;
}

Result<PipelineConfig> PipelineConfig::from_json(const json::object& o) {
  register_builtin_processors();
  PipelineConfig c;
  c.name = jsonu::str(o, "name");
  c.source_stream = jsonu::str(o, "source_stream");
  if (c.name.empty() || c.source_stream.empty()) return err(Errc::invalid_argument, "name and source_stream are required");
  c.start = jsonu::str(o, "start", "earliest");
  if (c.start != "earliest" && c.start != "latest") return err(Errc::invalid_argument, "start must be earliest|latest");
  if (auto* a = o.if_contains("steps"); a && a->is_array())
    for (auto& s : a->as_array()) {
      if (!s.is_object()) continue;
      Step step{jsonu::str(s.as_object(), "processor"), jsonu::obj(s.as_object(), "params")};
      if (!Processors::instance().contains(step.processor))
        return err(Errc::invalid_argument, "unknown processor: " + step.processor);
      c.steps.push_back(std::move(step));
    }
  c.output_stream = jsonu::str(o, "output_stream");
  c.output_subject = jsonu::str(o, "output_subject");
  if (c.output_stream == c.source_stream) return err(Errc::invalid_argument, "output_stream must differ from source_stream");
  c.batch_size = jsonu::num<std::size_t>(o, "batch_size", 1000);
  if (!c.batch_size) c.batch_size = 1000;
  c.exactly_once = jsonu::boolean(o, "exactly_once", true);
  return c;
}

namespace {

struct Identity : StreamProcessor {
  std::vector<Message> process(Message m) override { return {std::move(m)}; }
};

struct Filter : StreamProcessor {
  std::string subject;
  Headers headers;
  bool invert = false;
  std::vector<Message> process(Message m) override {
    bool ok = subject.empty() || subject_matches(subject, m.subject);
    for (auto& [k, v] : headers) {
      auto* h = m.header(k);
      ok = ok && h && *h == v;
    }
    if (ok != invert) return {std::move(m)};
    return {};
  }
};

struct SetHeaders : StreamProcessor {
  Headers set;
  std::vector<Message> process(Message m) override {
    for (auto& [k, v] : set) {
      bool done = false;
      for (auto& [hk, hv] : m.headers)
        if (hk == k) hv = v, done = true;
      if (!done) m.headers.emplace_back(k, v);
    }
    return {std::move(m)};
  }
};

struct DropHeaders : StreamProcessor {
  std::vector<std::string> names;
  std::vector<Message> process(Message m) override {
    std::erase_if(m.headers, [&](auto& h) { return std::find(names.begin(), names.end(), h.first) != names.end(); });
    return {std::move(m)};
  }
};

struct SubjectMap : StreamProcessor {
  std::string from, to;
  std::vector<Message> process(Message m) override {
    auto s = map_subject(from, to, m.subject);
    if (!s.empty()) m.subject = std::move(s);
    return {std::move(m)};
  }
};

Headers headers_param(const json::object& p, const char* k) {
  Headers h;
  for (auto& [hk, hv] : jsonu::obj(p, k))
    if (hv.is_string()) h.emplace_back(std::string(hk), std::string(hv.as_string()));
  return h;
}

}  // namespace

void register_builtin_processors() {
  static std::once_flag once;
  std::call_once(once, [] {
    auto& R = Processors::instance();
    R.add("identity", [](const json::object&) { return std::make_unique<Identity>(); });
    R.add("filter", [](const json::object& p) {
      auto f = std::make_unique<Filter>();
      f->subject = jsonu::str(p, "subject");
      f->headers = headers_param(p, "headers");
      f->invert = jsonu::boolean(p, "invert", false);
      return f;
    });
    R.add("set_headers", [](const json::object& p) {
      auto f = std::make_unique<SetHeaders>();
      f->set = headers_param(p, "headers");
      return f;
    });
    R.add("drop_headers", [](const json::object& p) {
      auto f = std::make_unique<DropHeaders>();
      f->names = jsonu::strs(p, "names");
      return f;
    });
    R.add("subject_map", [](const json::object& p) {
      auto f = std::make_unique<SubjectMap>();
      f->from = jsonu::str(p, "from");
      f->to = jsonu::str(p, "to");
      return f;
    });
    compute::register_processors();  // aggregate (numeric windows; C++/Fortran kernels)
  });
}

}  // namespace rstratix
