// The processors that come with RStratix: windows of aggregates, joins in time, look-ups.
#include <algorithm>
#include <bit>
#include <cmath>
#include <format>
#include <stdexcept>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/connect/processor.hpp"

namespace rstratix::connect {

namespace json = boost::json;

namespace {

void only(const json::object& o, std::initializer_list<std::string_view> known) {
  for (auto& kv : o)
    if (std::ranges::find(known, std::string_view(kv.key())) == known.end()) throw std::runtime_error("unknown setting " + std::string(kv.key()));
}

// Big-endian with the sign flipped: byte order is number order.
std::string ordered(std::int64_t v) {
  auto u = static_cast<std::uint64_t>(v) ^ (std::uint64_t{1} << 63);
  std::string s(8, '\0');
  for (int i = 0; i < 8; ++i) s[static_cast<std::size_t>(i)] = static_cast<char>(u >> (56 - 8 * i));
  return s;
}
std::int64_t from_ordered(std::string_view s) {
  std::uint64_t u = 0;
  for (std::size_t i = 0; i < 8; ++i) u = u << 8 | static_cast<std::uint8_t>(s[i]);
  return static_cast<std::int64_t>(u ^ (std::uint64_t{1} << 63));
}

json::value number(double d) {
  if (d == std::floor(d) && std::abs(d) < 9007199254740992.0) return static_cast<std::int64_t>(d);
  return d;
}

// Aggregates per message key and window of event time. A result is sent once, when the
// watermark passes the end of the window.
// Settings: size_ms, advance_ms (size_ms = windows side by side; less = overlapping),
// aggregates [{op: count | sum | min | max | avg, field, as}].
class Window final : public Processor {
 public:
  explicit Window(const json::object& s) : size_(jsonu::num<std::int64_t>(s, "size_ms")), advance_(jsonu::num<std::int64_t>(s, "advance_ms", size_)) {
    only(s, {"size_ms", "advance_ms", "aggregates"});
    constexpr std::int64_t kMax = 1'000'000'000'000;
    if (size_ < 1 || size_ > kMax) throw std::runtime_error("process:window needs size_ms");
    if (advance_ < 1 || advance_ > size_ || size_ / advance_ > 1000) throw std::runtime_error("advance_ms must be between size_ms / 1000 and size_ms");
    auto* a = s.if_contains("aggregates");
    if (!a) {
      ops_.push_back({"count", "", "count"});
      return;
    }
    if (!a->is_array() || a->as_array().empty()) throw std::runtime_error("aggregates must be a list");
    for (auto& e : a->as_array()) {
      if (!e.is_object()) throw std::runtime_error("an aggregate must be an object");
      auto& o = e.as_object();
      only(o, {"op", "field", "as"});
      Op op{jsonu::str(o, "op"), jsonu::str(o, "field"), jsonu::str(o, "as")};
      static constexpr std::string_view known[]{"count", "sum", "min", "max", "avg"};
      if (std::ranges::find(known, op.op) == std::end(known)) throw std::runtime_error("unknown aggregate " + op.op);
      if (op.op != "count" && op.field.empty()) throw std::runtime_error(op.op + " needs a field");
      if (op.as.empty()) op.as = op.op == "count" ? "count" : op.op + "_" + op.field;
      if (op.as == "key" || op.as == "start" || op.as == "end" || std::ranges::contains(ops_, op.as, &Op::as)) throw std::runtime_error("two results are called " + op.as);
      ops_.push_back(std::move(op));
    }
  }
  void on_message(const Message& m, std::size_t, Context& c) override {
    std::vector<double> values(ops_.size(), std::nan(""));
    if (std::ranges::any_of(ops_, [](auto& o) { return !o.field.empty(); })) {
      boost::system::error_code ec;
      auto v = json::parse(m.payload, ec);
      if (ec || !v.is_object()) return c.skipped();
      for (std::size_t i = 0; i < ops_.size(); ++i)
        if (!ops_[i].field.empty())
          if (auto* f = v.as_object().if_contains(ops_[i].field); f && f->is_number()) values[i] = f->to_number<double>();
    }
    auto t = m.timestamp_ms;
    auto newest = t - ((t % advance_) + advance_) % advance_;  // rounds down, also before 1970
    bool open = false;
    for (auto start = newest; start > t - size_; start -= advance_) {
      if (start + size_ <= c.watermark()) break;  // sent already
      open = true;
      auto key = ordered(start) + m.key;
      std::vector<Cell> cells(ops_.size());
      if (auto* old = c.get(key)) cells = decode(*old);
      for (std::size_t i = 0; i < ops_.size(); ++i) {
        auto& x = cells[i];
        if (ops_[i].field.empty()) {
          ++x.n;
        } else if (!std::isnan(values[i])) {
          x.v = x.n == 0 ? values[i] : ops_[i].op == "min" ? std::min(x.v, values[i]) : ops_[i].op == "max" ? std::max(x.v, values[i]) : x.v + values[i];
          ++x.n;
        }
      }
      c.put(std::move(key), encode(cells));
    }
    if (!open) c.late();
  }
  bool on_time(Context& c) override {
    auto it = c.state().begin();
    if (it == c.state().end()) return false;
    auto start = from_ordered(it->first);
    if (start + size_ > c.watermark()) return false;
    auto key = it->first.substr(8);
    auto cells = decode(it->second);
    json::object o{{"key", key}, {"start", start}, {"end", start + size_}};
    for (std::size_t i = 0; i < ops_.size(); ++i) {
      auto& x = cells[i];
      if (ops_[i].op == "count") o[ops_[i].as] = x.n;
      else if (!x.n) o[ops_[i].as] = nullptr;
      else o[ops_[i].as] = number(ops_[i].op == "avg" ? x.v / static_cast<double>(x.n) : x.v);
    }
    Message m;
    m.key = std::move(key);
    m.payload = json::serialize(o);
    c.emit(std::move(m));
    c.erase(std::string(it->first));
    return true;
  }

 private:
  struct Op {
    std::string op, field, as;
  };
  struct Cell {
    std::uint64_t n = 0;
    double v = 0;
  };
  static std::string encode(const std::vector<Cell>& cells) {
    std::string s;
    Writer w(s);
    w.varint(cells.size());
    for (auto& x : cells) {
      w.varint(x.n);
      w.fixed(std::bit_cast<std::uint64_t>(x.v));
    }
    return s;
  }
  std::vector<Cell> decode(const std::string& s) const {
    Reader r(s);
    std::vector<Cell> cells(r.varint());
    if (cells.size() != ops_.size()) throw std::runtime_error("the state was written with other aggregates: a changed connector needs a new name");
    for (auto& x : cells) {
      x.n = r.varint();
      x.v = std::bit_cast<double>(r.fixed<std::uint64_t>());
    }
    return cells;
  }
  std::int64_t size_, advance_;
  std::vector<Op> ops_;
};

json::value body(std::string_view payload) {
  boost::system::error_code ec;
  auto v = json::parse(payload, ec);
  return ec ? json::value(payload) : v;
}
Message joined(const std::string& key, json::value left, json::value right) {
  Message m;
  m.key = key;
  m.payload = json::serialize(json::object{{"key", key}, {"left", std::move(left)}, {"right", std::move(right)}});
  return m;
}

// Every pair of a left and a right message with the same key whose event times are at most
// within_ms apart. Settings: within_ms, type inner | left (left messages without a partner
// are sent when none can come any more, with "right": null).
class Join final : public Processor {
 public:
  explicit Join(const json::object& s) : within_(jsonu::num<std::int64_t>(s, "within_ms", -1)) {
    only(s, {"within_ms", "type"});
    if (within_ < 0 || within_ > 1'000'000'000'000) throw std::runtime_error("process:join needs within_ms");
    auto t = jsonu::str(s, "type", "inner");
    if (t != "inner" && t != "left") throw std::runtime_error("type must be inner or left");
    left_ = t == "left";
  }
  std::size_t inputs() const override { return 2; }
  // State: "m" side length(key) key time offset -> matched payload, and "t" time <the key of
  // that entry> to find what is too old.
  void on_message(const Message& m, std::size_t side, Context& c) override {
    auto t = m.timestamp_ms;
    if (c.watermark() != std::numeric_limits<std::int64_t>::min() && t + within_ < c.watermark()) return c.late();  // partners may be gone
    auto other = prefix(1 - side, m.key);
    std::vector<std::string> newly;
    bool matched = false;
    auto mine = body(m.payload);
    for (auto it = c.state().lower_bound(other + ordered(t - within_)); it != c.state().end() && it->first.starts_with(other); ++it) {
      if (from_ordered(std::string_view(it->first).substr(other.size())) > t + within_) break;
      auto theirs = body(std::string_view(it->second).substr(1));
      c.emit(side == 0 ? joined(m.key, mine, std::move(theirs)) : joined(m.key, std::move(theirs), mine));
      matched = true;
      if (it->second[0] == '0') newly.push_back(it->first);
    }
    if (left_ && side == 1)
      for (auto& k : newly) c.put(k, "1" + c.get(k)->substr(1));
    auto entry = prefix(side, m.key) + ordered(t) + ordered(static_cast<std::int64_t>(m.offset));
    c.put("t" + ordered(t) + entry, "");
    c.put(std::move(entry), (matched ? "1" : "0") + m.payload);
  }
  bool on_time(Context& c) override {
    auto it = c.state().lower_bound("t");
    if (it == c.state().end()) return false;
    auto t = from_ordered(std::string_view(it->first).substr(1));
    if (c.watermark() == std::numeric_limits<std::int64_t>::min() || t + within_ >= c.watermark()) return false;
    auto index = it->first, entry = index.substr(9);
    if (auto* v = c.get(entry); left_ && entry[1] == '0' && v && (*v)[0] == '0') {
      Reader r(std::string_view(entry).substr(2));
      c.emit(joined(r.str(), body(std::string_view(*v).substr(1)), nullptr));
    }
    c.erase(entry);
    c.erase(index);
    return true;
  }

 private:
  static std::string prefix(std::size_t side, const std::string& key) {
    std::string s = side ? "m1" : "m0";
    Writer(s).str(key);
    return s;
  }
  std::int64_t within_;
  bool left_ = false;
};

// Adds to every message of the first input the newest message with its key of the second,
// which is kept like a table (an empty payload deletes). Settings: type left | inner.
class Lookup final : public Processor {
 public:
  explicit Lookup(const json::object& s) {
    only(s, {"type"});
    auto t = jsonu::str(s, "type", "left");
    if (t != "inner" && t != "left") throw std::runtime_error("type must be left or inner");
    left_ = t == "left";
  }
  std::size_t inputs() const override { return 2; }
  void on_message(const Message& m, std::size_t side, Context& c) override {
    if (side == 1) {
      if (m.payload.empty()) c.erase(m.key);
      else c.put(m.key, m.payload);
      return;
    }
    auto* v = c.get(m.key);
    if (v || left_) c.emit(joined(m.key, body(m.payload), v ? body(*v) : json::value(nullptr)));
  }

 private:
  bool left_ = true;
};

}  // namespace

void register_builtin_stateful_processors() {
  auto& k = ProcessorKinds::instance();
  k.add("window", [](const json::object& s) { return std::make_unique<Window>(s); });
  k.add("join", [](const json::object& s) { return std::make_unique<Join>(s); });
  k.add("lookup", [](const json::object& s) { return std::make_unique<Lookup>(s); });
}

}  // namespace rstratix::connect
