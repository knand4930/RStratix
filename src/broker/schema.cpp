#include "rstratix/broker/schema.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cmath>
#include <filesystem>
#include <format>
#include <fstream>
#include <regex>
#include <set>

#include "rstratix/common/clock.hpp"
#include "rstratix/common/durable_file.hpp"
#include "rstratix/common/json_util.hpp"
#include "rstratix/common/log.hpp"
#include "rstratix/common/message.hpp"

namespace rstratix {

namespace json = boost::json;

// ------------------------------------------------------------------ compiled schema
namespace {
enum : unsigned { T_NULL = 1, T_BOOL = 2, T_OBJECT = 4, T_ARRAY = 8, T_NUMBER = 16, T_INTEGER = 32, T_STRING = 64, T_ALL = 127 };
const char* type_name(unsigned t) {
  switch (t) {
    case T_NULL: return "null";
    case T_BOOL: return "boolean";
    case T_OBJECT: return "object";
    case T_ARRAY: return "array";
    case T_NUMBER: return "number";
    case T_INTEGER: return "integer";
    case T_STRING: return "string";
  }
  return "?";
}
unsigned type_bit(std::string_view s) {
  if (s == "null") return T_NULL;
  if (s == "boolean") return T_BOOL;
  if (s == "object") return T_OBJECT;
  if (s == "array") return T_ARRAY;
  if (s == "number") return T_NUMBER;
  if (s == "integer") return T_INTEGER;
  if (s == "string") return T_STRING;
  return 0;
}
bool is_integral(const json::value& v) {
  if (v.is_int64() || v.is_uint64()) return true;
  if (v.is_double()) {
    double d = v.as_double();
    return std::isfinite(d) && std::floor(d) == d;
  }
  return false;
}
double num(const json::value& v) { return v.is_double() ? v.as_double() : v.is_int64() ? static_cast<double>(v.as_int64()) : static_cast<double>(v.as_uint64()); }
std::size_t utf8_len(std::string_view s) {
  std::size_t n = 0;
  for (unsigned char c : s) n += (c & 0xC0) != 0x80;
  return n;
}
std::string key_path(const std::string& base, std::string_view k) { return base + "." + std::string(k); }
}  // namespace

struct JsonSchema::Node {
  bool always = false, never = false;
  unsigned types = 0;  // 0 = any type
  std::optional<std::vector<json::value>> enum_vals;
  std::optional<json::value> const_val;
  std::map<std::string, Node*, std::less<>> props;
  std::vector<std::string> required;
  bool additional_allowed = true;
  Node* additional = nullptr;
  Node* items = nullptr;
  std::vector<Node*> prefix;
  std::optional<std::uint64_t> min_items, max_items, min_len, max_len, min_props, max_props;
  bool unique = false;
  std::optional<double> minimum, maximum, xminimum, xmaximum, multiple;
  std::optional<std::regex> pattern;
  std::string pattern_src;
  std::vector<Node*> all, any, one;
  Node* not_ = nullptr;
  Node* ref = nullptr;
};

namespace {
struct Compiler {
  const json::value& root;
  std::vector<std::shared_ptr<JsonSchema::Node>>& keep;
  std::map<std::string, JsonSchema::Node*> refs;
  std::string error;

  JsonSchema::Node* make() {
    keep.push_back(std::make_shared<JsonSchema::Node>());
    return keep.back().get();
  }
  // Resolves "#/$defs/a/b" (JSON pointer into the root document).
  JsonSchema::Node* resolve(const std::string& ref) {
    if (auto it = refs.find(ref); it != refs.end()) return it->second;
    if (ref == "#") {
      auto* n = make();
      refs[ref] = n;
      fill(n, root, "#");
      return n;
    }
    if (!ref.starts_with("#/")) {
      error = "only local $ref (#/...) is supported: " + ref;
      return nullptr;
    }
    const json::value* cur = &root;
    std::size_t pos = 2;
    while (pos <= ref.size()) {
      auto e = ref.find('/', pos);
      auto tok = ref.substr(pos, e == std::string::npos ? std::string::npos : e - pos);
      for (std::size_t i; (i = tok.find("~1")) != std::string::npos;) tok.replace(i, 2, "/");
      for (std::size_t i; (i = tok.find("~0")) != std::string::npos;) tok.replace(i, 2, "~");
      if (!cur->is_object() || !cur->as_object().contains(tok)) {
        error = "unresolvable $ref " + ref;
        return nullptr;
      }
      cur = &cur->as_object().at(tok);
      if (e == std::string::npos) break;
      pos = e + 1;
    }
    auto* n = make();
    refs[ref] = n;  // before filling: recursive references resolve to the same node
    fill(n, *cur, ref);
    return n;
  }
  JsonSchema::Node* sub(const json::value& v, const std::string& where) {
    auto* n = make();
    fill(n, v, where);
    return n;
  }
  std::optional<std::uint64_t> count(const json::object& o, const char* k) {
    auto it = o.find(k);
    if (it == o.end()) return std::nullopt;
    if (!is_integral(it->value()) || num(it->value()) < 0) {
      error = std::string(k) + " must be a non-negative integer";
      return std::nullopt;
    }
    return static_cast<std::uint64_t>(num(it->value()));
  }
  std::optional<double> number(const json::object& o, const char* k) {
    auto it = o.find(k);
    if (it == o.end()) return std::nullopt;
    if (!it->value().is_number()) {
      error = std::string(k) + " must be a number";
      return std::nullopt;
    }
    return num(it->value());
  }
  void fill(JsonSchema::Node* n, const json::value& v, const std::string& where) {
    if (!error.empty()) return;
    if (v.is_bool()) {
      (v.as_bool() ? n->always : n->never) = true;
      return;
    }
    if (!v.is_object()) {
      error = "schema at " + where + " must be an object or a boolean";
      return;
    }
    auto& o = v.as_object();
    if (o.empty()) {
      n->always = true;
      return;
    }
    if (auto it = o.find("$ref"); it != o.end()) {
      if (!it->value().is_string()) {
        error = "$ref must be a string";
        return;
      }
      n->ref = resolve(std::string(it->value().as_string()));
    }
    if (auto it = o.find("type"); it != o.end()) {
      auto add = [&](const json::value& t) {
        auto b = t.is_string() ? type_bit(t.as_string()) : 0;
        if (!b) error = "unknown type at " + where;
        n->types |= b;
      };
      if (it->value().is_array())
        for (auto& t : it->value().as_array()) add(t);
      else add(it->value());
    }
    if (auto it = o.find("enum"); it != o.end()) {
      if (!it->value().is_array()) {
        error = "enum must be an array";
        return;
      }
      n->enum_vals = std::vector<json::value>(it->value().as_array().begin(), it->value().as_array().end());
    }
    if (auto it = o.find("const"); it != o.end()) n->const_val = it->value();
    if (auto it = o.find("properties"); it != o.end() && it->value().is_object())
      for (auto& kv : it->value().as_object()) n->props[std::string(kv.key())] = sub(kv.value(), key_path(where, kv.key()));
    if (auto it = o.find("required"); it != o.end() && it->value().is_array())
      for (auto& r : it->value().as_array())
        if (r.is_string()) n->required.emplace_back(r.as_string());
    if (auto it = o.find("additionalProperties"); it != o.end()) {
      if (it->value().is_bool()) n->additional_allowed = it->value().as_bool();
      else n->additional = sub(it->value(), where + ".additionalProperties");
    }
    if (auto it = o.find("items"); it != o.end()) {
      if (it->value().is_array()) {  // draft 4-2019 tuple form
        for (auto& x : it->value().as_array()) n->prefix.push_back(sub(x, where + "[]"));
      } else {
        n->items = sub(it->value(), where + "[]");
      }
    }
    if (auto it = o.find("prefixItems"); it != o.end() && it->value().is_array())
      for (auto& x : it->value().as_array()) n->prefix.push_back(sub(x, where + "[]"));
    n->min_items = count(o, "minItems");
    n->max_items = count(o, "maxItems");
    n->min_len = count(o, "minLength");
    n->max_len = count(o, "maxLength");
    n->min_props = count(o, "minProperties");
    n->max_props = count(o, "maxProperties");
    if (auto it = o.find("uniqueItems"); it != o.end() && it->value().is_bool()) n->unique = it->value().as_bool();
    n->minimum = number(o, "minimum");
    n->maximum = number(o, "maximum");
    n->xminimum = number(o, "exclusiveMinimum");
    n->xmaximum = number(o, "exclusiveMaximum");
    n->multiple = number(o, "multipleOf");
    if (n->multiple && *n->multiple <= 0) error = "multipleOf must be > 0";
    if (auto it = o.find("pattern"); it != o.end() && it->value().is_string()) {
      n->pattern_src = std::string(it->value().as_string());
      try {
        n->pattern = std::regex(n->pattern_src, std::regex::ECMAScript | std::regex::optimize);
      } catch (const std::regex_error&) {
        error = "invalid pattern at " + where + ": " + n->pattern_src;
      }
    }
    auto list = [&](const char* k, std::vector<JsonSchema::Node*>& out) {
      if (auto it = o.find(k); it != o.end()) {
        if (!it->value().is_array() || it->value().as_array().empty()) {
          error = std::string(k) + " must be a non-empty array";
          return;
        }
        for (auto& x : it->value().as_array()) out.push_back(sub(x, where + "." + k));
      }
    };
    list("allOf", n->all);
    list("anyOf", n->any);
    list("oneOf", n->one);
    if (auto it = o.find("not"); it != o.end()) n->not_ = sub(it->value(), where + ".not");
    if (o.contains("patternProperties") || o.contains("dependentSchemas") || o.contains("if") || o.contains("unevaluatedProperties"))
      error = "unsupported keyword at " + where + " (patternProperties, dependentSchemas, if/then/else and unevaluated* are not supported)";
  }
};

// Location in the document, built on the stack and turned into text only on failure.
struct Where {
  const Where* parent = nullptr;
  std::string_view key;
  std::size_t index = 0;
  bool is_index = false;
  std::string str() const {
    std::vector<const Where*> chain;
    for (auto* w = this; w; w = w->parent) chain.push_back(w);
    std::string out = "$";
    for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
      if (!(*it)->parent) continue;  // root
      if ((*it)->is_index) out += std::format("[{}]", (*it)->index);
      else out += "." + std::string((*it)->key);
    }
    return out;
  }
};

bool validate_node(const JsonSchema::Node* n, const json::value& v, const Where& path, std::string* err, int depth = 0) {
  auto fail = [&](std::string m) {
    if (err && err->empty()) *err = path.str() + ": " + m;
    return false;
  };
  if (depth > 256) return fail("schema recursion too deep");
  if (n->always) return true;
  if (n->never) return fail("no value is allowed here");
  if (n->ref && !validate_node(n->ref, v, path, err, depth + 1)) return false;
  if (n->types) {
    bool ok = (v.is_null() && (n->types & T_NULL)) || (v.is_bool() && (n->types & T_BOOL)) || (v.is_object() && (n->types & T_OBJECT)) ||
              (v.is_array() && (n->types & T_ARRAY)) || (v.is_string() && (n->types & T_STRING)) ||
              (v.is_number() && (n->types & T_NUMBER)) || (v.is_number() && (n->types & T_INTEGER) && is_integral(v));
    if (!ok) {
      std::string want;
      for (unsigned b = 1; b <= T_STRING; b <<= 1)
        if (n->types & b) want += (want.empty() ? "" : " or ") + std::string(type_name(b));
      return fail("expected " + want);
    }
  }
  if (n->enum_vals) {
    bool found = false;
    for (auto& e : *n->enum_vals) found = found || e == v || (e.is_number() && v.is_number() && num(e) == num(v));
    if (!found) return fail("value is not one of the allowed values");
  }
  if (n->const_val && !(*n->const_val == v || (n->const_val->is_number() && v.is_number() && num(*n->const_val) == num(v))))
    return fail("value differs from the required constant");
  if (v.is_number()) {
    double d = num(v);
    if (n->minimum && d < *n->minimum) return fail(std::format("must be >= {}", *n->minimum));
    if (n->maximum && d > *n->maximum) return fail(std::format("must be <= {}", *n->maximum));
    if (n->xminimum && d <= *n->xminimum) return fail(std::format("must be > {}", *n->xminimum));
    if (n->xmaximum && d >= *n->xmaximum) return fail(std::format("must be < {}", *n->xmaximum));
    if (n->multiple) {
      double q = d / *n->multiple;
      if (std::fabs(q - std::round(q)) > 1e-9) return fail(std::format("must be a multiple of {}", *n->multiple));
    }
  }
  if (v.is_string()) {
    auto s = std::string_view(v.as_string());
    auto len = utf8_len(s);
    if (n->min_len && len < *n->min_len) return fail(std::format("shorter than {} characters", *n->min_len));
    if (n->max_len && len > *n->max_len) return fail(std::format("longer than {} characters", *n->max_len));
    if (n->pattern && !std::regex_search(s.begin(), s.end(), *n->pattern)) return fail("does not match pattern " + n->pattern_src);
  }
  if (v.is_array()) {
    auto& a = v.as_array();
    if (n->min_items && a.size() < *n->min_items) return fail(std::format("fewer than {} items", *n->min_items));
    if (n->max_items && a.size() > *n->max_items) return fail(std::format("more than {} items", *n->max_items));
    for (std::size_t i = 0; i < a.size(); ++i) {
      const JsonSchema::Node* s = i < n->prefix.size() ? n->prefix[i] : n->items;
      if (s && !validate_node(s, a[i], Where{&path, {}, i, true}, err, depth + 1)) return false;
    }
    if (n->unique)
      for (std::size_t i = 0; i < a.size(); ++i)
        for (std::size_t j = i + 1; j < a.size(); ++j)
          if (a[i] == a[j]) return fail(std::format("items {} and {} are equal (uniqueItems)", i, j));
  }
  if (v.is_object()) {
    auto& o = v.as_object();
    if (n->min_props && o.size() < *n->min_props) return fail(std::format("fewer than {} properties", *n->min_props));
    if (n->max_props && o.size() > *n->max_props) return fail(std::format("more than {} properties", *n->max_props));
    for (auto& r : n->required)
      if (!o.contains(r)) return fail("missing required property \"" + r + "\"");
    for (auto& kv : o) {
      auto k = std::string_view(kv.key());
      if (auto it = n->props.find(k); it != n->props.end()) {
        if (!validate_node(it->second, kv.value(), Where{&path, k}, err, depth + 1)) return false;
      } else if (!n->additional_allowed) {
        return fail("property \"" + std::string(k) + "\" is not allowed");
      } else if (n->additional && !validate_node(n->additional, kv.value(), Where{&path, k}, err, depth + 1)) {
        return false;
      }
    }
  }
  for (auto* s : n->all)
    if (!validate_node(s, v, path, err, depth + 1)) return false;
  if (!n->any.empty()) {
    bool ok = false;
    for (auto* s : n->any) ok = ok || validate_node(s, v, path, nullptr, depth + 1);
    if (!ok) return fail("matches none of anyOf");
  }
  if (!n->one.empty()) {
    int c = 0;
    for (auto* s : n->one) c += validate_node(s, v, path, nullptr, depth + 1);
    if (c != 1) return fail(std::format("matches {} of oneOf (exactly one required)", c));
  }
  if (n->not_ && validate_node(n->not_, v, path, nullptr, depth + 1)) return fail("matches a forbidden schema (not)");
  return true;
}

const JsonSchema::Node* deref(const JsonSchema::Node* n) {
  for (int i = 0; n && n->ref && i < 64; ++i) {
    bool only_ref = n->types == 0 && n->props.empty() && !n->enum_vals && !n->const_val && n->all.empty() && n->any.empty() && n->one.empty() &&
                    !n->items && n->prefix.empty() && !n->minimum && !n->maximum && !n->pattern && n->required.empty() && !n->not_;
    if (!only_ref) break;
    n = n->ref;
  }
  return n;
}

// Can `r` (reader) read every value `w` (writer) allows? Appends reasons when it cannot prove it.
struct Compat {
  std::vector<std::string>& out;
  std::set<std::pair<const void*, const void*>> seen;
  void check(const JsonSchema::Node* r, const JsonSchema::Node* w, const std::string& path) {
    r = deref(r);
    w = deref(w);
    if (!r || !w || r->always || w->never) return;
    if (!seen.emplace(r, w).second) return;  // recursion: assume consistent
    if (r->never) return add(path, "the reader accepts no value");
    if (w->always) return add(path, "the writer allows any value, the reader constrains it");
    if (r->ref) check(r->ref, w, path);
    if (w->ref && !r->ref) {  // writer constraints come partly from its reference
      std::vector<std::string> tmp;
      Compat c2{tmp, seen};
      c2.check(r, w->ref, path);
      if (tmp.empty()) return;
    }
    if (!w->any.empty() || !w->one.empty()) {  // every writer alternative must be readable
      for (auto* b : w->any.empty() ? w->one : w->any) check(r, b, path);
      return;
    }
    if (!r->any.empty() || !r->one.empty()) {
      bool ok = false;
      for (auto* b : r->any.empty() ? r->one : r->any) {
        std::vector<std::string> tmp;
        Compat c2{tmp, seen};
        c2.check(b, w, path);
        ok = ok || tmp.empty();
      }
      if (!ok) add(path, "no alternative (anyOf/oneOf) of the reader accepts the writer's values");
    }
    for (auto* b : r->all) check(b, w, path);
    if (r->not_) add(path, "the reader uses 'not', which cannot be verified");
    // types
    unsigned rt = r->types ? r->types : T_ALL, wt = w->types ? w->types : T_ALL;
    if (rt & T_NUMBER) rt |= T_INTEGER;
    for (unsigned b = 1; b <= T_STRING; b <<= 1)
      if ((wt & b) && !(rt & b)) add(path, std::string("the writer allows type ") + type_name(b) + ", the reader does not");
    // enum / const
    auto values_of = [](const JsonSchema::Node* n) -> std::optional<std::vector<json::value>> {
      if (n->const_val) return std::vector<json::value>{*n->const_val};
      return n->enum_vals;
    };
    if (auto rv = values_of(r)) {
      auto wv = values_of(w);
      if (!wv) add(path, "the reader restricts the allowed values, the writer does not");
      else
        for (auto& x : *wv)
          if (std::find(rv->begin(), rv->end(), x) == rv->end()) add(path, "the writer allows " + json::serialize(x) + ", the reader does not");
    }
    // numbers
    auto lower = [&](std::optional<double> rr, std::optional<double> ww, const char* what) {
      if (rr && (!ww || *ww < *rr)) add(path, std::string("the reader's ") + what + " is stricter than the writer's");
    };
    auto upper = [&](std::optional<double> rr, std::optional<double> ww, const char* what) {
      if (rr && (!ww || *ww > *rr)) add(path, std::string("the reader's ") + what + " is stricter than the writer's");
    };
    lower(r->minimum, w->minimum ? w->minimum : w->xminimum, "minimum");
    upper(r->maximum, w->maximum ? w->maximum : w->xmaximum, "maximum");
    lower(r->xminimum, w->xminimum, "exclusiveMinimum");
    upper(r->xmaximum, w->xmaximum, "exclusiveMaximum");
    if (r->multiple) {
      auto q = w->multiple ? *w->multiple / *r->multiple : 0.5;
      if (!w->multiple || std::fabs(q - std::round(q)) > 1e-9) add(path, "the reader's multipleOf is stricter than the writer's");
    }
    auto cnt_lo = [&](std::optional<std::uint64_t> rr, std::optional<std::uint64_t> ww, const char* what) {
      if (rr && (!ww || *ww < *rr)) add(path, std::string("the reader's ") + what + " is stricter than the writer's");
    };
    auto cnt_hi = [&](std::optional<std::uint64_t> rr, std::optional<std::uint64_t> ww, const char* what) {
      if (rr && (!ww || *ww > *rr)) add(path, std::string("the reader's ") + what + " is stricter than the writer's");
    };
    cnt_lo(r->min_len, w->min_len, "minLength");
    cnt_hi(r->max_len, w->max_len, "maxLength");
    cnt_lo(r->min_items, w->min_items, "minItems");
    cnt_hi(r->max_items, w->max_items, "maxItems");
    cnt_lo(r->min_props, w->min_props, "minProperties");
    cnt_hi(r->max_props, w->max_props, "maxProperties");
    if (r->pattern && r->pattern_src != w->pattern_src) add(path, "the reader's pattern differs from the writer's");
    if (r->unique && !w->unique) add(path, "the reader requires uniqueItems, the writer does not");
    // arrays
    if (r->items) {
      if (w->items) check(r->items, w->items, path + "[]");
      else if (!deref(r->items)->always && (wt & T_ARRAY)) add(path + "[]", "the writer allows any items, the reader constrains them");
    }
    for (std::size_t i = 0; i < r->prefix.size(); ++i) {
      if (i < w->prefix.size()) check(r->prefix[i], w->prefix[i], std::format("{}[{}]", path, i));
      else if (w->items) check(r->prefix[i], w->items, std::format("{}[{}]", path, i));
    }
    // objects
    if (!(wt & T_OBJECT)) return;
    for (auto& q : r->required)
      if (std::find(w->required.begin(), w->required.end(), q) == w->required.end())
        add(key_path(path, q), "the reader requires this property, the writer may omit it");
    for (auto& [p, wp] : w->props) {
      if (auto it = r->props.find(p); it != r->props.end()) check(it->second, wp, key_path(path, p));
      else if (!r->additional_allowed) add(key_path(path, p), "the writer may send this property, the reader forbids it");
      else if (r->additional) check(r->additional, wp, key_path(path, p));
    }
    for (auto& [p, rp] : r->props) {
      if (w->props.contains(p) || !w->additional_allowed) continue;
      if (w->additional) check(rp, w->additional, key_path(path, p));
      else if (!deref(rp)->always) add(key_path(path, p), "the writer's object is open (any property may appear with any value), the reader constrains this property");
    }
    if (w->additional_allowed && !r->additional_allowed) add(path, "the writer allows extra properties, the reader forbids them");
    else if (w->additional_allowed && r->additional) {
      if (w->additional) check(r->additional, w->additional, path + ".*");
      else if (!deref(r->additional)->always) add(path + ".*", "the writer allows any extra property, the reader constrains them");
    }
  }
  void add(const std::string& path, std::string why) {
    if (out.size() < 64) out.push_back(path + ": " + why);
  }
};
}  // namespace

Result<std::shared_ptr<const JsonSchema>> JsonSchema::compile(const json::value& schema) {
  auto s = std::make_shared<JsonSchema>();
  Compiler c{schema, s->keep_, {}, {}};
  auto* root = c.make();
  c.refs["#"] = root;
  c.fill(root, schema, "$");
  if (!c.error.empty()) return err(Errc::invalid_argument, "invalid JSON Schema: " + c.error);
  s->root_ = s->keep_.front();
  return std::shared_ptr<const JsonSchema>(std::move(s));
}

bool JsonSchema::validate(const json::value& v, std::string* error) const { return validate_node(root_.get(), v, Where{}, error); }

std::vector<std::string> JsonSchema::incompatible(const JsonSchema& reader, const JsonSchema& writer) {
  std::vector<std::string> out;
  Compat c{out, {}};
  c.check(reader.root_.get(), writer.root_.get(), "$");
  return out;
}

// ------------------------------------------------------------------ compatibility names
const char* to_string(Compatibility c) {
  switch (c) {
    case Compatibility::none: return "NONE";
    case Compatibility::backward: return "BACKWARD";
    case Compatibility::backward_transitive: return "BACKWARD_TRANSITIVE";
    case Compatibility::forward: return "FORWARD";
    case Compatibility::forward_transitive: return "FORWARD_TRANSITIVE";
    case Compatibility::full: return "FULL";
    case Compatibility::full_transitive: return "FULL_TRANSITIVE";
  }
  return "?";
}
std::optional<Compatibility> compatibility_from(std::string_view s) {
  for (auto c : {Compatibility::none, Compatibility::backward, Compatibility::backward_transitive, Compatibility::forward,
                 Compatibility::forward_transitive, Compatibility::full, Compatibility::full_transitive})
    if (s == to_string(c)) return c;
  return std::nullopt;
}

json::object SchemaVersion::to_json(bool with_schema) const {
  json::object o{{"id", id}, {"subject", subject}, {"version", version}, {"type", type}, {"deleted", deleted}, {"created_ms", created_ms}};
  if (with_schema) o["schema"] = text;
  return o;
}

// ------------------------------------------------------------------ registry
SchemaRegistry::SchemaRegistry(std::string file) : file_(std::move(file)) { load(); }

void SchemaRegistry::load() {
  std::ifstream in(file_);
  if (!in) return;
  std::string body((std::istreambuf_iterator<char>(in)), {});
  json::value v;
  try {
    v = json::parse(body);
  } catch (...) {
    return;
  }
  if (v.is_object()) read_locked(v.as_object());
}

void SchemaRegistry::replace(const json::object& all) {
  std::lock_guard lk(mu_);
  if (definitions_locked() == all) return;
  read_locked(all);
  (void)save();
}

void SchemaRegistry::read_locked(const json::object& o) {
  subjects_.clear(), ids_.clear(), compat_.clear(), max_versions_.clear();
  next_id_ = jsonu::num<std::uint64_t>(o, "next_id", 1);
  for (auto& kv : jsonu::obj(o, "compatibility"))
    if (kv.value().is_string())
      if (auto c = compatibility_from(kv.value().as_string())) compat_[std::string(kv.key())] = *c;
  for (auto& kv : jsonu::obj(o, "max_versions")) max_versions_[std::string(kv.key())] = kv.value().to_number<std::uint32_t>();
  for (auto& kv : jsonu::obj(o, "subjects")) {
    if (!kv.value().is_array()) continue;
    auto subject = std::string(kv.key());
    for (auto& x : kv.value().as_array()) {
      auto& e = x.as_object();
      SchemaVersion sv;
      sv.id = jsonu::num<std::uint64_t>(e, "id", 0);
      sv.subject = subject;
      sv.version = jsonu::num<std::uint32_t>(e, "version", 0);
      sv.type = jsonu::str(e, "type", "JSON");
      sv.text = jsonu::str(e, "schema");
      sv.deleted = jsonu::boolean(e, "deleted", false);
      sv.created_ms = jsonu::num<std::int64_t>(e, "created_ms", 0);
      try {
        if (auto c = JsonSchema::compile(json::parse(sv.text))) sv.compiled = *c;
      } catch (...) {
      }
      ids_[sv.id] = {subject, sv.version};
      next_id_ = std::max(next_id_, sv.id + 1);
      subjects_[subject].push_back(std::move(sv));
    }
  }
}

json::object SchemaRegistry::definitions() const {
  std::lock_guard lk(mu_);
  return definitions_locked();
}

json::object SchemaRegistry::definitions_locked() const {
  json::object subjects;
  for (auto& [s, vs] : subjects_) {
    json::array a;
    for (auto& v : vs) a.push_back(v.to_json(true));
    subjects[s] = std::move(a);
  }
  json::object compat, maxv;
  for (auto& [s, c] : compat_) compat[s] = to_string(c);
  for (auto& [s, n] : max_versions_) maxv[s] = n;
  return {{"next_id", next_id_}, {"compatibility", compat}, {"max_versions", maxv}, {"subjects", subjects}};
}

Result<void> SchemaRegistry::save() const {
  if (file_.empty()) return {};
  auto body = json::serialize(definitions_locked());
  std::filesystem::create_directories(std::filesystem::path(file_).parent_path());
  try {
    write_durable(file_, body);
  } catch (const std::exception& e) {
    log::error("{}", e.what());
    return err(Errc::internal, std::string("the change is active but was not saved and is lost at the next restart: ") + e.what());
  }
  return {};
}

std::vector<SchemaVersion*> SchemaRegistry::live_locked(const std::string& subject) {
  std::vector<SchemaVersion*> v;
  if (auto it = subjects_.find(subject); it != subjects_.end())
    for (auto& s : it->second)
      if (!s.deleted && s.compiled) v.push_back(&s);
  return v;
}

Compatibility SchemaRegistry::compatibility(const std::string& subject) const {
  std::lock_guard lk(mu_);
  if (auto it = compat_.find(subject); it != compat_.end()) return it->second;
  if (auto it = compat_.find(""); it != compat_.end()) return it->second;
  return Compatibility::backward;
}

std::vector<std::string> SchemaRegistry::check_locked(const std::string& subject, const JsonSchema& candidate) const {
  Compatibility c = Compatibility::backward;
  if (auto it = compat_.find(subject); it != compat_.end()) c = it->second;
  else if (auto it2 = compat_.find(""); it2 != compat_.end()) c = it2->second;
  if (c == Compatibility::none) return {};
  std::vector<const SchemaVersion*> prev;
  if (auto it = subjects_.find(subject); it != subjects_.end())
    for (auto& s : it->second)
      if (!s.deleted && s.compiled) prev.push_back(&s);
  if (prev.empty()) return {};
  bool transitive = c == Compatibility::backward_transitive || c == Compatibility::forward_transitive || c == Compatibility::full_transitive;
  if (!transitive) prev.erase(prev.begin(), prev.end() - 1);
  bool backward = c != Compatibility::forward && c != Compatibility::forward_transitive;
  bool forward = c != Compatibility::backward && c != Compatibility::backward_transitive;
  std::vector<std::string> out;
  for (auto* p : prev) {
    if (backward)
      for (auto& m : JsonSchema::incompatible(candidate, *p->compiled)) out.push_back(std::format("backward with version {}: {}", p->version, m));
    if (forward)
      for (auto& m : JsonSchema::incompatible(*p->compiled, candidate)) out.push_back(std::format("forward with version {}: {}", p->version, m));
  }
  return out;
}

Result<SchemaVersion> SchemaRegistry::register_schema(const std::string& subject, const std::string& text, const std::string& type,
                                                     std::int64_t at_ms) {
  if (subject.empty() || subject.size() > 255) return err(Errc::invalid_argument, "subject must be 1-255 characters");
  if (type != "JSON") return err(Errc::invalid_argument, "schema type " + type + " is not supported (JSON)");
  json::value parsed;
  try {
    parsed = json::parse(text);
  } catch (const std::exception& e) {
    return err(Errc::invalid_argument, std::string("schema is not valid JSON: ") + e.what());
  }
  auto compiled = JsonSchema::compile(parsed);
  if (!compiled) return std::unexpected(compiled.error());
  auto canonical = json::serialize(parsed);
  std::lock_guard lk(mu_);
  for (auto* s : live_locked(subject))
    if (s->text == canonical) return *s;  // already registered
  if (auto bad = check_locked(subject, **compiled); !bad.empty()) {
    std::string m = "schema is incompatible with subject " + subject + ":";
    for (std::size_t i = 0; i < bad.size() && i < 10; ++i) m += "\n  " + bad[i];
    return err(Errc::conflict, m);
  }
  SchemaVersion sv;
  sv.id = next_id_++;
  sv.subject = subject;
  std::uint32_t maxv = 0;
  for (auto& s : subjects_[subject]) maxv = std::max(maxv, s.version);
  sv.version = maxv + 1;
  sv.type = type;
  sv.text = canonical;
  sv.created_ms = at_ms ? at_ms : now_ms();
  sv.compiled = *compiled;
  ids_[sv.id] = {subject, sv.version};
  subjects_[subject].push_back(sv);
  if (auto it = max_versions_.find(subject); it != max_versions_.end() && it->second) {
    auto live = live_locked(subject);
    for (std::size_t i = 0; live.size() > it->second && i < live.size() - it->second; ++i) live[i]->deleted = true;
  }
  if (auto r = save(); !r) return std::unexpected(r.error());
  return sv;
}

Result<SchemaVersion> SchemaRegistry::by_id(std::uint64_t id) const {
  std::lock_guard lk(mu_);
  auto it = ids_.find(id);
  if (it == ids_.end()) return err(Errc::not_found, std::format("unknown schema id {}", id));
  for (auto& s : subjects_.at(it->second.first))
    if (s.version == it->second.second) return s;
  return err(Errc::not_found, std::format("unknown schema id {}", id));
}

Result<SchemaVersion> SchemaRegistry::get(const std::string& subject, std::optional<std::uint32_t> version) const {
  std::lock_guard lk(mu_);
  auto it = subjects_.find(subject);
  if (it == subjects_.end()) return err(Errc::not_found, "unknown subject " + subject);
  const SchemaVersion* best = nullptr;
  for (auto& s : it->second) {
    if (version ? s.version == *version : !s.deleted && (!best || s.version > best->version)) best = &s;
  }
  if (!best) return err(Errc::not_found, version ? std::format("subject {} has no version {}", subject, *version) : "subject " + subject + " has no live version");
  return *best;
}

std::vector<SchemaVersion> SchemaRegistry::versions(const std::string& subject, bool include_deleted) const {
  std::lock_guard lk(mu_);
  std::vector<SchemaVersion> v;
  if (auto it = subjects_.find(subject); it != subjects_.end())
    for (auto& s : it->second)
      if (include_deleted || !s.deleted) v.push_back(s);
  return v;
}

std::vector<std::string> SchemaRegistry::subjects() const {
  std::lock_guard lk(mu_);
  std::vector<std::string> v;
  for (auto& [s, vs] : subjects_)
    if (std::any_of(vs.begin(), vs.end(), [](auto& x) { return !x.deleted; })) v.push_back(s);
  return v;
}

Result<std::size_t> SchemaRegistry::remove(const std::string& subject, std::optional<std::uint32_t> version, bool permanent) {
  std::lock_guard lk(mu_);
  auto it = subjects_.find(subject);
  if (it == subjects_.end()) return err(Errc::not_found, "unknown subject " + subject);
  std::size_t n = 0;
  auto& vs = it->second;
  for (auto v = vs.begin(); v != vs.end();) {
    if (version && v->version != *version) {
      ++v;
      continue;
    }
    if (permanent) {
      if (!v->deleted) return err(Errc::invalid_argument, "soft-delete a version before deleting it permanently");
      ids_.erase(v->id);
      v = vs.erase(v);
      ++n;
      continue;
    }
    if (!v->deleted) v->deleted = true, ++n;
    ++v;
  }
  if (vs.empty()) subjects_.erase(it);
  if (version && !n) return err(Errc::not_found, std::format("subject {} has no version {} to delete", subject, *version));
  if (auto r = save(); !r) return std::unexpected(r.error());
  return n;
}

Result<std::vector<std::string>> SchemaRegistry::check(const std::string& subject, const std::string& text) const {
  json::value parsed;
  try {
    parsed = json::parse(text);
  } catch (const std::exception& e) {
    return err(Errc::invalid_argument, std::string("schema is not valid JSON: ") + e.what());
  }
  auto compiled = JsonSchema::compile(parsed);
  if (!compiled) return std::unexpected(compiled.error());
  std::lock_guard lk(mu_);
  return check_locked(subject, **compiled);
}

Result<void> SchemaRegistry::set_compatibility(const std::string& subject, Compatibility c) {
  std::lock_guard lk(mu_);
  compat_[subject] = c;
  return save();
}

Result<void> SchemaRegistry::set_max_versions(const std::string& subject, std::uint32_t n) {
  std::lock_guard lk(mu_);
  max_versions_[subject] = n;
  return save();
}

Result<std::uint64_t> SchemaRegistry::validate(const std::string& subject, std::string_view payload, std::optional<std::uint64_t> id) const {
  std::shared_ptr<const JsonSchema> schema;
  std::uint64_t use_id = 0;
  std::uint32_t version = 0;
  {
    std::lock_guard lk(mu_);
    auto it = subjects_.find(subject);
    if (it == subjects_.end()) return err(Errc::rejected, "schema validation: subject " + subject + " has no schema");
    const SchemaVersion* sv = nullptr;
    if (id) {
      for (auto& s : it->second)
        if (s.id == *id) sv = &s;
      if (!sv) return err(Errc::rejected, std::format("schema validation: schema id {} is not a version of subject {}", *id, subject));
      if (sv->deleted) return err(Errc::rejected, std::format("schema validation: schema id {} (subject {}) is deleted", *id, subject));
    } else {
      for (auto& s : it->second)
        if (!s.deleted && (!sv || s.version > sv->version)) sv = &s;
      if (!sv) return err(Errc::rejected, "schema validation: subject " + subject + " has no live version");
    }
    schema = sv->compiled;
    use_id = sv->id;
    version = sv->version;
  }
  if (!schema) return err(Errc::internal, "schema validation: schema not compiled");
  json::value v;
  boost::system::error_code ec;
  v = json::parse(payload, ec);
  if (ec) return err(Errc::rejected, std::format("schema validation failed (subject {}, version {}, id {}): payload is not valid JSON", subject, version, use_id));
  std::string why;
  if (!schema->validate(v, &why))
    return err(Errc::rejected, std::format("schema validation failed (subject {}, version {}, id {}): {}", subject, version, use_id, why));
  return use_id;
}

Result<void> validate_message(const SchemaRegistry* registry, const std::string& subject, Message& m) {
  if (subject.empty()) return {};
  if (!registry) return err(Errc::unavailable, "schema validation: no schema registry");
  std::optional<std::uint64_t> id;
  if (auto* h = m.header("x-schema-id")) {
    try {
      id = std::stoull(*h);
    } catch (...) {
      return err(Errc::rejected, "schema validation: x-schema-id is not a number");
    }
  }
  auto r = registry->validate(subject, m.payload, id);
  if (!r) return std::unexpected(r.error());
  if (!id) m.headers.emplace_back("x-schema-id", std::to_string(*r));
  return {};
}

}  // namespace rstratix
