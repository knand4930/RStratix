#pragma once
// Schema registry: JSON Schema validation and compatibility, subjects with versions.
//
// JSON Schema support (validation): type (incl. integer), enum, const, properties,
// required, additionalProperties (bool or schema), patternProperties is not supported,
// items (schema), prefixItems, minItems/maxItems, uniqueItems, minLength/maxLength,
// pattern (ECMAScript regex), minimum/maximum, exclusiveMinimum/exclusiveMaximum
// (numbers), multipleOf, minProperties/maxProperties, allOf/anyOf/oneOf/not, and local
// $ref ("#/$defs/..", "#/definitions/.."). Unknown keywords (format, title, ...) are
// annotations and ignored. A schema is compiled once; validation never re-parses it.
//
// Compatibility ("can a reader schema read everything a writer schema allows?") is a
// conservative structural check: it reports an incompatibility whenever it cannot prove
// compatibility. Open objects (additionalProperties not false) may contain any property,
// so adding a property with constraints to an open object is reported, as in other
// registries ("open content model").
#include <boost/json.hpp>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "rstratix/broker/errors.hpp"

namespace rstratix {

class JsonSchema {
 public:
  static Result<std::shared_ptr<const JsonSchema>> compile(const boost::json::value& schema);
  // Validates; on failure `error` names the path (e.g. "$.items[2].price: expected number").
  bool validate(const boost::json::value& v, std::string* error = nullptr) const;
  // Incompatibilities when `reader` reads data written under `writer` (empty = compatible).
  static std::vector<std::string> incompatible(const JsonSchema& reader, const JsonSchema& writer);

  struct Node;

 private:
  std::shared_ptr<Node> root_;
  std::vector<std::shared_ptr<Node>> keep_;  // every node ($defs, recursion)
};

enum class Compatibility { none, backward, backward_transitive, forward, forward_transitive, full, full_transitive };
const char* to_string(Compatibility c);
std::optional<Compatibility> compatibility_from(std::string_view s);

struct SchemaVersion {
  std::uint64_t id = 0;  // global, unique
  std::string subject;
  std::uint32_t version = 0;  // 1, 2, ... per subject
  std::string type = "JSON";
  std::string text;
  bool deleted = false;
  std::int64_t created_ms = 0;
  std::shared_ptr<const JsonSchema> compiled;
  boost::json::object to_json(bool with_schema = true) const;
};

class SchemaRegistry {
 public:
  // `file` holds the registry (rewritten atomically on every change; changes are rare).
  explicit SchemaRegistry(std::string file);  // no file: in memory only

  // Registers a schema under a subject. The same schema again returns the existing
  // version. Rejected when invalid or incompatible under the subject's policy.
  Result<SchemaVersion> register_schema(const std::string& subject, const std::string& text, const std::string& type = "JSON",
                                        std::int64_t at_ms = 0);
  Result<SchemaVersion> by_id(std::uint64_t id) const;  // deleted versions stay resolvable by id
  Result<SchemaVersion> get(const std::string& subject, std::optional<std::uint32_t> version) const;  // nullopt = latest live
  std::vector<SchemaVersion> versions(const std::string& subject, bool include_deleted = false) const;
  std::vector<std::string> subjects() const;
  boost::json::object definitions() const;  // everything, as in the file
  void replace(const boost::json::object& all);
  // Soft delete (still resolvable by id for consumers); permanent = forget entirely.
  Result<std::size_t> remove(const std::string& subject, std::optional<std::uint32_t> version, bool permanent);
  // Incompatibilities of `text` against the subject under its policy (empty = OK).
  Result<std::vector<std::string>> check(const std::string& subject, const std::string& text) const;
  Result<void> set_compatibility(const std::string& subject, Compatibility c);  // "" = global default
  Compatibility compatibility(const std::string& subject) const;
  Result<void> set_max_versions(const std::string& subject, std::uint32_t n);  // retention, 0 = keep all

  // Hot path: validates a message payload for a subject. A message naming a schema id
  // (header x-schema-id) is validated against that version of the subject; otherwise
  // against the latest version, whose id is returned so the caller can stamp it.
  Result<std::uint64_t> validate(const std::string& subject, std::string_view payload, std::optional<std::uint64_t> id) const;

 private:
  void load();
  Result<void> save() const;
  void read_locked(const boost::json::object& all);
  boost::json::object definitions_locked() const;
  std::vector<SchemaVersion*> live_locked(const std::string& subject);
  std::vector<std::string> check_locked(const std::string& subject, const JsonSchema& candidate) const;

  std::string file_;
  mutable std::mutex mu_;
  std::uint64_t next_id_ = 1;
  std::map<std::string, std::vector<SchemaVersion>> subjects_;
  std::map<std::uint64_t, std::pair<std::string, std::uint32_t>> ids_;  // id -> subject, version
  std::map<std::string, Compatibility> compat_;  // "" = default
  std::map<std::string, std::uint32_t> max_versions_;
};

// Validates a message for `subject` (empty = no validation): uses its x-schema-id header
// when present, else the latest version, whose id it then stamps into the header.
struct Message;
Result<void> validate_message(const SchemaRegistry* registry, const std::string& subject, Message& m);

}  // namespace rstratix
