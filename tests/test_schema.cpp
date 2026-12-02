// Schema registry: JSON Schema validation, compatibility rules, versions, broker and client enforcement.
#include "fixture.hpp"
#include "rstratix/broker/schema.hpp"

using namespace rstratix;
namespace json = boost::json;

namespace {
std::shared_ptr<const JsonSchema> S(const char* text) { return REQUIRE_OK(JsonSchema::compile(json::parse(text))); }
bool ok(const JsonSchema& s, const char* v, std::string* why = nullptr) { return s.validate(json::parse(v), why); }
bool compatible(const char* reader, const char* writer) { return JsonSchema::incompatible(*S(reader), *S(writer)).empty(); }

const char* kOrderV1 = R"({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}},"required":["id"],"additionalProperties":false})";
const char* kOrderV2 = R"({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"},"email":{"type":"string"}},"required":["id"],"additionalProperties":false})";
const char* kOrderV3 = R"({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"},"email":{"type":"string"}},"required":["id","email"],"additionalProperties":false})";
}  // namespace

TEST("schema/json validation: types, required, nesting, arrays, enums, patterns, refs, combinators") {
  auto s = S(R"({
    "$defs": {"item": {"type":"object","properties":{"sku":{"type":"string","pattern":"^[A-Z]{3}-[0-9]+$"},
                                                        "qty":{"type":"integer","minimum":1},
                                                        "children":{"type":"array","items":{"$ref":"#/$defs/item"}}},
                       "required":["sku","qty"],"additionalProperties":false}},
    "type":"object",
    "properties": {"id":{"type":"integer"}, "status":{"enum":["new","paid","shipped"]},
                   "items":{"type":"array","items":{"$ref":"#/$defs/item"},"minItems":1,"uniqueItems":true},
                   "amount":{"type":"number","exclusiveMinimum":0,"multipleOf":0.01},
                   "contact":{"oneOf":[{"type":"string","maxLength":20},{"type":"null"}]}},
    "required":["id","items"]})");
  CHECK(ok(*s, R"({"id":1,"status":"paid","amount":12.5,"contact":null,
                   "items":[{"sku":"ABC-1","qty":2,"children":[{"sku":"XYZ-9","qty":1}]}]})"));
  std::string why;
  CHECK(!ok(*s, R"({"id":1,"items":[{"sku":"abc-1","qty":2}]})", &why));
  CHECK_EQ(why, "$.items[0].sku: does not match pattern ^[A-Z]{3}-[0-9]+$");
  why.clear();
  CHECK(!ok(*s, R"({"id":1,"items":[{"sku":"ABC-1","qty":1,"children":[{"sku":"ABC-2","qty":0}]}]})", &why));
  CHECK_EQ(why, "$.items[0].children[0].qty: must be >= 1");  // recursion through $ref
  why.clear();
  CHECK(!ok(*s, R"({"items":[{"sku":"ABC-1","qty":1}]})", &why));
  CHECK_EQ(why, "$: missing required property \"id\"");
  CHECK(!ok(*s, R"({"id":1.5,"items":[{"sku":"ABC-1","qty":1}]})"));      // integer
  CHECK(ok(*s, R"({"id":2.0,"items":[{"sku":"ABC-1","qty":1}]})"));       // integral number is an integer
  CHECK(!ok(*s, R"({"id":1,"status":"lost","items":[{"sku":"ABC-1","qty":1}]})"));
  CHECK(!ok(*s, R"({"id":1,"amount":0,"items":[{"sku":"ABC-1","qty":1}]})"));
  CHECK(!ok(*s, R"({"id":1,"amount":1.234,"items":[{"sku":"ABC-1","qty":1}]})"));
  CHECK(!ok(*s, R"({"id":1,"items":[]})"));
  CHECK(!ok(*s, R"({"id":1,"items":[{"sku":"ABC-1","qty":1},{"sku":"ABC-1","qty":1}]})"));  // uniqueItems
  CHECK(!ok(*s, R"({"id":1,"contact":5,"items":[{"sku":"ABC-1","qty":1}]})"));               // oneOf
  CHECK(!ok(*s, R"({"id":1,"items":[{"sku":"ABC-1","qty":1,"extra":true}]})"));              // closed object
  // invalid schemas are refused when compiled
  CHECK(!JsonSchema::compile(json::parse(R"({"type":"strng"})")));
  CHECK(!JsonSchema::compile(json::parse(R"({"$ref":"#/$defs/missing"})")));
  CHECK(!JsonSchema::compile(json::parse(R"({"pattern":"("})")));
}

TEST("schema/compatibility rules: added fields, required fields, widening, enums, open objects") {
  CHECK(compatible(kOrderV2, kOrderV1));    // backward: new optional field in a closed object
  CHECK(!compatible(kOrderV1, kOrderV2));   // forward fails: the old reader forbids "email"
  CHECK(!compatible(kOrderV3, kOrderV2));   // backward fails: new reader requires "email"
  CHECK(compatible(R"({"type":"number"})", R"({"type":"integer"})"));   // widening
  CHECK(!compatible(R"({"type":"integer"})", R"({"type":"number"})"));  // narrowing
  CHECK(compatible(R"({"enum":["a","b","c"]})", R"({"enum":["a","b"]})"));
  CHECK(!compatible(R"({"enum":["a","b"]})", R"({"enum":["a","b","c"]})"));
  CHECK(!compatible(R"({"type":"string","maxLength":5})", R"({"type":"string","maxLength":10})"));
  CHECK(compatible(R"({"type":"string","maxLength":10})", R"({"type":"string","maxLength":5})"));
  // open content model: an open writer may send "age" with any value
  CHECK(!compatible(R"({"type":"object","properties":{"age":{"type":"integer"}}})", R"({"type":"object"})"));
  auto msgs = JsonSchema::incompatible(*S(kOrderV3), *S(kOrderV2));
  CHECK(!msgs.empty() && msgs[0].find("$.email") != std::string::npos);
}

TEST("schema/registry: versions, ids, idempotence, policies, transitive, deletion, retention, persistence") {
  rtest::TempDir d;
  auto file = (d.path / "schemas.json").string();
  std::uint64_t id1, id2;
  {
    SchemaRegistry r(file);
    auto v1 = REQUIRE_OK(r.register_schema("orders-value", kOrderV1));
    id1 = v1.id;
    CHECK_EQ(v1.version, 1u);
    CHECK_EQ(REQUIRE_OK(r.register_schema("orders-value", kOrderV1)).id, id1);  // same schema: same id
    auto v2 = REQUIRE_OK(r.register_schema("orders-value", kOrderV2));
    id2 = v2.id;
    CHECK_EQ(v2.version, 2u);
    auto bad = r.register_schema("orders-value", kOrderV3);  // BACKWARD (default) refuses
    CHECK(!bad && bad.error().code == Errc::conflict);
    CHECK(bad.error().message.find("email") != std::string::npos);
    CHECK(!REQUIRE_OK(r.check("orders-value", kOrderV3)).empty());
    // NONE lets an incompatible version in; BACKWARD_TRANSITIVE then checks against all
    REQUIRE_OK(r.set_compatibility("t", Compatibility::none));
    REQUIRE_OK(r.register_schema("t", R"({"type":"string"})"));
    REQUIRE_OK(r.register_schema("t", R"({"type":"integer"})"));
    REQUIRE_OK(r.set_compatibility("t", Compatibility::backward));
    REQUIRE_OK(r.register_schema("t", R"({"type":"number"})"));  // reads the latest (integer): accepted
    REQUIRE_OK(r.set_compatibility("t", Compatibility::backward_transitive));
    CHECK(!r.register_schema("t", R"({"type":"number","minimum":0})"));  // ... but not against "string"
    // deletion: soft keeps the id resolvable; permanent needs soft first
    CHECK(!r.remove("orders-value", 1, true));
    CHECK_EQ(REQUIRE_OK(r.remove("orders-value", 1, false)), 1u);
    CHECK(REQUIRE_OK(r.by_id(id1)).deleted);
    CHECK_EQ(REQUIRE_OK(r.get("orders-value", std::nullopt)).version, 2u);
    // retention keeps the newest versions live
    REQUIRE_OK(r.set_compatibility("r", Compatibility::none));
    REQUIRE_OK(r.set_max_versions("r", 2));
    for (auto t : {"string", "integer", "boolean"}) REQUIRE_OK(r.register_schema("r", std::string(R"({"type":")") + t + "\"}"));
    CHECK_EQ(r.versions("r").size(), 2u);
    CHECK_EQ(r.versions("r", true).size(), 3u);
  }
  SchemaRegistry r(file);  // everything survives a restart
  CHECK_EQ(REQUIRE_OK(r.by_id(id2)).version, 2u);
  CHECK(REQUIRE_OK(r.by_id(id1)).deleted);
  CHECK(r.compatibility("t") == Compatibility::backward_transitive);
  auto v = r.validate("orders-value", R"({"id":7,"email":"a@b.c"})", std::nullopt);
  CHECK(v && *v == id2);
  auto bad = r.validate("orders-value", R"({"id":"7"})", std::nullopt);
  CHECK(!bad && bad.error().message.find("$.id: expected integer") != std::string::npos);
  CHECK(!r.validate("orders-value", R"({"id":7})", id1));  // deleted version: refused for producers
}

TEST("schema/broker and client enforcement: streams, queues, transactions, client-side cache") {
  TestServer s;
  auto c = s.client();
  REQUIRE_OK(c->admin({{"op", "schema.register"}, {"subject", "orders-value"}, {"schema", json::parse(kOrderV1)}}));
  REQUIRE_OK(c->admin({{"op", "stream.create"}, {"config", {{"name", "orders"}, {"partitions", 1}, {"schema_subject", "orders-value"}}}}));
  REQUIRE_OK(c->admin({{"op", "queue.create"}, {"config", {{"name", "billing"}, {"schema_subject", "orders-value"}}}}));
  Message good, bad;
  good.payload = R"({"id":1,"name":"a"})";
  bad.payload = R"({"id":"x"})";
  REQUIRE_OK(c->publish_stream("orders", good));
  auto rejected = c->publish_stream("orders", bad);
  CHECK(!rejected.has_value());
  CHECK(rejected.error().message.find("$.id: expected integer") != std::string::npos);
  auto got = REQUIRE_OK(c->fetch("orders", 0, 0, 10, 1 << 20, 0));
  CHECK_EQ(got.size(), 1u);
  CHECK(got.size() == 1 && got[0].header("x-schema-id") != nullptr);  // stamped by the broker
  // queue batch: a result per message
  auto res = REQUIRE_OK(c->publish_queue_batch("billing", {good, bad, good}));
  CHECK(res[0].has_value() && !res[1].has_value() && res[2].has_value());
  // transaction: one invalid item refuses the whole transaction
  std::vector<client::Client::TxnItem> txn(2);
  txn[0].name = "orders";
  txn[0].msg = good;
  txn[1].queue = true;
  txn[1].name = "billing";
  txn[1].msg = bad;
  CHECK(!c->publish_txn(txn).has_value());
  CHECK_EQ(REQUIRE_OK(c->fetch("orders", 0, 0, 10, 1 << 20, 0)).size(), 1u);
  // client-side validation with a cached compiled schema; consumers resolve the id
  client::SchemaCache cache(*c);
  Message m = good;
  auto id = REQUIRE_OK(cache.validate("orders-value", m));
  CHECK_EQ(*m.header("x-schema-id"), std::to_string(id));
  Message wrong = bad;
  auto local = cache.validate("orders-value", wrong);
  CHECK(!local && local.error().message.find("$.id") != std::string::npos);
  REQUIRE_OK(cache.by_id(id));
  // a stamped id from another subject is refused
  REQUIRE_OK(c->admin({{"op", "schema.register"}, {"subject", "other"}, {"schema", json::parse(R"({"type":"object"})")}}));
  auto other = REQUIRE_OK(c->admin({{"op", "schema.get"}, {"subject", "other"}}));
  Message foreign = good;
  foreign.headers.emplace_back("x-schema-id", std::to_string(other.as_object().at("id").to_number<std::uint64_t>()));
  CHECK(!c->publish_stream("orders", foreign).has_value());
}
