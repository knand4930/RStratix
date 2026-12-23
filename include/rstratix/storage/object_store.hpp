#pragma once
// Old stream segments in an S3-compatible object store. A directory of the second storage
// tier that starts with s3:// names a bucket and a prefix in it: s3://bucket/prefix.
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>

#include "rstratix/broker/errors.hpp"
#include "rstratix/net/http_client.hpp"

namespace rstratix::storage {

struct ObjectStoreConfig {
  std::string endpoint;          // https://host[:port]; "" = Amazon S3 in `region`
  std::string region = "us-east-1";
  std::string credentials_file;  // aws_access_key_id = ..., aws_secret_access_key = ...; "" = AWS_* environment
  std::string ca_file;
  std::size_t cache_bytes = 256 << 20;
};

// Signs a request (AWS Signature Version 4): returns the headers to add. Exposed for tests.
struct S3Signature {
  std::string access_key, secret_key, session_token, region;
};
std::vector<std::pair<std::string, std::string>> s3_sign(const S3Signature& s, const std::string& method, const std::string& host, const std::string& path,
                                                         const std::string& query, const std::string& body, const std::string& amz_date);

// Thread-safe. Requests block the caller: never call from an event loop.
class ObjectStore {
 public:
  static ObjectStore& instance();
  static bool is(const std::filesystem::path& p) { return p.native().starts_with("s3:/"); }
  void configure(ObjectStoreConfig c);

  // All throw on failure. `read` gives [pos, pos + len) of the source.
  using Read = std::function<void(std::uint64_t pos, std::size_t len, std::string& out)>;
  void put(const std::filesystem::path& object, std::uint64_t size, const Read& read);  // as a whole or not at all
  void put(const std::filesystem::path& object, const std::string& body);
  std::optional<std::string> get(const std::filesystem::path& object);  // nullopt = there is none
  std::string get(const std::filesystem::path& object, std::uint64_t pos, std::size_t len);
  void remove(const std::filesystem::path& object);
  // Deleting is not urgent and must not hold up who asks for it: the thread that moves
  // segments does it with remove_due(). What fails stays due. Uploading an object of the
  // same name (by that thread) cancels it.
  void remove_later(const std::filesystem::path& object);
  void remove_due();
  // Appends [pos, pos + len) of an object of `size` bytes, which never changes, through the
  // cache in memory. Several readers of the same block wait for one request.
  void read(const std::filesystem::path& object, std::uint64_t size, std::uint64_t pos, std::size_t len, std::string& out);

  static constexpr std::size_t kBlock = 4 << 20, kPart = 16 << 20;

 private:
  struct Block {
    std::uint64_t load = 0;  // which request fills it
    bool loading = true;
    std::shared_ptr<const std::string> data;
    std::list<std::string>::iterator used;
  };
  net::HttpClientResponse request(const std::string& method, const std::filesystem::path& object, const std::string& query, std::string body,
                                  std::vector<std::pair<std::string, std::string>> headers = {});
  void forget(const std::filesystem::path& object);  // its cached blocks: a name can be used again
  std::shared_ptr<const std::string> block(const std::filesystem::path& object, std::uint64_t size, std::uint64_t index);

  std::mutex mu_;
  std::condition_variable cv_;
  ObjectStoreConfig cfg_;
  std::unordered_map<std::string, Block> blocks_;
  std::list<std::string> order_;  // most recently used first
  std::size_t held_ = 0;
  std::set<std::string> due_;
  std::uint64_t loads_ = 0;
  std::int64_t failed_at_ = 0;  // the store did not answer then
  std::string failure_;
};

}  // namespace rstratix::storage
