#pragma once
// The master keys of encryption at rest (setting encryption_key_file).
//
// The file has one key per line, 64 hexadecimal digits (32 bytes); '#' starts a comment. The
// first key encrypts new files, the others only read files written with them. A key is known by
// its id, which is computed from the key: a file on disk says which one it needs, and a wrong
// key is told apart from damaged data before anything is read.
#include <array>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace rstratix::storage {

struct MasterKey {
  std::array<unsigned char, 32> secret{};
  std::array<unsigned char, 8> id{};
  std::string name() const;  // the id in hexadecimal
  ~MasterKey();
};
std::string key_name(const unsigned char* id);  // 8 bytes

class Keyring {
 public:
  // The same object for the same file as long as somebody holds it: a reload reaches all.
  // nullptr for "". Throws when the file cannot be used, with a message for the operator.
  static std::shared_ptr<Keyring> open(const std::string& file);
  // For tests and tools: keys that are not in a file.
  static std::shared_ptr<Keyring> of(const std::vector<std::string>& hex);

  // Reads the file again. On an error (throws) nothing changes. Keys that are gone from it are
  // kept in memory: open files may still need them.
  void reload();

  std::shared_ptr<const MasterKey> current() const;
  std::shared_ptr<const MasterKey> find(const unsigned char* id) const;  // nullptr: not there
  bool has(const std::string& name) const;
  std::vector<std::string> names() const;  // those in the file, the current one first
  const std::string& file() const { return file_; }

  // The names of the keys in a file, without using them. Throws as open().
  static std::vector<std::string> names_in(const std::string& file);
  static std::string new_key();  // 64 random hexadecimal digits
  // Puts a new key before those in the file, or makes the file; returns the key's name.
  static std::string add_key(const std::string& file);

 private:
  using Keys = std::vector<std::shared_ptr<const MasterKey>>;
  static Keys read(const std::string& file);
  static Keys parse(std::string_view text, const std::string& where);
  std::string file_;
  mutable std::mutex mu_;
  Keys keys_;                                                  // as in the file
  std::map<std::string, std::shared_ptr<const MasterKey>> all_;  // by name, earlier ones too
};

// What a store needs to know to read and write its files.
struct Crypt {
  std::shared_ptr<Keyring> keys;  // nullptr: encrypted files cannot be read
  bool write = false;             // new files are encrypted
  std::shared_ptr<const MasterKey> key_for_new() const { return write && keys ? keys->current() : nullptr; }
};

}  // namespace rstratix::storage
