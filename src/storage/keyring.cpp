#include "rstratix/storage/keyring.hpp"

#include <fcntl.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <format>
#include <fstream>
#include <stdexcept>

#include "rstratix/common/durable_file.hpp"

namespace rstratix::storage {

std::string key_name(const unsigned char* id) {
  std::string s;
  for (int i = 0; i < 8; ++i) s += std::format("{:02x}", id[i]);
  return s;
}
std::string MasterKey::name() const { return key_name(id.data()); }
MasterKey::~MasterKey() { OPENSSL_cleanse(secret.data(), secret.size()); }

Keyring::Keys Keyring::parse(std::string_view text, const std::string& where) {
  Keys out;
  for (int line = 1; !text.empty(); ++line) {
    auto end = std::min(text.find('\n'), text.size());
    auto l = text.substr(0, end);
    text.remove_prefix(std::min(end + 1, text.size()));
    l = l.substr(0, l.find('#'));
    while (!l.empty() && std::isspace(static_cast<unsigned char>(l.front()))) l.remove_prefix(1);
    while (!l.empty() && std::isspace(static_cast<unsigned char>(l.back()))) l.remove_suffix(1);
    if (l.empty()) continue;
    // The line itself is never shown: it is most likely a key.
    if (l.size() != 64 || !std::ranges::all_of(l, [](unsigned char c) { return std::isxdigit(c); }))
      throw std::runtime_error(std::format("{} line {}: a key has 64 hexadecimal digits (openssl rand -hex 32)", where, line));
    auto k = std::make_shared<MasterKey>();
    auto digit = [](char c) { return static_cast<unsigned>(c <= '9' ? c - '0' : (c | 0x20) - 'a' + 10); };
    for (std::size_t i = 0; i < 32; ++i) k->secret[i] = static_cast<unsigned char>(digit(l[2 * i]) << 4 | digit(l[2 * i + 1]));
    static constexpr std::string_view kInfo = "rstratix master key id";
    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned n = 0;
    if (!HMAC(EVP_sha256(), k->secret.data(), 32, reinterpret_cast<const unsigned char*>(kInfo.data()), kInfo.size(), md, &n)) throw std::runtime_error("HMAC failed");
    std::memcpy(k->id.data(), md, k->id.size());
    if (std::ranges::any_of(out, [&](auto& x) { return x->id == k->id; })) throw std::runtime_error(std::format("{} line {}: this key is there twice", where, line));
    out.push_back(std::move(k));
  }
  if (out.empty()) throw std::runtime_error(where + " holds no key: write one with `rstratix encryption new-key FILE`");
  return out;
}

Keyring::Keys Keyring::read(const std::string& file) {
  int fd = ::open(file.c_str(), O_RDONLY | O_CLOEXEC);
  auto fail = [&](const std::string& why) {
    if (fd >= 0) ::close(fd);
    throw std::runtime_error("encryption_key_file " + file + ": " + why);
  };
  if (fd < 0) fail(std::strerror(errno));
  struct stat st {};
  if (::fstat(fd, &st) != 0) fail(std::strerror(errno));
  if (!S_ISREG(st.st_mode)) fail("not a file");
  if (st.st_mode & 077) fail(std::format("its permissions ({:03o}) let other users read it: chmod 600", st.st_mode & 0777));
  if (st.st_size > 1 << 20) fail("too large for a key file");
  std::string text(static_cast<std::size_t>(st.st_size), '\0');
  std::size_t got = 0;
  while (got < text.size()) {
    auto n = ::read(fd, text.data() + got, text.size() - got);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) fail(std::strerror(errno));
    if (n == 0) break;
    got += static_cast<std::size_t>(n);
  }
  ::close(fd);
  text.resize(got);
  struct Wipe {
    std::string& s;
    ~Wipe() { OPENSSL_cleanse(s.data(), s.size()); }
  } wipe{text};
  return parse(text, "encryption_key_file " + file);
}

std::shared_ptr<Keyring> Keyring::open(const std::string& file) {
  if (file.empty()) return nullptr;
  static std::mutex mu;
  static std::map<std::string, std::weak_ptr<Keyring>> open;
  std::error_code ec;
  auto path = std::filesystem::weakly_canonical(file, ec).string();
  if (ec || path.empty()) path = file;
  std::lock_guard lk(mu);
  if (auto k = open[path].lock()) return k;
  auto k = std::make_shared<Keyring>();
  k->file_ = file;
  k->reload();
  open[path] = k;
  return k;
}

std::shared_ptr<Keyring> Keyring::of(const std::vector<std::string>& hex) {
  std::string text;
  for (auto& h : hex) text += h + "\n";
  auto k = std::make_shared<Keyring>();
  k->keys_ = parse(text, "keys");
  for (auto& x : k->keys_) k->all_[x->name()] = x;
  return k;
}

void Keyring::reload() {
  auto next = read(file_);
  std::lock_guard lk(mu_);
  keys_ = std::move(next);
  for (auto& k : keys_) all_.try_emplace(k->name(), k);
}

std::shared_ptr<const MasterKey> Keyring::current() const {
  std::lock_guard lk(mu_);
  return keys_.front();
}
std::shared_ptr<const MasterKey> Keyring::find(const unsigned char* id) const {
  std::lock_guard lk(mu_);
  auto it = all_.find(key_name(id));
  return it == all_.end() ? nullptr : it->second;
}
bool Keyring::has(const std::string& name) const {
  std::lock_guard lk(mu_);
  return all_.contains(name);
}
std::vector<std::string> Keyring::names() const {
  std::lock_guard lk(mu_);
  std::vector<std::string> v;
  for (auto& k : keys_) v.push_back(k->name());
  return v;
}
std::vector<std::string> Keyring::names_in(const std::string& file) {
  std::vector<std::string> v;
  for (auto& k : read(file)) v.push_back(k->name());
  return v;
}

std::string Keyring::new_key() {
  unsigned char b[32];
  if (RAND_priv_bytes(b, sizeof b) != 1) throw std::runtime_error("no random numbers for a key");
  std::string s;
  for (auto c : b) s += std::format("{:02x}", c);
  OPENSSL_cleanse(b, sizeof b);
  return s;
}

std::string Keyring::add_key(const std::string& file) {
  struct stat st {};
  bool there = ::lstat(file.c_str(), &st) == 0;
  if (!there && errno != ENOENT) throw std::runtime_error(file + ": " + std::strerror(errno));
  std::string old;
  if (there) {
    if (!S_ISREG(st.st_mode)) throw std::runtime_error(file + " is not a file");
    read(file);  // refuses what is not a key file
    std::ifstream in(file, std::ios::binary);
    old.assign(std::istreambuf_iterator<char>(in), {});
    if (!in || old.size() != static_cast<std::size_t>(st.st_size)) throw std::runtime_error("cannot read " + file);
  }
  auto key = new_key();
  auto text = key + "\n" + old;
  auto name = parse(text, file).front()->name();
  write_durable(file, text, 0600);
  if (there && (st.st_uid != ::geteuid() || st.st_gid != ::getegid()) && ::chown(file.c_str(), st.st_uid, st.st_gid) != 0)
    throw std::runtime_error("the new key is in " + file + ", but the file now belongs to another user: " + std::strerror(errno));
  OPENSSL_cleanse(text.data(), text.size());
  OPENSSL_cleanse(old.data(), old.size());
  OPENSSL_cleanse(key.data(), key.size());
  return name;
}

}  // namespace rstratix::storage
