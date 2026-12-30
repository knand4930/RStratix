#include "rstratix/storage/coded_file.hpp"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <algorithm>
#include <cstring>
#include <format>
#include <mutex>

#include "rstratix/common/crc32c.hpp"
#include "rstratix/common/lz4.hpp"

namespace rstratix::storage {

namespace {
constexpr std::uint32_t kMagic = 0xF1585352;  // "RSX\xF1"
constexpr std::uint8_t kVersion = 1, kAesGcm = 1;
constexpr std::size_t kCodecAt = 6, kIdAt = 8, kKeyIdAt = 24, kNonceAt = 32, kWrappedAt = 44, kWrapTagAt = 76, kReservedAt = 92, kCrcAt = 124;
// word of a frame: bit 31 always, bit 28 an epoch, bits 24..27 the codec, bits 0..23 the stored length
constexpr std::uint32_t kFrameBit = 1u << 31, kEpochBit = 1u << 28, kStoredMask = (1u << 24) - 1, kCodecMask = 15u << 24;
constexpr std::size_t kEpochBody = 40, kSalt = 32;
constexpr std::uint64_t kMarkEvery = 16 << 10;  // physical bytes: what a read decodes in vain, at most, and a frame

using Key = std::array<unsigned char, 32>;

const unsigned char* uc(const char* p) { return reinterpret_cast<const unsigned char*>(p); }
unsigned char* uc(char* p) { return reinterpret_cast<unsigned char*>(p); }
[[noreturn]] void crypto_failed(const char* what) { throw std::runtime_error(std::string("encryption: ") + what + " failed"); }

// HKDF-SHA256 (RFC 5869) for one block of output.
Key derive(const unsigned char* secret, std::size_t n, std::string_view salt, std::string_view info) {
  unsigned char prk[32], text[64];
  unsigned len = 0;
  Key out;
  if (info.size() >= sizeof text) crypto_failed("key derivation");
  std::memcpy(text, info.data(), info.size());
  text[info.size()] = 1;
  if (!HMAC(EVP_sha256(), salt.data(), static_cast<int>(salt.size()), secret, n, prk, &len) || !HMAC(EVP_sha256(), prk, 32, text, info.size() + 1, out.data(), &len))
    crypto_failed("key derivation");
  OPENSSL_cleanse(prk, sizeof prk);
  return out;
}

const EVP_CIPHER* aes() {
  static const EVP_CIPHER* c = [] {
    auto* x = EVP_CIPHER_fetch(nullptr, "AES-256-GCM", nullptr);
    return x ? x : EVP_aes_256_gcm();
  }();
  return c;
}

// AES-256-GCM with one key. The schedule of the key is kept: only the nonce changes per frame.
class Aead {
 public:
  explicit Aead(const Key& k) : key_(k) {}
  ~Aead() {
    for (auto& pool : idle_)
      for (auto* c : pool) EVP_CIPHER_CTX_free(c);
    OPENSSL_cleanse(key_.data(), key_.size());
  }
  Aead(const Aead&) = delete;
  Aead& operator=(const Aead&) = delete;

  void seal(const unsigned char* nonce, std::string_view aad, std::span<const iovec> body, char* to, char* tag) {
    Ctx c(*this, 1);
    int n = 0;
    if (EVP_EncryptInit_ex2(c.p, nullptr, nullptr, nonce, nullptr) != 1 || EVP_EncryptUpdate(c.p, nullptr, &n, uc(aad.data()), static_cast<int>(aad.size())) != 1) crypto_failed("AES-GCM");
    for (auto& v : body) {
      if (!v.iov_len) continue;
      if (EVP_EncryptUpdate(c.p, uc(to), &n, static_cast<const unsigned char*>(v.iov_base), static_cast<int>(v.iov_len)) != 1) crypto_failed("AES-GCM");
      to += n;
    }
    unsigned char none[16];
    if (EVP_EncryptFinal_ex(c.p, none, &n) != 1 || EVP_CIPHER_CTX_ctrl(c.p, EVP_CTRL_AEAD_GET_TAG, 16, tag) != 1) crypto_failed("AES-GCM");
  }
  bool open(const unsigned char* nonce, std::string_view aad, std::string_view body, const char* tag, char* to) {
    Ctx c(*this, 0);
    int n = 0;
    unsigned char none[16];
    if (EVP_DecryptInit_ex2(c.p, nullptr, nullptr, nonce, nullptr) != 1 || EVP_DecryptUpdate(c.p, nullptr, &n, uc(aad.data()), static_cast<int>(aad.size())) != 1) crypto_failed("AES-GCM");
    if (!body.empty() && EVP_DecryptUpdate(c.p, uc(to), &n, uc(body.data()), static_cast<int>(body.size())) != 1) return false;
    if (EVP_CIPHER_CTX_ctrl(c.p, EVP_CTRL_AEAD_SET_TAG, 16, const_cast<char*>(tag)) != 1) crypto_failed("AES-GCM");
    return EVP_DecryptFinal_ex(c.p, none, &n) == 1;
  }

 private:
  struct Ctx {  // one that nobody else uses: readers run at the same time
    Aead& a;
    int enc;
    EVP_CIPHER_CTX* p = nullptr;
    Ctx(Aead& a_, int enc_) : a(a_), enc(enc_) {
      {
        std::lock_guard lk(a.mu_);
        if (auto& pool = a.idle_[enc]; !pool.empty()) p = pool.back(), pool.pop_back();
      }
      if (p) return;
      p = EVP_CIPHER_CTX_new();
      if (!p || EVP_CipherInit_ex2(p, aes(), a.key_.data(), nullptr, enc, nullptr) != 1) {
        EVP_CIPHER_CTX_free(p);
        crypto_failed("AES-GCM");
      }
    }
    ~Ctx() {
      std::lock_guard lk(a.mu_);
      a.idle_[enc].push_back(p);
    }
  };
  Key key_;
  std::mutex mu_;
  std::vector<EVP_CIPHER_CTX*> idle_[2];
};

void nonce_of(std::uint64_t counter, unsigned char (&nonce)[12]) {
  std::string s;
  Writer(s).fixed(counter);
  std::memset(nonce, 0, 4);
  std::memcpy(nonce + 4, s.data(), 8);
}
template <class T>
void put(std::string& b, T v) {
  Writer(b).fixed(v);
}
}  // namespace

KeyMissing::KeyMissing(const std::string& file, const std::string& key_, bool have_keys)
    : std::runtime_error(std::format("{} is encrypted with the key {}, {}. Nothing was changed.", file, key_,
                                     have_keys ? "which is not in encryption_key_file: add it there, below the current one"
                                               : "and encryption_key_file is not set: set it to a file that holds this key")),
      key(key_) {}

struct CodedFile::Epoch {
  std::uint64_t physical, logical;  // where it begins
  std::string salt;
  std::unique_ptr<Aead> aead;  // nullptr: cipher none
  std::uint64_t counter = 1;   // of the next frame, when this process writes with it
};
struct CodedFile::Frame {
  std::uint32_t word = 0, stored = 0, plain = 0;
  std::uint64_t counter = 0;
  bool epoch = false;
  Codec codec = Codec::none;
};

std::optional<Codec> codec_of(std::string_view name) {
  if (name == "off") return Codec::none;
  if (name == "lz4") return Codec::lz4;
  return std::nullopt;
}

CodedFile::~CodedFile() { OPENSSL_cleanse(key_.data(), key_.size()); }

bool CodedFile::is_coded(std::string_view head, const std::string& name) {
  if (head.size() < 4) return false;
  bool magic = Reader(head).fixed<std::uint32_t>() == kMagic;
  if (head.size() < kHeader) return magic;
  std::string whole(head.substr(0, kCrcAt));
  whole.replace(0, 4, std::string("RSX\xF1", 4));
  bool good = Reader(head.substr(kCrcAt)).fixed<std::uint32_t>() == crc32c(whole) && head.substr(kReservedAt, kCrcAt - kReservedAt).find_first_not_of('\0') == head.npos;
  if (magic != good) throw Damaged(name + ": the header of this encrypted or compressed file is damaged; it was left as it is");
  return magic;
}

bool CodedFile::cut_short(std::string_view head) {
  static constexpr std::string_view kBegin("RSX\xF1", 4);
  return !head.empty() && head.size() < kHeader && head.substr(0, 4) == kBegin.substr(0, std::min<std::size_t>(4, head.size()));
}

std::string CodedFile::key_of(std::string_view head) {
  return head.size() < kHeader || head[5] != kAesGcm ? std::string() : key_name(uc(head.data()) + kKeyIdAt);
}

bool CodedFile::written_with(const MasterKey* key) const {
  return key ? cipher_ && std::memcmp(header_.data() + kKeyIdAt, key->id.data(), key->id.size()) == 0 : !cipher_;
}

std::unique_ptr<CodedFile> CodedFile::create(const MasterKey* key, std::string name, Codec codec) {
  std::unique_ptr<CodedFile> c(new CodedFile());
  c->name_ = std::move(name);
  auto& h = c->header_;
  put(h, kMagic);
  h += static_cast<char>(kVersion);
  h += static_cast<char>(key ? kAesGcm : 0);
  h += static_cast<char>(codec);
  c->codec_ = codec;
  h.resize(kHeader, '\0');
  if (RAND_bytes(uc(h.data()) + kIdAt, 16) != 1) crypto_failed("random numbers");
  if (key) {
    c->cipher_ = kAesGcm;
    std::memcpy(h.data() + kKeyIdAt, key->id.data(), 8);
    if (RAND_priv_bytes(c->key_.data(), 32) != 1 || RAND_bytes(uc(h.data()) + kNonceAt, 12) != 1) crypto_failed("random numbers");
    // The key that wraps is made for this file alone: the master key itself encrypts nothing.
    Aead wrap(derive(key->secret.data(), 32, std::string_view(h).substr(kIdAt, 16), "rstratix file key"));
    iovec v{c->key_.data(), 32};
    std::string aad = h.substr(0, kWrappedAt);
    wrap.seal(uc(h.data()) + kNonceAt, aad, {&v, 1}, h.data() + kWrappedAt, h.data() + kWrapTagAt);
  }
  std::string crc;
  put(crc, crc32c(std::string_view(h).substr(0, kCrcAt)));
  h.replace(kCrcAt, 4, crc);
  return c;
}

std::unique_ptr<CodedFile> CodedFile::open(std::string_view head, const Keyring* keys, std::string name) {
  if (head.size() < kHeader || !is_coded(head, name)) throw Damaged(name + ": the header of this file is not complete");
  if (static_cast<std::uint8_t>(head[4]) != kVersion || static_cast<std::uint8_t>(head[5]) > kAesGcm || static_cast<std::uint8_t>(head[kCodecAt]) > static_cast<std::uint8_t>(Codec::lz4))
    throw std::runtime_error(name + " was written by a newer RStratix");
  std::unique_ptr<CodedFile> c(new CodedFile());
  c->name_ = std::move(name);
  c->header_ = head.substr(0, kHeader);
  c->cipher_ = static_cast<std::uint8_t>(head[5]);
  c->codec_ = static_cast<Codec>(head[kCodecAt]);
  if (c->cipher_) {
    auto key = keys ? keys->find(uc(head.data()) + kKeyIdAt) : nullptr;
    if (!key) throw KeyMissing(c->name_, key_of(head), keys != nullptr);
    Aead wrap(derive(key->secret.data(), 32, head.substr(kIdAt, 16), "rstratix file key"));
    if (!wrap.open(uc(head.data()) + kNonceAt, head.substr(0, kWrappedAt), head.substr(kWrappedAt, 32), head.data() + kWrapTagAt, reinterpret_cast<char*>(c->key_.data())))
      throw Damaged(c->name_ + ": the key in the header of this encrypted file was changed; it was left as it is");
  }
  return c;
}

std::shared_ptr<CodedFile::Epoch> CodedFile::make_epoch(std::uint64_t physical, std::uint64_t logical, std::string_view salt) const {
  auto e = std::make_shared<Epoch>();
  e->physical = physical, e->logical = logical, e->salt = salt;
  if (cipher_) e->aead = std::make_unique<Aead>(derive(key_.data(), key_.size(), salt, "rstratix epoch"));
  return e;
}

const std::shared_ptr<CodedFile::Epoch>& CodedFile::epoch_at(std::uint64_t physical) const {
  auto it = std::upper_bound(epochs_.begin(), epochs_.end(), physical, [](std::uint64_t p, auto& e) { return p < e->physical; });
  return *std::prev(it);
}

// ------------------------------------------------------------------ frames
bool CodedFile::parse(std::string_view head, Frame& f) {
  Reader r(head);
  f.word = r.fixed<std::uint32_t>();
  f.plain = r.fixed<std::uint32_t>();
  f.counter = r.fixed<std::uint64_t>();
  f.stored = f.word & kStoredMask;
  f.epoch = f.word & kEpochBit;
  if ((f.word & ~(kStoredMask | kCodecMask | kEpochBit)) != kFrameBit) return false;
  auto codec = (f.word & kCodecMask) >> 24;
  f.codec = static_cast<Codec>(codec);
  if (codec) return codec <= static_cast<std::uint32_t>(Codec::lz4) && !f.epoch && f.stored > 0 && f.stored < f.plain && f.plain <= kBlock;
  if (f.epoch) return f.stored == kEpochBody && f.plain == 0 && f.counter == 0;
  return f.stored == f.plain && f.plain > 0 && f.plain <= kBlock;
}

void CodedFile::put_frame(std::string& out, Epoch& e, std::uint32_t word, std::uint32_t plain, std::uint64_t counter, std::uint64_t logical,
                          std::span<const iovec> body) const {
  std::string aad;
  Writer w(aad);
  w.fixed(word), w.fixed(plain), w.fixed(counter);
  out += aad;
  w.fixed(logical);
  auto at = out.size();
  std::size_t stored = word & kStoredMask;
  if (word & kEpochBit) {  // in the clear, and covered by the tag
    for (auto& v : body) out.append(static_cast<const char*>(v.iov_base), v.iov_len);
    aad.append(out, at, stored);
    body = {};
  } else {
    out.resize(at + stored);
  }
  if (e.aead) {
    unsigned char nonce[12];
    nonce_of(counter, nonce);
    char tag[kTag];
    e.aead->seal(nonce, aad, body, out.data() + at, tag);
    out.append(tag, kTag);
    return;
  }
  auto crc = crc32c(aad);
  if (!(word & kEpochBit)) {
    auto* to = out.data() + at;
    for (auto& v : body) std::memcpy(to, v.iov_base, v.iov_len), to += v.iov_len;
    crc = crc32c(crc, out.data() + at, stored);
  }
  put(out, crc);
  out.resize(at + stored + kTag, '\0');  // one size for both: positions do not depend on the cipher
}

// `body` has n bytes. Compressed when that saves a sixteenth of them or more.
void CodedFile::put_block(std::string& out, Epoch& e, std::uint64_t logical, std::size_t n, std::span<const iovec> body) const {
  auto plain = static_cast<std::uint32_t>(n);
  if (codec_ == Codec::lz4) {
    static thread_local Lz4Encoder lz4;
    static thread_local std::string whole, small;
    std::string_view in(static_cast<const char*>(body[0].iov_base), body[0].iov_len);
    if (body.size() > 1) {
      whole.clear();
      for (auto& v : body) whole.append(static_cast<const char*>(v.iov_base), v.iov_len);
      in = whole;
    }
    small.clear();
    if (lz4.encode(in, small, n - n / 16 - 1)) {
      iovec v{small.data(), small.size()};
      return put_frame(out, e, kFrameBit | static_cast<std::uint32_t>(Codec::lz4) << 24 | static_cast<std::uint32_t>(small.size()), plain, e.counter++, logical, {&v, 1});
    }
  }
  put_frame(out, e, kFrameBit | plain, plain, e.counter++, logical, body);
}

// `whole`: the frame from its header to its tag. The contents go to `to` (f.plain bytes).
bool CodedFile::open_frame(const Frame& f, Epoch& e, std::uint64_t logical, std::string_view whole, char* to) const {
  // Checked first and unpacked then: the decoder sees nothing that was not written by us.
  static thread_local std::string packed;
  auto* const contents = to;
  if (f.codec != Codec::none) {
    packed.resize(f.stored);
    to = packed.data();
  }
  auto unpack = [&] { return f.codec == Codec::none || lz4_decode(packed, contents, f.plain); };
  std::string aad(whole.substr(0, kFrameHead));
  put(aad, logical);
  auto body = whole.substr(kFrameHead, f.stored);
  auto tag = whole.substr(kFrameHead + f.stored, kTag);
  if (f.epoch) aad += body, body = {};
  if (e.aead) {
    unsigned char nonce[12];
    nonce_of(f.counter, nonce);
    return e.aead->open(nonce, aad, body, tag.data(), to) && unpack();
  }
  if (Reader(tag).fixed<std::uint32_t>() != crc32c(crc32c(aad), body.data(), body.size())) return false;
  if (tag.substr(4).find_first_not_of('\0') != std::string_view::npos) return false;
  if (f.codec != Codec::none) return lz4_decode(body, contents, f.plain);
  if (!body.empty()) std::memcpy(to, body.data(), body.size());
  return true;
}

// ------------------------------------------------------------------ writing
CodedFile::Pending CodedFile::encode(std::span<const iovec> pieces, std::string& out) {
  Pending p;
  auto at = out.size();
  auto where = [&] { return physical_ + (out.size() - at); };
  p.logical = logical_;
  auto* epoch = writer_.get();
  if (!physical_) {
    out += header_;
    // The first epoch needs no frame of its own: its random bytes are the file's id and key.
    if (!epoch) p.epoch = make_epoch(kHeader, 0, std::string_view(header_).substr(kIdAt, 16));
    p.marks.push_back({0, where()});
  } else if (!epoch || epochs_.back() != writer_) {  // the write that should have begun this one failed: another one
    unsigned char salt[kSalt];
    if (RAND_bytes(salt, kSalt) != 1) crypto_failed("random numbers");
    p.epoch = make_epoch(where(), logical_, {reinterpret_cast<char*>(salt), kSalt});
    std::string body = p.epoch->salt;
    put(body, logical_);
    p.marks.push_back({logical_, where()});
    iovec v{body.data(), body.size()};
    put_frame(out, *p.epoch, kFrameBit | kEpochBit | static_cast<std::uint32_t>(kEpochBody), 0, 0, logical_, {&v, 1});
  }
  // Kept at once, also when the write fails: the counters below are used up with this key.
  if (p.epoch) writer_ = p.epoch;
  else if (!physical_) p.epoch = writer_;
  epoch = writer_.get();
  auto last = p.marks.empty() ? (marks_.empty() ? 0 : marks_.back().physical) : p.marks.back().physical;
  std::size_t total = 0;
  for (auto& v : pieces) total += v.iov_len;
  out.reserve(out.size() + total + (total / kBlock + 1) * kOverhead);
  std::size_t i = 0, used = 0;  // of pieces[i]
  std::vector<iovec> part;
  while (total) {
    auto n = std::min(total, kBlock);
    part.clear();
    for (auto left = n; left;) {
      auto k = std::min(left, pieces[i].iov_len - used);
      if (k) part.push_back({static_cast<char*>(pieces[i].iov_base) + used, k});
      used += k, left -= k;
      if (used == pieces[i].iov_len) ++i, used = 0;
    }
    if (where() - last >= kMarkEvery) last = where(), p.marks.push_back({p.logical, last});
    put_block(out, *epoch, p.logical, n, part);
    p.logical += n;
    total -= n;
  }
  p.physical = where();
  return p;
}

void CodedFile::commit(Pending&& p) {
  marks_.insert(marks_.end(), p.marks.begin(), p.marks.end());
  if (p.epoch && (epochs_.empty() || epochs_.back() != p.epoch)) epochs_.push_back(std::move(p.epoch));
  logical_ = p.logical;
  physical_ = p.physical;
}

std::uint64_t CodedFile::truncate(std::uint64_t logical, const Fetch& fetch) {
  if (logical >= logical_) return physical_;
  writer_ = nullptr;
  std::uint64_t cut = 0;
  if (logical) {
    // The frame that holds the last byte that counts, and the end of it.
    auto it = std::prev(std::lower_bound(marks_.begin(), marks_.end(), logical, [](const Mark& m, std::uint64_t l) { return m.logical < l; }));
    std::string buf;
    auto at = it->logical;
    for (cut = it->physical; at < logical;) {
      Frame f;
      auto h = fetch(cut, kFrameHead, buf);
      if (h.size() < kFrameHead || !parse(h, f)) throw Damaged(std::format("{}: damaged at byte {}", name_, cut));
      at += f.plain;
      cut += kOverhead + f.stored;
    }
  }
  std::erase_if(marks_, [&](auto& m) { return m.physical >= cut; });
  std::erase_if(epochs_, [&](auto& e) { return e->physical >= cut; });
  logical_ = logical;
  return physical_ = cut;
}

// ------------------------------------------------------------------ reading
CodedFile::End CodedFile::walk(std::uint64_t size, const Fetch& fetch) {
  marks_.assign(1, {0, kHeader});
  epochs_.assign(1, make_epoch(kHeader, 0, std::string_view(header_).substr(kIdAt, 16)));
  writer_ = nullptr;
  logical_ = 0, physical_ = kHeader;
  std::string buf;
  std::string_view have;
  std::uint64_t from = 0;
  while (physical_ < size) {
    constexpr std::size_t kMost = kFrameHead + kEpochBody + kTag;
    if (physical_ < from || physical_ + kMost > from + have.size()) {
      from = physical_;
      have = fetch(from, static_cast<std::size_t>(std::min<std::uint64_t>(4096, size - from)), buf);
    }
    auto here = have.substr(physical_ - from);
    if (here.size() < kFrameHead) return here.find_first_not_of('\0') == here.npos ? End::zeros : End::torn;
    Frame f;
    if (!parse(here.substr(0, kFrameHead), f)) return f.word == 0 && f.plain == 0 && f.counter == 0 ? End::zeros : End::damaged;
    auto whole = kOverhead + f.stored;
    if (physical_ + whole > size) return End::torn;
    if (f.epoch) {
      Reader r(here.substr(kFrameHead, kEpochBody));
      auto salt = here.substr(kFrameHead, kSalt);
      auto at = Reader(here.substr(kFrameHead + kSalt, 8)).fixed<std::uint64_t>();
      if (at > logical_) return End::damaged;
      auto e = make_epoch(physical_, at, salt);
      if (!open_frame(f, *e, at, here.substr(0, whole), nullptr)) return End::damaged;
      logical_ = at;
      marks_.push_back({at, physical_});
      epochs_.push_back(std::move(e));
    } else {
      if (physical_ - marks_.back().physical >= kMarkEvery) marks_.push_back({logical_, physical_});
      logical_ += f.plain;
    }
    physical_ += whole;
  }
  return End::clean;
}

std::size_t CodedFile::read(std::uint64_t pos, std::size_t len, std::string& out, const Fetch& fetch, bool* damaged) const {
  if (pos >= logical_ || !len) return 0;
  const auto start = out.size();
  const auto end = pos + std::min<std::uint64_t>(len, logical_ - pos);
  auto bad = [&](std::uint64_t at) {
    if (!damaged) {
      out.resize(start);
      throw Damaged(std::format("{}: damaged at byte {}", name_, at));
    }
    *damaged = true;
    return out.size() - start;
  };
  auto it = std::prev(std::upper_bound(marks_.begin(), marks_.end(), pos, [](std::uint64_t p, const Mark& m) { return p < m.logical; }));
  std::string raw, plain;
  for (auto cur = pos; cur < end;) {
    // Whole frames at once, about 1 MiB of them.
    auto stop = std::next(it);
    while (stop != marks_.end() && stop->logical < end && stop->physical - it->physical < (1 << 20)) ++stop;
    const auto from = it->physical, to = stop == marks_.end() ? physical_ : stop->physical;
    auto view = fetch(from, static_cast<std::size_t>(to - from), raw);
    if (view.size() < to - from) return bad(from + view.size());
    auto at = from;
    auto logical = it->logical;
    const auto* epoch = &epoch_at(at);
    while (at < to && cur < end) {
      if (auto next = std::next(it); next != marks_.end() && next->physical == at) it = next, logical = it->logical;
      Frame f;
      auto here = view.substr(at - from);
      if (here.size() < kOverhead || !parse(here.substr(0, kFrameHead), f) || here.size() < kOverhead + f.stored) return bad(at);
      here = here.substr(0, kOverhead + f.stored);
      if (f.epoch) {
        epoch = &epoch_at(at);
        at += here.size();
        continue;
      }
      // What follows may begin before this frame ends: then only the part before it counts.
      auto limit = std::next(it) == marks_.end() ? logical_ : std::next(it)->logical;
      auto upto = std::min({logical + f.plain, limit, end});
      if (upto > cur) {
        if (logical > cur) return bad(at);
        auto had = out.size();
        if (cur == logical && upto == logical + f.plain) {
          out.resize(had + f.plain);
          if (!open_frame(f, **epoch, logical, here, out.data() + had)) {
            out.resize(had);
            return bad(at);
          }
        } else {
          plain.resize(f.plain);
          if (!open_frame(f, **epoch, logical, here, plain.data())) return bad(at);
          out.append(plain, cur - logical, upto - cur);
        }
        cur = upto;
      }
      logical += f.plain;
      at += here.size();
    }
    if (cur < end && stop == marks_.end()) return bad(to);
    it = stop;
  }
  return out.size() - start;
}

void CodedFile::save(Writer& w) const {
  w.raw(header_);
  w.fixed(logical_), w.fixed(physical_);
  w.fixed(static_cast<std::uint32_t>(marks_.size()));
  for (auto& m : marks_) w.fixed(m.logical), w.fixed(m.physical);
  w.fixed(static_cast<std::uint32_t>(epochs_.size()));
  for (auto& e : epochs_) w.fixed(e->physical), w.fixed(e->logical), w.str(e->salt);
}

std::unique_ptr<CodedFile> CodedFile::load(Reader& r, const Keyring* keys, std::string name) {
  std::string head;
  for (std::size_t i = 0; i < kHeader; ++i) head += static_cast<char>(r.u8());
  auto c = open(head, keys, std::move(name));
  c->logical_ = r.fixed<std::uint64_t>(), c->physical_ = r.fixed<std::uint64_t>();
  auto n = r.fixed<std::uint32_t>();
  if (!n || n > r.remaining() / 16) throw DecodeError("index");
  c->marks_.reserve(n);
  for (; n; --n) {
    auto l = r.fixed<std::uint64_t>();
    c->marks_.push_back({l, r.fixed<std::uint64_t>()});
  }
  auto k = r.fixed<std::uint32_t>();
  if (!k || k > r.remaining() / 16) throw DecodeError("index");
  for (; k; --k) {
    auto p = r.fixed<std::uint64_t>(), l = r.fixed<std::uint64_t>();
    c->epochs_.push_back(c->make_epoch(p, l, r.str_view()));
  }
  if (c->marks_.front().logical || c->marks_.front().physical != kHeader || c->epochs_.front()->physical != kHeader) throw DecodeError("index");
  return c;
}

// ------------------------------------------------------------------ whole files
std::string seal(std::string_view contents, const Crypt& crypt, const std::string& name) {
  auto key = crypt.key_for_new();
  if (!key) return std::string(contents);
  std::string out;
  (void)CodedFile::create(key.get(), name)->encode(contents, out);
  return out;
}

std::string decode_all(std::string_view file, CodedFile& c, CodedFile::End* end) {
  CodedFile::Fetch fetch = [&](std::uint64_t pos, std::size_t len, std::string&) { return file.substr(std::min<std::uint64_t>(pos, file.size()), len); };
  auto e = c.walk(file.size(), fetch);
  std::string out;
  bool damaged = false;
  c.read(0, c.logical(), out, fetch, &damaged);
  if (end) *end = damaged ? CodedFile::End::damaged : e;
  return out;
}

std::string unseal(std::string_view file, const Crypt& crypt, const std::string& name) {
  if (!CodedFile::is_coded(file.substr(0, CodedFile::kHeader), name)) return std::string(file);
  auto c = CodedFile::open(file, crypt.keys.get(), name);
  CodedFile::End end;
  auto out = decode_all(file, *c, &end);
  if (end != CodedFile::End::clean) throw Damaged(name + " is damaged");
  return out;
}

}  // namespace rstratix::storage
