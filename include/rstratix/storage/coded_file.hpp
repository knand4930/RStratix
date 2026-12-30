#pragma once
// The outer format of files whose contents are encrypted or compressed (docs/ENGINEERING.md,
// "Encryption at rest" and "Compression of closed segments"). What the file holds, the logical bytes, is what it would hold without: positions in
// it are positions in these bytes, so that indexes, payload references and the Raft log mean the
// same place whatever a file looks like on disk.
//
//   header  128 bytes: magic, cipher, codec, file id, id of the master key, the file's own key wrapped
//           with the master key, crc32c
//   frame   [u32 word][u32 plain length][u64 counter] stored bytes, then 16 bytes of tag
//           (cipher none: crc32c). At most kBlock logical bytes, always decoded as a whole. The
//           stored bytes are compressed when that makes them fewer, and then encrypted.
//   epoch   a frame that carries [32 random bytes][u64 logical position]: what follows is
//           encrypted with a key made from the file's key and these bytes, and continues at this
//           position. Each process that appends to a file begins with one, so no key ever meets
//           the same counter twice, whatever happened to the end of the file before.
//
// The first word cannot begin a file without this format: a record of a segment never has both
// top bits set, and one of a Raft log or of the transaction log is never that long.
#include <sys/uio.h>

#include <array>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "rstratix/common/bytes.hpp"
#include "rstratix/storage/keyring.hpp"

namespace rstratix::storage {

// The file is not what was written.
struct Damaged : std::runtime_error {
  using std::runtime_error::runtime_error;
};
// The file is as it should be; the key to it is not here. Nobody may take it for damaged.
struct KeyMissing : std::runtime_error {
  KeyMissing(const std::string& file, const std::string& key_, bool have_keys);
  std::string key;
};

// How the contents are compressed. The number is in the files.
enum class Codec : std::uint8_t { none = 0, lz4 = 1 };
std::optional<Codec> codec_of(std::string_view name);  // off | lz4

class CodedFile {
 public:
  static constexpr std::size_t kHeader = 128, kFrameHead = 16, kTag = 16;
  static constexpr std::size_t kBlock = 64 << 10;  // logical bytes of a frame, at most
  static constexpr std::size_t kOverhead = kFrameHead + kTag;

  // Gives up to `len` bytes of the file at `pos`, fewer only at its end; `buf` may hold them.
  using Fetch = std::function<std::string_view(std::uint64_t pos, std::size_t len, std::string& buf)>;

  // `head`: the first kHeader bytes of a file, or all of a shorter one. true: it has this
  // format. Throws Damaged for a header with a wrong byte anywhere.
  static bool is_coded(std::string_view head, const std::string& name);
  // Shorter than a header, and it began like one: the process ended while creating it.
  static bool cut_short(std::string_view head);
  static std::string key_of(std::string_view head);  // name of the master key; "" = not encrypted

  ~CodedFile();
  // For a new file. The header comes with the first encode().
  static std::unique_ptr<CodedFile> create(const MasterKey* key, std::string name, Codec codec = Codec::none);
  // For a file that exists; walk() or load() next. Throws KeyMissing, Damaged.
  static std::unique_ptr<CodedFile> open(std::string_view head, const Keyring* keys, std::string name);

  const std::string& header() const { return header_; }
  std::string key() const { return key_of(header_); }
  bool written_with(const MasterKey* key) const;  // nullptr: not encrypted
  bool encrypted() const { return cipher_ != 0; }
  Codec codec() const { return codec_; }
  std::uint64_t logical() const { return logical_; }    // bytes it holds
  std::uint64_t physical() const { return physical_; }  // bytes it takes on disk

  // ---- writing, by one thread; nobody reads meanwhile
  struct Mark {
    std::uint64_t logical = 0, physical = 0;
  };
  struct Epoch;
  struct Pending {  // an append that is not in the file yet
    std::vector<Mark> marks;
    std::shared_ptr<Epoch> epoch;
    std::uint64_t logical = 0, physical = 0;
  };
  // Adds to `out` what belongs at physical() for these logical bytes. After it was written:
  // commit(). When that failed, the counters used stay used.
  Pending encode(std::span<const iovec> pieces, std::string& out);
  Pending encode(std::string_view bytes, std::string& out) {
    iovec v{const_cast<char*>(bytes.data()), bytes.size()};
    return encode({&v, 1}, out);
  }
  void commit(Pending&& p);
  // Only the first `logical` bytes count from now on. Returns where the file must be cut; 0: it
  // is empty then, and this object of no more use. The cut may leave more, up to the end of a
  // frame: it is back when the file is opened again before anything was appended.
  std::uint64_t truncate(std::uint64_t logical, const Fetch& fetch);

  // ---- reading
  enum class End { clean, torn, zeros, damaged };
  // Finds the frames of a file of `size` bytes by their headers. The contents are not checked:
  // what follows a crash is found out by reading them.
  End walk(std::uint64_t size, const Fetch& fetch);
  // Appends logical bytes to `out`; returns how many. A damaged frame throws Damaged and adds
  // nothing, or, with `damaged`, ends the bytes before it and sets that.
  std::size_t read(std::uint64_t pos, std::size_t len, std::string& out, const Fetch& fetch, bool* damaged = nullptr) const;

  // The places of the frames, for an index file.
  void save(Writer& w) const;
  static std::unique_ptr<CodedFile> load(Reader& r, const Keyring* keys, std::string name);

 private:
  CodedFile() = default;
  struct Frame;
  static bool parse(std::string_view head, Frame& f);
  std::shared_ptr<Epoch> make_epoch(std::uint64_t physical, std::uint64_t logical, std::string_view salt) const;
  void put_frame(std::string& out, Epoch& e, std::uint32_t word, std::uint32_t plain, std::uint64_t counter, std::uint64_t logical, std::span<const iovec> body) const;
  void put_block(std::string& out, Epoch& e, std::uint64_t logical, std::size_t n, std::span<const iovec> body) const;
  bool open_frame(const Frame& f, Epoch& e, std::uint64_t logical, std::string_view whole, char* to) const;
  const std::shared_ptr<Epoch>& epoch_at(std::uint64_t physical) const;

  std::string name_, header_;
  std::uint8_t cipher_ = 0;
  Codec codec_ = Codec::none;
  std::array<unsigned char, 32> key_{};
  std::vector<Mark> marks_;                     // some frames, every epoch: where to begin
  std::vector<std::shared_ptr<Epoch>> epochs_;  // by position
  std::shared_ptr<Epoch> writer_;               // nullptr: the next append begins one
  std::uint64_t logical_ = 0, physical_ = 0;
};

// Small files that are written as a whole. unseal() also takes contents without the format.
std::string seal(std::string_view contents, const Crypt& crypt, const std::string& name);
std::string unseal(std::string_view file, const Crypt& crypt, const std::string& name);
// The logical contents of a file up to its end or to the first damage.
std::string decode_all(std::string_view file, CodedFile& c, CodedFile::End* end = nullptr);

}  // namespace rstratix::storage
