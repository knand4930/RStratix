#pragma once
// Slab allocator for cache entries: small blocks are carved from pages of `Page` bytes,
// in up to 24 size classes. One Slab belongs to one owner (a cache shard), and every call
// is made under that owner's lock, so there is no locking here. A freed slot is reused by the owner's next allocation of its class,
// whichever thread makes it: memory does not spread over every thread's allocator arena.
// A page is returned once empty, unless it is the last page of its class.
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>

namespace rstratix::cache {

inline constexpr std::size_t kSlabMax = 1024;
inline constexpr std::size_t kSlabClasses = 24;
inline constexpr std::uint16_t kSlabClassSize[kSlabClasses] = {16,  32,  48,  64,  80,  96,  112, 128, 144, 160, 176, 192,
                                                               208, 224, 240, 256, 320, 384, 448, 512, 640, 768, 896, 1024};
inline unsigned slab_class(std::size_t n) {
  if (n <= 256) return n ? static_cast<unsigned>((n - 1) / 16) : 0;
  if (n <= 512) return 16 + static_cast<unsigned>((n - 257) / 64);
  return 20 + static_cast<unsigned>((n - 513) / 128);
}

// Page size: 4 KiB pages cost exactly their size in the allocator. Measured with jemalloc
// 5.3, a 16 KiB request costs 1.25x (large requests get an extra page), 64 KiB 1.06x, and an
// 8 KiB-aligned 8 KiB request is served from a 16 KiB block.
// MaxBlock: the largest block served (at most kSlabMax); larger requests go to malloc. Keep
// it where a page wastes little: 4 KiB pages hold 4,032 bytes, so 896 leaves 448 unused.
template <std::size_t Page, std::size_t MaxBlock = kSlabMax>
class Slab {
 public:
  static constexpr std::size_t kHeader = 64;
  static constexpr std::size_t kMax = MaxBlock;
  static constexpr std::size_t kPage = Page;
  static_assert((Page & (Page - 1)) == 0 && Page >= 4096);
  static_assert(MaxBlock <= kSlabMax && MaxBlock <= (Page - kHeader) / 4);
  struct PageHdr {
    Slab* owner;
    PageHdr* prev;
    PageHdr* next;
    char* free;  // freed slots, linked through their first 8 bytes
    std::uint32_t live, bump, cap;
    std::uint16_t size, cls;
  };
  static_assert(sizeof(PageHdr) <= kHeader);

  Slab() = default;
  Slab(const Slab&) = delete;
  Slab& operator=(const Slab&) = delete;
  ~Slab() {  // the owner has released every block; only the kept empty pages remain
    for (auto*& head : partial_)
      while (head) {
        auto* p = head;
        head = p->next;
        std::free(p);
      }
  }

  static PageHdr* page_of(const char* e) { return reinterpret_cast<PageHdr*>(reinterpret_cast<std::uintptr_t>(e) & ~(Page - 1)); }
  static std::size_t block_size(const char* e) { return page_of(e)->size; }
  // What a block costs: its share of the page, header and unused tail included. The cache
  // counts this toward its memory limit, so the limit covers the pages actually held.
  static std::size_t block_cost(const char* e) {
    auto* p = page_of(e);
    return (Page + p->cap - 1) / p->cap;
  }

  // n <= kMax.
  char* alloc(std::size_t n) {
    unsigned c = slab_class(n);
    PageHdr* p = partial_[c];
    if (!p) p = fresh(c);
    char* r;
    if (p->free) {
      r = p->free;
      std::memcpy(&p->free, r, sizeof(char*));
    } else {
      r = reinterpret_cast<char*>(p) + p->bump;
      p->bump += p->size;
    }
    if (++p->live == p->cap) unlink(p);  // full: off the partial list
    return r;
  }

  void release(char* e) {
    auto* p = page_of(e);
    bool was_full = p->live == p->cap;
    std::memcpy(e, &p->free, sizeof(char*));
    p->free = e;
    --p->live;
    if (was_full) {
      link(p);
    } else if (p->live == 0 && (p->prev || p->next)) {  // empty, and not the class's last page
      unlink(p);
      std::free(p);
      --pages_;
    }
  }

  std::size_t pages() const { return pages_; }

 private:
  PageHdr* fresh(unsigned c) {
    auto* p = static_cast<PageHdr*>(std::aligned_alloc(Page, Page));
    if (!p) throw std::bad_alloc();
    p->owner = this;
    p->prev = p->next = nullptr;
    p->free = nullptr;
    p->live = 0;
    p->bump = kHeader;
    p->size = kSlabClassSize[c];
    p->cls = static_cast<std::uint16_t>(c);
    p->cap = static_cast<std::uint32_t>((Page - kHeader) / p->size);
    link(p);
    ++pages_;
    return p;
  }
  void link(PageHdr* p) {
    auto& head = partial_[p->cls];
    p->prev = nullptr;
    p->next = head;
    if (head) head->prev = p;
    head = p;
  }
  void unlink(PageHdr* p) {
    if (p->prev) p->prev->next = p->next;
    else partial_[p->cls] = p->next;
    if (p->next) p->next->prev = p->prev;
    p->prev = p->next = nullptr;
  }

  PageHdr* partial_[kSlabClasses] = {};
  std::size_t pages_ = 0;
};

}  // namespace rstratix::cache
