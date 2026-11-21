// harness/common/rdma_arena.cc — see rdma_arena.h for the why and the measurements.
#include "rdma_arena.h"

#include <sys/mman.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

// Linux-only flags; the fallbacks only serve the macOS -fsyntax-only check (never executed there).
#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif
#ifndef MAP_NORESERVE
#define MAP_NORESERVE 0
#endif
#ifndef MADV_HUGEPAGE
#define MADV_HUGEPAGE 14
#endif

namespace rdma {

namespace {
constexpr size_t kFallbackHeader = 16;  // keeps malloc's 16-byte alignment for the payload
inline size_t RoundUp(size_t v, size_t m) { return (v + m - 1) / m * m; }
}  // namespace

std::shared_ptr<PinnedArena> PinnedArena::Create(size_t region_bytes, bool huge, std::string* err,
                                                 size_t max_class_bytes) {
  std::shared_ptr<PinnedArena> a(new PinnedArena());
  if (!a->Init(region_bytes, huge, max_class_bytes, err)) return nullptr;
  return a;
}

PinnedArena::~PinnedArena() {
  if (map_) munmap(map_, map_len_);
}

bool PinnedArena::Init(size_t region_bytes, bool huge, size_t max_class_bytes, std::string* err) {
  if (region_bytes == 0) { *err = "region_bytes == 0"; return false; }
  if (max_class_bytes < kSmallMax || max_class_bytes % kLargeStep != 0) {
    *err = "max_class_bytes must be >= 64 KiB and a multiple of 16 KiB";
    return false;
  }
  max_class_bytes_ = max_class_bytes;
  huge_ = huge;
  // Whole chunks only: a partial trailing chunk could never be carved, so it would only be RSS.
  region_bytes_ = RoundUp(region_bytes, kChunkBytes);
  num_chunks_ = region_bytes_ / kChunkBytes;

  // Over-map by one huge page so the region itself can start 2 MiB aligned (THP only backs a
  // 2 MiB-aligned range with a huge page; a misaligned start would leave the head and tail as
  // 4 KiB pages and the registration measured 0.6 s instead of 0.03-0.05 s for those).
  map_len_ = region_bytes_ + kHugeBytes;
  void* m = mmap(nullptr, map_len_, PROT_READ | PROT_WRITE,
                 MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (m == MAP_FAILED) {
    *err = "mmap(" + std::to_string(map_len_) + " B): " + std::strerror(errno);
    map_ = nullptr;
    return false;
  }
  map_ = static_cast<uint8_t*>(m);
  const uintptr_t raw = reinterpret_cast<uintptr_t>(map_);
  base_u_ = RoundUp(raw, kHugeBytes);
  base_ = reinterpret_cast<uint8_t*>(base_u_);
  // (The slop before/after base_ stays mapped but is never touched or registered; munmap'ing it
  // would split the VMA and buys nothing at 2 MiB.)

  if (huge_) {
    // Advice BEFORE the first touch: THP is allocated at fault time, and both CNs run THP in
    // 'madvise' mode (glibc's hugetlb tunable did not work; madvise(MADV_HUGEPAGE) did:
    // AnonHugePages 3.2 GB confirmed on 2026-09-23).
    if (madvise(base_, region_bytes_, MADV_HUGEPAGE) != 0) {
      // Not fatal: the region still works, registration is just the slow 4 KiB-page kind.
      std::fprintf(stderr, "[arena] madvise(MADV_HUGEPAGE, %zu B) failed: %s (continuing with 4 KiB pages)\n",
                   region_bytes_, std::strerror(errno));
      huge_ = false;
    }
  }
  // Pre-touch one byte per 4 KiB page regardless of `huge`: under THP the first store into each
  // 2 MiB range faults the whole huge page and the other 511 stores are plain cache misses
  // (~0.1 s for 3.3 GB), while for any 2 MiB range the kernel could NOT back with a huge page
  // (fragmentation) the extra stores fault its 4 KiB pages here instead of inside ibv_reg_mr's
  // get_user_pages walk. Either way RegisterArena never allocates under the NIC.
  {
    volatile uint8_t* vb = base_;
    for (size_t off = 0; off < region_bytes_; off += 4096) vb[off] = 0;
  }

  // Size classes.
  const size_t n_tiny = kTinyMax / kTinyStep;                           // 128 (64 B .. 8 KiB)
  const size_t n_small = (kSmallMax - kTinyMax) / kSmallStep;           // 112 (8.5 KiB .. 64 KiB)
  const size_t n_large = (max_class_bytes_ - kSmallMax) / kLargeStep;   // 60 at 1 MiB
  classes_.reserve(n_tiny + n_small + n_large);
  // (2026-09-23: the loop bound used to omit n_tiny, so ClassOf() could index past the table for
  // 6-8 MiB requests; never hit -- the largest engine block is a ~5 MB index -- but now defined.)
  for (size_t i = 0; i < n_tiny + n_small + n_large; ++i) {
    std::unique_ptr<Class> c(new Class());
    c->bytes = SlotBytesOfClass(static_cast<int>(i));
    classes_.push_back(std::move(c));
  }
  chunk_class_.reset(new std::atomic<uint16_t>[num_chunks_]);
  chunks_.assign(num_chunks_, Chunk{});
  for (size_t i = 0; i < num_chunks_; ++i) chunk_class_[i].store(kNoClass, std::memory_order_relaxed);
  return true;
}

int PinnedArena::ClassOf(size_t size) const {
  if (size <= kTinyMax) return size == 0 ? 0 : static_cast<int>((size + kTinyStep - 1) / kTinyStep - 1);
  if (size <= kSmallMax)
    return static_cast<int>(kTinyMax / kTinyStep + (size - kTinyMax + kSmallStep - 1) / kSmallStep - 1);
  if (size > max_class_bytes_) return -1;
  return static_cast<int>(kTinyMax / kTinyStep + (kSmallMax - kTinyMax) / kSmallStep +
                          (size - kSmallMax + kLargeStep - 1) / kLargeStep - 1);
}

size_t PinnedArena::SlotBytesOfClass(int cls) const {
  const size_t n_tiny = kTinyMax / kTinyStep;
  const size_t n_small = (kSmallMax - kTinyMax) / kSmallStep;
  const size_t c = static_cast<size_t>(cls);
  if (c < n_tiny) return (c + 1) * kTinyStep;
  if (c < n_tiny + n_small) return kTinyMax + (c - n_tiny + 1) * kSmallStep;
  return kSmallMax + (c - n_tiny - n_small + 1) * kLargeStep;
}

uint16_t PinnedArena::ClassOfPointer(const void* p) const {
  const size_t idx = (reinterpret_cast<uintptr_t>(p) - base_u_) / kChunkBytes;
  return chunk_class_[idx].load(std::memory_order_acquire);
}

void* PinnedArena::FallbackAllocate(size_t size) {
  uint8_t* raw = static_cast<uint8_t*>(std::malloc(size + kFallbackHeader));
  if (!raw) return nullptr;
  std::memcpy(raw, &size, sizeof size);
  void* p = raw + kFallbackHeader;
  {
    std::lock_guard<std::mutex> g(fb_mu_);
    fallbacks_[p] = size;
  }
  const uint64_t n = fallback_allocs_.fetch_add(1, std::memory_order_relaxed) + 1;
  fallback_bytes_.fetch_add(size, std::memory_order_relaxed);
  fallback_live_bytes_.fetch_add(size, std::memory_order_relaxed);
  if (n <= 8) {
    std::fprintf(stderr, "[arena] fallback #%llu: %zu B (max class %zu B) -> malloc %p\n",
                 (unsigned long long)n, size, max_class_bytes_, p);
  }
  return p;
}

void* PinnedArena::Allocate(size_t size) {
  const int cls = ClassOf(size);
  if (cls < 0) return FallbackAllocate(size);  // > max class: not worth a chunk of its own
  Class& c = *classes_[cls];
  void* p = nullptr;
  {
    std::lock_guard<std::mutex> g(c.mu);
    for (;;) {
      if (c.partial.empty()) {
        // Take a chunk from the shared pool: a recycled one first, else the never-carved bump.
        // Lock order everywhere is class mutex -> carve_mu_.
        std::lock_guard<std::mutex> g2(carve_mu_);
        uint32_t idx;
        if (!free_chunks_.empty()) {
          idx = free_chunks_.back();
          free_chunks_.pop_back();
        } else {
          const size_t used = chunks_used_.load(std::memory_order_relaxed);
          if (used >= num_chunks_) break;  // region exhausted
          idx = static_cast<uint32_t>(used);
          chunks_used_.store(used + 1, std::memory_order_release);
        }
        Chunk& ch = chunks_[idx];
        ch.free_head = nullptr;
        ch.bump = base_ + static_cast<size_t>(idx) * kChunkBytes;
        ch.bump_end = ch.bump + (kChunkBytes / c.bytes) * c.bytes;  // whole slots only
        ch.live = 0;
        ch.in_partial = true;
        chunk_class_[idx].store(static_cast<uint16_t>(cls), std::memory_order_release);
        c.partial.push_back(idx);
        c.nchunks++;
      }
      const uint32_t idx = c.partial.back();
      Chunk& ch = chunks_[idx];
      if (ch.free_head) {
        p = ch.free_head;
        std::memcpy(&ch.free_head, p, sizeof(void*));
      } else if (ch.bump != ch.bump_end) {
        p = ch.bump;
        ch.bump += c.bytes;
      }
      if (p) {
        ch.live++;
        if (!ch.free_head && ch.bump == ch.bump_end) {  // now full: leave the partial stack
          ch.in_partial = false;
          c.partial.pop_back();
        }
        break;
      }
      ch.in_partial = false;  // a full chunk on the stack (cannot happen): drop it and retry
      c.partial.pop_back();
    }
  }
  if (!p) {
    // Region exhausted: every chunk is carved and none of this class has a free slot. Serve from
    // malloc so the engine keeps working; the catalog skips these blocks (Contains() false) and
    // kgstats shows arena_fallback climbing -- raise MIG_CACHE_ARENA_SLACK_PCT if it does.
    if (!exhausted_logged_.exchange(true)) {
      std::fprintf(stderr, "[arena] region exhausted (%zu chunks of %zu MiB, class %zu B): falling back to malloc\n",
                   num_chunks_, kChunkBytes >> 20, c.bytes);
    }
    return FallbackAllocate(size);
  }
  allocs_.fetch_add(1, std::memory_order_relaxed);
  slot_bytes_in_use_.fetch_add(c.bytes, std::memory_order_relaxed);
  return p;
}

void PinnedArena::Deallocate(void* p) {
  if (!p) return;
  if (!Contains(p)) {
    size_t size = 0;
    bool known = false;
    {
      std::lock_guard<std::mutex> g(fb_mu_);
      auto it = fallbacks_.find(p);
      if (it != fallbacks_.end()) { size = it->second; known = true; fallbacks_.erase(it); }
    }
    if (!known) {
      // Not ours: the engine handed us a pointer this allocator never returned. Never touch the
      // 16 bytes in front of it (that was the 2026-09-23 heap-corruption path); free it as a plain
      // malloc pointer, which is what RocksDB's default AllocateBlock would have produced.
      if (fallback_logged_.fetch_add(1, std::memory_order_relaxed) < 8) {
        std::fprintf(stderr, "[arena] Deallocate(%p): pointer not from this arena; plain free()\n", p);
      }
      std::free(p);
      return;
    }
    fallback_live_bytes_.fetch_sub(size, std::memory_order_relaxed);
    std::free(static_cast<uint8_t*>(p) - kFallbackHeader);
    return;
  }
  const uint16_t cls = ClassOfPointer(p);
  if (cls == kNoClass || cls >= classes_.size()) {
    // Inside the region but never carved: a caller bug (or a pointer into a partial slot). Leaking
    // is the safe choice — pushing it on a list would corrupt a live class.
    std::fprintf(stderr, "[arena] Deallocate(%p): pointer inside region but chunk not carved; ignored\n", p);
    return;
  }
  Class& c = *classes_[cls];
  const uint32_t idx = static_cast<uint32_t>((reinterpret_cast<uintptr_t>(p) - base_u_) / kChunkBytes);
  {
    std::lock_guard<std::mutex> g(c.mu);
    Chunk& ch = chunks_[idx];
    std::memcpy(p, &ch.free_head, sizeof(void*));  // the slot is free now: its bytes are ours
    ch.free_head = p;
    ch.live--;
    if (ch.live == 0 && c.nchunks > 1) {
      // Last live slot gone: hand the whole chunk back to the pool for any class.
      if (ch.in_partial) {
        auto it = std::find(c.partial.begin(), c.partial.end(), idx);
        if (it != c.partial.end()) c.partial.erase(it);
        ch.in_partial = false;
      }
      ch.free_head = nullptr;
      ch.bump = ch.bump_end = nullptr;
      c.nchunks--;
      std::lock_guard<std::mutex> g2(carve_mu_);
      chunk_class_[idx].store(kNoClass, std::memory_order_release);
      free_chunks_.push_back(idx);
      chunk_recycles_.fetch_add(1, std::memory_order_relaxed);
    } else if (!ch.in_partial) {
      ch.in_partial = true;
      c.partial.push_back(idx);
    }
  }
  frees_.fetch_add(1, std::memory_order_relaxed);
  slot_bytes_in_use_.fetch_sub(c.bytes, std::memory_order_relaxed);
}

size_t PinnedArena::UsableSize(void* p, size_t allocation_size) const {
  if (!p || !Contains(p)) return allocation_size;
  const uint16_t cls = ClassOfPointer(p);
  if (cls == kNoClass || cls >= classes_.size()) return allocation_size;
  return classes_[cls]->bytes;  // the honest charge: the whole slot is consumed
}

// [push gather 2026-09-23]
size_t PinnedArena::ClassBytes(size_t len) const {
  const int cls = ClassOf(len);
  if (cls < 0 || static_cast<size_t>(cls) >= classes_.size()) return 0;
  return classes_[cls]->bytes;
}

// [push gather 2026-09-23] Same carve as Allocate() (lock order class mutex -> carve_mu_), but the
// run comes only from a chunk's never-handed-out bump area: free-list slots are not contiguous.
// Allocate() itself is untouched (byte-identical for the engine's per-block path).
size_t PinnedArena::AllocateRun(size_t cls_bytes, size_t n, void** out) {
  *out = nullptr;
  if (n == 0 || cls_bytes == 0) return 0;
  const int cls = ClassOf(cls_bytes);
  if (cls < 0 || static_cast<size_t>(cls) >= classes_.size() || classes_[cls]->bytes != cls_bytes) {
    return 0;  // not a class value (caller passes what ClassBytes() returned)
  }
  if (n > kChunkBytes / cls_bytes) return 0;   // could never fit one chunk
  Class& c = *classes_[cls];
  const size_t need = n * cls_bytes;
  uint8_t* p = nullptr;
  bool exhausted = false;
  {
    std::lock_guard<std::mutex> g(c.mu);
    // [review 2026-09-23] A class keeps its last chunk even when fully drained (Deallocate's
    // nchunks > 1 rule), and such a chunk sits on the partial stack with live == 0, all slots on
    // its free list and no bump area left. Runs need untouched bump space, so re-bump that chunk:
    // with nothing outstanding the free list is the whole chunk and can simply be discarded. Move
    // it to the top so the "p came from the top" bookkeeping below holds.
    for (size_t i = c.partial.size(); i-- > 0;) {
      Chunk& ch = chunks_[c.partial[i]];
      if (ch.live != 0) continue;
      const uint32_t idx = c.partial[i];
      ch.free_head = nullptr;
      ch.bump = base_ + static_cast<size_t>(idx) * kChunkBytes;
      ch.bump_end = ch.bump + (kChunkBytes / c.bytes) * c.bytes;
      if (i + 1 != c.partial.size()) std::swap(c.partial[i], c.partial.back());
      break;
    }
    if (!c.partial.empty()) {
      Chunk& top = chunks_[c.partial.back()];
      if (static_cast<size_t>(top.bump_end - top.bump) >= need) p = top.bump;
    }
    if (!p) {
      // Fresh chunk: recycled first, else the never-carved bump (as in Allocate()). A fresh chunk
      // always fits n (bounded above). The previous top chunk stays BELOW it on the partial stack
      // and serves single Allocate()s again once this one fills and pops.
      std::lock_guard<std::mutex> g2(carve_mu_);
      uint32_t idx = 0;
      if (!free_chunks_.empty()) {
        idx = free_chunks_.back();
        free_chunks_.pop_back();
      } else {
        const size_t used = chunks_used_.load(std::memory_order_relaxed);
        if (used >= num_chunks_) {
          exhausted = true;
        } else {
          idx = static_cast<uint32_t>(used);
          chunks_used_.store(used + 1, std::memory_order_release);
        }
      }
      if (!exhausted) {
        Chunk& ch = chunks_[idx];
        ch.free_head = nullptr;
        ch.bump = base_ + static_cast<size_t>(idx) * kChunkBytes;
        ch.bump_end = ch.bump + (kChunkBytes / c.bytes) * c.bytes;  // whole slots only
        ch.live = 0;
        ch.in_partial = true;
        chunk_class_[idx].store(static_cast<uint16_t>(cls), std::memory_order_release);
        c.partial.push_back(idx);
        c.nchunks++;
        p = ch.bump;
      }
    }
    if (p) {
      Chunk& ch = chunks_[c.partial.back()];   // the chunk p came from is the top either way
      ch.bump += need;
      ch.live += static_cast<uint32_t>(n);
      if (!ch.free_head && ch.bump == ch.bump_end) {  // now full: leave the partial stack
        ch.in_partial = false;
        c.partial.pop_back();
      }
    }
  }
  if (!p) {
    // Own once-flag: a refused run must not silence Allocate()'s malloc-fallback message later.
    if (!run_exhausted_logged_.exchange(true)) {
      std::fprintf(stderr, "[arena] region exhausted (%zu chunks of %zu MiB, class %zu B, run of %zu): "
                   "no run\n", num_chunks_, kChunkBytes >> 20, c.bytes, n);
    }
    return 0;
  }
  allocs_.fetch_add(n, std::memory_order_relaxed);             // per-slot Deallocate() undoes these
  slot_bytes_in_use_.fetch_add(need, std::memory_order_relaxed);
  runs_.fetch_add(1, std::memory_order_relaxed);
  run_slots_.fetch_add(n, std::memory_order_relaxed);
  *out = p;
  return n;
}

ArenaStats PinnedArena::Stats() const {
  ArenaStats s;
  s.allocs = allocs_.load(std::memory_order_relaxed);
  s.frees = frees_.load(std::memory_order_relaxed);
  s.slot_bytes_in_use = slot_bytes_in_use_.load(std::memory_order_relaxed);
  s.bytes_in_use = s.slot_bytes_in_use + fallback_live_bytes_.load(std::memory_order_relaxed);
  s.fallback_allocs = fallback_allocs_.load(std::memory_order_relaxed);
  s.fallback_bytes = fallback_bytes_.load(std::memory_order_relaxed);
  s.region_bytes = region_bytes_;
  s.classes = classes_.size();
  s.chunks_used = chunks_used_.load(std::memory_order_acquire);
  s.runs = runs_.load(std::memory_order_relaxed);
  s.run_slots = run_slots_.load(std::memory_order_relaxed);
  return s;
}

std::string PinnedArena::Describe() const {
  const ArenaStats s = Stats();
  char buf[320];
  std::snprintf(buf, sizeof buf,
                "region_mb=%llu huge=%d classes=%llu max_class_kb=%zu chunks=%llu/%zu slot_mb=%llu fallback=%llu runs=%llu",
                (unsigned long long)(s.region_bytes >> 20), huge_ ? 1 : 0, (unsigned long long)s.classes,
                max_class_bytes_ >> 10, (unsigned long long)s.chunks_used, num_chunks_,
                (unsigned long long)(s.slot_bytes_in_use >> 20), (unsigned long long)s.fallback_allocs,
                (unsigned long long)s.runs);
  return buf;
}

}  // namespace rdma
