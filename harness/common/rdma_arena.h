// harness/common/rdma_arena.h
//
// PinnedArena: a rocksdb::MemoryAllocator whose payloads live in ONE mmap'd, huge-page-advised,
// pre-touched region that the process registers pinned with the NIC once at startup
// (RdmaDevice::RegisterArena). Plugged into LRUCacheOptions::memory_allocator so every block-cache
// data-block payload (BlockContents::allocation via AllocateBlock(size, allocator)) is remotely
// READable through a single rkey with no page fault and no prefetch. [warmup insert 2026-09-23]
// The same slots are the zero-copy landing zone on the DESTINATION: the handoff receiver
// AllocateBlock()s a slot per incoming block, the RDMA READ/WRITE lands in it, and the block cache
// takes ownership (InsertWarmupDataBlockOwned) -- so warmed blocks are arena-resident too and this
// node can ship them when it is the source later (rdma_push registers the arena REMOTE_WRITE).
//
// WHY (measured 2026-09-23, node53 -> node54, 200k scattered 4 KiB blocks = 819 MB):
//   * implicit ODP over the heap is unusable for a handoff: PREFETCH|FLUSH makes the pull itself
//     0.10 s but the prefetch costs 4.1-4.3 s (~22 us per block); no prefetch -> 22 s pull
//     (~110 us first-touch NIC fault per block); the async prefetch variants (no FLUSH / NO_FAULT)
//     return in 20-70 ms but the pull then takes 2.9-3.2 s, i.e. exactly the TCP push's time.
//   * transparent huge pages behind the region change NOTHING for ODP: the cost is per touched
//     range, not per page.
//   * a region registered PINNED with REMOTE_READ instead: ibv_reg_mr takes 0.030-0.048 s for
//     3.3 GB when THP-backed (0.6 s with 4 KiB pages) and the pull then runs at 10.7 GB/s
//     (0.077 s for the 200k blocks) with no prefetch at all; ib_read_bw reference 10.5 GB/s.
// So the payloads must be allocated from a region that is (a) contiguous, so one ibv_reg_mr covers
// it, (b) THP-backed, so that registration is cheap, and (c) already committed, so the NIC never
// allocates. The allocator below is the piece that puts the cache's bytes there.
//
// Baseline-performance contract (the arena must not slow RocksDB down when no migration runs):
//   * miss path = size-class free-list pop/push under a per-class std::mutex (RocksDB does at most
//     ~100k block allocations per second per node, far below what a contended mutex costs);
//   * no per-slot header: the payload stays byte-exact at the returned pointer (the destination
//     READs [p, p+len) verbatim); the class of a pointer is derived from a chunk table indexed by
//     (p - base) / kChunkBytes, so Deallocate/UsableSize are O(1) and lock-free;
//   * UsableSize returns the slot size, so the cache is charged what is really consumed;
//   * switchable by the caller (server_main: MIG_CACHE_ARENA env) so a G0 A/B can measure it.
//
// Size classes: 64 B steps up to 8 KiB (128 classes), 512 B steps up to 64 KiB (112), then 16 KiB
// steps up to max_class_bytes (default 8 MiB; 508 more). Larger requests fall back to malloc:
// counted, never inside the region (Contains() is false), so the catalog skips them. Each class
// carves 8 MiB chunks out of a bump pointer on demand; a chunk whose last live slot is returned
// goes back to a shared pool (see Chunk below).
// [push gather 2026-09-23] AllocateRun() hands out n CONSECUTIVE slots of one class from one
// chunk's bump area, so the rdma_push source can land a whole run of same-class blocks with ONE
// SGE gather-WRITE (segment k at base + k*cls); ClassBytes(len) is the class both peers agree on.
//
// Compiles on Linux (real) and passes a macOS -fsyntax-only check (MADV_HUGEPAGE/MAP_NORESERVE are
// given fallback values under #ifndef); the verbs registration itself lives in rdma_peer.{h,cc}.
// Define RDMA_ARENA_NO_ROCKSDB to build the class against a tiny stand-in base instead of
// rocksdb::MemoryAllocator (for tools that must link without librocksdb; same vtable shape).
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <algorithm>
#include <vector>

#ifndef RDMA_ARENA_NO_ROCKSDB
#include "rocksdb/memory_allocator.h"
#endif

namespace rdma {

#ifdef RDMA_ARENA_NO_ROCKSDB
// Stand-in with the same virtuals as rocksdb::MemoryAllocator so PinnedArena's body is identical.
class ArenaAllocatorBase {
 public:
  virtual ~ArenaAllocatorBase() {}
  virtual void* Allocate(size_t size) = 0;
  virtual void Deallocate(void* p) = 0;
  virtual size_t UsableSize(void* /*p*/, size_t allocation_size) const { return allocation_size; }
  virtual const char* Name() const = 0;
};
#else
using ArenaAllocatorBase = rocksdb::MemoryAllocator;
#endif

struct ArenaStats {
  uint64_t allocs = 0;              // cumulative Allocate() calls served from the region
  uint64_t frees = 0;               // cumulative Deallocate() calls of region slots
  uint64_t bytes_in_use = 0;        // slot bytes + live fallback bytes currently allocated
  uint64_t slot_bytes_in_use = 0;   // region slot bytes currently allocated (== what the cache is charged)
  uint64_t fallback_allocs = 0;     // cumulative malloc fallbacks (oversized request or region exhausted)
  uint64_t fallback_bytes = 0;      // cumulative bytes handed out by those fallbacks
  uint64_t region_bytes = 0;        // mmap'd region size (rounded up to whole chunks)
  uint64_t classes = 0;             // number of size classes
  uint64_t chunks_used = 0;         // chunks carved so far (extra; not in the base contract)
  uint64_t runs = 0;                // [push gather 2026-09-23] cumulative AllocateRun() calls served
  uint64_t run_slots = 0;           // slots handed out by those runs (also counted in allocs)
};

class PinnedArena : public ArenaAllocatorBase {
 public:
  // Three tiers of size classes. RocksDB asks for block_size + 5 B trailer (4101 B for a 4 KiB
  // data block, up to ~5.1 KiB with 1 KiB records), so the finest tier is 64 B steps up to 8 KiB:
  // the LRU is charged UsableSize() = the slot, and a 512 B step would have charged 4608 B for a
  // 4101 B block, i.e. ~11% fewer blocks per cache_mb than glibc's malloc_usable_size (4104 B) --
  // an allocator-induced capacity difference that would confound every arena-vs-malloc A/B.
  // 8 MiB chunks (not 32) keep the per-class tail waste small when ~20 neighbouring classes are hot.
  static constexpr size_t kChunkBytes = size_t(8) << 20;   // one class per chunk
  static constexpr size_t kHugeBytes = size_t(2) << 20;    // THP granularity; region alignment
  static constexpr size_t kTinyStep = 64;                  // class step below kTinyMax
  static constexpr size_t kTinyMax = size_t(8) << 10;
  static constexpr size_t kSmallStep = 512;                // class step from kTinyMax to kSmallMax
  static constexpr size_t kSmallMax = size_t(64) << 10;
  static constexpr size_t kLargeStep = size_t(16) << 10;   // class step from kSmallMax up to max class
  // Default max class = one chunk: an SST written from a 1 GiB memtable has a ~5 MB index block,
  // and every block the engine reads through the cache allocator must get a slot, or it falls
  // back to malloc (2026-09-23: the first smoke run's two fallbacks were followed by a heap
  // corruption crash 2 s later; keeping everything in the region also keeps it RDMA-readable).
  static constexpr size_t kDefaultMaxClassBytes = size_t(8) << 20;

  // Reserve region_bytes (rounded up to whole chunks; mmap PROT_READ|WRITE,
  // MAP_PRIVATE|ANONYMOUS|NORESERVE, 2 MiB aligned), madvise(MADV_HUGEPAGE) when huge, and
  // pre-touch it so RSS is committed up front (it is the cache's memory anyway) and a later pinned
  // registration is a fast get_user_pages walk that never allocates under the NIC. Fails (err) on
  // mmap failure or region_bytes == 0. max_class_bytes must be a multiple of kLargeStep.
  static std::shared_ptr<PinnedArena> Create(size_t region_bytes, bool huge, std::string* err,
                                             size_t max_class_bytes = kDefaultMaxClassBytes);
  ~PinnedArena() override;
  PinnedArena(const PinnedArena&) = delete;
  PinnedArena& operator=(const PinnedArena&) = delete;

  void* Allocate(size_t size) override;   // slot >= size from the region, or malloc fallback
  void Deallocate(void* p) override;      // pushes the slot back (fallback -> free)
  // Slot size for a region pointer (the honest charge); allocation_size for a fallback pointer.
  size_t UsableSize(void* p, size_t allocation_size) const override;
  const char* Name() const override { return "PinnedArena"; }
  // [push gather 2026-09-23] The slot size (class) a request of len bytes gets, i.e. exactly
  // UsableSize(Allocate(len)) for a region slot; 0 when len exceeds the max class (malloc
  // fallback). Depends only on the compile-time class table + max_class_bytes, so two peers built
  // from the same commit with the default max class compute the same value from a record's len.
  size_t ClassBytes(size_t len) const;
  // [push gather 2026-09-23] n CONSECUTIVE slots of class cls_bytes (a value ClassBytes() returns)
  // from the bump area of ONE chunk: *out = base, slots at base + k*cls_bytes. If the class's top
  // partial chunk cannot fit n untouched slots a fresh chunk is taken (pool, else grow) and the run
  // is carved there; never a partial run across two chunks. Returns n, or 0 on exhaustion / n >
  // slots per chunk / cls_bytes not a class (no malloc fallback: the caller needs arena addresses).
  // The slots are ordinary slots afterwards: Deallocate() each individually (free-list recycling),
  // UsableSize() = cls_bytes, Contains() true. Counted in allocs/slot_bytes_in_use like n
  // Allocate() calls, plus runs/run_slots.
  size_t AllocateRun(size_t cls_bytes, size_t n, void** out);

  bool Contains(const void* p) const {
    const uintptr_t u = reinterpret_cast<uintptr_t>(p);
    return u >= base_u_ && u < base_u_ + region_bytes_;
  }
  const void* base() const { return base_; }
  size_t size() const { return region_bytes_; }
  bool huge() const { return huge_; }
  size_t max_class_bytes() const { return max_class_bytes_; }
  ArenaStats Stats() const;
  // One line for banners: "region_mb=N huge=1 classes=C chunks=U/T slot_mb=S fallback=F".
  std::string Describe() const;

 private:
  PinnedArena() = default;
  bool Init(size_t region_bytes, bool huge, size_t max_class_bytes, std::string* err);
  // size -> class index, or -1 when size > max_class_bytes_.
  int ClassOf(size_t size) const;
  size_t SlotBytesOfClass(int cls) const;   // class index -> slot size (was ClassBytes(int) until 2026-09-23)
  // Chunk table entry for a region pointer (kNoClass if the chunk has not been carved yet).
  uint16_t ClassOfPointer(const void* p) const;
  // Fallback allocations carry a 16-byte header {size} so Deallocate can account them; the region
  // slots carry nothing (byte-exact payload).
  void* FallbackAllocate(size_t size);

  static constexpr uint16_t kNoClass = 0xFFFF;

  // Slab per chunk (jemalloc-run style). The first smoke run (2026-09-23) exhausted a 2.5 GiB
  // region while only 1.78 GiB of slots were live: with one free list per class, a chunk that
  // filled up with one block size during the load stayed pinned to that class after its blocks
  // were freed, and blocks of the neighbouring sizes the steady state prefers could not reuse it
  // (~780 MiB stranded, 950k malloc fallbacks that the RDMA pull cannot read). So free slots are
  // tracked per chunk, and a chunk whose last live slot is returned goes back to the shared pool
  // for any class (a class always keeps its last chunk to avoid carve/recycle ping-pong).
  struct Chunk {                     // touched only under the owning class's mutex
    void* free_head = nullptr;       // intrusive singly-linked list of returned slots in this chunk
    uint8_t* bump = nullptr;         // next never-handed-out slot
    uint8_t* bump_end = nullptr;     // end of the usable part of the chunk (whole slots only)
    uint32_t live = 0;               // slots handed out and not yet returned
    bool in_partial = false;         // listed in its class's partial stack
  };
  struct Class {
    std::mutex mu;
    size_t bytes = 0;                // slot size
    uint32_t nchunks = 0;            // chunks currently owned by this class
    std::vector<uint32_t> partial;   // owned chunks with at least one free slot (stack; top = hot)
  };

  uint8_t* base_ = nullptr;
  uintptr_t base_u_ = 0;
  size_t region_bytes_ = 0;
  size_t map_len_ = 0;               // what to munmap (region + alignment slop)
  uint8_t* map_ = nullptr;
  bool huge_ = false;
  size_t max_class_bytes_ = kDefaultMaxClassBytes;
  size_t num_chunks_ = 0;
  std::vector<std::unique_ptr<Class>> classes_;
  // Chunk table: one atomic class id per 32 MiB chunk, sized at Create; written once (release)
  // under carve_mu_ when the chunk is carved, read lock-free (acquire) by Deallocate/UsableSize.
  std::unique_ptr<std::atomic<uint16_t>[]> chunk_class_;
  std::vector<Chunk> chunks_;              // per-chunk slab state, sized num_chunks_ at Init
  std::mutex carve_mu_;                    // guards chunks_used_ (bump) and free_chunks_ (recycled)
  std::atomic<size_t> chunks_used_{0};     // never-carved chunks start at this index
  std::vector<uint32_t> free_chunks_;      // recycled chunk indices, reusable by any class
  std::atomic<uint64_t> chunk_recycles_{0};
  std::atomic<bool> exhausted_logged_{false};
  std::atomic<bool> run_exhausted_logged_{false};   // [review 2026-09-23] AllocateRun's own once-flag
  // Fallback registry: every malloc-backed pointer handed out is recorded so Deallocate can tell a
  // real fallback from a foreign pointer instead of trusting a header in front of it.
  mutable std::mutex fb_mu_;
  std::unordered_map<void*, size_t> fallbacks_;
  std::atomic<uint64_t> fallback_logged_{0};

  std::atomic<uint64_t> allocs_{0}, frees_{0}, slot_bytes_in_use_{0}, fallback_live_bytes_{0},
      fallback_allocs_{0}, fallback_bytes_{0};
  std::atomic<uint64_t> runs_{0}, run_slots_{0};   // [push gather 2026-09-23]
};

}  // namespace rdma
