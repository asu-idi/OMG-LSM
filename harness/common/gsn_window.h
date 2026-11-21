// harness/common/gsn_window.h
//
// [gsn window 2026-09-28] Pure arithmetic of the relink GSN window (design of 2026-09-28).
// WHY: the relink layout used to BORROW sequence numbers at/below the destination's latest seqno
// (base = dst latest; block = base; relinked files below it, clamped to 0). The block then shared
// the number `base` with the destination's own latest write (two single-point L0 files [base,base]
// in one L0 bucket = Corruption at the flush install, version_builder.cc L0 check), and on a
// never-written destination (base 0) the block tied with the first redirected write and every
// relinked file clamped to GSN 0. Now the destination RESERVES a fresh window of W seqnos ABOVE its
// current sequence (OP_MIG_GETSEQ_RELINK: one WriteBatch of W sentinel Deletes through the normal
// write path) and the whole relink layout lives inside that window; nothing shares a number with
// destination data, and an empty destination starts at 1.
//
// No RocksDB, no sockets: the server (serverclient/server_main.cc) calls these, and they can be
// unit-tested on any machine.
//
//   window  [lo .............................................. top]    (W = top - lo + 1 seqnos)
//            ^ lowest assignable GSN             base = top-1 ^   ^ sentinel's surviving tombstone
//   layout (offsets BELOW base):  block = base - 0;  L0 file j (0 = newest) = base - (1 + j);
//                                 L1+ file of level l = base - (1 + R + l - 1) = base - (R + l)
//   fits iff  R + deepest_level <= W - 2   (R = relinked L0 files; deepest_level = 0 when no L1+)
#pragma once
#include <cstdint>
#include <limits>

namespace gsn_window {

// Sanity cap on W. Today's cells: W = 136. A configuration that yields more than this (e.g. a
// level0_stop_writes_trigger that RocksDB sanitized to INT_MAX) is REFUSED by the destination
// (reply 0/0 -> the coordinator aborts), never written as a giant batch.
constexpr uint64_t kMaxWindowSlots = 1u << 16;

// R_max = (level0_stop_writes_trigger + max_write_buffer_number) * max(1, l0_bucket_count).
// The stop trigger is PER BUCKET under BucketLSM (column_family.cc: the stall reads the max
// per-bucket L0 count), + max_write_buffer_number for flushes already running when the stop
// engaged. Negative inputs count as 0; overflow saturates to UINT64_MAX (then WindowSlots > cap).
inline uint64_t L0SlotBound(int64_t l0_stop, int64_t max_write_buffer_number, uint64_t l0_buckets) {
  const uint64_t s = l0_stop > 0 ? static_cast<uint64_t>(l0_stop) : 0;
  const uint64_t w = max_write_buffer_number > 0 ? static_cast<uint64_t>(max_write_buffer_number) : 0;
  const uint64_t b = l0_buckets > 1 ? l0_buckets : 1;
  const uint64_t kMax = std::numeric_limits<uint64_t>::max();
  if (s > kMax - w) return kMax;
  const uint64_t per_bucket = s + w;
  if (per_bucket != 0 && b > kMax / per_bucket) return kMax;
  return per_bucket * b;
}

// W = R_max + L + 2, L = num_levels - 1 (one slot per L1+ level), +2 = the memtable block + the
// top slot (sentinel). Saturates to UINT64_MAX on overflow.
inline uint64_t WindowSlots(int64_t l0_stop, int64_t max_write_buffer_number, uint64_t l0_buckets,
                            int64_t num_levels) {
  const uint64_t r = L0SlotBound(l0_stop, max_write_buffer_number, l0_buckets);
  const uint64_t l = num_levels > 1 ? static_cast<uint64_t>(num_levels - 1) : 0;
  const uint64_t kMax = std::numeric_limits<uint64_t>::max();
  if (r > kMax - l - 2) return kMax;
  return r + l + 2;
}

// A reservable W: at least the block + the sentinel, at most kMaxWindowSlots, and small enough to
// be the count of one WriteBatch (uint32).
inline bool WindowSlotsOk(uint64_t w) { return w >= 2 && w <= kMaxWindowSlots; }

struct Window {
  uint64_t lo = 0;    // first seqno of the reservation = the lowest GSN a relinked file may take
  uint64_t top = 0;   // lo + W - 1: the sentinel batch's last (surviving) tombstone
  uint64_t base = 0;  // top - 1 = lo + W - 2: the memtable block's seqno
};

// first = the reservation batch's first seqno (WriteBatch rep header after db->Write).
inline bool WindowFromFirst(uint64_t first, uint64_t w, Window* out) {
  if (out == nullptr || first == 0 || w < 2) return false;
  if (first > std::numeric_limits<uint64_t>::max() - (w - 1)) return false;
  out->lo = first;
  out->top = first + w - 1;
  out->base = out->top - 1;
  return true;
}

// Post-write sanity of a reservation: the batch carried exactly W records, got a real first seqno,
// and the DB's latest sequence covers all of them. (Contiguity itself is RocksDB's: one batch is
// assigned one run of count consecutive seqnos, provided no seq_per_batch / pipelined / unordered
// write mode is on -- the caller documents that.)
inline bool ReservationSane(uint64_t first, uint64_t batch_count, uint64_t w, uint64_t latest) {
  if (first == 0 || batch_count != w || w < 2) return false;
  if (first > std::numeric_limits<uint64_t>::max() - (w - 1)) return false;
  return latest >= first + w - 1;
}

// ---- source-side layout (ExportRelink) --------------------------------------------------------
// The pair the coordinator forwards must describe a window: 1 <= window_lo <= base.
inline bool BaseWindowValid(uint64_t base, uint64_t window_lo) {
  return window_lo >= 1 && base >= window_lo;
}
// Offsets below base (0 = the block).
inline uint64_t L0Offset(uint64_t j) { return 1 + j; }                       // j = 0 is the newest L0
inline uint64_t L1PlusOffset(uint64_t r, uint64_t level) { return r + level; }  // 1 + R + (level - 1)

// Seqno slots at/below base inside the window (the block's slot included) = W - 1 for a window
// reserved with W; 0 for an invalid pair.
inline uint64_t SlotsAvailable(uint64_t base, uint64_t window_lo) {
  return BaseWindowValid(base, window_lo) ? base - window_lo + 1 : 0;
}
// Slots the layout needs at/below base: the block + R L0 files + one per level down to the deepest
// handed-off level (deepest_level = 0 when no L1+ file moves). Saturates on overflow.
inline uint64_t SlotsNeeded(uint64_t r, uint64_t deepest_level) {
  const uint64_t kMax = std::numeric_limits<uint64_t>::max();
  if (r > kMax - 1 - deepest_level) return kMax;
  return 1 + r + deepest_level;
}
// The FAIL-CLOSED test: an assigned GSN is usable only if it is inside the window.
inline bool LowestGsnFits(uint64_t lowest_gsn, uint64_t window_lo) {
  return window_lo >= 1 && lowest_gsn >= window_lo;
}
// One GSN of the layout: base - off, or false if that would leave the window (or underflow).
inline bool GsnAt(uint64_t base, uint64_t off, uint64_t window_lo, uint64_t* gsn) {
  if (!BaseWindowValid(base, window_lo) || off > base) return false;
  const uint64_t g = base - off;
  if (!LowestGsnFits(g, window_lo)) return false;
  if (gsn != nullptr) *gsn = g;
  return true;
}
// Whole-layout check, run BEFORE any registration: the lowest assigned GSN
// base - (R + deepest_level) must be >= window_lo  <=>  SlotsNeeded <= SlotsAvailable.
inline bool LayoutFits(uint64_t base, uint64_t window_lo, uint64_t r, uint64_t deepest_level,
                       uint64_t* need = nullptr, uint64_t* have = nullptr) {
  const uint64_t n = SlotsNeeded(r, deepest_level);
  const uint64_t h = SlotsAvailable(base, window_lo);
  if (need != nullptr) *need = n;
  if (have != nullptr) *have = h;
  if (!BaseWindowValid(base, window_lo)) return false;
  return n <= h;
}

}  // namespace gsn_window
