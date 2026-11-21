// harness/common/push_src_plan.h
//
// [push src 2026-09-27] Pure planning for the two ARENA-FREE sources of the rdma_push block-cache
// handoff (MIG_CACHE_PUSH_SRC=stage|pin, serverclient/server_main.cc RelinkCacheHandoffRdmaPush).
// WHY a separate header: the block cache stays exactly as RocksDB allocates it (glibc heap; the
// PinnedArena is excluded from the paper), so the source has to (A) copy the cataloged blocks into
// a small registered staging buffer, or (B) register the heap ranges that hold them per handoff.
// The two geometric decisions behind that -- how the dense destination offsets are cut into
// staging pieces, and which page-aligned heap spans must be registered -- are pure functions of
// {offset, length} / {address, length} and /proc/self/maps text. Keeping them here, with no verbs
// and no RocksDB dependency, lets them be unit-tested on any machine (the cluster is the only place
// the verbs half can run).
//
// Contract with the caller (server_main.cc):
//   * stage: items carry DENSE destination offsets (off[i+1] == off[i] + len[i], catalog order).
//     PlanStagePieces also accepts gaps (the memcpy target is slot + (off - piece.off)), but never
//     overlap or a descending offset.
//   * pin:   the VMAs are the readable+writable mappings of /proc/self/maps (ParseRwVmas), sorted
//     by start and non-overlapping (the kernel prints them that way). Every item must lie fully
//     inside ONE of them; an item that does not is reported (unplaced), never silently dropped --
//     the destination expects every cataloged block.
//   * select (MIG_CACHE_SELECT=file, [sst access stats 2026-10-04]): the destination answers the
//     catalog with the record indices it accepts, in its emission order, and BOTH sides lay those
//     records out densely in the receive region with DenseOffsetsForAccepted (section C) -- the
//     one place the shared geometry is defined, so the two sides cannot drift apart. The
//     destination's own hit density comes from a hit history whose window choice (section D) is
//     also pure.
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <unordered_map>
#include <vector>

namespace push_src_plan {

// ---- (A) stage: cut the catalog into staging pieces -----------------------------------------------
// One piece = the items [first, last) that are memcpy'd into ONE staging slot and land with ONE
// RDMA WRITE at region + off. span = off(last-1) + len(last-1) - off (== bytes when dense).
struct StagePiece {
  size_t first = 0, last = 0;
  uint64_t off = 0;
  uint64_t span = 0;
  uint64_t bytes = 0;   // sum of len over the piece
};

// Greedy: each piece is the LONGEST prefix of the remaining items whose span fits max_span (the
// staging slot size). false + *bad = the index of the first item that breaks the contract: an
// item alone larger than max_span (it could never be staged) or an offset below the previous
// item's end (overlap / not ascending). off_at(i) -> uint64_t, len_at(i) -> uint32_t.
template <class OffAt, class LenAt>
inline bool PlanStagePieces(size_t n, OffAt off_at, LenAt len_at, uint64_t max_span,
                            std::vector<StagePiece>* out, size_t* bad = nullptr) {
  out->clear();
  uint64_t prev_end = 0;
  size_t i = 0;
  while (i < n) {
    StagePiece p;
    p.first = i;
    p.off = static_cast<uint64_t>(off_at(i));
    const uint64_t l0 = static_cast<uint64_t>(len_at(i));
    if ((i > 0 && p.off < prev_end) || l0 > max_span) {
      if (bad) *bad = i;
      return false;
    }
    uint64_t end = p.off + l0;
    p.bytes = l0;
    size_t j = i + 1;
    for (; j < n; ++j) {
      const uint64_t o = static_cast<uint64_t>(off_at(j));
      const uint64_t l = static_cast<uint64_t>(len_at(j));
      if (o < end) {
        if (bad) *bad = j;
        return false;
      }
      if (o + l - p.off > max_span) break;   // item j opens the next piece
      end = o + l;
      p.bytes += l;
    }
    p.last = j;
    p.span = end - p.off;
    prev_end = end;
    out->push_back(p);
    i = j;
  }
  return true;
}

// ---- (B) pin: page-aligned heap spans to register -----------------------------------------------
// A readable+writable mapping [start, end) from /proc/self/maps.
struct Vma {
  uint64_t start = 0, end = 0;
};

// Parses one /proc/self/maps line: "<start>-<end> <perms> <offset> <dev> <inode> [path]", hex
// addresses, perms like "rw-p". false for anything that does not have that shape.
inline bool ParseMapsLine(const std::string& line, uint64_t* start, uint64_t* end, bool* readable,
                          bool* writable) {
  const char* s = line.c_str();
  char* p = nullptr;
  const unsigned long long a = std::strtoull(s, &p, 16);
  if (p == s || *p != '-') return false;
  const char* s2 = p + 1;
  const unsigned long long b = std::strtoull(s2, &p, 16);
  if (p == s2 || *p != ' ' || b <= a) return false;
  ++p;
  if (p[0] == '\0' || p[1] == '\0' || p[2] == '\0' || p[3] == '\0') return false;
  *start = a;
  *end = b;
  *readable = p[0] == 'r';
  *writable = p[1] == 'w';
  return true;
}

// Whole /proc/self/maps text -> its readable+writable mappings, sorted by start. Malformed lines
// are skipped (the kernel never prints one; a test may).
inline std::vector<Vma> ParseRwVmas(const std::string& maps_text) {
  std::vector<Vma> v;
  size_t pos = 0;
  while (pos < maps_text.size()) {
    size_t nl = maps_text.find('\n', pos);
    if (nl == std::string::npos) nl = maps_text.size();
    uint64_t a = 0, b = 0;
    bool r = false, w = false;
    if (ParseMapsLine(maps_text.substr(pos, nl - pos), &a, &b, &r, &w) && r && w) {
      v.push_back(Vma{a, b});
    }
    pos = nl + 1;
  }
  std::sort(v.begin(), v.end(), [](const Vma& x, const Vma& y) { return x.start < y.start; });
  return v;
}

// One registration: [start, end) page-aligned, clipped to its VMA, covering every item placed in
// that VMA (items = how many).
struct PinSpan {
  uint64_t start = 0, end = 0;
  size_t vma = 0;
  size_t items = 0;
};
struct PinPlan {
  static constexpr uint32_t kNoSpan = 0xffffffffu;
  std::vector<PinSpan> spans;          // ascending address, one per VMA holding >= 1 item
  std::vector<uint32_t> item_span;     // per item: index into spans, kNoSpan if unplaced
  size_t unplaced = 0;                 // items not fully inside one rw VMA (pin_skipped)
  size_t first_unplaced = static_cast<size_t>(-1);
  uint64_t bytes = 0;                  // sum of span lengths (pin_mb)
};

// vmas sorted by start and non-overlapping; page a power of two. Items are located by binary
// search (the VMA with the greatest start <= addr); a span is [floor(min addr), ceil(max end))
// of its items, clipped to the VMA (VMA bounds are page aligned, so the clip only matters for a
// caller passing a larger "page"). addr_at(i) -> uint64_t, len_at(i) -> uint32_t.
template <class AddrAt, class LenAt>
inline void BuildPinSpans(const std::vector<Vma>& vmas, size_t n, AddrAt addr_at, LenAt len_at,
                          uint64_t page, PinPlan* plan) {
  plan->spans.clear();
  plan->item_span.assign(n, PinPlan::kNoSpan);
  plan->unplaced = 0;
  plan->first_unplaced = static_cast<size_t>(-1);
  plan->bytes = 0;
  const uint64_t mask = page - 1;
  std::vector<uint32_t> vma_span(vmas.size(), PinPlan::kNoSpan);   // VMA -> span, pass 2
  std::vector<uint64_t> lo(vmas.size(), 0), hi(vmas.size(), 0);    // item extent per VMA
  std::vector<size_t> item_vma(n, static_cast<size_t>(-1));
  // Pass 1: place every item, grow its VMA's extent.
  for (size_t i = 0; i < n; ++i) {
    const uint64_t a = static_cast<uint64_t>(addr_at(i));
    const uint64_t l = static_cast<uint64_t>(len_at(i));
    auto it = std::upper_bound(vmas.begin(), vmas.end(), a,
                               [](uint64_t x, const Vma& v) { return x < v.start; });
    bool ok = l > 0 && a + l > a && it != vmas.begin();
    size_t k = 0;
    if (ok) {
      k = static_cast<size_t>((it - vmas.begin()) - 1);
      ok = a >= vmas[k].start && a + l <= vmas[k].end;
    }
    if (!ok) {
      if (plan->unplaced++ == 0) plan->first_unplaced = i;
      continue;
    }
    item_vma[i] = k;
    if (vma_span[k] == PinPlan::kNoSpan) {
      vma_span[k] = 0;   // "used" marker; real index assigned in pass 2
      lo[k] = a;
      hi[k] = a + l;
    } else {
      lo[k] = std::min(lo[k], a);
      hi[k] = std::max(hi[k], a + l);
    }
  }
  // Pass 2: spans in VMA (= address) order.
  for (size_t k = 0; k < vmas.size(); ++k) {
    if (vma_span[k] == PinPlan::kNoSpan) continue;
    PinSpan s;
    s.vma = k;
    s.start = std::max(vmas[k].start, lo[k] & ~mask);
    s.end = std::min(vmas[k].end, (hi[k] + mask) & ~mask);
    vma_span[k] = static_cast<uint32_t>(plan->spans.size());
    plan->bytes += s.end - s.start;
    plan->spans.push_back(s);
  }
  // Pass 3: item -> span.
  for (size_t i = 0; i < n; ++i) {
    if (item_vma[i] == static_cast<size_t>(-1)) continue;
    const uint32_t si = vma_span[item_vma[i]];
    plan->item_span[i] = si;
    plan->spans[si].items++;
  }
}

// ---- (C) select: dense offsets over the destination's accepted subsequence ------------------
// [sst access stats 2026-10-04] MIG_CACHE_SELECT=file (wire v4, grant mode 0): the destination
// replies to the catalog with the indices of the records it will take, in ITS emission order, and
// the source WRITEs only those. Both sides must place accepted record k at the same byte of the
// receive region, so the layout is a pure function of (accept order, record lengths) that both
// run: off[0] = 0, off[k+1] = off[k] + len(accept[k]); *total = sum of the accepted lengths = the
// region length. The validation lets the source trust a received grant and the destination its
// own list: every index < count and no index twice (a repeated index would alias two copies of one
// block onto two offsets and break "written == n_accept"). false + *bad = the POSITION in `accept`
// of the first offending index; *off / *total are then empty / 0. len_at(record index) -> uint32_t.
template <class LenAt>
inline bool DenseOffsetsForAccepted(const uint32_t* accept, size_t n_accept, uint32_t count,
                                    LenAt len_at, std::vector<uint64_t>* off, uint64_t* total,
                                    size_t* bad = nullptr) {
  off->clear();
  *total = 0;
  off->reserve(n_accept);
  std::vector<bool> seen(count, false);
  for (size_t k = 0; k < n_accept; ++k) {
    const uint32_t idx = accept[k];
    if (idx >= count || seen[idx]) {
      if (bad) *bad = k;
      off->clear();
      *total = 0;
      return false;
    }
    seen[idx] = true;
    off->push_back(*total);
    *total += static_cast<uint64_t>(len_at(idx));
  }
  return true;
}

// ---- (D) select: the destination's own hit history ([sst access stats 2026-10-04]) --------------
// One stats tick of the hit history (server_main.cc FgHitSample is this type).
struct HitSample {
  double t_s = 0.0;            // steady clock, seconds, read right after the tick's counters
  uint64_t db_us = 0;          // engine clock at the tick (the clock of TableReader open times and
                               // of the redirect stamp), read AFTER the tick's counters
  uint64_t cum_hits = 0;       // data-block cache hits so far (process-wide ticker), cumulative
  uint64_t cum_ins_bytes = 0;  // bytes inserted into the block cache so far (data-block ticker +
                               // blocks a cache hand-off landed here), cumulative
};

// The window [*start, *end] (tick indices) the destination's own density is measured over:
//   end   = the last tick with db_us <= cutoff_db_us (the redirect: the moment the arriving files
//           became readable here, so no hit after it enters the window; UINT64_MAX = no cutoff);
//   start = the latest tick with at least `capacity` bytes inserted between it and end -- the most
//           recent full turnover, the horizon the cache's own LRU remembers (*turnover = true) --
//           else the last tick before the first insert of the history (an empty cache serves no
//           hits, and the load phase runs in the same process: only that idle time is cut). A later
//           stretch without inserts is NOT cut: a cache that inserts nothing while serving hits is
//           a warm cache, the hottest signal there is, not idle time.
// false when fewer than two ticks are at or before the cutoff (the caller falls back).
// [2026-10-05] The same window is what a node measures its FILES over (see ReaderWindow below), so
// both sides of a hand-off compare "hits per byte over the time my cache has been remembering".
// H is any random-access container of HitSample (std::deque, std::vector).
template <class H>
inline bool HitWindow(const H& hist, uint64_t cutoff_db_us, uint64_t capacity, size_t* start,
                      size_t* end, bool* turnover) {
  size_t e = hist.size();   // one past the end tick
  while (e > 0 && hist[e - 1].db_us > cutoff_db_us) e--;
  if (e < 2) return false;
  const HitSample& last = hist[e - 1];
  size_t s = 0;
  bool full = false;
  for (size_t k = e - 1; k-- > 0;) {
    // cumulative ticker; the >= keeps a reset from wrapping into a fake turnover
    if (last.cum_ins_bytes >= hist[k].cum_ins_bytes &&
        last.cum_ins_bytes - hist[k].cum_ins_bytes >= capacity) {
      s = k;
      full = true;
      break;
    }
  }
  if (!full) {
    while (s + 2 < e && hist[s + 1].cum_ins_bytes == hist[0].cum_ins_bytes) s++;
  }
  *start = s;
  *end = e - 1;
  *turnover = full;
  return true;
}

// ---- (D2) select: per-reader counters at a tick, and a reader's stats over the window ---------
// [2026-10-05, design decision: one popularity metric on both sides] Every tick the stats thread also
// records each open TableReader's cumulative counters (one table-cache walk per tick: each shard
// mutex briefly, no LRU touch), keyed by file number + open time. At hand-off time a file's rate is
// its counter growth over the node's own window (HitWindow with no cutoff: the last cache turnover),
// not its reader's lifetime average -- a reader opened long ago no longer carries hits from before
// the window, and a hot spot that moved is seen within one turnover.
struct ReaderSample {
  uint64_t file_number = 0;
  uint64_t open_time_micros = 0;
  uint64_t hits = 0;    // fg data-block cache hits since the reader opened
  uint64_t misses = 0;  // fg data-block misses since the reader opened
};
// All readers at one tick, with the engine clock read AFTER the walk (the same db_us as the tick's
// HitSample, so the two histories index the same instants).
struct ReaderTick {
  uint64_t db_us = 0;
  std::vector<ReaderSample> readers;
};
// A reader's counters over the window that starts at `start` (null = no history: whole life).
//   same reader present at the start tick -> observed = hits_now - hits_then, misses likewise,
//     window = now - start.db_us; since_open = false;
//   otherwise (opened after the start tick, or evicted and reopened since) its whole life lies
//     inside the window -> the lookup that opened it (a hit if it ever hit, else a miss) is not an
//     observation of its rate and is excluded; window = its age; since_open = true.
// A counter that went backwards (cannot happen; a reopened reader has a new open time) counts 0.
struct ReaderWindowStats {
  uint64_t observed_hits = 0;
  uint64_t misses = 0;
  uint64_t window_micros = 0;
  bool since_open = true;
};
// `at_start` maps file_number -> the reader's sample at the start tick (built once per snapshot).
template <class R>
inline ReaderWindowStats ReaderWindow(const R& now, uint64_t now_us, const ReaderTick* start,
                                      const std::unordered_map<uint64_t, ReaderSample>* at_start) {
  ReaderWindowStats w;
  if (start != nullptr && at_start != nullptr) {
    const auto it = at_start->find(now.file_number);
    if (it != at_start->end() && it->second.open_time_micros == now.open_time_micros &&
        now_us > start->db_us) {
      w.observed_hits =
          now.fg_data_block_hits >= it->second.hits ? now.fg_data_block_hits - it->second.hits : 0;
      w.misses = now.fg_data_block_misses >= it->second.misses
                     ? now.fg_data_block_misses - it->second.misses : 0;
      w.window_micros = now_us - start->db_us;
      w.since_open = false;
      return w;
    }
  }
  // the lookup that opened the reader was a hit or a miss: exclude it from whichever it was, so
  // observed_hits + misses == lookups - 1 whenever the reader saw any lookup at all
  if (now.fg_data_block_hits > 0) {
    w.observed_hits = now.fg_data_block_hits - 1;
    w.misses = now.fg_data_block_misses;
  } else {
    w.observed_hits = 0;
    w.misses = now.fg_data_block_misses > 0 ? now.fg_data_block_misses - 1 : 0;
  }
  w.window_micros = now_us > now.open_time_micros ? now_us - now.open_time_micros : 0;
  w.since_open = true;
  return w;
}

}  // namespace push_src_plan
