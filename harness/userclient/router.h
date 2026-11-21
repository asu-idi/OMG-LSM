// the harness/userclient/router.h
//
// THE experiment variable: maps a 1-D key (and scan range) to shard(s).
//   HASH      : shard = hash(key) % N        -> point ok, range scatters to ALL N
//   KEY-RANGE : shard = key * N / key_space  -> range hits contiguous 1~2 shards
//
// + migration override (plan §2.1 / §3 = kvrocks-style): a single migrating
// key-group g has a state COPYING/FORBIDDEN/MOVED that overrides the default
// owner. The override is published lock-free (atomic shared_ptr) by the
// coordinator and read on every op by the workers. NO double-read.
// [hot path 2026-10-21] "lock-free" was not true: std::atomic_load(&shared_ptr) is a libstdc++ mutex-pool lock (a few
// global mutexes hashed by the shared_ptr's address), and every op of every worker took it 2-3 times. On cluster B the
// 64 ordered-replay workers spent 65 % of the driver's CPU spinning on the futex hash bucket under those mutexes (perf:
// futex_wake 39 % + futex_wait_setup 26 % in native_queued_spin_lock_slowpath) and the client topped out at ~920K ops/s.
// Publishing happens a few times per migration, so every published snapshot is now kept alive for the Router's lifetime
// and readers load a plain atomic pointer. Both sides stay seq_cst, as atomic_load/atomic_store were, so the COPYING-era
// "register in flight, then re-check the state" barrier keeps the same ordering guarantee.
#pragma once
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace keygroup {

enum class GroupMode { kHash, kKeyRange };

struct ScanTarget { int shard; uint64_t lo; uint64_t hi; };  // sub-range per shard

// splitmix64 — decorrelates adjacent keys so HASH truly scatters geo-neighbors.
inline uint64_t Hash64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ull;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}

// kvrocks migration lifecycle for the (single) migrating key-group g.
enum MigState : int { MIG_NONE = 0, MIG_COPYING = 1, MIG_FORBIDDEN = 2, MIG_MOVED = 3,
                      MIG_RELINK_WINDOW = 4 };  // relink only: writes->dst, reads double-read src+dst

// The migrating key-group. KEY-RANGE: [lo,hi). HASH: bucket(key)=Hash64(key)%B in `buckets`.
struct Mig {
  int state = MIG_NONE;
  int src = -1, dst = -1;
  bool is_range = true;
  uint64_t lo = 0, hi = 0;                 // range form
  uint64_t bucket_B = 0;                    // hash form
  std::vector<uint64_t> buckets;            // hash form: moving buckets (sorted)

  bool Contains(uint64_t key) const {
    if (is_range) return key >= lo && key < hi;
    uint64_t b = Hash64(key) % bucket_B;
    return std::binary_search(buckets.begin(), buckets.end(), b);
  }
};

// result of resolving a PUT's destination under the migration override
struct PutTarget { int shard; bool frozen; bool in_copying; };

class Router {
 public:
  Router(GroupMode mode, int n_shards, uint64_t key_space)
      : mode_(mode), n_(n_shards), ks_(key_space) {}

  GroupMode mode() const { return mode_; }
  int NumShards() const { return n_; }
  uint64_t KeySpace() const { return ks_; }

  // ---- default (stateless) routing ----
  int ShardForKey(uint64_t key) const {
    if (mode_ == GroupMode::kHash) return (int)(Hash64(key) % (uint64_t)n_);
    uint64_t s = (uint64_t)((__uint128_t)key * (uint64_t)n_ / ks_);
    return s >= (uint64_t)n_ ? n_ - 1 : (int)s;
  }

  std::vector<ScanTarget> ShardsForScan(uint64_t lo, uint64_t hi) const {
    std::vector<ScanTarget> out;
    if (hi <= lo) return out;
    if (mode_ == GroupMode::kHash) {
      out.reserve(n_);
      for (int s = 0; s < n_; s++) out.push_back({s, lo, hi});
    } else {
      int s0 = ShardForKey(lo), s1 = ShardForKey(hi - 1);
      for (int s = s0; s <= s1; s++) {
        uint64_t slo = (uint64_t)((__uint128_t)s * ks_ / (uint64_t)n_);
        uint64_t shi = (uint64_t)((__uint128_t)(s + 1) * ks_ / (uint64_t)n_);
        out.push_back({s, std::max(lo, slo), std::min(hi, shi)});
      }
    }
    return out;
  }

  // ---- migration override (coordinator publishes, workers read lock-free) ----
  void MigPublish(std::shared_ptr<const Mig> m) {
    std::lock_guard<std::mutex> lk(pub_mu_);
    keep_mig_.push_back(m);                                // never freed while a reader may hold it
    mig_.store(m.get(), std::memory_order_seq_cst);
  }
  // The snapshot stays valid for the Router's lifetime (callers only test it and read its fields).
  const Mig* MigGet() const { return mig_.load(std::memory_order_seq_cst); }

  // [multi-mig 2026-08-25] Fold a COMPLETED (MOVED) migration into a persistent remap list, so a
  // LATER migration can occupy the single active-override slot while earlier remaps stay routed.
  // Coordinator calls this after the src-drop of each non-final plan entry, BEFORE publishing the
  // next entry's Mig (during the overlap both the active MOVED override and the fold agree on dst,
  // so there is no routing hole). Copy-on-write append, read lock-free like mig_. Single-migration
  // runs never call this => folds_ stays empty => behavior bit-identical.
  void MigFold(const Mig& m) {
    std::lock_guard<std::mutex> lk(pub_mu_);
    const std::vector<Mig>* cur = folds_.load(std::memory_order_seq_cst);
    auto nx = std::make_shared<std::vector<Mig>>(cur ? *cur : std::vector<Mig>{});
    nx->push_back(m);
    nx->back().state = MIG_MOVED;
    keep_folds_.push_back(nx);
    folds_.store(nx.get(), std::memory_order_seq_cst);
  }

  // Resolve a PUT under the override.
  //   in_copying: key is in g and g is COPYING -> caller must also buffer it (coordinator catch-up)
  //   frozen    : g is FORBIDDEN (cutover) -> caller must retry until MOVED
  PutTarget OwnerForPut(uint64_t key) const {
    const Mig* m = mig_.load(std::memory_order_seq_cst);
    if (m && m->state != MIG_NONE && m->Contains(key)) {
      switch (m->state) {
        case MIG_MOVED:         return {m->dst, false, false};
        case MIG_FORBIDDEN:     return {m->src, true,  false};
        case MIG_COPYING:       return {m->src, false, true};   // owner still src; buffer for catch-up
        case MIG_RELINK_WINDOW: return {m->dst, false, false};  // relink: writes go straight to dst (no buffer)
        default: break;
      }
    }
    // [multi-mig] completed folds, last wins (mirrors the server's g_deltas override order)
    if (const std::vector<Mig>* fs = folds_.load(std::memory_order_seq_cst); fs && !fs->empty()) {
      for (auto it = fs->rbegin(); it != fs->rend(); ++it)
        if (it->Contains(key)) return {it->dst, false, false};
    }
    return {ShardForKey(key), false, false};
  }

  // SCAN targets under the override. KEY-RANGE MOVED: carve g's range out to dst.
  // HASH: scan already fans to all N (incl. dst); server read-time bucket filter (D13)
  // drops non-owned keys, so no target change needed.
  std::vector<ScanTarget> ScanTargets(uint64_t lo, uint64_t hi) const {
    auto base = ShardsForScan(lo, hi);
    // carve one range-remap [m.lo,m.hi)->m.dst out of a target list (window => also read src)
    auto carve = [](const std::vector<ScanTarget>& in, const Mig& m, bool window) {
      std::vector<ScanTarget> out;
      for (auto& t : in) {
        uint64_t glo = std::max(t.lo, m.lo), ghi = std::min(t.hi, m.hi);
        if (glo < ghi) {                                   // overlaps migrating group
          if (t.lo < glo) out.push_back({t.shard, t.lo, glo});  // left remainder (default owner)
          if (window) out.push_back({m.src, glo, ghi});         // relink: ALSO read src (double-read)
          out.push_back({m.dst, glo, ghi});                     // group part -> dst
          if (ghi < t.hi) out.push_back({t.shard, ghi, t.hi});  // right remainder
        } else {
          out.push_back(t);
        }
      }
      return out;
    };
    // [multi-mig] completed folds first (all MOVED; carve is idempotent when active == fold)
    if (const std::vector<Mig>* fs = folds_.load(std::memory_order_seq_cst); fs && !fs->empty())
      for (auto& fm : *fs)
        if (fm.is_range) base = carve(base, fm, false);
    const Mig* m = mig_.load(std::memory_order_seq_cst);
    if (!m || !m->is_range) return base;
    const bool moved  = (m->state == MIG_MOVED);
    const bool window = (m->state == MIG_RELINK_WINDOW);  // relink: double-read src+dst
    if (!moved && !window) return base;                   // baselines (COPYING/FORBIDDEN): unchanged
    return carve(base, *m, window);
  }

 private:
  GroupMode mode_;
  int n_;
  uint64_t ks_;
  // [hot path 2026-10-21] published snapshots (owned by keep_*, read through the atomic pointers; see the header)
  std::mutex pub_mu_;                                            // publishers only
  std::vector<std::shared_ptr<const Mig>> keep_mig_;
  std::vector<std::shared_ptr<const std::vector<Mig>>> keep_folds_;
  std::atomic<const Mig*> mig_{nullptr};
  std::atomic<const std::vector<Mig>*> folds_{nullptr};      // [multi-mig] completed migrations (append-only)
};

}  // namespace keygroup
