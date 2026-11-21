#ifndef KEYGROUP_MIGRATION_OWNERSHIP_H
#define KEYGROUP_MIGRATION_OWNERSHIP_H

#include <algorithm>
#include <map>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

namespace keygroup {

// Keep the migration group's hash identical to userclient/router.h Hash64.
inline uint64_t MigrationHash64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ull;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}

struct MigGroup {
  bool is_range = true;
  uint64_t lo = 0, hi = 0;  // Half-open range [lo, hi).
  uint64_t B = 0;
  std::vector<uint64_t> buckets;  // Sorted hash bucket numbers.
  bool owned = false;             // Used only by ownership deltas.

  bool Has(uint64_t key) const {
    if (is_range) return key >= lo && key < hi;
    return B != 0 && std::binary_search(buckets.begin(), buckets.end(),
                                        MigrationHash64(key) % B);
  }
};

// Read visibility follows ownership; physical retention additionally protects
// incoming data until the import commits or aborts. Publish both in ONE
// snapshot: separate snapshots can observe old ownership and a newly released
// import pin, incorrectly deleting a key even when SetOwned(true) precedes
// EndImport().
// [OMG design] The key ranges this instance owns, plus import pins for ranges arriving by migration (docs/DESIGN.md §3).
class MigrationOwnership {
 public:
  MigrationOwnership() : snapshot_(std::make_shared<const Snapshot>()) {}

  bool Owned(uint64_t key, bool default_owned) const {
    auto snapshot = std::atomic_load(&snapshot_);
    return OwnedIn(*snapshot, key, default_owned);
  }

  bool Retained(uint64_t key, bool default_owned) const {
    auto snapshot = std::atomic_load(&snapshot_);
    if (OwnedIn(*snapshot, key, default_owned)) return true;
    for (const auto& incoming : snapshot->incoming) {
      if (incoming.second.Has(key)) return true;
    }
    return false;
  }

  // [double-read copies 2026-10-30] key inside a group whose import is still pinned (BeginImport..EndImport).
  bool Importing(uint64_t key) const {
    auto snapshot = std::atomic_load(&snapshot_);
    for (const auto& incoming : snapshot->incoming) {
      if (incoming.second.Has(key)) return true;
    }
    return false;
  }
  bool HasImports() const { return has_imports_.load(std::memory_order_acquire); }

  // [ownership 2026-11-05] The retained key ranges as text ("lo:hi;lo:hi;...", half-open, sorted, disjoint) for a remote
  // compaction: the default range [def_lo, def_hi) with the deltas applied in order (last wins) plus every pinned import.
  // Empty string when a delta or pin is not a key range (hash groups): the caller then sends no remote filter.
  std::string RetainedRangesText(uint64_t def_lo, uint64_t def_hi) const {
    auto snapshot = std::atomic_load(&snapshot_);
    std::map<uint64_t, uint64_t> set;   // lo -> hi, disjoint
    auto add = [&](uint64_t lo, uint64_t hi) {
      if (hi <= lo) return;
      auto it = set.lower_bound(lo);
      if (it != set.begin()) { auto pv = std::prev(it); if (pv->second >= lo) { lo = pv->first; hi = std::max(hi, pv->second); set.erase(pv); } }
      it = set.lower_bound(lo);
      while (it != set.end() && it->first <= hi) { hi = std::max(hi, it->second); it = set.erase(it); }
      set[lo] = hi;
    };
    auto remove = [&](uint64_t lo, uint64_t hi) {
      if (hi <= lo) return;
      auto it = set.lower_bound(lo);
      if (it != set.begin()) { auto pv = std::prev(it); if (pv->second > lo) { const uint64_t plo = pv->first, phi = pv->second; set.erase(pv); if (plo < lo) set[plo] = lo; if (phi > hi) set[hi] = phi; } }
      it = set.lower_bound(lo);
      while (it != set.end() && it->first < hi) { const uint64_t ihi = it->second; it = set.erase(it); if (ihi > hi) set[hi] = ihi; }
    };
    add(def_lo, def_hi);
    for (const auto& d : snapshot->deltas) {
      if (!d.is_range) return std::string();
      if (d.owned) add(d.lo, d.hi); else remove(d.lo, d.hi);
    }
    for (const auto& in : snapshot->incoming) {
      if (!in.second.is_range) return std::string();
      add(in.second.lo, in.second.hi);
    }
    std::string out;
    for (const auto& kv : set) { out += std::to_string(kv.first) + ":" + std::to_string(kv.second) + ";"; }
    return out;
  }

  // Keep the normal GET path free of atomic shared_ptr's internal lock before
  // the first ownership change or import. The gate is monotonic and follows
  // publication, so reads cannot expose imported data before it is owned.
  bool NeedsReadFilter() const {
    return read_filter_required_.load(std::memory_order_acquire);
  }

  void SetOwned(const MigGroup& group, bool owned) {
    std::lock_guard<std::mutex> lock(write_mu_);
    auto next = CopySnapshot();
    MigGroup delta = group;
    delta.owned = owned;
    next->deltas.push_back(std::move(delta));
    Publish(std::move(next));
    read_filter_required_.store(true, std::memory_order_release);
  }

  // Register before any incoming file or catch-up write becomes compactable.
  // Tokens identify individual imports, including concurrent overlapping ones.
  uint64_t BeginImport(const MigGroup& group) {
    std::lock_guard<std::mutex> lock(write_mu_);
    if (next_token_ == 0) throw std::overflow_error("import token exhausted");
    auto next = CopySnapshot();
    const uint64_t token = next_token_++;
    next->incoming.emplace_back(token, group);
    Publish(std::move(next));
    read_filter_required_.store(true, std::memory_order_release);
    has_imports_.store(true, std::memory_order_release);
    return token;
  }

  // Commit with SetOwned(group, true) BEFORE releasing the token. An abort only
  // releases its token, allowing later compaction to collect unowned data.
  void EndImport(uint64_t token) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lock(write_mu_);
    auto next = CopySnapshot();
    auto& incoming = next->incoming;
    incoming.erase(std::remove_if(incoming.begin(), incoming.end(),
                                  [token](const auto& entry) {
                                    return entry.first == token;
                                  }),
                   incoming.end());
    const bool any = !incoming.empty();
    Publish(std::move(next));
    has_imports_.store(any, std::memory_order_release);
  }

 private:
  struct Snapshot {
    std::vector<MigGroup> deltas;
    std::vector<std::pair<uint64_t, MigGroup>> incoming;
  };

  static bool OwnedIn(const Snapshot& snapshot, uint64_t key,
                      bool default_owned) {
    // Last matching delta wins.
    for (auto it = snapshot.deltas.rbegin(); it != snapshot.deltas.rend();
         ++it) {
      if (it->Has(key)) return it->owned;
    }
    return default_owned;
  }

  std::shared_ptr<Snapshot> CopySnapshot() const {
    return std::make_shared<Snapshot>(*std::atomic_load(&snapshot_));
  }

  void Publish(std::shared_ptr<Snapshot> next) {
    std::atomic_store(&snapshot_,
                      std::shared_ptr<const Snapshot>(std::move(next)));
  }

  std::shared_ptr<const Snapshot> snapshot_;
  std::mutex write_mu_;
  uint64_t next_token_ = 1;
  std::atomic<bool> read_filter_required_{false};
  std::atomic<bool> has_imports_{false};   // [double-read copies 2026-10-30]
};

// Connection lifetime owns the pin: malformed frames, failed replies, and
// disconnects all release it through the same cleanup path.
class ImportGuard {
 public:
  explicit ImportGuard(MigrationOwnership& ownership) : ownership_(ownership) {}
  ImportGuard(const ImportGuard&) = delete;
  ImportGuard& operator=(const ImportGuard&) = delete;
  ~ImportGuard() { Reset(); }

  bool Begin(const MigGroup& group) {
    if (token_ != 0) return false;
    token_ = ownership_.BeginImport(group);
    return true;
  }

  void Reset() {
    if (token_ == 0) return;
    ownership_.EndImport(token_);
    token_ = 0;
  }

 private:
  MigrationOwnership& ownership_;
  uint64_t token_ = 0;
};

}  // namespace keygroup

#endif  // KEYGROUP_MIGRATION_OWNERSHIP_H
