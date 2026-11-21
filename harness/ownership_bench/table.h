#ifndef OWNERSHIP_BENCH_TABLE_H_
#define OWNERSHIP_BENCH_TABLE_H_

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace ownershipbench_impl {

// The wire format is identical in every mode. Only the table key differs.
enum class Mode { kNoop, kGlobalPath, kStripedPath, kStripedId };

inline const char* ModeName(Mode mode) {
  switch (mode) {
    case Mode::kNoop: return "noop";
    case Mode::kGlobalPath: return "global_path";
    case Mode::kStripedPath: return "striped_path";
    case Mode::kStripedId: return "striped_id";
  }
  return "unknown";
}

struct FileId {
  uint64_t run = 0;
  uint32_t origin = 0;  // Immutable creator shard, not the current owner.
  uint64_t file = 0;

  bool operator==(const FileId& other) const {
    return run == other.run && origin == other.origin && file == other.file;
  }
};

inline bool ParseDecimal(std::string_view path, size_t* pos, uint64_t max,
                         uint64_t* value) {
  const size_t begin = *pos;
  uint64_t parsed = 0;
  while (*pos < path.size() && path[*pos] >= '0' && path[*pos] <= '9') {
    const uint64_t digit = static_cast<uint64_t>(path[*pos] - '0');
    if (parsed > (max - digit) / 10) return false;
    parsed = parsed * 10 + digit;
    ++*pos;
  }
  if (*pos == begin || (*pos - begin > 1 && path[begin] == '0')) return false;
  *value = parsed;
  return true;
}

inline bool ParseFileId(std::string_view path, FileId* id) {
  constexpr std::string_view kPrefix = "/ownership_bench/run_";
  constexpr std::string_view kShard = "/shard_";
  constexpr std::string_view kSuffix = ".sst";
  if (path.substr(0, kPrefix.size()) != kPrefix) return false;
  size_t pos = kPrefix.size();
  uint64_t run = 0, origin = 0, file = 0;
  if (!ParseDecimal(path, &pos, std::numeric_limits<uint64_t>::max(), &run) ||
      path.substr(pos, kShard.size()) != kShard) return false;
  pos += kShard.size();
  if (!ParseDecimal(path, &pos, std::numeric_limits<uint32_t>::max(), &origin) ||
      pos >= path.size() || path[pos] != '/') return false;
  ++pos;
  if (!ParseDecimal(path, &pos, std::numeric_limits<uint64_t>::max(), &file) ||
      path.substr(pos) != kSuffix) return false;
  *id = FileId{run, static_cast<uint32_t>(origin), file};
  return true;
}

inline uint64_t Mix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

struct FileIdHash {
  size_t operator()(const FileId& id) const {
    uint64_t hash = Mix64(id.run);
    hash = Mix64(hash ^ static_cast<uint64_t>(id.origin));
    return static_cast<size_t>(Mix64(hash ^ id.file));
  }
};

struct Mutation {
  std::string_view path;  // Caller keeps the backing string alive through ApplyBatch.
  uint32_t owner = 0;
  uint32_t action = 0;    // protobuf REGISTER=1, UNREGISTER=2.
};

struct BatchResult {
  uint64_t applied = 0;
  uint64_t registered = 0;
  uint64_t unregistered = 0;
  uint64_t duplicates = 0;
  uint64_t missing = 0;
  uint64_t invalid = 0;
  uint64_t gc_decisions = 0;
  uint64_t lock_wait_ns = 0;
  uint64_t lock_hold_ns = 0;
};

struct FileState {
  std::string path;
  std::vector<uint32_t> owners;
};

struct Snapshot {
  uint64_t files = 0;
  uint64_t refs = 0;
  uint64_t batches = 0;
  uint64_t mutations = 0;
  uint64_t registered = 0;
  uint64_t unregistered = 0;
  uint64_t duplicates = 0;
  uint64_t missing = 0;
  uint64_t invalid = 0;
  uint64_t gc_decisions = 0;
  uint64_t lock_wait_ns = 0;
  uint64_t lock_hold_ns = 0;
  uint64_t handler_ns = 0;
  std::vector<FileState> states;
};

// Benchmark table only: no HDFS I/O, persisted log, tombstones, retry protocol,
// or atomic transaction across partitions. REGISTER/UNREGISTER are set changes.
// Inspect is intended to run only when writers are quiescent.
class Table {
 public:
  Table(Mode mode, uint32_t requested_partitions, size_t reserve_files = 0)
      : mode_(mode),
        partition_count_(mode == Mode::kNoop ? 0 :
                         mode == Mode::kGlobalPath ? 1 : requested_partitions) {
    if ((mode_ == Mode::kStripedPath || mode_ == Mode::kStripedId) &&
        partition_count_ == 0) {
      throw std::invalid_argument("striped modes need at least one partition");
    }
    if (partition_count_ == 0) return;
    partitions_.reset(new Partition[partition_count_]);
    const size_t per_partition = reserve_files / partition_count_ +
                                 (reserve_files % partition_count_ != 0);
    for (uint32_t i = 0; i < partition_count_; ++i) {
      if (mode_ == Mode::kStripedId) {
        partitions_[i].ids.reserve(per_partition);
      } else {
        partitions_[i].paths.reserve(per_partition);
      }
    }
  }

  Mode mode() const { return mode_; }
  uint32_t partition_count() const { return partition_count_; }

  BatchResult ApplyBatch(const std::vector<Mutation>& mutations) {
    BatchResult result;
    if (mode_ == Mode::kNoop) {
      for (const Mutation& m : mutations) {
        if (m.path.empty() || (m.action != 1 && m.action != 2)) {
          ++result.invalid;
        } else {
          ++result.applied;
          if (m.action == 1) ++result.registered;
          else ++result.unregistered;
        }
      }
      RecordBatch(mutations.size(), result);
      return result;
    }

    // Grouping preserves input order for each file because a file always hashes
    // to the same partition. Partitions are then visited in ascending order.
    std::vector<std::vector<Prepared>> groups(partition_count_);
    for (const Mutation& m : mutations) {
      if (m.path.empty() || (m.action != 1 && m.action != 2)) {
        ++result.invalid;
        continue;
      }
      Prepared op;
      op.mutation = &m;
      uint32_t index = 0;
      if (mode_ == Mode::kStripedId) {
        if (!ParseFileId(m.path, &op.id)) {
          ++result.invalid;
          continue;
        }
        index = static_cast<uint32_t>(FileIdHash{}(op.id) % partition_count_);
      } else if (mode_ == Mode::kStripedPath) {
        index = static_cast<uint32_t>(std::hash<std::string_view>{}(m.path) %
                                      partition_count_);
      }
      groups[index].push_back(op);
    }

    using Clock = std::chrono::steady_clock;
    for (uint32_t i = 0; i < partition_count_; ++i) {
      if (groups[i].empty()) continue;
      Partition& part = partitions_[i];
      const auto before_lock = Clock::now();
      std::unique_lock<std::mutex> lock(part.mu);
      const auto locked = Clock::now();
      result.lock_wait_ns += Nanoseconds(before_lock, locked);
      for (const Prepared& op : groups[i]) {
        if (mode_ == Mode::kStripedId) {
          ApplyOne(part.ids, op.id, part, *op.mutation, &result);
        } else {
          const std::string key(op.mutation->path);
          ApplyOne(part.paths, key, part, *op.mutation, &result);
        }
      }
      result.lock_hold_ns += Nanoseconds(locked, Clock::now());
    }
    RecordBatch(mutations.size(), result);
    return result;
  }

  // Called by the gRPC handler after encoding its response; a separate atomic
  // keeps the timer outside the table's critical sections.
  void RecordHandlerNs(uint64_t ns) {
    handler_ns_.fetch_add(ns, std::memory_order_relaxed);
  }

  Snapshot Inspect(const std::vector<std::string>& paths) const {
    Snapshot out;
    out.states.reserve(paths.size());
    for (const std::string& path : paths) out.states.push_back(FileState{path, {}});
    if (mode_ != Mode::kNoop) {
      struct Query { size_t position; FileId id; };
      std::vector<std::vector<Query>> queries(partition_count_);
      for (size_t i = 0; i < paths.size(); ++i) {
        uint32_t part = 0;
        FileId id;
        if (mode_ == Mode::kStripedId) {
          if (!ParseFileId(paths[i], &id)) continue;
          part = static_cast<uint32_t>(FileIdHash{}(id) % partition_count_);
        } else if (mode_ == Mode::kStripedPath) {
          part = static_cast<uint32_t>(
              std::hash<std::string_view>{}(paths[i]) % partition_count_);
        }
        queries[part].push_back(Query{i, id});
      }
      for (uint32_t i = 0; i < partition_count_; ++i) {
        const Partition& part = partitions_[i];
        std::lock_guard<std::mutex> lock(part.mu);
        out.refs += part.refs;
        out.files += mode_ == Mode::kStripedId ? part.ids.size() : part.paths.size();
        for (const Query& query : queries[i]) {
          if (mode_ == Mode::kStripedId) {
            const auto it = part.ids.find(query.id);
            if (it != part.ids.end()) out.states[query.position].owners = it->second.Copy();
          } else {
            const auto it = part.paths.find(paths[query.position]);
            if (it != part.paths.end()) out.states[query.position].owners = it->second.Copy();
          }
        }
      }
    }
    out.batches = batches_.load(std::memory_order_relaxed);
    out.mutations = mutations_.load(std::memory_order_relaxed);
    out.registered = registered_.load(std::memory_order_relaxed);
    out.unregistered = unregistered_.load(std::memory_order_relaxed);
    out.duplicates = duplicates_.load(std::memory_order_relaxed);
    out.missing = missing_.load(std::memory_order_relaxed);
    out.invalid = invalid_.load(std::memory_order_relaxed);
    out.gc_decisions = gc_decisions_.load(std::memory_order_relaxed);
    out.lock_wait_ns = lock_wait_ns_.load(std::memory_order_relaxed);
    out.lock_hold_ns = lock_hold_ns_.load(std::memory_order_relaxed);
    out.handler_ns = handler_ns_.load(std::memory_order_relaxed);
    return out;
  }

 private:
  // The common case has one owner and needs no per-file heap allocation.
  // A relinked file spills only its second and later owners into a vector.
  struct OwnerSet {
    uint32_t first = 0;
    bool has_first = false;
    std::vector<uint32_t> extra;

    bool Insert(uint32_t owner) {
      if (!has_first) {
        first = owner;
        has_first = true;
        return true;
      }
      if (first == owner ||
          std::find(extra.begin(), extra.end(), owner) != extra.end()) return false;
      extra.push_back(owner);
      return true;
    }

    bool Erase(uint32_t owner) {
      if (!has_first) return false;
      if (first == owner) {
        if (extra.empty()) {
          has_first = false;
        } else {
          first = extra.back();
          extra.pop_back();
        }
        return true;
      }
      auto it = std::find(extra.begin(), extra.end(), owner);
      if (it == extra.end()) return false;
      extra.erase(it);
      return true;
    }

    bool empty() const { return !has_first; }
    std::vector<uint32_t> Copy() const {
      std::vector<uint32_t> result;
      if (has_first) {
        result.reserve(1 + extra.size());
        result.push_back(first);
        result.insert(result.end(), extra.begin(), extra.end());
      }
      return result;
    }
  };

  struct Partition {
    mutable std::mutex mu;
    std::unordered_map<std::string, OwnerSet> paths;
    std::unordered_map<FileId, OwnerSet, FileIdHash> ids;
    uint64_t refs = 0;
  };
  struct Prepared {
    const Mutation* mutation = nullptr;
    FileId id;
  };

  template <typename Map, typename Key>
  static void ApplyOne(Map& map, const Key& key, Partition& part,
                       const Mutation& mutation, BatchResult* out) {
    if (mutation.action == 1) {
      auto [it, inserted] = map.try_emplace(key);
      (void)inserted;
      auto& owners = it->second;
      if (!owners.Insert(mutation.owner)) {
        ++out->duplicates;
      } else {
        ++part.refs;
        ++out->registered;
        ++out->applied;
      }
    } else {
      auto it = map.find(key);
      if (it == map.end()) {
        ++out->missing;
        return;
      }
      auto& owners = it->second;
      if (!owners.Erase(mutation.owner)) {
        ++out->missing;
        return;
      }
      --part.refs;
      ++out->unregistered;
      ++out->applied;
      if (owners.empty()) {
        // Benchmark lifecycle ends here. There is deliberately no RETIRED
        // tombstone: a delayed replay could re-create this key. Production
        // deletion needs a generation/tombstone plus recovery ordering.
        map.erase(it);
        ++out->gc_decisions;  // Simulated CP GC decision; no HDFS delete.
      }
    }
  }

  static uint64_t Nanoseconds(std::chrono::steady_clock::time_point a,
                              std::chrono::steady_clock::time_point b) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count());
  }

  void RecordBatch(size_t mutations, const BatchResult& result) {
    batches_.fetch_add(1, std::memory_order_relaxed);
    mutations_.fetch_add(mutations, std::memory_order_relaxed);
    registered_.fetch_add(result.registered, std::memory_order_relaxed);
    unregistered_.fetch_add(result.unregistered, std::memory_order_relaxed);
    duplicates_.fetch_add(result.duplicates, std::memory_order_relaxed);
    missing_.fetch_add(result.missing, std::memory_order_relaxed);
    invalid_.fetch_add(result.invalid, std::memory_order_relaxed);
    gc_decisions_.fetch_add(result.gc_decisions, std::memory_order_relaxed);
    lock_wait_ns_.fetch_add(result.lock_wait_ns, std::memory_order_relaxed);
    lock_hold_ns_.fetch_add(result.lock_hold_ns, std::memory_order_relaxed);
  }

  const Mode mode_;
  const uint32_t partition_count_;
  std::unique_ptr<Partition[]> partitions_;
  std::atomic<uint64_t> batches_{0};
  std::atomic<uint64_t> mutations_{0};
  std::atomic<uint64_t> registered_{0};
  std::atomic<uint64_t> unregistered_{0};
  std::atomic<uint64_t> duplicates_{0};
  std::atomic<uint64_t> missing_{0};
  std::atomic<uint64_t> invalid_{0};
  std::atomic<uint64_t> gc_decisions_{0};
  std::atomic<uint64_t> lock_wait_ns_{0};
  std::atomic<uint64_t> lock_hold_ns_{0};
  std::atomic<uint64_t> handler_ns_{0};
};

}  // namespace ownershipbench_impl

#endif  // OWNERSHIP_BENCH_TABLE_H_
