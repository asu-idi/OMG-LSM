// keygroup_exp/userclient/workload/workload.h
//
// Pluggable workload-generator interface for the geo-index PUT/SCAN experiment.
//
// The generator is *sharding-agnostic*: it only emits abstract operations over a
// 1-D key space (= synthetic/linearized geohash). The router decides which shard
// an Op goes to (hash vs key-range) — that is the experiment's variable, not the
// workload's concern. So "what load" and "how it's grouped" stay orthogonal and
// any workload (mixgraph, YCSB, trace) plugs into the same router/driver.
#pragma once
#include <cstdint>
#include <random>

namespace keygroup {

// GET is out of scope for the geometric experiment:
// only PUT (location heartbeat) and SCAN (region range query).
enum class OpType { kPut, kScan };

struct Op {
  OpType   type;
  uint64_t key;         // 1-D position in [0, key_space)
  uint32_t value_size;  // bytes, for kPut (0 for scan)
  uint32_t scan_len;    // #keys for kScan -> range [key, key+scan_len) (0 for put)
  int      region;      // region index that generated this op (0 if N/A) — for
                        // per-region throughput/tail (hot vs cold → resharding need)
};

// Seedable RNG so the same op stream replays for both hash & key-range arms.
class Rng {
 public:
  explicit Rng(uint64_t seed) : eng_(seed) {}
  double   UniformDouble() { return unit_(eng_); }     // [0,1)
  uint64_t UniformUint(uint64_t n) { return n ? eng_() % n : 0; }
 private:
  std::mt19937_64 eng_;
  std::uniform_real_distribution<double> unit_{0.0, 1.0};
};

// Implement this to add a workload (mixgraph, YCSB, NYC-trace, ...).
class Workload {
 public:
  virtual ~Workload() = default;
  virtual Op Next(Rng* rng) = 0;

  // Op-type-specific generation for SEPARATE PUT / SCAN thread pools (fixed-time
  // RUN). Region is picked by supply (writes) vs demand (reads) so read/write
  // hotspots land on (potentially different) shards. Base default derives from
  // Next(); RegionWorkload overrides with proper supply/demand weighting.
  virtual Op NextPut(Rng* rng) {
    Op op = Next(rng); op.type = OpType::kPut; op.scan_len = 0; return op;
  }
  virtual Op NextScan(Rng* rng) {
    Op op = Next(rng); op.type = OpType::kScan;
    if (op.scan_len == 0) op.scan_len = 1;
    return op;
  }
  // [trace-replay 2026-10-17] The dedicated GET pool's draw. Default = NextScan (the read-side key
  // distribution), which is EXACTLY the call get_worker made before this hook existed -- same RNG
  // use, same op stream for every existing workload. TraceWorkload overrides it with the trace's
  // own GET stream (its three streams replay independently).
  virtual Op NextGet(Rng* rng) { return NextScan(rng); }

  // #regions this workload tags ops with (for per-region metrics). Default 1.
  virtual int NumRegions() const { return 1; }

  // Open-loop rate shaping over wall-clock time (diurnal). Multiplier on target
  // QPS at second t. Default flat. (Open-loop driver is future; see README.)
  virtual double RateMultiplier(double /*t_sec*/) { return 1.0; }

  // Analytic access probability of a key bucket — plot the hotspot without the
  // cluster. Return <0 if unsupported (sample Next() and histogram instead).
  virtual double KeyBucketProb(uint64_t /*bucket*/, uint64_t /*num_buckets*/) {
    return -1.0;
  }
};

}  // namespace keygroup
