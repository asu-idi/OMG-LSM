// keygroup_exp/userclient/workload/ycsb.h
//
// YCSB extension point — plugs into the same Workload interface so router/driver
// are unchanged. Implements request distribution + PUT/SCAN mix. Extend the
// switch for more YCSB request distributions / workloads as needed.
#pragma once
#include "distributions.h"
#include "workload.h"

namespace keygroup {

struct YcsbParams {
  uint64_t key_space = 1ull << 20;
  enum class Dist { kZipfian, kUniform, kHotspot } request_dist = Dist::kZipfian;
  double zipfian_theta = 0.99;
  double hot_set_fraction = 0.2, hot_op_fraction = 0.8;
  // read folded out -> PUT/SCAN only (e.g. write-heavy A-ish, scan-heavy E-ish)
  double put_ratio = 0.5, scan_ratio = 0.5;
  uint32_t value_size = 100;
  uint32_t scan_min = 1, scan_max = 100;   // YCSB maxscanlength (uniform)
  // [key-clusters 2026-08-24] How many contiguous hot clusters the ranked keys are spread over.
  // 1 = rank IS the key (the original behaviour, bit-identical). See PlaceRank below.
  uint64_t key_clusters = 1;
};

class YcsbWorkload : public Workload {
 public:
  explicit YcsbWorkload(const YcsbParams& p) : p_(p) {
    zipf_.key_space = p.key_space; zipf_.theta = p.zipfian_theta;
    if (p.request_dist == YcsbParams::Dist::kZipfian) zipf_.Init();
    hot_.key_space = p.key_space; hot_.hot_set_fraction = p.hot_set_fraction;
    hot_.hot_op_fraction = p.hot_op_fraction;
  }
  Op Next(Rng* rng) override {
    Op op{};
    op.key = SampleKey(rng);
    double r = rng->UniformDouble() * (p_.put_ratio + p_.scan_ratio);
    if (r < p_.put_ratio) {
      op.type = OpType::kPut; op.value_size = p_.value_size;
    } else {
      op.type = OpType::kScan;
      op.scan_len = p_.scan_min +
                    (uint32_t)rng->UniformUint(p_.scan_max - p_.scan_min + 1);
    }
    return op;
  }
  // [3-pool 2026-08-18] Pool-specific draws. The RUN driver runs SEPARATE PUT/GET/SCAN pools and the
  // base-class default (Next() + force-retype) polluted the fields: a put-branch draw retyped by
  // NextScan carried scan_len=0 -> 1, skewing the scan-length distribution by put_ratio. Draw the
  // requested type's fields directly; op TYPE mix is the pools' business (thread counts / target
  // rates), so put_ratio/scan_ratio only matter for the single-stream Next() above.
  Op NextPut(Rng* rng) override {
    Op op{}; op.type = OpType::kPut; op.key = SampleKey(rng); op.value_size = p_.value_size;
    return op;
  }
  Op NextScan(Rng* rng) override {
    Op op{}; op.type = OpType::kScan; op.key = SampleKey(rng);
    op.scan_len = p_.scan_min + (uint32_t)rng->UniformUint(p_.scan_max - p_.scan_min + 1);
    return op;
  }
 private:
  // [key-clusters 2026-08-24] Where a rank lands in the key space.
  //
  // Zipf says "a few keys get most of the traffic"; it says nothing about WHERE those keys sit.
  // The original code used the rank as the key, so hot == low key number, and with key-range
  // sharding (shard = key*N/key_space) every hot key landed in shard 0: measured 95.6% of the load
  // on shard 0 of 2 at theta=0.99. Lowering theta does not fix it (0.90 still gives 91.8%) because
  // the mapping is monotone; only theta ~= 0.1, i.e. no skew left, would balance it. That made any
  // two-node comparison meaningless -- the second node sat idle.
  //
  // Round-robin the ranks over G equal-width clusters instead:
  //     key = (rank % G) * (key_space/G) + (rank / G)
  // This is a permutation of [0,key_space) (LOAD, which writes every key once, is unaffected), and:
  //   - the zipf shape is untouched -- rank->frequency is exactly as before;
  //   - each cluster is a CONTIGUOUS key range, so a key-range migration can still move a whole
  //     hot group. Hashing the rank the way real YCSB does would scatter the hot keys and take
  //     that away, which is the one thing this study cannot give up;
  //   - the G hottest keys land one per cluster, so the load spreads. Measured at G=8, theta=0.99:
  //     16.4 / 13.6 / 12.6 / 12.0 / 11.7 / 11.4 / 11.2 / 11.1 % -> 54.6% / 45.4% across 2 shards.
  // The leftover imbalance costs offered-load headroom, not ceiling: in open loop both shards still
  // reach their own ceiling, the lighter one just needs more offer to get there.
  uint64_t PlaceRank(uint64_t rank) const {
    const uint64_t g = p_.key_clusters;
    if (g <= 1) return rank;
    const uint64_t w = p_.key_space / g;
    if (w == 0) return rank;
    const uint64_t k = (rank % g) * w + (rank / g);
    return k < p_.key_space ? k : p_.key_space - 1;   // key_space not divisible by g
  }
  uint64_t SampleKey(Rng* rng) {
    switch (p_.request_dist) {
      case YcsbParams::Dist::kZipfian: return PlaceRank(zipf_.Sample(rng));
      case YcsbParams::Dist::kHotspot: return hot_.Sample(rng);
      case YcsbParams::Dist::kUniform: return rng->UniformUint(p_.key_space);
    }
    return 0;
  }
  YcsbParams p_;
  Zipfian zipf_;
  HotspotDist hot_;
};

}  // namespace keygroup
