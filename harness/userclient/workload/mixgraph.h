// keygroup_exp/userclient/workload/mixgraph.h
//
// mixgraph-style workload. Parameters mirror db_bench mixgraph flags so an
// existing mixgraph config maps directly (tools/db_bench_tool.cc). GET is folded
// out — only PUT (=mix_put) and SCAN (=mix_seek) for the geo-index scope.
#pragma once
#include "distributions.h"
#include "workload.h"

namespace keygroup {

struct MixgraphParams {
  uint64_t key_space = 1ull << 20;     // size of the 1-D key space

  // op mix (db_bench: mix_put_ratio, mix_seek_ratio)
  double put_ratio = 0.5;
  double scan_ratio = 0.5;

  // LEGACY key model (keyrange_num<=1): single power band over the whole key space
  // (TwoTermPowerHotspot; --kr_a/--kr_b). NOT the paper's model — kept for the keygroup_exp runs.
  double keyrange_dist_a = 1.0, keyrange_dist_b = 1.0;
  double keyrange_dist_c = 0.0, keyrange_dist_d = 1.0;

  // [Prefix_dist 2026-09-22] keyrange_num>1 switches to the paper's key-range ("prefix") model
  // (KeyrangeHotspot, db_bench GenerateTwoTermExpKeys port). Defaults = the FAST'20 ZippyDB fit
  // (Appendix A.3 Prefix_dist): --keyrange_num=30 alone reproduces db_bench's Prefix_dist.
  uint64_t keyrange_num = 1;
  double prefix_a = 14.18, prefix_b = -2.917, prefix_c = 0.0164, prefix_d = -0.08082;
  double key_dist_a = 0.002312, key_dist_b = 0.3467;

  // value size (db_bench: value_{k,sigma,theta}) — generalized Pareto
  double value_k = 0.2615, value_sigma = 25.45, value_theta = 0.0;
  uint32_t value_min = 8, value_max = 1024;

  // scan length (db_bench: iter_{k,sigma,theta}) — generalized Pareto
  double iter_k = 2.517, iter_sigma = 14.236, iter_theta = 0.0;
  uint32_t scan_min = 1, scan_max = 1000;

  // diurnal rate (db_bench: sine_{a,b,c,d}); used only by open-loop driver
  bool   sine_enabled = false;
  double sine_a = 0.5, sine_b = 6.283e-4, sine_c = 0.0, sine_d = 1.0;
};

class MixgraphWorkload : public Workload {
 public:
  explicit MixgraphWorkload(const MixgraphParams& p) : p_(p) {
    hot_.a = p.keyrange_dist_a; hot_.b = p.keyrange_dist_b;
    hot_.c = p.keyrange_dist_c; hot_.d = p.keyrange_dist_d;
    hot_.key_space = p.key_space;
    if (p.keyrange_num > 1) {
      pfx_.a = p.prefix_a; pfx_.b = p.prefix_b; pfx_.c = p.prefix_c; pfx_.d = p.prefix_d;
      pfx_.key_dist_a = p.key_dist_a; pfx_.key_dist_b = p.key_dist_b;
      pfx_.key_space = p.key_space; pfx_.keyrange_num = p.keyrange_num;
      pfx_.Init();
    }
  }
  bool PrefixModel() const { return p_.keyrange_num > 1; }
  const KeyrangeHotspot& Prefix() const { return pfx_; }
  uint64_t SampleKey(Rng* rng) const { return PrefixModel() ? pfx_.Sample(rng) : hot_.Sample(rng); }

  Op Next(Rng* rng) override {
    Op op{};
    op.key = SampleKey(rng);                         // hotspot key
    double r = rng->UniformDouble() * (p_.put_ratio + p_.scan_ratio);
    if (r < p_.put_ratio) {
      op.type = OpType::kPut;
      op.value_size = Clamp(GeneralizedPareto(rng->UniformDouble(),
                            p_.value_k, p_.value_sigma, p_.value_theta),
                            p_.value_min, p_.value_max);
    } else {
      op.type = OpType::kScan;
      op.scan_len = Clamp(GeneralizedPareto(rng->UniformDouble(),
                          p_.iter_k, p_.iter_sigma, p_.iter_theta),
                          p_.scan_min, p_.scan_max);
    }
    return op;
  }

  // [3-pool 2026-08-18] Pool-specific draws (see ycsb.h note): key from the hotspot, and the
  // requested type's size field ALWAYS drawn from its generalized-Pareto — the base-class retype
  // used to leave value_size=0 / scan_len=1 whenever Next()'s branch went the other way. This is
  // what makes --value_size=0 (per-op Pareto values) meaningful for mixgraph PUTs.
  Op NextPut(Rng* rng) override {
    Op op{}; op.type = OpType::kPut; op.key = SampleKey(rng);
    op.value_size = Clamp(GeneralizedPareto(rng->UniformDouble(),
                          p_.value_k, p_.value_sigma, p_.value_theta),
                          p_.value_min, p_.value_max);
    return op;
  }
  Op NextScan(Rng* rng) override {
    Op op{}; op.type = OpType::kScan; op.key = SampleKey(rng);
    op.scan_len = Clamp(GeneralizedPareto(rng->UniformDouble(),
                        p_.iter_k, p_.iter_sigma, p_.iter_theta),
                        p_.scan_min, p_.scan_max);
    return op;
  }

  double RateMultiplier(double t) override {
    if (!p_.sine_enabled) return 1.0;
    double v = p_.sine_a * std::sin(p_.sine_b * t + p_.sine_c) + p_.sine_d;
    return v < 0 ? 0 : v;
  }
  double KeyBucketProb(uint64_t b, uint64_t n) override { return PrefixModel() ? pfx_.BucketProb(b, n) : hot_.BucketProb(b, n); }

 private:
  static uint32_t Clamp(double v, uint32_t lo, uint32_t hi) {
    if (v < (double)lo) return lo;
    if (v > (double)hi) return hi;
    return (uint32_t)v;
  }
  MixgraphParams p_;
  TwoTermPowerHotspot hot_;   // legacy band (keyrange_num<=1)
  KeyrangeHotspot pfx_;       // paper model (keyrange_num>1)
};

}  // namespace keygroup
