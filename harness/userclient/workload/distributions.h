// keygroup_exp/userclient/workload/distributions.h
//
// Key-selection + size distributions shared by the workloads. All key samplers
// return a key in [0, key_space). Parameters mirror db_bench mixgraph and YCSB
// so existing configs map over directly.
#pragma once
#include <utility>
#include <mutex>
#include <map>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <random>
#include <vector>
#include "workload.h"

namespace keygroup {

// Generalized-Pareto inverse CDF (db_bench: value_{k,sigma,theta}, iter_{...}).
//   X = theta + (sigma/k)*((1-u)^{-k} - 1),  k != 0
inline double GeneralizedPareto(double u, double k, double sigma, double theta) {
  if (k == 0.0) return theta - sigma * std::log(1.0 - u);
  return theta + sigma * (std::pow(1.0 - u, -k) - 1.0) / k;
}

// mixgraph key-range hotspot. db_bench shapes the per-range access probability as
// a two-term power  a*r^b + c*r^d  over normalized rank r; we sample r via a
// power-law and mix the two terms with weight a/(a+c). Convention here:
//   r = u^(1/|b|)  =>  b>1 concentrates near r=1 (HIGH keys hot), b<1 near r=0,
//   b=1 uniform. Bigger b = more skew. Tune (a,b,c,d) to draw the skew you want;
//   direction is irrelevant to the hash-vs-key-range comparison.
struct TwoTermPowerHotspot {
  double a = 1.0, b = 1.0, c = 0.0, d = 1.0;
  uint64_t key_space = 1;

  uint64_t Sample(Rng* rng) const {
    double w = (a + c) > 0 ? a / (a + c) : 1.0;
    double u = rng->UniformDouble();
    double exp = (rng->UniformDouble() < w)
                     ? (std::fabs(b) > 1e-9 ? 1.0 / std::fabs(b) : 1.0)
                     : (std::fabs(d) > 1e-9 ? 1.0 / std::fabs(d) : 1.0);
    double r = std::pow(u, exp);                 // r in [0,1); small r = hot
    uint64_t k = (uint64_t)(r * (double)key_space);
    return k >= key_space ? key_space - 1 : k;
  }

  // Analytic PDF at bucket center, for plotting the hotspot.
  double BucketProb(uint64_t bucket, uint64_t num_buckets) const {
    double r = (bucket + 0.5) / (double)num_buckets;
    double pa = std::fabs(b) > 1e-9 ? std::fabs(b) * std::pow(r, std::fabs(b) - 1) : 1.0;
    double pc = std::fabs(d) > 1e-9 ? std::fabs(d) * std::pow(r, std::fabs(d) - 1) : 1.0;
    double w = (a + c) > 0 ? a / (a + c) : 1.0;
    return w * pa + (1 - w) * pc;
  }
};

// mixgraph "Prefix_dist" key model (Cao et al., FAST'20 "Characterizing, Modeling, and
// Benchmarking RocksDB Key-Value Workloads at Facebook", §7.2 + Appendix A.3). A faithful port of
// db_bench's GenerateTwoTermExpKeys (CaaS-LSM tools/db_bench_tool.cc), same RNG (std::mt19937_64 ==
// rocksdb::Random64), so for the same (key_space, keyrange_num, a,b,c,d) the hot range lands where
// db_bench would put it. Three layers:
//   1. The key space is cut into keyrange_num EQUAL ranges ("prefixes" — in the FB traces keys share a
//      MySQL-table prefix). Range pfx=1..N gets hotness f(pfx) = a*exp(b*pfx) + c*exp(d*pfx).
//      Paper fit (ZippyDB, N=30): a=14.18 b=-2.917 c=0.0164 d=-0.08082
//        -> range#1 79.1% of accesses, #2 5.6%, #3 1.5%, then a 1.2%..0.15% tail.
//      THIS is mixgraph's defining trait: one prefix (3.3% of keys) takes ~79% of the accesses.
//   2. Ranges are SHUFFLED to random positions (mt19937_64 seeded with keyrange_rand_max_, exactly as
//      db_bench) — the hot range is NOT at the top of the key space; placement is deterministic per
//      parameter set. Paper: "the locations of key-ranges have low influence on the workload locality".
//   3. Inside a range the key offset follows the whole-key-space power model a_k*x^b_k
//      (key_dist_a/b; paper 0.002312/0.3467): seed = ceil((u/a_k)^(1/b_k)), offset = mt19937_64(seed)()
//      % range_size. Hot keys are thus scattered pseudo-randomly INSIDE the range (clustering is at
//      range granularity, not key-adjacent). key_dist_a==0 or key_dist_b==0 => uniform within range
//      (db_bench "Prefix_random").
// The unrelated TwoTermPowerHotspot above (single x^b band over the whole key space) is what the
// keygroup_exp hash-vs-key-range motivation used; it is kept byte-identical for those runs.
struct KeyrangeHotspot {
  double a = 14.18, b = -2.917, c = 0.0164, d = -0.08082;   // keyrange_dist_{a,b,c,d}
  double key_dist_a = 0.002312, key_dist_b = 0.3467;         // key_dist_{a,b}
  uint64_t key_space = 1, keyrange_num = 30;

  struct Unit { uint64_t start = 0, access = 0; int pfx = 0; };  // vector index == position in key space
  std::vector<Unit> set_;
  uint64_t rand_max_ = 0, size_ = 0;

  void Init() {
    if (keyrange_num == 0) keyrange_num = 1;
    size_ = key_space / keyrange_num;
    set_.clear();
    uint64_t amplify = 0, start = 0;
    // db_bench order: pfx = N..1 (coldest first); amplify = 1/(smallest non-zero p) + 1.
    for (int64_t pfx = (int64_t)keyrange_num; pfx >= 1; pfx--) {
      double p = a * std::exp(b * (double)pfx) + c * std::exp(d * (double)pfx);
      if (p < 1e-16) p = 0.0;
      if (amplify == 0 && p > 0) amplify = (uint64_t)std::floor(1.0 / p) + 1;
      Unit u; u.pfx = (int)pfx; u.start = start;
      u.access = p <= 0.0 ? 0 : (uint64_t)std::floor((double)amplify * p);
      set_.push_back(u);
      start += u.access;
    }
    rand_max_ = start;
    // Shuffle (db_bench Step 4): seed = keyrange_rand_max_, one swap per i with pos = Next() % N.
    std::mt19937_64 loca(rand_max_);
    for (uint64_t i = 0; i < keyrange_num; i++) {
      uint64_t pos = loca() % keyrange_num;
      std::swap(set_[i], set_[pos]);
    }
    uint64_t off = 0;
    for (auto& u : set_) { u.start = off; off += u.access; }
  }

  // db_bench: ini_rand = rand.Next() % num; keyrange_rand = ini_rand % rand_max; offset from the SAME
  // ini_rand (kept as-is for fidelity — the two moduli are effectively independent).
  uint64_t Sample(Rng* rng) const {
    uint64_t ini = rng->UniformUint(key_space);
    uint64_t kr = rand_max_ ? ini % rand_max_ : 0;
    size_t lo = 0, hi = set_.size();
    while (lo + 1 < hi) { size_t mid = lo + (hi - lo) / 2; if (kr < set_[mid].start) hi = mid; else lo = mid; }
    uint64_t off;
    if (key_dist_a == 0.0 || key_dist_b == 0.0 || size_ == 0) {
      off = size_ ? ini % size_ : 0;
    } else {
      double u = (double)(ini % size_) / (double)size_;
      uint64_t seed = (uint64_t)std::ceil(std::pow(u / key_dist_a, 1.0 / key_dist_b));
      std::mt19937_64 rk(seed);
      off = rk() % size_;
    }
    uint64_t k = size_ * (uint64_t)lo + off;
    return k >= key_space ? key_space - 1 : k;
  }

  // Analytic density at bucket granularity (mass in the bucket x num_buckets), uniform-within-range
  // approximation (the in-range power law is scattered by the hash, so at bucket scale it IS ~uniform).
  double BucketProb(uint64_t bucket, uint64_t num_buckets) const {
    if (!rand_max_ || !num_buckets) return 0.0;
    double blo = (double)bucket / num_buckets * key_space, bhi = (double)(bucket + 1) / num_buckets * key_space;
    double mass = 0;
    for (size_t i = 0; i < set_.size(); i++) {
      double rlo = (double)(size_ * i), rhi = (double)(size_ * (i + 1));
      double ov = std::min(bhi, rhi) - std::max(blo, rlo);
      if (ov > 0) mass += (double)set_[i].access / rand_max_ * ov / (rhi - rlo);
    }
    return mass * num_buckets;
  }

  // Ranges sorted hottest-first: (position index, [lo,hi), share). For the startup log / planning.
  struct Row { uint64_t idx, lo, hi; double share; int pfx; };
  std::vector<Row> Ranked() const {
    std::vector<Row> r;
    for (uint64_t i = 0; i < set_.size(); i++)
      r.push_back({i, size_ * i, i + 1 == set_.size() ? key_space : size_ * (i + 1),
                   rand_max_ ? (double)set_[i].access / rand_max_ : 0.0, set_[i].pfx});
    std::sort(r.begin(), r.end(), [](const Row& x, const Row& y) { return x.share > y.share; });
    return r;
  }
};

// YCSB zipfian over [0, key_space). Standard YCSB/Gray generator.
struct Zipfian {
  uint64_t key_space = 1;
  double theta = 0.99;
  double zeta_n = 0, alpha = 0, eta = 0, zeta2 = 0;

  static double Zeta(uint64_t n, double th) {
    double s = 0;
    for (uint64_t i = 1; i <= n; i++) s += 1.0 / std::pow((double)i, th);
    return s;
  }
  // [zeta-once 2026-10-13] Init() runs in EVERY worker thread's own generator (make_workload per thread), and Zeta(key_space)
  // is O(key_space) pow() calls: 2,176 threads x 384M keys kept the open-loop client silent for 4-5 min at RUN start and then
  // replayed the backlog at ~3x the offered rate (exp_out/nutanix_load1013 README). Memoize per (n, theta) for the whole
  // process: the first thread computes it under the lock, the rest wait and reuse the identical double -> every sample is
  // bit-identical to before, only the start-up cost changes (once instead of once per thread).
  static double ZetaCached(uint64_t n, double th) {
    static std::mutex mu;
    static std::map<std::pair<uint64_t, double>, double> memo;
    std::lock_guard<std::mutex> lk(mu);
    auto it = memo.find(std::make_pair(n, th));
    if (it != memo.end()) return it->second;
    const double z = Zeta(n, th);
    memo.emplace(std::make_pair(n, th), z);
    return z;
  }
  void Init() {
    zeta_n = ZetaCached(key_space, theta);
    zeta2 = Zeta(2, theta);
    alpha = 1.0 / (1.0 - theta);
    eta = (1 - std::pow(2.0 / (double)key_space, 1 - theta)) / (1 - zeta2 / zeta_n);
  }
  uint64_t Sample(Rng* rng) const {
    double u = rng->UniformDouble();
    double uz = u * zeta_n;
    if (uz < 1.0) return 0;
    if (uz < 1.0 + std::pow(0.5, theta)) return 1;
    uint64_t k = (uint64_t)((double)key_space * std::pow(eta * u - eta + 1.0, alpha));
    return k >= key_space ? key_space - 1 : k;
  }
};

// YCSB hotspot: hot_set_fraction of keys gets hot_op_fraction of ops.
struct HotspotDist {
  uint64_t key_space = 1;
  double hot_set_fraction = 0.2, hot_op_fraction = 0.8;
  uint64_t Sample(Rng* rng) const {
    uint64_t hot_n = (uint64_t)((double)key_space * hot_set_fraction);
    if (rng->UniformDouble() < hot_op_fraction)
      return hot_n ? rng->UniformUint(hot_n) : 0;
    uint64_t cold_n = key_space - hot_n;
    return hot_n + (cold_n ? rng->UniformUint(cold_n) : 0);
  }
};

}  // namespace keygroup
