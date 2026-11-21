// keygroup_exp/userclient/workload/regions.h
//
// Region-based geometric workload. Each region is defined by its (demand, supply)
// — matching the slide's "demand/supply of a region is fluctuating":
//   demand = SCAN rate (passenger searches),  supply = PUT rate (driver pings).
// Derived: weight (total activity) = demand+supply, put_ratio = supply/(d+s).
// This makes all 4 supply/demand quadrants first-class, incl. the painful
// HIGH-demand / LOW-supply (scarce/surge) region.
//
// Per-op `region` tag (set here) drives per-region throughput/tail in the
// client: KEY-RANGE => hot region's tail diverges (its shard saturates), HASH
// => flat across regions. The divergence is the resharding signal.
#pragma once
#include <cmath>
#include <vector>

#include "workload.h"

namespace keygroup {

struct Region {
  double center;   // [0,1) position of the region in the 1-D key space
  double demand;   // SCAN rate weight (passenger searches)
  double supply;   // PUT rate weight (driver location pings)
  double spread;   // stddev around center (smaller = tighter)
  double weight() const { return demand + supply; }                       // total activity
  double put_ratio() const { double w = demand + supply; return w > 0 ? supply / w : 0.5; }
};

struct RegionParams {
  uint64_t key_space = 1ull << 20;
  std::vector<Region> regions;
  uint32_t scan_min = 1, scan_max = 64;  // bbox size (#keys)

  // Default ≈ NYC, covering supply/demand quadrants:        center demand supply
  static std::vector<Region> Default() {
    return {
        {0.15, 0.40, 0.08, 0.020},  // downtown RUSH  : HIGH demand, LOW supply (scarce/surge) ← hot pain
        {0.40, 0.30, 0.30, 0.020},  // downtown midday: high demand, high supply (busy, balanced)
        {0.65, 0.08, 0.30, 0.030},  // suburb         : low demand, HIGH supply (idle drivers, PUT-heavy)
        {0.90, 0.06, 0.06, 0.050},  // quiet          : low demand, low supply
    };
  }
  // K regions: region 0 = highest demand + lowest supply (scarce hot) ...
  // region K-1 = low demand + high supply (idle). For scaling #regions.
  static std::vector<Region> Generate(int k) {
    std::vector<Region> rs;
    for (int i = 0; i < k; i++) {
      double center = (i + 0.5) / k;
      double demand = 1.0 / (i + 1);        // region 0 = highest demand
      double supply = (double)(i + 1) / k;  // region 0 = lowest supply (scarce)
      rs.push_back({center, demand, supply, 0.4 / k});
    }
    return rs;
  }
};

class RegionWorkload : public Workload {
 public:
  explicit RegionWorkload(RegionParams p) : p_(std::move(p)) {
    if (p_.regions.empty()) p_.regions = RegionParams::Default();
    for (auto& r : p_.regions) { wsum_ += r.weight(); ssum_ += r.supply; dsum_ += r.demand; }
  }

  Op Next(Rng* rng) override {
    int ri = PickRegion(rng);
    const Region& r = p_.regions[ri];
    return Make(rng, ri, rng->UniformDouble() < r.put_ratio() ? OpType::kPut : OpType::kScan);
  }

  // PUT pool: region ~ supply (where drivers ping). SCAN pool: region ~ demand
  // (where passengers search). => write-hot and read-hot regions can be different
  // shards, exposing independent PUT-hotspot and SCAN-hotspot under KEY-RANGE.
  Op NextPut(Rng* rng) override { return Make(rng, PickBy(rng, true), OpType::kPut); }
  Op NextScan(Rng* rng) override { return Make(rng, PickBy(rng, false), OpType::kScan); }

  int NumRegions() const override { return (int)p_.regions.size(); }
  const std::vector<Region>& regions() const { return p_.regions; }

  double KeyBucketProb(uint64_t b, uint64_t n) override {
    double x = (b + 0.5) / (double)n, pdf = 0;
    for (auto& r : p_.regions) pdf += (r.weight() / wsum_) * NormPdf(x, r.center, r.spread);
    return pdf;
  }

 private:
  Op Make(Rng* rng, int ri, OpType type) const {
    const Region& r = p_.regions[ri];
    double g = r.center + r.spread * Gaussian(rng);
    if (g < 0) g = 0;
    if (g >= 1) g = 0.999999;
    Op op{};
    op.key = (uint64_t)(g * (double)p_.key_space);
    op.region = ri;  // tag for per-region metrics (hot vs cold)
    op.type = type;
    if (type == OpType::kScan)
      op.scan_len = p_.scan_min + (uint32_t)rng->UniformUint(p_.scan_max - p_.scan_min + 1);
    return op;
  }
  int PickRegion(Rng* rng) const {
    double u = rng->UniformDouble() * wsum_, acc = 0;
    for (size_t i = 0; i < p_.regions.size(); i++) { acc += p_.regions[i].weight(); if (u <= acc) return (int)i; }
    return (int)p_.regions.size() - 1;
  }
  int PickBy(Rng* rng, bool by_supply) const {  // weighted by supply (PUT) or demand (SCAN)
    double tot = by_supply ? ssum_ : dsum_;
    double u = rng->UniformDouble() * tot, acc = 0;
    for (size_t i = 0; i < p_.regions.size(); i++) {
      acc += by_supply ? p_.regions[i].supply : p_.regions[i].demand;
      if (u <= acc) return (int)i;
    }
    return (int)p_.regions.size() - 1;
  }
  static double Gaussian(Rng* rng) {  // Box-Muller
    double u1 = std::max(1e-12, rng->UniformDouble()), u2 = rng->UniformDouble();
    return std::sqrt(-2 * std::log(u1)) * std::cos(2 * M_PI * u2);
  }
  static double NormPdf(double x, double m, double s) {
    double z = (x - m) / s;
    return std::exp(-0.5 * z * z) / (s * std::sqrt(2 * M_PI));
  }
  RegionParams p_;
  double wsum_ = 0, ssum_ = 0, dsum_ = 0;  // total / supply-sum / demand-sum
};

}  // namespace keygroup
