// keygroup_exp/userclient/histogram.h
//
// HdrHistogram-lite: log-bucketed latency histogram (microseconds), ~1% buckets.
// One per worker thread (no locking on the hot path); Merge() at the end.
#pragma once
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <vector>

namespace keygroup {

class Histogram {
 public:
  Histogram() : buckets_(kN, 0) {}

  void Record(uint64_t micros) {
    buckets_[BucketOf(micros)]++;
    count_++; sum_ += micros;
    if (micros > max_) max_ = micros;
  }
  void Merge(const Histogram& o) {
    for (size_t i = 0; i < kN; i++) buckets_[i] += o.buckets_[i];
    count_ += o.count_; sum_ += o.sum_; max_ = std::max(max_, o.max_);
  }
  double Percentile(double p) const {
    if (count_ == 0) return 0;
    uint64_t target = (uint64_t)((double)count_ * p / 100.0);
    uint64_t acc = 0;
    for (size_t i = 0; i < kN; i++) { acc += buckets_[i]; if (acc >= target) return Mid(i); }
    return (double)max_;
  }
  uint64_t Count() const { return count_; }
  double Mean() const { return count_ ? (double)sum_ / (double)count_ : 0; }

  void Print(const char* name) const {
    printf("  %-6s n=%-9llu mean=%8.1fus  p50=%8.1f  p99=%9.1f  p999=%10.1f  max=%lluus\n",
           name, (unsigned long long)count_, Mean(), Percentile(50),
           Percentile(99), Percentile(99.9), (unsigned long long)max_);
  }

  // Empirical CDF to a CSV file: "us,cum_frac" (one row per non-empty bucket).
  void WriteCDFCsv(FILE* f) const {
    fprintf(f, "us,cum_frac\n");
    if (!count_) return;
    uint64_t acc = 0;
    for (size_t i = 0; i < kN; i++) {
      if (!buckets_[i]) continue;
      acc += buckets_[i];
      fprintf(f, "%.1f,%.6f\n", Mid(i), (double)acc / (double)count_);
    }
  }

  // Full empirical CDF: one line per non-empty bucket "CDFPT <tag> <us> <cum_frac>".
  // Parseable from the run log to plot the continuous latency distribution.
  void DumpCDF(const char* tag) const {
    if (!count_) return;
    uint64_t acc = 0;
    for (size_t i = 0; i < kN; i++) {
      if (!buckets_[i]) continue;
      acc += buckets_[i];
      printf("CDFPT %s %.1f %.6f\n", tag, Mid(i), (double)acc / (double)count_);
    }
  }

 private:
  static constexpr size_t kN = 4096;  // 2^(i/64): ~1% resolution up to ~10^19 us
  static size_t BucketOf(uint64_t m) {
    if (m == 0) return 0;
    size_t b = (size_t)(std::log2((double)m) * 64.0);
    return b < kN ? b : kN - 1;
  }
  static double Mid(size_t i) { return std::pow(2.0, (i + 0.5) / 64.0); }

  std::vector<uint64_t> buckets_;
  uint64_t count_ = 0, sum_ = 0, max_ = 0;
};

}  // namespace keygroup
