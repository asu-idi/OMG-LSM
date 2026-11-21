#include <grpc/grpc.h>
#include <grpcpp/grpcpp.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "ownership.grpc.pb.h"

namespace {

using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using Ns = std::chrono::nanoseconds;
using ownershipbench::BatchReply;
using ownershipbench::InspectReply;
using ownershipbench::InspectRequest;
using ownershipbench::MutationBatch;
using ownershipbench::OwnershipBench;

struct Config {
  std::string target = "127.0.0.1:8021";
  double rpc_qps = 1000.0;
  double duration_s = 10.0;
  double phase_offset_fraction = 0.0;
  uint32_t batch = 16;
  std::string workload = "mixed";
  uint32_t fanin = 4;
  uint32_t logical_shards = 64;
  uint32_t channels = 4;
  uint32_t cq_threads = 4;
  uint32_t max_inflight = 1024;
  uint32_t deadline_ms = 3000;
  uint64_t prefill_files = 0;
  uint64_t run_id = 0;
  uint64_t own_weight = 3854;
  uint64_t release_weight = 3636;
  std::string profile_source;
  std::string output;
  bool self_test = false;
  bool distributed = false;
  bool inspect_only = false;
  std::string ready_file;
  std::string start_file;
  double barrier_timeout_s = 120.0;
};

[[noreturn]] void Usage(const std::string& error = {}) {
  if (!error.empty()) std::cerr << "error: " << error << "\n";
  std::cerr
      << "Usage: ownership_client --target=host:port --rpc-qps=N --duration=S "
      << "--batch=N --workload=flush|compaction|migration|mixed|empirical "
      << "[--fanin=4] [--logical-shards=64] [--channels=4] [--cq-threads=4] "
      << "[--max-inflight=1024] [--deadline-ms=3000] [--prefill-files=0] "
      << "[--run-id=N] [--own-weight=3854] [--release-weight=3636] "
      << "[--phase-offset-fraction=0] "
      << "[--profile-source=name] [--output=result.json] [--self-test] "
      << "[--inspect-only] [--distributed --ready-file=PATH --start-file=PATH "
      << "--barrier-timeout-s=120]\n"
      << "SST bytes are assumed to exist already. REGISTER/UNREGISTER only notify "
      << "the in-memory control plane; gc_decisions model CP-only HDFS deletion.\n";
  std::exit(error.empty() ? 0 : 2);
}

uint64_t ParseU64(const std::string& s, const std::string& name) {
  if (s.empty() || s[0] == '-') Usage("bad " + name + ": " + s);
  try {
    size_t used = 0;
    const uint64_t value = std::stoull(s, &used, 10);
    if (used == s.size()) return value;
  } catch (const std::exception&) {
  }
  Usage("bad " + name + ": " + s);
}

uint32_t ParseU32(const std::string& s, const std::string& name) {
  const uint64_t value = ParseU64(s, name);
  if (value > std::numeric_limits<uint32_t>::max()) Usage("bad " + name);
  return static_cast<uint32_t>(value);
}

double ParseDouble(const std::string& s, const std::string& name) {
  try {
    size_t used = 0;
    const double value = std::stod(s, &used);
    if (used == s.size() && std::isfinite(value)) return value;
  } catch (const std::exception&) {
  }
  Usage("bad " + name + ": " + s);
}

Config ParseArgs(int argc, char** argv) {
  Config c;
  c.run_id = static_cast<uint64_t>(
      std::chrono::duration_cast<Ns>(
          std::chrono::system_clock::now().time_since_epoch()).count());
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg == "--help") Usage();
    if (arg == "--self-test") { c.self_test = true; continue; }
    if (arg == "--distributed") { c.distributed = true; continue; }
    if (arg == "--inspect-only") { c.inspect_only = true; continue; }
    if (arg.rfind("--", 0) != 0 || arg.find('=') == std::string::npos) {
      Usage("expected --name=value: " + arg);
    }
    const size_t eq = arg.find('=');
    const std::string key = arg.substr(2, eq - 2);
    const std::string value = arg.substr(eq + 1);
    if (key == "target") c.target = value;
    else if (key == "rpc-qps") c.rpc_qps = ParseDouble(value, key);
    else if (key == "duration") c.duration_s = ParseDouble(value, key);
    else if (key == "phase-offset-fraction") c.phase_offset_fraction = ParseDouble(value, key);
    else if (key == "batch") c.batch = ParseU32(value, key);
    else if (key == "workload") c.workload = value;
    else if (key == "fanin") c.fanin = ParseU32(value, key);
    else if (key == "logical-shards") c.logical_shards = ParseU32(value, key);
    else if (key == "channels") c.channels = ParseU32(value, key);
    else if (key == "cq-threads") c.cq_threads = ParseU32(value, key);
    else if (key == "max-inflight") c.max_inflight = ParseU32(value, key);
    else if (key == "deadline-ms") c.deadline_ms = ParseU32(value, key);
    else if (key == "prefill-files") c.prefill_files = ParseU64(value, key);
    else if (key == "run-id") c.run_id = ParseU64(value, key);
    else if (key == "own-weight") c.own_weight = ParseU64(value, key);
    else if (key == "release-weight") c.release_weight = ParseU64(value, key);
    else if (key == "profile-source") c.profile_source = value;
    else if (key == "output") c.output = value;
    else if (key == "ready-file") c.ready_file = value;
    else if (key == "start-file") c.start_file = value;
    else if (key == "barrier-timeout-s") c.barrier_timeout_s = ParseDouble(value, key);
    else Usage("unknown flag: --" + key);
  }
  if (c.target.empty() || c.rpc_qps <= 0 || c.duration_s <= 0 || c.batch == 0 ||
      c.fanin == 0 || c.logical_shards == 0 || c.channels == 0 ||
      c.cq_threads == 0 || c.max_inflight == 0 || c.deadline_ms == 0) {
    Usage("target and numeric parameters must be nonempty and positive");
  }
  if (c.workload != "flush" && c.workload != "compaction" &&
      c.workload != "migration" && c.workload != "mixed" &&
      c.workload != "empirical") {
    Usage("workload must be flush, compaction, migration, mixed, or empirical");
  }
  if (c.phase_offset_fraction < 0 || c.phase_offset_fraction >= 1 ||
      (c.phase_offset_fraction != 0 && c.workload != "empirical")) {
    Usage("phase-offset-fraction must be in [0,1); nonzero requires empirical workload");
  }
  if ((c.workload == "migration" || c.workload == "mixed" || c.self_test) &&
      c.logical_shards < 2) Usage("migration needs at least two logical shards");
  if (c.logical_shards == std::numeric_limits<uint32_t>::max()) {
    Usage("logical-shards must be less than UINT32_MAX (owner zero is reserved)");
  }
  if (c.own_weight > std::numeric_limits<uint64_t>::max() - c.release_weight ||
      c.own_weight + c.release_weight == 0) {
    Usage("own-weight + release-weight must be positive without overflow");
  }
  const long double stride =
      (static_cast<long double>(c.fanin) + 1) * c.batch + 1;
  const long double max_jobs = c.duration_s * c.rpc_qps + 2;
  if (stride > 1000001 || max_jobs * stride >= 0x1p63L ||
      c.duration_s * 1e9L > static_cast<long double>(INT64_MAX) / 2) {
    Usage("batch/fanin/duration/rpc-qps exceeds bounded file-id or schedule range");
  }
  if (c.prefill_files >= (uint64_t{1} << 63)) Usage("too many prefill files");
  if (c.barrier_timeout_s <= 0 || c.barrier_timeout_s > 86400) {
    Usage("barrier-timeout-s must be in (0,86400]");
  }
  if ((c.inspect_only && (c.self_test || c.distributed)) ||
      (c.self_test && c.distributed)) {
    Usage("inspect-only, self-test, and distributed are mutually exclusive");
  }
  if (c.distributed && (c.workload != "empirical" || c.ready_file.empty() ||
                        c.start_file.empty() || c.ready_file == c.start_file)) {
    Usage("distributed requires empirical workload and distinct ready/start files");
  }
  if (!c.distributed && (!c.ready_file.empty() || !c.start_file.empty())) {
    Usage("ready/start files require --distributed");
  }
  return c;
}

enum class Kind { kFlush, kCompaction, kMigration, kEmpirical };

Kind KindFor(const Config& c, uint64_t job_id) {
  if (c.workload == "flush") return Kind::kFlush;
  if (c.workload == "compaction") return Kind::kCompaction;
  if (c.workload == "migration") return Kind::kMigration;
  if (c.workload == "empirical") return Kind::kEmpirical;
  const unsigned slot = static_cast<unsigned>(job_id % 5);
  return slot < 2 ? Kind::kFlush : slot < 4 ? Kind::kCompaction
                                           : Kind::kMigration;
}

unsigned Phases(Kind kind) {
  return kind == Kind::kEmpirical ? 1 : kind == Kind::kFlush ? 2 : 4;
}

double MeanPhases(const Config& c) {
  if (c.workload == "flush") return 2.0;
  if (c.workload == "empirical") return 1.0;
  if (c.workload == "mixed") return 3.2;  // 2 flush, 2 compaction, 1 migration / 5 jobs.
  return 4.0;
}

std::string Path(uint64_t run, uint32_t origin, uint64_t file) {
  return "/ownership_bench/run_" + std::to_string(run) + "/shard_" +
         std::to_string(origin) + "/" + std::to_string(file) + ".sst";
}

// Integer cumulative allocation gives the requested CP-call mix to within one
// mutation over all offered jobs, including when batch does not divide the ratio.
uint64_t EmpiricalCumulativeOwns(const Config& c, uint64_t jobs) {
  const unsigned __int128 total =
      static_cast<unsigned __int128>(c.own_weight) + c.release_weight;
  const unsigned __int128 events =
      static_cast<unsigned __int128>(jobs) * c.batch;
  return static_cast<uint64_t>(events * c.own_weight / total);
}

uint64_t EmpiricalOwnCount(const Config& c, uint64_t job_id) {
  return EmpiricalCumulativeOwns(c, job_id + 1) -
         EmpiricalCumulativeOwns(c, job_id);
}

struct FileIdentity {
  uint32_t origin = 0;  // Immutable path identity, separate from current owner.
  uint64_t file = 0;
  uint32_t owner = 0;
};

uint64_t PlannedOwns(const Config& c, Kind kind, uint64_t job_id) {
  switch (kind) {
    case Kind::kFlush: return c.batch;
    case Kind::kCompaction: return (static_cast<uint64_t>(c.fanin) + 1) * c.batch;
    case Kind::kMigration: return static_cast<uint64_t>(2) * c.batch;
    case Kind::kEmpirical: return EmpiricalOwnCount(c, job_id);
  }
  return 0;
}

uint64_t PlannedReleases(const Config& c, Kind kind, uint64_t job_id) {
  return kind == Kind::kEmpirical ? c.batch - EmpiricalOwnCount(c, job_id)
                                  : PlannedOwns(c, kind, job_id);
}

struct PlannedRange {
  uint64_t jobs = 0;
  uint64_t rpcs = 0;
  uint64_t owns = 0;
  uint64_t releases = 0;
};

PlannedRange CountPlannedRange(const Config& c, uint64_t first, uint64_t last) {
  PlannedRange result;
  result.jobs = last - first;
  if (first == last) return result;
  if (c.workload == "empirical") {
    result.rpcs = result.jobs;
    result.owns = EmpiricalCumulativeOwns(c, last) -
                  EmpiricalCumulativeOwns(c, first);
    result.releases = result.jobs * c.batch - result.owns;
    return result;
  }
  if (c.workload != "mixed") {
    const Kind kind = KindFor(c, first);
    result.rpcs = result.jobs * Phases(kind);
    result.owns = result.jobs * PlannedOwns(c, kind, first);
    result.releases = result.jobs * PlannedReleases(c, kind, first);
    return result;
  }
  for (uint64_t residue = 0; residue < 5; ++residue) {
    const uint64_t offset = (residue + 5 - first % 5) % 5;
    const uint64_t first_match = first + offset;
    if (first_match >= last) continue;
    const uint64_t n = 1 + (last - 1 - first_match) / 5;
    const Kind kind = KindFor(c, first_match);
    result.rpcs += n * Phases(kind);
    result.owns += n * PlannedOwns(c, kind, first_match);
    result.releases += n * PlannedReleases(c, kind, first_match);
  }
  return result;
}

// Bounds are roughly 5% apart after the first 32 ns. Memory is fixed even for
// millions of RPCs; percentile values are upper bounds of their buckets.
class Histogram {
 public:
  static constexpr size_t kBuckets = 1024;
  Histogram() {
    uint64_t upper = 0;
    for (size_t i = 0; i + 1 < kBuckets; ++i) {
      bounds_[i] = upper;
      const uint64_t increment = std::max<uint64_t>(1, upper / 20);
      upper = upper > std::numeric_limits<uint64_t>::max() - increment
                  ? std::numeric_limits<uint64_t>::max() : upper + increment;
    }
    bounds_[kBuckets - 1] = std::numeric_limits<uint64_t>::max();
    for (auto& n : counts_) n.store(0, std::memory_order_relaxed);
  }
  void Record(uint64_t ns) {
    const size_t i = static_cast<size_t>(
        std::lower_bound(bounds_.begin(), bounds_.end(), ns) - bounds_.begin());
    counts_[i].fetch_add(1, std::memory_order_relaxed);
    total_.fetch_add(1, std::memory_order_relaxed);
    uint64_t old = max_.load(std::memory_order_relaxed);
    while (old < ns && !max_.compare_exchange_weak(
                           old, ns, std::memory_order_relaxed)) {}
  }
  uint64_t Count() const { return total_.load(std::memory_order_relaxed); }
  uint64_t Max() const { return max_.load(std::memory_order_relaxed); }
  void WriteBuckets(std::ostream& out) const {
    out << '[';
    bool first = true;
    for (size_t i = 0; i < kBuckets; ++i) {
      const uint64_t count = counts_[i].load(std::memory_order_relaxed);
      if (count == 0) continue;
      if (!first) out << ',';
      out << '[' << bounds_[i] << ',' << count << ']';
      first = false;
    }
    out << ']';
  }
  uint64_t Quantile(uint32_t permille) const {
    const uint64_t total = Count();
    if (total == 0) return 0;
    // Exact nearest rank, including p99.9, without floating-point rounding or
    // overflowing the uint64_t sample count during multiplication.
    const uint64_t rank = static_cast<uint64_t>(
        (static_cast<unsigned __int128>(permille) * total + 999) / 1000);
    uint64_t seen = 0;
    for (size_t i = 0; i < kBuckets; ++i) {
      seen += counts_[i].load(std::memory_order_relaxed);
      if (seen >= rank) return bounds_[i] == std::numeric_limits<uint64_t>::max()
                                   ? Max() : bounds_[i];
    }
    return Max();
  }
 private:
  std::array<uint64_t, kBuckets> bounds_{};
  std::array<std::atomic<uint64_t>, kBuckets> counts_{};
  std::atomic<uint64_t> total_{0};
  std::atomic<uint64_t> max_{0};
};

uint64_t ElapsedNs(TimePoint a, TimePoint b) {
  return static_cast<uint64_t>(std::max<int64_t>(
      0, std::chrono::duration_cast<Ns>(b - a).count()));
}

double Seconds(TimePoint a, TimePoint b) {
  return std::chrono::duration<double>(b - a).count();
}

struct UsageSample {
  double user_s = 0;
  double system_s = 0;
  uint64_t maxrss_kb = 0;
};

UsageSample ProcessUsage() {
  struct rusage u {};
  if (getrusage(RUSAGE_SELF, &u) != 0) throw std::runtime_error("getrusage failed");
  UsageSample out;
  out.user_s = u.ru_utime.tv_sec + u.ru_utime.tv_usec / 1e6;
  out.system_s = u.ru_stime.tv_sec + u.ru_stime.tv_usec / 1e6;
#ifdef __APPLE__
  out.maxrss_kb = static_cast<uint64_t>(u.ru_maxrss) / 1024;
#else
  out.maxrss_kb = static_cast<uint64_t>(u.ru_maxrss);
#endif
  return out;
}

struct Job {
  uint64_t id = 0;
  uint64_t run_id = 0;
  Kind kind = Kind::kFlush;
  unsigned phase = 0;
  uint32_t source = 0;
  uint32_t dest = 0;
  uint32_t origin = 0;
  uint32_t channel = 0;
  uint32_t queue = 0;
  TimePoint due;
  std::vector<std::string> inputs;
  std::vector<std::string> outputs;
  std::vector<FileIdentity> empirical_adds;
  std::vector<FileIdentity> empirical_drops;
};

Job* MakeJob(const Config& config, uint64_t id, TimePoint due) {
  std::unique_ptr<Job> job(new Job());
  job->id = id;
  job->run_id = config.run_id;
  job->kind = KindFor(config, id);
  job->origin = static_cast<uint32_t>(id % config.logical_shards);
  job->source = job->origin + 1;
  job->dest = static_cast<uint32_t>((job->source % config.logical_shards) + 1);
  job->channel = static_cast<uint32_t>(id % config.channels);
  job->queue = static_cast<uint32_t>(id % config.cq_threads);
  job->due = due;
  const uint64_t stride =
      (static_cast<uint64_t>(config.fanin) + 1) * config.batch + 1;
  const uint64_t file_base = 1 + id * stride;
  if (job->kind == Kind::kEmpirical) {
    const uint64_t own_count = EmpiricalOwnCount(config, id);
    job->empirical_adds.reserve(static_cast<size_t>(own_count));
    for (uint64_t i = 0; i < own_count; ++i) {
      job->empirical_adds.push_back(FileIdentity{
          job->origin, file_base + i, job->source});
    }
    return job.release();
  }
  const uint64_t n_inputs = job->kind == Kind::kCompaction
                                ? static_cast<uint64_t>(config.fanin) * config.batch
                                : config.batch;
  job->inputs.reserve(static_cast<size_t>(n_inputs));
  for (uint64_t i = 0; i < n_inputs; ++i) {
    job->inputs.push_back(Path(config.run_id, job->origin, file_base + i));
  }
  if (job->kind == Kind::kCompaction) {
    job->outputs.reserve(config.batch);
    for (uint32_t i = 0; i < config.batch; ++i) {
      job->outputs.push_back(Path(config.run_id, job->origin, file_base + n_inputs + i));
    }
  }
  return job.release();
}

void FillPhase(const Job& job, MutationBatch* request) {
  const std::vector<std::string>* paths = &job.inputs;
  uint32_t owner = job.source;
  bool add = false;
  switch (job.kind) {
    case Kind::kFlush:
      add = job.phase == 0;
      break;
    case Kind::kCompaction:
      paths = (job.phase == 1 || job.phase == 3) ? &job.outputs : &job.inputs;
      add = job.phase < 2;
      break;
    case Kind::kMigration:
      owner = (job.phase == 1 || job.phase == 3) ? job.dest : job.source;
      add = job.phase < 2;
      break;
    case Kind::kEmpirical:
      for (const FileIdentity& id : job.empirical_adds) {
        auto* mutation = request->add_mutations();
        mutation->set_path(Path(job.run_id, id.origin, id.file));
        mutation->set_owner(id.owner);
        mutation->set_action(ownershipbench::REGISTER);
      }
      for (const FileIdentity& id : job.empirical_drops) {
        auto* mutation = request->add_mutations();
        mutation->set_path(Path(job.run_id, id.origin, id.file));
        mutation->set_owner(id.owner);
        mutation->set_action(ownershipbench::UNREGISTER);
      }
      return;
  }
  for (const auto& path : *paths) {
    auto* mutation = request->add_mutations();
    mutation->set_path(path);
    mutation->set_owner(owner);
    mutation->set_action(add ? ownershipbench::REGISTER
                             : ownershipbench::UNREGISTER);
  }
}

struct Metrics {
  std::atomic<uint64_t> offered_jobs{0};
  std::atomic<uint64_t> offered_expected_rpcs{0};
  std::atomic<uint64_t> offered_owns{0};
  std::atomic<uint64_t> offered_releases{0};
  std::atomic<uint64_t> admitted_jobs{0};
  std::atomic<uint64_t> admitted_expected_rpcs{0};
  std::atomic<uint64_t> admitted_owns{0};
  std::atomic<uint64_t> admitted_releases{0};
  std::atomic<uint64_t> rejected_jobs{0};
  std::atomic<uint64_t> capacity_rejected_jobs{0};
  std::atomic<uint64_t> schedule_missed_jobs{0};
  std::atomic<uint64_t> pool_underflows{0};
  std::atomic<uint64_t> completed_jobs{0};
  std::atomic<uint64_t> failed_jobs{0};
  std::atomic<uint64_t> active_jobs{0};
  std::atomic<uint64_t> peak_active_jobs{0};
  std::atomic<uint64_t> rpc_started_window{0};
  std::atomic<uint64_t> rpc_started_drain{0};
  std::atomic<uint64_t> rpc_completed_window{0};
  std::atomic<uint64_t> rpc_completed_drain{0};
  std::atomic<uint64_t> rpc_success_window{0};
  std::atomic<uint64_t> rpc_success_drain{0};
  std::atomic<uint64_t> mutations_applied_window{0};
  std::atomic<uint64_t> mutations_applied_drain{0};
  std::atomic<uint64_t> owns_applied_window{0};
  std::atomic<uint64_t> owns_applied_drain{0};
  std::atomic<uint64_t> releases_applied_window{0};
  std::atomic<uint64_t> releases_applied_drain{0};
  std::atomic<uint64_t> grpc_errors{0};
  std::atomic<uint64_t> app_errors{0};
  std::atomic<uint64_t> duplicates{0};
  std::atomic<uint64_t> missing{0};
  std::atomic<uint64_t> invalid{0};
  Histogram rpc_rtt;
  Histogram lifecycle;
  Histogram start_lag;
  std::mutex done_mu;
  std::condition_variable done_cv;
};

void UpdatePeak(std::atomic<uint64_t>* peak, uint64_t sample) {
  uint64_t old = peak->load(std::memory_order_relaxed);
  while (old < sample && !peak->compare_exchange_weak(
                             old, sample, std::memory_order_relaxed)) {}
}

class Generator {
 public:
  Generator(const Config& config, TimePoint window_start, TimePoint window_end,
            std::vector<FileIdentity> initial_live)
      : config_(config), start_(window_start), end_(window_end),
        live_(std::move(initial_live)) {
    grpc::ChannelArguments args;
    args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    for (uint32_t i = 0; i < config.channels; ++i) {
      // Keep channels distinct so the channel count remains a real experimental
      // variable even if gRPC internally reuses equivalent channels.
      grpc::ChannelArguments channel_args = args;
      channel_args.SetInt("ownership_bench.channel_index", static_cast<int>(i));
      auto channel = grpc::CreateCustomChannel(
          config.target, grpc::InsecureChannelCredentials(), channel_args);
      stubs_.push_back(OwnershipBench::NewStub(channel));
      channels_.push_back(std::move(channel));
    }
    for (uint32_t i = 0; i < config.cq_threads; ++i) {
      queues_.emplace_back(new grpc::CompletionQueue());
    }
    for (uint32_t i = 0; i < config.cq_threads; ++i) {
      workers_.emplace_back([this, i] { Poll(i); });
    }
  }

  ~Generator() {
    Shutdown();
  }

  Metrics& metrics() { return metrics_; }

  // Called only before the first Offer. Completion queues have no calls yet.
  void SetWindow(TimePoint start, TimePoint end) {
    start_ = start;
    end_ = end;
  }

  void ConnectBeforeReady(uint32_t timeout_ms) {
    const auto deadline = std::chrono::system_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    for (const auto& channel : channels_) {
      if (!channel->WaitForConnected(deadline)) {
        throw std::runtime_error("load channel did not connect before barrier");
      }
    }
  }

  size_t LivePoolSize() const {
    std::lock_guard<std::mutex> lock(pool_mu_);
    return live_.size();
  }

  void Offer(uint64_t id, TimePoint due) {
    const Kind kind = KindFor(config_, id);
    metrics_.offered_jobs.fetch_add(1, std::memory_order_relaxed);
    metrics_.offered_expected_rpcs.fetch_add(Phases(kind), std::memory_order_relaxed);
    metrics_.offered_owns.fetch_add(PlannedOwns(config_, kind, id),
                                    std::memory_order_relaxed);
    metrics_.offered_releases.fetch_add(PlannedReleases(config_, kind, id),
                                        std::memory_order_relaxed);
    uint64_t active = metrics_.active_jobs.load(std::memory_order_relaxed);
    while (true) {
      if (active >= config_.max_inflight) {
        metrics_.rejected_jobs.fetch_add(1, std::memory_order_relaxed);
        metrics_.capacity_rejected_jobs.fetch_add(1, std::memory_order_relaxed);
        return;
      }
      if (metrics_.active_jobs.compare_exchange_weak(
              active, active + 1, std::memory_order_relaxed)) break;
    }
    UpdatePeak(&metrics_.peak_active_jobs, active + 1);
    metrics_.admitted_jobs.fetch_add(1, std::memory_order_relaxed);
    metrics_.admitted_expected_rpcs.fetch_add(Phases(kind), std::memory_order_relaxed);
    metrics_.admitted_owns.fetch_add(PlannedOwns(config_, kind, id),
                                     std::memory_order_relaxed);
    metrics_.admitted_releases.fetch_add(PlannedReleases(config_, kind, id),
                                         std::memory_order_relaxed);
    Job* job = MakeJob(config_, id, due);
    if (kind == Kind::kEmpirical && !ReserveEmpirical(job)) {
      metrics_.pool_underflows.fetch_add(1, std::memory_order_relaxed);
      metrics_.app_errors.fetch_add(1, std::memory_order_relaxed);
      FinishJob(job, false, Clock::now());
      return;
    }
    SendPhase(job);
  }

  void MissScheduled(uint64_t first, uint64_t last) {
    const PlannedRange missed = CountPlannedRange(config_, first, last);
    metrics_.offered_jobs.fetch_add(missed.jobs, std::memory_order_relaxed);
    metrics_.offered_expected_rpcs.fetch_add(missed.rpcs, std::memory_order_relaxed);
    metrics_.offered_owns.fetch_add(missed.owns, std::memory_order_relaxed);
    metrics_.offered_releases.fetch_add(missed.releases, std::memory_order_relaxed);
    metrics_.rejected_jobs.fetch_add(missed.jobs, std::memory_order_relaxed);
    metrics_.schedule_missed_jobs.fetch_add(missed.jobs,
                                            std::memory_order_relaxed);
  }

  bool DrainUntil(TimePoint deadline) {
    std::unique_lock<std::mutex> lock(metrics_.done_mu);
    return metrics_.done_cv.wait_until(lock, deadline, [this] {
      return metrics_.active_jobs.load(std::memory_order_acquire) == 0;
    });
  }

  void Shutdown() {
    if (shutdown_) return;
    shutdown_ = true;
    for (auto& queue : queues_) queue->Shutdown();
    for (auto& worker : workers_) worker.join();
  }

 private:
  struct Call {
    Job* job = nullptr;
    grpc::ClientContext context;
    MutationBatch request;
    BatchReply reply;
    grpc::Status status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<BatchReply>> reader;
    TimePoint sent;
    uint64_t own_count = 0;
    uint64_t release_count = 0;
  };

  bool ReserveEmpirical(Job* job) {
    const size_t needed = config_.batch - job->empirical_adds.size();
    std::lock_guard<std::mutex> lock(pool_mu_);
    if (live_.size() < needed) return false;
    job->empirical_drops.reserve(needed);
    for (size_t i = 0; i < needed; ++i) {
      // Swap-pop reserves each old file for one in-flight release. This pool is
      // metadata in the generator; the server remains the sole authority.
      uint64_t x = job->id * 0x9e3779b97f4a7c15ULL + i;
      x ^= x >> 30;
      x *= 0xbf58476d1ce4e5b9ULL;
      x ^= x >> 27;
      const size_t position = static_cast<size_t>(x % live_.size());
      job->empirical_drops.push_back(live_[position]);
      live_[position] = live_.back();
      live_.pop_back();
    }
    return true;
  }

  void SendPhase(Job* job) {
    std::unique_ptr<Call> call(new Call());
    call->job = job;
    FillPhase(*job, &call->request);
    for (const auto& mutation : call->request.mutations()) {
      if (mutation.action() == ownershipbench::REGISTER) ++call->own_count;
      else ++call->release_count;
    }
    call->context.set_deadline(std::chrono::system_clock::now() +
                               std::chrono::milliseconds(config_.deadline_ms));
    call->sent = Clock::now();
    if (job->phase == 0) metrics_.start_lag.Record(ElapsedNs(job->due, call->sent));
    if (call->sent < end_) metrics_.rpc_started_window.fetch_add(1, std::memory_order_relaxed);
    else metrics_.rpc_started_drain.fetch_add(1, std::memory_order_relaxed);
    Call* tag = call.get();
    call->reader = stubs_[job->channel]->AsyncApplyBatch(
        &call->context, call->request, queues_[job->queue].get());
    call->reader->Finish(&call->reply, &call->status, tag);
    (void)call.release();
  }

  void FinishJob(Job* job, bool success, TimePoint now) {
    metrics_.lifecycle.Record(ElapsedNs(job->due, now));
    if (success) metrics_.completed_jobs.fetch_add(1, std::memory_order_relaxed);
    else metrics_.failed_jobs.fetch_add(1, std::memory_order_relaxed);
    delete job;
    if (metrics_.active_jobs.fetch_sub(1, std::memory_order_release) == 1) {
      metrics_.done_cv.notify_all();
    }
  }

  void Poll(uint32_t queue_index) {
    void* tag = nullptr;
    bool ok = false;
    while (queues_[queue_index]->Next(&tag, &ok)) {
      std::unique_ptr<Call> call(static_cast<Call*>(tag));
      const TimePoint now = Clock::now();
      metrics_.rpc_rtt.Record(ElapsedNs(call->sent, now));
      if (now < end_) metrics_.rpc_completed_window.fetch_add(1, std::memory_order_relaxed);
      else metrics_.rpc_completed_drain.fetch_add(1, std::memory_order_relaxed);
      if (!ok || !call->status.ok()) {
        metrics_.grpc_errors.fetch_add(1, std::memory_order_relaxed);
        FinishJob(call->job, false, now);
        continue;
      }
      const uint64_t mutations = static_cast<uint64_t>(call->request.mutations_size());
      metrics_.duplicates.fetch_add(call->reply.duplicates(), std::memory_order_relaxed);
      metrics_.missing.fetch_add(call->reply.missing(), std::memory_order_relaxed);
      metrics_.invalid.fetch_add(call->reply.invalid(), std::memory_order_relaxed);
      if (now < end_) {
        metrics_.rpc_success_window.fetch_add(1, std::memory_order_relaxed);
        metrics_.mutations_applied_window.fetch_add(call->reply.applied(),
                                                    std::memory_order_relaxed);
      } else {
        metrics_.rpc_success_drain.fetch_add(1, std::memory_order_relaxed);
        metrics_.mutations_applied_drain.fetch_add(call->reply.applied(),
                                                   std::memory_order_relaxed);
      }
      if (call->reply.duplicates() || call->reply.missing() ||
          call->reply.invalid() || call->reply.applied() != mutations) {
        metrics_.app_errors.fetch_add(1, std::memory_order_relaxed);
        FinishJob(call->job, false, now);
        continue;
      }
      Job* job = call->job;
      if (now < end_) {
        metrics_.owns_applied_window.fetch_add(call->own_count,
                                               std::memory_order_relaxed);
        metrics_.releases_applied_window.fetch_add(call->release_count,
                                                   std::memory_order_relaxed);
      } else {
        metrics_.owns_applied_drain.fetch_add(call->own_count,
                                              std::memory_order_relaxed);
        metrics_.releases_applied_drain.fetch_add(call->release_count,
                                                  std::memory_order_relaxed);
      }
      if (job->kind == Kind::kEmpirical) {
        std::lock_guard<std::mutex> lock(pool_mu_);
        live_.insert(live_.end(), job->empirical_adds.begin(),
                     job->empirical_adds.end());
      }
      ++job->phase;
      if (job->phase == Phases(job->kind)) FinishJob(job, true, now);
      else SendPhase(job);  // The next phase begins only after this ACK.
    }
  }

  const Config& config_;
  TimePoint start_;
  TimePoint end_;
  Metrics metrics_;
  std::vector<std::shared_ptr<grpc::Channel>> channels_;
  std::vector<std::unique_ptr<OwnershipBench::Stub>> stubs_;
  std::vector<std::unique_ptr<grpc::CompletionQueue>> queues_;
  std::vector<std::thread> workers_;
  mutable std::mutex pool_mu_;
  std::vector<FileIdentity> live_;
  bool shutdown_ = false;
};

InspectReply Inspect(OwnershipBench::Stub* stub, uint32_t deadline_ms,
                     const std::vector<std::string>& paths = {}) {
  InspectRequest request;
  for (const auto& path : paths) request.add_paths(path);
  InspectReply reply;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(deadline_ms));
  const grpc::Status status = stub->Inspect(&context, request, &reply);
  if (!status.ok()) throw std::runtime_error("Inspect: " + status.error_message());
  return reply;
}

BatchReply Apply(OwnershipBench::Stub* stub, uint32_t deadline_ms,
                 const MutationBatch& request) {
  BatchReply reply;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(deadline_ms));
  const grpc::Status status = stub->ApplyBatch(&context, request, &reply);
  if (!status.ok()) throw std::runtime_error("ApplyBatch: " + status.error_message());
  return reply;
}

struct SetupResult {
  uint64_t batches = 0;
  uint64_t mutations = 0;
  double seconds = 0;
  std::vector<std::string> sampled_paths;
  std::vector<FileIdentity> live;
};

SetupResult Prefill(const Config& c, OwnershipBench::Stub* stub) {
  SetupResult result;
  constexpr uint64_t kPrefillBatch = 1024;  // Setup is outside the measured RPC window.
  if (c.workload == "empirical") {
    result.live.reserve(static_cast<size_t>(c.prefill_files));
  }
  const TimePoint began = Clock::now();
  for (uint64_t offset = 0; offset < c.prefill_files;) {
    MutationBatch request;
    const uint64_t count = std::min<uint64_t>(kPrefillBatch, c.prefill_files - offset);
    for (uint64_t i = 0; i < count; ++i) {
      const uint64_t index = offset + i;
      const uint32_t origin = static_cast<uint32_t>(index % c.logical_shards);
      const std::string path = Path(c.run_id, origin, (uint64_t{1} << 63) + index);
      auto* m = request.add_mutations();
      m->set_path(path);
      m->set_owner(origin + 1);
      m->set_action(ownershipbench::REGISTER);
      if (c.workload == "empirical") {
        result.live.push_back(FileIdentity{
            origin, (uint64_t{1} << 63) + index, origin + 1});
      }
      if (index == 0 || index == c.prefill_files / 2 ||
          index + 1 == c.prefill_files) result.sampled_paths.push_back(path);
    }
    const BatchReply reply = Apply(stub, c.deadline_ms, request);
    if (reply.duplicates() || reply.missing() || reply.invalid() ||
        reply.applied() != count) {
      throw std::runtime_error("prefill application error");
    }
    ++result.batches;
    result.mutations += count;
    offset += count;
  }
  result.seconds = Seconds(began, Clock::now());
  return result;
}

void VerifySamples(const Config& c, const InspectReply& snapshot,
                   const std::vector<std::string>& sampled_paths,
                   std::vector<std::string>* errors) {
  if (snapshot.states_size() != static_cast<int>(sampled_paths.size())) {
    errors->push_back("Inspect returned wrong sample count");
    return;
  }
  for (int i = 0; i < snapshot.states_size(); ++i) {
    const auto& state = snapshot.states(i);
    const uint64_t index =
        std::stoull(state.path().substr(state.path().find_last_of('/') + 1));
    const uint64_t prefill_index = index - (uint64_t{1} << 63);
    const uint32_t owner = static_cast<uint32_t>(prefill_index % c.logical_shards) + 1;
    if (state.path() != sampled_paths[static_cast<size_t>(i)] ||
        (snapshot.mode() != "noop" &&
         (state.owners_size() != 1 || state.owners(0) != owner))) {
      errors->push_back("prefill sample path/owner mismatch");
      return;
    }
    if (snapshot.mode() == "noop" && state.owners_size() != 0) {
      errors->push_back("noop unexpectedly retained owner state");
      return;
    }
  }
}

std::string JsonEscape(const std::string& s) {
  std::ostringstream out;
  out << '"';
  for (unsigned char ch : s) {
    switch (ch) {
      case '"': out << "\\\""; break;
      case '\\': out << "\\\\"; break;
      case '\n': out << "\\n"; break;
      case '\r': out << "\\r"; break;
      case '\t': out << "\\t"; break;
      default:
        if (ch < 0x20) {
          out << "\\u" << std::hex << std::setw(4) << std::setfill('0')
              << static_cast<unsigned>(ch) << std::dec;
        } else out << static_cast<char>(ch);
    }
  }
  out << '"';
  return out.str();
}

double Milliseconds(uint64_t ns) { return ns / 1e6; }

void WriteHistogram(std::ostream& out, const Histogram& h) {
  out << "{\"samples\":" << h.Count()
      << ",\"p50_ms\":" << Milliseconds(h.Quantile(500))
      << ",\"p95_ms\":" << Milliseconds(h.Quantile(950))
      << ",\"p99_ms\":" << Milliseconds(h.Quantile(990))
      << ",\"p99_9_ms\":" << Milliseconds(h.Quantile(999))
      << ",\"max_ms\":" << Milliseconds(h.Max())
      << ",\"max_ns\":" << h.Max() << ",\"buckets\":";
  h.WriteBuckets(out);
  out << '}';
}

uint64_t Delta(uint64_t after, uint64_t before) {
  return after >= before ? after - before : 0;
}

void WriteSnapshot(std::ostream& out, const InspectReply& s) {
  out << "{\"files\":" << s.files() << ",\"refs\":" << s.refs()
      << ",\"batches\":" << s.batches() << ",\"mutations\":" << s.mutations()
      << ",\"registered\":" << s.registered()
      << ",\"unregistered\":" << s.unregistered()
      << ",\"duplicates\":" << s.duplicates()
      << ",\"missing\":" << s.missing()
      << ",\"invalid\":" << s.invalid()
      << ",\"gc_decisions\":" << s.gc_decisions()
      << ",\"lock_wait_ns\":" << s.lock_wait_ns()
      << ",\"lock_hold_ns\":" << s.lock_hold_ns()
      << ",\"handler_ns\":" << s.handler_ns()
      << ",\"rss_kb\":" << s.rss_kb()
      << ",\"user_cpu_s\":" << s.user_cpu_s()
      << ",\"system_cpu_s\":" << s.system_cpu_s() << '}';
}

void WriteDelta(std::ostream& out, const InspectReply& a, const InspectReply& b) {
  out << "{\"batches\":" << Delta(b.batches(), a.batches())
      << ",\"mutations\":" << Delta(b.mutations(), a.mutations())
      << ",\"registered\":" << Delta(b.registered(), a.registered())
      << ",\"unregistered\":" << Delta(b.unregistered(), a.unregistered())
      << ",\"duplicates\":" << Delta(b.duplicates(), a.duplicates())
      << ",\"missing\":" << Delta(b.missing(), a.missing())
      << ",\"invalid\":" << Delta(b.invalid(), a.invalid())
      << ",\"gc_decisions\":" << Delta(b.gc_decisions(), a.gc_decisions())
      << ",\"lock_wait_ns\":" << Delta(b.lock_wait_ns(), a.lock_wait_ns())
      << ",\"lock_hold_ns\":" << Delta(b.lock_hold_ns(), a.lock_hold_ns())
      << ",\"handler_ns\":" << Delta(b.handler_ns(), a.handler_ns())
      << ",\"rss_kb_delta\":" << static_cast<int64_t>(b.rss_kb()) -
                                      static_cast<int64_t>(a.rss_kb())
      << ",\"user_cpu_s\":" << b.user_cpu_s() - a.user_cpu_s()
      << ",\"system_cpu_s\":" << b.system_cpu_s() - a.system_cpu_s()
      << '}';
}

int64_t UnixMicros() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
}

void WriteReady(const Config& c, const SetupResult& setup,
                const InspectReply& before) {
  const std::string temporary = c.ready_file + ".tmp." + std::to_string(getpid());
  {
    std::ofstream file(temporary, std::ios::out | std::ios::trunc);
    if (!file) throw std::runtime_error("cannot create ready marker: " + temporary);
    file << "{\"run_id\":" << c.run_id << ",\"pid\":" << getpid()
         << ",\"mode\":" << JsonEscape(before.mode())
         << ",\"partitions\":" << before.partitions()
         << ",\"prefill_files\":" << c.prefill_files
         << ",\"prefill_batches\":" << setup.batches
         << ",\"prefill_mutations\":" << setup.mutations
         << ",\"ready_unix_us\":" << UnixMicros() << "}\n";
    file.close();
    if (!file) throw std::runtime_error("cannot write ready marker: " + temporary);
  }
  if (std::rename(temporary.c_str(), c.ready_file.c_str()) != 0) {
    throw std::runtime_error("cannot publish ready marker: " + c.ready_file);
  }
}

// The controller writes a host-clock-adjusted UNIX epoch in microseconds, using
// an atomic rename after every client is ready and the CP snapshot is quiescent.
TimePoint AwaitStart(const Config& c, int64_t* target_unix_us) {
  const TimePoint deadline = Clock::now() +
      std::chrono::duration_cast<Clock::duration>(
          std::chrono::duration<double>(c.barrier_timeout_s));
  while (Clock::now() < deadline) {
    std::ifstream file(c.start_file);
    if (file) {
      std::string epoch;
      std::string extra;
      if (!(file >> epoch) || (file >> extra) || epoch.empty() ||
          !std::all_of(epoch.begin(), epoch.end(),
                       [](char ch) { return ch >= '0' && ch <= '9'; })) {
        throw std::runtime_error("start marker must contain one UNIX microsecond integer");
      }
      try {
        *target_unix_us = std::stoll(epoch);
      } catch (const std::exception&) {
        throw std::runtime_error("start marker UNIX microsecond integer is out of range");
      }
      const int64_t now_unix_us = UnixMicros();
      const TimePoint now = Clock::now();
      if (*target_unix_us < now_unix_us - 5000) {
        throw std::runtime_error("distributed start marker arrived more than 5 ms late");
      }
      const auto remaining_us = std::chrono::duration_cast<std::chrono::microseconds>(
          deadline - now).count();
      if (*target_unix_us > now_unix_us + remaining_us) {
        throw std::runtime_error("distributed start is beyond barrier timeout");
      }
      return now + std::chrono::microseconds(*target_unix_us - now_unix_us);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  throw std::runtime_error("timed out waiting for distributed start marker");
}

bool SelfTest(const Config& c, OwnershipBench::Stub* stub) {
  const InspectReply initial = Inspect(stub, c.deadline_ms);
  if (initial.mode() == "noop") throw std::runtime_error("self-test needs a stateful mode");
  if (initial.files() != 0 || initial.refs() != 0) {
    throw std::runtime_error("self-test needs a fresh, empty server");
  }
  const std::string path = Path(c.run_id, 0, 1);
  auto one = [&](uint32_t owner, ownershipbench::Action action) {
    MutationBatch request;
    auto* m = request.add_mutations();
    m->set_path(path); m->set_owner(owner); m->set_action(action);
    return Apply(stub, c.deadline_ms, request);
  };
  auto owners_equal = [&](std::vector<uint32_t> expected) {
    const InspectReply s = Inspect(stub, c.deadline_ms, {path});
    if (s.states_size() != 1 || s.states(0).path() != path) return false;
    std::vector<uint32_t> actual(s.states(0).owners().begin(),
                                 s.states(0).owners().end());
    std::sort(actual.begin(), actual.end());
    std::sort(expected.begin(), expected.end());
    return actual == expected;
  };
  if (one(1, ownershipbench::REGISTER).applied() != 1 ||
      one(2, ownershipbench::REGISTER).applied() != 1 ||
      !owners_equal({1, 2})) return false;
  const BatchReply dup = one(2, ownershipbench::REGISTER);
  if (dup.applied() != 0 || dup.duplicates() != 1 || !owners_equal({1, 2})) return false;
  if (one(1, ownershipbench::UNREGISTER).applied() != 1 ||
      !owners_equal({2})) return false;
  if (one(2, ownershipbench::UNREGISTER).applied() != 1 ||
      !owners_equal({})) return false;
  const InspectReply final = Inspect(stub, c.deadline_ms);
  return final.files() == 0 && final.refs() == 0 &&
         Delta(final.gc_decisions(), initial.gc_decisions()) == 1 &&
         Delta(final.missing(), initial.missing()) == 0 &&
         Delta(final.invalid(), initial.invalid()) == 0;
}

int Run(const Config& c) {
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
  auto control_channel = grpc::CreateCustomChannel(
      c.target, grpc::InsecureChannelCredentials(), args);
  auto control = OwnershipBench::NewStub(control_channel);
  if (c.inspect_only) {
    const InspectReply snapshot = Inspect(control.get(), c.deadline_ms);
    std::ostringstream out;
    out << std::setprecision(10) << "{\"mode\":" << JsonEscape(snapshot.mode())
        << ",\"partitions\":" << snapshot.partitions() << ",\"snapshot\":";
    WriteSnapshot(out, snapshot);
    out << "}\n";
    if (c.output.empty()) std::cout << out.str();
    else {
      std::ofstream file(c.output, std::ios::out | std::ios::trunc);
      if (!file) throw std::runtime_error("cannot open output: " + c.output);
      file << out.str();
      file.close();
      if (!file) throw std::runtime_error("cannot write output: " + c.output);
    }
    return 0;
  }
  if (c.self_test) {
    const bool ok = SelfTest(c, control.get());
    std::cout << "{\"self_test\":" << (ok ? "true" : "false")
              << ",\"run_id\":" << c.run_id << "}\n";
    return ok ? 0 : 1;
  }

  if (c.distributed && (access(c.ready_file.c_str(), F_OK) == 0 ||
                         access(c.start_file.c_str(), F_OK) == 0)) {
    throw std::runtime_error("distributed ready/start markers must not exist at launch");
  }
  const InspectReply initial = Inspect(control.get(), c.deadline_ms);
  if (!c.distributed && (initial.files() != 0 || initial.refs() != 0)) {
    throw std::runtime_error("benchmark needs a fresh, empty server process");
  }
  SetupResult setup = Prefill(c, control.get());
  const InspectReply before = Inspect(control.get(), c.deadline_ms,
                                      setup.sampled_paths);
  std::vector<std::string> errors;
  const uint64_t expected_prefill = before.mode() == "noop" ? 0 : c.prefill_files;
  if (!c.distributed &&
      (before.files() != expected_prefill || before.refs() != expected_prefill)) {
    errors.push_back("prefill file/ref count mismatch");
  }
  VerifySamples(c, before, setup.sampled_paths, &errors);

  UsageSample client_before = ProcessUsage();
  TimePoint start = Clock::now();
  TimePoint end = start + std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(c.duration_s));
  Generator generator(c, start, end, std::move(setup.live));
  int64_t target_start_unix_us = 0;
  int64_t actual_start_unix_us = 0;
  double start_lateness_ms = 0;
  if (c.distributed) {
    if (!errors.empty()) throw std::runtime_error(errors.front());
    generator.ConnectBeforeReady(c.deadline_ms);
    WriteReady(c, setup, before);
    start = AwaitStart(c, &target_start_unix_us);
    end = start + std::chrono::duration_cast<Clock::duration>(
        std::chrono::duration<double>(c.duration_s));
    generator.SetWindow(start, end);
    std::this_thread::sleep_until(start);
    actual_start_unix_us = UnixMicros();
    start_lateness_ms = Milliseconds(ElapsedNs(start, Clock::now()));
    client_before = ProcessUsage();
  }
  const long double period_ns = 1e9L * MeanPhases(c) / c.rpc_qps;
  // Compare against the actual clock window, avoiding an extra boundary job
  // from the floating-point representation of fractional second durations.
  const long double duration_ns = std::chrono::duration_cast<Ns>(end - start).count();
  const long double phase_fraction = c.phase_offset_fraction;
  const auto due_offset_ns = [&](uint64_t id) {
    return (static_cast<long double>(id) + phase_fraction) * period_ns;
  };
  // Split a shared rate among phase-shifted processes while keeping the same
  // [start,end) measurement window. Only due times strictly before end count.
  uint64_t planned_jobs = static_cast<uint64_t>(
      std::max(0.0L, std::ceil(duration_ns / period_ns - phase_fraction)));
  while (planned_jobs > 0 &&
         due_offset_ns(planned_jobs - 1) >= duration_ns) {
    --planned_jobs;
  }
  while (due_offset_ns(planned_jobs) < duration_ns) {
    ++planned_jobs;
  }
  for (uint64_t id = 0; id < planned_jobs; ++id) {
    const long double due_ns = due_offset_ns(id);
    const TimePoint due = start + Ns(static_cast<int64_t>(due_ns));
    if (Clock::now() >= end) {
      generator.MissScheduled(id, planned_jobs);
      break;
    }
    std::this_thread::sleep_until(due);
    if (Clock::now() >= end) {
      generator.MissScheduled(id, planned_jobs);
      break;
    }
    generator.Offer(id, due);
  }
  std::this_thread::sleep_until(end);
  const TimePoint schedule_finished = Clock::now();
  const uint64_t max_job_ms = static_cast<uint64_t>(c.deadline_ms) * 4 + 5000;
  const bool drained = generator.DrainUntil(
      Clock::now() + std::chrono::milliseconds(max_job_ms));
  const TimePoint drained_at = Clock::now();
  if (!drained) {
    std::cerr << "ownership_client: bounded drain timed out with "
              << generator.metrics().active_jobs.load()
              << " active jobs; aborting this invalid cell\n" << std::flush;
    std::_Exit(2);  // No CQ shutdown while a poller may start the next phase.
  }
  generator.Shutdown();
  const UsageSample client_after = ProcessUsage();
  // Other distributed clients may still be sending or draining. Only the
  // controller takes a global post-run snapshot after all clients have exited.
  const InspectReply after = c.distributed ? before :
      Inspect(control.get(), c.deadline_ms, setup.sampled_paths);
  // Empirical releases may legitimately consume any sampled prefill file.
  if (c.workload != "empirical") {
    VerifySamples(c, after, setup.sampled_paths, &errors);
  }
  const Metrics& m = generator.metrics();
  const uint64_t done = m.completed_jobs.load();
  const uint64_t failed = m.failed_jobs.load();
  const uint64_t admitted = m.admitted_jobs.load();
  const uint64_t rejected = m.rejected_jobs.load();
  const uint64_t started_window = m.rpc_started_window.load();
  const uint64_t started_drain = m.rpc_started_drain.load();
  const uint64_t completed_window = m.rpc_completed_window.load();
  const uint64_t completed_drain = m.rpc_completed_drain.load();
  const uint64_t success_window = m.rpc_success_window.load();
  const uint64_t success_drain = m.rpc_success_drain.load();
  const uint64_t mutations_window = m.mutations_applied_window.load();
  const uint64_t mutations_drain = m.mutations_applied_drain.load();
  const uint64_t owns_window = m.owns_applied_window.load();
  const uint64_t owns_drain = m.owns_applied_drain.load();
  const uint64_t releases_window = m.releases_applied_window.load();
  const uint64_t releases_drain = m.releases_applied_drain.load();
  const uint64_t ack_owns = owns_window + owns_drain;
  const uint64_t ack_releases = releases_window + releases_drain;
  const __int128 logical_final_signed =
      static_cast<__int128>(c.prefill_files) + ack_owns - ack_releases;
  const uint64_t expected_logical_final =
      logical_final_signed >= 0 &&
              logical_final_signed <= std::numeric_limits<uint64_t>::max()
          ? static_cast<uint64_t>(logical_final_signed) : 0;
  const uint64_t expected_final = c.workload == "empirical"
      ? (after.mode() == "noop" ? 0 : expected_logical_final)
      : expected_prefill;
  const double drain_s = std::max(0.0, Seconds(end, drained_at));
  if (!drained) errors.push_back("bounded drain timed out");
  if (logical_final_signed < 0 ||
      logical_final_signed > std::numeric_limits<uint64_t>::max()) {
    errors.push_back("ACK accounting produced invalid final live-file count");
  }
  if (m.pool_underflows.load() != 0) {
    errors.push_back("empirical live pool underflowed; increase prefill-files");
  }
  if (m.grpc_errors.load() || m.app_errors.load() || failed) {
    errors.push_back("RPC or application error stopped one or more lifecycle jobs");
  }
  if (!c.distributed &&
      (after.files() != expected_final || after.refs() != expected_final)) {
    errors.push_back("final file/ref count differs from ACK-based expectation");
  }
  if (c.workload == "empirical" &&
      generator.LivePoolSize() != expected_logical_final) {
    errors.push_back("generator live pool differs from ACK-based expectation");
  }
  if (!c.distributed && c.workload == "empirical" && after.mode() != "noop" &&
      Delta(after.gc_decisions(), before.gc_decisions()) != ack_releases) {
    errors.push_back("CP GC decision count differs from ACKed releases");
  }
  if (!c.distributed && (Delta(after.missing(), before.missing()) != 0 ||
      Delta(after.invalid(), before.invalid()) != 0 ||
      Delta(after.duplicates(), before.duplicates()) != 0)) {
    errors.push_back("server recorded missing/invalid/duplicate mutation");
  }
  if (done + failed != admitted || m.active_jobs.load() != 0) {
    errors.push_back("admitted lifecycle jobs did not all finish");
  }
  if (!c.distributed &&
      Delta(after.batches(), before.batches()) != success_window + success_drain) {
    errors.push_back("server batch count differs from successful RPC count");
  }
  if (!c.distributed && (Delta(after.registered(), before.registered()) +
          Delta(after.unregistered(), before.unregistered()) !=
      mutations_window + mutations_drain)) {
    errors.push_back("server mutation count differs from client ACK count");
  }
  if (!c.distributed && (Delta(after.registered(), before.registered()) != ack_owns ||
      Delta(after.unregistered(), before.unregistered()) != ack_releases)) {
    errors.push_back("server own/release counts differ from client ACK counts");
  }
  if (!c.distributed &&
      (before.mode() != after.mode() || before.partitions() != after.partitions())) {
    errors.push_back("server mode/partition count changed during run");
  }

  std::ostringstream out;
  out << std::setprecision(10);
  out << "{\n  \"schema_version\":1,\n  \"valid\":"
      << (errors.empty() ? "true" : "false")
      << ",\n  \"capacity_met\":" << (rejected == 0 ? "true" : "false")
      << ",\n  \"errors\":[";
  for (size_t i = 0; i < errors.size(); ++i) {
    if (i) out << ',';
    out << JsonEscape(errors[i]);
  }
  out << "],\n  \"config\":{\"target\":" << JsonEscape(c.target)
      << ",\"rpc_qps\":" << c.rpc_qps
      << ",\"duration_s\":" << c.duration_s
      << ",\"phase_offset_fraction\":" << c.phase_offset_fraction
      << ",\"batch\":" << c.batch
      << ",\"workload\":" << JsonEscape(c.workload)
      << ",\"fanin\":" << c.fanin
      << ",\"logical_shards\":" << c.logical_shards
      << ",\"channels\":" << c.channels
      << ",\"cq_threads\":" << c.cq_threads
      << ",\"max_inflight\":" << c.max_inflight
      << ",\"deadline_ms\":" << c.deadline_ms
      << ",\"prefill_files\":" << c.prefill_files
      << ",\"run_id\":" << c.run_id
      << ",\"own_weight\":" << c.own_weight
      << ",\"release_weight\":" << c.release_weight
      << ",\"profile_source\":" << JsonEscape(c.profile_source)
      << ",\"distributed\":" << (c.distributed ? "true" : "false")
      << "},\n";
  out << "  \"workload_accounting\":{\"offered_jobs\":" << m.offered_jobs.load()
      << ",\"offered_expected_rpcs\":" << m.offered_expected_rpcs.load()
      << ",\"offered_expected_rpcps\":" << m.offered_expected_rpcs.load() / c.duration_s
      << ",\"offered_owns\":" << m.offered_owns.load()
      << ",\"offered_releases\":" << m.offered_releases.load()
      << ",\"admitted_jobs\":" << admitted
      << ",\"admitted_expected_rpcs\":" << m.admitted_expected_rpcs.load()
      << ",\"admitted_owns\":" << m.admitted_owns.load()
      << ",\"admitted_releases\":" << m.admitted_releases.load()
      << ",\"rejected_jobs\":" << rejected
      << ",\"capacity_rejected_jobs\":" << m.capacity_rejected_jobs.load()
      << ",\"schedule_missed_jobs\":" << m.schedule_missed_jobs.load()
      << ",\"pool_underflows\":" << m.pool_underflows.load()
      << ",\"completed_jobs\":" << done
      << ",\"failed_jobs\":" << failed
      << ",\"peak_inflight_jobs\":" << m.peak_active_jobs.load() << "},\n";
  out << "  \"rpc\":{\"started_window\":" << started_window
      << ",\"completed_window\":" << completed_window
      << ",\"successful_window\":" << success_window
      << ",\"started_drain\":" << started_drain
      << ",\"completed_drain\":" << completed_drain
      << ",\"successful_drain\":" << success_drain
      << ",\"actual_started_rpcps_window\":" << started_window / c.duration_s
      << ",\"actual_completed_rpcps_window\":" << completed_window / c.duration_s
      << ",\"actual_completed_rpcps_drain\":"
      << (drain_s > 0 ? completed_drain / drain_s : 0)
      << ",\"grpc_errors\":" << m.grpc_errors.load()
      << ",\"app_errors\":" << m.app_errors.load()
      << ",\"duplicates\":" << m.duplicates.load()
      << ",\"missing\":" << m.missing.load()
      << ",\"invalid\":" << m.invalid.load() << "},\n";
  out << "  \"mutations\":{\"applied_window\":" << mutations_window
      << ",\"applied_drain\":" << mutations_drain
      << ",\"own_applied_window\":" << owns_window
      << ",\"release_applied_window\":" << releases_window
      << ",\"own_applied_drain\":" << owns_drain
      << ",\"release_applied_drain\":" << releases_drain
      << ",\"own_applied_total\":" << ack_owns
      << ",\"release_applied_total\":" << ack_releases
      << ",\"offered_own_fraction\":"
      << (m.offered_owns.load() + m.offered_releases.load() > 0
              ? static_cast<double>(m.offered_owns.load()) /
                    (m.offered_owns.load() + m.offered_releases.load()) : 0)
      << ",\"achieved_own_fraction\":"
      << (ack_owns + ack_releases > 0
              ? static_cast<double>(ack_owns) / (ack_owns + ack_releases) : 0)
      << ",\"achieved_own_fraction_window\":"
      << (owns_window + releases_window > 0
              ? static_cast<double>(owns_window) / (owns_window + releases_window) : 0)
      << ",\"successful_mutations_per_s_window\":" << mutations_window / c.duration_s
      << ",\"successful_mutations_per_s_total\":"
      << (mutations_window + mutations_drain) / (c.duration_s + drain_s) << "},\n";
  out << "  \"latency\":{\"rpc_rtt\":";
  WriteHistogram(out, m.rpc_rtt);
  out << ",\"scheduled_to_complete_lifecycle\":";
  WriteHistogram(out, m.lifecycle);
  out << ",\"generator_start_lag\":";
  WriteHistogram(out, m.start_lag);
  out << ",\"percentile_method\":\"fixed ~5% logarithmic ns buckets, upper bounds\"},\n";
  out << "  \"timing\":{\"scheduled_window_s\":" << c.duration_s
      << ",\"scheduler_overrun_s\":" << std::max(0.0, Seconds(end, schedule_finished))
      << ",\"drain_s\":" << drain_s
      << ",\"total_s\":" << Seconds(start, drained_at);
  if (c.distributed) {
    out << ",\"target_start_unix_us\":" << target_start_unix_us
        << ",\"actual_start_unix_us\":" << actual_start_unix_us
        << ",\"start_lateness_ms\":" << start_lateness_ms;
  }
  out << "},\n";
  out << "  \"client_resources\":{\"user_cpu_s\":"
      << client_after.user_s - client_before.user_s
      << ",\"system_cpu_s\":" << client_after.system_s - client_before.system_s
      << ",\"maxrss_kb_before\":" << client_before.maxrss_kb
      << ",\"maxrss_kb_after\":" << client_after.maxrss_kb << "},\n";
  out << "  \"setup\":{\"prefill_batches\":" << setup.batches
      << ",\"prefill_mutations\":" << setup.mutations
      << ",\"prefill_batch_target\":1024"
      << ",\"prefill_seconds\":" << setup.seconds
      << ",\"initial\":";
  WriteSnapshot(out, initial);
  out << "},\n  \"server\":{\"mode\":" << JsonEscape(after.mode())
      << ",\"partitions\":" << after.partitions();
  if (c.distributed) {
    out << ",\"global_validation\":\"pending_controller\"},\n"
        << "  \"correctness\":{\"scope\":\"client_only\","
        << "\"global_validation\":\"pending_controller\","
        << "\"expected_logical_live_pool\":" << expected_logical_final
        << ",\"client_live_pool\":" << generator.LivePoolSize() << "}\n}\n";
  } else {
    out << ",\"before\":";
    WriteSnapshot(out, before);
    out << ",\"after\":";
    WriteSnapshot(out, after);
    out << ",\"delta\":";
    WriteDelta(out, before, after);
    out << "},\n  \"correctness\":{\"expected_final_files\":" << expected_final
        << ",\"final_files\":" << after.files()
        << ",\"expected_final_refs\":" << expected_final
        << ",\"final_refs\":" << after.refs()
        << ",\"expected_logical_live_pool\":" << expected_logical_final
        << ",\"client_live_pool\":" << generator.LivePoolSize()
        << ",\"server_missing_delta\":" << Delta(after.missing(), before.missing())
        << ",\"server_invalid_delta\":" << Delta(after.invalid(), before.invalid())
        << ",\"server_duplicates_delta\":" << Delta(after.duplicates(), before.duplicates())
        << "}\n}\n";
  }

  if (c.output.empty()) std::cout << out.str();
  else {
    std::ofstream file(c.output, std::ios::out | std::ios::trunc);
    if (!file) throw std::runtime_error("cannot open output: " + c.output);
    file << out.str();
    if (!file) throw std::runtime_error("cannot write output: " + c.output);
    std::cout << "result=" << c.output << " valid=" << errors.empty()
              << " offered_jobs=" << m.offered_jobs.load()
              << " rejected_jobs=" << rejected << "\n";
  }
  return errors.empty() ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return Run(ParseArgs(argc, argv));
  } catch (const std::exception& e) {
    std::cerr << "ownership_client: " << e.what() << "\n";
    return 2;
  }
}
