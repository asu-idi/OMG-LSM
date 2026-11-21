// Single-process benchmark of the unchanged Table. No network or gRPC.
#include "table.h"

#include <array>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <sys/resource.h>

namespace {
using Clock = std::chrono::steady_clock;
using Time = Clock::time_point;
using ownershipbench_impl::BatchResult;
using ownershipbench_impl::Mode;
using ownershipbench_impl::Mutation;
using ownershipbench_impl::Snapshot;
using ownershipbench_impl::Table;
constexpr uint64_t kOwnWeight = 3854, kReleaseWeight = 3636;
constexpr uint64_t kWeight = kOwnWeight + kReleaseWeight;
constexpr uint64_t kNs = 1000000000;
constexpr unsigned kShards = 1024, kPartitions = 64;

uint64_t Ns(Time a, Time b) {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(b-a).count());
}

// Percentiles are bin upper bounds, with <= 3.125% nonzero quantization.
struct Histogram {
  std::array<uint64_t, 2049> bins{};
  uint64_t count = 0, sum_ns = 0, max_ns = 0;
  void Add(uint64_t ns) {
    size_t bin = 0;
    if (ns) {
      const unsigned exponent = 63u - static_cast<unsigned>(__builtin_clzll(ns));
      const uint64_t base = uint64_t{1} << exponent;
      const unsigned fraction = static_cast<unsigned>(
          (static_cast<unsigned __int128>(ns-base) * 32) / base);
      bin = 1 + exponent*32 + fraction;
    }
    ++bins[bin]; ++count; sum_ns += ns; max_ns = std::max(max_ns, ns);
  }
  void Merge(const Histogram& h) {
    for (size_t i=0; i<bins.size(); ++i) bins[i] += h.bins[i];
    count += h.count; sum_ns += h.sum_ns; max_ns = std::max(max_ns, h.max_ns);
  }
  static long double Upper(size_t bin) {
    if (!bin) return 0;
    --bin;
    return std::ceil(std::ldexp(1.0L + static_cast<long double>(bin%32+1)/32, bin/32));
  }
  long double Percentile(long double p) const {
    if (!count) return 0;
    const uint64_t rank = static_cast<uint64_t>(std::ceil(p*count));
    uint64_t seen = 0;
    for (size_t i=0; i<bins.size(); ++i) {
      seen += bins[i];
      if (seen >= rank) return std::min<long double>(Upper(i), max_ns);
    }
    return max_ns;
  }
  void Write(std::ostream& out) const {
    out << "{\"count\":" << count << ",\"mean_us\":" << (count ? static_cast<double>(sum_ns)/count/1000 : 0)
        << ",\"p50_us\":" << Percentile(.50L)/1000
        << ",\"p95_us\":" << Percentile(.95L)/1000
        << ",\"p99_us\":" << Percentile(.99L)/1000
        << ",\"max_us\":" << static_cast<double>(max_ns)/1000
        << ",\"histogram_format\":\"sparse [bin_index,count], bin0=0 ns; bin i>=1 upper_ns=ceil(2^floor((i-1)/32)*(1+(((i-1)%32)+1)/32))\""
        << ",\"histogram\":[";
    bool comma = false;
    for (size_t i=0; i<bins.size(); ++i) if (bins[i]) {
      if (comma) out << ',';
      comma = true; out << '[' << i << ',' << bins[i] << ']';
    }
    out << "]}";
  }
};

struct Config {
  unsigned threads = 32;
  uint64_t qps = 0, prefill = 800000, catchup_ns = 1000000;
  uint64_t duration_ns = 10*kNs;
  std::string output;
};
uint64_t Uint(const std::string& text) {
  if (text.empty() || text.front()=='-') throw std::runtime_error("invalid unsigned integer");
  size_t pos = 0;
  uint64_t n = std::stoull(text, &pos);
  if (pos != text.size()) throw std::runtime_error("invalid unsigned integer suffix");
  return n;
}
Config Parse(int argc, char** argv) {
  Config c;
  for (int i=1; i<argc; ++i) {
    const std::string a(argv[i]);
    const size_t equal = a.find('=');
    const std::string key = a.substr(0, equal);
    const std::string value = equal==std::string::npos ? "" : a.substr(equal+1);
    if (key=="--threads") {
      const auto n = Uint(value);
      if (n<1 || n>1024) throw std::runtime_error("threads must be 1..1024");
      c.threads = static_cast<unsigned>(n);
    } else if (key=="--qps") c.qps = Uint(value);
    else if (key=="--prefill-files") c.prefill = Uint(value);
    else if (key=="--max-catchup-us") {
      const auto us = Uint(value);
      if (us>1000000) throw std::runtime_error("max-catchup-us must be <=1000000");
      c.catchup_ns = us*1000;
    } else if (key=="--duration") {
      size_t pos = 0;
      const double seconds = std::stod(value, &pos);
      if (pos != value.size() || !std::isfinite(seconds) || seconds<=0 || seconds>3600)
        throw std::runtime_error("duration must be in (0,3600] seconds");
      c.duration_ns = static_cast<uint64_t>(std::llround(seconds*kNs));
      if (!c.duration_ns) throw std::runtime_error("duration rounds to zero");
    } else if (key=="--output") c.output = value;
    else throw std::runtime_error("unknown option: " + a);
  }
  if (c.qps>kNs) throw std::runtime_error("qps must be <=1000000000");
  if (c.prefill<c.threads) throw std::runtime_error("prefill-files must be >= threads");
  return c;
}

struct alignas(64) Worker {
  std::vector<uint64_t> live;
  std::array<std::string, kShards> prefixes;
  uint64_t next_file = 1, rng = 0;
  uint64_t own = 0, release = 0, completed = 0, late = 0;
  uint64_t own_in_window = 0, release_in_window = 0;
  uint64_t skipped = 0, errors = 0, lock_wait_ns = 0, lock_hold_ns = 0;
  uint64_t final_elapsed_ns = 0;
  Histogram direct, scheduled, lag, generation;
  std::string exception;
};
uint64_t Random(Worker& w) {
  w.rng += 0x9e3779b97f4a7c15ULL;
  return ownershipbench_impl::Mix64(w.rng);
}
unsigned Origin(uint64_t file) { return static_cast<unsigned>((file-1)%kShards); }
void Path(const Worker& w, uint64_t file, std::string& path) {
  path.assign(w.prefixes[Origin(file)]);
  char digits[24];
  const auto result = std::to_chars(digits, digits+sizeof(digits), file);
  path.append(digits, result.ptr); path.append(".sst");
}
bool Good(const BatchResult& result, bool own) {
  return result.applied==1 && result.registered==static_cast<unsigned>(own) &&
      result.unregistered==static_cast<unsigned>(!own) && result.duplicates==0 &&
      result.missing==0 && result.invalid==0 && result.gc_decisions==static_cast<unsigned>(!own);
}
struct Gate {
  std::mutex mutex;
  std::condition_variable cv;
  unsigned ready = 0;
  bool go = false;
  Time start;
};
uint64_t SlotNs(uint64_t slot, uint64_t qps) {
  return static_cast<uint64_t>(static_cast<unsigned __int128>(slot)*kNs/qps);
}

void Run(unsigned id, const Config& c, Table& table, Worker& w, Gate& gate,
         uint64_t offered) {
  Time start;
  {
    std::unique_lock<std::mutex> lock(gate.mutex);
    ++gate.ready; gate.cv.notify_all();
    gate.cv.wait(lock, [&] {return gate.go;});
    start = gate.start;
  }
  const Time end = start + std::chrono::nanoseconds(c.duration_ns);
  std::this_thread::sleep_until(start);
  try {
    std::string path; path.reserve(96);
    std::vector<Mutation> mutation(1);
    uint64_t weight = (id*kOwnWeight)%kWeight;
    uint64_t slot = id;
    while (true) {
      Time now = Clock::now();
      if (now>=end || (c.qps && slot>=offered)) break;
      Time scheduled = now;
      if (c.qps) {
        scheduled = start + std::chrono::nanoseconds(SlotNs(slot, c.qps));
        if (now>scheduled && Ns(scheduled, now)>c.catchup_ns) {
          const uint64_t cutoff_ns = Ns(start, now)-c.catchup_ns;
          const uint64_t cutoff_slot = static_cast<uint64_t>(
              (static_cast<unsigned __int128>(cutoff_ns)*c.qps + kNs-1)/kNs);
          if (cutoff_slot>slot) {
            const uint64_t skip = (cutoff_slot-slot+c.threads-1)/c.threads;
            const uint64_t available = (offered-slot+c.threads-1)/c.threads;
            w.skipped += std::min(skip, available);
            slot += skip*c.threads;
          }
          if (slot>=offered) break;
          scheduled = start + std::chrono::nanoseconds(SlotNs(slot, c.qps));
        }
        if (now<scheduled) std::this_thread::sleep_until(scheduled);
        now = Clock::now();
        if (now>=end) break;
      }
      const Time generation_begin = now;
      weight += kOwnWeight;
      const bool own = weight>=kWeight;
      if (own) weight -= kWeight;
      if (!own && w.live.empty()) {
        ++w.errors; w.exception = "release selected with empty live pool"; break;
      }
      const size_t selected = own ? 0 : Random(w)%w.live.size();
      const uint64_t file = own ? w.next_file++ : w.live[selected];
      Path(w, file, path);
      mutation[0] = Mutation{path, Origin(file)+1, own ? 1u : 2u};
      const Time call_begin = Clock::now();
      if (call_begin>=end) break;
      const BatchResult result = table.ApplyBatch(mutation);
      const Time call_end = Clock::now();
      const uint64_t direct_ns = Ns(call_begin, call_end);
      w.direct.Add(direct_ns);
      w.generation.Add(Ns(generation_begin, call_begin));
      w.lag.Add(c.qps ? Ns(scheduled, call_begin) : 0);
      w.scheduled.Add(c.qps ? Ns(scheduled, call_end) : direct_ns);
      w.lock_wait_ns += result.lock_wait_ns;
      w.lock_hold_ns += result.lock_hold_ns;
      if (own) ++w.own; else ++w.release;
      if (call_end<end) {
        ++w.completed;
        if (own) ++w.own_in_window; else ++w.release_in_window;
      } else ++w.late;
      if (!Good(result, own)) ++w.errors;
      else if (own) w.live.push_back(file);
      else {w.live[selected] = w.live.back(); w.live.pop_back();}
      if (c.qps) slot += c.threads;
    }
  } catch (const std::exception& e) {
    ++w.errors; w.exception = e.what();
  }
  w.final_elapsed_ns = Ns(start, Clock::now());
}

std::string JsonString(const std::string& s) {
  std::ostringstream out; out << '"';
  for (unsigned char ch : s) {
    if (ch=='"' || ch=='\\') out << '\\' << ch;
    else if (ch=='\n') out << "\\n";
    else if (ch<32) out << "\\u" << std::hex << std::setw(4) << std::setfill('0') << unsigned(ch) << std::dec;
    else out << ch;
  }
  out << '"'; return out.str();
}
double Cpu(const rusage& r) {
  return r.ru_utime.tv_sec + r.ru_utime.tv_usec/1e6 + r.ru_stime.tv_sec + r.ru_stime.tv_usec/1e6;
}
void SnapshotJson(std::ostream& out, const Snapshot& s) {
  out << "{\"files\":" << s.files << ",\"refs\":" << s.refs
      << ",\"batches\":" << s.batches << ",\"mutations\":" << s.mutations
      << ",\"registered\":" << s.registered << ",\"unregistered\":" << s.unregistered
      << ",\"duplicates\":" << s.duplicates << ",\"missing\":" << s.missing
      << ",\"invalid\":" << s.invalid << ",\"gc_decisions\":" << s.gc_decisions
      << ",\"lock_wait_ns\":" << s.lock_wait_ns << ",\"lock_hold_ns\":" << s.lock_hold_ns
      << ",\"handler_ns\":" << s.handler_ns << '}';
}
}  // namespace

int main(int argc, char** argv) {
  try {
    const Config c = Parse(argc, argv);
    Table table(Mode::kStripedId, kPartitions, 0);
    std::vector<Worker> workers(c.threads);
    const Time prefill_begin = Clock::now();
    std::vector<Mutation> mutation(1);
    std::string path; path.reserve(96);
    for (unsigned i=0; i<c.threads; ++i) {
      Worker& w = workers[i];
      w.rng = ownershipbench_impl::Mix64(i+1);
      const uint64_t n = c.prefill/c.threads + (i<c.prefill%c.threads);
      w.live.reserve(n+65536);
      for (unsigned shard=0; shard<kShards; ++shard)
        w.prefixes[shard] = "/ownership_bench/run_" + std::to_string(i+1) +
            "/shard_" + std::to_string(shard) + "/";
      for (uint64_t j=0; j<n; ++j) {
        const uint64_t file = w.next_file++;
        Path(w, file, path);
        mutation[0] = Mutation{path, Origin(file)+1, 1};
        if (!Good(table.ApplyBatch(mutation), true)) throw std::runtime_error("prefill failed");
        w.live.push_back(file);
      }
    }
    const Snapshot before = table.Inspect({});
    const uint64_t prefill_ns = Ns(prefill_begin, Clock::now());
    const bool prefill_valid = before.files==c.prefill && before.refs==c.prefill &&
        before.batches==c.prefill && before.mutations==c.prefill && before.registered==c.prefill &&
        !before.unregistered && !before.duplicates && !before.missing && !before.invalid && !before.gc_decisions;
    if (!prefill_valid) throw std::runtime_error("prefill snapshot mismatch");
    const uint64_t offered = c.qps ? static_cast<uint64_t>(
        (static_cast<unsigned __int128>(c.duration_ns)*c.qps+kNs-1)/kNs) : 0;
    Gate gate;
    std::vector<std::thread> threads;
    for (unsigned i=0; i<c.threads; ++i)
      threads.emplace_back(Run, i, std::cref(c), std::ref(table), std::ref(workers[i]), std::ref(gate), offered);
    rusage cpu_before{}, cpu_after{};
    {
      std::unique_lock<std::mutex> lock(gate.mutex);
      gate.cv.wait(lock, [&] {return gate.ready==c.threads;});
      gate.start = Clock::now()+std::chrono::milliseconds(200);
      getrusage(RUSAGE_SELF, &cpu_before);
      gate.go = true; gate.cv.notify_all();
    }
    for (auto& thread : threads) thread.join();
    getrusage(RUSAGE_SELF, &cpu_after);
    const Snapshot after = table.Inspect({});
    uint64_t own=0, release=0, completed=0, late=0, skipped=0, errors=0, live=0;
    uint64_t own_window=0, release_window=0, lock_wait=0, lock_hold=0, elapsed_ns=0;
    Histogram direct, scheduled, lag, generation;
    for (const Worker& w : workers) {
      own+=w.own; release+=w.release; completed+=w.completed; late+=w.late;
      own_window+=w.own_in_window; release_window+=w.release_in_window;
      skipped+=w.skipped; errors+=w.errors; live+=w.live.size();
      lock_wait+=w.lock_wait_ns; lock_hold+=w.lock_hold_ns;
      elapsed_ns=std::max(elapsed_ns, w.final_elapsed_ns);
      direct.Merge(w.direct); scheduled.Merge(w.scheduled); lag.Merge(w.lag); generation.Merge(w.generation);
    }
    const uint64_t calls = own+release;
    const long double ratio_error = std::abs(static_cast<long double>(own)-
        static_cast<long double>(calls)*kOwnWeight/kWeight);
    const uint64_t expected_files = c.prefill+own-release;
    const bool valid = prefill_valid && !errors && completed+late==calls && direct.count==calls &&
        (!c.qps || (calls<=offered && skipped<=offered-calls)) && ratio_error<=c.threads &&
        live==expected_files && after.files==expected_files && after.refs==expected_files &&
        after.batches==c.prefill+calls && after.mutations==c.prefill+calls &&
        after.registered==c.prefill+own && after.unregistered==release && after.gc_decisions==release &&
        !after.duplicates && !after.missing && !after.invalid &&
        after.lock_wait_ns-before.lock_wait_ns==lock_wait &&
        after.lock_hold_ns-before.lock_hold_ns==lock_hold;
    const double duration = static_cast<double>(c.duration_ns)/kNs;
    const double cpu_seconds = Cpu(cpu_after)-Cpu(cpu_before);
#ifdef __APPLE__
    const double rss_mib = static_cast<double>(cpu_after.ru_maxrss)/(1024*1024);
#else
    const double rss_mib = static_cast<double>(cpu_after.ru_maxrss)/1024;
#endif
    std::ostringstream out; out << std::setprecision(12) << std::boolalpha;
    out << "{\n\"valid\":" << valid << ",\"mode\":\"striped_id\",\"partitions\":64,\"reserve_files\":0,\"batch_size\":1"
        << ",\"threads\":" << c.threads << ",\"qps\":" << c.qps << ",\"duration_s\":" << duration
        << ",\"prefill_files\":" << c.prefill << ",\"own_weight\":3854,\"release_weight\":3636"
        << ",\"logical_shards_per_worker\":1024,\"max_catchup_us\":" << c.catchup_ns/1000
        << ",\"scope\":\"unchanged benchmark Table::ApplyBatch including its global atomic statistics; excludes network, gRPC, protobuf, durability and HDFS deletion; throughput includes workload generation, validation and timer/histogram bookkeeping\""
        << ",\"arrival_model\":\"qps=0 is unpaced; otherwise uniformly staggered global slots distributed across workers, with bounded catch-up; arrivals older than max_catchup are skipped and counted; one synchronous table call at a time per worker\""
        << ",\"latency_population\":\"all started calls, including completions after deadline; skipped or unstarted arrivals have no latency sample\""
        << ",\"offered_expected\":";
    if (c.qps) out << offered; else out << "null";
    out << ",\"started_calls\":" << calls << ",\"completed_in_window\":" << completed
        << ",\"completed_after_deadline\":" << late << ",\"skipped_stale_arrivals\":" << skipped
        << ",\"unstarted_arrivals\":";
    if (c.qps) out << offered-calls; else out << "null";
    out << ",\"completion_fraction\":";
    if (c.qps) out << static_cast<double>(completed)/offered; else out << "null";
    out << ",\"achieved_ops_s\":" << completed/duration
        << ",\"own_calls\":" << own << ",\"release_calls\":" << release
        << ",\"own_in_window\":" << own_window << ",\"release_in_window\":" << release_window
        << ",\"own_ratio_count_error\":" << ratio_error << ",\"worker_errors\":" << errors
        << ",\"live_pool_files\":" << live << ",\"prefill_s\":" << static_cast<double>(prefill_ns)/kNs
        << ",\"worker_elapsed_s\":" << static_cast<double>(elapsed_ns)/kNs
        << ",\"cpu_seconds_excluding_prefill\":" << cpu_seconds
        << ",\"avg_cpu_cores_per_measurement_second\":" << cpu_seconds/duration
        << ",\"process_peak_rss_mib_including_prefill\":" << rss_mib
        << ",\"mean_lock_wait_us\":" << (calls ? static_cast<double>(lock_wait)/calls/1000 : 0)
        << ",\"mean_lock_hold_us\":" << (calls ? static_cast<double>(lock_hold)/calls/1000 : 0)
        << ",\"direct_call_latency\":"; direct.Write(out);
    out << ",\"scheduled_to_complete_latency\":"; scheduled.Write(out);
    out << ",\"schedule_to_call_lag\":"; lag.Write(out);
    out << ",\"generation_before_call\":"; generation.Write(out);
    out << ",\"prefill_snapshot\":"; SnapshotJson(out, before);
    out << ",\"final_snapshot\":"; SnapshotJson(out, after);
    out << ",\"workers\":[";
    for (unsigned i=0; i<c.threads; ++i) {
      if (i) out << ',';
      const Worker& w = workers[i];
      out << "{\"id\":" << i << ",\"own\":" << w.own << ",\"release\":" << w.release
          << ",\"completed_in_window\":" << w.completed << ",\"completed_after_deadline\":" << w.late
          << ",\"skipped_stale_arrivals\":" << w.skipped << ",\"errors\":" << w.errors
          << ",\"exception\":" << JsonString(w.exception) << '}';
    }
    out << "]\n}\n";
    if (!c.output.empty()) {
      std::ofstream file(c.output);
      if (!file || !(file << out.str())) throw std::runtime_error("could not write output: " + c.output);
    }
    std::cout << out.str();
    return valid ? 0 : 2;
  } catch (const std::exception& e) {
    std::cerr << "local_table_bench: " << e.what() << '\n';
    return 1;
  }
}
