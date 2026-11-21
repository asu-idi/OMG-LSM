// userclient/workload/trace.h
//
// [trace-replay 2026-10-17] Raw-trace replay (--workload=trace --trace_file=PATH): replays an
// RTRACE file -- integer-key operations a converter produced from a real trace (first IBM Cloud
// Object Storage 053, later Twitter memcache cluster 50, [trace-order 2026-10-20] the KV-cache
// index trace) -- through the EXISTING machinery unchanged: the three open-loop pools, routing,
// stop-and-go, migration, histograms and CSVs. The trace's own timestamps are dropped; requests are
// issued open-loop at the chosen rate, in trace order.
//
// RTRACE v1 (fixed contract; little-endian; the converter writes exactly this):
//   off  0: char   magic[8]  = "RTRACE01"
//   off  8: uint64 key_space   // every key < key_space; must equal the client's --key_space
//   off 16: uint64 n_put
//   off 24: uint64 n_get
//   off 32: uint64 n_scan
//   off 40: uint64 n_load
//   off 48: uint64 flags       // 0 in v1; nonzero rejected
//   off 56: uint64 reserved    // 0
//   off 64: PUT  records [n_put]  : { uint64 key; uint32 value_size; uint32 pos; }
//           GET  records [n_get]  : { uint64 key; uint32 zero;       uint32 pos; }
//           SCAN records [n_scan] : { uint64 key; uint32 scan_len;   uint32 pos; }  // [key, key+scan_len)
//           LOAD records [n_load] : { uint64 key; uint32 value_size; uint32 zero; } // strictly increasing key
//   file size == 64 + 16 * (n_put + n_get + n_scan + n_load)
// `pos` = index of the source trace request that produced the record (several PUT records may share
// one pos: all chunks of an object, then its metadata key); non-decreasing within each array. Keys
// may have holes -- unused ids exist only to place shard boundaries; the router splits [0,key_space)
// evenly.
//
// [trace-order 2026-10-20] RTRACE v2 (order-preserving): ONE op
// array in replay order, then the LOAD records:
//   off  0: char   magic[8]  = "RTRACE02"
//   off  8: uint64 key_space
//   off 16: uint64 n_ops
//   off 24: uint64 n_load
//   off 32: uint64 flags = 0,  off 40: uint64 reserved = 0
//   off 48: OP records [n_ops] : { uint64 key; uint32 arg; uint32 pos; uint32 stream; uint8 op; uint8 pad[3]; } // 24 B
//           op 1 = PUT (arg = value_size >= 1), 2 = GET (arg 0 = a hit is expected; arg 1 = the
//           converter's first-miss PROBE, an EXPECTED empty), 3 = SCAN (arg = scan_len >= 1, key +
//           scan_len <= key_space); pos = source request index, non-decreasing; stream = affinity id
//           (the ordered replay keeps every op of one stream in file order).
//   then LOAD records [n_load] : { uint64 key; uint32 value_size; uint32 zero; }   // as v1
//   file size == 48 + 24 * n_ops + 16 * n_load
// Either version replays in either mode: the pool mode draws a v2 file through per-type index
// arrays built on demand (EnablePoolStreams; probes become plain GETs there); the ordered mode
// replays a v1 file through its pos-merged order (EnableOrdered: equal pos => GET, SCAN, PUT) with
// stream = a hash of the key (per-key order; v1 carries no stream id).
//
// Sharing: the file is mapped read-only ONCE per process (registry keyed by path); every
// TraceWorkload instance (one per worker thread in each pool) shares that mapping and three
// process-wide atomic cursors, so the N threads of a pool collectively replay that pool's stream in
// trace order (each fetch_add hands out the next record exactly once). Streams wrap independently;
// the thread whose fetch_add crosses a boundary logs "[trace] <stream> wrapped: pass k" once.
#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "workload.h"

namespace keygroup {

// [trace-replay 2026-10-17] [lo,hi) as consecutive sub-ranges of at most `s` keys (s==0 => one
// range, i.e. no split). Pure + generic (used by --scan_split for ANY workload: the server answers
// a scan with ONE u32-length message built whole in memory, so an IBM053 4,861 x 1 MiB scan
// overflows the u32 and even 1.4 GiB is held whole twice -- the client splits, the server stays
// unchanged); unit-tested in tools/test_trace_workload.cc.
inline std::vector<std::pair<uint64_t, uint64_t>> SplitRange(uint64_t lo, uint64_t hi, uint64_t s) {
  std::vector<std::pair<uint64_t, uint64_t>> out;
  if (hi <= lo) return out;
  if (s == 0 || hi - lo <= s) { out.emplace_back(lo, hi); return out; }
  for (uint64_t a = lo; a < hi; a += s) out.emplace_back(a, std::min(a + s, hi));
  return out;
}

struct TraceRec {
  uint64_t key;
  uint32_t a;  // PUT/LOAD: value_size; SCAN: scan_len; GET: 0
  uint32_t b;  // PUT/GET/SCAN: pos; LOAD: 0
};
static_assert(sizeof(TraceRec) == 16, "RTRACE records are 16 bytes");

// [trace-order 2026-10-20] one op of the ordered stream (= an RTRACE v2 record; synthesized for v1).
struct TraceOp {
  uint64_t key;
  uint32_t arg;     // PUT: value_size; SCAN: scan_len; GET: 0 = hit expected, 1 = expected-miss probe
  uint32_t pos;     // source request index (non-decreasing in file order)
  uint32_t stream;  // affinity id: worker = stream % W
  uint8_t op;       // TOP_PUT / TOP_GET / TOP_SCAN
  uint8_t pad[3];
};
static_assert(sizeof(TraceOp) == 24, "RTRACE v2 op records are 24 bytes");
enum : uint8_t { TOP_PUT = 1, TOP_GET = 2, TOP_SCAN = 3 };

// [trace-order 2026-10-20] splitmix64 finalizer: the v1 stream id (per-key order; independent of
// router.h so this header stays self-contained).
inline uint64_t TraceHash64(uint64_t x) {
  x += 0x9E3779B97F4A7C15ull;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
  return x ^ (x >> 31);
}

class TraceData {
 public:
  enum Stream { kPutS = 0, kGetS = 1, kScanS = 2 };
  struct StreamStat { uint64_t cur, n, idx, pass; uint32_t pos; };

  // Map + validate PATH once per process; later calls (one per worker thread) return the shared
  // instance. Any problem aborts with a clear "[trace] ..." message: a bad file must kill the run
  // at startup, not feed garbage ops into a measured cell.
  static TraceData* Get(const std::string& path, uint64_t expect_key_space) {
    static std::mutex mu;
    static std::map<std::string, TraceData*>* reg = new std::map<std::string, TraceData*>();
    std::lock_guard<std::mutex> lk(mu);
    auto it = reg->find(path);
    if (it == reg->end()) {
      TraceData* d = new TraceData();
      d->Load(path, expect_key_space);
      it = reg->emplace(path, d).first;
    } else if (it->second->key_space_ != expect_key_space) {
      Die(path, "re-opened with a different --key_space");
    }
    return it->second;
  }

  // The next record of a stream, in trace order across every thread of the pool (shared cursor).
  TraceRec Draw(Stream s) {
    const uint64_t n = n_[s];
    if (n == 0) Die(path_, StreamName(s) + std::string(" stream is empty but was drawn from"));
    const uint64_t i = cur_[s].fetch_add(1, std::memory_order_relaxed);
    if (i != 0 && i % n == 0) {  // this fetch_add crossed the boundary: log once per pass
      wraps_[s].fetch_add(1, std::memory_order_relaxed);
      fprintf(stderr, "[trace] %s wrapped: pass %llu\n", StreamName(s), (unsigned long long)(i / n + 1));
    }
    return RecAt(s, i % n);
  }

  // For the periodic "[trace] t=..." line: cursor within the pass, total, 1-based pass, and the
  // pos of the record AT the cursor (= the next one to be drawn).
  StreamStat Stat(Stream s) const {
    const uint64_t cur = (s == kPutS && n_put_pools_ > 0) ? put_pool_cur_[0].load(std::memory_order_relaxed)
                                                          : cur_[s].load(std::memory_order_relaxed), n = n_[s];
    if (n == 0) return {cur, 0, 0, 0, 0};
    return {cur, n, cur % n, cur / n + 1, RecAt(s, cur % n).b};
  }
  uint64_t Wraps(Stream s) const { return wraps_[s].load(std::memory_order_relaxed); }

  // [put pools 2026-11-01] --put_pool_per_shard=1: one PUT cursor PER SHARD POOL. Every pool replays the whole PUT
  // stream at the full PUT rate and sends only the records its shard owns at draw time (client_main put_worker), so
  // the shared cursor -- which hands each record to exactly one thread -- would drop the records drawn by the wrong
  // pool. Pool 0's cursor feeds the "[trace] t=" line and the wrap log; the pools pace identically, so they stay
  // within a few records of each other.
  void EnablePutPools(int n) {
    put_pool_cur_.reset(new std::atomic<uint64_t>[n]);
    for (int i = 0; i < n; i++) put_pool_cur_[i].store(0, std::memory_order_relaxed);
    n_put_pools_ = n;
  }
  int NPutPools() const { return n_put_pools_; }
  TraceRec DrawPut(int pool) {
    if (pool < 0 || pool >= n_put_pools_) return Draw(kPutS);
    const uint64_t n = n_[kPutS];
    if (n == 0) Die(path_, "put stream is empty but was drawn from");
    const uint64_t i = put_pool_cur_[pool].fetch_add(1, std::memory_order_relaxed);
    if (pool == 0 && i != 0 && i % n == 0) {
      wraps_[kPutS].fetch_add(1, std::memory_order_relaxed);
      fprintf(stderr, "[trace] put wrapped: pass %llu (pool 0 of %d per-shard pools)\n", (unsigned long long)(i / n + 1), n_put_pools_);
    }
    return RecAt(kPutS, i % n);
  }

  uint64_t KeySpace() const { return key_space_; }
  int Version() const { return version_; }
  uint64_t NPut() const { return n_[kPutS]; }
  uint64_t NGet() const { return n_[kGetS]; }
  uint64_t NScan() const { return n_[kScanS]; }
  uint64_t NProbe() const { return n_probe_; }  // v2 GETs with arg == 1 (expected empties)
  uint64_t NLoad() const { return n_load_; }
  const TraceRec* Load() const { return load_; }
  uint32_t MaxLoadVs() const { return max_load_vs_; }
  uint32_t MaxPutVs() const { return max_put_vs_; }
  uint64_t LoadBytes() const { return load_bytes_; }

  // ---- [trace-order 2026-10-20] ordered replay -------------------------------------------------
  // v2: the op array as is. v1: a pos-merged order built here (equal pos => GET, SCAN, PUT; this is
  // the order the converter's request produced them in, reads of an object before its re-write).
  void EnableOrdered() {
    if (version_ == 2 || !merged_.empty()) return;
    const uint64_t total = n_[kPutS] + n_[kGetS] + n_[kScanS];
    merged_.reserve((size_t)total);
    uint64_t i[3] = {0, 0, 0};
    const Stream order[3] = {kGetS, kScanS, kPutS};  // tie order at equal pos
    while (merged_.size() < total) {
      int best = -1;
      uint32_t best_pos = 0;
      for (Stream s : order) {
        if (i[s] >= n_[s]) continue;
        const uint32_t p = arr_[s][i[s]].b;
        if (best < 0 || p < best_pos) { best = (int)s; best_pos = p; }
      }
      merged_.push_back(((uint64_t)best << 62) | i[best]);
      i[best]++;
    }
  }
  uint64_t NOrdered() const { return version_ == 2 ? n_ops_ : n_[kPutS] + n_[kGetS] + n_[kScanS]; }
  TraceOp OrderedAt(uint64_t i) const {
    if (version_ == 2) return ops_[i];
    const uint64_t e = merged_[(size_t)i];
    const Stream s = (Stream)(e >> 62);
    const TraceRec& r = arr_[s][e & ((1ull << 62) - 1)];
    TraceOp o{};
    o.key = r.key;
    o.arg = (s == kGetS) ? 0 : r.a;
    o.pos = r.b;
    o.stream = (uint32_t)TraceHash64(r.key);   // v1: per-key order
    o.op = (s == kPutS) ? TOP_PUT : (s == kGetS ? TOP_GET : TOP_SCAN);
    return o;
  }
  static int WorkerFor(const TraceOp& op, int W) { return W <= 1 ? 0 : (int)(op.stream % (uint32_t)W); }

  // ---- [trace-order 2026-10-20] pool replay of a v2 file ----------------------------------------
  // Per-type index arrays (8 B per op) so the three pools can draw a v2 file as if it were v1.
  void EnablePoolStreams() {
    if (version_ == 1 || !idx_[kPutS].empty() || !idx_[kGetS].empty() || !idx_[kScanS].empty()) return;
    for (int s = 0; s < 3; s++) idx_[s].reserve((size_t)n_[s]);
    for (uint64_t i = 0; i < n_ops_; i++) {
      const uint8_t op = ops_[i].op;
      idx_[op == TOP_PUT ? kPutS : (op == TOP_GET ? kGetS : kScanS)].push_back(i);
    }
  }

  static const char* StreamName(Stream s) { return s == kPutS ? "put" : (s == kGetS ? "get" : "scan"); }

 private:
  static void Die(const std::string& path, const std::string& why) {
    fprintf(stderr, "[trace] FATAL %s: %s\n", path.empty() ? "<no --trace_file>" : path.c_str(), why.c_str());
    exit(2);
  }
  static uint64_t RdU64(const unsigned char* p) { uint64_t v; memcpy(&v, p, 8); return v; }

  // record i of stream s as the pool-mode {key, a, b} triple (v2: through the index arrays)
  TraceRec RecAt(Stream s, uint64_t i) const {
    if (version_ == 1) return arr_[s][i];
    if (idx_[s].empty()) Die(path_, "v2 file drawn by a pool before EnablePoolStreams()");
    const TraceOp& o = ops_[idx_[s][(size_t)i]];
    return TraceRec{o.key, s == kGetS ? 0u : o.arg, o.pos};
  }

  void Load(const std::string& path, uint64_t expect_key_space) {
    path_ = path;
    if (path.empty()) Die(path, "--workload=trace needs --trace_file=PATH");
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) Die(path, std::string("open: ") + strerror(errno));
    struct stat st{};
    if (fstat(fd, &st) != 0) { ::close(fd); Die(path, std::string("fstat: ") + strerror(errno)); }
    const uint64_t fsz = (uint64_t)st.st_size;
    if (fsz < 48) { ::close(fd); Die(path, "shorter than the header"); }
    void* m = mmap(nullptr, (size_t)fsz, PROT_READ, MAP_PRIVATE, fd, 0);
    ::close(fd);  // the mapping keeps its own reference
    if (m == MAP_FAILED) Die(path, std::string("mmap: ") + strerror(errno));
    const unsigned char* base = (const unsigned char*)m;
    if (memcmp(base, "RTRACE02", 8) == 0) { LoadV2(base, fsz, expect_key_space); return; }
    if (fsz < 64) Die(path, "shorter than the 64-byte header");
    if (memcmp(base, "RTRACE01", 8) != 0) Die(path, "bad magic (want RTRACE01 or RTRACE02)");
    version_ = 1;
    key_space_ = RdU64(base + 8);
    const uint64_t n_put = RdU64(base + 16), n_get = RdU64(base + 24), n_scan = RdU64(base + 32),
                   n_load = RdU64(base + 40), flags = RdU64(base + 48), reserved = RdU64(base + 56);
    if (flags != 0) Die(path, "flags != 0 (only RTRACE v1, flags=0, is supported)");
    if (reserved != 0) Die(path, "reserved != 0");
    const uint64_t total = n_put + n_get + n_scan + n_load;  // tens of MB => no overflow concern
    if (fsz != 64 + 16 * total)
      Die(path, "file size " + std::to_string(fsz) + " != 64 + 16*" + std::to_string(total) + " records");
    if (key_space_ != expect_key_space)
      Die(path, "trace key_space " + std::to_string(key_space_) + " != --key_space " +
                std::to_string(expect_key_space) + " (the router splits [0,key_space) evenly)");
    const TraceRec* recs = (const TraceRec*)(base + 64);  // off 64 is 8-aligned; records are 16 B
    arr_[kPutS] = recs;                  n_[kPutS] = n_put;
    arr_[kGetS] = recs + n_put;          n_[kGetS] = n_get;
    arr_[kScanS] = recs + n_put + n_get; n_[kScanS] = n_scan;
    load_ = recs + n_put + n_get + n_scan;
    n_load_ = n_load;
    // One validation pass over all four arrays (the file is tens of MB): contract facts checked
    // up front so a converter bug aborts the run at startup with the record index, instead of
    // shipping wrong ops into a measured cell.
    auto die_at = [&](const char* arr, uint64_t i, const std::string& why) {
      Die(path, std::string(arr) + "[" + std::to_string(i) + "]: " + why);
    };
    uint32_t prev_pos = 0;
    for (uint64_t i = 0; i < n_put; i++) {
      const TraceRec& r = arr_[kPutS][i];
      if (r.key >= key_space_) die_at("put", i, "key >= key_space");
      if (r.a == 0) die_at("put", i, "value_size == 0");
      if (i && r.b < prev_pos) die_at("put", i, "pos decreases");
      prev_pos = r.b;
      max_put_vs_ = std::max(max_put_vs_, r.a);
    }
    prev_pos = 0;
    for (uint64_t i = 0; i < n_get; i++) {
      const TraceRec& r = arr_[kGetS][i];
      if (r.key >= key_space_) die_at("get", i, "key >= key_space");
      if (r.a != 0) die_at("get", i, "zero field != 0");
      if (i && r.b < prev_pos) die_at("get", i, "pos decreases");
      prev_pos = r.b;
    }
    prev_pos = 0;
    for (uint64_t i = 0; i < n_scan; i++) {
      const TraceRec& r = arr_[kScanS][i];
      if (r.a == 0) die_at("scan", i, "scan_len == 0");
      if (r.key >= key_space_ || r.key + r.a > key_space_) die_at("scan", i, "key + scan_len > key_space");
      if (i && r.b < prev_pos) die_at("scan", i, "pos decreases");
      prev_pos = r.b;
    }
    ValidateLoad(path);
    fprintf(stderr,
            "[trace] %s: key_space=%llu put=%llu get=%llu scan=%llu load=%llu (load bytes=%.1fMiB, "
            "max value put=%uB load=%uB)\n",
            path.c_str(), (unsigned long long)key_space_, (unsigned long long)n_put,
            (unsigned long long)n_get, (unsigned long long)n_scan, (unsigned long long)n_load,
            load_bytes_ / 1048576.0, max_put_vs_, max_load_vs_);
  }

  // [trace-order 2026-10-20] RTRACE v2: same facts checked up front, plus the op codes, the GET
  // arg range (0/1), the zero pad and the single pos order over the whole op array.
  void LoadV2(const unsigned char* base, uint64_t fsz, uint64_t expect_key_space) {
    const std::string& path = path_;
    version_ = 2;
    key_space_ = RdU64(base + 8);
    const uint64_t n_ops = RdU64(base + 16), n_load = RdU64(base + 24), flags = RdU64(base + 32),
                   reserved = RdU64(base + 40);
    if (flags != 0) Die(path, "flags != 0 (RTRACE v2 flags must be 0)");
    if (reserved != 0) Die(path, "reserved != 0");
    if (fsz != 48 + 24 * n_ops + 16 * n_load)
      Die(path, "file size " + std::to_string(fsz) + " != 48 + 24*" + std::to_string(n_ops) + " ops + 16*" +
                std::to_string(n_load) + " load records");
    if (key_space_ != expect_key_space)
      Die(path, "trace key_space " + std::to_string(key_space_) + " != --key_space " +
                std::to_string(expect_key_space) + " (the router splits [0,key_space) evenly)");
    ops_ = (const TraceOp*)(base + 48);  // off 48 is 8-aligned; records are 24 B
    n_ops_ = n_ops;
    load_ = (const TraceRec*)(base + 48 + 24 * n_ops);
    n_load_ = n_load;
    auto die_at = [&](uint64_t i, const std::string& why) {
      Die(path, "op[" + std::to_string(i) + "]: " + why);
    };
    uint32_t prev_pos = 0;
    for (uint64_t i = 0; i < n_ops; i++) {
      const TraceOp& o = ops_[i];
      if (o.key >= key_space_) die_at(i, "key >= key_space");
      if (o.pad[0] | o.pad[1] | o.pad[2]) die_at(i, "pad != 0");
      if (i && o.pos < prev_pos) die_at(i, "pos decreases");
      prev_pos = o.pos;
      switch (o.op) {
        case TOP_PUT:
          if (o.arg == 0) die_at(i, "PUT value_size == 0");
          max_put_vs_ = std::max(max_put_vs_, o.arg);
          n_[kPutS]++;
          break;
        case TOP_GET:
          if (o.arg > 1) die_at(i, "GET arg must be 0 (hit expected) or 1 (expected-miss probe)");
          n_probe_ += o.arg;
          n_[kGetS]++;
          break;
        case TOP_SCAN:
          if (o.arg == 0) die_at(i, "scan_len == 0");
          if (o.key + o.arg > key_space_) die_at(i, "key + scan_len > key_space");
          n_[kScanS]++;
          break;
        default:
          die_at(i, "op code " + std::to_string((int)o.op) + " (want 1=PUT 2=GET 3=SCAN)");
      }
    }
    ValidateLoad(path);
    fprintf(stderr,
            "[trace] %s: v2 key_space=%llu ops=%llu (put=%llu get=%llu probe=%llu scan=%llu) load=%llu "
            "(load bytes=%.1fMiB, max value put=%uB load=%uB)\n",
            path.c_str(), (unsigned long long)key_space_, (unsigned long long)n_ops_,
            (unsigned long long)n_[kPutS], (unsigned long long)n_[kGetS], (unsigned long long)n_probe_,
            (unsigned long long)n_[kScanS], (unsigned long long)n_load, load_bytes_ / 1048576.0,
            max_put_vs_, max_load_vs_);
  }

  void ValidateLoad(const std::string& path) {
    for (uint64_t i = 0; i < n_load_; i++) {
      const TraceRec& r = load_[i];
      auto die_at = [&](const std::string& why) { Die(path, "load[" + std::to_string(i) + "]: " + why); };
      if (r.key >= key_space_) die_at("key >= key_space");
      if (r.a == 0) die_at("value_size == 0");
      if (r.b != 0) die_at("zero field != 0");
      if (i && r.key <= load_[i - 1].key) die_at("keys not strictly increasing");
      max_load_vs_ = std::max(max_load_vs_, r.a);
      load_bytes_ += r.a;
    }
  }

  std::string path_;
  int version_ = 1;
  uint64_t key_space_ = 0;
  const TraceRec* arr_[3] = {nullptr, nullptr, nullptr};
  uint64_t n_[3] = {0, 0, 0};
  const TraceRec* load_ = nullptr;
  uint64_t n_load_ = 0;
  uint32_t max_put_vs_ = 0, max_load_vs_ = 0;
  uint64_t load_bytes_ = 0;
  std::atomic<uint64_t> cur_[3] = {{0}, {0}, {0}};
  std::atomic<uint64_t> wraps_[3] = {{0}, {0}, {0}};
  std::unique_ptr<std::atomic<uint64_t>[]> put_pool_cur_;   // [put pools 2026-11-01] one PUT cursor per shard pool
  int n_put_pools_ = 0;
  // [trace-order 2026-10-20]
  const TraceOp* ops_ = nullptr;   // v2 op array
  uint64_t n_ops_ = 0;
  uint64_t n_probe_ = 0;
  std::vector<uint64_t> idx_[3];   // v2 in pool mode: per-type op indices
  std::vector<uint64_t> merged_;   // v1 in ordered mode: (stream << 62 | index) in pos order
};

// One instance per worker thread (like every other workload); all instances share the TraceData.
// The Rng parameters are unused: a trace replays, it does not sample.
class TraceWorkload : public Workload {
 public:
  explicit TraceWorkload(TraceData* d, int put_pool = -1) : d_(d), put_pool_(put_pool) {}
  Op NextPut(Rng*) override {
    TraceRec r = d_->DrawPut(put_pool_);   // [put pools] -1 = the shared cursor (Draw)
    return Op{OpType::kPut, r.key, r.a, 0, 0};
  }
  Op NextScan(Rng*) override {
    TraceRec r = d_->Draw(TraceData::kScanS);
    return Op{OpType::kScan, r.key, 0, r.a, 0};
  }
  Op NextGet(Rng*) override {
    TraceRec r = d_->Draw(TraceData::kGetS);
    return Op{OpType::kScan, r.key, 0, 1, 0};
  }
  // Unused by the pools (each pool calls its own Next*); kept total for the interface.
  Op Next(Rng* rng) override { return NextGet(rng); }
  TraceData* Data() const { return d_; }

 private:
  TraceData* d_;
  int put_pool_ = -1;   // [put pools 2026-11-01] this worker's shard pool, -1 = shared PUT cursor
};

}  // namespace keygroup
