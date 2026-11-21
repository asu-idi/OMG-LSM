// keygroup_exp/userclient/client_main.cc
//
// userclient (71): generate a region/mixgraph/ycsb op stream, ROUTE each op by
// the chosen grouping (hash vs key-range), dispatch Put/Scan over raw TCP to the
// shard servers, merge scan results, and measure (incl. per-region tail).
// No gRPC/RocksDB — pure sockets, builds with plain g++ anywhere.
//
// Each worker thread holds its OWN persistent TCP connection to EVERY shard
// (no sharing => no locking). SCAN fan-out: write all sub-requests, then read
// all responses => servers work in parallel, latency ~ slowest shard.
//
// 1st cut = closed-loop. Example:
//   ./userclient --mode=keyrange --shards=cn1:50051,cn2:50051 \
//     --workload=regions --key_space=100000000 --num_ops=20000000 --threads=16 \
//     --value_size=1024 --seed=42
#include <algorithm>  // std::min (bulk ack reap)
#include <arpa/inet.h>
#include <cerrno>     // EINTR (bulk ack reap)
#include <csignal>   // std::signal(SIGPIPE, SIG_IGN) — raw-TCP writes must not crash on a peer close
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>      // [trace-order 2026-10-21] the ordered worker reaps every connection that has a response ready
#include <sys/socket.h>
#include <sys/time.h>  // [stopgo] timeval for SO_RCVTIMEO (coordinator watchdog §26 #8)

#include <cstdlib>      // [rename fix 2026-10-11] std::getenv(MIG_RELINK_MODE): --relink_mode default

#include <atomic>
#include <chrono>
#include <cmath>               // [trace-replay 2026-10-17] llround: --trace_rate split over the pools
#include <condition_variable>  // [trace-replay 2026-10-17] the periodic [trace] status line's timer
#include <cstdint>
#include <cstring>
#include <deque>
#include <fstream>
#include <functional>  // [trace-order 2026-10-21] the request barrier reaps through a std::function
#include <iostream>
#include <array>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/config.h"
#include "common/migration_log_measurement.h"
#include "common/wire.h"
#include "histogram.h"
#include "router.h"
#include "workload/mixgraph.h"
#include "workload/regions.h"
#include "workload/trace.h"    // [trace-replay 2026-10-17] RTRACE v1 replay + SplitRange (--scan_split)
#include "workload/workload.h"
#include "workload/ycsb.h"

// [relink/Storage-CP] The driver NO LONGER sends NotifyLink. 2026-08-08: the
// destination's engine does it, in DBImpl, at the moment it installs the
// external_path reference in its MANIFEST (plugin/hdfs/storage_cp_hook.h).
//
// Why it moved: this file is built with plain g++ on the driver host, which has
// no gRPC, so the call below compiled to a warning and the refcount for every
// relinked file stayed at 1. When the source shard later released its own
// reference the count hit 0, the CP's mark-sweep GC reclaimed the file, and the
// destination was left reading SSTs that no longer existed (0807_2: 56 files,
// 220k FileNotFoundException, dst compaction dead for 1300s). The old comments
// here claimed "GC reconciles" — it does not; the GC is what deleted them.
//
// Do NOT re-add a driver-side NotifyLink. It would double-count against the
// engine's, leaving every relinked file pinned above 0 forever (a storage leak
// instead of a data loss).
using namespace keygroup;
using namespace std::chrono;

// Opt-in anchors for pairing per-file engine traces with this process's RUN window.
// The regular workload path neither opens a file nor reads a wall clock when off.
static void SstPhaseAnchor(const std::string& path, const char* phase,
                           const char* event, int64_t wall_us, int64_t duration_us,
                           uint64_t puts = 0, uint64_t gets = 0, uint64_t scans = 0) {
  if (path.empty()) return;
  FILE* out = fopen(path.c_str(), "a");
  if (!out) { perror("run_anchor_csv"); exit(2); }
  if (fseek(out, 0, SEEK_END) != 0) { perror("run_anchor_csv seek"); exit(2); }
  if (ftell(out) == 0)
    fprintf(out, "phase,event,wall_us,duration_us,put_ops,get_ops,scan_ops\n");
  fprintf(out, "%s,%s,%lld,%lld,%llu,%llu,%llu\n", phase, event,
          (long long)wall_us, (long long)duration_us, (unsigned long long)puts,
          (unsigned long long)gets, (unsigned long long)scans);
  if (fclose(out) != 0) { perror("run_anchor_csv close"); exit(2); }
  fprintf(stderr, "[sst-latency-anchor] phase=%s event=%s wall_us=%lld duration_us=%lld\n",
          phase, event, (long long)wall_us, (long long)duration_us);
}

static int64_t SstWallUs() {
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

static void StorageNotifyLink(const std::string& addr,
                              const std::vector<std::string>& paths, uint32_t dst_shard) {
  if (addr.empty() || paths.empty()) return;
  (void)dst_shard;
  fprintf(stderr,
          "[relink] refcount++ for %zu relinked file(s) is owned by the dst engine "
          "(DBImpl -> StorageCpNotifyLink); driver-side NotifyLink intentionally disabled\n",
          paths.size());
}

static std::vector<std::string> Split(const std::string& s, char c) {
  std::vector<std::string> out; std::stringstream ss(s); std::string t;
  while (std::getline(ss, t, c)) if (!t.empty()) out.push_back(t);
  return out;
}

struct Shard {
  std::string host; int port;
  std::atomic<uint64_t> put_ops{0}, scan_ops{0}, put_bytes{0}, scan_bytes{0};
  std::atomic<uint64_t> get_ops{0}, get_bytes{0};  // [3-pool] dedicated GET pool (--get_threads)
};

static int Connect(const std::string& host, int port) {
  sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port);
  if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) {
    std::cerr << "bad host " << host << "\n"; exit(1);
  }
  // [2026-06-30] RETRY connect with backoff. The driver now runs on a REMOTE node (71); a 53/54
  // serverclient can be transiently unaccepting at RUN start (busy with the post-LOAD compaction burst
  // / accept backlog). A single connect() failure used to exit(1) the WHOLE driver and lose the run
  // (0629_20 G5: "connect 53:50051 failed" at RUN start -> no CSVs). Recreate the socket each attempt;
  // give up only after ~60s. (Localhost driver-on-53 never hit this — connects were instant.)
  for (int attempt = 0; ; ++attempt) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int nd = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    if (connect(fd, (sockaddr*)&a, sizeof(a)) == 0) return fd;
    close(fd);
    if (attempt >= 600) {  // ~60s at 100ms
      std::cerr << "connect " << host << ":" << port << " failed after 60s of retries\n"; exit(1);
    }
    if (attempt == 0) std::cerr << "connect " << host << ":" << port << " not ready, retrying...\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

// ===== migration (plan §3 = kvrocks-style) =====
// Coordinator-side increment buffer (replaces kvrocks WAL-tail; D5). Workers push
// g-writes during COPYING (key-coalesced); coordinator drains + replays to dst.
struct MigBuffer {
  std::mutex mu;
  std::unordered_map<uint64_t, std::string> kv;  // key -> latest value
  void Put(uint64_t k, const std::string& v) {
    std::lock_guard<std::mutex> g(mu); kv[k] = v;
  }
  std::unordered_map<uint64_t, std::string> Drain() {
    std::lock_guard<std::mutex> g(mu);
    std::unordered_map<uint64_t, std::string> out; out.swap(kv); return out;
  }
  size_t Size() { std::lock_guard<std::mutex> g(mu); return kv.size(); }
};

static bool SendPut(int fd, uint64_t key, const std::string& val) {
  char hdr[13]; uint32_t vs = (uint32_t)val.size();
  hdr[0] = OP_PUT; memcpy(hdr + 1, &key, 8); memcpy(hdr + 9, &vs, 4);
  if (!WriteN(fd, hdr, 13)) return false;
  if (vs && !WriteN(fd, val.data(), vs)) return false;
  uint8_t st; return ReadN(fd, &st, 1) && st == 0;
}

// [dbl-read 2026-10-30] one line per double-read event for tools/dblread_ra.py: the two shards read for one op, what each
// returned (GET: 1 = value / 0 = miss or refused; SCAN: payload bytes) and which side the answer came from (-1 = neither).
// Flushed to <out_dir>/dblread_ops.csv at the end (only when non-empty). Rare events (tens of thousands per run at most).
static std::mutex g_dbl_mu;
static std::vector<std::string> g_dbl_rows;
static void NoteDbl(const char* kind, uint64_t lo, uint64_t hi, int first, long first_n, int second, long second_n, int winner) {
  char b[224];
  const double ts = std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
  snprintf(b, sizeof b, "%.6f,%s,%llu,%llu,%d,%ld,%d,%ld,%d\n", ts, kind, (unsigned long long)lo, (unsigned long long)hi,
           first, first_n, second, second_n, winner);
  std::lock_guard<std::mutex> lk(g_dbl_mu);
  g_dbl_rows.emplace_back(b);
}

static bool SendGetOnFd(int fd, uint64_t key, std::string* value,
                        uint8_t* st, uint32_t* vlen, bool dbl = false, bool hop = false) {   // [dbl-read] dbl: one side of a double read; hop: its second read
  char hdr[9]; hdr[0] = (char)(OP_GET | (dbl ? OP_FLAG_DBL : 0) | (dbl && hop ? OP_FLAG_HOP : 0)); memcpy(hdr + 1, &key, 8);
  // Status and length are adjacent on the wire; keep this one read like the
  // normal GET paths so the repair does not add another fixed syscall.
  uint8_t sl[5];
  if (!WriteN(fd, hdr, sizeof hdr) || !ReadN(fd, sl, sizeof sl)) return false;
  *st = sl[0]; memcpy(vlen, sl + 1, 4);
  if (*vlen) {
    value->resize(*vlen);
    if (!ReadN(fd, &(*value)[0], *vlen)) return false;
  }
  return true;
}

// [relink window wait 2026-10-27] --relink_window_wait_ms=W (0 = off, the default: the two hops below are all). In a LIVE relink
// the source detaches its L1+ inside the export and the destination serves them only after SETOWN(1): for ~55-80 ms an L1+-only
// key of the moved range misses at both hops, and the GET used to complete EMPTY (booked as get_empty_window, left out of every
// latency series -- 68 of the 2,560 GETs issued inside a 1.2-s IBM043 window on cluster A, 10-27). With W > 0 a GET that is
// still a miss after the two hops and was issued in (or answered during) the relink window keeps re-resolving the owner and
// retrying every 2 ms for up to W ms, so the read WAITS for the handoff and that wait lands in its latency, as a correct
// system's read would. Relink transfers only (the guard below); copy-based transfers never reach this code.
static int g_relink_window_wait_ms = 0;
// [ft 2026-11-04] --ft_client=1: the load generator of a failure-tolerance cell -- no coordinator inside; routes come from the
// separate Migration Module (--mm_addr=host:port, ROUTE / RESUMED messages, see migcoord_main.cc), a PUT answered st=2 (the
// shard no longer owns the key) is re-sent to the key's current owner, every PUT worker owns the keys with key % threads ==
// tid, every value starts with 'ft <key> <counter> <epoch_ms> ' and the last acknowledged counter per key is dumped at exit
// to --ft_ack_dump.t<tid> (the audit's expectation: GET must return a value tagged with that counter).
static int g_ft_client = 0;
static std::string g_mm_addr, g_ft_ack_dump;
static std::atomic<long> g_ft_moved{0}, g_ft_routes{0};
static std::atomic<long> g_ft_reconnects{0};   // [ft 2026-11-05] worker connections re-established after a shard process died
// [ft 2026-11-05] A shard's process was killed (the failure-tolerance cells): keep trying to reconnect, 200 ms apart, until
// its restart accepts again or the run's deadline passes (-1). Connect() above gives up after 60 s and exits the driver.
static int ConnectUntil(const std::string& host, int port, std::chrono::steady_clock::time_point deadline) {
  sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port);
  if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) return -1;
  for (;;) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int nd = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    if (connect(fd, (sockaddr*)&a, sizeof(a)) == 0) { g_ft_reconnects.fetch_add(1); return fd; }
    close(fd);
    if (std::chrono::steady_clock::now() >= deadline) return -1;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
}
// [live copy redirect 2026-10-28] --live_copy_redirect=1 (0 = off, the default: a copy transfer never reaches the hop below).
// A live copy (iter/sst) flips the route and then drops the source; a GET routed to the source just before the flip and
// answered after the drop is refused by the source's ownership check (a stale-route miss, like Redis Cluster's MOVED). With
// the flag on, such a miss -- the key's current owner differs from the shard that answered -- is read ONCE more at the current
// owner, which holds every write by the flip (export + catch-up + the FORBIDDEN drain). A miss at the stable current owner is
// never retried. Counted in the same attempts / recovered counters as the relink repair (printed as "copy GET miss redirect").
static int g_live_copy_redirect = 0;
// [scan redirect 2026-10-30] --scan_redirect=1: a SCAN answered with 0 rows by a shard that no longer owns the range (the request
// was in flight across the flip -- copies and relink alike) is re-issued ONCE at the range's current owner, the SCAN twin of the
// GET redirect / repair above. Default 0 = byte-identical. Printed as "SCAN redirect: attempts= recovered=". The mlf/mli/mlp/mqf/
// mqi live cells (10-29) lost 1-20 scans per cell this way (all within a second of the flip).
static int g_scan_redirect = 0;
// [relink catch-up 2026-10-30] --relink_catchup=1 (live relink only): run OMG under the copy baselines' CONTROL protocol --
// COPYING (group reads AND writes stay at the source, every group write also enters MigBuffer) -> relink export ->
// catch-up (replay the buffer to the dst) -> FORBIDDEN barrier + final drain -> dst SETOWN -> MOVED flip, instead of
// relink's own arm-time redirect (writes to the dst from the arm, reads double-read inside the window). The data plane
// is unchanged (files relink, the memtable slice ships as a block at gsn_base; catch-up PUTs land at the dst with
// seqnos above the GSN window, so they win over every relinked version). Why: a 1:1 live comparison needs
// all three mechanisms under ONE protocol, so OMG runs with catch-up too. 0 (default) = byte-identical.
static int g_relink_catchup = 0;
// [double-read copies 2026-10-30] --copy_double_read=1 (live iter / sst_copy only): the copy baselines under relink's OWNERSHIP-
// FIRST protocol -- the dst gains the group at the arm (SETOWN before the publish), the router enters MIG_RELINK_WINDOW for the
// whole copy (group writes -> dst, GETs -> dst with a hop to the source on a miss, SCANs read both and merge), no MigBuffer, no
// catch-up, no FORBIDDEN barrier; the flip follows the export. sst_copy gets its GSN window from the coordinator BEFORE the arm
// (OP 32, kDrSstWindowSlots) so copied files sit below every post-arm write (XFER_SST_COPY_DR); key iteration relies on the
// server's --import_dirty_guard=1 (a copied version never overwrites a newer client write). The GET pool keeps pipelining in
// this window (the per-response repair hop handles misses). Write-heavy workloads are compared under
// the double-read protocol, so both baselines get it. 0 (default) = byte-identical.
static int g_copy_double_read = 0;
static constexpr uint64_t kDrSstWindowSlots = 8192;   // one slot per shipped unit even for an L0 dump (~270 files at 66 GB)
// A response can race ExportRelink's source-side UnregisterFilesInPlace even
// though its request was routed correctly when issued.  Repair only a key that
// the router knows participates in a relink, on sockets isolated from any
// pipelined responses.  Two bounded hops cover dst-before-register -> src and
// src-after-unregister -> current dst without turning a genuinely absent key
// into an unbounded ping-pong.
static bool RepairRelinkGetMiss(
    const Router& router, const std::vector<std::unique_ptr<Shard>>& shards,
    std::vector<int>* retry_fd, uint8_t transfer, uint64_t key,
    int first_shard, bool issued_in_relink_window, std::string* value,
    uint8_t* st, uint32_t* vlen, int* served_shard, uint64_t* attempts,
    uint64_t* recovered) {
  // Wire status is authoritative. A successful zero-length value remains a
  // workload-policy violation for account_get/account_scan to report, but it
  // is not a routing miss and must not be retried here.
  if (*st == 0) {
    return true;
  }
  if ((transfer != XFER_RELINK && !g_copy_double_read) || (transfer == XFER_RELINK && g_relink_catchup)) {   // [live copy redirect] copies (and
    // catch-up relink): one hop at the current owner on a stale-route miss; double-read copies take relink's window hop below
    if (!g_live_copy_redirect) return true;
    const int target = router.OwnerForPut(key).shard;
    if (target == first_shard) return true;   // a genuine miss at the stable current owner
    if ((*retry_fd)[target] < 0)
      (*retry_fd)[target] = Connect(shards[target]->host, shards[target]->port);
    ++*attempts;
    if (!SendGetOnFd((*retry_fd)[target], key, value, st, vlen, true, true)) {
      close((*retry_fd)[target]);
      (*retry_fd)[target] = -1;
      return false;
    }
    *served_shard = target;
    if (*st == 0) ++*recovered;
    NoteDbl("get_redirect", key, key + 1, first_shard, 0, target, *st == 0, *st == 0 ? target : -1);   // [dbl-read]
    return true;
  }

  auto active = router.MigGet();
  const bool active_window =
      active && active->state == MIG_RELINK_WINDOW && active->Contains(key);
  const int current_owner = router.OwnerForPut(key).shard;
  // Do not turn a genuine miss at the stable current owner into permanent
  // extra traffic. Repair only a stale-route response or a request/response
  // that was observed in the incomplete relink window.
  if (!issued_in_relink_window && !active_window &&
      first_shard == current_owner) {
    return true;
  }

  int previous = first_shard;
  for (int attempt = 0; attempt < 2; ++attempt) {
    active = router.MigGet();
    int target = router.OwnerForPut(key).shard;
    if (active && active->state == MIG_RELINK_WINDOW && active->Contains(key) &&
        previous == active->dst) {
      target = active->src;  // destination may not be registered yet
    }

    if ((*retry_fd)[target] < 0)
      (*retry_fd)[target] = Connect(shards[target]->host, shards[target]->port);
    ++*attempts;
    if (!SendGetOnFd((*retry_fd)[target], key, value, st, vlen, true, true)) {
      close((*retry_fd)[target]);
      (*retry_fd)[target] = -1;
      return false;
    }
    *served_shard = target;
    NoteDbl("get_relink", key, key + 1, previous, 0, target, *st == 0, *st == 0 ? target : -1);   // [dbl-read]
    if (*st == 0) {
      ++*recovered;
      return true;
    }
    previous = target;
  }
  if (g_relink_window_wait_ms > 0) {   // [relink window wait] still a miss: wait out the handoff instead of answering empty
    active = router.MigGet();
    const bool in_win = issued_in_relink_window || (active && active->state == MIG_RELINK_WINDOW && active->Contains(key));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(g_relink_window_wait_ms);
    while (in_win && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
      active = router.MigGet();
      int target = router.OwnerForPut(key).shard;
      if (active && active->state == MIG_RELINK_WINDOW && active->Contains(key) && previous == active->dst)
        target = active->src;
      if ((*retry_fd)[target] < 0)
        (*retry_fd)[target] = Connect(shards[target]->host, shards[target]->port);
      ++*attempts;
      if (!SendGetOnFd((*retry_fd)[target], key, value, st, vlen, true, true)) {
        close((*retry_fd)[target]);
        (*retry_fd)[target] = -1;
        return false;
      }
      *served_shard = target;
      NoteDbl("get_relink_wait", key, key + 1, previous, 0, target, *st == 0, *st == 0 ? target : -1);   // [dbl-read]
      if (*st == 0) { ++*recovered; return true; }
      previous = target;
    }
  }
  return true;
}
// [trace-order 2026-10-20] Bounded SPSC queue of op indices for the ordered replay: the dispatcher
// pushes in file order, one worker pops. Both ends block with short timeouts so a worker can still
// notice the stop-and-go quiesce request while idle and the dispatcher can notice the deadline
// while a queue is full (a slow worker then holds the global order back -- backpressure, not loss).
struct OrdQueue {
  enum { kItem = 0, kTimeout = 1, kStop = 2 };
  explicit OrdQueue(size_t cap) : ring_(cap ? cap : 1) {}
  bool Push(uint64_t v, std::chrono::steady_clock::time_point deadline, std::atomic<uint64_t>* stalls) {
    std::unique_lock<std::mutex> lk(mu_);
    bool stalled = false;
    while (count_ == ring_.size() && !stop_) {
      if (!stalled) { stalled = true; if (stalls) stalls->fetch_add(1, std::memory_order_relaxed); }
      if (std::chrono::steady_clock::now() >= deadline) return false;
      not_full_.wait_for(lk, std::chrono::milliseconds(5));
    }
    if (stop_) return false;
    ring_[tail_] = v; tail_ = (tail_ + 1) % ring_.size(); count_++;
    lk.unlock();
    not_empty_.notify_one();
    return true;
  }
  int Pop(uint64_t* v, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lk(mu_);
    if (count_ == 0) {
      if (stop_) return kStop;
      not_empty_.wait_for(lk, timeout);
      if (count_ == 0) return stop_ ? kStop : kTimeout;
    }
    *v = ring_[head_]; head_ = (head_ + 1) % ring_.size(); count_--;
    lk.unlock();
    not_full_.notify_one();
    return kItem;
  }
  // [B ramp 2026-10-21] batch forms. At 900K ops/s the one-op Push/Pop pair was the client's ceiling: the single dispatcher
  // fell to ~640K pushes/s, the 64 workers kept running their queues dry, and every push woke a waiting worker (futex +
  // context switch per op: b71 burned 34 cores, 31.6 of them in the kernel, for 646K ops/s). The dispatcher now hands a
  // worker its ops 64 at a time and a worker takes up to 256 at once; a waiter is woken only on the empty -> non-empty
  // transition (workers) or when room appears in a nearly full queue (dispatcher). Per-queue FIFO order is unchanged.
  bool PushBatch(const uint64_t* v, size_t n, std::chrono::steady_clock::time_point deadline, std::atomic<uint64_t>* stalls) {
    std::unique_lock<std::mutex> lk(mu_);
    bool stalled = false;
    while (ring_.size() - count_ < n && !stop_) {
      if (!stalled) { stalled = true; if (stalls) stalls->fetch_add(1, std::memory_order_relaxed); }
      if (std::chrono::steady_clock::now() >= deadline) return false;
      not_full_.wait_for(lk, std::chrono::milliseconds(5));
    }
    if (stop_) return false;
    const bool was_empty = count_ == 0;
    for (size_t i = 0; i < n; i++) { ring_[tail_] = v[i]; tail_ = (tail_ + 1) % ring_.size(); }
    count_ += n;
    lk.unlock();
    if (was_empty) not_empty_.notify_one();   // a worker only ever waits on an empty queue
    return true;
  }
  int PopBatch(std::vector<uint64_t>* out, size_t max, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lk(mu_);
    if (count_ == 0) {
      if (stop_) return kStop;
      not_empty_.wait_for(lk, timeout);
      if (count_ == 0) return stop_ ? kStop : kTimeout;
    }
    const bool was_tight = ring_.size() - count_ < kTight;   // the dispatcher may be waiting for room
    const size_t k = std::min(max, count_);
    for (size_t i = 0; i < k; i++) { out->push_back(ring_[head_]); head_ = (head_ + 1) % ring_.size(); }
    count_ -= k;
    lk.unlock();
    if (was_tight) not_full_.notify_one();
    return kItem;
  }
  static constexpr size_t kTight = 256;   // >= the dispatcher's batch size
  void Stop() {
    { std::lock_guard<std::mutex> lk(mu_); stop_ = true; }
    not_empty_.notify_all(); not_full_.notify_all();
  }
  bool Stopped() { std::lock_guard<std::mutex> lk(mu_); return stop_; }
 private:
  std::mutex mu_;
  std::condition_variable not_empty_, not_full_;
  std::vector<uint64_t> ring_;
  size_t head_ = 0, tail_ = 0, count_ = 0;
  bool stop_ = false;
};

// [race empties 2026-10-21] PUTs of the ordered replay's first pass that the dispatcher has read (file order) but no worker
// has seen acknowledged yet, per key. The converter emits a non-probe GET only for a block that exists at that point of the
// trace (history LOAD or an earlier PUT), but the replay orders ops only WITHIN a stream: when the system lags, a GET of a
// block that ANOTHER session created moments earlier can reach the server before that PUT (TRACE_REPLAY spec 5.5, "residual
// race"). Such a GET is checked here at SEND time: if an earlier PUT of its key is still unacknowledged, an empty answer is a
// legitimate miss of a concurrent index (tallied as a race empty). Every other empty GET -- a LOADed key, or a key whose PUT
// was acknowledged before the GET left -- stays an unexplained empty (data loss, an unserved range: the cell is suspect).
// First pass only: after a wrap every key exists already, so every empty is unexplained. 256 striped maps keep the
// per-GET lookup off any shared lock (the Router lesson of the same day).
struct OrdUnacked {
  struct Ent { uint32_t n; uint64_t first_gi; };
  struct alignas(64) Stripe { std::mutex mu; std::unordered_map<uint64_t, Ent> m; };
  static constexpr int kStripes = 256;
  Stripe& Of(uint64_t key) { return st_[(key * 0x9E3779B97F4A7C15ull) >> 56]; }
  void Add(uint64_t key, uint64_t gi) {   // dispatcher, in file order
    Stripe& s = Of(key); std::lock_guard<std::mutex> g(s.mu);
    auto it = s.m.find(key);
    if (it == s.m.end()) s.m.emplace(key, Ent{1, gi}); else it->second.n++;
  }
  void Done(uint64_t key) {               // a worker read the PUT's acknowledgement
    Stripe& s = Of(key); std::lock_guard<std::mutex> g(s.mu);
    auto it = s.m.find(key);
    if (it != s.m.end() && --it->second.n == 0) s.m.erase(it);
  }
  bool PendingBefore(uint64_t key, uint64_t gi) {   // an unacknowledged PUT of key that precedes op gi in the file
    Stripe& s = Of(key); std::lock_guard<std::mutex> g(s.mu);
    auto it = s.m.find(key);
    return it != s.m.end() && it->second.first_gi < gi;
  }
 private:
  Stripe st_[kStripes];
};

// [catch-up pipeline 2026-09-19] replay a drained MigBuffer batch with W PUTs in flight on ONE connection —
// the server answers a connection's ops in order, so acks are FIFO (the LOAD phase relies on the same
// property). W<=1 is the old serial SendPut loop. Returns the number of failed PUTs; *bytes += value bytes.
static size_t SendPutBatch(int fd, const std::unordered_map<uint64_t, std::string>& batch, int W, uint64_t* bytes) {
  size_t bad = 0;
  if (W <= 1) {
    for (auto& kv : batch) { if (!SendPut(fd, kv.first, kv.second)) bad++; if (bytes) *bytes += kv.second.size(); }
    return bad;
  }
  size_t inflight = 0;
  auto drain = [&]() { for (; inflight > 0; inflight--) { uint8_t st; if (!ReadN(fd, &st, 1) || st != 0) bad++; } };
  for (auto& kv : batch) {
    char hdr[13]; uint32_t vs = (uint32_t)kv.second.size();
    hdr[0] = OP_PUT; memcpy(hdr + 1, &kv.first, 8); memcpy(hdr + 9, &vs, 4);
    if (!WriteN(fd, hdr, 13) || (vs && !WriteN(fd, kv.second.data(), vs))) { bad++; break; }
    if (bytes) *bytes += vs;
    if (++inflight >= (size_t)W) drain();
  }
  drain();
  return bad;
}

// group spec on the wire (inside OP_MIG_EXPORT / OP_MIG_SETOWN):
//   [kind(1)]  kind=0 range:[lo(8)][hi(8)]   kind=1 hash:[B(8)][nbuckets(4)][bucket(8)×n]
static void AppendGroup(std::string& b, const Mig& m) {
  b.push_back(m.is_range ? 0 : 1);
  if (m.is_range) { b.append((const char*)&m.lo, 8); b.append((const char*)&m.hi, 8); }
  else {
    b.append((const char*)&m.bucket_B, 8);
    uint32_t n = (uint32_t)m.buckets.size(); b.append((const char*)&n, 4);
    for (uint64_t bk : m.buckets) b.append((const char*)&bk, 8);
  }
}

// [scale-in 2026-10-22] --init_own="lo:hi:shard[,lo:hi:shard...]" (key-range only): the run STARTS from a
// non-default layout -- each [lo,hi) belongs to `shard` instead of its even-split owner, i.e. the after-state
// of an earlier move (scale-in = the scale-out's moved range on its destination, then moved back). It is set
// up the way a completed migration leaves it: before the first LOAD PUT, OP_MIG_SETOWN add=1 [lo,hi) goes to
// `shard` and add=0 to every other shard whose default slice overlaps it (so no LOAD compaction ever sees the
// range unowned); LOAD routes the range to `shard`; LOAD and RUN fold the remap into the router (MigFold,
// MOVED), so GET/PUT/SCAN go there and a later migration of the range overrides it like any active move.
// Empty (default) = no SETOWN, no fold, ShardForKey routing => byte-identical.
struct InitOwn { uint64_t lo, hi; int shard; };
static bool ParseInitOwn(const std::string& spec, uint64_t key_space, int n,
                         std::vector<InitOwn>* out, std::string* err) {
  for (auto& e : Split(spec, ',')) {
    auto c1 = e.find(':'), c2 = e.rfind(':');
    if (c1 == std::string::npos || c2 == c1) { *err = "entry '" + e + "' is not lo:hi:shard"; return false; }
    InitOwn r;
    try {
      r.lo = std::stoull(e.substr(0, c1)); r.hi = std::stoull(e.substr(c1 + 1, c2 - c1 - 1));
      r.shard = std::stoi(e.substr(c2 + 1));
    } catch (...) { *err = "entry '" + e + "' has a non-numeric field"; return false; }
    if (r.lo >= r.hi || r.hi > key_space) { *err = "entry '" + e + "' needs lo < hi <= key_space"; return false; }
    if (r.shard < 0 || r.shard >= n) { *err = "entry '" + e + "' names a shard outside [0," + std::to_string(n) + ")"; return false; }
    out->push_back(r);
  }
  std::sort(out->begin(), out->end(), [](const InitOwn& a, const InitOwn& b) { return a.lo < b.lo; });
  for (size_t i = 1; i < out->size(); i++)
    if ((*out)[i].lo < (*out)[i - 1].hi) { *err = "entries overlap"; return false; }
  if (out->empty()) { *err = "no entries"; return false; }
  return true;
}
// LOAD routing under --init_own: a plain scan of the (few) entries, no atomics on the hot loop.
static int InitOwner(const std::vector<InitOwn>& io, const Router& router, uint64_t key) {
  for (const auto& r : io) if (key >= r.lo && key < r.hi) return r.shard;
  return router.ShardForKey(key);
}
// One OP_MIG_SETOWN per (entry, shard): add=1 to the new owner, add=0 to every other default owner of the range.
static bool SeedInitOwn(const std::vector<InitOwn>& io, const Router& router,
                        const std::vector<std::unique_ptr<Shard>>& shards) {
  for (const auto& r : io) {
    std::vector<std::pair<int, uint8_t>> sends{{r.shard, 1}};
    for (const auto& t : router.ShardsForScan(r.lo, r.hi))
      if (t.shard != r.shard) sends.push_back({t.shard, 0});
    for (const auto& sa : sends) {
      Mig m; m.is_range = true; m.lo = r.lo; m.hi = r.hi;
      std::string msg; msg.push_back((char)OP_MIG_SETOWN); msg.push_back((char)sa.second); AppendGroup(msg, m);
      int fd = Connect(shards[sa.first]->host, shards[sa.first]->port);
      uint8_t st = 1;
      const bool ok = fd >= 0 && WriteN(fd, msg.data(), msg.size()) && ReadN(fd, &st, 1) && st == 0;
      if (fd >= 0) close(fd);
      std::cerr << "[init-own] SETOWN add=" << (int)sa.second << " [" << r.lo << "," << r.hi << ") -> s"
                << sa.first << (ok ? " ok" : " FAILED") << "\n";
      if (!ok) return false;
    }
  }
  return true;
}

int main(int argc, char** argv) {
  // [2026-06-29] Put/Scan go over RAW TCP (pure sockets, no gRPC). The G5 relink migration CUTOVER
  // closes the src server's connection for the moved key-group; the next raw send() to that closed
  // socket raised SIGPIPE and KILLED the process at t=180s (exit=141) -> lost all measurement CSVs.
  // G0 has no cutover so it never hit this. Ignore SIGPIPE so send() returns EPIPE and routing falls
  // through to the new owner. MUST be before any socket I/O.
  std::signal(SIGPIPE, SIG_IGN);
  Config f; f.Init(argc, argv);
  // Saturated write experiments must not count failed writes as completed PUTs.
  // Fail the entire measurement immediately so no success report is emitted.
  const bool strict_put_errors = f.U64("strict_put_errors", 0) != 0;
  g_ft_client = f.U64("ft_client", 0) != 0;                 // [ft]
  g_mm_addr = f.Str("mm_addr", "");
  g_ft_ack_dump = f.Str("ft_ack_dump", "");
  auto put_failure = [&](const char* operation, int shard, int status) {
    if (!strict_put_errors) return;
    fprintf(stderr, "PUT integrity: errors=1 operation=%s shard=%d status=%d errno=%d\n",
            operation, shard, status, errno);
    fflush(stderr);
    std::_Exit(3);
  };

  // ---- topology (shard count N = #addresses) ----
  auto addrs = Split(f.Str("shards", "127.0.0.1:50051"), ',');
  int N = (int)addrs.size();
  std::vector<std::unique_ptr<Shard>> shards;
  for (auto& a : addrs) {
    auto c = a.rfind(':');
    auto sh = std::make_unique<Shard>();
    sh->host = a.substr(0, c); sh->port = std::stoi(a.substr(c + 1));
    shards.push_back(std::move(sh));
  }

  GroupMode mode = f.Str("mode", "keyrange") == "hash" ? GroupMode::kHash : GroupMode::kKeyRange;
  uint64_t key_space = f.U64("key_space", 1ull << 20);
  uint64_t num_ops = f.U64("num_ops", 1000000);
  int threads = (int)f.U64("threads", 8);
  uint64_t seed = f.U64("seed", 0xC0FFEE);
  uint32_t value_override = (uint32_t)f.U64("value_size", 1024);
  // [multi-mig 2026-08-25] --router_key_space decouples the ROUTING key space from the workload's.
  // With router_key_space = N*key_space every real key [0,key_space) defaults to shard 0 — the
  // scale-out before-state (one shard owns everything, the rest empty). The SERVERS must be started
  // with the SAME value as their key_space (DefaultOwner/aligned-SST use it). Default = key_space
  // => bit-identical legacy routing.
  uint64_t router_ks = f.U64("router_key_space", key_space);
  Router router(mode, N, router_ks);
  // [scale-in 2026-10-22] --init_own: start from a non-default layout (see ParseInitOwn). The servers'
  // half (SETOWN) is sent by the LOAD phase below; both phases fold the remap into the router here.
  std::vector<InitOwn> init_own;
  if (const std::string io = f.Str("init_own", ""); !io.empty()) {
    std::string err;
    if (mode != GroupMode::kKeyRange) err = "key-range mode only";
    else ParseInitOwn(io, key_space, N, &init_own, &err);
    if (!err.empty()) { std::cerr << "[init-own] bad --init_own=" << io << ": " << err << "\n"; return 1; }
    for (const auto& r : init_own) {
      Mig m; m.state = MIG_MOVED; m.is_range = true; m.lo = r.lo; m.hi = r.hi;
      m.src = router.ShardForKey(r.lo); m.dst = r.shard;
      router.MigFold(m);
      std::cerr << "[init-own] [" << r.lo << "," << r.hi << ") starts on s" << r.shard
                << " (default s" << m.src << "), folded into the router\n";
    }
  }

  // [trace-replay 2026-10-17] --workload=trace: replay an RTRACE v1 file (workload/trace.h). The
  // file is mapped + validated ONCE here -- before LOAD or RUN does anything -- so a bad file or a
  // bad flag combination kills the run at startup with a clear [trace] line, never mid-cell. The
  // guards: VS must be 0 (each PUT/LOAD record carries its own size; a fixed --value_size would
  // silently override them), shard_affinity must be 0 (its redraw loop would silently CONSUME trace
  // records a pinned thread cannot serve), and a single driver (the three shared cursors live in
  // THIS process; a second driver would replay the same records again).
  const bool trace_mode = f.Str("workload", "regions") == "trace";
  TraceData* trace_data = nullptr;
  if (trace_mode) {
    trace_data = TraceData::Get(f.Str("trace_file", ""), key_space);
    if (value_override != 0) {
      std::cerr << "[trace] --workload=trace needs --value_size=0 (each PUT/LOAD record carries its own size)\n";
      return 1;
    }
    if (f.U64("shard_affinity", 0) != 0) {
      std::cerr << "[trace] --workload=trace needs --shard_affinity=0 (the redraw loop would silently consume trace records)\n";
      return 1;
    }
    if (f.U64("num_drivers", 1) != 1) {
      std::cerr << "[trace] --workload=trace is single-driver (--num_drivers=" << f.U64("num_drivers", 1)
                << "): the shared stream cursors live in one process; extra drivers would replay duplicates\n";
      return 1;
    }
  } else if (!f.Str("trace_file", "").empty() || f.U64("trace_rate", 0) != 0) {
    std::cerr << "[trace] --trace_file / --trace_rate need --workload=trace\n";
    return 1;
  }
  // [trace-order 2026-10-20] --trace_order=1 (default 0): ordered replay -- ONE dispatcher hands the
  // ops out in file order to W stream-affine workers (worker = stream % W), so an op never overtakes
  // an earlier op of its own stream (a session's turn k+1 GETs land after its turn k PUTs; the pool
  // replay cannot promise that: IBM 1018 saw 22-25 % empty GETs). Default 0 => the pools above,
  // byte-identical. The mode is wired in the RUN section; parsed here so a stray flag aborts early.
  const bool trace_order = trace_mode && f.U64("trace_order", 0) != 0;
  if (!trace_mode && (f.U64("trace_order", 0) != 0 || !f.Str("trace_workers", "").empty())) {
    std::cerr << "[trace] --trace_order / --trace_workers need --workload=trace\n";
    return 1;
  }

  auto make_workload = [&]() -> std::unique_ptr<Workload> {
    std::string w = f.Str("workload", "regions");
    if (w == "trace") return std::make_unique<TraceWorkload>(trace_data);
    if (w == "regions") {
      RegionParams p; p.key_space = key_space; p.scan_max = (uint32_t)f.U64("scan_max", 64);
      std::string rs = f.Str("regions", "");        // "center:demand:supply:spread,..." overrides
      int nr = (int)f.U64("num_regions", 0);
      if (!rs.empty()) {
        for (auto& tok : Split(rs, ',')) {
          auto pr = Split(tok, ':');
          if (pr.size() == 4)
            p.regions.push_back({std::stod(pr[0]), std::stod(pr[1]), std::stod(pr[2]), std::stod(pr[3])});
        }
      } else if (nr > 0) {
        p.regions = RegionParams::Generate(nr);
      }
      return std::make_unique<RegionWorkload>(p);
    }
    if (w == "ycsb") {
      YcsbParams p; p.key_space = key_space;
      p.put_ratio = f.Dbl("put_ratio", 0.5); p.scan_ratio = f.Dbl("scan_ratio", 0.5);
      p.zipfian_theta = f.Dbl("zipf_theta", 0.99);
      std::string d = f.Str("ycsb_dist", "zipfian");
      p.request_dist = d == "uniform" ? YcsbParams::Dist::kUniform
                       : d == "hotspot" ? YcsbParams::Dist::kHotspot : YcsbParams::Dist::kZipfian;
      // [3-pool] hotspot knobs exposed: hotspot(0.5, 1.0) = "uniform over the active half" — the
      // key-range layout that gives a UNIFORM workload (YCSB-E) something to migrate (scale-out).
      p.hot_set_fraction = f.Dbl("hot_set_fraction", 0.2);
      p.hot_op_fraction  = f.Dbl("hot_op_fraction", 0.8);
      p.scan_max = (uint32_t)f.U64("scan_max", 100);
      // [key-clusters] spread the ranked keys over N contiguous hot clusters instead of packing
      // them all at the front of the key space (default 1 = old behaviour). See ycsb.h::PlaceRank
      // -- without this, key-range sharding puts 95.6% of a theta=0.99 load on shard 0.
      p.key_clusters = f.U64("key_clusters", 1);
      if (value_override) p.value_size = value_override;
      return std::make_unique<YcsbWorkload>(p);
    }
    MixgraphParams p; p.key_space = key_space;
    p.put_ratio = f.Dbl("put_ratio", 0.5); p.scan_ratio = f.Dbl("scan_ratio", 0.5);
    p.keyrange_dist_a = f.Dbl("kr_a", 1.0); p.keyrange_dist_b = f.Dbl("kr_b", 25.0);
    p.scan_max = (uint32_t)f.U64("scan_max", 1000);
    // [Prefix_dist 2026-09-22] paper key-range model; --keyrange_num=30 = db_bench Prefix_dist.
    p.keyrange_num = f.U64("keyrange_num", 1);
    p.prefix_a = f.Dbl("keyrange_dist_a", 14.18);  p.prefix_b = f.Dbl("keyrange_dist_b", -2.917);
    p.prefix_c = f.Dbl("keyrange_dist_c", 0.0164); p.prefix_d = f.Dbl("keyrange_dist_d", -0.08082);
    p.key_dist_a = f.Dbl("key_dist_a", 0.002312);  p.key_dist_b = f.Dbl("key_dist_b", 0.3467);
    auto w_ = std::make_unique<MixgraphWorkload>(p);
    if (w_->PrefixModel()) {
      // Hot-range table on stderr so a run.log always says where the prefix landed (MIG_LO/HI planning).
      auto rk = w_->Prefix().Ranked();
      fprintf(stderr, "[mixgraph] Prefix_dist: keyrange_num=%llu range_size=%llu keys; f(pfx)=%g*e^(%g*pfx)+%g*e^(%g*pfx); "
              "in-range key power a=%g b=%g\n", (unsigned long long)p.keyrange_num,
              (unsigned long long)(p.key_space / p.keyrange_num), p.prefix_a, p.prefix_b, p.prefix_c, p.prefix_d,
              p.key_dist_a, p.key_dist_b);
      double cum = 0;
      for (size_t i = 0; i < rk.size() && i < 6; i++) {
        cum += rk[i].share;
        fprintf(stderr, "[mixgraph]   rank%zu pfx=%d pos=%llu [%llu,%llu) share=%.2f%% cum=%.2f%%\n", i + 1, rk[i].pfx,
                (unsigned long long)rk[i].idx, (unsigned long long)rk[i].lo, (unsigned long long)rk[i].hi,
                rk[i].share * 100, cum * 100);
      }
    }
    return w_;
  };

  // [Prefix_dist 2026-09-22] --dump_keyranges=1: print the full ranked range table + an empirical
  // self-check (2M draws: observed share per range, in-range concentration of the hottest range) and
  // exit 0 before touching any shard. Planning tool for MIG_LO/MIG_HI and the cache-pollution cells.
  if (f.U64("dump_keyranges", 0)) {
    auto w_ = make_workload();
    auto* mg = dynamic_cast<MixgraphWorkload*>(w_.get());
    if (!mg || !mg->PrefixModel()) { fprintf(stderr, "dump_keyranges needs --workload=mixgraph --keyrange_num>1\n"); return 2; }
    const auto& H = mg->Prefix();
    auto rk = H.Ranked();
    const uint64_t NS_ = 2000000; Rng rng(seed);
    std::vector<uint64_t> cnt(H.keyrange_num, 0);
    uint64_t hot_idx = rk[0].idx, hot_lo = rk[0].lo, hot_sz = rk[0].hi - rk[0].lo;
    std::vector<uint32_t> inr(hot_sz, 0);
    for (uint64_t i = 0; i < NS_; i++) {
      uint64_t k = H.Sample(&rng); uint64_t r = k / (H.key_space / H.keyrange_num);
      if (r >= H.keyrange_num) r = H.keyrange_num - 1;
      cnt[r]++;
      if (r == hot_idx) inr[k - hot_lo]++;
    }
    printf("rank,pos,pfx,lo,hi,share_analytic,share_observed,cum_analytic\n");
    double cum = 0;
    for (size_t i = 0; i < rk.size(); i++) {
      cum += rk[i].share;
      printf("%zu,%llu,%d,%llu,%llu,%.5f,%.5f,%.5f\n", i + 1, (unsigned long long)rk[i].idx, rk[i].pfx,
             (unsigned long long)rk[i].lo, (unsigned long long)rk[i].hi, rk[i].share,
             (double)cnt[rk[i].idx] / NS_, cum);
    }
    // in-range concentration of the hottest range: sort key counts desc, cumulative share at 0.1/1/10/50% of keys
    std::sort(inr.begin(), inr.end(), std::greater<uint32_t>());
    uint64_t tot = 0; for (auto v : inr) tot += v;
    uint64_t touched = 0; for (auto v : inr) touched += v ? 1 : 0;
    fprintf(stderr, "[dump] hottest range pos=%llu [%llu,%llu): %llu draws over %llu keys (%.1f%% of keys touched in 2M draws)\n",
            (unsigned long long)hot_idx, (unsigned long long)hot_lo, (unsigned long long)(hot_lo + hot_sz),
            (unsigned long long)tot, (unsigned long long)hot_sz, 100.0 * touched / hot_sz);
    for (double fr : {0.001, 0.01, 0.1, 0.5}) {
      uint64_t n = (uint64_t)(hot_sz * fr), acc = 0; for (uint64_t i = 0; i < n && i < inr.size(); i++) acc += inr[i];
      fprintf(stderr, "[dump]   top %5.1f%% of its keys take %5.1f%% of its accesses\n", fr * 100, tot ? 100.0 * acc / tot : 0);
    }
    return 0;
  }

  // ---- LOAD phase: write every key in [0,key_space) once (value_size B),
  //      routed per --mode. Same key set both modes; placement differs. ----
  if (f.Str("phase", "run") == "ftaudit") {   // [ft 2026-11-04] the "nothing lost" audit of a failure-tolerance cell
    // 1. routes from the Migration Module (it replays every committed migration on connect)
    if (!g_mm_addr.empty()) {
      const std::string host = g_mm_addr.substr(0, g_mm_addr.rfind(':'));
      const int port = std::stoi(g_mm_addr.substr(g_mm_addr.rfind(':') + 1));
      sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons((uint16_t)port);
      inet_pton(AF_INET, host.c_str(), &a.sin_addr);
      int mfd = socket(AF_INET, SOCK_STREAM, 0);
      timeval tv{2, 0}; setsockopt(mfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      if (connect(mfd, (sockaddr*)&a, sizeof(a)) != 0) { fprintf(stderr, "[ft-audit] cannot reach the Migration Module %s\n", g_mm_addr.c_str()); return 2; }
      uint8_t hello[5] = {0x10, 0, 0, 0, 0}; WriteN(mfd, hello, 5);
      int routes = 0;
      for (;;) {   // read until the 2-s timeout (the replay is immediate)
        uint8_t type; uint32_t len;
        if (!ReadN(mfd, &type, 1) || !ReadN(mfd, &len, 4)) break;
        std::string pl(len, '\0'); if (len && !ReadN(mfd, &pl[0], len)) break;
        if (type == 1 && len == 24) { Mig m; m.state = MIG_MOVED; m.is_range = true;
          memcpy(&m.lo, pl.data(), 8); memcpy(&m.hi, pl.data() + 8, 8); memcpy(&m.src, pl.data() + 16, 4); memcpy(&m.dst, pl.data() + 20, 4);
          router.MigFold(m); routes++; }
      }
      close(mfd);
      fprintf(stderr, "[ft-audit] %d route(s) from the Migration Module\n", routes);
    }
    // 2. the expectation: key -> last acknowledged counter, from every --ft_ack_dump.t<tid>
    std::unordered_map<uint64_t, uint64_t> expect;
    for (int t = 0; t < 4096; t++) {
      FILE* df = fopen((g_ft_ack_dump + ".t" + std::to_string(t)).c_str(), "r");
      if (!df) { if (t > 0) break; else continue; }
      unsigned long long k, c;
      while (fscanf(df, "%llu %llu", &k, &c) == 2) { auto it = expect.find(k); if (it == expect.end() || it->second < c) expect[k] = c; }
      fclose(df);
    }
    fprintf(stderr, "[ft-audit] %zu key(s) expected\n", expect.size());
    // 3. GET every key at its current owner; the value must carry the expected counter.
    //    [ft 2026-11-05] --audit_threads=T (default 128): one connection set per thread, keys striped over the threads. The
    //    single-threaded loop ran ~1.7k GET/s against a 96 GB DB (p99 155 ms) and 54.7M keys would have needed 9 h.
    const int AT = std::max<int>(1, (int)f.U64("audit_threads", 128));
    std::vector<std::pair<uint64_t, uint64_t>> keys; keys.reserve(expect.size());
    for (const auto& kv : expect) keys.push_back(kv);
    std::atomic<uint64_t> ok{0}, missing{0}, stale{0}, newer{0}, errors{0}, checked{0}, owners_bad{0}, owner_checks{0};
    std::atomic<uint64_t> done{0};
    auto worker = [&](int t) {
      std::vector<int> fd(N);
      for (int sh = 0; sh < N; sh++) fd[sh] = Connect(shards[sh]->host, shards[sh]->port);
      std::string value; uint64_t my_checked = 0;
      for (size_t i = (size_t)t; i < keys.size(); i += (size_t)AT) {
        const auto& kv = keys[i];
        const int sh = router.OwnerForPut(kv.first).shard;
        uint8_t st = 1; uint32_t vlen = 0; value.clear();
        if (!SendGetOnFd(fd[sh], kv.first, &value, &st, &vlen)) { errors++; continue; }
        checked++; my_checked++;
        if (st != 0 || vlen == 0) { const uint64_t n = ++missing; if (n <= 20) fprintf(stderr, "[ft-audit] MISSING key=%llu expected ctr=%llu at s%d (st=%u)\n", (unsigned long long)kv.first, (unsigned long long)kv.second, sh, (unsigned)st); continue; }
        unsigned long long vk = 0, vc = 0;
        if (sscanf(value.c_str(), "ft %llu %llu", &vk, &vc) != 2 || vk != kv.first) { const uint64_t n = ++stale; if (n <= 20) fprintf(stderr, "[ft-audit] UNTAGGED key=%llu at s%d\n", (unsigned long long)kv.first, sh); continue; }
        if (vc == kv.second) ok++;
        else if (vc > kv.second) newer++;   // acknowledged after the dump (cannot happen when the run ended first)
        else { const uint64_t n = ++stale; if (n <= 20) { long long ve = 0; sscanf(value.c_str(), "ft %*llu %*llu %lld", &ve);
               fprintf(stderr, "[ft-audit] STALE key=%llu expected ctr=%llu got %llu (written epoch_ms=%lld) at s%d\n", (unsigned long long)kv.first, (unsigned long long)kv.second, vc, ve, sh); } }
        if ((my_checked % 997) == 0) {   // 4. owner uniqueness on a sample: exactly one shard must claim the key
          int owners = 0;
          for (int s2 = 0; s2 < N; s2++) {
            char q[9]; q[0] = (char)OP_FT_OWNER; memcpy(q + 1, &kv.first, 8); uint8_t rep[2] = {1, 0};
            if (WriteN(fd[s2], q, 9) && ReadN(fd[s2], rep, 2) && rep[0] == 0 && rep[1]) owners++;
          }
          owner_checks++;
          if (owners != 1) { const uint64_t n = ++owners_bad; if (n <= 20) fprintf(stderr, "[ft-audit] OWNERS=%d key=%llu\n", owners, (unsigned long long)kv.first); }
        }
        if (t == 0 && (my_checked % 200000) == 0) fprintf(stderr, "[ft-audit] progress: ~%llu / %zu\n", (unsigned long long)checked.load(), keys.size());
      }
      for (int sh = 0; sh < N; sh++) close(fd[sh]);
      done++;
    };
    { std::vector<std::thread> ths; for (int t = 0; t < AT; t++) ths.emplace_back(worker, t); for (auto& th : ths) th.join(); }
    // 5. [ft 2026-11-05] --audit_all_keys=K: every key 0..K-1 that the run never acknowledged (loaded data only) must still be
    //    present at its owner -- a physical loss of a file (e.g. a relinked SST deleted at refcount 0) would show up here.
    const uint64_t all_keys = f.U64("audit_all_keys", 0);
    std::atomic<uint64_t> present{0}, absent{0}, aerr{0};
    if (all_keys > 0) {
      auto worker2 = [&](int t) {
        std::vector<int> fd(N);
        for (int sh = 0; sh < N; sh++) fd[sh] = Connect(shards[sh]->host, shards[sh]->port);
        std::string value;
        for (uint64_t k = (uint64_t)t; k < all_keys; k += (uint64_t)AT) {
          if (expect.count(k)) continue;   // audited above
          const int sh = router.OwnerForPut(k).shard;
          uint8_t st = 1; uint32_t vlen = 0; value.clear();
          if (!SendGetOnFd(fd[sh], k, &value, &st, &vlen)) { aerr++; continue; }
          if (st != 0 || vlen == 0) { const uint64_t n = ++absent; if (n <= 20) fprintf(stderr, "[ft-audit] ABSENT key=%llu at s%d (never acknowledged by the run; loaded data)\n", (unsigned long long)k, sh); }
          else present++;
        }
        for (int sh = 0; sh < N; sh++) close(fd[sh]);
      };
      std::vector<std::thread> ths; for (int t = 0; t < AT; t++) ths.emplace_back(worker2, t); for (auto& th : ths) th.join();
      fprintf(stderr, "[ft-audit] ALL-KEYS keys=%llu unacknowledged=%llu present=%llu absent=%llu errors=%llu -> %s\n",
              (unsigned long long)all_keys, (unsigned long long)(present.load() + absent.load() + aerr.load()), (unsigned long long)present.load(),
              (unsigned long long)absent.load(), (unsigned long long)aerr.load(), (absent == 0 && aerr == 0) ? "PASS" : "FAIL");
    }
    fprintf(stderr, "[ft-audit] RESULT expected=%zu checked=%llu ok=%llu missing=%llu stale=%llu newer=%llu errors=%llu owner_checks=%llu owners_bad=%llu -> %s\n",
            expect.size(), (unsigned long long)checked.load(), (unsigned long long)ok.load(), (unsigned long long)missing.load(), (unsigned long long)stale.load(),
            (unsigned long long)newer.load(), (unsigned long long)errors.load(), (unsigned long long)owner_checks.load(), (unsigned long long)owners_bad.load(),
            (missing == 0 && stale == 0 && errors == 0 && owners_bad == 0) ? "PASS" : "FAIL");
    return (missing == 0 && stale == 0 && errors == 0 && owners_bad == 0 && absent == 0 && aerr == 0) ? 0 : 3;
  }
  if (f.Str("phase", "run") == "load") {
    int W = (int)f.U64("pipeline", 256);  // in-flight window per worker (async q depth)
    if (!init_own.empty() && !SeedInitOwn(init_own, router, shards)) {
      std::cerr << "[init-own] a SETOWN was not acknowledged: nothing loaded\n";
      return 1;
    }
    // [trace-replay 2026-10-17] trace LOAD: write EXACTLY the LOAD records -- each key with its own
    // value_size, keys not in the array (holes) never written. The record array is split evenly
    // across the load threads (records are key-sorted, so each thread works a contiguous key band);
    // pipelining, ack draining and routing are the fixed-size loop's, unchanged. The fixed-size
    // loop below keeps every other workload byte-identical.
    if (trace_mode) {
      const TraceRec* L = trace_data->Load();
      const uint64_t NL = trace_data->NLoad();
      if (NL == 0) { std::cerr << "[trace] LOAD stream is empty: nothing to load\n"; return 1; }
      auto lw = [&](int tid) {
        std::vector<int> fd(N);
        for (int s = 0; s < N; s++) fd[s] = Connect(shards[s]->host, shards[s]->port);
        std::string val(std::max<uint32_t>(trace_data->MaxLoadVs(), 1), 'x');  // one buffer, per-record prefix sent
        char hdr[16];
        std::vector<int> inflight; inflight.reserve(W);  // shard of each pending ack (FIFO per fd)
        auto drain = [&]() { uint8_t st; for (int s : inflight) ReadN(fd[s], &st, 1); inflight.clear(); };
        uint64_t span = NL / threads;
        uint64_t lo = (uint64_t)tid * span, hi = (tid == threads - 1) ? NL : lo + span;
        for (uint64_t i = lo; i < hi; i++) {
          const uint64_t k = L[i].key;
          const uint32_t vs = L[i].a;
          int s = init_own.empty() ? router.ShardForKey(k) : InitOwner(init_own, router, k);
          hdr[0] = OP_PUT; memcpy(hdr + 1, &k, 8); memcpy(hdr + 9, &vs, 4);
          WriteN(fd[s], hdr, 13); WriteN(fd[s], val.data(), vs);  // send, don't wait for ack
          inflight.push_back(s);
          shards[s]->put_ops.fetch_add(1, std::memory_order_relaxed);
          shards[s]->put_bytes.fetch_add(vs, std::memory_order_relaxed);
          if ((int)inflight.size() >= W) drain();  // W in-flight => read acks
        }
        drain();
        for (int s = 0; s < N; s++) close(fd[s]);
      };
      std::cout << "LOAD mode=" << (mode == GroupMode::kHash ? "HASH" : "KEY-RANGE")
                << " workload=trace records=" << NL << " (per-record value sizes, max "
                << trace_data->MaxLoadVs() << "B) threads=" << threads << " pipeline=" << W
                << " (working-set ≈ " << (trace_data->LoadBytes() >> 30) << " GiB)\n";
      auto t0 = steady_clock::now();
      std::vector<std::thread> p;
      for (int t = 0; t < threads; t++) p.emplace_back(lw, t);
      for (auto& t : p) t.join();
      double s = duration_cast<duration<double>>(steady_clock::now() - t0).count();
      std::cout << "loaded " << NL << " trace records in " << s << "s ("
                << (uint64_t)(NL / s) << " keys/s)\n";
      for (int sh = 0; sh < N; sh++)
        std::cout << "  s" << sh << " keys=" << shards[sh]->put_ops.load()
                  << " MiB=" << (shards[sh]->put_bytes.load() >> 20) << "\n";
      return 0;
    }
    auto lw = [&](int tid) {
      std::vector<int> fd(N);
      for (int s = 0; s < N; s++) fd[s] = Connect(shards[s]->host, shards[s]->port);
      std::string val(value_override ? value_override : 512, 'x');
      uint32_t vs = (uint32_t)val.size();
      char hdr[16];
      std::vector<int> inflight; inflight.reserve(W);  // shard of each pending ack (FIFO per fd)
      auto drain = [&]() { uint8_t st; for (int s : inflight) ReadN(fd[s], &st, 1); inflight.clear(); };
      uint64_t span = key_space / threads;
      uint64_t lo = (uint64_t)tid * span, hi = (tid == threads - 1) ? key_space : lo + span;
      for (uint64_t k = lo; k < hi; k++) {
        int s = init_own.empty() ? router.ShardForKey(k) : InitOwner(init_own, router, k);
        hdr[0] = OP_PUT; memcpy(hdr + 1, &k, 8); memcpy(hdr + 9, &vs, 4);
        WriteN(fd[s], hdr, 13); WriteN(fd[s], val.data(), vs);  // send, don't wait for ack
        inflight.push_back(s);
        shards[s]->put_ops.fetch_add(1, std::memory_order_relaxed);
        shards[s]->put_bytes.fetch_add(vs, std::memory_order_relaxed);
        if ((int)inflight.size() >= W) drain();  // W in-flight => read acks
      }
      drain();
      for (int s = 0; s < N; s++) close(fd[s]);
    };
    std::cout << "LOAD mode=" << (mode == GroupMode::kHash ? "HASH" : "KEY-RANGE")
              << " key_space=" << key_space << " value=" << value_override
              << "B threads=" << threads << " pipeline=" << W << " (working-set ≈ "
              << ((key_space * (uint64_t)value_override) >> 30) << " GiB)\n";
    auto t0 = steady_clock::now();
    const std::string load_anchor = f.Str("run_anchor_csv", "");
    if (!load_anchor.empty()) SstPhaseAnchor(load_anchor, "load", "start", SstWallUs(), 0);
    std::vector<std::thread> p;
    for (int t = 0; t < threads; t++) p.emplace_back(lw, t);
    for (auto& t : p) t.join();
    double s = duration_cast<duration<double>>(steady_clock::now() - t0).count();
    if (!load_anchor.empty()) SstPhaseAnchor(load_anchor, "load", "end", SstWallUs(),
                                            (int64_t)(s * 1000000), key_space);
    std::cout << "loaded " << key_space << " keys in " << s << "s ("
              << (uint64_t)(key_space / s) << " keys/s)\n";
    for (int sh = 0; sh < N; sh++)
      std::cout << "  s" << sh << " keys=" << shards[sh]->put_ops.load()
                << " MiB=" << (shards[sh]->put_bytes.load() >> 20) << "\n";
    return 0;
  }

  // ===== RUN phase: SEPARATE PUT and SCAN thread pools, FIXED wall-clock time. =====
  // PUT (fast) and SCAN (slow) finish at very different rates, so counting ops to a
  // fixed total lets the fast pool drain and stop being concurrent. Instead both
  // pools hammer for run_seconds and we report HOW MANY each processed (throughput)
  // + latency tails. Each worker is closed-loop synchronous (1 in-flight); total
  // concurrency = put_threads + scan_threads. PUT region~supply, SCAN region~demand
  // (write-hot and read-hot regions may be different shards).
  int num_regions = make_workload()->NumRegions();
  int put_threads = (int)f.U64("put_threads", 32);
  int scan_threads = (int)f.U64("scan_threads", 64);
  // [YCSB-C] "get" turns the read pool into single-key readers (OP_GET) instead of range scans.
  // Everything downstream -- counters, per-region metrics, CSVs, plots -- is shared, so in a GET
  // run the scan_* columns mean read_*.
  const bool read_is_get = (f.Str("read_op", "scan") == "get");
  // [shard-affinity] 1 = each read thread is pinned to one shard (tid % num_shards) and only draws
  // keys that shard owns. Default 0 = every thread talks to every shard, the original behaviour.
  // See scan_worker for why this matters: without it one saturated shard starves its partner.
  const bool shard_affinity = f.U64("shard_affinity", 0) != 0;
  // [3-pool 2026-08-18] Optional THIRD pool: dedicated single-key GET workers that COEXIST with the
  // PUT and SCAN pools, so a run can offer put:get:scan simultaneously (nutanix 57:41:2, mixgraph
  // ~14:83:3, YCSB-B 5:95). The op mix is steered by the three pool sizes (closed-loop) or the three
  // open-loop target rates — an emergent ratio by design, not an enforced one (design decision
  // 2026-08-18: thread counts are the lever; exact enforcement not required). read_op=get keeps its
  // old meaning (flip the SCAN pool itself — ycsb_c.sh back-compat); the two are independent.
  // get_threads=0 (default) => pool absent => byte-identical to the 2-pool harness.
  int get_threads = (int)f.U64("get_threads", 0);
  // [trace-order 2026-10-20] ordered replay: W workers each serve EVERY op type of their streams,
  // so the per-type accounting vectors below are sized W per type (worker w uses index w in the
  // PUT, GET and SCAN structures alike; the summary's "pool=W threads" then means W workers, and the
  // stop-and-go quiesce counts W reports). The three pools are not launched in this mode.
  const int trace_workers = trace_order
      ? (int)f.U64("trace_workers", (uint64_t)(put_threads + get_threads + scan_threads)) : 0;
  const uint64_t trace_queue = std::max<uint64_t>(1024, f.U64("trace_queue", 262144));  // op indices per worker queue (8 B each)
  if (trace_order) {
    if (trace_workers <= 0) {
      std::cerr << "[trace] --trace_order=1 needs --trace_workers>0 (default = put+get+scan threads)\n";
      return 1;
    }
    put_threads = scan_threads = get_threads = trace_workers;
  }
  double run_seconds = f.Dbl("run_seconds", 60);
  // [open-loop] fixed offered-rate injection (ops/s, TOTAL across the pool; 0 = closed-loop = current
  // default). Each thread paces to scheduled send times, so offered load != throughput, and latency is
  // measured from the SCHEDULED time (captures queueing -> no coordinated omission). A sub-saturation
  // fixed load lets the hot-shard bottleneck show: migration that relieves it drops BOTH put-p99 and
  // scan-p99 -- which the closed-loop max-throughput test cannot show (put & scan split capacity zero-sum).
  uint64_t target_put_rate  = f.U64("target_put_rate", 0);
  uint64_t target_scan_rate = f.U64("target_scan_rate", 0);
  uint64_t target_get_rate  = f.U64("target_get_rate", 0);   // [3-pool] GET pool offered rate (ops/s TOTAL)
  // [trace-replay 2026-10-17] --trace_rate=R (total KV ops/s, trace mode only, default 0 = off):
  // split R over the three pools by RECORD SHARE, so the three cursors move through the trace
  // together and wrap at about the same time. Exclusive with the three target_*_rate flags. A
  // non-empty stream whose share rounds to 0 gets rate 1 -- rate 0 would mean closed-loop and that
  // pool would sprint through its records unpaced.
  const uint64_t trace_rate = f.U64("trace_rate", 0);
  if (trace_order) {
    // [trace-order 2026-10-20] the dispatcher paces the single stream at trace_rate; the pool rates
    // stay 0 (no pool runs). --put_rtt is a PUT-pool instrument (send/ack split of a pipelined
    // window) and has no meaning for the synchronous ordered workers.
    if (trace_rate == 0) {
      std::cerr << "[trace] --trace_order=1 replays open-loop: give --trace_rate=R (total KV ops/s)\n";
      return 1;
    }
    if (target_put_rate || target_scan_rate || target_get_rate) {
      std::cerr << "[trace] --trace_rate replaces --target_{put,scan,get}_rate: give one or the other\n";
      return 1;
    }
    if (f.U64("put_rtt", 0) != 0) {
      std::cerr << "[trace] --put_rtt is not supported with --trace_order=1\n";
      return 1;
    }
    trace_data->EnableOrdered();
    if (trace_data->NOrdered() == 0) {
      std::cerr << "[trace] --trace_order=1 on a trace with no PUT/GET/SCAN ops\n";
      return 1;
    }
    fprintf(stderr,
            "[trace] order=1: one dispatcher at %llu ops/s over %llu ops in file order (RTRACE v%d%s), "
            "%d workers (worker = stream %% %d, <= %llu ops in flight each over %llu connections per shard, "
            "connection = hash(key); a stream's next request waits for its previous one), %llu op indices per worker queue\n",
            (unsigned long long)trace_rate, (unsigned long long)trace_data->NOrdered(), trace_data->Version(),
            trace_data->Version() == 1 ? ", pos-merged, stream = hash(key)" : "", trace_workers, trace_workers,
            (unsigned long long)std::max<uint64_t>(1, f.U64("trace_pipeline", 64)),
            (unsigned long long)std::max<uint64_t>(1, f.U64("trace_conns", 8)), (unsigned long long)trace_queue);
  } else if (trace_rate > 0) {
    if (target_put_rate || target_scan_rate || target_get_rate) {
      std::cerr << "[trace] --trace_rate replaces --target_{put,scan,get}_rate: give one or the other\n";
      return 1;
    }
    const double np = (double)trace_data->NPut(), ng = (double)trace_data->NGet(), ns = (double)trace_data->NScan();
    const double tot = np + ng + ns;
    if (tot <= 0) { std::cerr << "[trace] --trace_rate on a trace with no PUT/GET/SCAN records\n"; return 1; }
    auto share = [&](double n) -> uint64_t {
      if (n <= 0) return 0;
      uint64_t r = (uint64_t)llround((double)trace_rate * n / tot);
      return r ? r : 1;
    };
    target_put_rate = share(np); target_get_rate = share(ng); target_scan_rate = share(ns);
    fprintf(stderr,
            "[trace] trace_rate=%llu -> target_put_rate=%llu target_get_rate=%llu target_scan_rate=%llu "
            "(record shares %.4f / %.4f / %.4f)\n",
            (unsigned long long)trace_rate, (unsigned long long)target_put_rate,
            (unsigned long long)target_get_rate, (unsigned long long)target_scan_rate,
            np / tot, ng / tot, ns / tot);
  }
  // [trace-replay 2026-10-17] a pool with threads but no records would spin on an empty stream
  // (Draw aborts); say it in one line at startup instead. [trace-order 2026-10-20] pool mode only;
  // a v2 file drawn by the pools needs its per-type index arrays (8 B per op) built first.
  if (trace_mode && !trace_order) {
    trace_data->EnablePoolStreams();
    if (put_threads > 0 && trace_data->NPut() == 0) { std::cerr << "[trace] put_threads>0 but the trace has no PUT records\n"; return 1; }
    if (scan_threads > 0 && trace_data->NScan() == 0) { std::cerr << "[trace] scan_threads>0 but the trace has no SCAN records (read_op=get also draws them)\n"; return 1; }
    if (get_threads > 0 && trace_data->NGet() == 0) { std::cerr << "[trace] get_threads>0 but the trace has no GET records\n"; return 1; }
  }

  // ---- migration spec (plan §3 = kvrocks; experiment.conf "migration" section) ----
  MigBuffer migbuf;                      // captured by put_worker (catch-up buffer)
  std::atomic<long> mig_inflight{0};     // # COPYING-era g-writes mid-flight (cutover barrier)
  // [live arm barrier 2026-10-28] PUTs in flight per epoch (see live_arm_barrier below; untouched while it is off)
  std::atomic<int> put_epoch{0};
  std::atomic<long> put_epoch_inflight[2] = {{0}, {0}};
  // [stopgo §26 / spec §10 #7] open-loop schedule re-anchor: after a stop-and-go resume the
  // coordinator adds the stop window here, shifting every FUTURE scheduled send forward — the
  // backlog is NOT replayed as a burst; downtime is reported via ph_stop_window instead.
  // Live mode / closed-loop: stays 0 => sched math is unchanged.
  std::atomic<int64_t> sched_shift_us{0};
  // [stopgo scope=write §26.5] the read pools (SCAN/GET) get their OWN re-anchor: when reads are
  // served throughout the window they never fell behind, so shifting their schedule by the stop
  // window would make them sleep for a whole window right after resume (a fabricated read outage).
  // scope=all stores the same shift into both => identical to the single-shift behaviour.
  std::atomic<int64_t> sched_shift_rd_us{0};
  // [stopgo §26] baseline put-pipeline quiesce handshake: coordinator sets req=1 after the arm
  // (both servers still live); each put worker reclaims its own outstanding acks once (so every
  // pre-arm write is ACKED = applied at src = in the export snapshot) and bumps done. Relink never
  // requests it (its workers block on dst-pended acks). Live: req stays 0 => zero cost.
  std::atomic<int> stopgo_quiesce_req{0}, stopgo_quiesce_done{0};
  bool migrate_enable = f.U64("migrate_enable", 0) != 0;
  std::string transfer_s = f.Str("transfer", "iter");
  // relink (G5) is recognized explicitly so it never silently falls back to iter.
  uint8_t mig_transfer = transfer_s == "sst"        ? XFER_SST
                         // [write-once 2026-08-19] sst_all now maps to the write-once install
                         // (same no-merge per-file semantics, redundant I/O removed); the old
                         // copy-install path stays reachable as sst_all_legacy for reproduction.
                         : transfer_s == "sst_all"        ? XFER_SST_ALL_1W
                         : transfer_s == "sst_all_legacy" ? XFER_SST_ALL
                         // merged snapshot scan cut into key-disjoint chunks of <= mig_buffer_mb,
                         // write-once install (buffer=0 => unlimited => single chunk)
                         : transfer_s == "sst_merged"     ? XFER_SST_MERGED
                         : transfer_s == "relink"         ? XFER_RELINK
                         // [sst_copy 2026-10-12] copy-and-register SST shipping (G8), wire byte 6: live SST
                         // bytes copied as-is, registered at the dst at their original level (mv-OMG minus rename)
                         : transfer_s == "sst_copy"       ? XFER_SST_COPY
                                                          : XFER_ITER;
  // [sst_copy 2026-10-12] (recommended hardening) an unknown --transfer string used to run key iteration
  // under the wrong label; every valid name above maps explicitly, so this only fires on a typo or a stale
  // userclient build. exit 1 trips run_group's `userclient exit=[1-9]` gate (cell INVALID, no DONE).
  if (migrate_enable && mig_transfer == XFER_ITER && transfer_s != "iter") {
    std::cerr << "[fatal] unknown --transfer=" << transfer_s
              << " (iter|sst|sst_all|sst_all_legacy|sst_merged|relink|sst_copy)\n";
    return 1;
  }
  // [sst_merged] chunk-size hyperparameter (MB, 0 = unlimited). Travels to the server in the
  // EXPORT batch_kb slot (KB) — no wire format change; iter keeps using it as its payload batch.
  uint64_t mig_buffer_mb = f.U64("mig_buffer_mb", 0);
  int mig_src = (int)f.U64("migrate_src", 0), mig_dst = (int)f.U64("migrate_dst", 2);
  // [relink/Storage-CP] address of procp_server's StorageService (shared-file refcount). Empty
  // => NotifyLink disabled entirely (baseline G1-G4 + iter/sst relink unaffected). Reuses the
  // remote-compaction CP host; default port 8020. Only consulted on the XFER_RELINK commit path.
  std::string storage_cp_addr = f.Str("storage_cp_addr", "");
  double mig_at_s = f.Dbl("migrate_at_s", 30);
  uint32_t mig_batch_kb = (uint32_t)f.U64("migrate_batch_kb", 256);
  uint64_t mig_gap = f.U64("seq_gap_limit", 10000);
  // [catch-up pipeline 2026-09-19] copy-first live catch-up knobs. catchup_pipeline=W: each replay round
  // keeps W PUTs in flight to the dst (default 1 = the old serial loop, bit-identical). catchup_max_s=S:
  // stop iterating after S seconds and let the cutover's final drain move the remainder under FORBIDDEN
  // (bounded iterative pre-copy, then stop-and-copy — what real systems do). Default 0 = unbounded, i.e.
  // the old "200 rounds or backlog < seq_gap_limit" rule. 0918 cs16g: the serial replay could not keep up
  // with ~1,100 dirty PUT/s x 128 KB into a stalling dst and spun for 1,608 s.
  int catchup_pipe = (int)f.U64("catchup_pipeline", 1);
  g_relink_window_wait_ms = (int)f.U64("relink_window_wait_ms", 0);   // [relink window wait]
  g_live_copy_redirect = f.U64("live_copy_redirect", 0) != 0 ? 1 : 0;   // [live copy redirect]
  g_scan_redirect = f.U64("scan_redirect", 0) != 0 ? 1 : 0;   // [scan redirect]
  g_relink_catchup = f.U64("relink_catchup", 0) != 0 ? 1 : 0;   // [relink catch-up 2026-10-30]
  g_copy_double_read = f.U64("copy_double_read", 0) != 0 ? 1 : 0;   // [double-read copies 2026-10-30]
  if (g_copy_double_read)
    fprintf(stderr, "[copy double-read] the copy runs ownership-first: the dst owns the group from the arm, group writes go to it, "
                    "GETs double-read (dst, then the source on a miss) and SCANs merge both sides for the whole copy; no catch-up\n");
  if (g_relink_catchup)
    fprintf(stderr, "[relink catch-up] OMG runs under the copy baselines' protocol: group writes stay at the source and are "
                    "buffered during the relink, then caught up at the dst; no arm-time redirect, no in-window double read\n");
  double catchup_max_s = f.Dbl("catchup_max_s", 0);
  // [stopgo §26] mig_mode=live|stopgo (default live = bit-identical). stopgo: pause src+dst
  // (OP_PAUSE, servers need --stopgo=1) BEFORE the transfer, run the SAME per-strategy wire
  // sequence, resume (OP_RESUME) right after the MOVED flip. All ops in the window PEND
  // server-side (nothing dropped); the src ownership drop waits stopgo_drop_delay_s after the
  // resume so scans that pended at src (routed pre-flip) still see the group's data.
  const bool stopgo = f.Str("mig_mode", "live") == "stopgo";
  // [live arm barrier 2026-10-28] --live_arm_barrier=1 (live mode only; default 0 = off, byte-identical).
  // A live arm (MigPublish) reroutes only the PUTs routed AFTER it. A PUT routed to the source just before it
  // can still be in flight -- in a socket, or parked in a source write stall -- when the source takes the
  // export snapshot (copies) or the memtable-extract snapshot (relink). Applied after that snapshot it is in
  // neither the export nor MigBuffer (which captures post-arm PUTs only), so the destination never gets it:
  // a lost update after the flip (an empty GET if the PUT created the key, a stale value otherwise; the
  // 1028 live key-iteration cells ili_1 / ili_3 counted 1 / 2 post-flip empties). Stop-and-go closes this
  // hole with its put-pipeline quiesce; live had nothing. The barrier: every PUT holds a slot of the
  // current epoch from before its routing decision until its ack; right after the publish the coordinator
  // flips the epoch and waits until every slot of the old one is back, then sends the export. Correct
  // because the publish, the flip, the slot take and the routing load are all seq_cst: a PUT routed before
  // the publish took its slot before the flip, so the coordinator sees it. Workers never block (no
  // foreground cost); the export starts at most one in-flight PUT latency later. Per process, like MigBuffer.
  const bool live_arm_barrier = !stopgo && f.U64("live_arm_barrier", 0) != 0;
  // [live src drop delay 2026-10-28] --live_src_drop_delay_s=D (live mode, copy transfers only; default 0 = off, byte-identical).
  // A live copy flips the route (MOVED) and then sends the source SETOWN(0) at once. A GET routed to the source just before the
  // flip and still queued there (the windows are pipelined) is then answered after the drop: the source's read-time ownership
  // check refuses it and it completes EMPTY although the destination holds the key -- booked as a post-flip empty (IBM043 x4
  // live key-iteration smoke on the lab, 10-28: 6 of them with the arm barrier showing 0 PUTs in flight). Relink repairs such a
  // miss with a second hop (RepairRelinkGetMiss); copies had nothing. With D > 0 the coordinator waits D s after the flip before
  // the source drop, as stop-and-go already does (stopgo_drop_delay_s): every pre-flip op drains at the source while it still
  // owns the range. Writes are not affected (the flip routes every new PUT to the destination; FORBIDDEN drained the rest).
  // The wait sits inside ph_setown_src_drop (after window_end_s), so the migration window is unchanged.
  const double live_src_drop_delay_s = stopgo ? 0.0 : f.Dbl("live_src_drop_delay_s", 0.0);
  // [barrier watchdog 2026-11-01] --mig_barrier_watchdog_s=S (default 0 = the built-in 30 s arm / 60 s cutover limits):
  // both barriers wait for PUTs already sent to the SOURCE to be acknowledged. With per-shard PUT pools the source keeps
  // taking writes while it sits in a pending-compaction write stop at its limit, and one such PUT can wait for the stop
  // to lift longer than 60 s (IBM072 iyp16: "cutover barrier stuck 60s with mig_inflight=1" -> ABORT_CUTOVER_BARRIER
  // although nothing was wrong). The wait is the protocol's own cost (it lengthens the window, nothing is skipped), so
  // the stall-tuned cells raise the limit instead of aborting.
  const double mig_barrier_watchdog_s = f.Dbl("mig_barrier_watchdog_s", 0.0);
  // [live lift-barrier 2026-11-02] --live_lift_barrier=1 (live mode only; default 0 = byte-identical). Both barriers wait for PUTs
  // already inside the SOURCE; when the source sits in a write stop they wait for the stop to lift (IBM072 950: arm 95 s for OMG,
  // arm 77 + cutover 290 s for SST). With this flag the coordinator sends OP_STOPGO_LIFT (31) to the source right before each
  // barrier: the source lifts its stall triggers (StallLift), the parked PUTs land in the memtable within ms, the barrier ends,
  // and the source restores the triggers by itself at the export request (arm) / at SETOWN(0) (cutover) -- server
  // --live_lift_barrier=1. Only writers already inside pass; the correctness argument of the barriers is unchanged.
  const bool live_lift_barrier = !stopgo && f.U64("live_lift_barrier", 0) != 0;
  auto put_slot_take = [&]() -> int8_t {   // before the routing decision; -1 = barrier off
    if (!live_arm_barrier) return -1;
    const int e = put_epoch.load(std::memory_order_seq_cst);
    put_epoch_inflight[e].fetch_add(1, std::memory_order_seq_cst);
    return (int8_t)e;
  };
  auto put_slot_give = [&](int8_t e) {     // once the PUT is acknowledged (or abandoned)
    if (e >= 0) put_epoch_inflight[e].fetch_sub(1, std::memory_order_seq_cst);
  };
  // Opt-in latency experiment: preserve the existing protocol and WAL settings.
  // noop runs identical journal serialization/barriers without storage I/O.
  const std::string migration_log_mode = f.Str("migration_log", "off");
  const std::string migration_log_root = f.Str("migration_log_root", "");
  const std::string migration_log_sync = f.Str("migration_log_sync", "barriers");
  const bool migration_log_enabled = migration_log_mode != "off";
  if ((migration_log_mode != "off" && migration_log_mode != "noop" && migration_log_mode != "hdfs") ||
      (migration_log_sync != "barriers" && migration_log_sync != "each")) {
    std::cerr << "migration_log must be off|noop|hdfs; migration_log_sync must be barriers|each\n";
    return 1;
  }
  if (g_relink_catchup && migrate_enable && (transfer_s != "relink" || stopgo)) {   // [relink catch-up 2026-10-30]
    std::cerr << "relink_catchup=1 requires transfer=relink and mig_mode=live (got transfer=" << transfer_s
              << (stopgo ? ", mig_mode=stopgo" : "") << ")\n";
    return 2;
  }
  if (g_copy_double_read && migrate_enable && ((transfer_s != "iter" && transfer_s != "sst_copy") || stopgo)) {   // [double-read copies]
    std::cerr << "copy_double_read=1 requires transfer=iter|sst_copy and mig_mode=live (got transfer=" << transfer_s
              << (stopgo ? ", mig_mode=stopgo" : "") << ")\n";
    return 2;
  }
  if (g_copy_double_read && g_relink_catchup) { std::cerr << "copy_double_read=1 and relink_catchup=1 are different transfers; set one\n"; return 2; }
  if (migration_log_enabled && (!migrate_enable || !stopgo || transfer_s != "relink" ||
                                mode != GroupMode::kKeyRange)) {
    std::cerr << "migration_log requires migrate_enable=1, mig_mode=stopgo, transfer=relink, mode=keyrange\n";
    return 1;
  }
  if (migration_log_mode == "hdfs" &&
      (migration_log_root.rfind("hdfs://", 0) != 0 || !migration::MigrationJournal::HdfsSupported())) {
    std::cerr << "HDFS migration logging requires an explicit hdfs:// migration_log_root and "
                 "a userclient built with MIGRATION_LOG_HDFS=1 (no local fallback)\n";
    return 1;
  }
  // [stopgo scope §26.5] --stopgo_scope=all|write must MATCH the servers' --stopgo_scope (run_group
  // wires both). all (default): PUT/SCAN/GET pend => every pool is re-anchored at resume. write: only
  // PUT pends => only the PUT pool is re-anchored, and the read_op=get path gains the relink
  // double-read fallback (reads now run inside RELINK_WINDOW instead of pending past it).
  const std::string stopgo_scope = f.Str("stopgo_scope", "all");
  if (stopgo_scope != "all" && stopgo_scope != "write") {
    std::cerr << "unknown --stopgo_scope=" << stopgo_scope << " (all|write)\n"; return 1; }
  const bool stopgo_reads_paused = !(stopgo && stopgo_scope == "write");
  // [trace-order 2026-10-20] one ordered stream has ONE schedule anchor; under scope=write the reads
  // would be re-anchored together with the writes (a fabricated read pause after the resume). Refuse.
  if (trace_order && stopgo && stopgo_scope == "write") {
    std::cerr << "[trace] --trace_order=1 with --mig_mode=stopgo needs --stopgo_scope=all (one stream, one schedule anchor)\n";
    return 1;
  }
  // [rename fix 2026-10-11] --relink_mode=inplace|rename (default from env MIG_RELINK_MODE like the
  // servers' --relink_mode, else inplace) = what this coordinator believes the G5 servers run. Consumed
  // ONLY in rename mode: (a) the journal's EXPORT_REQUESTED / EXPORT_COMPLETED records carry
  // "relink_mode":"rename" -- the records a replay must refuse to re-execute, since the files were
  // physically moved; (b) a rename export returns an EMPTY relinked
  // path list (the dst is the sole owner, nothing is shared), so a non-empty one is mode skew: the
  // servers ran the in-place relink while nobody NotifyLink'ed the shared files -> run INVALID (see
  // run_migration). Validated like run/run_group.sh: rename needs transfer=relink, mig_mode=stopgo,
  // stopgo_scope=all -- checked only when a migration is enabled, so a LOAD-phase driver under an
  // exported MIG_RELINK_MODE=rename (relink/smoke_relink.sh) still starts. inplace (the default): no
  // option consumed, no byte changes anywhere.
  bool relink_rename = false;
  { const char* rm_env = std::getenv("MIG_RELINK_MODE");
    const std::string rm = f.Str("relink_mode", (rm_env != nullptr && *rm_env) ? rm_env : "inplace");
    if (rm == "rename") relink_rename = true;
    else if (rm != "inplace") {
      std::cerr << "unknown --relink_mode=" << rm << " (inplace|rename; --relink_mode or MIG_RELINK_MODE)\n";
      return 1;
    }
    if (relink_rename && migrate_enable && (transfer_s != "relink" || !stopgo || stopgo_scope != "all")) {
      std::cerr << "relink_mode=rename requires transfer=relink, mig_mode=stopgo, stopgo_scope=all (got transfer="
                << transfer_s << " mig_mode=" << (stopgo ? "stopgo" : "live") << " stopgo_scope="
                << stopgo_scope << ")\n";
      return 1;
    } }
  const double stopgo_drop_delay_s = f.Dbl("stopgo_drop_delay_s", 5.0);
  // [stopgo §26 #8] coordinator watchdog = SO_RCVTIMEO on the two control conns: a wedged pause/
  // export/RPC fails its ReadN after this many seconds -> abort path (fresh-conn OP_RESUME +
  // MIG_NONE) instead of freezing both paused servers forever. Must exceed the WORST transfer
  // (0812 measured sst_all 2862s) — default 3600.
  const double stopgo_watchdog_s = f.Dbl("stopgo_watchdog_s", 3600.0);
  // [stopgo settle 2026-09-18] --stopgo_settle=1: after the install (and the last-chance drain) the
  // coordinator polls OP_MIG_SETTLE on the dst control conn and holds OP_RESUME until the dst is
  // quiet (pending_comp_bytes==0 && running_comp==0 && running_flush==0 for stopgo_settle_quiet
  // consecutive polls). With it on, ph_stop_window = transfer + install + dst compaction drain =
  // "downtime until the destination is fully compacted" (the copy families install L0 debt that a
  // live cutover would otherwise pay AFTER resume; relink installs nothing new, so its settle is
  // expected ~0 — that contrast is the point). Applies to EVERY transfer incl. relink. Default 0 =
  // bit-identical (no probe RPC, no extra breakdown keys). The settle poll sits OUTSIDE the export
  // RPC, so stopgo_watchdog_s (SO_RCVTIMEO, per-ReadN) is unaffected by a long drain — a 1 s poll
  // cadence can never trip it; stopgo_settle_max_s is the drain's own cap (WARN, then resume).
  // [lift-at-arm 2026-10-23] --stopgo_lift_stall=1 (run_group passes it to the servers too): the copy baselines send
  // OP_STOPGO_LIFT (31) to the src right after the arm, before the put-pipeline quiesce. Under a write stall the quiesce
  // otherwise waits for the stalled PUTs until its 30-s watchdog (cluster A 10:90 @64k), because the server's own lift only
  // runs inside OP_PAUSE, after the quiesce. Relink has no quiesce and is unchanged. Default 0 = byte-identical.
  const bool stopgo_lift_stall = stopgo && f.U64("stopgo_lift_stall", 0) != 0;
  const bool stopgo_settle = stopgo && f.U64("stopgo_settle", 0) != 0;
  const double stopgo_settle_max_s = f.Dbl("stopgo_settle_max_s", 3600.0);
  const uint64_t stopgo_settle_quiet = f.U64("stopgo_settle_quiet", 3);
  const uint64_t stopgo_settle_poll_ms = f.U64("stopgo_settle_poll_ms", 1000);
  uint64_t mig_lo = 0, mig_hi = 0;       // key-range form (migrate_kg=lo:hi)
  { std::string kg = f.Str("migrate_kg", ""); auto c = kg.find(':');
    if (c != std::string::npos) { mig_lo = std::stoull(kg.substr(0, c)); mig_hi = std::stoull(kg.substr(c + 1)); } }
  // [multi-mig 2026-08-25] --migrate_plan=lo:hi:dst[,lo:hi:dst...] — N key-range migrations executed
  // SEQUENTIALLY (same src=migrate_src; first at migrate_at_s, then migrate_plan_gap_s apart). Each
  // completed entry is folded into the router's persistent remap list so the single active-override
  // slot frees up for the next. Empty (default) => legacy single-migration path, bit-identical.
  std::vector<std::array<uint64_t, 3>> mig_plan;
  { std::string pl = f.Str("migrate_plan", "");
    size_t pos = 0;
    while (pos < pl.size()) {
      size_t e = pl.find(',', pos);
      std::string ent = pl.substr(pos, e == std::string::npos ? std::string::npos : e - pos);
      auto c1 = ent.find(':'), c2 = ent.rfind(':');
      if (c1 != std::string::npos && c2 != std::string::npos && c2 > c1) {
        mig_plan.push_back({std::stoull(ent.substr(0, c1)),
                            std::stoull(ent.substr(c1 + 1, c2 - c1 - 1)),
                            std::stoull(ent.substr(c2 + 1))});
      }
      if (e == std::string::npos) break;
      pos = e + 1;
    }
    if (!mig_plan.empty() && mode != GroupMode::kKeyRange) {
      fprintf(stderr, "[multi-mig] --migrate_plan requires keyrange mode — ignoring plan\n");
      mig_plan.clear();
    } }
  const bool mig_multi = mig_plan.size() > 1;
  // [par-mig 2026-11-13] --migrate_plan_parallel=1: the --migrate_plan entries run CONCURRENTLY inside ONE stop-and-go
  // window instead of one after another, to time each job while several migrations run at once. The stop,
  // the redirect arm and the flip are shared; every entry keeps what a single migration has of its own: the destination
  // import pin (OP 29), the GSN window (relink), the OP_MIG_EXPORT session on its own connection and the ownership
  // grant / drop of its own range (run_migration_batch). Needs key-range mode, mig_mode=stopgo, stopgo_scope=all,
  // transfer relink (in place) | iter | sst_copy, ONE destination, and entries that are sorted and contiguous: the
  // router carries one override range, their union. Anything else is refused here, before the run.
  // Default 0 = the sequential plan above, byte-identical.
  const bool mig_plan_parallel = f.U64("migrate_plan_parallel", 0) != 0;
  if (mig_plan_parallel && migrate_enable) {
    std::string why;
    if (mode != GroupMode::kKeyRange) why = "needs key-range mode";
    else if (mig_plan.empty()) why = "needs --migrate_plan=lo:hi:dst[,lo:hi:dst...]";
    else if (!stopgo || stopgo_scope != "all") why = "needs --mig_mode=stopgo --stopgo_scope=all";
    else if (mig_transfer != XFER_RELINK && mig_transfer != XFER_ITER && mig_transfer != XFER_SST_COPY)
      why = "serves --transfer=relink|iter|sst_copy only (got " + transfer_s + ")";
    else if (relink_rename) why = "does not serve relink_mode=rename";
    else if (g_relink_catchup || g_copy_double_read) why = "does not serve --relink_catchup / --copy_double_read (live protocols)";
    else if (migration_log_enabled) why = "does not serve --migration_log";
    else if (stopgo_settle) why = "does not serve --stopgo_settle";
    else {
      for (size_t i = 0; i < mig_plan.size() && why.empty(); i++) {
        if (mig_plan[i][0] >= mig_plan[i][1]) why = "entry " + std::to_string(i + 1) + " needs lo < hi";
        else if (mig_plan[i][2] != mig_plan[0][2]) why = "needs ONE destination (entry " + std::to_string(i + 1) + " names another)";
        else if (i > 0 && mig_plan[i][0] != mig_plan[i - 1][1])
          why = "needs sorted, contiguous entries (entry " + std::to_string(i + 1) + " does not start where entry " +
                std::to_string(i) + " ends)";
      }
      if (why.empty() && (int)mig_plan[0][2] == mig_src) why = "destination == --migrate_src";
    }
    if (!why.empty()) { std::cerr << "[par-mig] --migrate_plan_parallel=1 " << why << "\n"; return 1; }
  }
  // [par-mig] one row per job, written to <out_dir>/migration_parallel.csv at the end (empty unless the parallel plan ran)
  std::vector<std::string> par_rows;
  uint64_t mig_bucket_B = 0; std::vector<uint64_t> mig_buckets;  // hash form (migrate_buckets=B:b0,b1,..)
  { std::string bs = f.Str("migrate_buckets", ""); auto c = bs.find(':');
    if (c != std::string::npos) { mig_bucket_B = std::stoull(bs.substr(0, c));
      for (auto& t : Split(bs.substr(c + 1), ',')) mig_buckets.push_back(std::stoull(t));
      std::sort(mig_buckets.begin(), mig_buckets.end()); } }

  std::vector<Histogram> put_h(put_threads), scan_h(scan_threads);
  std::vector<std::vector<Histogram>> put_rh(put_threads), scan_rh(scan_threads);
  std::vector<std::vector<uint64_t>> reg_put(put_threads), reg_scan(scan_threads);
  std::vector<uint64_t> put_cnt(put_threads, 0), scan_cnt(scan_threads, 0);
  std::vector<uint64_t> fanout_sum(scan_threads, 0), scan_bytes_t(scan_threads, 0);
  for (int t = 0; t < put_threads; t++) { put_rh[t].resize(num_regions); reg_put[t].assign(num_regions, 0); }
  for (int t = 0; t < scan_threads; t++) { scan_rh[t].resize(num_regions); reg_scan[t].assign(num_regions, 0); }
  // [3-pool] GET pool metrics — separate from scan_* (unlike read_op=get which aliases them).
  std::vector<Histogram> get_h(get_threads);
  std::vector<std::vector<Histogram>> get_rh(get_threads);
  std::vector<std::vector<uint64_t>> reg_get(get_threads);
  std::vector<uint64_t> get_cnt(get_threads, 0), get_bytes_t(get_threads, 0);
  // A relink can unregister the source's L1+ files while GETs issued before the
  // routing flip are still queued on that source connection.  Both point-read
  // pools repair only those rare not-found responses on an independent
  // (non-pipelined) connection; keep the repair visible instead of silently
  // folding it into the normal hit count.
  std::vector<uint64_t> get_retry_attempts(get_threads, 0),
      get_retry_recovered(get_threads, 0),
      scan_get_retry_attempts(scan_threads, 0),
      scan_get_retry_recovered(scan_threads, 0);
  // [2026-09-21] EMPTY-RESPONSE COUNTERS. A GET that returns no value, or a scan
  // that returns no records, used to be booked as a completed op with 0 bytes --
  // i.e. as a very fast success. That is never legitimate here: LOAD writes every
  // key in [0,key_space) and the workload only ever draws from that range, and
  // the relink cutover already has its own double-read fallback. Two cells were
  // destroyed by it before the harness noticed: a GET no-migration cell that read
  // a 13%-populated DB and reported 203k get/s at 155 us with 100% "hit", and a
  // SCAN relink cell that reported 623,507 scan/s at 4 us while the four servers
  // together did 125 seek/s. Empty responses are now counted here and EXCLUDED
  // from the op counters, so a broken cell reports ~zero throughput and fails
  // loudly instead of inventing a huge number.
  std::vector<uint64_t> get_empty(get_threads, 0), scan_empty(scan_threads, 0);
  // [scan double-read / redirect 2026-10-30] per SCAN thread: ops that read a src AND a dst copy of the moved range inside the
  // relink window (merged by key) and the extra sub-requests that cost; redirect attempts / recoveries (g_scan_redirect). Until now
  // the double reads were only visible as (per-shard scan_ops sum - completed scans - empties) and in "SCAN mean fan-out"
  // (mqf: 1.00009 = 985 extra sub-requests of 10.66 M scans).
  std::vector<uint64_t> scan_dbl_ops(scan_threads, 0), scan_dbl_sub(scan_threads, 0),
      scan_redir_attempts(scan_threads, 0), scan_redir_recovered(scan_threads, 0);
  // [relink window empties 2026-10-10] the subset of get_empty whose GET was issued inside the
  // relink window or answered before the flip was recorded (mig_end_s unset). With the dst
  // PREPARE-pinned from migration start (read gate on until SETOWN(1)) and the src detaching its
  // L1+ inside the export, a live-mode relink has a deterministic ~55-80 ms [src drop, dst
  // SETOWN(1)] interval in which an L1+-only key misses at BOTH RepairRelinkGetMiss hops. Those
  // are expected (window == repair attempts - recovered) and are NOT the compaction-drop signal;
  // the post-flip remainder (get_empty - get_empty_window) is the design notes gate 3
  // ('0 after SETOWN(1)'). Both are printed in the summary; the headline line keeps the total.
  std::vector<uint64_t> get_empty_window(get_threads, 0);
  // [put status 2026-10-16] PUT acks whose status byte was not 0 (server: db->Put returned an error).
  // They used to be counted as successful PUTs: in migration_mechanism_1016_nxeb4k65_1 the source DB
  // stopped on a background error and answered ~17.7k PUT/s with st=1 in ~20 us for 25 min, which the
  // client recorded as fast successful writes. Still counted in the op counters / latency (unchanged
  // series); the summary prints the count and a nonzero count marks the cell suspect.
  std::vector<uint64_t> put_fail(put_threads, 0);
  for (int t = 0; t < get_threads; t++) { get_rh[t].resize(num_regions); reg_get[t].assign(num_regions, 0); }
  // [measure] output dir for CSVs (persist for plotting; resilient to disconnects).
  std::string out_dir = f.Str("out_dir", ".");
  // [measure ④] time-bucketed avg latency: per-thread [bucket]{sum_us,count}, bucket=200ms.
  const double TS_MS = 200.0;
  const size_t TS_N = (size_t)(run_seconds * 1000.0 / TS_MS) + 8;
  std::vector<std::vector<std::pair<uint64_t, uint64_t>>> put_ts(put_threads), scan_ts(scan_threads),
      get_ts(get_threads);
  for (auto& v : put_ts) v.assign(TS_N, {0, 0});
  for (auto& v : scan_ts) v.assign(TS_N, {0, 0});
  for (auto& v : get_ts) v.assign(TS_N, {0, 0});
  // [put_rtt 2026-09-07] --put_rtt=1: per-PUT CLIENT-side split, full population, same 200ms
  // buckets -> put_rtt_timeseries.csv. rtt = this op's send -> its ack (everything the server and
  // the wire take, incl. our writev syscall); cli = previous ack -> this send (the driver's own
  // time: keygen, routing, buffer, thread wake); sleep = open-loop pacing sleep inside that gap
  // (reported separately, NOT in cli). With put_pipeline=1 one op per thread is in flight, so
  // per-thread cycle = cli + sleep + rtt and 256/put_rate reproduces it (Little). With deeper
  // pipes rtt is still the response time at that depth but cli loses its meaning. Default 0 =>
  // no extra clock reads and no file (schema of every existing CSV untouched).
  const bool put_rtt = f.U64("put_rtt", 0) != 0;
  struct RttB { uint64_t n, rtt, cli, sleep; };
  std::vector<std::vector<RttB>> put_rtt_ts(put_threads);
  if (put_rtt) for (auto& v : put_rtt_ts) v.assign(TS_N, {0, 0, 0, 0});
  // [measure ①] migration phase breakdown (filled by run_migration): (phase, seconds).
  std::vector<std::pair<std::string, double>> mig_phases;
  std::vector<migration::MigrationLogReport> migration_log_reports;
  // [measure a] per-region histograms split by migration phase: P1=before, P3=after.
  std::vector<std::vector<Histogram>> put_rh1(put_threads), put_rh3(put_threads),
      scan_rh1(scan_threads), scan_rh3(scan_threads),
      get_rh1(get_threads), get_rh3(get_threads);
  for (int t = 0; t < put_threads; t++) { put_rh1[t].resize(num_regions); put_rh3[t].resize(num_regions); }
  for (int t = 0; t < scan_threads; t++) { scan_rh1[t].resize(num_regions); scan_rh3[t].resize(num_regions); }
  for (int t = 0; t < get_threads; t++) { get_rh1[t].resize(num_regions); get_rh3[t].resize(num_regions); }
  // [cdf-windows 2026-08-26] --cdf_windows=lo:hi[,lo:hi...] (RUN-relative seconds): per-window GET
  // latency histograms -> get_cdf_w<lo>_<hi>.csv. Gives steady-window tail CDFs (before/after
  // migration) without the P1/P3 phase pollution (P3 includes the post-migration transition).
  // Empty (default) => no windows, no files, hot path adds one empty-vector loop.
  std::vector<std::pair<double, double>> cdf_wins;
  { std::string cw = f.Str("cdf_windows", "");
    size_t pos = 0;
    while (pos < cw.size()) {
      size_t e = cw.find(',', pos);
      std::string ent = cw.substr(pos, e == std::string::npos ? std::string::npos : e - pos);
      auto c = ent.find(':');
      if (c != std::string::npos)
        cdf_wins.push_back({std::stod(ent.substr(0, c)), std::stod(ent.substr(c + 1))});
      if (e == std::string::npos) break;
      pos = e + 1;
    } }
  std::vector<std::vector<Histogram>> get_wh(get_threads,
      std::vector<Histogram>(cdf_wins.size()));
  std::atomic<double> mig_end_s{-1.0};  // migration completion time (s from RUN start); set by run_migration
  // [mig tail windows 2026-10-11] --cdf_mig_windows=W (seconds; 0 = off, the default: no histograms, no files).
  // Per-op latency histograms of every GET / SCAN / PUT in three windows anchored on the migration, keyed by the op's
  // ISSUE time (= completion - its latency, i.e. the scheduled send under open-loop):
  //   before = issued in [mig_at - W, mig_at) and completed before mig_at
  //   during = issued in [mig_at, mig_end], or issued before mig_at but completed after it (parked by a stop window)
  //   after  = issued in (mig_end, mig_end + W]
  // -> {get,scan,put}_cdf_mig_{before,during,after}.csv + one '[mig-tail]' stdout line per op type. mig_end = the flip
  // (stop-and-go: the window end, just before the resume), so requests parked by a stop window count as 'during'.
  const double mig_tail_w = f.Dbl("cdf_mig_windows", 0.0);
  auto mig_win = [&](double done_el, uint64_t lat_us) -> int {   // -1 = none, 0/1/2 = before/during/after
    if (mig_tail_w <= 0 || !migrate_enable) return -1;
    const double issue_el = done_el - (double)lat_us / 1e6;
    if (issue_el < mig_at_s) {
      if (done_el >= mig_at_s) return 1;
      return issue_el >= mig_at_s - mig_tail_w ? 0 : -1;
    }
    const double me = mig_end_s.load(std::memory_order_relaxed);
    if (me < 0 || issue_el <= me) return 1;
    return issue_el <= me + mig_tail_w ? 2 : -1;
  };
  // [lat-bins 2026-10-27] --lat_bin_ms=B (0 = off, the default: nothing allocated, no file, one branch per op). Every
  // completed GET / PUT / SCAN is counted into the histogram of the B-ms bin of its ISSUE time (= completion - latency,
  // the scheduled send under open loop, as [mig tail windows]), split by op x serving shard x key class: class 1 = key in
  // --lat_bin_range=lo:hi (default: the migrated range, so a no-migration run splits the same keys), class 0 = every other
  // key; the pool paths do not carry the key to their accounting and book class 0. No sampling: every op is counted, so a
  // percentile per bin is exact up to the bucket width 2^(1/16) (~4.4 %), and any coarser time bin is a sum of rows.
  // -> latency_bins.csv "bin_s,op,shard,cls,us_lo,us_hi,n" (non-empty cells only) + one '[lat-bins]' line.
  const uint64_t lat_bin_ms = f.U64("lat_bin_ms", 0);
  uint64_t lb_lo = mig_lo, lb_hi = mig_hi;
  { std::string r = f.Str("lat_bin_range", ""); const auto c = r.find(':');
    if (c != std::string::npos) { lb_lo = std::stoull(r.substr(0, c)); lb_hi = std::stoull(r.substr(c + 1)); } }
  constexpr int kLbB = 16 * 32;   // bucket k = floor(16 log2(us)): 1 us .. 2^32 us (~71 min); larger -> the last bucket
  constexpr uint64_t kLbNoKey = ~0ull;
  const size_t lb_nbins = lat_bin_ms ? (size_t)((run_seconds + 600.0) * 1000.0 / (double)lat_bin_ms) + 2 : 0;  // +600 s overrun
  std::unique_ptr<std::atomic<uint32_t>[]> lb_cnt(lat_bin_ms ? new std::atomic<uint32_t>[lb_nbins * 3 * N * 2 * kLbB]() : nullptr);
  auto lat_bin = [&](int op, int shard, uint64_t key, double done_el, uint64_t lat_us) {   // op 0 GET, 1 PUT, 2 SCAN
    if (!lat_bin_ms) return;
    double iss = done_el - (double)lat_us / 1e6; if (iss < 0) iss = 0;
    size_t b = (size_t)(iss * 1000.0 / (double)lat_bin_ms); if (b >= lb_nbins) b = lb_nbins - 1;
    const int sh = (shard < 0 || shard >= N) ? 0 : shard;
    const int cls = (key != kLbNoKey && key >= lb_lo && key < lb_hi) ? 1 : 0;
    int k = lat_us ? (int)(std::log2((double)lat_us) * 16.0) : 0; if (k < 0) k = 0; if (k >= kLbB) k = kLbB - 1;
    lb_cnt[((((size_t)b * 3 + op) * N + sh) * 2 + cls) * kLbB + k].fetch_add(1, std::memory_order_relaxed);
  };
  // [src-phase 2026-09-22] per-SHARD GET/SCAN latency histograms split into P1 (before) / P2 (DURING the
  // migration — previously dropped: ph==0 was recorded nowhere) / P3 (after). The migration SOURCE's
  // P1-vs-P2 CDF is the block-cache-pollution readout (a live key-iteration migration reads the victim
  // through the source's block cache). Phase boundaries: --phase_windows=a:b (run-relative seconds,
  // P2=[a,b)) when given — needed so a G0 (no migration => everything is P1) run bins like the G1 run —
  // else mig_at_s / mig_end_s exactly as the P1/P3 region histograms. SCAN is attributed to the shard
  // that served its START key (fan-out across a boundary is rare at scan_len << group width).
  std::vector<std::vector<std::array<Histogram, 3>>> get_sph(get_threads, std::vector<std::array<Histogram, 3>>(N)),
      scan_sph(scan_threads, std::vector<std::array<Histogram, 3>>(N)),
      // [put-phase 2026-09-24] the same split for PUT (per shard the PUT was acked by), so the
      // migration figures can draw a PUT tail-latency CDF before / during / after the copy window
      // (put_cdf_s<N>_P{1,2,3}.csv); previously only P1/P3 p50/p99 per region existed for PUT.
      put_sph(put_threads, std::vector<std::array<Histogram, 3>>(N));
  std::vector<std::array<Histogram, 3>> get_mw(get_threads), scan_mw(scan_threads), put_mw(put_threads);  // [mig tail windows]
  double pw_a = -1, pw_b = -1;
  { std::string pw = f.Str("phase_windows", ""); auto c = pw.find(':');
    if (c != std::string::npos) { pw_a = std::stod(pw.substr(0, c)); pw_b = std::stod(pw.substr(c + 1)); } }
  auto phase3 = [&](double el) -> int {   // 0/1/2 = P1/P2/P3
    if (pw_a >= 0) return el < pw_a ? 0 : (el < pw_b ? 1 : 2);
    if (!migrate_enable || el < mig_at_s) return 0;
    double me = mig_end_s.load(std::memory_order_relaxed);
    return (me >= 0 && el > me) ? 2 : 1;
  };

  auto start = steady_clock::now();
  auto deadline = start + duration_cast<steady_clock::duration>(duration<double>(run_seconds));
  // [trace-replay 2026-10-17] one line saying where each stream's cursor is: printed every
  // --trace_status_s seconds of RUN (default 60; the mock e2e shortens it) by a light timer thread,
  // and once right after run_migration's sleep returns, so the local session can check the pools
  // stay in step and record the trace position at the trigger. No-op unless --workload=trace.
  const uint64_t trace_status_s = std::max<uint64_t>(1, f.U64("trace_status_s", 60));
  // [trace-order 2026-10-20] ordered-mode shared state (declared before trace_status_line so the
  // status line can report it): per-worker bounded queues of op indices, the dispatcher's position,
  // per-worker issued counts, queue-full stalls and the expected-miss probe outcomes.
  const int ord_n = trace_order ? trace_workers : 0;
  std::vector<std::unique_ptr<OrdQueue>> ordq;
  for (int w = 0; w < ord_n; w++) ordq.emplace_back(new OrdQueue((size_t)trace_queue));
  std::atomic<uint64_t> ord_dispatched{0}, ord_stalls{0}, ord_dropped{0}, ord_dead{0}, ord_pass_logged{0};
  std::vector<std::atomic<uint64_t>> ord_issued(ord_n), ord_last_gi(ord_n);  // per worker: ops issued, last issued index + 1
  for (auto& v : ord_issued) v.store(0);
  for (auto& v : ord_last_gi) v.store(0);
  std::vector<uint64_t> ord_probe_miss(ord_n, 0), ord_probe_hit(ord_n, 0);
  std::vector<uint64_t> ord_race_empty(ord_n, 0);   // [race empties 2026-10-21] see OrdUnacked
  std::unique_ptr<OrdUnacked> ord_unacked(trace_order ? new OrdUnacked() : nullptr);
  // request-level latency: all ops of one (stream, pos) group, from the group's first scheduled send
  // to its last completion (the natural unit of the KV-cache trace: one prefix match + insert)
  std::vector<Histogram> req_h(ord_n);
  std::vector<std::array<Histogram, 3>> req_ph(ord_n);
  std::vector<uint64_t> req_cnt(ord_n, 0);
  auto trace_status_line = [&]() {
    if (!trace_data) return;
    if (trace_order) {  // [trace-order 2026-10-20] issue frontier (slowest live worker) + dispatcher lead
      const uint64_t n = trace_data->NOrdered(), d = ord_dispatched.load(std::memory_order_relaxed);
      uint64_t issued = 0, frontier = UINT64_MAX;
      for (int w = 0; w < ord_n; w++) {
        const uint64_t c = ord_issued[w].load(std::memory_order_relaxed);
        issued += c;
        if (c) frontier = std::min(frontier, ord_last_gi[w].load(std::memory_order_relaxed));
      }
      if (frontier == UINT64_MAX) frontier = 0;
      fprintf(stderr,
              "[trace] t=%.0f ops=%llu/%llu pass=%llu pos=%u (issued=%llu dispatched=%llu lead=%llu queue_stalls=%llu dropped=%llu)\n",
              duration_cast<duration<double>>(steady_clock::now() - start).count(), (unsigned long long)(frontier % n),
              (unsigned long long)n, (unsigned long long)(frontier / n + 1), trace_data->OrderedAt(frontier % n).pos,
              (unsigned long long)issued, (unsigned long long)d, (unsigned long long)(d - issued),
              (unsigned long long)ord_stalls.load(std::memory_order_relaxed),
              (unsigned long long)ord_dropped.load(std::memory_order_relaxed));
      return;
    }
    const auto p = trace_data->Stat(TraceData::kPutS), g = trace_data->Stat(TraceData::kGetS),
               s = trace_data->Stat(TraceData::kScanS);
    const double el = duration_cast<duration<double>>(steady_clock::now() - start).count();
    fprintf(stderr,
            "[trace] t=%.0f put=%llu/%llu pass=%llu pos=%u | get=%llu/%llu pass=%llu pos=%u | "
            "scan=%llu/%llu pass=%llu pos=%u\n",
            el, (unsigned long long)p.idx, (unsigned long long)p.n, (unsigned long long)p.pass, p.pos,
            (unsigned long long)g.idx, (unsigned long long)g.n, (unsigned long long)g.pass, g.pos,
            (unsigned long long)s.idx, (unsigned long long)s.n, (unsigned long long)s.pass, s.pos);
  };
  const std::string run_anchor = f.Str("run_anchor_csv", "");
  if (!run_anchor.empty()) {
    const int64_t wall_start = SstWallUs();
    SstPhaseAnchor(run_anchor, "run", "start", wall_start, 0);
    SstPhaseAnchor(run_anchor, "run", "planned_deadline",
                   wall_start + (int64_t)(run_seconds * 1000000),
                   (int64_t)(run_seconds * 1000000));
  }

  // [pipeline 2026-08-09] Per-thread in-flight window for PUT, so offered write concurrency can be
  // raised WITHOUT raising the thread count. With one op in flight per thread, throughput is pinned
  // at threads/latency and every op pays a block+wake; the servers then sit far below saturation,
  // where per-op latency actually FALLS as load rises (measured: node54 191k->205k put/s took mean
  // latency 150.0->139.8us). In that regime splitting writes across two shards makes both idler and
  // therefore slower per op, so resharding cannot win no matter how correct it is. Pipelining
  // amortizes one block+wake over put_pipeline ops instead of paying it per op, which is why it
  // beats simply adding threads (the LOAD phase already does this and reaches 720k keys/s).
  // put_pipeline=1 reproduces the previous synchronous behavior.
  const int PIPE = std::max<int>(1, (int)f.U64("put_pipeline", 1));
  // [put pools 2026-11-01] --put_pool_per_shard=1 (default 0 = byte-identical): split the PUT_T workers into one pool
  // per shard (worker tid serves shard tid % N only). Each pool draws the WHOLE write stream at the full offered PUT
  // rate (pacing interval = pool size / rate) and sends only the records whose owner is its shard, so a write stop on
  // one shard parks only that shard's pool. With the shared pool every worker eventually held one PUT at the stopped
  // shard and the other shard's offered writes collapsed with it (IBM072 ixp32/ixp64: source PUT 456 -> 13/s while the
  // destination was stopped; the GET pool was unaffected). Trace replay gets one PUT cursor per pool
  // (TraceData::DrawPut); synthetic workloads already draw an independent stream per worker. A record drawn by both
  // pools around an ownership flip can be sent twice or missed once (the pools pace in lockstep, so a few records at
  // most); the FORBIDDEN window around the flip brackets the common case.
  const int put_pool_per_shard = (int)f.U64("put_pool_per_shard", 0);
  if (put_pool_per_shard) {
    if (trace_order) { std::cerr << "[put-pools] --put_pool_per_shard needs the pool replay (not --trace_order=1)\n"; return 1; }
    if (put_threads < N) { std::cerr << "[put-pools] --put_threads=" << put_threads << " < shards " << N << "\n"; return 1; }
    if (trace_data) trace_data->EnablePutPools(N);
    fprintf(stderr, "[put-pools] per-shard PUT pools: %d shards, %d workers each (+%d), pacing %s; a stopped shard blocks only its own pool\n",
            N, put_threads / N, put_threads % N, target_put_rate ? "per pool at the full PUT rate" : "closed-loop");
  }
  auto put_worker = [&](int tid) {
    Rng rng(seed + tid);
    auto wl = make_workload();
    // [put pools] this worker's shard (-1 = shared pool) and the size of its pool (sets the pacing interval below)
    const int my_shard = put_pool_per_shard ? (tid % N) : -1;
    const int pool_threads = put_pool_per_shard ? (put_threads / N + ((tid % N) < (put_threads % N) ? 1 : 0)) : put_threads;
    if (my_shard >= 0 && trace_data) wl = std::make_unique<TraceWorkload>(trace_data, my_shard);
    std::vector<int> fd(N);
    for (int s = 0; s < N; s++) {
      fd[s] = Connect(shards[s]->host, shards[s]->port);
      if (fd[s] < 0) put_failure("connect", s, -1);
    }
    // [3-pool] --value_size=0 => honor the workload's PER-OP value_size (mixgraph's generalized-
    // Pareto draw; ycsb's fixed param). Any nonzero --value_size keeps the old fixed-size behavior
    // (every existing preset passes VS explicitly, so the default path is unchanged).
    const bool per_op_vs = (value_override == 0);
    uint32_t vs = value_override ? value_override : 8;
    std::string val(vs, 'x'); char hdr[16];
    double iv = target_put_rate ? (double)pool_threads / (double)target_put_rate : 0.0;  // [open-loop] sec/op (this thread; [put pools] pool size / rate)
    uint64_t op_i = 0;
    // One entry per sent-but-unacked PUT. Acks are 1 byte and arrive in send order PER SOCKET, so a
    // FIFO per shard pairs each ack with its request; latency is measured from that request's own
    // send time, i.e. the response time at this queue depth.
    struct Pend { steady_clock::time_point t0; int rg; bool copying; uint32_t vs;
                  steady_clock::time_point ts; uint64_t cli_us, sleep_us;   // [put_rtt] send time + gap split
                  int8_t ep = -1;   // [live arm barrier] the epoch slot this PUT holds until its ack
                  uint64_t key = ~0ull;   // [lat-bins key class 2026-10-30] -> cls 1 when the key is in LAT_BIN_RANGE
                  uint64_t ctr = 0; };    // [ft] the value's counter (0 = untagged)
    std::vector<std::deque<Pend>> pend(N);
    std::deque<std::pair<uint64_t, uint64_t>> ft_retry;        // [ft] (key, ctr) answered 'moved': re-send to the current owner
    std::unordered_map<uint64_t, uint64_t> ft_acked;            // [ft] key -> last acknowledged counter
    uint64_t ft_ctr = 0;
    int inflight = 0;
    steady_clock::time_point last_ack = start;  // [put_rtt] end of the previous op (first op: run start)
    uint64_t sleep_acc_us = 0;                  // [put_rtt] pacing sleep since last_ack
    // [driver cost 2026-08-31] Acks are ONE byte and arrive in send order per socket, so a single
    // read() can reap every ack that has already landed instead of one syscall per ack. The load
    // generator was the wall in the small-hot cells (node71 at 94-95% CPU while the servers idled
    // at 25-30%), and at ~3 syscalls per op that CPU is mostly kernel entry/exit, not work. Reaping
    // in bulk turns the ack cost into ~1/K syscalls per op. Semantics are unchanged: same FIFO
    // pairing, same per-request t0, and the first read still blocks so the window still throttles.
    std::vector<uint8_t> ackbuf(256);
    // [driver cost 2026-08-31] Send-side batching. The window already lets PIPE ops be outstanding,
    // so the ops between two blocking reaps can leave in ONE writev per shard instead of one per op.
    // Open-loop semantics are preserved by flushing before anything that waits: before sleeping to a
    // future scheduled time (healthy regime => flush every op, byte-identical to before), before any
    // blocking ack read, and before the cutover/quiesce drains (an unsent op still counts as
    // in-flight, so leaving one buffered while waiting for its ack would deadlock).
    // fixed-size header slabs (never reallocated, so queued iovec pointers stay valid); a shard can
    // hold at most PIPE headers because the window check flushes and reaps at PIPE.
    const size_t SND_CAP = (size_t)PIPE + 2;
    std::vector<std::vector<char>> sndhdr(N, std::vector<char>(13 * SND_CAP));
    std::vector<std::vector<struct iovec>> sndiov(N);
    std::vector<size_t> nq(N, 0);
    for (int s = 0; s < N; s++) sndiov[s].reserve(2 * SND_CAP);
    // [ft 2026-11-05] the shard's process died (kill -9 in the failure-tolerance cells): the PUTs it never acknowledged go back
    // to the front of the queue (same key, same counter -> the audit's 'last acknowledged' stays well defined) and the worker
    // reconnects as soon as the restarted process accepts. Smoke 1105_ftss_5: without this the restarted shard got no traffic.
    auto ft_revive = [&](int d) {
      if (!g_ft_client) return false;
      const size_t lost = pend[d].size();
      for (const Pend& q : pend[d]) { put_slot_give(q.ep); if (q.ctr) ft_retry.push_back({q.key, q.ctr}); }
      inflight -= (int)pend[d].size(); pend[d].clear(); sndiov[d].clear(); nq[d] = 0;
      if (fd[d] >= 0) close(fd[d]);
      const auto t0 = steady_clock::now();
      fd[d] = ConnectUntil(shards[d]->host, shards[d]->port, deadline);
      fprintf(stderr, "[ft] put worker %d: shard %d connection lost; %s after %.1f s (re-queued %zu unacknowledged)\n", tid, d,
              fd[d] >= 0 ? "reconnected" : "gave up (run over)", duration_cast<duration<double>>(steady_clock::now() - t0).count(), lost);
      return fd[d] >= 0;
    };
    auto flush_shard = [&](int s) {
      if (sndiov[s].empty()) return;
      if (!WritevN(fd[s], sndiov[s].data(), (int)sndiov[s].size())) {
        if (g_ft_client) { ft_revive(s); return; }
        put_failure("send", s, -1);
      }
      sndiov[s].clear(); nq[s] = 0;
    };
    auto flush_all = [&]() { for (int s = 0; s < N; s++) flush_shard(s); };
    auto complete_pend = [&](int d, uint8_t st) {   // account ONE already-acked request (no I/O)
      Pend p = pend[d].front(); pend[d].pop_front(); inflight--;
      if (g_ft_client && st == OP_PUT_MOVED) { g_ft_moved.fetch_add(1); ft_retry.push_back({p.key, p.ctr}); }   // [ft] re-route
      else if (st != 0) put_fail[tid]++;   // [put status 2026-10-16]
      else if (g_ft_client && p.ctr) ft_acked[p.key] = p.ctr;   // [ft] the audit's expectation
      // Release the cutover barrier only once the write is ACKED, not when it was sent -- otherwise
      // the coordinator could drain and flip while this write is still in flight at the source.
      if (p.copying) mig_inflight.fetch_sub(1, std::memory_order_seq_cst);
      put_slot_give(p.ep);   // [live arm barrier] acknowledged = applied at the server
      uint64_t lat = duration_cast<microseconds>(steady_clock::now() - p.t0).count();
      put_h[tid].Record(lat); put_rh[tid][p.rg].Record(lat); reg_put[tid][p.rg]++; put_cnt[tid]++;
      if (put_rtt) {  // [put_rtt] bucket by ack time, like the latency series
        auto now = steady_clock::now();
        size_t tb = (size_t)(duration_cast<milliseconds>(now - start).count() / (long)TS_MS);
        if (tb < put_rtt_ts[tid].size()) {
          RttB& b = put_rtt_ts[tid][tb];
          b.n++; b.rtt += duration_cast<microseconds>(now - p.ts).count(); b.cli += p.cli_us; b.sleep += p.sleep_us;
        }
        last_ack = now;
      }
      { size_t tb = (size_t)(duration_cast<milliseconds>(steady_clock::now() - start).count() / (long)TS_MS);
        if (tb < put_ts[tid].size()) { put_ts[tid][tb].first += lat; put_ts[tid][tb].second++; } }  // [measure ④]
      { double el = duration_cast<duration<double>>(steady_clock::now() - start).count(), me = mig_end_s.load();
        int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));  // [measure a] P1/P3
        if (ph == 1) put_rh1[tid][p.rg].Record(lat); else if (ph == 3) put_rh3[tid][p.rg].Record(lat);
        put_sph[tid][(d < 0 || d >= N) ? 0 : d][phase3(el)].Record(lat);  // [put-phase] P1/P2/P3 per shard
        { int mw = mig_win(el, lat); if (mw >= 0) put_mw[tid][mw].Record(lat); }  // [mig tail windows]
        lat_bin(1, d, p.key, el, lat); }  // [lat-bins] key class (was kLbNoKey: the pool PUTs never marked the moved range)
      shards[d]->put_ops.fetch_add(1, std::memory_order_relaxed);
      shards[d]->put_bytes.fetch_add(p.vs, std::memory_order_relaxed);
    };
    // One blocking read that reaps EVERY ack already queued on this socket (>=1). Returns the
    // number completed; 0 only on a dead socket (same failure mode as the old ReadN).
    auto complete_one = [&](int d) -> int {
      flush_all();   // never block on an ack for a request still sitting in a send buffer
      if (d < 0 || pend[d].empty()) return 0;
      size_t want = std::min(pend[d].size(), ackbuf.size());
      ssize_t r;
      do { r = ::read(fd[d], ackbuf.data(), want); } while (r < 0 && errno == EINTR);
      if (r <= 0) {  // dead socket: drop this shard's window so the caller cannot spin forever
        if (g_ft_client) { ft_revive(d); return 0; }   // [ft] re-queued + reconnected (blocks until the shard is back)
        put_failure("receive", d, (int)r);
        for (const Pend& q : pend[d]) put_slot_give(q.ep);   // [live arm barrier] abandoned: never block the arm
        inflight -= (int)pend[d].size(); pend[d].clear(); return 0;
      }
      for (ssize_t i = 0; i < r; i++) {
        if (strict_put_errors && ackbuf[i] != 0 && !(g_ft_client && ackbuf[i] == OP_PUT_MOVED)) put_failure("db_put", d, ackbuf[i]);  // [fillrandom] opt-in, off by default
        complete_pend(d, ackbuf[i]);
      }
      return (int)r;
    };
    // Reclaim from the deepest queue: it is guaranteed non-empty (so the read cannot hang on an idle
    // socket) and it is the one most likely to already have acks waiting. It also self-throttles a
    // slow shard instead of letting its backlog grow unbounded.
    auto deepest = [&]() { int b = -1; size_t n = 0;
      for (int s = 0; s < N; s++) if (pend[s].size() > n) { n = pend[s].size(); b = s; } return b; };
    bool q_reported = false;  // [stopgo] this thread already served a pipeline-quiesce request
    while (steady_clock::now() < deadline) {
      // [stopgo §26] pipeline quiesce (baselines only; coordinator sets req with BOTH servers still
      // live): reclaim our own outstanding acks so every pre-arm write is acked (= applied at src)
      // before src pauses. Skip a relink-paused dst's pends — its acks only arrive at resume
      // (post-arm redirects, safe by construction). Live: stopgo=false short-circuits to zero cost.
      if (stopgo && !q_reported && stopgo_quiesce_req.load(std::memory_order_acquire)) {
        auto mq = router.MigGet();
        int skip = (mq && mq->state == MIG_RELINK_WINDOW) ? mq->dst : -1;
        for (int s2 = 0; s2 < N; s2++)
          while (s2 != skip && !pend[s2].empty()) { if (complete_one(s2) == 0) break; }
        stopgo_quiesce_done.fetch_add(1, std::memory_order_acq_rel);
        q_reported = true;
      }
      Op op; uint64_t use_ctr = 0;
      if (g_ft_client && !ft_retry.empty()) {   // [ft] a moved PUT first: same key, same counter, the owner the router knows now
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        op = Op{}; op.type = OpType::kPut; op.key = ft_retry.front().first; use_ctr = ft_retry.front().second; ft_retry.pop_front();
        op.value_size = vs; op.region = 0;
      } else {
        op = wl->NextPut(&rng);
        if (g_ft_client && put_threads > 1)   // [ft] key affinity: one writer per key, so 'last acknowledged' is well defined
          while (op.key % (uint64_t)put_threads != (uint64_t)tid) op = wl->NextPut(&rng);
      }
      if (per_op_vs) { vs = op.value_size ? op.value_size : 8; val.assign(vs, 'x'); }  // [3-pool] Pareto values
      if (g_ft_client) {   // [ft] tag the value: 'ft <key> <ctr> <epoch_ms> ' then padding
        if (!use_ctr) use_ctr = ++ft_ctr;
        if (vs < 48) { vs = 48; val.assign(vs, 'x'); }
        char tag[64];
        const int tl = snprintf(tag, sizeof tag, "ft %llu %llu %lld ", (unsigned long long)op.key, (unsigned long long)use_ctr,
                                (long long)duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
        memcpy(&val[0], tag, (size_t)std::min<int>(tl, (int)vs));
      }
      // [open-loop] pace to the scheduled send time; t0 (below) is `sched` so queueing delay is counted
      // (no coordinated omission). iv==0 => closed-loop (current default, no pacing).
      // [stopgo #7] + sched_shift_us: 0 in live mode; after a stop-and-go resume it equals the stop
      // window, re-anchoring the schedule so the missed slots are skipped (no burst replay).
      steady_clock::time_point sched = iv > 0
          ? start + microseconds(sched_shift_us.load(std::memory_order_relaxed))
                  + duration_cast<steady_clock::duration>(duration<double>((double)(op_i++) * iv))
          : steady_clock::time_point{};
      // about to idle => nothing may sit unsent (this is what keeps the paced regime byte-identical
      // to the pre-batching client; under overload sched is in the past and this never fires)
      if (iv > 0 && sched > steady_clock::now()) {
        flush_all();
        if (put_rtt) {  // [put_rtt] pacing sleep is not driver work: keep it out of `cli`
          auto sb = steady_clock::now(); std::this_thread::sleep_until(sched);
          sleep_acc_us += duration_cast<microseconds>(steady_clock::now() - sb).count();
        } else std::this_thread::sleep_until(sched);
      }
      int rg = (op.region >= 0 && op.region < num_regions) ? op.region : 0;
      // migration-aware routing (kvrocks) + cutover barrier (no lost-update at flip).
      //   COPYING→src(+buffer & in-flight counter), FORBIDDEN→spin until MOVED, MOVED→dst.
      //   The in-flight counter lets the coordinator wait for all COPYING-era g-writes to finish
      //   before the final drain, so none is buffered/written-to-src after the drain+flip.
      const int8_t put_ep = put_slot_take();   // [live arm barrier] BEFORE the routing decision
      PutTarget pt;
      bool other_pool = false;   // [put pools] the record belongs to another shard's pool
      for (;;) {
        pt = router.OwnerForPut(op.key);
        // [deadlock fix 2026-08-12] Reclaim OUR OWN outstanding acks before parking on FORBIDDEN.
        // mig_inflight is decremented only in complete_one(), which this loop never reaches; the
        // coordinator's cutover barrier spins until mig_inflight==0. So a thread that parked here
        // still holding an unacked COPYING g-write made the barrier wait for an ack nobody would
        // ever reclaim -> every put thread then drew a g-key, parked too, and the whole run
        // deadlocked at the cutover (observed: 32/32 put threads in this 200us sleep, mig thread
        // in the barrier, 8+ min past the deadline). Draining first is also the semantically
        // correct order: the barrier's contract is "no COPYING-era g-write is still in flight",
        // and this is the thread that knows.
        if (pt.frozen) {
          while (inflight > 0) { if (complete_one(deepest()) == 0) break; }
          std::this_thread::sleep_for(std::chrono::microseconds(200));
          continue;
        }
        if (my_shard >= 0 && pt.shard != my_shard) { other_pool = true; break; }   // [put pools] the owner's pool sends it
        if (pt.in_copying) {
          mig_inflight.fetch_add(1, std::memory_order_seq_cst);    // register BEFORE re-check
          if (!router.OwnerForPut(op.key).in_copying) {            // state advanced → re-route
            mig_inflight.fetch_sub(1, std::memory_order_seq_cst); continue;
          }
          migbuf.Put(op.key, val);                                 // catch-up capture (D5)
        }
        break;
      }
      if (other_pool) { put_slot_give(put_ep); continue; }   // [put pools] schedule slot consumed (thinning), nothing sent
      int s = pt.shard;
      hdr[0] = OP_PUT; memcpy(hdr + 1, &op.key, 8); memcpy(hdr + 9, &vs, 4);
      auto t0 = (iv > 0) ? sched : steady_clock::now();  // [open-loop] latency from scheduled send
      // [driver cost] queue one gathered (header, value) pair; it leaves with the shard's next
      // flush -- immediately in the paced/healthy regime, coalesced with the rest of the window
      // under overload. The value buffer is thread-local and constant, so every iovec can point at
      // it; only the 13B header differs per op and gets its own stable slot.
      if (nq[s] >= SND_CAP) flush_shard(s);                    // slab full (cannot happen at PIPE)
      char* hslot = sndhdr[s].data() + 13 * nq[s]++;
      memcpy(hslot, hdr, 13);
      sndiov[s].push_back({hslot, 13});
      if (vs) sndiov[s].push_back({(void*)val.data(), vs});
      Pend pe{t0, rg, pt.in_copying, vs, {}, 0, 0};
      pe.ep = put_ep;
      pe.key = op.key;   // [lat-bins key class]
      pe.ctr = use_ctr;   // [ft]
      if (put_rtt) {  // [put_rtt] send stamp + the gap since the previous ack, pacing sleep split out
        pe.ts = steady_clock::now();
        uint64_t gap = duration_cast<microseconds>(pe.ts - last_ack).count();
        pe.sleep_us = std::min(gap, sleep_acc_us); pe.cli_us = gap - pe.sleep_us; sleep_acc_us = 0;
      }
      pend[s].push_back(pe); inflight++;
      while (inflight >= PIPE) { if (complete_one(deepest()) == 0) break; }  // hold PIPE outstanding
    }
    while (inflight > 0) { if (complete_one(deepest()) == 0) break; }  // drain before reporting
    if (g_ft_client && !g_ft_ack_dump.empty()) {   // [ft] key -> last acknowledged counter (the audit reads these)
      FILE* df = fopen((g_ft_ack_dump + ".t" + std::to_string(tid)).c_str(), "w");
      if (df) { for (const auto& kv : ft_acked) fprintf(df, "%llu %llu\n", (unsigned long long)kv.first, (unsigned long long)kv.second); fclose(df); }
      fprintf(stderr, "[ft] put worker %d: acked keys=%zu moved_retries_left=%zu\n", tid, ft_acked.size(), ft_retry.size());
    }
    for (int s = 0; s < N; s++) close(fd[s]);
  };

  const int SPIPE = std::max<int>(1, (int)f.U64("scan_pipeline", 1));  // in-flight scans per thread
  // [trace-replay 2026-10-17] --scan_split=S (keys per sub-scan, default 0 = off = byte-identical):
  // a scan covering more than S keys is issued as consecutive SYNCHRONOUS sub-scans [lo,lo+S),
  // [lo+S,lo+2S), ... (SplitRange, workload/trace.h), each with its own router.ScanTargets (so
  // migration routing and the relink double-read merge work unchanged) and limit = its own length;
  // the op is accounted ONCE (original scheduled t0, summed bytes, fan-out = the largest target
  // count of any sub-range). Why: the server answers a scan with ONE u32-length message built whole
  // in memory -- an IBM053 scan is up to 4,861 x 1 MiB chunks, which overflows the u32 and would be
  // held whole by server and client; splitting bounds it client-side, the server stays unchanged.
  // Generic (any workload), not trace-gated.
  const uint64_t scan_split = f.U64("scan_split", 0);
  auto scan_worker = [&](int tid) {
    Rng rng(seed + 1000000 + tid);
    auto wl = make_workload();
    std::vector<int> fd(N), retry_fd(N, -1);
    for (int s = 0; s < N; s++) fd[s] = Connect(shards[s]->host, shards[s]->port);
    std::string sbuf; char hdr[32];
    // [shard-affinity 2026-08-25] Which shard THIS thread is allowed to talk to (-1 = any, the
    // original behaviour). A read thread sends one request and then blocks until the reply comes
    // back, so with "any" a thread that drew a key belonging to a saturated shard sits in that
    // shard's queue and, while it waits, cannot issue to the other shard either. Measured in
    // 0824_cpu: the busy shard ran at 101% of its cores while its partner idled at 84%, purely
    // because the shared thread pool starved it. Pinning each thread to one shard decouples them.
    // Keys are then drawn by rejection until one belongs to this thread's shard, which preserves
    // the per-shard key distribution (and hence cache behaviour) exactly; only the ratio of offered
    // load between shards changes, from the natural split to threads-per-shard. That is the right
    // trade for a CEILING measurement: we want each node driven to its own limit and the limits
    // summed, not a fixed offer ratio that leaves one node short.
    const int my_shard = shard_affinity ? (tid % N) : -1;
    double iv_s = target_scan_rate ? (double)scan_threads / (double)target_scan_rate : 0.0;  // [open-loop] sec/op
    uint64_t op_i = 0;
    // [scan_pipeline 2026-09-01] Same fix as PUT and GET, applied to the last synchronous pool. At
    // one scan in flight per thread the pool's ceiling is threads/latency and nothing else: 16
    // threads at ~53ms per scan capped it at ~300 scans/s no matter what rate was offered (2% of a
    // 20k/s target), so the served op mix had almost no scans in it. scan_pipeline=N holds N scans
    // outstanding per thread. Two things make it more work than GET: a scan can FAN OUT to two
    // shards (a range crosses a boundary), so an op completes only when every sub-request is back;
    // and the relink double-read window has to merge src+dst payloads by key, which needs the whole
    // op in hand -- the window drains the pipeline and falls back to the synchronous path.
    // scan_pipeline=1 (default) reproduces the old behavior exactly.
    struct SubS { uint64_t op; bool merge; uint64_t lo, hi; };  // one queued sub-request on a socket
    struct OpS { steady_clock::time_point t0; int rg; int left; uint64_t bytes; size_t fanout; int shard;
                 uint64_t lo, hi; uint32_t lim; };  // shard = start key's server; lo/hi/lim kept for the redirect of an empty op
    std::vector<std::deque<SubS>> spend(N);
    std::unordered_map<uint64_t, OpS> slive;
    std::vector<std::vector<char>> srbuf(N), sqhdr(N);
    std::vector<std::vector<struct iovec>> sqiov(N);
    std::vector<size_t> srb(N, 0), sre(N, 0), snq(N, 0);
    uint64_t s_next_id = 0; int s_ops_inflight = 0;
    if (SPIPE > 1)
      for (int s = 0; s < N; s++) { srbuf[s].resize(1 << 16); sqhdr[s].resize(21 * (size_t)(2 * SPIPE + 4)); sqiov[s].reserve(2 * SPIPE + 4); }
    auto sflush = [&](int s) {
      if (sqiov[s].empty()) return true;
      bool ok = WritevN(fd[s], sqiov[s].data(), (int)sqiov[s].size());
      sqiov[s].clear(); snq[s] = 0;
      return ok;
    };
    auto sflush_all = [&]() { for (int s = 0; s < N; s++) if (!sflush(s)) return false; return true; };
    auto sfill = [&](int d, size_t need) {
      if (sre[d] - srb[d] >= need) return true;
      if (srb[d]) { memmove(srbuf[d].data(), srbuf[d].data() + srb[d], sre[d] - srb[d]); sre[d] -= srb[d]; srb[d] = 0; }
      while (sre[d] - srb[d] < need) {
        if (sre[d] == srbuf[d].size()) srbuf[d].resize(srbuf[d].size() * 2);
        ssize_t r;
        do { r = ::read(fd[d], srbuf[d].data() + sre[d], srbuf[d].size() - sre[d]); } while (r < 0 && errno == EINTR);
        if (r <= 0) return false;
        sre[d] += (size_t)r;
      }
      return true;
    };
    auto sdeepest = [&]() { int b = -1; size_t n = 0;
      for (int s = 0; s < N; s++) if (spend[s].size() > n) { n = spend[s].size(); b = s; } return b; };
    auto ft_srevive_all = [&]() {   // [ft 2026-11-05] a shard died: drop the in-flight scans, reconnect every shard, go on
      if (!g_ft_client) return false;
      const auto t0 = steady_clock::now();
      for (int s2 = 0; s2 < N; s2++) {
        if (fd[s2] >= 0) close(fd[s2]);
        fd[s2] = ConnectUntil(shards[s2]->host, shards[s2]->port, deadline);
        spend[s2].clear(); sqiov[s2].clear(); snq[s2] = 0; srb[s2] = 0; sre[s2] = 0;
      }
      s_ops_inflight = 0; slive.clear();
      fprintf(stderr, "[ft] scan worker %d: connection lost; reconnected after %.1f s\n", tid, duration_cast<duration<double>>(steady_clock::now() - t0).count());
      for (int s2 = 0; s2 < N; s2++) if (fd[s2] < 0) return false;
      return true;
    };
    // one completed scan op: identical accounting for the synchronous and the pipelined path
    auto account_scan = [&](steady_clock::time_point t0, int rg, uint64_t bytes, size_t fanout, int sh,
                            uint64_t elo = 0, uint64_t ehi = 0) {
      if (bytes == 0) {  // [empty-response] not a completed scan
        scan_empty[tid]++;
        // [empty-scan trace 2026-10-24] error path only (a scan that returned no rows): the first 64 per process are printed
        // with their time and key range so an empty can be placed against the migration; a clean run prints nothing.
        static std::atomic<int> empty_logged{0};
        if (empty_logged.fetch_add(1, std::memory_order_relaxed) < 64)
          fprintf(stderr, "[empty-scan] t=%.3f lo=%llu hi=%llu shard=%d fanout=%zu rg=%d tid=%d mig_end_s=%.3f\n",
                  duration_cast<duration<double>>(steady_clock::now() - start).count(), (unsigned long long)elo,
                  (unsigned long long)ehi, sh, fanout, rg, (int)tid, mig_end_s.load());
        return;
      }
      uint64_t lat = duration_cast<microseconds>(steady_clock::now() - t0).count();
      scan_h[tid].Record(lat); scan_rh[tid][rg].Record(lat); reg_scan[tid][rg]++;
      { size_t tb = (size_t)(duration_cast<milliseconds>(steady_clock::now() - start).count() / (long)TS_MS);
        if (tb < scan_ts[tid].size()) { scan_ts[tid][tb].first += lat; scan_ts[tid][tb].second++; } }  // [measure ④]
      { double el = duration_cast<duration<double>>(steady_clock::now() - start).count(), me = mig_end_s.load();
        int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));  // [measure a] P1/P3
        if (ph == 1) scan_rh1[tid][rg].Record(lat); else if (ph == 3) scan_rh3[tid][rg].Record(lat);
        scan_sph[tid][(sh < 0 || sh >= N) ? 0 : sh][phase3(el)].Record(lat);  // [src-phase]
        { int mw = mig_win(el, lat); if (mw >= 0) scan_mw[tid][mw].Record(lat); }  // [mig tail windows]
        lat_bin(2, sh, ehi > elo ? elo : kLbNoKey, el, lat); }  // [lat-bins]
      scan_cnt[tid]++; scan_bytes_t[tid] += bytes; fanout_sum[tid] += fanout;
    };
    // [scan redirect 2026-10-30] a SCAN that came back with 0 rows from a shard that no longer owns [lo,hi) -- it was in flight
    // across the flip (copies: the source's SETOWN(0); relink: the window) -- is re-issued ONCE at the range's current owner on
    // the thread's retry socket (never on a pipelined one). Only single-target ranges; a genuine empty at the stable owner is left
    // alone (and still counted in scan_empty by account_scan). The twin of RepairRelinkGetMiss's copy hop for GETs.
    auto scan_redirect = [&](uint64_t rlo, uint64_t rhi, uint32_t rlim, int asked, uint64_t* out_bytes, int* served) {
      if (!g_scan_redirect) return;
      auto cur = router.ScanTargets(rlo, rhi);
      if (cur.size() != 1 || cur[0].shard == asked) return;
      const int t = cur[0].shard;
      if (retry_fd[t] < 0) retry_fd[t] = Connect(shards[t]->host, shards[t]->port);
      if (retry_fd[t] < 0) return;
      scan_redir_attempts[tid]++;
      char h[21]; h[0] = (char)(OP_SCAN | OP_FLAG_DBL | OP_FLAG_HOP); memcpy(h + 1, &rlo, 8); memcpy(h + 9, &rhi, 8); memcpy(h + 17, &rlim, 4);   // [dbl-read]
      uint32_t plen = 0;
      if (!WriteN(retry_fd[t], h, 21) || !ReadN(retry_fd[t], &plen, 4)) { close(retry_fd[t]); retry_fd[t] = -1; return; }
      sbuf.resize(plen);
      if (plen && !ReadN(retry_fd[t], &sbuf[0], plen)) { close(retry_fd[t]); retry_fd[t] = -1; return; }
      shards[t]->scan_ops.fetch_add(1, std::memory_order_relaxed);
      shards[t]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
      NoteDbl("scan_redirect", rlo, rhi, asked, 0, t, (long)plen, plen ? t : -1);   // [dbl-read]
      if (plen) { scan_redir_recovered[tid]++; *out_bytes = plen; *served = t; }
    };
    // parse ONE sub-response off shard d; the op finishes when its last sub-request lands
    bool s_dead = false;
    auto sreap = [&](int d) {
      if (d < 0 || spend[d].empty()) return false;
      if (!sfill(d, 4)) return false;
      uint32_t plen = 0; memcpy(&plen, srbuf[d].data() + srb[d], 4);
      if (!sfill(d, 4 + (size_t)plen)) return false;
      srb[d] += 4 + (size_t)plen;
      SubS sb = spend[d].front(); spend[d].pop_front();
      shards[d]->scan_ops.fetch_add(1, std::memory_order_relaxed);
      shards[d]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
      auto it = slive.find(sb.op);
      if (it != slive.end()) {
        it->second.bytes += plen;
        if (--it->second.left == 0) {
          uint64_t b = it->second.bytes; int sh = it->second.shard;
          if (b == 0 && it->second.fanout == 1) scan_redirect(it->second.lo, it->second.hi, it->second.lim, sh, &b, &sh);   // [scan redirect]
          account_scan(it->second.t0, it->second.rg, b, it->second.fanout, sh);
          slive.erase(it); s_ops_inflight--;
        }
      }
      return true;
    };
    for (;;) {   // [ft] outer loop: revive after a shard crash
    while (steady_clock::now() < deadline) {
      Op op = wl->NextScan(&rng);
      if (my_shard >= 0) {   // [shard-affinity] redraw until the key belongs to my shard
        for (int tries = 0; tries < 64 && router.OwnerForPut(op.key).shard != my_shard; tries++)
          op = wl->NextScan(&rng);
      }
      // [stopgo #7] + sched_shift_rd_us: re-anchor after a stop-and-go resume (see put_worker);
      // the read pools' shift stays 0 under scope=write (reads never stopped).
      steady_clock::time_point sched = iv_s > 0
          ? start + microseconds(sched_shift_rd_us.load(std::memory_order_relaxed))
                  + duration_cast<steady_clock::duration>(duration<double>((double)(op_i++) * iv_s))
          : steady_clock::time_point{};
      int rg = (op.region >= 0 && op.region < num_regions) ? op.region : 0;
      uint64_t lo = op.key, hi = std::min<uint64_t>(op.key + (op.scan_len ? op.scan_len : 1), key_space);
      // [stale-route 2026-10-24] the targets are computed right before the send, AFTER the open-loop sleep below:
      // computed here (before the sleep), a scan scheduled into a stop-and-go window slept through the flip and then
      // went to the old owner, which no longer serves the moved range -> an empty (or short) scan. Still one
      // ScanTargets() per op; without a migration the route never changes, so the targets are the same as before.
      std::vector<ScanTarget> targets;
      uint32_t lim = op.scan_len;
      // [trace-replay 2026-10-17] a split scan must not enter the pipelined SPIPE path: like the
      // merge window it needs the whole op in hand (sub-ranges one after another, one account). It
      // falls through, the in-flight pipelined scans drain, then it runs synchronously below.
      const bool split_op = scan_split != 0 && !read_is_get && hi - lo > scan_split;
      {  // ---- pipelined SCAN path (plain range scans only; GET-mode and the merge window fall through)
        auto mq = router.MigGet();
        bool win = mq && mq->state == MIG_RELINK_WINDOW && mq->is_range
                   && std::max(lo, mq->lo) < std::min(hi, mq->hi);
        if (SPIPE > 1 && !read_is_get && !win && !split_op) {
          if (iv_s > 0 && sched > steady_clock::now()) { sflush_all(); std::this_thread::sleep_until(sched); }
          targets = router.ScanTargets(lo, hi);  // migration-aware (carves MOVED g to dst); at send time
          auto t0p = (iv_s > 0) ? sched : steady_clock::now();
          uint64_t id = ++s_next_id;
          slive[id] = {t0p, rg, (int)targets.size(), 0, targets.size(), targets.empty() ? 0 : targets[0].shard, lo, hi, lim};
          bool ok = true;
          for (auto& t : targets) {
            if (snq[t.shard] + 1 >= sqhdr[t.shard].size() / 21 && !sflush(t.shard)) { ok = false; break; }
            char* h = sqhdr[t.shard].data() + 21 * snq[t.shard]++;
            h[0] = OP_SCAN; memcpy(h + 1, &t.lo, 8); memcpy(h + 9, &t.hi, 8); memcpy(h + 17, &lim, 4);
            sqiov[t.shard].push_back({h, 21});
            spend[t.shard].push_back({id, false, t.lo, t.hi});
          }
          if (!ok) break;
          s_ops_inflight++;
          while (s_ops_inflight >= SPIPE) {                 // window full: send, then reap
            if (!sflush_all() || !sreap(sdeepest())) { s_dead = true; break; }
          }
          if (s_dead) break;
          continue;
        }
        while (s_ops_inflight > 0) { if (!sflush_all() || !sreap(sdeepest())) { s_dead = true; break; } }
        if (s_dead) break;
      }
      if (iv_s > 0) std::this_thread::sleep_until(sched);
      // [trace-replay 2026-10-17] --scan_split: the sub-ranges go out ONE AFTER ANOTHER through this
      // synchronous path (never pipelined; the SPIPE window drained above). Each sub-range gets its
      // own ScanTargets (migration carve + relink double-read pairs recomputed per sub-range) and
      // limit = its own length; per-shard scan_ops/scan_bytes keep counting PER SUB-REQUEST, exactly
      // as the unsplit path counts per target below. The op is accounted ONCE: the ORIGINAL
      // scheduled t0, the bytes summed over all sub-responses, fan-out = the largest target count of
      // any sub-range, shard = the first sub-range's first target (the start key's server, as in
      // OpS). scan_split=0 (default): this block is never entered, the path below is byte-identical.
      if (split_op) {
        auto t0s = (iv_s > 0) ? sched : steady_clock::now();
        uint64_t bytes = 0; size_t fan = 0; int sh0 = -1; bool dbl_op = false;
        for (auto& pr : SplitRange(lo, hi, scan_split)) {
          const uint64_t slo = pr.first, shi = pr.second;
          auto st = router.ScanTargets(slo, shi);
          if (sh0 < 0 && !st.empty()) sh0 = st[0].shard;
          fan = std::max(fan, st.size());
          const uint32_t slim = (uint32_t)(shi - slo);
          auto m2 = router.MigGet();
          const bool d2 = m2 && m2->state == MIG_RELINK_WINDOW && m2->is_range
                          && std::max(slo, m2->lo) < std::min(shi, m2->hi);
          for (auto& t : st) {  // send all sub-requests of THIS sub-range (servers scan in parallel)
            hdr[0] = (char)(OP_SCAN | (d2 ? OP_FLAG_DBL : 0)); memcpy(hdr + 1, &t.lo, 8); memcpy(hdr + 9, &t.hi, 8); memcpy(hdr + 17, &slim, 4);   // [dbl-read]
            if (!WriteN(fd[t.shard], hdr, 21)) s_dead = true;
          }
          if (!d2) {
            for (auto& t : st) {
              uint32_t plen = 0; if (!ReadN(fd[t.shard], &plen, 4)) { plen = 0; s_dead = true; }
              sbuf.resize(plen); if (plen && !ReadN(fd[t.shard], &sbuf[0], plen)) { plen = 0; sbuf.clear(); s_dead = true; }
              bytes += plen;
              shards[t.shard]->scan_ops.fetch_add(1, std::memory_order_relaxed);
              shards[t.shard]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
            }
          } else {  // the sub-range's src+dst copies merged by user key, exactly like the unsplit path
            std::map<uint64_t, std::string> merged;
            uint64_t glo = std::max(slo, m2->lo), ghi = std::min(shi, m2->hi);
            long dbl_b_src = -1, dbl_b_dst = -1;   // [dbl-read] payload bytes each side returned for the group range
            for (auto& t : st) {
              uint32_t plen = 0; if (!ReadN(fd[t.shard], &plen, 4)) { plen = 0; s_dead = true; }
              sbuf.resize(plen); if (plen && !ReadN(fd[t.shard], &sbuf[0], plen)) { plen = 0; sbuf.clear(); s_dead = true; }
              shards[t.shard]->scan_ops.fetch_add(1, std::memory_order_relaxed);
              shards[t.shard]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
              if (!(t.lo == glo && t.hi == ghi)) { bytes += plen; continue; }  // remainders: count as-is
              if (t.shard == m2->src) dbl_b_src = plen; else if (t.shard == m2->dst) dbl_b_dst = plen;
              size_t off = 0;                                                  // parse {key(8B),vlen(4B),val}
              while (off + 12 <= plen) {
                uint64_t k; uint32_t vl;
                memcpy(&k, &sbuf[off], 8); memcpy(&vl, &sbuf[off + 8], 4); off += 12;
                if (off + vl > plen) break;
                merged[k].assign(&sbuf[off], vl); off += vl;
              }
            }
            for (auto& kv : merged) bytes += 8 + 4 + kv.second.size();
            NoteDbl("scan_dbl", glo, ghi, m2->src, dbl_b_src, m2->dst, dbl_b_dst, m2->dst);   // [dbl-read] dst's rows win the merge
            dbl_op = true;   // [scan double-read] this sub-range read a src AND a dst copy of the group range
            { size_t pairs = 0; for (auto& t : st) if (t.lo == glo && t.hi == ghi) pairs++; if (pairs > 1) scan_dbl_sub[tid] += pairs - 1; }
          }
        }
        if (dbl_op) scan_dbl_ops[tid]++;
        if (bytes == 0 && sh0 >= 0 && fan == 1) scan_redirect(lo, hi, lim, sh0, &bytes, &sh0);   // [scan redirect]
        account_scan(t0s, rg, bytes, fan, sh0 < 0 ? 0 : sh0);
        continue;
      }
      // [relink double-read] if this scan overlaps the relink-window group, ScanTargets emitted BOTH a
      // src and a dst copy of the group sub-range; merge them by user key (dst wins — its writes are newer).
      targets = router.ScanTargets(lo, hi);  // migration-aware (carves MOVED g to dst); at send time (after the sleep)
      auto mscan = router.MigGet();
      bool dbl = mscan && mscan->state == MIG_RELINK_WINDOW && mscan->is_range
                 && std::max(lo, mscan->lo) < std::min(hi, mscan->hi);
      auto t0 = (iv_s > 0) ? sched : steady_clock::now();  // [open-loop] latency from scheduled send
      // [YCSB-C] read_op=get turns this pool into single-key readers. A range query pays ~4 HDFS
      // reads just seeking through the levels no matter how few records it returns (measured 4.2
      // reads/scan at 16KB vs 3.8 at 1280KB), which dilutes the block-cache effect under study;
      // one GET is one lookup, so a cache hit or miss shows up 1:1. Counted through the same
      // scan_* counters so every CSV, plot and per-region metric keeps working -- in a GET run
      // "scan ops" means "read ops". Routing is OwnerForPut(key): a point read goes to exactly the
      // shard that owns the key, including the migration override, so there is no fan-out and no
      // relink double-read window to merge.
      uint64_t bytes = 0; int served_sh = -1;   // [scan redirect] the shard that answered when a redirect moved the read
      if (read_is_get) {
        int gs = router.OwnerForPut(op.key).shard;
        auto route_mig = router.MigGet();
        const bool issued_in_relink_window =
            route_mig && route_mig->state == MIG_RELINK_WINDOW &&
            route_mig->Contains(op.key);
        uint8_t st = 1; uint32_t vlen = 0;
        if (!SendGetOnFd(fd[gs], op.key, &sbuf, &st, &vlen, issued_in_relink_window)) { s_dead = true; break; }   // [dbl-read] in-window = sampled
        int sv = gs;
        if (!RepairRelinkGetMiss(
                router, shards, &retry_fd, mig_transfer, op.key, gs,
                issued_in_relink_window, &sbuf, &st, &vlen, &sv,
                &scan_get_retry_attempts[tid],
                &scan_get_retry_recovered[tid])) {
          break;
        }
        bytes = vlen;
        shards[sv]->scan_ops.fetch_add(1, std::memory_order_relaxed);
        shards[sv]->scan_bytes.fetch_add(vlen, std::memory_order_relaxed);
        targets.assign(1, {sv, op.key, op.key + 1});   // fan-out accounting: exactly one shard
      } else {
      for (auto& t : targets) {  // send all sub-requests (servers scan in parallel)
        hdr[0] = (char)(OP_SCAN | (dbl ? OP_FLAG_DBL : 0)); memcpy(hdr + 1, &t.lo, 8); memcpy(hdr + 9, &t.hi, 8); memcpy(hdr + 17, &lim, 4);   // [dbl-read]
        if (!WriteN(fd[t.shard], hdr, 21)) s_dead = true;
      }
      if (!dbl) {
        for (auto& t : targets) {  // then read all responses (baselines + non-overlap: unchanged)
          uint32_t plen = 0; if (!ReadN(fd[t.shard], &plen, 4)) { plen = 0; s_dead = true; }
          sbuf.resize(plen); if (plen && !ReadN(fd[t.shard], &sbuf[0], plen)) { plen = 0; sbuf.clear(); s_dead = true; }
          bytes += plen;
          shards[t.shard]->scan_ops.fetch_add(1, std::memory_order_relaxed);
          shards[t.shard]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
        }
      } else {  // [relink double-read] merge the group's src+dst copies by user key (dst overwrites src)
        std::map<uint64_t, std::string> merged;
        uint64_t glo = std::max(lo, mscan->lo), ghi = std::min(hi, mscan->hi);
        long dbl_b_src = -1, dbl_b_dst = -1;   // [dbl-read] payload bytes each side returned for the group range
        for (auto& t : targets) {
          uint32_t plen = 0; if (!ReadN(fd[t.shard], &plen, 4)) { plen = 0; s_dead = true; }
          sbuf.resize(plen); if (plen && !ReadN(fd[t.shard], &sbuf[0], plen)) { plen = 0; sbuf.clear(); s_dead = true; }
          shards[t.shard]->scan_ops.fetch_add(1, std::memory_order_relaxed);
          shards[t.shard]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
          if (!(t.lo == glo && t.hi == ghi)) { bytes += plen; continue; }  // remainders: count as-is
          if (t.shard == mscan->src) dbl_b_src = plen; else if (t.shard == mscan->dst) dbl_b_dst = plen;
          size_t off = 0;                                                  // parse {key(8B),vlen(4B),val}
          while (off + 12 <= plen) {
            uint64_t k; uint32_t vl;
            memcpy(&k, &sbuf[off], 8); memcpy(&vl, &sbuf[off + 8], 4); off += 12;
            if (off + vl > plen) break;
            merged[k].assign(&sbuf[off], vl); off += vl;
          }
        }
        for (auto& kv : merged) bytes += 8 + 4 + kv.second.size();
        NoteDbl("scan_dbl", glo, ghi, mscan->src, dbl_b_src, mscan->dst, dbl_b_dst, mscan->dst);   // [dbl-read] dst's rows win the merge
        scan_dbl_ops[tid]++;   // [scan double-read] src + dst copies of the group range read and merged
        { size_t pairs = 0; for (auto& t : targets) if (t.lo == glo && t.hi == ghi) pairs++; if (pairs > 1) scan_dbl_sub[tid] += pairs - 1; }
      }
      if (bytes == 0 && targets.size() == 1) scan_redirect(lo, hi, lim, targets[0].shard, &bytes, &served_sh);   // [scan redirect]
      }  // end of the SCAN branch (read_is_get takes the point-read path above)
      if (s_dead) break;   // [ft] a shard died under this op: not a completed scan
      account_scan(t0, rg, bytes, targets.size(), served_sh >= 0 ? served_sh : (targets.empty() ? 0 : targets[0].shard), lo, hi);
    }
    if (!s_dead || !g_ft_client || steady_clock::now() >= deadline) break;
    if (!ft_srevive_all()) break;
    s_dead = false;
    }   // [ft] outer loop
    while (s_ops_inflight > 0) { if (!sflush_all() || !sreap(sdeepest())) break; }  // drain before reporting
    for (int s = 0; s < N; s++) {
      close(fd[s]);
      if (retry_fd[s] >= 0) close(retry_fd[s]);
    }
  };

  // [3-pool] Dedicated GET worker: single-key reads drawn from the READ-side key distribution
  // (NextScan -> key + region tag; scan_len ignored), coexisting with the SCAN pool. Closed-loop
  // 1-in-flight per thread (like scan_worker); intensity scales with get_threads or target_get_rate.
  // Routing = OwnerForPut (point read -> owning shard, migration-aware, no fan-out), same as the
  // read_op=get path. Both point-read pools share the bounded relink miss repair above: a dst MISS
  // before register consults src, while a stale pre-arm src MISS after unregister consults the
  // current dst. A normal hit remains one lookup with zero extra routing work.
  // [get_pipeline 2026-09-01] The GET pool was the load generator's remaining cost: strictly
  // 1-in-flight per thread at ~3 syscalls per op (send, status+length, value), so 256 threads
  // spent the driver's CPU on kernel entry/exit rather than on offering load -- with the PUT pool
  // already batched, GET was what still pinned node71 near 82%. get_pipeline=N lets a thread hold
  // N reads outstanding per shard: requests leave in one writev, and responses are parsed out of a
  // 64KB read, so a single read() reaps ~60 of them at VS=1KB. get_pipeline=1 reproduces the old
  // synchronous behavior exactly. The relink double-read window (a dst miss must retry at src)
  // drains the pipeline and falls back to the synchronous path -- it lasts seconds and is rare.
  const int GPIPE = std::max<int>(1, (int)f.U64("get_pipeline", 1));
  auto get_worker = [&](int tid) {
    Rng rng(seed + 2000000 + tid);
    auto wl = make_workload();
    std::vector<int> fd(N), retry_fd(N, -1);
    for (int s = 0; s < N; s++) fd[s] = Connect(shards[s]->host, shards[s]->port);
    std::string vbuf;
    double iv_g = target_get_rate ? (double)get_threads / (double)target_get_rate : 0.0;  // [open-loop] sec/op
    uint64_t op_i = 0;
    bool dead = false;
    auto send_get = [&](int s, uint64_t key, uint8_t* st, uint32_t* vlen, bool dbl) {
      return SendGetOnFd(fd[s], key, &vbuf, st, vlen, dbl);   // [dbl-read] dbl = issued inside the relink window
    };
    // ---- pipelined path state (unused when GPIPE == 1) ----
    struct PendG {
      steady_clock::time_point t0;
      int rg;
      uint64_t key;
      bool issued_in_relink_window;
    };
    std::vector<std::deque<PendG>> gpend(N);
    std::vector<std::vector<char>> rbuf(N), qhdr(N);
    std::vector<std::vector<struct iovec>> qiov(N);
    std::vector<size_t> rb(N, 0), re(N, 0), nq(N, 0);
    int ginflight = 0;
    if (GPIPE > 1)
      for (int s = 0; s < N; s++) { rbuf[s].resize(1 << 16); qhdr[s].resize(9 * (size_t)(GPIPE + 2)); qiov[s].reserve(GPIPE + 2); }
    auto gflush = [&](int s) {
      if (qiov[s].empty()) return true;
      bool ok = WritevN(fd[s], qiov[s].data(), (int)qiov[s].size());
      qiov[s].clear(); nq[s] = 0;
      return ok;
    };
    auto gflush_all = [&]() { for (int s = 0; s < N; s++) if (!gflush(s)) return false; return true; };
    // ensure >= need bytes buffered for shard d (blocking); false on a dead socket
    auto gfill = [&](int d, size_t need) {
      if (re[d] - rb[d] >= need) return true;
      if (rb[d]) { memmove(rbuf[d].data(), rbuf[d].data() + rb[d], re[d] - rb[d]); re[d] -= rb[d]; rb[d] = 0; }
      while (re[d] - rb[d] < need) {
        if (re[d] == rbuf[d].size()) rbuf[d].resize(rbuf[d].size() * 2);
        ssize_t r;
        do { r = ::read(fd[d], rbuf[d].data() + re[d], rbuf[d].size() - re[d]); } while (r < 0 && errno == EINTR);
        if (r <= 0) return false;
        re[d] += (size_t)r;
      }
      return true;
    };
    auto gdeepest = [&]() { int b = -1; size_t n = 0;
      for (int s = 0; s < N; s++) if (gpend[s].size() > n) { n = gpend[s].size(); b = s; } return b; };
    auto ft_grevive_all = [&]() {   // [ft 2026-11-05] a shard died: drop the in-flight GETs, reconnect every shard, go on
      if (!g_ft_client) return false;
      const auto t0 = steady_clock::now();
      for (int s2 = 0; s2 < N; s2++) {
        if (fd[s2] >= 0) close(fd[s2]);
        if (retry_fd[s2] >= 0) { close(retry_fd[s2]); retry_fd[s2] = -1; }
        fd[s2] = ConnectUntil(shards[s2]->host, shards[s2]->port, deadline);
        gpend[s2].clear(); qiov[s2].clear(); nq[s2] = 0; rb[s2] = 0; re[s2] = 0;
      }
      ginflight = 0;
      fprintf(stderr, "[ft] get worker %d: connection lost; reconnected after %.1f s\n", tid, duration_cast<duration<double>>(steady_clock::now() - t0).count());
      for (int s2 = 0; s2 < N; s2++) if (fd[s2] < 0) return false;
      return true;
    };
    // one completed GET: identical accounting for the synchronous and the pipelined path
    auto account_get = [&](int sv, int rg, steady_clock::time_point t0, uint32_t vlen,
                           bool issued_in_relink_window, uint64_t key = ~0ull) {   // key: [lat-bins key class]
      if (vlen == 0) {   // [empty-response] not a completed GET
        get_empty[tid]++;
        // [relink window empties 2026-10-10] issued in the relink window, or answered while the
        // migration was due but its flip not yet recorded (mig_end_s unset): a window empty.
        double el = duration_cast<duration<double>>(steady_clock::now() - start).count();
        if (issued_in_relink_window ||
            (migrate_enable && el >= mig_at_s && mig_end_s.load(std::memory_order_relaxed) < 0))
          get_empty_window[tid]++;
        return;
      }
      uint64_t lat = duration_cast<microseconds>(steady_clock::now() - t0).count();
      shards[sv]->get_ops.fetch_add(1, std::memory_order_relaxed);
      shards[sv]->get_bytes.fetch_add(vlen, std::memory_order_relaxed);
      get_h[tid].Record(lat); get_rh[tid][rg].Record(lat); reg_get[tid][rg]++;
      { size_t tb = (size_t)(duration_cast<milliseconds>(steady_clock::now() - start).count() / (long)TS_MS);
        if (tb < get_ts[tid].size()) { get_ts[tid][tb].first += lat; get_ts[tid][tb].second++; } }  // [measure ④]
      { double el = duration_cast<duration<double>>(steady_clock::now() - start).count(), me = mig_end_s.load();
        int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));  // [measure a] P1/P3
        if (ph == 1) get_rh1[tid][rg].Record(lat); else if (ph == 3) get_rh3[tid][rg].Record(lat);
        get_sph[tid][(sv < 0 || sv >= N) ? 0 : sv][phase3(el)].Record(lat);  // [src-phase]
        for (size_t wi = 0; wi < cdf_wins.size(); wi++)  // [cdf-windows]
          if (el >= cdf_wins[wi].first && el < cdf_wins[wi].second) { get_wh[tid][wi].Record(lat); break; }
        { int mw = mig_win(el, lat); if (mw >= 0) get_mw[tid][mw].Record(lat); }  // [mig tail windows]
        lat_bin(0, sv, key, el, lat); }  // [lat-bins] key class (was kLbNoKey for the GET pool)
      get_cnt[tid]++; get_bytes_t[tid] += vlen;
    };
    // parse ONE pipelined response off shard d (status, length, value), blocking as needed
    auto greap = [&](int d) {
      if (d < 0 || gpend[d].empty()) return false;
      if (!gfill(d, 5)) return false;
      uint8_t st = (uint8_t)rbuf[d][rb[d]];
      uint32_t vlen = 0; memcpy(&vlen, rbuf[d].data() + rb[d] + 1, 4);
      if (!gfill(d, 5 + (size_t)vlen)) return false;
      rb[d] += 5 + (size_t)vlen;
      PendG p = gpend[d].front(); gpend[d].pop_front(); ginflight--;
      int sv = d;
      if (!RepairRelinkGetMiss(
              router, shards, &retry_fd, mig_transfer, p.key, d,
              p.issued_in_relink_window, &vbuf, &st, &vlen, &sv,
              &get_retry_attempts[tid],
              &get_retry_recovered[tid])) {
        return false;
      }
      account_get(sv, p.rg, p.t0, vlen, p.issued_in_relink_window, p.key);
      return true;
    };
    for (;;) {   // [ft] outer loop: revive after a shard crash
    while (!dead && steady_clock::now() < deadline) {
      // [trace-replay 2026-10-17] NextGet: for every existing workload the base default IS
      // NextScan (same call, same RNG use, same op stream -- see workload.h); only TraceWorkload
      // overrides it with the trace's own GET stream.
      Op op = wl->NextGet(&rng);  // read-side distribution: key + region (demand-weighted for regions)
      // [stopgo #7] + sched_shift_rd_us: re-anchor after a stop-and-go resume (see put_worker);
      // the read pools' shift stays 0 under scope=write (reads never stopped).
      steady_clock::time_point sched = iv_g > 0
          ? start + microseconds(sched_shift_rd_us.load(std::memory_order_relaxed))
                  + duration_cast<steady_clock::duration>(duration<double>((double)(op_i++) * iv_g))
          : steady_clock::time_point{};
      int rg = (op.region >= 0 && op.region < num_regions) ? op.region : 0;
      // the relink double-read window needs a dst miss to retry at src, i.e. a response-by-response
      // decision: drain and fall back to the synchronous path while it is open (seconds, rare).
      auto mq0 = router.MigGet();
      const bool in_window = (mq0 && mq0->state == MIG_RELINK_WINDOW) && !g_copy_double_read;   // [double-read copies] keep the pipeline;
      // its per-response completion repairs a miss (greap -> RepairRelinkGetMiss), so a minutes-long window never drops to pipe 1
      if (GPIPE > 1 && !in_window) {
        if (iv_g > 0 && sched > steady_clock::now()) { gflush_all(); std::this_thread::sleep_until(sched); }
        int gs = router.OwnerForPut(op.key).shard;
        auto route_mig = router.MigGet();
        const bool issued_in_relink_window =
            route_mig && route_mig->state == MIG_RELINK_WINDOW &&
            route_mig->Contains(op.key);
        auto t0 = (iv_g > 0) ? sched : steady_clock::now();
        if (nq[gs] + 1 >= qhdr[gs].size() / 9 && !gflush(gs)) { dead = true; break; }
        char* h = qhdr[gs].data() + 9 * nq[gs]++;
        h[0] = (char)(OP_GET | (issued_in_relink_window ? OP_FLAG_DBL : 0)); memcpy(h + 1, &op.key, 8);   // [dbl-read]
        qiov[gs].push_back({h, 9});
        gpend[gs].push_back({t0, rg, op.key, issued_in_relink_window}); ginflight++;
        while (ginflight >= GPIPE) {                 // window full: send, then reap
          if (!gflush_all() || !greap(gdeepest())) { dead = true; break; }
        }
        continue;
      }
      while (ginflight > 0) { if (!gflush_all() || !greap(gdeepest())) { dead = true; break; } }
      if (dead) break;
      if (iv_g > 0) std::this_thread::sleep_until(sched);
      int gs = router.OwnerForPut(op.key).shard;  // migration-aware point-read routing (frozen ignored: reads are safe)
      auto route_mig = router.MigGet();
      const bool issued_in_relink_window =
          route_mig && route_mig->state == MIG_RELINK_WINDOW &&
          route_mig->Contains(op.key);
      auto t0 = (iv_g > 0) ? sched : steady_clock::now();  // [open-loop] latency from scheduled send
      uint8_t st = 1; uint32_t vlen = 0;
      if (!send_get(gs, op.key, &st, &vlen, issued_in_relink_window)) { dead = true; break; }
      int sv = gs;  // shard that served the value (for per-shard accounting)
      if (!RepairRelinkGetMiss(
              router, shards, &retry_fd, mig_transfer, op.key, gs,
              issued_in_relink_window, &vbuf, &st, &vlen, &sv,
              &get_retry_attempts[tid],
              &get_retry_recovered[tid])) {
        dead = true;
      }
      if (dead) break;
      account_get(sv, rg, t0, vlen, issued_in_relink_window, op.key);
    }
    if (!dead || !g_ft_client || steady_clock::now() >= deadline) break;
    if (!ft_grevive_all()) break;
    dead = false;
    }   // [ft] outer loop
    while (ginflight > 0) { if (!gflush_all() || !greap(gdeepest())) break; }   // drain before reporting
    for (int s = 0; s < N; s++) {
      close(fd[s]);
      if (retry_fd[s] >= 0) close(retry_fd[s]);
    }
  };

  // ===== [trace-order 2026-10-20] ordered replay: one dispatcher + W stream-affine workers =====
  // Dispatcher: walks the op array in file order (wrapping) and pushes op index i into
  // queue[stream % W]; a full queue blocks it (backpressure: the global order never drifts by more
  // than W x queue ops). Worker w: pops in order, paces each op to sched(i) = RUN start + shift + i/R
  // (one open-loop clock for the whole stream; shift = the stop-and-go re-anchor, scope=all), issues
  // it and books it through the same per-op accounting as the pools (index w in the PUT / GET / SCAN
  // structures). Latency is measured from sched(i), so backlog counts (no coordinated omission).
  //
  // Pipelining (review 2026-10-20): the ops of one stream go out with up to --trace_pipeline of them
  // unanswered per worker, one FIFO per shard connection. The server handles a connection's ops
  // strictly in arrival order (HandleConn: one loop, one op at a time -- the LOAD phase and the
  // pipelined PUT/GET pools already rely on this), so every op of a stream is still APPLIED after the
  // ops before it: ordering needs same-worker + same-connection, not one-in-flight. Without this a
  // KV-cache request (= ~2,000 contiguous same-stream GETs, scheduled 1/R apart) would be issued one
  // RTT at a time and op k of every request would be recorded at ~k x RTT -- a client artifact, not
  // the server's latency; with it the ops leave back to back, like a router's batched block lookup.
  // SCANs, every op inside the relink double-read window (a dst miss must be re-tried at src response
  // by response) and the stop-and-go quiesce first DRAIN the window and run synchronously.
  // PUT routing is put_worker's (COPYING -> src + catch-up capture + in-flight barrier released at the
  // ACK, FORBIDDEN -> drain + wait, MOVED -> dst); GET is get_worker's incl. the relink miss repair;
  // SCAN is scan_worker's synchronous path incl. --scan_split and the double-read merge. An
  // expected-miss probe (v2 GET arg=1) is booked as a completed GET (a negative index lookup is real
  // work), tallied separately, never repaired, and is NOT an empty response.
  // Request latency: all ops of one (stream, pos) group, from the group's first scheduled send to its
  // last completion -> "REQ" histogram + req_cdf*.csv (meaningful for v2; v1 groups are per key).
  // A dead connection: the worker logs a loud line, releases its in-flight barrier counts, stops its
  // queue (the dispatcher then DROPS that worker's ops and keeps the others going) and the summary
  // marks the cell suspect; main exits 3 (run_group's exit gate).
  // [smoke 2026-10-21] The server serves ONE connection with one thread, one op at a time (~50 us per
  // GET end to end), so one connection does ~20K ops/s: a 1,600-op request on a single connection takes
  // >= 80 ms however idle the node is (measured G0 at 20K ops/s: GET p50 1.6 ms, REQ p50 247 ms, s0 at
  // 60 % of one core). A router resolves a block chain as one batched lookup served by many threads, so
  // the worker now spreads its window over --trace_conns connections per shard. Ordering is kept by two
  // rules: (1) connection = hash(key) -- every op on one KEY within a worker rides one FIFO connection
  // (v1 traces: PUT k, GET k); (2) a stream's next request (a new (stream, pos) group) is not issued
  // until every op of its previous request is acknowledged -- the only cross-request dependency the
  // converter encodes (turn k+1 reads what turn k wrote). Inside a request the ops are independent.
  const int OPIPE = std::max<int>(1, (int)f.U64("trace_pipeline", 64));
  const int OCONN = std::max<int>(1, (int)f.U64("trace_conns", 8));
  auto ord_worker = [&](int w) {
    std::vector<int> fd(N * OCONN), retry_fd(N, -1);   // fd[s * OCONN + c]
    for (int s = 0; s < N; s++)
      for (int c = 0; c < OCONN; c++) fd[s * OCONN + c] = Connect(shards[s]->host, shards[s]->port);
    auto conn_of = [&](int s, uint64_t key) { return s * OCONN + (int)(TraceHash64(key) % (uint64_t)OCONN); };
    std::string vbuf, sbuf, val;
    char hdr[32];
    const double us_per_op = 1e6 / (double)trace_rate;
    const uint64_t n_ord = trace_data->NOrdered();
    OrdQueue& q = *ordq[w];
    bool dead = false, q_reported = false;
    const char* dead_why = "";
    uint64_t dead_gi = 0;
    auto now_el = [&]() { return duration_cast<duration<double>>(steady_clock::now() - start).count(); };
    auto bucket = [&]() { return (size_t)(duration_cast<milliseconds>(steady_clock::now() - start).count() / (long)TS_MS); };
    // ---- the pipelined window: one FIFO of unanswered ops per shard connection ----
    struct Pend { uint64_t gi, key; uint32_t vs, stream, pos; steady_clock::time_point t0; uint8_t kind;
                  bool expect_miss, in_window, copying; int shard;
                  bool racing = false;   // [race empties] an earlier PUT of key was unacknowledged when this GET left
                  int8_t ep = -1; };     // [live arm barrier] the epoch slot a PUT holds until its ack
    const int NC = N * OCONN;                 // connections of this worker
    std::vector<std::deque<Pend>> pend(NC);   // one FIFO per connection
    int inflight = 0;
    std::vector<std::vector<char>> rbuf(NC, std::vector<char>(1 << 16));
    std::vector<size_t> rb(NC, 0), re(NC, 0);
    auto fill = [&](int d, size_t need) {  // >= need bytes buffered for shard d (blocking); false = dead socket
      if (re[d] - rb[d] >= need) return true;
      if (rb[d]) { memmove(rbuf[d].data(), rbuf[d].data() + rb[d], re[d] - rb[d]); re[d] -= rb[d]; rb[d] = 0; }
      while (re[d] - rb[d] < need) {
        if (re[d] == rbuf[d].size()) rbuf[d].resize(rbuf[d].size() * 2);
        ssize_t r;
        do { r = ::read(fd[d], rbuf[d].data() + re[d], rbuf[d].size() - re[d]); } while (r < 0 && errno == EINTR);
        if (r <= 0) return false;
        re[d] += (size_t)r;
      }
      return true;
    };
    auto deepest = [&]() { int b = -1; size_t n = 0;
      for (int c = 0; c < NC; c++) if (pend[c].size() > n) { n = pend[c].size(); b = c; } return b; };
    // ---- request groups (stream, pos) ----
    struct Grp { steady_clock::time_point t0, t_last; int outstanding; bool closed; };
    std::unordered_map<uint64_t, Grp> grp;
    std::unordered_map<uint32_t, uint64_t> open_key;   // stream -> key of its open (latest) request group
    // group key = (pass, stream, pos): after a wrap the same (stream, pos) comes round again and must not
    // land in the pass-1 group (smoke 2026-10-21: a 100 s REQ max spanning two passes). 64-bit hash mix.
    auto gkey = [](uint64_t pass, uint32_t st, uint32_t po) {
      return (((uint64_t)st << 32) | po) ^ (pass * 0x9E3779B97F4A7C15ull);
    };
    auto grp_finish = [&](std::unordered_map<uint64_t, Grp>::iterator it) {   // latency + phase at the LAST completion
      const uint64_t lat = duration_cast<microseconds>(it->second.t_last - it->second.t0).count();
      req_h[w].Record(lat); req_cnt[w]++;
      req_ph[w][phase3(duration_cast<duration<double>>(it->second.t_last - start).count())].Record(lat);
      grp.erase(it);
    };
    std::function<bool(int)> reap_ref, reap_ready_ref;   // set below (grp_open's barrier reaps before they are defined)
    auto grp_open = [&](uint64_t pass, uint32_t st, uint32_t po, steady_clock::time_point t0) -> bool {
      const uint64_t key = gkey(pass, st, po);
      auto o = open_key.find(st);
      if (o != open_key.end() && o->second != key) {   // the stream moved on to its next request
        auto prev = grp.find(o->second);
        if (prev != grp.end()) {
          // barrier: the previous request of this stream must be fully ACKED before the next one is
          // issued (turn k+1 reads what turn k wrote; the ops may sit on different connections)
          while (prev->second.outstanding > 0) { if (!reap_ready_ref(50)) return false; }
          prev->second.closed = true;
          grp_finish(prev);
        }
      }
      open_key[st] = key;
      auto it = grp.find(key);
      if (it == grp.end()) it = grp.emplace(key, Grp{t0, t0, 0, false}).first;
      it->second.outstanding++;
      return true;
    };
    auto grp_done = [&](uint64_t pass, uint32_t st, uint32_t po) {
      auto it = grp.find(gkey(pass, st, po));
      if (it == grp.end()) return;
      it->second.t_last = steady_clock::now();
      if (--it->second.outstanding == 0 && it->second.closed) grp_finish(it);
    };
    // ---- per-op accounting (= the pools', index w, region 0) ----
    auto account_put = [&](int d, const Pend& p, uint8_t st) {
      if (st != 0) put_fail[w]++;   // [put status 2026-10-16]
      const uint64_t lat = duration_cast<microseconds>(steady_clock::now() - p.t0).count();
      put_h[w].Record(lat); put_rh[w][0].Record(lat); reg_put[w][0]++; put_cnt[w]++;
      { const size_t tb = bucket(); if (tb < put_ts[w].size()) { put_ts[w][tb].first += lat; put_ts[w][tb].second++; } }
      { const double el = now_el(), me = mig_end_s.load();
        const int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));
        if (ph == 1) put_rh1[w][0].Record(lat); else if (ph == 3) put_rh3[w][0].Record(lat);
        put_sph[w][(d < 0 || d >= N) ? 0 : d][phase3(el)].Record(lat);
        const int mw = mig_win(el, lat); if (mw >= 0) put_mw[w][mw].Record(lat);
        lat_bin(1, d, p.key, el, lat); }  // [lat-bins]
      shards[d]->put_ops.fetch_add(1, std::memory_order_relaxed);
      shards[d]->put_bytes.fetch_add(p.vs, std::memory_order_relaxed);
    };
    auto account_get = [&](int sv, const Pend& p, uint32_t vlen) {
      if (p.expect_miss) {
        if (vlen == 0) ord_probe_miss[w]++; else ord_probe_hit[w]++;
      } else if (vlen == 0 && p.racing) {   // [race empties 2026-10-21] the key's PUT was still unacknowledged at send: a
        ord_race_empty[w]++;                // legitimate miss of a concurrent index, booked as a completed lookup like a probe
      } else if (vlen == 0) {   // [empty-response] an UNEXPECTED empty: not a completed GET
        get_empty[w]++;
        const double el = now_el();
        { // [empty-get trace 2026-10-28] error path only: the first 64 per process, with the serving shard, so an empty can be
          // placed against the migration (issued/answered vs the flip, source vs destination). A clean run prints nothing.
          static std::atomic<int> empty_get_logged{0};
          if (empty_get_logged.fetch_add(1, std::memory_order_relaxed) < 64)
            fprintf(stderr, "[empty-get] key=%llu shard=%d issued=%.3f answered=%.3f in_window=%d mig_end_s=%.3f gi=%llu\n",
                    (unsigned long long)p.key, sv, duration_cast<duration<double>>(p.t0 - start).count(), el, p.in_window ? 1 : 0,
                    mig_end_s.load(std::memory_order_relaxed), (unsigned long long)p.gi);
        }
        if (p.in_window || (migrate_enable && el >= mig_at_s && mig_end_s.load(std::memory_order_relaxed) < 0))
          get_empty_window[w]++;
        return;
      }
      const uint64_t lat = duration_cast<microseconds>(steady_clock::now() - p.t0).count();
      shards[sv]->get_ops.fetch_add(1, std::memory_order_relaxed);
      shards[sv]->get_bytes.fetch_add(vlen, std::memory_order_relaxed);
      get_h[w].Record(lat); get_rh[w][0].Record(lat); reg_get[w][0]++;
      { const size_t tb = bucket(); if (tb < get_ts[w].size()) { get_ts[w][tb].first += lat; get_ts[w][tb].second++; } }
      { const double el = now_el(), me = mig_end_s.load();
        const int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));
        if (ph == 1) get_rh1[w][0].Record(lat); else if (ph == 3) get_rh3[w][0].Record(lat);
        get_sph[w][(sv < 0 || sv >= N) ? 0 : sv][phase3(el)].Record(lat);
        for (size_t wi = 0; wi < cdf_wins.size(); wi++)
          if (el >= cdf_wins[wi].first && el < cdf_wins[wi].second) { get_wh[w][wi].Record(lat); break; }
        const int mw = mig_win(el, lat); if (mw >= 0) get_mw[w][mw].Record(lat);
        lat_bin(0, sv, p.key, el, lat); }  // [lat-bins]
      get_cnt[w]++; get_bytes_t[w] += vlen;
    };
    // one response off shard d (the FIFO head's kind decides the wire format); false = dead socket
    auto reap = [&](int c) -> bool {   // c = connection index
      if (c < 0 || pend[c].empty()) return false;
      const Pend p = pend[c].front();
      const int d = p.shard;
      if (p.kind == TOP_PUT) {
        if (!fill(c, 1)) return false;
        const uint8_t st = (uint8_t)rbuf[c][rb[c]]; rb[c] += 1;
        pend[c].pop_front(); inflight--;
        if (p.copying) mig_inflight.fetch_sub(1, std::memory_order_seq_cst);  // released once ACKED
        put_slot_give(p.ep);   // [live arm barrier]
        account_put(d, p, st);
        if (p.gi < n_ord) ord_unacked->Done(p.key);   // [race empties] acknowledged = applied at the server
      } else {
        if (!fill(c, 5)) return false;
        uint8_t st = (uint8_t)rbuf[c][rb[c]];
        uint32_t vlen = 0; memcpy(&vlen, rbuf[c].data() + rb[c] + 1, 4);
        if (!fill(c, 5 + (size_t)vlen)) return false;
        rb[c] += 5 + (size_t)vlen;   // the value bytes are never inspected (as in the pools)
        pend[c].pop_front(); inflight--;
        int sv = d;
        if (!p.expect_miss &&   // a probe is expected to miss: never repaired (gate-3 arithmetic)
            !RepairRelinkGetMiss(router, shards, &retry_fd, mig_transfer, p.key, d, p.in_window, &vbuf, &st, &vlen, &sv,
                                 &get_retry_attempts[w], &get_retry_recovered[w]))
          return false;
        account_get(sv, p, vlen);
      }
      grp_done(p.gi / n_ord, p.stream, p.pos);
      return true;
    };
    reap_ref = reap;
    // [smoke 2026-10-21] Responses must be consumed when they ARRIVE, not when the window is full: with
    // several connections, "reap the deepest connection when the window is full" left answered ops
    // sitting unread on the shallow connections for seconds to minutes (their latency is taken at the
    // read), and a worker whose queue never runs dry never hit the idle-reap path. reap_ready polls all
    // connections (at most `ms` for the first response) and reaps one response from each ready one.
    std::vector<struct pollfd> pfds(NC);
    for (int c = 0; c < NC; c++) { pfds[c].fd = fd[c]; pfds[c].events = POLLIN; pfds[c].revents = 0; }
    auto reap_ready = [&](int ms) -> bool {
      if (inflight == 0) { if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms)); return true; }
      // bytes already pulled into rbuf by an earlier fill() are invisible to poll(): consume those first,
      // and on every ready connection keep reaping while its buffer still holds a whole response (one
      // read() of 64 KB answers tens of 32 B GETs: fewer syscalls per op on the request bursts)
      auto reap_buffered = [&](int c) -> bool {
        while (!pend[c].empty() && re[c] > rb[c]) {
          const size_t have = re[c] - rb[c];
          const Pend& h = pend[c].front();
          if (h.kind == TOP_GET) {
            if (have < 5) break;
            uint32_t vl = 0; memcpy(&vl, rbuf[c].data() + rb[c] + 1, 4);
            if (have < 5 + (size_t)vl) break;
          }
          if (!reap(c)) return false;
        }
        return true;
      };
      bool buffered = false;
      for (int c = 0; c < NC; c++)
        if (!pend[c].empty() && re[c] > rb[c]) {
          const size_t before = pend[c].size();
          if (!reap_buffered(c)) return false;
          if (pend[c].size() != before) buffered = true;
        }
      if (buffered) return true;
      for (int c = 0; c < NC; c++) pfds[c].revents = 0;
      int r;
      do { r = ::poll(pfds.data(), (nfds_t)NC, ms); } while (r < 0 && errno == EINTR);
      if (r < 0) return false;
      for (int c = 0; c < NC && r > 0; c++) {
        if (!pfds[c].revents) continue;
        r--;
        if (pend[c].empty()) return false;   // bytes on a connection with nothing outstanding = protocol desync
        if (!reap(c)) return false;          // one blocking-capable read, then everything it buffered
        if (!reap_buffered(c)) return false;
      }
      return true;
    };
    reap_ready_ref = reap_ready;
    auto drain = [&]() { while (inflight > 0) { if (!reap_ready(50)) return false; } return true; };
    // [send-reap 2026-10-28] A pipelined send that never blocks against the server's own blocked write. The server answers
    // a connection's requests in order and writes each response synchronously; the worker reads responses only when it reaps.
    // With large values (IBM043: up to 1 MiB) a connection can hold a few MB of unread responses (the server then blocks in
    // its write) while the worker blocks in a blocking write of a large PUT on the same connection -- a TCP deadlock between
    // the two: lab 10-28 key-iteration smoke ilsi_2, worker 43 stuck at op 534 from RUN start (0.2 s) until the source
    // connection died at the end of the run (its frontier never moved, the arm barrier counted the PUT as in flight for its
    // whole 30-s watchdog). So: non-blocking send; when the socket cannot take more, reap whatever has arrived on ANY
    // connection (which frees the server's writer) and retry. The op being sent is not in pend yet, so a reap here only
    // answers earlier ops. SIGPIPE is ignored process-wide, so a dead peer returns EPIPE.
    auto write_reap = [&](int c, const char* buf, size_t len) -> bool {
      size_t off = 0;
      while (off < len) {
        ssize_t n = ::send(fd[c], buf + off, len - off, MSG_DONTWAIT | MSG_NOSIGNAL);
        if (n > 0) { off += (size_t)n; continue; }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) { if (!reap_ready(5)) return false; continue; }
        if (n < 0 && errno == EINTR) continue;
        return false;
      }
      return true;
    };
    auto die = [&](const char* why, uint64_t gi) { dead = true; dead_why = why; dead_gi = gi; };
    // ---- synchronous paths (SCAN; anything inside the relink window) ----
    auto sync_put = [&](const TraceOp& op, uint64_t gi, steady_clock::time_point t0) -> bool {
      const uint32_t vs = op.arg;
      val.assign(vs, 'x');
      const int8_t put_ep = put_slot_take();   // [live arm barrier] BEFORE the routing decision
      PutTarget pt;
      for (;;) {
        pt = router.OwnerForPut(op.key);
        if (pt.frozen) { std::this_thread::sleep_for(std::chrono::microseconds(200)); continue; }
        if (pt.in_copying) {
          mig_inflight.fetch_add(1, std::memory_order_seq_cst);
          if (!router.OwnerForPut(op.key).in_copying) { mig_inflight.fetch_sub(1, std::memory_order_seq_cst); continue; }
          migbuf.Put(op.key, val);
        }
        break;
      }
      const int d = pt.shard, c = d * OCONN;
      hdr[0] = OP_PUT; memcpy(hdr + 1, &op.key, 8); memcpy(hdr + 9, &vs, 4);
      uint8_t st = 1;
      const bool ok = WriteN(fd[c], hdr, 13) && (vs == 0 || WriteN(fd[c], val.data(), vs)) && ReadN(fd[c], &st, 1);
      if (pt.in_copying) mig_inflight.fetch_sub(1, std::memory_order_seq_cst);
      put_slot_give(put_ep);   // [live arm barrier] acknowledged (or the conn died)
      if (!ok) return false;
      account_put(d, Pend{gi, op.key, vs, op.stream, op.pos, t0, TOP_PUT, false, false, pt.in_copying, d}, st);
      if (gi < n_ord) ord_unacked->Done(op.key);   // [race empties]
      return true;
    };
    auto sync_get = [&](const TraceOp& op, uint64_t gi, steady_clock::time_point t0) -> bool {
      const bool expect_miss = op.arg == 1;
      const int gs = router.OwnerForPut(op.key).shard;
      auto route_mig = router.MigGet();
      const bool in_window = route_mig && route_mig->state == MIG_RELINK_WINDOW && route_mig->Contains(op.key);
      const bool racing = !expect_miss && gi < n_ord && ord_unacked->PendingBefore(op.key, gi);   // [race empties] at send
      uint8_t st = 1; uint32_t vlen = 0;
      if (!SendGetOnFd(fd[gs * OCONN], op.key, &vbuf, &st, &vlen)) return false;
      int sv = gs;
      if (!expect_miss &&
          !RepairRelinkGetMiss(router, shards, &retry_fd, mig_transfer, op.key, gs, in_window, &vbuf, &st, &vlen, &sv,
                               &get_retry_attempts[w], &get_retry_recovered[w]))
        return false;
      account_get(sv, Pend{gi, op.key, 0, op.stream, op.pos, t0, TOP_GET, expect_miss, in_window, false, gs, racing}, vlen);
      return true;
    };
    auto sync_scan = [&](const TraceOp& op, steady_clock::time_point t0) -> bool {
      const uint64_t lo = op.key, hi = std::min<uint64_t>(op.key + (op.arg ? op.arg : 1), key_space);
      uint64_t bytes = 0; size_t fan = 0; int sh0 = -1;
      auto one_range = [&](uint64_t slo, uint64_t shi) -> bool {
        auto st = router.ScanTargets(slo, shi);   // migration-aware (carves MOVED g to dst)
        if (sh0 < 0 && !st.empty()) sh0 = st[0].shard;
        fan = std::max(fan, st.size());
        const uint32_t slim = (uint32_t)(shi - slo);
        auto m2 = router.MigGet();
        const bool d2 = m2 && m2->state == MIG_RELINK_WINDOW && m2->is_range &&
                        std::max(slo, m2->lo) < std::min(shi, m2->hi);
        for (auto& t : st) {  // send all sub-requests (servers scan in parallel)
          hdr[0] = OP_SCAN; memcpy(hdr + 1, &t.lo, 8); memcpy(hdr + 9, &t.hi, 8); memcpy(hdr + 17, &slim, 4);
          if (!WriteN(fd[t.shard * OCONN], hdr, 21)) return false;
        }
        std::map<uint64_t, std::string> merged;
        const uint64_t glo = d2 ? std::max(slo, m2->lo) : 0, ghi = d2 ? std::min(shi, m2->hi) : 0;
        for (auto& t : st) {
          uint32_t plen = 0;
          if (!ReadN(fd[t.shard * OCONN], &plen, 4)) return false;
          sbuf.resize(plen);
          if (plen && !ReadN(fd[t.shard * OCONN], &sbuf[0], plen)) return false;
          shards[t.shard]->scan_ops.fetch_add(1, std::memory_order_relaxed);
          shards[t.shard]->scan_bytes.fetch_add(plen, std::memory_order_relaxed);
          if (!d2 || !(t.lo == glo && t.hi == ghi)) { bytes += plen; continue; }  // remainders: as-is
          size_t off = 0;  // [relink double-read] merge the group's src+dst copies by user key
          while (off + 12 <= plen) {
            uint64_t k; uint32_t vl;
            memcpy(&k, &sbuf[off], 8); memcpy(&vl, &sbuf[off + 8], 4); off += 12;
            if (off + vl > plen) break;
            merged[k].assign(&sbuf[off], vl); off += vl;
          }
        }
        for (auto& kv : merged) bytes += 8 + 4 + kv.second.size();
        return true;
      };
      if (scan_split != 0 && hi - lo > scan_split) {
        for (auto& pr : SplitRange(lo, hi, scan_split)) if (!one_range(pr.first, pr.second)) return false;
      } else if (!one_range(lo, hi)) {
        return false;
      }
      if (bytes == 0) { scan_empty[w]++; return true; }   // [empty-response] not a completed scan
      const uint64_t lat = duration_cast<microseconds>(steady_clock::now() - t0).count();
      scan_h[w].Record(lat); scan_rh[w][0].Record(lat); reg_scan[w][0]++;
      { const size_t tb = bucket(); if (tb < scan_ts[w].size()) { scan_ts[w][tb].first += lat; scan_ts[w][tb].second++; } }
      { const double el = now_el(), me = mig_end_s.load();
        const int ph = !migrate_enable ? 1 : (el < mig_at_s ? 1 : (me >= 0 && el > me ? 3 : 0));
        if (ph == 1) scan_rh1[w][0].Record(lat); else if (ph == 3) scan_rh3[w][0].Record(lat);
        scan_sph[w][(sh0 < 0 || sh0 >= N) ? 0 : sh0][phase3(el)].Record(lat);
        const int mw = mig_win(el, lat); if (mw >= 0) scan_mw[w][mw].Record(lat);
        lat_bin(2, sh0, lo, el, lat); }  // [lat-bins]
      scan_cnt[w]++; scan_bytes_t[w] += bytes; fanout_sum[w] += fan;
      return true;
    };
    // [stopgo §26] quiesce: drain our own unanswered window (every pre-arm write ACKED = applied at
    // src), then report once. Checked at the loop top and while pacing.
    auto quiesce_check = [&]() {
      if (stopgo && !q_reported && stopgo_quiesce_req.load(std::memory_order_acquire)) {
        if (!drain()) { die("drain for the stop-and-go quiesce", 0); return; }
        stopgo_quiesce_done.fetch_add(1, std::memory_order_acq_rel);
        q_reported = true;
      }
    };
    uint64_t gi = 0;
    std::vector<uint64_t> lb;   // ops taken from the queue, issued in order (a batch of up to 256)
    lb.reserve(256);
    size_t lp = 0;
    while (!dead) {
      if (steady_clock::now() >= deadline) break;   // like the pools: nothing is issued after the deadline
      quiesce_check();
      if (dead) break;
      if (lp == lb.size()) {
        lb.clear(); lp = 0;
        const int pr = q.PopBatch(&lb, 256, std::chrono::milliseconds(5));
        if (pr == OrdQueue::kStop) break;
        if (pr == OrdQueue::kTimeout) {   // idle: consume whatever has arrived, then look again
          if (!reap_ready(0)) { die("reap while idle", gi); break; }
          continue;
        }
      }
      gi = lb[lp++];
      const TraceOp op = trace_data->OrderedAt(gi % n_ord);
      const steady_clock::time_point sched =
          start + microseconds(sched_shift_us.load(std::memory_order_relaxed)) +
          microseconds((int64_t)((double)gi * us_per_op));
      if (sched >= deadline) break;
      while (sched > steady_clock::now()) {   // pace: reap arrived responses while waiting, <= 5 ms slices (quiesce seen promptly)
        quiesce_check();
        if (dead) break;
        const long long left_us = duration_cast<microseconds>(sched - steady_clock::now()).count();
        if (left_us < 1000) { std::this_thread::sleep_until(sched); break; }
        if (!reap_ready((int)std::min<long long>(left_us / 1000, 5))) { die("reap while pacing", gi); break; }
      }
      if (dead) break;
      { const uint64_t pass = gi / n_ord;   // wrap line at the ISSUE frontier (once per pass, by whoever gets there first)
        uint64_t prev = ord_pass_logged.load(std::memory_order_relaxed);
        if (pass > prev && ord_pass_logged.compare_exchange_strong(prev, pass))
          fprintf(stderr, "[trace] ops wrapped: pass %llu\n", (unsigned long long)(pass + 1)); }
      ord_issued[w].fetch_add(1, std::memory_order_relaxed);
      ord_last_gi[w].store(gi + 1, std::memory_order_relaxed);
      const auto t0 = sched;  // [open-loop] latency from the scheduled send
      auto mq = router.MigGet();
      const bool window = mq && mq->state == MIG_RELINK_WINDOW;
      if (!grp_open(gi / n_ord, op.stream, op.pos, t0)) { die("request barrier (previous request of the stream)", gi); break; }
      if (op.op == TOP_SCAN || window) {   // synchronous: drain the window first (ordering across the drain is kept)
        if (!drain()) { die("drain before a synchronous op", gi); break; }
        const bool ok = op.op == TOP_SCAN ? sync_scan(op, t0)
                        : (op.op == TOP_GET ? sync_get(op, gi, t0) : sync_put(op, gi, t0));
        grp_done(gi / n_ord, op.stream, op.pos);
        if (!ok) { die(op.op == TOP_SCAN ? "SCAN" : (op.op == TOP_GET ? "GET (relink window)" : "PUT (relink window)"), gi); break; }
        continue;
      }
      if (op.op == TOP_PUT) {
        const uint32_t vs = op.arg;
        val.assign(vs, 'x');
        const int8_t put_ep = put_slot_take();   // [live arm barrier] BEFORE the routing decision
        PutTarget pt;
        for (;;) {
          pt = router.OwnerForPut(op.key);
          if (pt.frozen) {   // [deadlock fix 2026-08-12] reclaim our own acks before parking on FORBIDDEN
            if (!drain()) { die("drain on FORBIDDEN", gi); break; }
            std::this_thread::sleep_for(std::chrono::microseconds(200));
            continue;
          }
          if (pt.in_copying) {
            mig_inflight.fetch_add(1, std::memory_order_seq_cst);          // register BEFORE re-check
            if (!router.OwnerForPut(op.key).in_copying) {                 // state advanced -> re-route
              mig_inflight.fetch_sub(1, std::memory_order_seq_cst); continue;
            }
            migbuf.Put(op.key, val);                                      // catch-up capture (D5)
          }
          break;
        }
        if (dead) { put_slot_give(put_ep); break; }
        const int d = pt.shard, c = conn_of(d, op.key);
        hdr[0] = OP_PUT; memcpy(hdr + 1, &op.key, 8); memcpy(hdr + 9, &vs, 4);
        if (!write_reap(c, hdr, 13) || (vs && !write_reap(c, val.data(), vs))) {   // [send-reap]
          if (pt.in_copying) mig_inflight.fetch_sub(1, std::memory_order_seq_cst);
          put_slot_give(put_ep);
          die("PUT send", gi); break;
        }
        pend[c].push_back(Pend{gi, op.key, vs, op.stream, op.pos, t0, TOP_PUT, false, false, pt.in_copying, d, false, put_ep});
        inflight++;
      } else {   // TOP_GET
        const int gs = router.OwnerForPut(op.key).shard;  // migration-aware point-read routing
        const int c = conn_of(gs, op.key);
        // [race empties] decided BEFORE the send: "not pending" means the PUT was acknowledged, so the server applied it first
        const bool racing = op.arg != 1 && gi < n_ord && ord_unacked->PendingBefore(op.key, gi);
        hdr[0] = OP_GET; memcpy(hdr + 1, &op.key, 8);
        if (!write_reap(c, hdr, 9)) { die("GET send", gi); break; }   // [send-reap]
        pend[c].push_back(Pend{gi, op.key, 0, op.stream, op.pos, t0, TOP_GET, op.arg == 1, false, false, gs, racing});
        inflight++;
      }
      if (inflight >= OPIPE && !reap_ready(0)) { die("reap (window full)", gi); break; }   // first what has arrived
      while (inflight >= OPIPE) { if (!reap(deepest())) { die("reap (window full)", gi); break; } }  // then block on the deepest
    }
    if (!dead) {
      if (!drain()) die("final drain", gi);   // drain before reporting
    }
    // every request whose ops have all completed is complete at the deadline (no more ops will come):
    // record the groups still waiting for "the stream's next request" (the last request of each stream)
    for (auto it = grp.begin(); it != grp.end();) {
      if (it->second.outstanding == 0) { auto cur = it++; grp_finish(cur); } else { ++it; }
    }
    if (dead) {
      fprintf(stderr, "[trace] ★ ordered worker %d DEAD at op %llu (%s failed; %d ops unanswered dropped): its streams are "
                      "skipped from here on -- cell is SUSPECT\n", w, (unsigned long long)dead_gi, dead_why, inflight);
      for (int c = 0; c < NC; c++)   // release the cutover barrier for in-flight COPYING-era writes
        for (auto& p : pend[c]) {
          if (p.kind == TOP_PUT && p.copying) mig_inflight.fetch_sub(1, std::memory_order_seq_cst);
          if (p.kind == TOP_PUT) put_slot_give(p.ep);   // [live arm barrier] abandoned: never block the arm
        }
      ord_dead.fetch_add(1, std::memory_order_relaxed);
      ord_dropped.fetch_add(lb.size() - lp, std::memory_order_relaxed);   // taken from the queue but never issued
      q.Stop();   // the dispatcher drops this worker's ops instead of blocking everybody
    }
    for (int c = 0; c < NC; c++) close(fd[c]);
    for (int s = 0; s < N; s++) if (retry_fd[s] >= 0) close(retry_fd[s]);
  };
  auto ord_dispatch = [&]() {
    // [B ramp 2026-10-21] per-worker staging: op indices are staged in file order and handed to a worker's queue 64 at a time
    // (every partial batch is flushed every 4,096 ops), so per-worker order is the file order and the dispatcher takes one
    // lock per 64 ops instead of one per op. `dispatched` counts ops already in a queue (staged ops are not yet visible).
    const uint64_t n_ord = trace_data->NOrdered();
    const int W = trace_workers;
    const size_t B = 64;
    std::vector<std::vector<uint64_t>> st(W);
    for (auto& v : st) v.reserve(B);
    uint64_t staged = 0;
    auto flush = [&](int w) -> bool {   // false = the deadline passed while waiting for room
      auto& v = st[w];
      if (v.empty()) return true;
      OrdQueue& q = *ordq[w];
      if (!q.PushBatch(v.data(), v.size(), deadline, &ord_stalls)) {
        if (!q.Stopped()) return false;
        ord_dropped.fetch_add(v.size(), std::memory_order_relaxed);   // a dead worker: its ops are dropped, the rest go on
      }
      staged -= v.size(); v.clear();
      return true;
    };
    bool go = true;
    for (uint64_t i = 0; go; i++) {
      if ((i & 255) == 0 && steady_clock::now() >= deadline) break;
      const TraceOp op = trace_data->OrderedAt(i % n_ord);
      const int w = TraceData::WorkerFor(op, W);
      if (op.op == TOP_PUT && i < n_ord) ord_unacked->Add(op.key, i);   // [race empties] before any later op can be sent
      st[w].push_back(i); staged++;
      if (st[w].size() >= B && !flush(w)) break;
      if ((i & 4095) == 4095)
        for (int x = 0; x < W; x++) if (!flush(x)) { go = false; break; }
      ord_dispatched.store(i + 1 - staged, std::memory_order_relaxed);
    }
    for (int x = 0; x < W && steady_clock::now() < deadline; x++) if (!flush(x)) break;
    for (auto& qq : ordq) qq->Stop();
  };

  std::cout << "mode=" << (mode == GroupMode::kHash ? "HASH" : "KEY-RANGE")
            << " shards=" << N << " workload=" << f.Str("workload", "regions")
            << " regions=" << num_regions << " key_space=" << key_space
            << " run_seconds=" << run_seconds << " put_threads=" << put_threads
            << " scan_threads=" << scan_threads << " get_threads=" << get_threads
            << " value=" << value_override << "B"
            << (value_override ? "" : " (per-op workload values)")
            << " load=" << (target_put_rate || target_scan_rate || target_get_rate ? "OPEN-LOOP" : "closed-loop")
            << " target_put_rate=" << target_put_rate << " target_scan_rate=" << target_scan_rate
            << " target_get_rate=" << target_get_rate << "\n";
  std::cout << "[mechanism] group_mode=" << (mode == GroupMode::kHash ? "hash" : "keyrange")
            << " transfer=" << transfer_s
            << "   (baselines G1-G4 = iter|sst + server keygroup_aligned_sst=0; "
               "G5 relink = transfer=relink + server keygroup_aligned_sst=1)\n";

  // ---- coordinator: kvrocks-style migration at migrate_at_s (plan §3) ----
  //   COPYING(copy+catch-up, owner=src) → FORBIDDEN(short cutover) → MOVED(flip) → src cleanup
  // [multi-mig] one migration of [P_LO,P_HI) -> shard P_DST at at_s seconds into the RUN. The legacy
  // single-migration call is run_migration(mig_lo, mig_hi, mig_dst, mig_at_s) — identical behavior.
  bool migration_aborted = false;  // do not replay an aborted buffer into another plan entry
  // [OMG design] Migration Module (docs/DESIGN.md §2): one migration, steps ①–⑦ (stop-and-go or live).
  auto run_migration = [&](uint64_t P_LO, uint64_t P_HI, int P_DST, double at_s) {
    std::this_thread::sleep_until(start + duration_cast<steady_clock::duration>(duration<double>(at_s)));
    if (steady_clock::now() >= deadline) return;
    trace_status_line();  // [trace-replay 2026-10-17] the trace position at the trigger (no-op unless trace)
    auto m = std::make_shared<Mig>();
    m->src = mig_src; m->dst = P_DST; m->state = MIG_COPYING;
    if (mode == GroupMode::kKeyRange) { m->is_range = true; m->lo = P_LO; m->hi = P_HI; }
    else { m->is_range = false; m->bucket_B = mig_bucket_B; m->buckets = mig_buckets; }
    auto t_start = steady_clock::now();
    // Capture this beside t_start, before potentially slow HDFS/JVM setup.
    long long t_start_epoch_ms = duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::unique_ptr<migration::MigrationLogMeasurement> migration_log;
    if (migration_log_enabled) {
      migration_log = std::make_unique<migration::MigrationLogMeasurement>(
          migration_log_mode, migration_log_sync, migration_log_root,
          mig_src, P_DST, P_LO, P_HI, t_start, &migration_log_reports);
    }
    migration::MigrationLogPublishGuard migration_log_guard{migration_log.get()};
    if (migration_log && (!migration_log->Open() || !migration_log->Record("BEGIN", true))) {
      migration_aborted = true;
      fprintf(stderr, "[migration-log] open/BEGIN failed: %s; run INVALID\n",
              migration_log->report.error.c_str());
      return;  // no pause, export or routing change has occurred
    }
    // Legacy local diagnostic transitions (not a durable recovery journal).
    std::string logp = f.Str("migrate_log", "migrate_state.log");
    auto log_state = [&](const char* s) {
      std::ofstream lf(logp, std::ios::app);
      lf << s << " src=" << mig_src << " dst=" << P_DST << " mode="
         << (mode == GroupMode::kHash ? "hash" : "keyrange") << " kg=" << P_LO << ":" << P_HI
         << " transfer=" << transfer_s << "\n";
    };
    // [migphase] absolute wall-clock anchor for t_start, so the coordinator's phase boundaries can be
    // laid over the servers' migphase_s*.csv rows (which carry epoch_ms) on ONE time axis.
    if (mig_transfer == XFER_RELINK && !g_relink_catchup) m->state = MIG_RELINK_WINDOW;  // relink: writes->dst, reads double-read ([relink catch-up] stays COPYING)
    if (g_copy_double_read && mig_transfer != XFER_RELINK) m->state = MIG_RELINK_WINDOW;   // [double-read copies] ownership first for the whole copy

    // ── [stopgo §26] enter the stop — PER-FAMILY pause ordering (review-confirmed) ────────────
    //  · RELINK pauses dst BEFORE the arm publish: every redirected group write then PENDS at dst
    //    and applies only after resume, with a real seqno > gsn_base (GETSEQ below reads a dst that
    //    is quiesced and stays quiesced). Pausing dst after the publish left a window where
    //    redirects applied at dst with seqno <= gsn_base and were then SHADOWED by the
    //    memtable-extract SST registered at gsn_base — acked updates silently reverted.
    //  · BASELINES arm first, then run a put-pipeline QUIESCE while BOTH servers are still live
    //    (workers reclaim their outstanding acks => every pre-arm write is applied at src and will
    //    be in the export snapshot), then pause src, then dst. Pausing before the quiesce would
    //    park pre-arm writes (up to PUT_PIPE/thread deep in src's socket under write-stall)
    //    unprocessed — they'd apply after resume on a range src no longer owns = lost updates.
    //    Post-arm sends need no quiesce: COPYING buffers them into MigBuffer. Relink skips the
    //    quiesce (its workers block on dst-pended acks and could never all report) and uses a
    //    100ms settle instead — its group inflow to src stops AT the arm (redirect), so src only
    //    has the pre-arm tail to chew. Residual: pre-arm writes parked under an active write-stall
    //    — same exposure class live relink already has at its memtable extract; the server logs
    //    the parked count at the pause ack so the residual is observable per run.
    //  · Both control conns get SO_RCVTIMEO=stopgo_watchdog_s (§26 #8 coordinator watchdog): a
    //    wedged export FAILS the ReadN instead of freezing both paused servers forever; the abort
    //    helper resumes via FRESH conns (sfd/dfd may be stuck mid-RPC server-side; OP_RESUME is
    //    accepted from any conn).
    // Live mode: this whole block is skipped; the publish and the sfd/dfd connects happen exactly
    // where they always did (bit-identical).
    int sfd = -1, dfd = -1;
    auto send_ctl = [&](int fd, uint8_t op8) {  // one OP_PAUSE / OP_RESUME round trip
      uint8_t st = 1;
      return fd >= 0 && WriteN(fd, &op8, 1) && ReadN(fd, &st, 1) && st == 0;
    };
    auto try_connect = [&](int sh) {  // single-attempt, non-exiting (for the abort helper)
      sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons((uint16_t)shards[sh]->port);
      if (inet_pton(AF_INET, shards[sh]->host.c_str(), &a.sin_addr) != 1) return -1;
      int fd = socket(AF_INET, SOCK_STREAM, 0);
      timeval tv{10, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      if (connect(fd, (sockaddr*)&a, sizeof(a)) != 0) { close(fd); return -1; }
      return fd;
    };
    auto t_pause0 = t_start, t_quiesced = t_start, t_paused = t_start, t_resume = t_start;
    bool stop_resume_ok = true;
    // [stopgo settle 2026-09-18] dst compaction-drain wait inside the window (stopgo_settle only)
    auto t_settle0 = t_start, t_settle1 = t_start;
    bool stop_settle_ok = true;
    uint64_t settle_last_pending = 0; uint32_t settle_last_l0 = 0;  // dst's final probe, logged
    // [stopgo §26 #8] abort helper: resume BOTH servers on FRESH conns (sfd/dfd may be wedged
    // mid-export and their server threads not reading), re-anchor the open-loop schedules so the
    // abort doesn't burst the backlog, revert routing. Ownership stays at src — no data loss.
    // [own-before-add 2026-10-10] the resume+re-anchor half of stopgo_abort, split out so the
    // pin-holding abort below can resume paused servers WITHOUT closing dfd. Same statements, same
    // order as before — stopgo_abort's behavior is unchanged.
    auto stopgo_resume_fresh = [&]() {
      for (int sh : {mig_src, P_DST}) {
        int rfd = try_connect(sh);
        if (rfd >= 0) {
          send_ctl(rfd, OP_RESUME);
          close(rfd);
        } else
          fprintf(stderr, "[stopgo] ★WARN abort-resume: cannot reach shard %d\n", sh);
      }
      { int64_t sh = (int64_t)duration_cast<microseconds>(steady_clock::now() - t_pause0).count();
        sched_shift_us.store(sh, std::memory_order_relaxed);
        if (stopgo_reads_paused) sched_shift_rd_us.store(sh, std::memory_order_relaxed);
      }  // §26.5
    };
    auto stopgo_abort = [&](const char* tag) {
      migration_aborted = true;
      fprintf(stderr, "[stopgo] ★ABORT (%s) — resuming both servers via fresh conns, reverting to "
                      "normal routing (ownership stays at src)\n", tag);
      stopgo_resume_fresh();
      log_state(tag);
      router.MigPublish(std::make_shared<Mig>());  // MIG_NONE -> normal routing
      if (sfd >= 0) close(sfd);
      if (dfd >= 0) close(dfd);
    };
    auto copy_abort = [&](const char* tag) {
      migration_aborted = true;
      fprintf(stderr, "[mig] ABORTING migration (%s) — ownership stays at src\n", tag);
      if (stopgo) {
        stopgo_abort(tag);
        return;
      }
      log_state(tag);
      router.MigPublish(std::make_shared<Mig>());
      if (sfd >= 0) close(sfd);
      if (dfd >= 0) close(dfd);  // releases the destination's uncommitted import pin
    };
    // [own-before-add 2026-10-10] abort that KEEPS the dst import pin. For the two failures where the
    // dst may already hold the group's only copy and nothing can be rolled back — (a) a relink export
    // that failed after OP_MIG_EXPORT went out (lost reply, or st!=0: in rename mode the src fails
    // AFTER the dst registered and renamed the files; a lost register ack fails it after the dst may
    // have applied the batch), (b) a dst SETOWN(1) that is not acknowledged after the retry (relink:
    // the src L1+ is already detached inside the export; copies: a flip would route every group read
    // to a dst that refuses them) — closing dfd would release the pin and let the dst's next local
    // compaction reclaim the registered files, so: dfd stays OPEN until process exit (the pin dies
    // with the coordinator), no MOVED publish, no src SETOWN(0) (src keeps ownership), run INVALID.
    // Loud: a ★ line names the cause; '[mig] ABORTING migration' is what migration_validity_gate
    // greps. stopgo: both servers may be paused — they are resumed on fresh conns exactly as
    // stopgo_abort does, or every pended worker would wait forever (run = corpse).
    // Routing: MIG_NONE for every mechanism. Copies: a put worker parked on FORBIDDEN spins with no
    // deadline (see the frozen loop in put_worker) and the src still owns and holds everything.
    // Relink (stayed in RELINK_WINDOW until 10-10): the src still OWNS the group, so a group PUT
    // routed to it after the abort is acknowledged by its owner and survives, whereas under
    // RELINK_WINDOW every further group PUT is acknowledged by a dst that is pinned but never owned
    // and is reclaimed when the pin dies at exit. Reads are no worse: a RELINK_WINDOW GET went dst
    // (read gate, st=1) -> RepairRelinkGetMiss -> src anyway, so once the src detached its L1+
    // inside the export an L1+-only key misses under either routing (the one case RELINK_WINDOW
    // served better -- a SETOWN(1) whose ACK was lost but which the dst applied -- is not
    // distinguishable here). The dst copy stays pinned on the open dfd regardless of routing,
    // reachable by an operator SETOWN(1). Group writes the dst acknowledged inside the window
    // BEFORE the abort exist only in the unowned dst and are lost either way -- the run is INVALID
    // and must be discarded.
    auto pin_hold_abort = [&](const char* tag, const char* why, const char* journal_error) {
      migration_aborted = true;
      fprintf(stderr, "[mig] ★%s\n", why);
      fprintf(stderr, "[mig] ABORTING migration (%s) — no MOVED publish, src keeps ownership (no SETOWN(0)); "
                      "dst control conn stays OPEN so the import pin holds until exit; run INVALID\n", tag);
      if (migration_log) migration_log->report.error = journal_error;
      log_state(tag);
      if (stopgo) stopgo_resume_fresh();
      router.MigPublish(std::make_shared<Mig>());  // MIG_NONE: the src (still the owner) serves and absorbs g
      if (sfd >= 0) { close(sfd); sfd = -1; }
      // dfd deliberately NOT closed.
    };
    // [own-before-add 2026-10-10] OP_MIG_SETOWN add=1 -> dst (relink: early gain right after the
    // export; copies: the final gain at cutover), retried ONCE on a fresh conn (OwnDelta is
    // connection-independent; the pin stays on dfd). A gain still unacknowledged after the retry is
    // FATAL in every run, journal on or off — until 10-10 a relink nack was silently ignored unless
    // --migration_log was set, and the flip + src SETOWN(0) then proceeded, leaving the range owned by
    // nobody (the dst filter reclaims the relinked files once dfd closes). See pin_hold_abort.
    auto setown_dst_gain = [&](const char* tag) {
      std::string msg; msg.push_back((char)OP_MIG_SETOWN); msg.push_back(1); AppendGroup(msg, *m);
      uint8_t st = 1;
      bool ok = WriteN(dfd, msg.data(), msg.size()) && ReadN(dfd, &st, 1) && st == 0;
      if (!ok) {
        fprintf(stderr, "[mig] ★WARN dst SETOWN(1) not acknowledged (st=%d) — retrying once on a fresh conn\n", st);
        int rfd = try_connect(P_DST);
        if (rfd >= 0) {
          st = 1;
          ok = WriteN(rfd, msg.data(), msg.size()) && ReadN(rfd, &st, 1) && st == 0;
          close(rfd);
        }
      }
      if (!ok) {
        char why[192];
        snprintf(why, sizeof why, "SETOWN_DST_FAILED (%s): destination did not acknowledge ownership "
                                  "gain (st=%d) after one retry on a fresh conn", tag, st);
        pin_hold_abort(tag, why, "destination ownership gain was not acknowledged");
      }
      return ok;
    };
    if (stopgo) {
      sfd = Connect(shards[mig_src]->host, shards[mig_src]->port);
      dfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
      timeval wtv{(long)stopgo_watchdog_s, 0};  // §26 #8: a wedge fails ReadN -> abort path
      setsockopt(sfd, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
      setsockopt(dfd, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
    }

    // ── [own-before-add 2026-10-10] OP_MIG_PREPARE (29) is the FIRST wire op of EVERY migration ──
    //  Own-before-add for every mechanism: pin the incoming group at the dst (ImportGuard::Begin ->
    //  BeginImport: Retained() without Owned()) before any group byte can reach it — relink: the
    //  redirected writes after the arm, the OP 23 memtable block and the register batch inside the
    //  export; copies: the export stream and the catch-up PUTs. Retention only: dst reads of the
    //  group are refused (read gate) until SETOWN(1). Until 10-10 relink skipped PREPARE
    //  (`mig_transfer != XFER_RELINK`), so the dst's absorption compactions, scheduled synchronously
    //  by the register, ran the OwnershipFilter on unowned+unpinned keys in the register-end ->
    //  SETOWN(1) gap and physically dropped them (x4-scale 1010 run: empties tracked that gap).
    //  Placed BEFORE the stopgo dst pause, OP 28 and the arm: a PREPARE failure aborts before any
    //  pause/publish, and "pinned before anything" is literally true. The pin lives on THIS control
    //  conn (dfd): kept open through SETOWN(1) and closed only after the src SETOWN(0) at the end,
    //  on an abort that never applied SETOWN(1) (copy_abort/stopgo_abort), or — when the dst may hold
    //  the group's only copy — never by us (pin_hold_abort: the pin dies with the process).
    //  Live mode: dfd is connected here (was: lazily after the export) under a 10 s SO_RCVTIMEO so a
    //  dst that accepts but never answers aborts (ABORT_PREPARE_DST) instead of hanging the
    //  coordinator; the timeout is cleared right after the ack so the rest of the live path (catch-up
    //  acks, settle polls) keeps today's no-timeout behavior. stopgo keeps its watchdog on dfd.
    if (dfd < 0) {
      dfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
      timeval ptv{10, 0};
      setsockopt(dfd, SOL_SOCKET, SO_RCVTIMEO, &ptv, sizeof(ptv));
    }
    { std::string msg; msg.push_back((char)OP_MIG_PREPARE); AppendGroup(msg, *m);
      uint8_t st = 1;
      if (!WriteN(dfd, msg.data(), msg.size()) || !ReadN(dfd, &st, 1) || st != 0) {
        fprintf(stderr, "[mig] dst PREPARE (import pin) failed (st=%d)\n", st);
        copy_abort("ABORT_PREPARE_DST");
        return;
      }
      if (!stopgo) { timeval ztv{0, 0}; setsockopt(dfd, SOL_SOCKET, SO_RCVTIMEO, &ztv, sizeof(ztv)); }
    }
    auto t_prepare_dst = steady_clock::now();
    // [migphase] copies: zero-width marker (no OP 28); relink overwrites it after the reservation.
    steady_clock::time_point t_getseq = t_prepare_dst;

    if (stopgo && mig_transfer == XFER_RELINK) {  // relink: dst first, BEFORE the redirect arms
      t_pause0 = steady_clock::now();   // downtime clock starts at the first pause
      if (!send_ctl(dfd, OP_PAUSE)) { stopgo_abort("ABORT_PAUSE_DST"); return; }
    }

    // 0) relink (G5): preallocate the GSN layout BEFORE the redirect arms [block-seq 2026-09-25].
    //    [gsn window 2026-09-28] The dst RESERVES a fresh window of W seqnos above its current
    //    sequence (OP_MIG_GETSEQ_RELINK: one batch of W sentinel Deletes; wire.h OP 28) and replies
    //    [base][window_lo] with base = window_lo + W - 2 (top = base + 1 = the sentinel). Every write
    //    of the group that reaches the dst is then applied after the reservation (seqno > top),
    //    above the memtable block (seqno == base) and the relinked files (window_lo..base-1).
    //    Read after the arm (the pre-0925 order), a redirected write applied inside that one RTT got
    //    a seqno <= base and the older block/files shadowed it. The old OP 10 base (= the dst's
    //    latest seqno) shared a number with the dst's own latest write and was 0 on a never-written
    //    dst; see ExportRelink. If the dst is in a write stall the reservation WAITS (design decision:
    //    a stalled node takes no more load until it recovers) -- that wait sits in ph_getseq_rtt (the
    //    dst logs it as wait_ms + its P0_reserve migphase row), before the arm.
    //    FAIL CLOSED: a failed RPC or window_lo == 0 (the dst's failure reply) NEVER arms/publishes the
    //    redirect -- the migration aborts loudly and ownership stays at the source.
    //    (stopgo: OP_MIG_* is never gated, so the fresh conn works against a paused dst.)
    //    [own-before-add 2026-10-10] the dst is already PREPARE-pinned on dfd at this point.
    uint64_t gsn_base = 0, gsn_window_lo = 0;
    const bool dr_sst = g_copy_double_read && mig_transfer == XFER_SST_COPY;   // [double-read copies] sst_copy's window must precede the arm too
    if (mig_transfer == XFER_RELINK || dr_sst) {
      int gfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
      char gmsg[9]; size_t gml = 1; gmsg[0] = (char)OP_MIG_GETSEQ_RELINK;
      if (dr_sst) {   // [double-read copies] OP 32: an explicit slot count, enough for an L0-dump layout (one slot per file)
        gmsg[0] = (char)OP_MIG_GETSEQ_RELINK_N; const uint64_t want = kDrSstWindowSlots; memcpy(gmsg + 1, &want, 8); gml = 9;
      }
      uint64_t rep[2] = {0, 0};   // [base][window_lo]
      bool gok = false;
      if (gfd >= 0) { gok = WriteN(gfd, gmsg, gml) && ReadN(gfd, rep, sizeof(rep)); close(gfd); }
      gsn_base = rep[0]; gsn_window_lo = rep[1];
      t_getseq = steady_clock::now();  // [migphase] relink: 1 connect + 1 RTT (+ dst stall wait), BEFORE the arm
      // [own-before-add 2026-10-10] printed value == the CSV/journal key ph_getseq_rtt =
      // SEC(t_prepare_dst, t_getseq) (stopgo: + the dst OP_PAUSE RTT); measured from t_start it
      // also contained the journal Open()+BEGIN, the dst connect and the PREPARE RTT.
      fprintf(stderr, "[relink] GSN window: base=%llu window_lo=%llu (reserved at the dst before the arm; "
                      "getseq_rtt=%.3fs)\n",
              (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo,
              duration_cast<duration<double>>(t_getseq - t_prepare_dst).count());
      if (!gok || gsn_window_lo == 0 || gsn_base < gsn_window_lo) {
        fprintf(stderr, "[mig] ABORTING migration (GETSEQ_RELINK failed: rpc=%s base=%llu window_lo=%llu)"
                        " — redirect NOT armed, ownership stays at src\n",
                gok ? "ok" : "FAILED", (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);
        // stopgo: the dst was paused above -> resume both via fresh conns (stopgo_abort).
        // [own-before-add 2026-10-10] Live: nothing was published, but dfd IS open and carries the
        // dst's import pin — copy_abort closes it (pin released; the dst retains nothing it does
        // not own) and republishes MIG_NONE (a no-op here). Either way the run is INVALID: stops a
        // --migrate_plan, main prints the INVALID line and exits 2 ([integrate 2026-10-09]).
        copy_abort("ABORT_GETSEQ");
        return;
      }
    }

    if (g_copy_double_read && mig_transfer != XFER_RELINK) {   // [double-read copies 2026-10-30] the dst owns the group from the arm: it
      // serves what it has (its post-arm writes + what the copy has installed) and answers a miss with not-found, which the window
      // hop turns into a read at the source (frozen since the arm). Must precede the publish, or the first redirected GET of a key
      // just written here would be refused as unowned and "repaired" from the source with the old value.
      if (!setown_dst_gain("ABORT_SETOWN_DST_ARM")) return;
    }
    router.MigPublish(m);  // baselines COPYING: g writes→src + buffer; relink: redirect→dst (pended)
    log_state(m->state == MIG_RELINK_WINDOW ? "RELINK_WINDOW" : "COPYING");
    // [migphase] P0 Arm. This single atomic_store IS the whole arming step, and it is where the two
    // families diverge: baselines arm a BUFFER (COPYING → router buffers every g-write, which is what
    // later forces catchup + the FORBIDDEN barrier), relink arms a REDIRECT (writes go straight to
    // dst). Microseconds wide on both — a marker in the figure, never a band.
    // (stopgo: relink's t_arm additionally sits AFTER the dst pause — documented overlay in §10.)
    auto t_arm = steady_clock::now();

    if (stopgo) {
      if (mig_transfer != XFER_RELINK) {
        // baselines: put-pipeline quiesce with both servers live (see block comment above)
        if (stopgo_lift_stall) {   // [lift-at-arm] the src stops holding pre-arm PUTs in a write stall
          if (!send_ctl(sfd, OP_STOPGO_LIFT)) { stopgo_abort("ABORT_LIFT_SRC"); return; }
          fprintf(stderr, "[stopgo] lift-at-arm: src write-stall triggers lifted before the quiesce (%.3fs after the arm)\n",
                  duration_cast<duration<double>>(steady_clock::now() - t_arm).count());
        }
        stopgo_quiesce_req.store(1, std::memory_order_release);
        auto q0 = steady_clock::now();
        while (stopgo_quiesce_done.load(std::memory_order_acquire) < put_threads) {
          if (duration_cast<duration<double>>(steady_clock::now() - q0).count() > 30.0) {
            fprintf(stderr, "[stopgo] ★WATCHDOG pipeline quiesce stuck 30s (%d/%d reported) — "
                            "proceeding; pre-arm writes may be under-drained\n",
                    (int)stopgo_quiesce_done.load(std::memory_order_acquire), put_threads);
            break;
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        t_quiesced = steady_clock::now();
        t_pause0 = steady_clock::now();   // downtime clock: baselines' service stop starts here
        if (!send_ctl(sfd, OP_PAUSE)) { stopgo_abort("ABORT_PAUSE_SRC"); return; }
        if (!send_ctl(dfd, OP_PAUSE)) { stopgo_abort("ABORT_PAUSE_DST"); return; }
      } else {
        // relink: 100ms settle lets src chew the pre-arm tail (group inflow stopped at the arm)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        t_quiesced = steady_clock::now();
        if (!send_ctl(sfd, OP_PAUSE)) { stopgo_abort("ABORT_PAUSE_SRC"); return; }
      }
      stopgo_quiesce_req.store(0, std::memory_order_release);
      t_paused = steady_clock::now();
      fprintf(stderr, "[stopgo] src+dst PAUSED (enter-stop: quiesce/settle %.3fs, pause-drain %.3fs)"
                      " — all foreground ops pend until resume\n",
              duration_cast<duration<double>>(t_quiesced - t_arm).count(),
              duration_cast<duration<double>>(t_paused - t_pause0).count());
    }

    // [live arm barrier 2026-10-28] (see live_arm_barrier) every PUT routed before the publish above must be
    // acknowledged -- applied at the source -- before the export below makes the source take its snapshot.
    // Inside ph_connect_src (t_arm -> t_conn_src), so the 14-key partition is unchanged; booked apart as the
    // ph_live_arm_barrier overlay. A PUT that never comes back (dead conn) fails the watchdog instead of
    // hanging the migration: the run proceeds, flagged.
    double live_barrier_s = 0;
    long live_barrier_puts = 0;
    bool live_barrier_ok = true;
    if (live_arm_barrier) {
      const int old_ep = put_epoch.load(std::memory_order_seq_cst);
      put_epoch.store(old_ep ^ 1, std::memory_order_seq_cst);   // AFTER the publish: see live_arm_barrier
      live_barrier_puts = put_epoch_inflight[old_ep].load(std::memory_order_seq_cst);
      if (live_lift_barrier && live_barrier_puts > 0) {   // [live lift-barrier] let the parked pre-arm PUTs through now
        if (sfd < 0) sfd = Connect(shards[mig_src]->host, shards[mig_src]->port);   // live: the src ctl conn is opened below otherwise
        const bool lifted = sfd >= 0 && send_ctl(sfd, OP_STOPGO_LIFT);
        fprintf(stderr, "[mig] live lift-barrier: src stall triggers %s for %ld pre-arm PUT(s)\n", lifted ? "lifted" : "NOT lifted (OP 31 refused/failed)", live_barrier_puts);
      }
      const auto b0 = steady_clock::now();
      const double arm_wd = mig_barrier_watchdog_s > 0 ? mig_barrier_watchdog_s : 30.0;   // [barrier watchdog]
      while (put_epoch_inflight[old_ep].load(std::memory_order_seq_cst) > 0) {
        if (duration_cast<duration<double>>(steady_clock::now() - b0).count() > arm_wd) {
          live_barrier_ok = false;
          fprintf(stderr, "[mig] ★WATCHDOG live arm barrier stuck %.0fs (%ld of %ld pre-arm PUT(s) unacknowledged) — "
                          "proceeding; those writes may be missing at the destination, cell SUSPECT\n",
                  arm_wd, put_epoch_inflight[old_ep].load(std::memory_order_seq_cst), live_barrier_puts);
          break;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
      live_barrier_s = duration_cast<duration<double>>(steady_clock::now() - b0).count();
      fprintf(stderr, "[mig] live arm barrier: %ld PUT(s) in flight at the arm, %s in %.3fs "
                      "(before the export snapshot)\n",
              live_barrier_puts, live_barrier_ok ? "all acknowledged" : "NOT all acknowledged", live_barrier_s);
    }

    // [own-before-add 2026-10-10] PREPARE used to sit here (copies only, after the arm); it is now
    // the first wire op for every mechanism — see the block above the stopgo dst pause.

    if (migration_log && !migration_log->Record("EXPORT_REQUESTED", true, [&] {
          return "\"gsn_base\":" + std::to_string(gsn_base) +
                 ",\"gsn_window_lo\":" + std::to_string(gsn_window_lo) +
                 // [rename fix 2026-10-11] the mark a replay must refuse to re-execute (files moved)
                 std::string(relink_rename ? ",\"relink_mode\":\"rename\"" : "");
        })) {
      copy_abort("ABORT_MIGRATION_LOG_EXPORT_REQUESTED");
      return;
    }

    // 1) copy/relink src → dst (server-to-server). OP_MIG_EXPORT → src; blocks until done.
    if (sfd < 0) sfd = Connect(shards[mig_src]->host, shards[mig_src]->port);  // stopgo: pre-connected
    auto t_conn_src = steady_clock::now();
    bool export_ok = false, export_sent = false, export_replied = false, export_outcome_unknown = false;
    uint8_t export_st = 1;   // [rename fix 2026-10-11] the status byte, kept for the abort message (0/1/2)
    { std::string msg; msg.push_back((char)OP_MIG_EXPORT);
      AppendGroup(msg, *m);                                  // [kind][group] (range|bucketset)
      msg.push_back((char)(dr_sst ? XFER_SST_COPY_DR : mig_transfer));   // [double-read copies] DR sst_copy carries the window
      const std::string& dh = shards[P_DST]->host; uint16_t dhl = (uint16_t)dh.size();
      msg.append((const char*)&dhl, 2); msg.append(dh);
      uint16_t dpt = (uint16_t)shards[P_DST]->port; msg.append((const char*)&dpt, 2);
      // batch_kb slot: iter's payload batch, or sst_merged's chunk-buffer (mig_buffer_mb -> KB)
      uint32_t bk = (mig_transfer == XFER_SST_MERGED) ? (uint32_t)(mig_buffer_mb * 1024)
                                                      : mig_batch_kb;
      msg.append((const char*)&bk, 4);
      if (mig_transfer == XFER_RELINK || dr_sst) {  // relink GSN base + [gsn window 2026-09-28] window_lo; [double-read copies] DR sst_copy too
        msg.append((const char*)&gsn_base, 8);
        msg.append((const char*)&gsn_window_lo, 8);
      }
      // [own-before-add 2026-10-10] [rename fix 2026-10-11: contract made exact] four outcomes, told
      // apart for the relink abort decision below (wire.h OP_MIG_EXPORT):
      //   request NOT sent (WriteN false)   -> the src never ran ExportRelink: nothing registered;
      //   request sent, reply lost (ReadN false, incl. the stopgo watchdog) -> register state UNKNOWN;
      //   st == 2 (rename mode only)        -> the src sent the batch-register request and lost its
      //      ack: the dst may hold the ONLY copy of the renamed files (register state unknown);
      //   st == 1                           -> the src failed with nothing in the dst MANIFEST (in
      //      place: lossless; rename: a failed rename-BACK can still strand files at dst/<num>.sst,
      //      which the dst reports as ★RENAME_INVALID). A rename-mode src-drop failure AFTER the
      //      dst's ack is NOT an st!=0: the src answers st=0 + ★RENAME_INVALID and the migration
      //      completes (the dst owns every byte it holds; run_group's rename gate invalidates the cell).
      //   Only the first outcome releases the dst pin; every other one keeps it (see below).
      export_sent = WriteN(sfd, msg.data(), msg.size());
      export_replied = export_sent && ReadN(sfd, &export_st, 1);
      export_ok = export_replied && export_st == 0;
      export_outcome_unknown = mig_transfer == XFER_RELINK && export_sent && !export_ok;
      if (!export_ok) fprintf(stderr, "[mig] EXPORT failed (st=%d%s)\n", export_st,
                              !export_sent ? ", transport: request not sent"
                              : !export_replied ? ", transport: no reply"
                              : export_st == 2 ? ", rename mode: register ack lost at the src" : ""); }
    // [migphase] end of the blocking export RPC. For iter/sst/sst_all this ONE call contains
    // P1+P2+P3 for the whole payload (the server's migphase rows break it apart); for relink it is
    // P1_classify + one register RPC. Split out from t_export so NotifyLink isn't charged to it.
    auto t_export_ack = steady_clock::now();
    // [relink/Storage-CP] RELINK commit point: src has registered each relinked file at dst
    // (OP_MIG_RELINK_REG). It returns the relinked paths after the status byte (RELINK ONLY; iter/
    // sst append nothing => baseline wire unchanged). The coordinator (= CP) NotifyLink's each so
    // procp bumps the shared-file refcount (refcount 1->2: src+dst). Gated on the relink path +
    // a non-empty --storage_cp_addr, so baselines G1-G4 and iter/sst migrations are unaffected.
    std::vector<std::string> relinked_paths;
    if (mig_transfer == XFER_RELINK && export_ok) {
      uint32_t cnt = 0;
      bool rok = ReadN(sfd, &cnt, 4);
      for (uint32_t i = 0; rok && i < cnt; i++) {
        uint16_t pl = 0;
        if (!ReadN(sfd, &pl, 2)) { rok = false; break; }
        std::string p(pl, '\0');
        if (pl && !ReadN(sfd, &p[0], pl)) { rok = false; break; }
        relinked_paths.push_back(std::move(p));
      }
      if (!rok) {
        // [own-before-add 2026-10-10] INVALID in every run, journal on or off (was: only under
        // --migration_log, so a journal-off run with a truncated inventory flipped, dropped the src
        // and logged DONE although the coordinator never NotifyLink'ed the relinked files).
        // EXPORT already changed source/destination state: the flip and the src SETOWN(0) still
        // proceed (no speculative rollback); the measurement is just not valid -- main exits 2
        // and the journal-off tail below withholds DONE.
        fprintf(stderr, "[relink] ★ incomplete SST inventory after successful EXPORT (failed to read the "
                        "relinked path list from the src ack) -- run INVALID\n");
        migration_aborted = true;
        if (migration_log) migration_log->report.error = "incomplete SST inventory after successful EXPORT";
      }
      else StorageNotifyLink(storage_cp_addr, relinked_paths, (uint32_t)P_DST);  // refcount++
      // [rename fix 2026-10-11] mode skew: a rename-mode export shares nothing and returns an EMPTY
      // path list (the dst is the sole owner), so paths here mean the servers ran the IN-PLACE relink
      // under a coordinator launched for rename (no --storage_cp_addr => no NotifyLink => the shared
      // files are unprotected at the CP) -- the cell is not a rename measurement. INVALID exactly
      // like the truncated inventory above: the export already changed both nodes, so the flip and
      // the src SETOWN(0) still proceed (the in-place protocol that actually ran is lossless) and
      // main exits 2 (no DONE). Unreachable through run/run_group.sh (one MIG_RELINK_MODE feeds the
      // servers' env and this option); reachable from a manual launch.
      if (rok && relink_rename && !relinked_paths.empty()) {
        fprintf(stderr, "[relink] ★RELINK_MODE_SKEW: coordinator relink_mode=rename but the src returned %zu "
                        "shared path(s) (the servers ran the in-place relink; nobody NotifyLink'ed them) -- "
                        "run INVALID\n", relinked_paths.size());
        migration_aborted = true;
        if (migration_log) migration_log->report.error = "relink mode skew: rename coordinator received shared paths";
      }
    }
    if (!export_ok) {  // [fix] abort: do NOT flip; ownership stays at src
      // [own-before-add 2026-10-10] relink: ANY export failure after the request went out keeps the
      // dst import pin. Only a request that was never sent proves nothing was registered. A lost
      // reply tells us nothing; st=2 ([rename fix 2026-10-10], rename mode) says the src lost the
      // register ack after the request went out, so the dst may already hold the group's ONLY
      // physical copy, unowned: closing dfd would release the pin, its next local absorption
      // compaction (OwnershipFilter) would drop every group key, and the src MANIFEST names paths
      // that no longer exist -- neither node could serve the data. st=1 is lossless at the dst
      // MANIFEST level (in place always; rename: nothing registered, though a failed rename-back can
      // strand files at dst/<num>.sst, which the dst's ★RENAME_INVALID line reports). The run is
      // INVALID either way and the coordinator exits, so holding the pin on a lossless st=1 costs
      // nothing (pin_hold_abort). [rename fix 2026-10-11] A rename-mode src-drop failure after the
      // dst's ack no longer reaches this branch: the src acks st=0 with a ★RENAME_INVALID marker and
      // the migration completes with the dst as owner (the earlier 'return false -> st=1' is gone).
      if (export_outcome_unknown) {
        char why[384];
        snprintf(why, sizeof why, "%s: %s; dst import pin kept",
                 !export_replied ? "EXPORT_TRANSPORT_LOST (request sent, no reply)"
                 : export_st == 2 ? "EXPORT_REJECTED (st=2)" : "EXPORT_REJECTED (st=1)",
                 !export_replied ? "the register state at the dst is unknown (the src may have sent the batch)"
                 : export_st == 2 ? "rename mode: the src lost the batch-register ack, the dst may hold the only copy"
                                  : "nothing is registered in the dst MANIFEST (the pin costs nothing; rename: a "
                                    "failed rename-back may have stranded files at the dst, see its log)");
        pin_hold_abort("ABORT_EXPORT_PIN_HELD", why,
                       !export_replied ? "relink EXPORT transport failure after request; register state unknown"
                       : export_st == 2 ? "relink EXPORT st=2: register ack lost at the source; register state unknown"
                                        : "relink EXPORT rejected by the source after the request; nothing registered");
        return;
      }
      // Copies (src still owns and holds everything), and a relink whose request never left
      // (nothing registered, src still owns): copy_abort. [rename fix 2026-10-11] "lossless" is about
      // the src's data: in live mode the group writes redirected to the pinned dst between the arm
      // and this abort were acked by the dst only and are reclaimed with the pin (the run is
      // INVALID and must be discarded, exactly like the pin-held aborts above).
      // [stopgo] the abort path MUST resume, or every worker stays pended at the servers forever
      // (run collected as a corpse). stopgo_abort uses FRESH conns (a wedged/timed-out export means
      // sfd's server thread may not be reading), republishes MIG_NONE, and re-anchors schedules.
      copy_abort("ABORT_EXPORT");
      return;
    }
    if (migration_log && !migration_aborted && !migration_log->Record("EXPORT_COMPLETED", false, [&] {
          std::string detail = "\"gsn_base\":" + std::to_string(gsn_base) +
                               ",\"gsn_window_lo\":" + std::to_string(gsn_window_lo) + ",\"sst_paths\":[";
          for (size_t i = 0; i < relinked_paths.size(); ++i) {
            if (i) detail += ',';
            detail += migration::LogJsonString(relinked_paths[i]);
          }
          // [rename fix 2026-10-11] sst_paths=[] is the rename signature; the mode rides along too
          return detail + ']' + std::string(relink_rename ? ",\"relink_mode\":\"rename\"" : "");
        })) {
      migration_aborted = true;  // finish normal flip/resume/cleanup after applied export
    }
    auto t_export = steady_clock::now();  // [measure ①] export/relink done

    // [own-before-add 2026-10-10] already connected at migration start (PREPARE) in every mode; kept
    // as a no-op so t_conn_dst / ph_connect_dst keep their slot in the partition (now ~0).
    if (dfd < 0) dfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
    auto t_conn_dst = steady_clock::now();
    // RELINK: the import pin (PREPARE, migration start) already retains the group at the dst;
    // SETOWN(1) here makes it readable there (read gate off for the group). Copies keep the pin
    // through catch-up and grant ownership only at cutover. [own-before-add 2026-10-10] a nack is
    // fatal in every run (was: ignored unless --migration_log) — setown_dst_gain / pin_hold_abort.
    if (mig_transfer == XFER_RELINK && !g_relink_catchup) {   // [relink catch-up] ownership only at the cutover, like the copies
      if (!setown_dst_gain("ABORT_SETOWN_DST_EARLY")) return;
    }
    auto t_setown_early = steady_clock::now();  // [migphase] relink-only early dst gain

    // 2) catch-up + 3) cutover barrier — BASELINES ONLY (iter/sst). RELINK never buffered (group writes
    //    went straight to dst via MIG_RELINK_WINDOW) and dst already gained g early (above), so it skips
    //    straight to the flip: nothing to drain, no FORBIDDEN freeze, no in-flight barrier => non-stop,
    //    zero cutover stall. (catchup/cutover_barrier phases become ~0 for relink.)
    auto t_catchup = t_export, t_cut = t_export;
    // [migphase] the fine-grained chain starts where the coarse one left off (t_setown_early), so
    // arm→src-drop partitions EXACTLY with no gap and no double-count. The legacy t_catchup/t_cut
    // above keep their old base (t_export) so the 4 original breakdown keys are unchanged.
    auto t_cu = t_setown_early, t_cb = t_setown_early, t_drain = t_setown_early,
         t_setown_dst = t_setown_early;
    // [catch-up pipeline 2026-09-19] catch-up accounting -> breakdown keys catchup_rounds/keys/mb/converged,
    // final_drain_keys (appended after the partition keys; zero for relink).
    int cu_rounds = 0; uint64_t cu_keys = 0, cu_bytes = 0, fd_keys = 0; bool cu_converged = true; double cu_secs = 0;
    if ((mig_transfer != XFER_RELINK && !g_copy_double_read) || (mig_transfer == XFER_RELINK && g_relink_catchup)) {   // [relink catch-up 2026-10-30]
      // relink joins the copies' protocol; [double-read copies] a DR copy skips this: ownership moved at the arm, nothing was buffered
      // catch-up: replay buffered increments → dst until backlog < seq_gap_limit (kvrocks), W in flight,
      // optionally capped at catchup_max_s (then the cutover's final drain moves the rest under FORBIDDEN)
      auto cu_t0 = steady_clock::now(); size_t backlog = 0;
      for (; cu_rounds < 200; ) {
        auto batch = migbuf.Drain(); cu_rounds++; cu_keys += batch.size();
        size_t bad = SendPutBatch(dfd, batch, catchup_pipe, &cu_bytes);
        if (bad) {
          fprintf(stderr, "[mig] catch-up round %d: %zu PUT(s) failed\n", cu_rounds, bad);
          copy_abort("ABORT_CATCHUP");
          return;
        }
        backlog = migbuf.Size();
        cu_secs = duration_cast<duration<double>>(steady_clock::now() - cu_t0).count();
        if (backlog < mig_gap) break;
        if (catchup_max_s > 0 && cu_secs >= catchup_max_s) { cu_converged = false; break; }
      }
      if (cu_rounds >= 200 && backlog >= mig_gap) cu_converged = false;
      fprintf(stderr, "[mig] catch-up: rounds=%d replayed=%llu keys / %.0f MB in %.1fs (W=%d) converged=%d backlog=%zu%s\n",
              cu_rounds, (unsigned long long)cu_keys, cu_bytes / 1e6, cu_secs, catchup_pipe, (int)cu_converged, backlog,
              cu_converged ? "" : " -> cutover moves the rest under FORBIDDEN");
      t_catchup = t_cu = steady_clock::now();  // [measure ①] catch-up drained
      // cutover: FORBIDDEN → BARRIER(wait in-flight COPYING writes) → final drain → dst gains g (before flip).
      { auto fb = std::make_shared<Mig>(*m); fb->state = MIG_FORBIDDEN; router.MigPublish(fb); }
      log_state("FORBIDDEN");
      // A timed-out barrier cannot authorize cutover while source writes are still in flight.
      // Abort the copy and leave routing at the source instead of publishing incomplete data.
      // [stopgo §26] the barrier is SKIPPED: COPYING-era acks are PENDING at the paused src and
      // cannot arrive until OP_RESUME, so waiting on them here is a structural deadlock (the 60s
      // watchdog would fire every run and pollute the breakdown). Correctness holds without it:
      // every COPYING-era g-write entered MigBuffer BEFORE it was sent (router in_copying path),
      // so the final drain below replays it to dst; the pended src copy that applies after resume
      // is a stranded duplicate on a range src no longer owns (OwnershipFilter reclaims it). The
      // 50ms settle covers the µs window of a worker between its in_copying re-check and
      // migbuf.Put — after the FORBIDDEN publish no new g-write enters the buffer.
      if (!stopgo) {
        auto bt0 = steady_clock::now();
        const double cut_wd = mig_barrier_watchdog_s > 0 ? mig_barrier_watchdog_s : 60.0;   // [barrier watchdog]
        if (live_lift_barrier && mig_inflight.load(std::memory_order_seq_cst) > 0) {   // [live lift-barrier] same at the cutover
          const bool lifted = sfd >= 0 && send_ctl(sfd, OP_STOPGO_LIFT);
          fprintf(stderr, "[mig] live lift-barrier: src stall triggers %s for %ld in-flight COPYING-era PUT(s) at the cutover\n",
                  lifted ? "lifted" : "NOT lifted (OP 31 refused/failed)", mig_inflight.load(std::memory_order_seq_cst));
        }
        while (mig_inflight.load(std::memory_order_seq_cst) > 0) {  // barrier: no g-write mid-flight
          if (duration_cast<duration<double>>(steady_clock::now() - bt0).count() >= cut_wd) {
            fprintf(stderr,
                    "[mig] ★WATCHDOG cutover barrier stuck %.0fs with mig_inflight=%ld "
                    "— aborting migration\n",
                    cut_wd, mig_inflight.load(std::memory_order_seq_cst));
            copy_abort("ABORT_CUTOVER_BARRIER");
            return;
          }
          std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));  // [stopgo] settle (see above)
      }
      t_cut = t_cb = steady_clock::now();
      {
        auto batch = migbuf.Drain();
        fd_keys += batch.size();
        if (SendPutBatch(dfd, batch, catchup_pipe, nullptr)) {
          copy_abort("ABORT_FINAL_DRAIN");
          return;
        }
      }
      if (stopgo && migbuf.Size() > 0) {
        // [stopgo spec §10] buffer-empty-after-final-drain assert: with FORBIDDEN published and the
        // settle elapsed nothing may still be feeding the buffer. Loud + one more drain, so a
        // violation is visible in run.log rather than a silent lost update.
        fprintf(stderr, "[stopgo] ★WARN MigBuffer non-empty after final drain (%zu) — draining again\n",
                migbuf.Size());
        auto batch = migbuf.Drain(); fd_keys += batch.size();
        if (SendPutBatch(dfd, batch, catchup_pipe, nullptr)) {
          copy_abort("ABORT_FINAL_DRAIN");
          return;
        }
      }
      t_drain = steady_clock::now();
      // dst: gain (before flip); pin remains held until this control connection closes.
      // [own-before-add 2026-10-10] one retry on a fresh conn, then fatal with the pin held
      // (was: copy_abort, which closed dfd and let the dst reclaim the copied data).
      if (!setown_dst_gain("ABORT_SETOWN_DST")) return;
      t_setown_dst = steady_clock::now();
    }
    if (stopgo && mig_transfer != XFER_RELINK) {
      // last-chance MigBuffer drain at the final possible moment (dfd still privileged): closes
      // the pathological schedule where a worker passed its in_copying re-check before FORBIDDEN
      // but was preempted past the settle + final drain. Loud — anything here means settle lost.
      auto late = migbuf.Drain();
      if (!late.empty()) {
        fprintf(stderr, "[stopgo] ★WARN %zu late-buffered write(s) drained pre-resume\n",
                late.size());
        if (SendPutBatch(dfd, late, catchup_pipe, nullptr)) {
          copy_abort("ABORT_LATE_DRAIN");
          return;
        }
      }
    }
    if (migration_log && !migration_aborted && !migration_log->Record("ROUTE_SWITCH_INTENT", true)) {
      migration_aborted = true;  // no recovery implemented; complete the existing normal path
    }
    { auto mv = std::make_shared<Mig>(*m); mv->state = MIG_MOVED; router.MigPublish(mv); }       // flip
    log_state("MOVED");
    auto t_flip = steady_clock::now();
    if (migration_log) {
      migration_log->report.route = t_flip;
      // After the flip, never revert routing merely because measurement I/O
      // fails. Complete the existing normal cleanup and mark this run invalid.
      if (!migration_aborted && !migration_log->Record("ROUTE_PUBLISHED", false)) migration_aborted = true;
    }
    if (stopgo) {
      // [stopgo] P3 boundary NOW (live stores it after the breakdown build; in stopgo that would sit
      // past the resume + drop delay, mis-classifying the first ~5s of post-resume ops as phase 0).
      // The later live store writes the identical value — idempotent, live path untouched.
      // [stopgo settle 2026-09-18] the t_flip anchor rests on "resume follows the flip within 2
      // RTTs". The settle breaks that premise (minutes of dst compaction drain between flip and
      // resume), so with the settle on the P3 boundary moves to t_resume: it is stored AFTER the
      // resume below (mig_end_s stays -1 => phase 0 until then, so GET/SCAN served during the drain
      // in scope=write, and the parked ops released at resume in scope=all, stay in-window instead
      // of polluting the P3 histograms). Off path: store here as before, byte-identical.
      if (!stopgo_settle)
        mig_end_s.store(duration_cast<duration<double>>(t_flip - start).count(),
                        std::memory_order_relaxed);
      // [stopgo §26] resume BOTH servers right after the flip and BEFORE the src ownership drop:
      // scans that pended at src during the window were routed pre-flip (their targets include
      // src), and they execute at resume — src must still Own() the group then, or its read-time
      // filter returns a hole. The drop is only lazy-cleanup enablement, so it can wait
      // stopgo_drop_delay_s below. (ph_setown_src_drop absorbs the resume+delay in stopgo — the
      // 14-key exact partition of [t_start, t_srcdrop] still holds; ph_stop_* are OVERLAYS.)
      // [stopgo settle 2026-09-18] hold the resume until the dst has digested what the transfer
      // installed. Sits AFTER the last-chance drain (dst's data is complete — nothing more will be
      // added inside the window) and BEFORE the re-anchor shift + OP_RESUME, so BOTH the headline
      // ph_stop_window = SEC(t_pause0, t_resume) and the open-loop schedule shift include the drain
      // automatically (no change to the resume code below). Compaction is remote (procp -> CSA) and
      // keeps running while the shard is paused, so the debt really does drain inside the window.
      // Applies to every transfer incl. relink (its settle is expected ~0 — the contrast is the
      // point). Polled on dfd (still open + privileged; OP_MIG_SETTLE is never gated anyway). The
      // SO_RCVTIMEO watchdog is per-ReadN, so a 1 s poll cadence cannot trip it; only a dead/wedged
      // dst fails a poll, and that must NOT abort the migration — the data is already installed —
      // it just ends the settle early (stop_settle_ok=0 => flag the window, still resume).
      if (stopgo && stopgo_settle) {
        t_settle0 = steady_clock::now();
        uint64_t quiet = 0; double last_log = -10.0;
        fprintf(stderr, "[stopgo] settle: waiting for dst compaction drain (quiet x%llu, max %.0fs)\n",
                (unsigned long long)stopgo_settle_quiet, stopgo_settle_max_s);
        while (true) {
          uint8_t op8 = OP_MIG_SETTLE, st = 1; char rb[20];
          if (!WriteN(dfd, &op8, 1) || !ReadN(dfd, &st, 1) || !ReadN(dfd, rb, sizeof rb)) {
            fprintf(stderr, "[stopgo] ★WARN settle probe failed (dst conn dead/watchdog) — "
                            "ending settle early, proceeding to resume\n");
            stop_settle_ok = false; break;
          }
          uint64_t pending; uint32_t rcomp, rflush, l0f;
          memcpy(&pending, rb, 8); memcpy(&rcomp, rb + 8, 4);
          memcpy(&rflush, rb + 12, 4); memcpy(&l0f, rb + 16, 4);
          settle_last_pending = pending; settle_last_l0 = l0f;
          quiet = (pending == 0 && rcomp == 0 && rflush == 0) ? quiet + 1 : 0;
          double el = duration_cast<duration<double>>(steady_clock::now() - t_settle0).count();
          if (el - last_log >= 10.0 || quiet >= stopgo_settle_quiet) {
            fprintf(stderr, "[stopgo] settle: pending=%.1fMB running=%u flush=%u l0=%u quiet=%llu/%llu t=%.1fs\n",
                    pending / 1048576.0, rcomp, rflush, l0f, (unsigned long long)quiet,
                    (unsigned long long)stopgo_settle_quiet, el);
            last_log = el;
          }
          if (quiet >= stopgo_settle_quiet) break;
          if (el >= stopgo_settle_max_s) {
            fprintf(stderr, "[stopgo] ★WARN settle max %.0fs hit with pending=%.1fMB running=%u "
                            "flush=%u l0=%u — resuming anyway (stop_settle_ok=0, window INVALID as "
                            "a full-drain number)\n",
                    stopgo_settle_max_s, pending / 1048576.0, rcomp, rflush, l0f);
            stop_settle_ok = false; break;
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(stopgo_settle_poll_ms));
        }
        t_settle1 = steady_clock::now();
        fprintf(stderr, "[stopgo] settle done: %.3fs (ok=%d, dst final pending=%.1fMB l0=%u)\n",
                duration_cast<duration<double>>(t_settle1 - t_settle0).count(), stop_settle_ok ? 1 : 0,
                settle_last_pending / 1048576.0, settle_last_l0);
      }
      // [#7 re-anchor] shift is stored BEFORE the resume RTTs so no worker can wake and compute a
      // schedule from the pre-stop anchor (off by <=2 RTTs vs t_resume — negligible, conservative).
      { int64_t sh = (int64_t)duration_cast<microseconds>(steady_clock::now() - t_pause0).count();
        sched_shift_us.store(sh, std::memory_order_relaxed);
        // [§26.5] scope=write: the read pools kept running on their original schedule — leave
        // their anchor alone, or they would sleep for one window length right after resume.
        if (stopgo_reads_paused) sched_shift_rd_us.store(sh, std::memory_order_relaxed); }
      stop_resume_ok = send_ctl(sfd, OP_RESUME);
      stop_resume_ok = send_ctl(dfd, OP_RESUME) && stop_resume_ok;
      t_resume = steady_clock::now();
      // [stopgo settle 2026-09-18] deferred P3 boundary (see the t_flip store above): the window
      // ends at the resume, after the drain. The later store (breakdown build) writes the same value.
      if (stopgo_settle)
        mig_end_s.store(duration_cast<duration<double>>(t_resume - start).count(),
                        std::memory_order_relaxed);
      if (!stop_resume_ok) fprintf(stderr, "[stopgo] ★WARN OP_RESUME not acked cleanly\n");
      fprintf(stderr, "[stopgo] RESUMED — %s %.3fs (%s re-anchored)\n",
              stopgo_reads_paused ? "downtime" : "write-downtime (scope=write: GET/SCAN served throughout)",
              duration_cast<duration<double>>(t_resume - t_pause0).count(),
              stopgo_reads_paused ? "open-loop schedules" : "PUT schedule only");
      std::this_thread::sleep_for(duration<double>(stopgo_drop_delay_s));
    }
    if (live_src_drop_delay_s > 0 && (mig_transfer != XFER_RELINK || g_relink_catchup)) {   // [live src drop delay 2026-10-28]
      std::this_thread::sleep_for(duration<double>(live_src_drop_delay_s));
      fprintf(stderr, "[mig] live source drop delayed %.1fs after the flip (pre-flip ops drain at the source while it still owns the range)\n",
              live_src_drop_delay_s);
    }
    bool source_drop_ok = false;
    { std::string msg; msg.push_back((char)OP_MIG_SETOWN); msg.push_back(0); AppendGroup(msg, *m);
      uint8_t st = 1;
      source_drop_ok = WriteN(sfd, msg.data(), msg.size()) && ReadN(sfd, &st, 1) && st == 0;
    }   // src: drop (after flip)
    auto t_srcdrop = steady_clock::now();
    close(sfd); close(dfd);
    // [own-before-add 2026-10-10] journal off: DONE only for a valid run, as the journal-on tail
    // below already does (the one way to get here aborted is the truncated SST inventory after a
    // successful relink EXPORT; main still exits 2 either way).
    if (!migration_log) {
      if (!migration_aborted) log_state("DONE");
      else fprintf(stderr, "[mig] flip published and src SETOWN(0) attempted (acked=%d) but the run is "
                           "INVALID (see above); no DONE\n", source_drop_ok ? 1 : 0);
    }
    if (migration_log) {
      migration_log->report.stop_begin = t_pause0;
      migration_log->report.resume = t_resume;
      migration_log->report.cleanup = t_srcdrop;
      if (!source_drop_ok || !stop_resume_ok) {
        migration_log->report.error = "source ownership drop or service resume was not acknowledged";
        migration_aborted = true;
      }
      if (!migration_aborted &&
          (!migration_log->Record("SOURCE_OWNERSHIP_DROPPED", false) ||
           !migration_log->Record("END", true))) migration_aborted = true;
      if (!migration_log->Finish(!migration_aborted)) migration_aborted = true;
      if (!migration_aborted) log_state("DONE");
      else fprintf(stderr, "[migration-log] %s; run INVALID\n", migration_log->report.error.c_str());
    }
    // [multi-mig] fold the completed remap into the router's persistent list so the next plan
    // entry can occupy the active-override slot. Single-migration runs (mig_multi=false) never
    // fold => router behavior bit-identical to before.
    if (mig_multi) { Mig fm = *m; fm.state = MIG_MOVED; router.MigFold(fm); }
    auto SEC = [](auto a, auto b) { return duration_cast<duration<double>>(b - a).count(); };
    mig_phases = {                                       // [measure ①] decoupled migration time
      {"copying_export", SEC(t_start, t_export)},        // COPYING + export/relink (incl src flush)
      {"catchup", SEC(t_export, t_catchup)},             // drain COPYING-window writes -> dst
      {"cutover_barrier", SEC(t_catchup, t_cut)},        // FORBIDDEN + in-flight barrier
      {"drain_flip", SEC(t_cut, t_flip)},                // final drain + dst SETOWN + MOVED flip
      {"total", SEC(t_start, t_flip)},
      {"window_start_s", SEC(start, t_start)},           // [measure b] migration window on RUN timeline
      // [stopgo settle 2026-09-18] settle on => the window ends at the resume (after the dst drain),
      // not the flip; off path evaluates to t_flip exactly as before.
      {"window_end_s", SEC(start, stopgo_settle ? t_resume : t_flip)},  // (for aligning latency_timeseries.csv)
      // [migphase] coordinator-side fine breakdown. These 14 partition [t_start, t_srcdrop] exactly
      // (each starts where the previous ended), so a stacked bar of them = ph_total with no residual.
      // Zero-valued ones are the point: relink's catchup/cutover_barrier/final_drain are 0 BY
      // CONSTRUCTION (it never buffered), not by being fast.
      // [own-before-add 2026-10-10] PREPARE is the first wire op for every mechanism, so ONE chain
      // serves both families (no per-family ternaries): t_start -> t_prepare_dst (dst connect + OP 29
      // RTT; also the journal Open/BEGIN) -> t_getseq (relink: OP 28 incl. a stopgo relink's dst pause
      // RTT; copies: zero-width marker) -> t_arm -> t_conn_src (stopgo enter-stop lives here: relink's
      // 100 ms settle + src pause, copies' quiesce + both pauses). The 14 keys still partition
      // [t_start, t_srcdrop]. History: [block-seq 2026-09-25] relink read the GSN base before the arm
      // (t_start -> t_getseq -> t_arm -> t_prepare_dst); [integrate 2026-10-09] ph_prepare_dst came
      // from the 09-25 SST-shipping fix (copies only, after the arm; before it the same interval was
      // the head of ph_connect_src). Readers key by name; row order here follows the chain.
      {"ph_prepare_dst", SEC(t_start, t_prepare_dst)},
      {"ph_getseq_rtt", SEC(t_prepare_dst, t_getseq)},
      {"ph_arm_publish", SEC(t_getseq, t_arm)},
      {"ph_connect_src", SEC(t_arm, t_conn_src)},
      {"ph_export_rpc", SEC(t_conn_src, t_export_ack)},    // P1+P2+P3 (server CSV breaks it apart)
      {"ph_notify_link", SEC(t_export_ack, t_export)},     // relink: CP refcount++ per shared file
      {"ph_connect_dst", SEC(t_export, t_conn_dst)},
      {"ph_setown_dst_early", SEC(t_conn_dst, t_setown_early)},  // relink §12 early dst gain
      {"ph_catchup", SEC(t_setown_early, t_cu)},           // P4 Sync — copy-first ONLY
      {"ph_cutover_barrier", SEC(t_cu, t_cb)},             // P4 Sync — FORBIDDEN + in-flight barrier
      {"ph_final_drain", SEC(t_cb, t_drain)},              // P4 Sync — last buffered writes
      {"ph_setown_dst", SEC(t_drain, t_setown_dst)},       // P5 Commit
      {"ph_flip_publish", SEC(t_setown_dst, t_flip)},      // P5 Commit — MOVED
      {"ph_setown_src_drop", SEC(t_flip, t_srcdrop)},      // P5 Commit — src drops the range
      {"ph_total", SEC(t_start, t_srcdrop)},
      {"window_start_epoch_ms", (double)t_start_epoch_ms}, // anchor for the servers' migphase epoch_ms
    };
    // [catch-up pipeline 2026-09-19] catch-up accounting (copy-first only; relink = 0 rounds). Appended
    // AFTER the partition keys so every existing reader is unaffected.
    mig_phases.push_back({"catchup_rounds", (double)cu_rounds});
    mig_phases.push_back({"catchup_keys", (double)cu_keys});
    mig_phases.push_back({"catchup_mb", cu_bytes / 1e6});
    mig_phases.push_back({"catchup_secs", cu_secs});
    mig_phases.push_back({"catchup_converged", cu_converged ? 1.0 : 0.0});
    mig_phases.push_back({"final_drain_keys", (double)fd_keys});
    if (migration_log) {
      auto& r = migration_log->report;
      r.phases = {  // [own-before-add 2026-10-10] same chain as the ph_* keys above
          {"prepare_dst", t_start, t_prepare_dst}, {"getseq_rtt", t_prepare_dst, t_getseq},
          {"arm_publish", t_getseq, t_arm}, {"connect_src", t_arm, t_conn_src},
          {"export_rpc", t_conn_src, t_export_ack}, {"notify_link", t_export_ack, t_export},
          {"connect_dst", t_export, t_conn_dst}, {"setown_dst_early", t_conn_dst, t_setown_early},
          {"catchup", t_setown_early, t_cu}, {"cutover_barrier", t_cu, t_cb},
          {"final_drain", t_cb, t_drain}, {"setown_dst", t_drain, t_setown_dst},
          {"flip_publish", t_setown_dst, t_flip}, {"setown_src_drop", t_flip, t_srcdrop},
          {"finalize", t_srcdrop, r.end}};
      // Overlays only: existing ph_* retain their inclusive meanings. Use the
      // exclusive migration_log_breakdown.csv for a stacked decomposition.
      mig_phases.push_back({"migration_log_total_us", r.TotalLogUs()});
      mig_phases.push_back({"migration_log_before_route_us", r.OverlapUs(t_start, t_flip)});
      mig_phases.push_back({"migration_log_in_stop_us", r.OverlapUs(t_pause0, t_resume)});
      mig_phases.push_back({"migration_log_records", static_cast<double>(r.stats.records)});
      mig_phases.push_back({"migration_log_sync_count", static_cast<double>(r.stats.sync_count)});
      mig_phases.push_back({"migration_log_bytes", static_cast<double>(r.stats.bytes)});
      mig_phases.push_back({"migration_log_ok", r.success ? 1.0 : 0.0});
    }
    if (live_src_drop_delay_s > 0 && mig_transfer != XFER_RELINK)   // [live src drop delay] appended, gated (inside ph_setown_src_drop)
      mig_phases.push_back({"live_src_drop_delay_s", live_src_drop_delay_s});
    if (live_arm_barrier) {  // [live arm barrier 2026-10-28] appended keys, gated => the off-path CSV is byte-identical.
      // OVERLAY inside ph_connect_src, not a partition member (same rule as the ph_stop_* keys below).
      mig_phases.push_back({"ph_live_arm_barrier", live_barrier_s});
      mig_phases.push_back({"live_arm_barrier_puts", (double)live_barrier_puts});   // old-epoch PUTs in flight at the flip
      mig_phases.push_back({"live_arm_barrier_ok", live_barrier_ok ? 1.0 : 0.0});  // 0 => watchdog fired: cell SUSPECT
    }
    if (stopgo) {  // [stopgo spec §10] appended keys, stopgo-gated => live CSV byte-identical.
      // ★ OVERLAYS, not partition members: the 14 ph_* keys still partition [t_start, t_srcdrop]
      // exactly (the enter-stop lives inside ph_getseq_rtt (relink dst pause) / ph_connect_src
      // (settle or quiesce + the remaining pauses), the resume+delay inside ph_setown_src_drop
      // [own-before-add 2026-10-10]). Summing ph_stop_* on top of the 14 double-counts — plot them apart.
      mig_phases.push_back({"ph_stop_quiesce", SEC(t_arm, t_quiesced)});   // baselines: pipeline quiesce; relink: 100ms settle
      mig_phases.push_back({"ph_stop_drain", SEC(t_pause0, t_paused)});    // OP_PAUSE RTTs + server fg drains (relink: incl arm+settle)
      mig_phases.push_back({"ph_stop_window", SEC(t_pause0, t_resume)});   // ★ downtime (headline)
      // [stopgo settle 2026-09-18] settle-gated => the off-path CSV stays byte-identical. With the
      // settle on, ph_stop_window above ALREADY contains ph_stop_settle (= transfer + install + dst
      // compaction drain: "downtime until the destination is fully compacted"); ph_stop_settle is
      // an overlay inside it, not an addend. stop_settle_ok=0 => the drain hit its max or the probe
      // died — the window is then a lower bound on the full-drain downtime, not the number.
      if (stopgo_settle) {
        mig_phases.push_back({"ph_stop_settle", SEC(t_settle0, t_settle1)});
        mig_phases.push_back({"stop_settle_ok", stop_settle_ok ? 1.0 : 0.0});
      }
      mig_phases.push_back({"stop_resume_ok", stop_resume_ok ? 1.0 : 0.0});// 0 => window INVALID (resume unacked)
      mig_phases.push_back({"mig_mode", 1.0});                             // 1 = stopgo
      // [§26.5] 1 = scope=write: ph_stop_window is WRITE downtime only (GET/SCAN were served the
      // whole time; get_n/scan_n in latency_timeseries stay non-zero inside the window, put_n==0
      // marks it). 0 = scope=all: ph_stop_window is downtime for every op type.
      mig_phases.push_back({"stop_scope_write", stopgo_reads_paused ? 0.0 : 1.0});
    }
    // [stopgo settle 2026-09-18] settle on => P3 boundary = resume (same value the stopgo block stored).
    mig_end_s.store(SEC(start, stopgo_settle ? t_resume : t_flip), std::memory_order_relaxed);  // [measure a] Phase3 boundary

    fprintf(stderr, "[mig] g=[%llu,%llu) %d->%d transfer=%s  window=%.3fs  cutover_stall=%.3fs\n",
            (unsigned long long)m->lo, (unsigned long long)m->hi, mig_src, P_DST,
            transfer_s.c_str(),
            duration_cast<duration<double>>(t_flip - t_start).count(),
            duration_cast<duration<double>>(t_flip - t_cut).count());
  };

  // ---- [par-mig 2026-11-13] N migrations at once inside ONE stop-and-go window (--migrate_plan_parallel=1) ----
  // Shared by the jobs: the stop (one OP_PAUSE / OP_RESUME pair per server, on the two control conns), the redirect
  // arm and the flip (the router holds ONE override = the union of the plan's ranges, which are contiguous) and the
  // copies' MigBuffer drain. Each job's own, exactly as in a single migration: the destination import pin (OP 29 on
  // the job's own destination conn, held until the source drop), the GSN window (relink: one OP 28 per job; sst_copy
  // reserves its own inside its export), the OP_MIG_EXPORT session (its own source conn, so the N exports run on N
  // server threads) and the ownership grant / drop of its own range.
  // Order = run_migration's stop-and-go order of each family:
  //   relink : PREPARE xN -> PAUSE dst -> GETSEQ_RELINK xN -> arm (RELINK_WINDOW) -> 100 ms -> PAUSE src ->
  //            [N threads: EXPORT -> path list -> SETOWN(1)] -> flip -> RESUME -> drop delay -> SETOWN(0) xN
  //   copies : PREPARE xN -> arm (COPYING) -> put-pipeline quiesce -> PAUSE src, PAUSE dst -> [N threads: EXPORT]
  //            -> buffer drain -> FORBIDDEN -> final drain -> SETOWN(1) xN -> flip -> RESUME -> drop delay -> SETOWN(0) xN
  // A job's migration time = the stop begins (t_pause0, common to all jobs) -> its range is installed at the
  // destination (relink: its SETOWN(1) ack; copies: its EXPORT ack, the grant waits for the shared final drain).
  // Per job: a '[par-mig] job' line in run.log, a row in migration_parallel.csv and par_j<i>_* keys in
  // migration_breakdown.csv, whose other keys describe the whole batch (ph_stop_window = the whole stop).
  // Any failure makes the run INVALID (migration_aborted): both servers are resumed on fresh conns and routing
  // returns to the source; the destination pins are kept until exit whenever a destination may already hold a
  // range (a relink export that went out, a failed grant) -- pin_hold_abort's rule.
  auto run_migration_batch = [&](double at_s) {
    std::this_thread::sleep_until(start + duration_cast<steady_clock::duration>(duration<double>(at_s)));
    if (steady_clock::now() >= deadline) return;
    trace_status_line();
    const size_t NJ = mig_plan.size();
    const int P_DST = (int)mig_plan[0][2];
    const bool relink = mig_transfer == XFER_RELINK;
    auto SEC = [](auto a, auto b) { return duration_cast<duration<double>>(b - a).count(); };
    auto m = std::make_shared<Mig>();   // the router's override: the union of the jobs' ranges
    m->src = mig_src; m->dst = P_DST; m->is_range = true;
    m->lo = mig_plan.front()[0]; m->hi = mig_plan.back()[1];
    m->state = relink ? MIG_RELINK_WINDOW : MIG_COPYING;
    struct Job {
      Mig g; int sfd = -1, dfd = -1;
      uint64_t gsn_base = 0, gsn_window_lo = 0;
      bool sent = false, replied = false, ok = false, paths_ok = true, own_ok = false;
      uint8_t st = 1; size_t npaths = 0;
      steady_clock::time_point t_sent, t_ack, t_done;
    };
    std::vector<Job> jobs(NJ);
    for (size_t i = 0; i < NJ; i++) {
      Mig& g = jobs[i].g;
      g.src = mig_src; g.dst = P_DST; g.is_range = true; g.lo = mig_plan[i][0]; g.hi = mig_plan[i][1]; g.state = m->state;
    }
    auto t_start = steady_clock::now();
    long long t_start_epoch_ms = duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    fprintf(stderr, "[par-mig] %zu job(s) at once: union [%llu,%llu) %d->%d transfer=%s\n", NJ,
            (unsigned long long)m->lo, (unsigned long long)m->hi, mig_src, P_DST, transfer_s.c_str());
    std::string logp = f.Str("migrate_log", "migrate_state.log");
    auto log_state = [&](const char* s) {
      std::ofstream lf(logp, std::ios::app);
      lf << s << " src=" << mig_src << " dst=" << P_DST << " mode=keyrange kg=" << m->lo << ":" << m->hi
         << " transfer=" << transfer_s << " parallel_jobs=" << NJ << "\n";
    };
    auto send_ctl = [&](int fd, uint8_t op8) {  // one OP_PAUSE / OP_RESUME / OP_STOPGO_LIFT round trip
      uint8_t st = 1;
      return fd >= 0 && WriteN(fd, &op8, 1) && ReadN(fd, &st, 1) && st == 0;
    };
    auto try_connect = [&](int sh) {  // single attempt, never exits (abort path, grant retry)
      sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons((uint16_t)shards[sh]->port);
      if (inet_pton(AF_INET, shards[sh]->host.c_str(), &a.sin_addr) != 1) return -1;
      int fd = socket(AF_INET, SOCK_STREAM, 0);
      timeval tv{10, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      if (connect(fd, (sockaddr*)&a, sizeof(a)) != 0) { close(fd); return -1; }
      return fd;
    };
    int sfd_ctl = -1, dfd_ctl = -1;   // the two conns that own the pause (privileged: the buffer-drain PUTs pass the gate)
    auto t_pause0 = t_start, t_quiesced = t_start, t_paused = t_start, t_resume = t_start;
    auto batch_abort = [&](const char* tag, bool keep_dst_pins) {
      migration_aborted = true;
      fprintf(stderr, "[mig] ABORTING migration (%s) — parallel plan of %zu job(s): resuming both servers via fresh "
                      "conns, routing back to the source%s; run INVALID\n", tag, NJ,
              keep_dst_pins ? ", destination import pins kept until exit" : "");
      for (int sh : {mig_src, P_DST}) {
        int rfd = try_connect(sh);
        if (rfd >= 0) { send_ctl(rfd, OP_RESUME); close(rfd); }
        else fprintf(stderr, "[stopgo] ★WARN abort-resume: cannot reach shard %d\n", sh);
      }
      { int64_t sh = (int64_t)duration_cast<microseconds>(steady_clock::now() - t_pause0).count();
        sched_shift_us.store(sh, std::memory_order_relaxed);
        if (stopgo_reads_paused) sched_shift_rd_us.store(sh, std::memory_order_relaxed); }
      log_state(tag);
      router.MigPublish(std::make_shared<Mig>());  // MIG_NONE -> normal routing
      if (sfd_ctl >= 0) close(sfd_ctl);
      if (dfd_ctl >= 0) close(dfd_ctl);
      for (auto& j : jobs) {
        if (j.sfd >= 0) close(j.sfd);
        if (!keep_dst_pins && j.dfd >= 0) close(j.dfd);   // closing releases the job's uncommitted import pin
      }
    };
    // ownership gain of one job's range on its pin conn, retried once on a fresh conn (setown_dst_gain's rule)
    auto setown_dst = [&](Job& j) {
      std::string msg; msg.push_back((char)OP_MIG_SETOWN); msg.push_back(1); AppendGroup(msg, j.g);
      uint8_t st = 1;
      bool ok = WriteN(j.dfd, msg.data(), msg.size()) && ReadN(j.dfd, &st, 1) && st == 0;
      if (!ok) {
        fprintf(stderr, "[mig] ★WARN dst SETOWN(1) of [%llu,%llu) not acknowledged (st=%d) — retrying once on a fresh conn\n",
                (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, st);
        int rfd = try_connect(P_DST);
        if (rfd >= 0) { st = 1; ok = WriteN(rfd, msg.data(), msg.size()) && ReadN(rfd, &st, 1) && st == 0; close(rfd); }
      }
      return ok;
    };

    // every conn is opened before the stop begins; all carry the coordinator watchdog (§26 #8)
    timeval wtv{(long)stopgo_watchdog_s, 0};
    sfd_ctl = Connect(shards[mig_src]->host, shards[mig_src]->port);
    dfd_ctl = Connect(shards[P_DST]->host, shards[P_DST]->port);
    setsockopt(sfd_ctl, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
    setsockopt(dfd_ctl, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
    for (auto& j : jobs) {
      j.sfd = Connect(shards[mig_src]->host, shards[mig_src]->port);
      j.dfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
      setsockopt(j.sfd, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
      setsockopt(j.dfd, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
    }
    // own-before-add: every job's range is pinned at the destination before any pause, window or arm
    for (auto& j : jobs) {
      std::string msg; msg.push_back((char)OP_MIG_PREPARE); AppendGroup(msg, j.g);
      uint8_t st = 1;
      if (!WriteN(j.dfd, msg.data(), msg.size()) || !ReadN(j.dfd, &st, 1) || st != 0) {
        fprintf(stderr, "[mig] dst PREPARE (import pin) failed for [%llu,%llu) (st=%d)\n",
                (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, st);
        batch_abort("ABORT_PREPARE_DST", false);
        return;
      }
    }
    auto t_prepare_dst = steady_clock::now();
    auto t_getseq = t_prepare_dst;
    if (relink) {  // relink: dst first, BEFORE the redirect arms; then one reserved GSN window per job
      t_pause0 = steady_clock::now();   // downtime clock starts at the first pause
      if (!send_ctl(dfd_ctl, OP_PAUSE)) { batch_abort("ABORT_PAUSE_DST", false); return; }
      for (auto& j : jobs) {
        int gfd = Connect(shards[P_DST]->host, shards[P_DST]->port);
        char gop = (char)OP_MIG_GETSEQ_RELINK;
        uint64_t rep[2] = {0, 0};   // [base][window_lo]
        bool gok = false;
        if (gfd >= 0) {
          setsockopt(gfd, SOL_SOCKET, SO_RCVTIMEO, &wtv, sizeof(wtv));
          gok = WriteN(gfd, &gop, 1) && ReadN(gfd, rep, sizeof(rep)); close(gfd);
        }
        j.gsn_base = rep[0]; j.gsn_window_lo = rep[1];
        fprintf(stderr, "[relink] GSN window of [%llu,%llu): base=%llu window_lo=%llu (reserved at the dst before the arm)\n",
                (unsigned long long)j.g.lo, (unsigned long long)j.g.hi,
                (unsigned long long)j.gsn_base, (unsigned long long)j.gsn_window_lo);
        if (!gok || j.gsn_window_lo == 0 || j.gsn_base < j.gsn_window_lo) {
          fprintf(stderr, "[mig] GETSEQ_RELINK failed for [%llu,%llu) (rpc=%s) — redirect NOT armed\n",
                  (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, gok ? "ok" : "FAILED");
          batch_abort("ABORT_GETSEQ", false);
          return;
        }
      }
      t_getseq = steady_clock::now();
    }
    router.MigPublish(m);  // copies COPYING: union writes -> src + buffer; relink: redirect -> dst (pended)
    log_state(relink ? "RELINK_WINDOW" : "COPYING");
    auto t_arm = steady_clock::now();
    if (!relink) {
      // copies: put-pipeline quiesce with both servers live (every pre-arm write is applied at the source and so
      // inside every export snapshot), then pause src, then dst
      if (stopgo_lift_stall) {
        if (!send_ctl(sfd_ctl, OP_STOPGO_LIFT)) { batch_abort("ABORT_LIFT_SRC", false); return; }
        fprintf(stderr, "[stopgo] lift-at-arm: src write-stall triggers lifted before the quiesce (%.3fs after the arm)\n",
                SEC(t_arm, steady_clock::now()));
      }
      stopgo_quiesce_req.store(1, std::memory_order_release);
      auto q0 = steady_clock::now();
      while (stopgo_quiesce_done.load(std::memory_order_acquire) < put_threads) {
        if (SEC(q0, steady_clock::now()) > 30.0) {
          fprintf(stderr, "[stopgo] ★WATCHDOG pipeline quiesce stuck 30s (%d/%d reported) — "
                          "proceeding; pre-arm writes may be under-drained\n",
                  (int)stopgo_quiesce_done.load(std::memory_order_acquire), put_threads);
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      t_quiesced = steady_clock::now();
      t_pause0 = steady_clock::now();   // downtime clock: the copies' service stop starts here
      if (!send_ctl(sfd_ctl, OP_PAUSE)) { batch_abort("ABORT_PAUSE_SRC", false); return; }
      if (!send_ctl(dfd_ctl, OP_PAUSE)) { batch_abort("ABORT_PAUSE_DST", false); return; }
    } else {
      // relink: 100 ms settle lets the source chew the pre-arm tail (group inflow stopped at the arm)
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      t_quiesced = steady_clock::now();
      if (!send_ctl(sfd_ctl, OP_PAUSE)) { batch_abort("ABORT_PAUSE_SRC", false); return; }
    }
    stopgo_quiesce_req.store(0, std::memory_order_release);
    t_paused = steady_clock::now();
    fprintf(stderr, "[stopgo] src+dst PAUSED (enter-stop: quiesce/settle %.3fs, pause-drain %.3fs)"
                    " — all foreground ops pend until resume\n", SEC(t_arm, t_quiesced), SEC(t_pause0, t_paused));

    // ---- the N jobs, one thread each: EXPORT (blocks until the range is installed at the destination) ----
    const std::string dhost = shards[P_DST]->host;
    const uint16_t dport = (uint16_t)shards[P_DST]->port;
    auto job_fn = [&](Job* jp) {
      Job& j = *jp;
      std::string msg; msg.push_back((char)OP_MIG_EXPORT);
      AppendGroup(msg, j.g);
      msg.push_back((char)mig_transfer);
      uint16_t dhl = (uint16_t)dhost.size();
      msg.append((const char*)&dhl, 2); msg.append(dhost);
      msg.append((const char*)&dport, 2);
      uint32_t bk = mig_batch_kb;
      msg.append((const char*)&bk, 4);
      if (relink) { msg.append((const char*)&j.gsn_base, 8); msg.append((const char*)&j.gsn_window_lo, 8); }
      j.t_sent = steady_clock::now();
      j.sent = WriteN(j.sfd, msg.data(), msg.size());
      j.replied = j.sent && ReadN(j.sfd, &j.st, 1);
      j.t_ack = steady_clock::now();
      j.ok = j.replied && j.st == 0;
      j.t_done = j.t_ack;
      if (!j.ok) {
        fprintf(stderr, "[mig] EXPORT failed for [%llu,%llu) (st=%d%s)\n",
                (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, j.st,
                !j.sent ? ", transport: request not sent" : !j.replied ? ", transport: no reply" : "");
        return;
      }
      if (relink) {
        // the relinked path list follows the status byte (the dst engine does the refcount++ itself)
        uint32_t cnt = 0;
        bool rok = ReadN(j.sfd, &cnt, 4);
        std::vector<std::string> paths;
        for (uint32_t i = 0; rok && i < cnt; i++) {
          uint16_t pl = 0;
          if (!ReadN(j.sfd, &pl, 2)) { rok = false; break; }
          std::string p(pl, '\0');
          if (pl && !ReadN(j.sfd, &p[0], pl)) { rok = false; break; }
          paths.push_back(std::move(p));
        }
        j.paths_ok = rok; j.npaths = paths.size();
        if (rok) StorageNotifyLink(storage_cp_addr, paths, (uint32_t)P_DST);
        j.own_ok = setown_dst(j);   // the range becomes readable at the destination (the pin stays on j.dfd)
        j.t_done = steady_clock::now();
      }
    };
    auto t_go = steady_clock::now();
    { std::vector<std::thread> jt;
      for (auto& j : jobs) jt.emplace_back(job_fn, &j);
      for (auto& t : jt) t.join(); }
    auto t_export = steady_clock::now();   // every job returned
    bool export_fail = false, own_fail = false, any_sent = false;
    for (size_t i = 0; i < NJ; i++) {
      Job& j = jobs[i];
      if (!j.ok) export_fail = true;
      if (j.sent) any_sent = true;
      if (relink && j.ok && !j.own_ok) own_fail = true;
      fprintf(stderr, "[par-mig] job %zu/%zu g=[%llu,%llu) %d->%d transfer=%s time=%.3fs (stop start -> installed at "
                      "the dst) from_go=%.3fs export_rpc=%.3fs relinked_paths=%zu ok=%d\n",
              i + 1, NJ, (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, mig_src, P_DST, transfer_s.c_str(),
              SEC(t_pause0, j.t_done), SEC(t_go, j.t_done), SEC(j.t_sent, j.t_ack), j.npaths,
              (int)(j.ok && (!relink || j.own_ok)));
      if (relink && j.ok && !j.paths_ok) {
        // as in run_migration: the export already changed both nodes, so the flip and the drops still proceed
        fprintf(stderr, "[relink] ★ incomplete SST inventory after successful EXPORT of [%llu,%llu) (failed to read "
                        "the relinked path list from the src ack) -- run INVALID\n",
                (unsigned long long)j.g.lo, (unsigned long long)j.g.hi);
        migration_aborted = true;
      }
    }
    if (export_fail || own_fail) {
      // a relink export that went out may have registered files at the destination: keep every pin
      batch_abort(export_fail ? "ABORT_EXPORT" : "ABORT_SETOWN_DST_EARLY", relink && any_sent);
      return;
    }

    // ---- copies only: buffer drain -> FORBIDDEN -> final drain -> ownership gain of every range ----
    auto t_cu = t_export, t_cb = t_export, t_drain = t_export, t_setown_dst = t_export;
    int cu_rounds = 0; uint64_t cu_keys = 0, cu_bytes = 0, fd_keys = 0; bool cu_converged = true; double cu_secs = 0;
    if (!relink) {
      auto cu_t0 = steady_clock::now(); size_t backlog = 0;
      for (; cu_rounds < 200; ) {
        auto batch = migbuf.Drain(); cu_rounds++; cu_keys += batch.size();
        size_t bad = SendPutBatch(dfd_ctl, batch, catchup_pipe, &cu_bytes);
        if (bad) {
          fprintf(stderr, "[mig] catch-up round %d: %zu PUT(s) failed\n", cu_rounds, bad);
          batch_abort("ABORT_CATCHUP", false);
          return;
        }
        backlog = migbuf.Size();
        cu_secs = SEC(cu_t0, steady_clock::now());
        if (backlog < mig_gap) break;
        if (catchup_max_s > 0 && cu_secs >= catchup_max_s) { cu_converged = false; break; }
      }
      if (cu_rounds >= 200 && backlog >= mig_gap) cu_converged = false;
      fprintf(stderr, "[mig] catch-up: rounds=%d replayed=%llu keys / %.0f MB in %.1fs (W=%d) converged=%d backlog=%zu%s\n",
              cu_rounds, (unsigned long long)cu_keys, cu_bytes / 1e6, cu_secs, catchup_pipe, (int)cu_converged, backlog,
              cu_converged ? "" : " -> cutover moves the rest under FORBIDDEN");
      t_cu = steady_clock::now();
      { auto fb = std::make_shared<Mig>(*m); fb->state = MIG_FORBIDDEN; router.MigPublish(fb); }
      log_state("FORBIDDEN");
      std::this_thread::sleep_for(std::chrono::milliseconds(50));  // [stopgo] settle; the in-flight barrier is skipped (see run_migration)
      t_cb = steady_clock::now();
      { auto batch = migbuf.Drain(); fd_keys += batch.size();
        if (SendPutBatch(dfd_ctl, batch, catchup_pipe, nullptr)) { batch_abort("ABORT_FINAL_DRAIN", false); return; } }
      if (migbuf.Size() > 0) {
        fprintf(stderr, "[stopgo] ★WARN MigBuffer non-empty after final drain (%zu) — draining again\n", migbuf.Size());
        auto batch = migbuf.Drain(); fd_keys += batch.size();
        if (SendPutBatch(dfd_ctl, batch, catchup_pipe, nullptr)) { batch_abort("ABORT_FINAL_DRAIN", false); return; }
      }
      t_drain = steady_clock::now();
      for (auto& j : jobs) {
        j.own_ok = setown_dst(j);
        if (!j.own_ok) {
          fprintf(stderr, "[mig] ★SETOWN_DST_FAILED: destination did not acknowledge the ownership gain of [%llu,%llu) "
                          "after one retry on a fresh conn\n", (unsigned long long)j.g.lo, (unsigned long long)j.g.hi);
          batch_abort("ABORT_SETOWN_DST", true);
          return;
        }
      }
      t_setown_dst = steady_clock::now();
      auto late = migbuf.Drain();   // last-chance drain (see run_migration); loud: anything here means the settle lost
      if (!late.empty()) {
        fprintf(stderr, "[stopgo] ★WARN %zu late-buffered write(s) drained pre-resume\n", late.size());
        if (SendPutBatch(dfd_ctl, late, catchup_pipe, nullptr)) { batch_abort("ABORT_LATE_DRAIN", true); return; }
      }
    }
    { auto mv = std::make_shared<Mig>(*m); mv->state = MIG_MOVED; router.MigPublish(mv); }       // flip
    log_state("MOVED");
    auto t_flip = steady_clock::now();
    mig_end_s.store(SEC(start, t_flip), std::memory_order_relaxed);   // P3 boundary, as stop-and-go stores it
    { int64_t sh = (int64_t)duration_cast<microseconds>(steady_clock::now() - t_pause0).count();
      sched_shift_us.store(sh, std::memory_order_relaxed);
      if (stopgo_reads_paused) sched_shift_rd_us.store(sh, std::memory_order_relaxed); }
    bool stop_resume_ok = send_ctl(sfd_ctl, OP_RESUME);
    stop_resume_ok = send_ctl(dfd_ctl, OP_RESUME) && stop_resume_ok;
    t_resume = steady_clock::now();
    if (!stop_resume_ok) fprintf(stderr, "[stopgo] ★WARN OP_RESUME not acked cleanly\n");
    fprintf(stderr, "[stopgo] RESUMED — downtime %.3fs (open-loop schedules re-anchored)\n", SEC(t_pause0, t_resume));
    std::this_thread::sleep_for(duration<double>(stopgo_drop_delay_s));
    bool source_drop_ok = true;
    for (auto& j : jobs) {   // src: drop every range (after the flip); each drop also consumes one deferred relink release
      std::string msg; msg.push_back((char)OP_MIG_SETOWN); msg.push_back(0); AppendGroup(msg, j.g);
      uint8_t st = 1;
      if (!(WriteN(sfd_ctl, msg.data(), msg.size()) && ReadN(sfd_ctl, &st, 1) && st == 0)) source_drop_ok = false;
    }
    auto t_srcdrop = steady_clock::now();
    close(sfd_ctl); close(dfd_ctl);
    for (auto& j : jobs) { close(j.sfd); close(j.dfd); }
    if (!source_drop_ok || !stop_resume_ok) {
      fprintf(stderr, "[mig] ★ source ownership drop or service resume was not acknowledged -- run INVALID\n");
      migration_aborted = true;
    }
    if (!migration_aborted) log_state("DONE");
    else fprintf(stderr, "[mig] flip published and src SETOWN(0) attempted (acked=%d) but the run is "
                         "INVALID (see above); no DONE\n", source_drop_ok ? 1 : 0);

    // batch-level breakdown: the same keys run_migration writes, so every reader of migration_breakdown.csv works.
    // The 14 ph_* keys still partition [t_start, t_srcdrop]; ph_export_rpc = all N jobs (first EXPORT out -> last
    // job back, relink incl. its path list and SETOWN(1)).
    mig_phases = {
      {"copying_export", SEC(t_start, t_export)},
      {"catchup", SEC(t_export, t_cu)},
      {"cutover_barrier", SEC(t_cu, t_cb)},
      {"drain_flip", SEC(t_cb, t_flip)},
      {"total", SEC(t_start, t_flip)},
      {"window_start_s", SEC(start, t_start)},
      {"window_end_s", SEC(start, t_flip)},
      {"ph_prepare_dst", SEC(t_start, t_prepare_dst)},
      {"ph_getseq_rtt", SEC(t_prepare_dst, t_getseq)},
      {"ph_arm_publish", SEC(t_getseq, t_arm)},
      {"ph_connect_src", SEC(t_arm, t_go)},
      {"ph_export_rpc", SEC(t_go, t_export)},
      {"ph_notify_link", 0.0},
      {"ph_connect_dst", 0.0},
      {"ph_setown_dst_early", 0.0},
      {"ph_catchup", SEC(t_export, t_cu)},
      {"ph_cutover_barrier", SEC(t_cu, t_cb)},
      {"ph_final_drain", SEC(t_cb, t_drain)},
      {"ph_setown_dst", SEC(t_drain, t_setown_dst)},
      {"ph_flip_publish", SEC(t_setown_dst, t_flip)},
      {"ph_setown_src_drop", SEC(t_flip, t_srcdrop)},
      {"ph_total", SEC(t_start, t_srcdrop)},
      {"window_start_epoch_ms", (double)t_start_epoch_ms},
    };
    mig_phases.push_back({"catchup_rounds", (double)cu_rounds});
    mig_phases.push_back({"catchup_keys", (double)cu_keys});
    mig_phases.push_back({"catchup_mb", cu_bytes / 1e6});
    mig_phases.push_back({"catchup_secs", cu_secs});
    mig_phases.push_back({"catchup_converged", cu_converged ? 1.0 : 0.0});
    mig_phases.push_back({"final_drain_keys", (double)fd_keys});
    mig_phases.push_back({"ph_stop_quiesce", SEC(t_arm, t_quiesced)});
    mig_phases.push_back({"ph_stop_drain", SEC(t_pause0, t_paused)});
    mig_phases.push_back({"ph_stop_window", SEC(t_pause0, t_resume)});   // ★ the whole batch's downtime
    mig_phases.push_back({"stop_resume_ok", stop_resume_ok ? 1.0 : 0.0});
    mig_phases.push_back({"mig_mode", 1.0});
    mig_phases.push_back({"stop_scope_write", stopgo_reads_paused ? 0.0 : 1.0});
    mig_phases.push_back({"par_jobs", (double)NJ});
    mig_phases.push_back({"par_go_s", SEC(t_pause0, t_go)});   // stop start -> the N EXPORTs go out (pauses + drains)
    par_rows.clear();
    for (size_t i = 0; i < NJ; i++) {
      const Job& j = jobs[i];
      const std::string k = "par_j" + std::to_string(i + 1);
      mig_phases.push_back({k + "_time_s", SEC(t_pause0, j.t_done)});      // ★ this job's migration time
      mig_phases.push_back({k + "_from_go_s", SEC(t_go, j.t_done)});
      mig_phases.push_back({k + "_export_rpc_s", SEC(j.t_sent, j.t_ack)});
      char row[256];
      snprintf(row, sizeof row, "%zu,%llu,%llu,%d,%d,%s,%.4f,%.4f,%.4f,%zu,%d", i + 1,
               (unsigned long long)j.g.lo, (unsigned long long)j.g.hi, mig_src, P_DST, transfer_s.c_str(),
               SEC(t_pause0, j.t_done), SEC(t_go, j.t_done), SEC(j.t_sent, j.t_ack), j.npaths,
               (int)(j.ok && j.own_ok));
      par_rows.push_back(row);
    }
    fprintf(stderr, "[mig] g=[%llu,%llu) %d->%d transfer=%s  window=%.3fs  cutover_stall=%.3fs\n",
            (unsigned long long)m->lo, (unsigned long long)m->hi, mig_src, P_DST, transfer_s.c_str(),
            SEC(t_start, t_flip), SEC(relink ? t_export : t_cb, t_flip));
  };

  std::vector<std::thread> pool;
  std::thread ord_dispatcher;
  if (trace_order) {  // [trace-order 2026-10-20] W stream-affine workers + one dispatcher, no pools
    for (int w = 0; w < trace_workers; w++) pool.emplace_back(ord_worker, w);
    ord_dispatcher = std::thread(ord_dispatch);
  } else {
    if (g_ft_client && !g_mm_addr.empty()) {   // [ft] routes from the Migration Module (ROUTE = fold into the router; RESUMED = re-anchor)
      std::thread([&]() {
        const std::string host = g_mm_addr.substr(0, g_mm_addr.rfind(':'));
        const int port = std::stoi(g_mm_addr.substr(g_mm_addr.rfind(':') + 1));
        for (;;) {
          sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons((uint16_t)port);
          if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) { fprintf(stderr, "[ft] bad mm_addr %s\n", g_mm_addr.c_str()); return; }
          int fd = socket(AF_INET, SOCK_STREAM, 0);
          if (connect(fd, (sockaddr*)&a, sizeof(a)) != 0) { close(fd); std::this_thread::sleep_for(std::chrono::milliseconds(200)); continue; }
          { uint8_t hello[5] = {0x10, 0, 0, 0, 0}; if (!WriteN(fd, hello, 5)) { close(fd); continue; } }
          fprintf(stderr, "[ft] connected to the Migration Module at %s\n", g_mm_addr.c_str());
          for (;;) {
            uint8_t type; uint32_t len;
            if (!ReadN(fd, &type, 1) || !ReadN(fd, &len, 4)) break;
            std::string pl(len, '\0');
            if (len && !ReadN(fd, &pl[0], len)) break;
            if (type == 1 && len == 24) {   // ROUTE [lo u64][hi u64][src i32][dst i32]
              Mig m; m.state = MIG_MOVED; m.is_range = true;
              memcpy(&m.lo, pl.data(), 8); memcpy(&m.hi, pl.data() + 8, 8); memcpy(&m.src, pl.data() + 16, 4); memcpy(&m.dst, pl.data() + 20, 4);
              router.MigFold(m); g_ft_routes.fetch_add(1);
              fprintf(stderr, "[ft] route [%llu,%llu) -> s%d (from s%d)\n", (unsigned long long)m.lo, (unsigned long long)m.hi, m.dst, m.src);
            } else if (type == 2 && len == 8) {   // RESUMED [shift_us i64]: the stop-and-go window ended, re-anchor the open-loop schedules
              int64_t sh; memcpy(&sh, pl.data(), 8);
              sched_shift_us.store(sched_shift_us.load() + sh, std::memory_order_relaxed);
              sched_shift_rd_us.store(sched_shift_rd_us.load() + sh, std::memory_order_relaxed);
              fprintf(stderr, "[ft] resumed: schedules shifted by %lld us\n", (long long)sh);
            }
          }
          close(fd);
          fprintf(stderr, "[ft] Migration Module connection lost; reconnecting\n");
          std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
      }).detach();
    }
    for (int t = 0; t < put_threads; t++) pool.emplace_back(put_worker, t);
    for (int t = 0; t < scan_threads; t++) pool.emplace_back(scan_worker, t);
    for (int t = 0; t < get_threads; t++) pool.emplace_back(get_worker, t);   // [3-pool]
  }
  // [trace-replay 2026-10-17] the periodic [trace] cursor line (trace mode only; see trace_status_line)
  std::mutex trace_cv_mu; std::condition_variable trace_cv; bool trace_cv_stop = false;
  std::thread trace_status_thread;
  if (trace_data) trace_status_thread = std::thread([&] {
    std::unique_lock<std::mutex> lk(trace_cv_mu);
    for (auto next = start + seconds((long)trace_status_s); next < deadline;
         next += seconds((long)trace_status_s)) {
      if (trace_cv.wait_until(lk, next, [&] { return trace_cv_stop; })) return;
      trace_status_line();
    }
  });
  std::thread mig_thread;
  if (migrate_enable) mig_thread = std::thread([&] {
    if (mig_plan.empty()) { run_migration(mig_lo, mig_hi, mig_dst, mig_at_s); return; }
    if (mig_plan_parallel) { run_migration_batch(mig_at_s); return; }   // [par-mig] all entries at once, one stop
    // [multi-mig] sequential plan: entry 0 at migrate_at_s, then migrate_plan_gap_s after the
    // previous entry completes (each entry runs the full single-migration protocol + fold).
    double gap = f.Dbl("migrate_plan_gap_s", 5.0);
    double at = mig_at_s;
    for (size_t i = 0; i < mig_plan.size(); i++) {
      fprintf(stderr, "[multi-mig] plan %zu/%zu: [%llu,%llu) -> s%d @%.1fs\n", i + 1,
              mig_plan.size(), (unsigned long long)mig_plan[i][0],
              (unsigned long long)mig_plan[i][1], (int)mig_plan[i][2], at);
      run_migration(mig_plan[i][0], mig_plan[i][1], (int)mig_plan[i][2], at);
      if (migration_aborted) break;
      at = duration_cast<duration<double>>(steady_clock::now() - start).count() + gap;
    }
  });
  for (auto& t : pool) t.join();
  if (g_ft_client) fprintf(stderr, "[ft] client summary: moved_puts=%ld routes=%ld reconnects=%ld\n", g_ft_moved.load(), g_ft_routes.load(), g_ft_reconnects.load());
  if (ord_dispatcher.joinable()) ord_dispatcher.join();   // [trace-order 2026-10-20]
  if (mig_thread.joinable()) mig_thread.join();
  {  // [trace-replay 2026-10-17] stop + join the status timer (prompt even mid-interval)
    std::lock_guard<std::mutex> lk(trace_cv_mu);
    trace_cv_stop = true;
  }
  trace_cv.notify_all();
  if (trace_status_thread.joinable()) trace_status_thread.join();
  if (migration_log_enabled) {
    if (migration_log_reports.empty()) {
      fprintf(stderr, "[migration-log] no migration was measured; run INVALID\n");
      migration_aborted = true;
    }
    std::string measurement_error;
    if (!migration::WriteMigrationLogReports(out_dir, migration_log_reports, &measurement_error)) {
      fprintf(stderr, "[migration-log] %s; run INVALID\n", measurement_error.c_str());
      migration_aborted = true;
    }
  }
  double secs = duration_cast<duration<double>>(steady_clock::now() - start).count();
  const int64_t run_end_wall = run_anchor.empty() ? 0 : SstWallUs();

  // ---- aggregate ----
  Histogram put_all, scan_all, get_all;
  uint64_t put_total = 0, scan_total = 0, fo = 0, scan_b = 0, get_total = 0, get_b = 0;
  for (int t = 0; t < put_threads; t++) { put_all.Merge(put_h[t]); put_total += put_cnt[t]; }
  if (strict_put_errors) {
    if (put_total == 0) put_failure("no_successful_puts", -1, -1);
    printf("PUT integrity: success=%llu errors=0\n", (unsigned long long)put_total);
  }
  for (int t = 0; t < scan_threads; t++) { scan_all.Merge(scan_h[t]); scan_total += scan_cnt[t]; fo += fanout_sum[t]; scan_b += scan_bytes_t[t]; }
  for (int t = 0; t < get_threads; t++) { get_all.Merge(get_h[t]); get_total += get_cnt[t]; get_b += get_bytes_t[t]; }
  if (!run_anchor.empty()) SstPhaseAnchor(run_anchor, "run", "end", run_end_wall,
                                         (int64_t)(secs * 1000000), put_total, get_total, scan_total);
  uint64_t get_empty_total = 0, scan_empty_total = 0, get_empty_window_total = 0;
  uint64_t get_retry_attempts_total = 0, get_retry_recovered_total = 0,
           scan_get_retry_attempts_total = 0,
           scan_get_retry_recovered_total = 0;
  for (int t = 0; t < get_threads; t++) { get_empty_total += get_empty[t]; get_empty_window_total += get_empty_window[t]; }
  for (int t = 0; t < get_threads; t++) {
    get_retry_attempts_total += get_retry_attempts[t];
    get_retry_recovered_total += get_retry_recovered[t];
  }
  uint64_t scan_dbl_ops_total = 0, scan_dbl_sub_total = 0, scan_redir_attempts_total = 0, scan_redir_recovered_total = 0;
  for (int t = 0; t < scan_threads; t++) {
    scan_empty_total += scan_empty[t];
    scan_get_retry_attempts_total += scan_get_retry_attempts[t];
    scan_get_retry_recovered_total += scan_get_retry_recovered[t];
    scan_dbl_ops_total += scan_dbl_ops[t]; scan_dbl_sub_total += scan_dbl_sub[t];
    scan_redir_attempts_total += scan_redir_attempts[t]; scan_redir_recovered_total += scan_redir_recovered[t];
  }

  auto imbalance = [&](bool put) {
    uint64_t mx = 0, sum = 0;
    std::cout << (put ? "  per-shard put_ops :" : "  per-shard scan_ops:");
    for (int s = 0; s < N; s++) {
      uint64_t o = put ? shards[s]->put_ops.load() : shards[s]->scan_ops.load();
      std::cout << " s" << s << "=" << o; mx = std::max(mx, o); sum += o;
    }
    double mean = N ? (double)sum / N : 0;
    std::cout << "\n  " << (put ? "PUT" : "SCAN") << " imbalance = " << (mean ? mx / mean : 0)
              << " (max/mean; KEY-RANGE " << (put ? "write" : "read") << "-hotspot→↑)\n";
  };

  std::cout << "\nelapsed=" << secs << "s  (fixed-time; throughput = ops processed / elapsed)\n";

  // [empty-response 2026-09-21] Loud, unmissable. A GET with no value or a scan
  // with no records is never legitimate in this harness (LOAD writes every key
  // in [0,key_space), the workload draws only from that range, and the relink
  // cutover has its own double-read fallback). These are EXCLUDED from the op
  // counters above, so if this line is nonzero the cell is suspect and the
  // throughput printed is the rate of REAL ops only.
  if (get_empty_total || scan_empty_total) {
    std::cout << "\n★★ EMPTY RESPONSES — CELL IS SUSPECT ★★\n"
              << "   GET returned no value : " << get_empty_total
              << (get_total + get_empty_total
                    ? "  (" + std::to_string(100.0 * get_empty_total / (get_total + get_empty_total)) + "% of GET attempts)"
                    : "")
              // [relink window empties 2026-10-10] the split gate 3 asks for: a live relink expects
              // window == 'relink GET miss repair' attempts - recovered (L1+ read hole between the
              // src drop inside the export and dst SETOWN(1)) and post-flip == 0; a nonzero
              // post-flip count is the compaction-drop / unserved-range signal. The headline line
              // above keeps the total (make_decomp_fig.py reads it; its dagger should move to
              // post-flip).
              << "\n   GET empties by phase  : window=" << get_empty_window_total
              << " post-flip=" << (get_empty_total - get_empty_window_total)
              << "  (window = issued in the relink window / before the flip was recorded)"
              << "\n   SCAN returned no rows : " << scan_empty_total
              << (scan_total + scan_empty_total
                    ? "  (" + std::to_string(100.0 * scan_empty_total / (scan_total + scan_empty_total)) + "% of scan attempts)"
                    : "")
              << "\n   Most likely: the LOAD was truncated, or a migration left a range unserved"
              << (get_empty_total && get_empty_total == get_empty_window_total && !scan_empty_total
                    ? ";\n   here every GET empty is a window one (live relink L1+ read hole) -- judge by post-flip == 0.\n"
                    : ".\n")
              << "   Cross-check the server-side counters (kgstats get_cnt / seek_cnt) before using this cell.\n";
  } else {
    std::cout << "empty responses: none (every GET returned a value, every scan returned rows)\n";
  }
  if (trace_order) {  // [trace-order 2026-10-20] dispatcher bookkeeping + the expected-miss probes
    uint64_t pm = 0, ph = 0, issued = 0;
    for (int w = 0; w < trace_workers; w++) { pm += ord_probe_miss[w]; ph += ord_probe_hit[w]; }
    for (auto& v : ord_issued) issued += v.load();
    std::cout << "[trace] ordered replay: dispatched=" << ord_dispatched.load() << " issued=" << issued
              << " queue-full stalls=" << ord_stalls.load() << " workers=" << trace_workers << " pipeline=" << OPIPE << " conns/shard=" << OCONN
              << " | expected-miss probes: missed=" << pm << " unexpectedly-hit=" << ph
              << " (probes are inside the GET counts above; the empty-response check excludes them)\n";
    { uint64_t re = 0; for (int w = 0; w < trace_workers; w++) re += ord_race_empty[w];
      char pct[32]; snprintf(pct, sizeof pct, "%.6f", get_total ? 100.0 * (double)re / (double)get_total : 0.0);
      std::cout << "[trace] race empties: " << re << " (" << pct << "% of GETs) -- empty GETs whose key had an earlier PUT from "
                   "another session still unacknowledged at send time (cross-session race of a lagging replay, TRACE_REPLAY "
                   "spec 5.5); booked as completed lookups and NOT counted by the empty-response check above\n"; }
    if (ord_dead.load())
      std::cout << "\n★★ ORDERED REPLAY: " << ord_dead.load() << " worker(s) DIED, " << ord_dropped.load()
                << " ops dropped by the dispatcher -- CELL IS SUSPECT (see the '[trace] ★ ordered worker' lines; exit 3)\n";
    Histogram req_all; uint64_t req_total = 0;
    for (int w = 0; w < trace_workers; w++) { req_all.Merge(req_h[w]); req_total += req_cnt[w]; }
    std::cout << "\n==== REQ  (ordered replay: all ops of one (stream,pos) group, first scheduled send -> last completion) ====\n";
    std::cout << "  throughput = " << (uint64_t)(req_total / secs) << " req/s   (n=" << req_total << ")\n";
    req_all.Print("REQ");
    { FILE* rf = fopen((out_dir + "/req_cdf.csv").c_str(), "w"); if (rf) { req_all.WriteCDFCsv(rf); fclose(rf); }
      for (int ph3 = 0; ph3 < 3; ph3++) {
        Histogram hp;
        for (int w = 0; w < trace_workers; w++) hp.Merge(req_ph[w][ph3]);
        char fn[160]; snprintf(fn, sizeof fn, "%s/req_cdf_P%d.csv", out_dir.c_str(), ph3 + 1);
        FILE* pf2 = fopen(fn, "w"); if (pf2) { hp.WriteCDFCsv(pf2); fclose(pf2); }
      } }
  }
  {  // [put status 2026-10-16]
    uint64_t put_fail_total = 0;
    for (int t = 0; t < put_threads; t++) put_fail_total += put_fail[t];
    if (put_fail_total) {
      std::cout << "\n★★ PUT FAILURES — CELL IS SUSPECT ★★\n"
                << "   PUT acked with an error status : " << put_fail_total
                << (put_total ? "  (" + std::to_string(100.0 * put_fail_total / put_total) + "% of acked PUTs)" : "")
                << "\n   The server's db->Put failed (a background error stops a DB's writes); see the srv log's"
                << " [put-fail] lines and the shard's RocksDB LOG. These PUTs are inside the PUT counters above.\n";
    } else {
      std::cout << "put failures: none (every PUT ack had status 0)\n";
    }
  }
  if (get_retry_attempts_total) {
    std::cout << (mig_transfer == XFER_RELINK ? "relink GET miss repair: attempts=" : "copy GET miss redirect: attempts=")
              << get_retry_attempts_total
              << " recovered=" << get_retry_recovered_total << "\n";
  }
  if (scan_get_retry_attempts_total) {
    std::cout << "relink read_op=get miss repair: attempts="
              << scan_get_retry_attempts_total
              << " recovered=" << scan_get_retry_recovered_total << "\n";
  }
  // [scan double-read / redirect 2026-10-30] the SCAN side of the live-migration cost, next to the GET lines above
  if (scan_dbl_ops_total) {
    std::cout << "relink SCAN double-read: ops=" << scan_dbl_ops_total
              << " extra_sub_requests=" << scan_dbl_sub_total << "\n";
  }
  if (scan_redir_attempts_total) {
    std::cout << "SCAN redirect: attempts=" << scan_redir_attempts_total
              << " recovered=" << scan_redir_recovered_total << "\n";
  }

  {  // [dbl-read 2026-10-30] the per-event rows (see NoteDbl); tools/dblread_ra.py joins them with the servers' dbl=1 samples
    std::lock_guard<std::mutex> lk(g_dbl_mu);
    if (!g_dbl_rows.empty()) {
      FILE* df = fopen((out_dir + "/dblread_ops.csv").c_str(), "w");
      if (df) {
        fputs("ts,kind,lo,hi,first_shard,first_n,second_shard,second_n,winner\n", df);
        for (auto& r : g_dbl_rows) fputs(r.c_str(), df);
        fclose(df);
      }
      std::cout << "[dbl-read] dblread_ops.csv: " << g_dbl_rows.size()
                << " double-read events (get_relink / get_relink_wait / get_redirect / scan_dbl / scan_redirect)\n";
    }
  }

  std::cout << "\n==== PUT  (pool=" << put_threads << " threads, region~supply) ====\n";
  std::cout << "  throughput = " << (uint64_t)(put_total / secs) << " put/s   (n=" << put_total << ")\n";
  put_all.Print("PUT"); imbalance(true);

  std::cout << "\n==== SCAN (pool=" << scan_threads << " threads, region~demand) ====\n";
  std::cout << "  throughput = " << (uint64_t)(scan_total / secs) << " scan/s  (n=" << scan_total << ")\n";
  scan_all.Print("SCAN");
  std::cout << "  SCAN mean fan-out = " << (scan_total ? (double)fo / scan_total : 0)
            << "  (HASH→N=" << N << ", KEY-RANGE→1~2)\n";
  std::cout << "  SCAN bytes merged = " << (scan_b >> 20) << " MiB, "
            << (secs ? (double)(scan_b >> 20) / secs : 0) << " MiB/s\n";
  imbalance(false);

  // [3-pool] GET pool report + the ACHIEVED op mix — the readout for the thread-count lever
  // (by design: tune PUT_T/GET_T/SCAN_T until this lands near the target ratio).
  if (get_threads > 0) {
    std::cout << "\n==== GET  (pool=" << get_threads << " threads, region~demand) ====\n";
    std::cout << "  throughput = " << (uint64_t)(get_total / secs) << " get/s   (n=" << get_total << ")\n";
    get_all.Print("GET");
    std::cout << "  GET bytes = " << (get_b >> 20) << " MiB, "
              << (secs ? (double)(get_b >> 20) / secs : 0) << " MiB/s\n";
    { uint64_t mx = 0, sum = 0;
      std::cout << "  per-shard get_ops :";
      for (int s = 0; s < N; s++) { uint64_t o = shards[s]->get_ops.load();
        std::cout << " s" << s << "=" << o; mx = std::max(mx, o); sum += o; }
      double mean = N ? (double)sum / N : 0;
      std::cout << "\n  GET imbalance = " << (mean ? mx / mean : 0) << " (max/mean)\n"; }
    uint64_t tot = put_total + get_total + scan_total;
    if (tot) printf("  ACHIEVED op mix  put:get:scan = %.1f : %.1f : %.1f  (n=%llu)\n",
                    100.0 * put_total / tot, 100.0 * get_total / tot, 100.0 * scan_total / tot,
                    (unsigned long long)tot);
  }

  // ---- per-region throughput + tail: the resharding signal (PUT & SCAN decoupled) ----
  const char* mtag = (mode == GroupMode::kHash) ? "hash" : "keyrange";
  char tg[48];
  printf("\n  per-region (KEY-RANGE: hot region tail diverges; HASH: flat):\n");
  printf("    %-4s %12s %12s %12s %12s\n", "reg", "put/s", "put_p99us", "scan/s", "scan_p99us");
  std::vector<double> rp99_put(num_regions, 0), rp99_scan(num_regions, 0);  // dispersion inputs
  FILE* prf = fopen((out_dir + "/per_region.csv").c_str(), "w");
  if (prf) fprintf(prf, "region,put_s,put_p99_us,scan_s,scan_p99_us\n");
  for (int r = 0; r < num_regions; r++) {
    Histogram pr, sr; uint64_t po = 0, so = 0;
    for (int t = 0; t < put_threads; t++) { pr.Merge(put_rh[t][r]); po += reg_put[t][r]; }
    for (int t = 0; t < scan_threads; t++) { sr.Merge(scan_rh[t][r]); so += reg_scan[t][r]; }
    rp99_put[r] = pr.Percentile(99); rp99_scan[r] = sr.Percentile(99);
    printf("    r%-3d %12.0f %12.1f %12.0f %12.1f\n", r,
           secs ? po / secs : 0, rp99_put[r], secs ? so / secs : 0, rp99_scan[r]);
    if (prf) fprintf(prf, "%d,%.1f,%.1f,%.1f,%.1f\n", r, secs ? po/secs : 0, rp99_put[r], secs ? so/secs : 0, rp99_scan[r]);
    snprintf(tg, sizeof tg, "%s_PUT_r%d", mtag, r);  pr.DumpCDF(tg);   // per-region CDF (stdout)
    snprintf(tg, sizeof tg, "%s_SCAN_r%d", mtag, r); sr.DumpCDF(tg);
  }
  if (prf) fclose(prf);
  // [3-pool] per-region GET table -> its OWN csv (per_region.csv's schema stays untouched for
  // every existing plot script; a 2-pool run emits no new file at all).
  if (get_threads > 0) {
    FILE* gf = fopen((out_dir + "/per_region_get.csv").c_str(), "w");
    if (gf) fprintf(gf, "region,get_s,get_p99_us\n");
    for (int r = 0; r < num_regions; r++) {
      Histogram gr; uint64_t go = 0;
      for (int t = 0; t < get_threads; t++) { gr.Merge(get_rh[t][r]); go += reg_get[t][r]; }
      if (gf) fprintf(gf, "%d,%.1f,%.1f\n", r, secs ? go / secs : 0, gr.Percentile(99));
      snprintf(tg, sizeof tg, "%s_GET_r%d", mtag, r); gr.DumpCDF(tg);
    }
    if (gf) fclose(gf);
  }

  // overall empirical latency CDF: stdout CDFPT (keygroup plot) + CSV (②③)
  snprintf(tg, sizeof tg, "%s_PUT", mtag);  put_all.DumpCDF(tg);
  snprintf(tg, sizeof tg, "%s_SCAN", mtag); scan_all.DumpCDF(tg);
  { FILE* f = fopen((out_dir + "/put_cdf.csv").c_str(), "w");  if (f) { put_all.WriteCDFCsv(f);  fclose(f); }
    f = fopen((out_dir + "/scan_cdf.csv").c_str(), "w"); if (f) { scan_all.WriteCDFCsv(f); fclose(f); } }
  if (get_threads > 0) {  // [3-pool]
    snprintf(tg, sizeof tg, "%s_GET", mtag); get_all.DumpCDF(tg);
    FILE* f = fopen((out_dir + "/get_cdf.csv").c_str(), "w"); if (f) { get_all.WriteCDFCsv(f); fclose(f); }
    for (size_t wi = 0; wi < cdf_wins.size(); wi++) {  // [cdf-windows] per-window steady CDFs
      Histogram wall;
      for (int t = 0; t < get_threads; t++) wall.Merge(get_wh[t][wi]);
      char wn[128];
      snprintf(wn, sizeof wn, "%s/get_cdf_w%d_%d.csv", out_dir.c_str(),
               (int)cdf_wins[wi].first, (int)cdf_wins[wi].second);
      FILE* wf = fopen(wn, "w");
      if (wf) { wall.WriteCDFCsv(wf); fclose(wf); }
    }
  }

  if (mig_tail_w > 0 && migrate_enable) {  // [mig tail windows] before / during / after CDFs + one summary line per op
    const char* wname[3] = {"before", "during", "after"};
    auto dump = [&](const char* op, std::vector<std::array<Histogram, 3>>& per_thread) {
      if (per_thread.empty()) return;
      char line[512]; int o = snprintf(line, sizeof line, "[mig-tail] %s W=%.0fs", op, mig_tail_w);
      for (int w = 0; w < 3; w++) {
        Histogram all;
        for (auto& th : per_thread) all.Merge(th[w]);
        char fn[160];
        snprintf(fn, sizeof fn, "%s/%s_cdf_mig_%s.csv", out_dir.c_str(), op, wname[w]);
        FILE* wf = fopen(fn, "w");
        if (wf) { all.WriteCDFCsv(wf); fclose(wf); }
        o += snprintf(line + o, sizeof line - o, " | %s n=%llu mean=%.0fus p50=%.0f p99=%.0f p999=%.0f max=%.0f", wname[w],
                      (unsigned long long)all.Count(), all.Mean(), all.Percentile(50), all.Percentile(99), all.Percentile(99.9),
                      all.Percentile(100));
      }
      std::cout << line << "\n";
    };
    dump("get", get_mw); dump("scan", scan_mw); dump("put", put_mw);
  }

  if (lat_bin_ms) {  // [lat-bins] per-bin latency histograms (every op, no sampling)
    FILE* lf = fopen((out_dir + "/latency_bins.csv").c_str(), "w");
    if (lf) {
      fprintf(lf, "bin_s,op,shard,cls,us_lo,us_hi,n\n");
      const char* opn[3] = {"get", "put", "scan"};
      uint64_t rows = 0, tot = 0;
      for (size_t b = 0; b < lb_nbins; b++)
        for (int op = 0; op < 3; op++)
          for (int sh = 0; sh < N; sh++)
            for (int c = 0; c < 2; c++) {
              const size_t base = ((((size_t)b * 3 + op) * N + sh) * 2 + c) * kLbB;
              for (int k = 0; k < kLbB; k++) {
                const uint32_t v = lb_cnt[base + k].load(std::memory_order_relaxed);
                if (!v) continue;
                fprintf(lf, "%.3f,%s,%d,%d,%.1f,%.1f,%u\n", (double)b * (double)lat_bin_ms / 1000.0, opn[op], sh, c,
                        k ? std::pow(2.0, k / 16.0) : 0.0, std::pow(2.0, (k + 1) / 16.0), v);
                rows++; tot += v;
              }
            }
      fclose(lf);
      std::cout << "[lat-bins] latency_bins.csv: " << tot << " ops in " << rows << " rows, bin " << lat_bin_ms
                << " ms by issue time, class 1 = keys [" << lb_lo << "," << lb_hi << ")\n";
    }
  }

  // [measure ④] time-series avg latency (shows pre/spike/post around migration)
  { FILE* f = fopen((out_dir + "/latency_timeseries.csv").c_str(), "w");
    if (f) {
      // [3-pool] a run WITH a GET pool appends get_avg_us,get_n columns; the 2-pool schema is
      // byte-identical to before (per-run make_plots.py copies mean cross-run schema drift is fine,
      // but the default path must not move).
      fprintf(f, get_threads > 0 ? "t_s,put_avg_us,put_n,scan_avg_us,scan_n,get_avg_us,get_n\n"
                                 : "t_s,put_avg_us,put_n,scan_avg_us,scan_n\n");
      for (size_t b = 0; b < TS_N; b++) {
        uint64_t ps = 0, pc = 0, ss = 0, sc = 0, gs2 = 0, gc = 0;
        for (int t = 0; t < put_threads; t++)  { ps += put_ts[t][b].first;  pc += put_ts[t][b].second; }
        for (int t = 0; t < scan_threads; t++) { ss += scan_ts[t][b].first; sc += scan_ts[t][b].second; }
        for (int t = 0; t < get_threads; t++)  { gs2 += get_ts[t][b].first; gc += get_ts[t][b].second; }
        // [stopgo spec §10] emit zero-op buckets in stopgo so the stop window is a visible
        // zero-throughput band, not silently-missing rows. Live: skip empty buckets as before.
        if (!pc && !sc && !gc && !stopgo) continue;
        if (get_threads > 0)
          fprintf(f, "%.1f,%.1f,%llu,%.1f,%llu,%.1f,%llu\n", b * TS_MS / 1000.0,
                  pc ? (double)ps/pc : 0, (unsigned long long)pc, sc ? (double)ss/sc : 0, (unsigned long long)sc,
                  gc ? (double)gs2/gc : 0, (unsigned long long)gc);
        else
          fprintf(f, "%.1f,%.1f,%llu,%.1f,%llu\n", b * TS_MS / 1000.0,
                  pc ? (double)ps/pc : 0, (unsigned long long)pc, sc ? (double)ss/sc : 0, (unsigned long long)sc);
      }
      fclose(f);
    }
  }

  // [put_rtt] client-side per-PUT split series (only with --put_rtt=1)
  if (put_rtt) {
    FILE* f = fopen((out_dir + "/put_rtt_timeseries.csv").c_str(), "w");
    uint64_t Tn = 0, Tr = 0, Tc = 0, Ts = 0;
    if (f) {
      fprintf(f, "t_s,n,rtt_avg_us,cli_avg_us,sleep_avg_us\n");
      for (size_t b = 0; b < TS_N; b++) {
        uint64_t n = 0, r = 0, c = 0, sl = 0;
        for (int t = 0; t < put_threads; t++) { const RttB& x = put_rtt_ts[t][b]; n += x.n; r += x.rtt; c += x.cli; sl += x.sleep; }
        if (!n) continue;
        Tn += n; Tr += r; Tc += c; Ts += sl;
        fprintf(f, "%.1f,%llu,%.1f,%.1f,%.1f\n", b * TS_MS / 1000.0, (unsigned long long)n,
                (double)r / n, (double)c / n, (double)sl / n);
      }
      fclose(f);
    }
    if (Tn) printf("\n  [put_rtt] whole-run per-PUT: rtt=%.1fus cli=%.1fus sleep=%.1fus (n=%llu, threads=%d, pipe=%d)\n",
                   (double)Tr / Tn, (double)Tc / Tn, (double)Ts / Tn, (unsigned long long)Tn, put_threads, PIPE);
  }

  // [measure ①] migration breakdown (decoupled phase times)
  if (!mig_phases.empty()) {
    FILE* f = fopen((out_dir + "/migration_breakdown.csv").c_str(), "w");
    if (f) { fprintf(f, "phase,seconds\n");
      for (auto& p : mig_phases) fprintf(f, "%s,%.4f\n", p.first.c_str(), p.second);
      fclose(f); }
    printf("\n  migration breakdown:");
    for (auto& p : mig_phases) printf(" %s=%.3fs", p.first.c_str(), p.second);
    printf("\n");
  }
  // [par-mig 2026-11-13] one row per job of a parallel plan (time_s = stop start -> installed at the destination)
  if (!par_rows.empty()) {
    FILE* f = fopen((out_dir + "/migration_parallel.csv").c_str(), "w");
    if (f) { fprintf(f, "job,lo,hi,src,dst,transfer,time_s,from_go_s,export_rpc_s,relinked_paths,ok\n");
      for (auto& r : par_rows) fprintf(f, "%s\n", r.c_str());
      fclose(f); }
  }

  // [measure §9 / a] per-region tail dispersion split by phase: P1=before-migration vs
  // P3=after-migration. The flattening (imbalance/CV down, Jain up) from P1->P3 is the
  // resharding-effect evidence. (G0/no-reshard: all ops in P1; P3 empty.)
  // The per-region p99 vector below is ALSO written out per region (per_region_phase.csv), not just
  // collapsed into the three dispersion scalars. A controlled migration puts two identically-hot
  // groups on the source and moves exactly one, so the readout is "moved region vs stayed region,
  // after the migration" -- and only the P3 histogram isolates that. per_region.csv covers the whole
  // run, where the pre-migration 150s dominates the tail and hides the effect entirely (0810_c_1:
  // moved r2 219ms vs stayed r1 214ms whole-run, i.e. no visible difference at all).
  {
    FILE* f = fopen((out_dir + "/dispersion.csv").c_str(), "w");
    if (f) fprintf(f, "phase,op,imbalance_ratio,cv,jain,n_regions\n");
    FILE* pf = fopen((out_dir + "/per_region_phase.csv").c_str(), "w");
    if (pf) fprintf(pf, "phase,op,region,n,mean_us,p50_us,p99_us\n");
    auto disp = [&](int phase, const char* op, std::vector<std::vector<Histogram>>& rh, int nthreads) {
      std::vector<double> p99(num_regions, 0);
      for (int r = 0; r < num_regions; r++) {
        Histogram h; for (int t = 0; t < nthreads; t++) h.Merge(rh[t][r]);
        p99[r] = h.Percentile(99);
        // Mean is exact (running sum), unlike the bucketed percentiles -- prefer it when comparing
        // a cache-hit region against a cache-miss one, where the whole distribution shifts.
        if (pf) fprintf(pf, "%d,%s,%d,%llu,%.1f,%.1f,%.1f\n", phase, op, r,
                        (unsigned long long)h.Count(), h.Mean(), h.Percentile(50), p99[r]);
      }
      int n = 0; double sum = 0, sum2 = 0, mx = 0, mn = 1e18;
      for (double v : p99) { if (v <= 0) continue; n++; sum += v; sum2 += v*v; mx = std::max(mx, v); mn = std::min(mn, v); }
      double mean = n ? sum/n : 0, var = n ? (sum2/n - mean*mean) : 0;
      double cv = mean ? std::sqrt(var < 0 ? 0 : var)/mean : 0;
      double jain = sum2 ? (sum*sum)/(n*sum2) : 0, imb = mn > 0 ? mx/mn : 0;
      printf("  dispersion P%d %-4s: imbalance=%.2f  CV=%.3f  Jain=%.3f  (n=%d)\n", phase, op, imb, cv, jain, n);
      if (f) fprintf(f, "%d,%s,%.4f,%.4f,%.4f,%d\n", phase, op, imb, cv, jain, n);
    };
    disp(1, "put", put_rh1, put_threads);  disp(1, "scan", scan_rh1, scan_threads);
    disp(3, "put", put_rh3, put_threads);  disp(3, "scan", scan_rh3, scan_threads);
    if (get_threads > 0) { disp(1, "get", get_rh1, get_threads); disp(3, "get", get_rh3, get_threads); }
    if (f) fclose(f);
    if (pf) fclose(pf);
  }

  // [src-phase 2026-09-22] per-SHARD GET/SCAN latency by phase (P1 before / P2 during / P3 after) and
  // one CDF file per (op, shard, phase). Read the migration SOURCE's P1 vs P2 for cache pollution; P3 on
  // the source also reflects its shrunken working set (the moved range left), so keep that caveat.
  {
    FILE* pf = fopen((out_dir + "/per_shard_phase.csv").c_str(), "w");
    if (pf) fprintf(pf, "phase,op,shard,n,mean_us,p50_us,p90_us,p99_us,p999_us,max_us\n");
    auto emit = [&](const char* op, std::vector<std::vector<std::array<Histogram, 3>>>& sph, int nthreads) {
      for (int s = 0; s < N; s++) for (int ph = 0; ph < 3; ph++) {
        Histogram h; for (int t = 0; t < nthreads; t++) h.Merge(sph[t][s][ph]);
        if (!h.Count()) continue;
        if (pf) fprintf(pf, "%d,%s,%d,%llu,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f\n", ph + 1, op, s,
                        (unsigned long long)h.Count(), h.Mean(), h.Percentile(50), h.Percentile(90),
                        h.Percentile(99), h.Percentile(99.9), h.Percentile(100));
        char fn[512]; snprintf(fn, sizeof fn, "%s/%s_cdf_s%d_P%d.csv", out_dir.c_str(), op, s, ph + 1);
        FILE* cf = fopen(fn, "w"); if (cf) { h.WriteCDFCsv(cf); fclose(cf); }
      }
    };
    if (get_threads > 0) emit("get", get_sph, get_threads);
    if (scan_threads > 0) emit("scan", scan_sph, scan_threads);
    if (put_threads > 0) emit("put", put_sph, put_threads);   // [put-phase 2026-09-24]
    if (pf) fclose(pf);
  }

  // [measure c] per-shard throughput — load (im)balance evidence (resharding relieves hot shard)
  { FILE* f = fopen((out_dir + "/per_shard_throughput.csv").c_str(), "w");
    if (f) {
      // [3-pool] get columns appended only when the GET pool ran (2-pool schema untouched).
      fprintf(f, get_threads > 0 ? "shard,put_ops,scan_ops,put_tput_s,scan_tput_s,get_ops,get_tput_s\n"
                                 : "shard,put_ops,scan_ops,put_tput_s,scan_tput_s\n");
      for (int s = 0; s < N; s++) {
        uint64_t po = shards[s]->put_ops.load(), so = shards[s]->scan_ops.load();
        if (get_threads > 0) {
          uint64_t go = shards[s]->get_ops.load();
          fprintf(f, "%d,%llu,%llu,%.1f,%.1f,%llu,%.1f\n", s, (unsigned long long)po,
                  (unsigned long long)so, secs ? po/secs : 0, secs ? so/secs : 0,
                  (unsigned long long)go, secs ? go/secs : 0);
        } else {
          fprintf(f, "%d,%llu,%llu,%.1f,%.1f\n", s, (unsigned long long)po, (unsigned long long)so,
                  secs ? po/secs : 0, secs ? so/secs : 0);
        }
      }
      fclose(f);
    }
  }

  printf("\n[measure] CSVs -> %s/ (per_region, per_region_phase[P1/P3], put_cdf, scan_cdf, "
         "latency_timeseries, dispersion[P1/P3], per_shard_throughput%s)\n", out_dir.c_str(),
         mig_phases.empty() ? "" : ", migration_breakdown[+window_start/end_s]");
  if (migration_aborted) {
    fprintf(stderr, "[mig] migration aborted; this run is INVALID\n");
    return 2;
  }
  if (trace_order && ord_dead.load()) {   // [trace-order 2026-10-20] a dead worker = an incomplete replay
    fprintf(stderr, "[trace] %llu ordered worker(s) died; this run is SUSPECT\n", (unsigned long long)ord_dead.load());
    return 3;
  }
  return 0;
}
