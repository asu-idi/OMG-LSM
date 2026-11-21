// migcoord -- the Migration Module as its own process (failure-tolerance cells).
//
// Drives OMG migrations over the servers' wire protocol (common/wire.h), keeps the migration log on shared storage
// (common/ft_log.h, HDFS), pushes route changes to the load generators (userclient --mm_addr), and at start recovers
// every migration the log shows unfinished: not committed -> undo, committed -> redo.
//
//   migcoord --shards=h:p,h:p,... --ft_hdfs=<namenode>:9000 --ft_log_root=/ftlog/<cell> --mm_port=50200
//            --mig_mode=stopgo|live --plan="lo:hi:src:dst@at_s;..." [--drop_delay_s=5] [--batch_kb=256]
//            [--out=/path/mm_timeline.csv] [--recover_only=1] [--step_gap_s=0]
//   env FT_CRASH_FILE: cooperative crash points mm_before_commit / mm_after_commit (common/ft_crash.h)
//
// Protocol per migration X = [lo,hi) from src to dst (paper steps in brackets):
//   stop-and-go: STARTED[1] -> PREPARE(dst) -> PAUSE(dst) -> GETSEQ(dst) -> PAUSE(src) -> EXPORT(src)[2,3,4]
//                -> COMMITTED[5] -> SETOWN(dst,1) -> ROUTE -> RESUME(src,dst) -> SETOWN(src,0)[6,7] -> memtable copy flushed -> DONE
//   live:        STARTED -> PREPARE -> GETSEQ -> EXPORT (src keeps serving X) -> WAL_SLICE rounds (catch-up from the source's
//                write-ahead log) -> FENCE(src) -> final WAL_SLICE -> COMMITTED -> SETOWN(dst,1) -> ROUTE -> FENCE off
//                -> SETOWN(src,0) -> memtable copy flushed -> DONE
//   any failure before COMMITTED: ABORTING -> UNDO(dst) -> RESUME / FENCE off -> ABORTED.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdarg>
#include <functional>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/ft_crash.h"
#include "common/ft_log.h"
#include "common/wire.h"

using namespace std::chrono;
using namespace keygroup;

static long long NowMs() { return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count(); }
static void Log(const char* fmt, ...) __attribute__((format(printf, 1, 2)));
static void Log(const char* fmt, ...) {
  char b[1024];
  va_list ap; va_start(ap, fmt); vsnprintf(b, sizeof b, fmt, ap); va_end(ap);
  fprintf(stderr, "[mm %lld] %s\n", NowMs(), b);
  fflush(stderr);
}

struct Shard { std::string host; int port = 0; };
static std::vector<Shard> g_shards;
static FILE* g_timeline = nullptr;
static std::mutex g_timeline_mu;
static void Mark(const std::string& id, const char* ev, const std::string& detail = "") {
  std::lock_guard<std::mutex> lk(g_timeline_mu);
  if (g_timeline) { fprintf(g_timeline, "%s,%s,%lld,%s\n", id.c_str(), ev, NowMs(), detail.c_str()); fflush(g_timeline); }
  Log("%s %s %s", id.c_str(), ev, detail.c_str());
}

// ---- connections ----
static int Conn(const Shard& sh, int timeout_s) {
  sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons((uint16_t)sh.port);
  if (inet_pton(AF_INET, sh.host.c_str(), &a.sin_addr) != 1) return -1;
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  int nd = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
  timeval tv{timeout_s, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  if (connect(fd, (sockaddr*)&a, sizeof(a)) != 0) { close(fd); return -1; }
  return fd;
}
// Fail-stop: a dead participant comes back; wait for it (logged every 5 s), up to deadline_s.
static int ConnRetry(int shard, int timeout_s, double deadline_s = 900.0) {
  const auto t0 = steady_clock::now(); int tries = 0;
  for (;;) {
    int fd = Conn(g_shards[shard], timeout_s);
    if (fd >= 0) { if (tries) Log("s%d reachable again after %.1f s", shard, duration<double>(steady_clock::now() - t0).count()); return fd; }
    if (duration<double>(steady_clock::now() - t0).count() > deadline_s) return -1;
    if (tries++ % 25 == 0) Log("waiting for s%d (%s:%d) ...", shard, g_shards[shard].host.c_str(), g_shards[shard].port);
    std::this_thread::sleep_for(milliseconds(200));
  }
}
static void AppendGroup(std::string& m, uint64_t lo, uint64_t hi) {
  m.push_back(0); m.append((const char*)&lo, 8); m.append((const char*)&hi, 8);
}
static bool SendCtl(int fd, uint8_t op) { uint8_t st = 1; return fd >= 0 && WriteN(fd, &op, 1) && ReadN(fd, &st, 1) && st == 0; }
static bool Prepare(int fd, uint64_t lo, uint64_t hi) {
  std::string m; m.push_back((char)OP_MIG_PREPARE); AppendGroup(m, lo, hi);
  uint8_t st = 1; return WriteN(fd, m.data(), m.size()) && ReadN(fd, &st, 1) && st == 0;
}
static bool Setown(int fd, uint8_t add, uint64_t lo, uint64_t hi) {
  std::string m; m.push_back((char)OP_MIG_SETOWN); m.push_back((char)add); AppendGroup(m, lo, hi);
  uint8_t st = 1; return WriteN(fd, m.data(), m.size()) && ReadN(fd, &st, 1) && st == 0;
}
static bool Fence(int fd, uint8_t on, uint64_t lo, uint64_t hi) {
  std::string m; m.push_back((char)OP_MIG_FENCE); m.push_back((char)on); AppendGroup(m, lo, hi);
  uint8_t st = 1; return WriteN(fd, m.data(), m.size()) && ReadN(fd, &st, 1) && st == 0;
}
static bool Getseq(int dst, uint64_t* base, uint64_t* window_lo) {
  int fd = Conn(g_shards[dst], 120); if (fd < 0) return false;
  uint8_t op = OP_MIG_GETSEQ_RELINK; uint64_t rep[2] = {0, 0};
  bool ok = WriteN(fd, &op, 1) && ReadN(fd, rep, sizeof rep); close(fd);
  *base = rep[0]; *window_lo = rep[1];
  return ok && rep[1] != 0 && rep[0] >= rep[1];
}
struct ExportResult { bool sent = false, replied = false; uint8_t st = 1; std::vector<std::string> paths;
                      uint64_t mem_keys = 0, mem_bytes = 0, seal_seq = 0, wal_lo = 0; };
static ExportResult Export(int sfd, uint64_t lo, uint64_t hi, int dst, uint32_t batch_kb, uint64_t gsn_base, uint64_t gsn_window_lo) {
  ExportResult r;
  std::string m; m.push_back((char)OP_MIG_EXPORT); AppendGroup(m, lo, hi); m.push_back((char)XFER_RELINK);
  const std::string& dh = g_shards[dst].host; uint16_t dhl = (uint16_t)dh.size();
  m.append((const char*)&dhl, 2); m.append(dh);
  uint16_t dpt = (uint16_t)g_shards[dst].port; m.append((const char*)&dpt, 2);
  m.append((const char*)&batch_kb, 4); m.append((const char*)&gsn_base, 8); m.append((const char*)&gsn_window_lo, 8);
  r.sent = WriteN(sfd, m.data(), m.size());
  r.replied = r.sent && ReadN(sfd, &r.st, 1);
  if (!r.replied || r.st != 0) return r;
  uint32_t cnt = 0;
  if (!ReadN(sfd, &cnt, 4)) { r.st = 1; return r; }
  for (uint32_t i = 0; i < cnt; i++) {
    uint16_t pl = 0; if (!ReadN(sfd, &pl, 2)) { r.st = 1; return r; }
    std::string p(pl, '\0'); if (pl && !ReadN(sfd, &p[0], pl)) { r.st = 1; return r; }
    r.paths.push_back(std::move(p));
  }
  uint64_t x[4] = {0, 0, 0, 0};
  if (!ReadN(sfd, x, sizeof x)) { r.st = 1; return r; }
  r.mem_keys = x[0]; r.mem_bytes = x[1]; r.seal_seq = x[2]; r.wal_lo = x[3];
  return r;
}
struct SliceResult { bool ok = false; uint64_t keys = 0, bytes = 0, last_seq = 0; };
static SliceResult WalShip(int src, bool rebuild, uint64_t lo, uint64_t hi, uint64_t seq_lo, uint64_t seq_hi, uint64_t gsn, int dst) {
  SliceResult r;
  int fd = Conn(g_shards[src], 600); if (fd < 0) return r;
  std::string m; m.push_back((char)(rebuild ? OP_MIG_WAL_REBUILD : OP_MIG_WAL_SLICE)); AppendGroup(m, lo, hi);
  m.append((const char*)&seq_lo, 8); m.append((const char*)&seq_hi, 8);
  if (rebuild) m.append((const char*)&gsn, 8);
  const std::string& dh = g_shards[dst].host; uint16_t dhl = (uint16_t)dh.size();
  m.append((const char*)&dhl, 2); m.append(dh);
  uint16_t dpt = (uint16_t)g_shards[dst].port; m.append((const char*)&dpt, 2);
  char rep[25]; uint8_t st = 1;
  if (WriteN(fd, m.data(), m.size()) && ReadN(fd, rep, sizeof rep)) {
    memcpy(&st, rep, 1); memcpy(&r.keys, rep + 1, 8); memcpy(&r.bytes, rep + 9, 8); memcpy(&r.last_seq, rep + 17, 8);
    r.ok = st == 0;
  }
  close(fd);
  return r;
}
static bool Undo(int dst, uint64_t lo, uint64_t hi, const std::vector<std::string>& paths, uint32_t* dropped, uint32_t* released) {
  int fd = Conn(g_shards[dst], 600); if (fd < 0) return false;
  std::string m; m.push_back((char)OP_MIG_UNDO); AppendGroup(m, lo, hi);
  uint32_t n = (uint32_t)paths.size(); m.append((const char*)&n, 4);
  for (const auto& p : paths) { uint16_t pl = (uint16_t)p.size(); m.append((const char*)&pl, 2); m.append(p); }
  char rep[9]; uint8_t st = 1;
  bool ok = WriteN(fd, m.data(), m.size()) && ReadN(fd, rep, sizeof rep);
  close(fd);
  if (!ok) return false;
  memcpy(&st, rep, 1); memcpy(dropped, rep + 1, 4); memcpy(released, rep + 5, 4);
  return st == 0;
}
// 0 flushed, 1 pending, 2 lost, -1 unreachable
static int MemState(int dst, uint64_t lo, uint64_t hi, uint64_t gsn) {
  int fd = Conn(g_shards[dst], 60); if (fd < 0) return -1;
  std::string m; m.push_back((char)OP_MIG_MEMTABLE_PENDING); AppendGroup(m, lo, hi); m.append((const char*)&gsn, 8);
  uint8_t rep[2] = {1, 2};
  bool ok = WriteN(fd, m.data(), m.size()) && ReadN(fd, rep, 2);
  close(fd);
  return ok && rep[0] == 0 ? rep[1] : -1;
}
static bool ListFiles(int src, uint64_t lo, uint64_t hi, std::vector<std::string>* paths) {
  int fd = Conn(g_shards[src], 120); if (fd < 0) return false;
  std::string m; m.push_back((char)OP_FT_LIST); AppendGroup(m, lo, hi);
  uint8_t st = 1; uint32_t n = 0;
  bool ok = WriteN(fd, m.data(), m.size()) && ReadN(fd, &st, 1) && st == 0 && ReadN(fd, &n, 4);
  paths->clear();
  for (uint32_t i = 0; ok && i < n; i++) {
    uint16_t pl = 0; if (!ReadN(fd, &pl, 2)) { ok = false; break; }
    std::string p(pl, '\0'); if (pl && !ReadN(fd, &p[0], pl)) { ok = false; break; }
    paths->push_back(std::move(p));
  }
  close(fd);
  return ok;
}

// ---- the load generators' control channel ----
static std::mutex g_clients_mu;
static std::vector<int> g_clients;
static std::vector<std::array<uint64_t, 4>> g_routes;   // lo, hi, src, dst (committed, oldest first)
static void SendMsg(int fd, uint8_t type, const std::string& payload) {
  uint32_t len = (uint32_t)payload.size();
  std::string m; m.push_back((char)type); m.append((const char*)&len, 4); m.append(payload);
  WriteN(fd, m.data(), m.size());
}
static std::string RoutePayload(uint64_t lo, uint64_t hi, int src, int dst) {
  std::string p; p.append((const char*)&lo, 8); p.append((const char*)&hi, 8);
  int32_t s = src, d = dst; p.append((const char*)&s, 4); p.append((const char*)&d, 4); return p;
}
static void BroadcastRoute(uint64_t lo, uint64_t hi, int src, int dst) {
  std::lock_guard<std::mutex> lk(g_clients_mu);
  g_routes.push_back({lo, hi, (uint64_t)src, (uint64_t)dst});
  for (int fd : g_clients) SendMsg(fd, 1, RoutePayload(lo, hi, src, dst));
  Log("route [%llu,%llu) -> s%d pushed to %zu client(s)", (unsigned long long)lo, (unsigned long long)hi, dst, g_clients.size());
}
static void BroadcastResumed(int64_t shift_us) {
  std::lock_guard<std::mutex> lk(g_clients_mu);
  std::string p((const char*)&shift_us, 8);
  for (int fd : g_clients) SendMsg(fd, 2, p);
}
static void ControlServer(int port) {
  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  int one = 1; setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in a{}; a.sin_family = AF_INET; a.sin_addr.s_addr = INADDR_ANY; a.sin_port = htons((uint16_t)port);
  if (bind(lfd, (sockaddr*)&a, sizeof(a)) < 0 || listen(lfd, 64) < 0) { Log("control port %d: bind/listen failed", port); return; }
  Log("control port %d listening", port);
  for (;;) {
    int cfd = accept(lfd, nullptr, nullptr);
    if (cfd < 0) continue;
    int nd = 1; setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    uint8_t hello[5];
    if (!ReadN(cfd, hello, 5)) { close(cfd); continue; }
    std::lock_guard<std::mutex> lk(g_clients_mu);
    for (const auto& r : g_routes) SendMsg(cfd, 1, RoutePayload(r[0], r[1], (int)r[2], (int)r[3]));   // resync
    g_clients.push_back(cfd);
    Log("client connected (%zu), %zu route(s) replayed", g_clients.size(), g_routes.size());
    std::thread([cfd]() {   // reap on disconnect
      uint8_t b;
      while (ReadN(cfd, &b, 1)) {}
      std::lock_guard<std::mutex> lk2(g_clients_mu);
      g_clients.erase(std::remove(g_clients.begin(), g_clients.end(), cfd), g_clients.end());
      close(cfd);
    }).detach();
  }
}

// ---- the log ----
static ftlog::Store* g_store = nullptr;
static std::string g_root;
static bool WriteState(ftlog::Record& r, ftlog::State st) {
  r.state = st;
  r.ts["ts_" + std::string(ftlog::StateName(st))] = NowMs();
  std::string err;
  for (int attempt = 0; attempt < 50; attempt++) {
    if (ftlog::WriteState(*g_store, g_root, r, &err)) { Mark(r.id, ftlog::StateName(st)); return true; }
    Log("log write %s failed (%s), retrying", ftlog::StateName(st), err.c_str());
    std::this_thread::sleep_for(milliseconds(200));
  }
  return false;
}

// ---- the protocol ----
struct Opts { std::string mode = "stopgo"; uint32_t batch_kb = 256; double drop_delay_s = 5.0, step_gap_s = 0.0; };
static Opts g_opt;

static void RetryUntil(const char* what, const std::function<bool()>& fn, double deadline_s = 900.0) {
  const auto t0 = steady_clock::now(); int tries = 0;
  while (!fn()) {
    if (duration<double>(steady_clock::now() - t0).count() > deadline_s) { Log("★ %s: giving up after %.0f s", what, deadline_s); return; }
    if (tries++ % 25 == 0) Log("%s: not acknowledged, retrying", what);
    std::this_thread::sleep_for(milliseconds(200));
  }
}
static bool SetownRetry(int shard, uint8_t add, uint64_t lo, uint64_t hi) {
  bool ok = false;
  RetryUntil(add ? "SETOWN(dst,1)" : "SETOWN(src,0)", [&] { int fd = Conn(g_shards[shard], 120); if (fd < 0) return false; ok = Setown(fd, add, lo, hi); close(fd); return ok; });
  return ok;
}
static void ResumeRetry(int shard) {
  RetryUntil("RESUME", [&] { int fd = Conn(g_shards[shard], 60); if (fd < 0) return false; bool ok = SendCtl(fd, OP_RESUME); close(fd); return ok; }, 300.0);
}
static void FenceOffRetry(int shard, uint64_t lo, uint64_t hi) {
  RetryUntil("FENCE off", [&] { int fd = Conn(g_shards[shard], 60); if (fd < 0) return false; bool ok = Fence(fd, 0, lo, hi); close(fd); return ok; }, 300.0);
}

// Wait until the destination's memtable copy is flushed; rebuild it from the source's write-ahead log if it was lost.
static void WaitMemtableCopy(ftlog::Record& r) {
  int rebuilds = 0;
  const auto t0 = steady_clock::now();
  for (;;) {
    const int st = MemState(r.dst, r.lo, r.hi, r.gsn_base);
    if (st == 0) { Mark(r.id, "memtable_flushed", "rebuilds=" + std::to_string(rebuilds)); return; }
    if (st == 2) {
      if (r.memtable_keys == 0) { Mark(r.id, "memtable_flushed", "empty copy"); return; }
      Mark(r.id, "memtable_lost", "rebuild from src wal [" + std::to_string(r.wal_lo) + "," + std::to_string(r.seal_seq) + "]");
      SliceResult s = WalShip(r.src, true, r.lo, r.hi, r.wal_lo, r.seal_seq, r.gsn_base, r.dst);
      Mark(r.id, s.ok ? "memtable_rebuilt" : "memtable_rebuild_failed", "keys=" + std::to_string(s.keys) + " bytes=" + std::to_string(s.bytes));
      if (!s.ok) { if (++rebuilds > 30) { Log("★ memtable rebuild keeps failing"); return; } std::this_thread::sleep_for(seconds(2)); }
      continue;
    }
    if (duration<double>(steady_clock::now() - t0).count() > 1800) { Log("★ memtable copy not flushed after 30 min"); return; }
    std::this_thread::sleep_for(milliseconds(200));
  }
}

// After the commit: the steps that only remove at the source, idempotent, retried until every participant answered.
// [ft test hook] The injector cannot time the Ownership Module's step-7 crash point from outside: om_after_release fires on
// the first release of a SHARED file, and the destination may release one (compaction) between steps 3 and 7. So the
// injector leaves the point in <inject_dir>/ft_inject_om_before_drop and the MM moves it into the OM's control file
// (<inject_dir>/ft_crash_om, same node) right before it tells the source to drop and release (steps 6-7).
static std::string g_inject_dir;
static void InjectBeforeDrop(const ftlog::Record& r) {
  const std::string req = g_inject_dir + "/ft_inject_om_before_drop", dst = g_inject_dir + "/ft_crash_om";
  FILE* f = fopen(req.c_str(), "r");
  if (f == nullptr) return;
  char buf[128]; size_t n = fread(buf, 1, sizeof buf - 1, f); fclose(f); buf[n] = '\0';
  if (rename(req.c_str(), dst.c_str()) != 0) { Log("\u2605 inject: rename %s -> %s failed", req.c_str(), dst.c_str()); return; }
  Mark(r.id, "inject_om", std::string(buf, strcspn(buf, "\n\r ")));
  Log("[ft] injected OM crash point '%s' before steps 6-7 of %s", std::string(buf, strcspn(buf, "\n\r ")).c_str(), r.id.c_str());
}

// After the commit record: ownership first (dst gains, src drops -> the source answers MOVED to every PUT of X, including the ones
// parked by the pause / fence), then the clients' route, then the resume. Resuming before the source has dropped X let the source
// accept and acknowledge writes that never reached the destination (smoke 1105_ftss_6: 3,749 lost updates). Steps 6-7 (drop,
// release) run inside the source's SETOWN(0) (--relink_src_drop_at_setown=1); --drop_delay_s only delays them, before the route.
static void Redo(ftlog::Record& r, int64_t stop_shift_us, bool after_restart) {
  Mark(r.id, after_restart ? "redo_begin" : "complete_begin");
  if (after_restart) SetownRetry(r.dst, 1, r.lo, r.hi);   // idempotent; the normal path already did it on the pin connection
  if (g_opt.drop_delay_s > 0 && !after_restart) std::this_thread::sleep_for(duration<double>(g_opt.drop_delay_s));
  InjectBeforeDrop(r);
  SetownRetry(r.src, 0, r.lo, r.hi);
  Mark(r.id, "src_dropped");
  BroadcastRoute(r.lo, r.hi, r.src, r.dst);
  Mark(r.id, "route_published");
  if (r.mode == "stopgo") { ResumeRetry(r.src); ResumeRetry(r.dst); BroadcastResumed(stop_shift_us); Mark(r.id, "resumed", "shift_us=" + std::to_string(stop_shift_us)); }
  else { FenceOffRetry(r.src, r.lo, r.hi); Mark(r.id, "fence_off"); }
  WaitMemtableCopy(r);
  WriteState(r, ftlog::State::Done);
}
// Before the commit: everything the destination received is removed, the source keeps serving X.
// [ft 2026-11-05] The source keeps the memtable copy's staging slot until the destination acknowledges its flush (OP 24) or
// MIG_MEMTABLE_FLUSH_TIMEOUT_S; a destination that died with the copy never acknowledges, and with one slot the next exports
// were rejected ("staging pool busy", full cell 1105_fts_1: migrations 4-5 lost). The abort therefore sends the source the
// same acknowledgement for the aborted copy (the copy is discarded anyway; the source's WAL still holds the entries).
static bool MemCopyRelease(int src, uint64_t lo, uint64_t hi, uint64_t gsn) {
  int fd = Conn(g_shards[src], 120); if (fd < 0) return false;
  char m[1 + 40]; const uint8_t op = OP_MIG_MEMTABLE_FLUSHED; const uint64_t u[4] = {lo, hi, gsn, 0}; const double secs = 0.0;
  memcpy(m, &op, 1); memcpy(m + 1, u, sizeof u); memcpy(m + 1 + sizeof u, &secs, 8);
  uint8_t st = 1; const bool ok = WriteN(fd, m, sizeof m) && ReadN(fd, &st, 1); close(fd);
  return ok;   // st=1 (unknown block: never built, already acknowledged or reaped) is fine
}
static void Abort(ftlog::Record& r, const char* why) {
  Mark(r.id, "abort", why);
  WriteState(r, ftlog::State::Aborting);
  FenceOffRetry(r.src, r.lo, r.hi);   // live: lifts the fence; both modes: the source releases its deferred deletion pin
  std::vector<std::string> list = r.sst;
  if (list.empty()) RetryUntil("FT_LIST(src)", [&] { return ListFiles(r.src, r.lo, r.hi, &list); }, 600.0);
  uint32_t dropped = 0, released = 0;
  RetryUntil("UNDO(dst)", [&] { return Undo(r.dst, r.lo, r.hi, list, &dropped, &released); }, 900.0);
  if (r.gsn_base) { RetryUntil("MEMCOPY_RELEASE(src)", [&] { return MemCopyRelease(r.src, r.lo, r.hi, r.gsn_base); }, 300.0); Mark(r.id, "memcopy_released"); }
  Mark(r.id, "undone", "listed=" + std::to_string(list.size()) + " dropped=" + std::to_string(dropped) + " released=" + std::to_string(released));
  if (r.mode == "stopgo") { ResumeRetry(r.src); ResumeRetry(r.dst); BroadcastResumed(0); }
  WriteState(r, ftlog::State::Aborted);
}

// [OMG design] Migration Module with the migration log (docs/DESIGN.md §2, §6): steps ①–⑦, commit record, undo/redo.
static void RunMigration(uint64_t lo, uint64_t hi, int src, int dst) {
  ftlog::Record r;
  r.id = ftlog::Record::MakeId(NowMs(), src, dst, lo, hi);
  r.mode = g_opt.mode; r.src = src; r.dst = dst; r.lo = lo; r.hi = hi;
  if (!WriteState(r, ftlog::State::Started)) { Log("★ cannot write STARTED; skipping"); return; }
  if (g_opt.step_gap_s > 0) std::this_thread::sleep_for(duration<double>(g_opt.step_gap_s));   // room for an external kill "after 1"
  const bool stopgo = r.mode == "stopgo";
  int dfd = ConnRetry(dst, 300), sfd = -1;
  if (dfd < 0) { Abort(r, "dst unreachable"); return; }
  if (!Prepare(dfd, lo, hi)) { close(dfd); Abort(r, "PREPARE failed"); return; }
  Mark(r.id, "prepared");
  auto t_pause0 = steady_clock::now();
  if (stopgo) { if (!SendCtl(dfd, OP_PAUSE)) { close(dfd); Abort(r, "PAUSE(dst) failed"); return; } }
  if (!Getseq(dst, &r.gsn_base, &r.gsn_window_lo)) { close(dfd); Abort(r, "GETSEQ failed"); return; }
  Mark(r.id, "getseq", "base=" + std::to_string(r.gsn_base) + " window_lo=" + std::to_string(r.gsn_window_lo));
  sfd = ConnRetry(src, 900);
  if (sfd < 0) { close(dfd); Abort(r, "src unreachable"); return; }
  if (stopgo) {
    std::this_thread::sleep_for(milliseconds(100));
    t_pause0 = steady_clock::now();
    if (!SendCtl(sfd, OP_PAUSE)) { close(sfd); close(dfd); Abort(r, "PAUSE(src) failed"); return; }
    Mark(r.id, "paused");
  }
  ExportResult ex = Export(sfd, lo, hi, dst, g_opt.batch_kb, r.gsn_base, r.gsn_window_lo);
  if (!ex.replied || ex.st != 0) {
    close(sfd); close(dfd);
    Abort(r, !ex.sent ? "EXPORT not sent" : !ex.replied ? "EXPORT reply lost" : "EXPORT rejected");
    return;
  }
  r.sst = ex.paths; r.memtable_keys = ex.mem_keys; r.memtable_bytes = ex.mem_bytes; r.seal_seq = ex.seal_seq; r.wal_lo = ex.wal_lo;
  Mark(r.id, "exported", "files=" + std::to_string(ex.paths.size()) + " memtable_keys=" + std::to_string(ex.mem_keys) +
                         " seal_seq=" + std::to_string(ex.seal_seq) + " wal_lo=" + std::to_string(ex.wal_lo));
  uint64_t cu_keys = 0; int cu_rounds = 0;
  if (!stopgo) {   // catch-up from the source's write-ahead log, then fence and take the final slice
    uint64_t seq_lo = r.seal_seq + 1, prev_keys = ~0ull; int not_shrinking = 0;
    const auto cu_t0 = steady_clock::now();
    for (; cu_rounds < 50; cu_rounds++) {
      SliceResult s = WalShip(src, false, lo, hi, seq_lo, 0, 0, dst);
      if (!s.ok) { close(sfd); close(dfd); Abort(r, "WAL_SLICE failed"); return; }
      cu_keys += s.keys; seq_lo = s.last_seq + 1;
      if (s.keys < 2000) break;
      // [ft 2026-11-05] fence as soon as the slices stop shrinking (3 rounds) or after 120 s: the final slice after the fence is
      // then bounded by one round. Live cell 1105_ftl_1 migration 6 grew 0.2M -> 2.9M keys per round and never reached 2000.
      not_shrinking = (prev_keys != ~0ull && s.keys >= prev_keys) ? not_shrinking + 1 : 0;
      prev_keys = s.keys;
      if (not_shrinking >= 3 || duration_cast<duration<double>>(steady_clock::now() - cu_t0).count() > 120.0) {
        Log("catch-up: fencing early (round %d, last slice %llu keys, %.0f s)", cu_rounds + 1, (unsigned long long)s.keys,
            duration_cast<duration<double>>(steady_clock::now() - cu_t0).count());
        cu_rounds++; break;
      }
    }
    if (!Fence(sfd, 1, lo, hi)) { close(sfd); close(dfd); Abort(r, "FENCE on failed"); return; }
    Mark(r.id, "fenced");
    SliceResult s = WalShip(src, false, lo, hi, seq_lo, 0, 0, dst);
    if (!s.ok) { close(sfd); close(dfd); Abort(r, "final WAL_SLICE failed"); return; }
    cu_keys += s.keys; cu_rounds++;
    Mark(r.id, "caught_up", "rounds=" + std::to_string(cu_rounds) + " keys=" + std::to_string(cu_keys));
  }
  ft_crash::Check("mm_before_commit");
  if (!WriteState(r, ftlog::State::Committed)) { close(sfd); close(dfd); Abort(r, "COMMIT write failed"); return; }
  ft_crash::Check("mm_after_commit");
  const int64_t shift_us = duration_cast<microseconds>(steady_clock::now() - t_pause0).count();
  if (!Setown(dfd, 1, lo, hi)) SetownRetry(dst, 1, lo, hi);   // ownership before the pin connection closes (fresh conn if dfd died)
  Mark(r.id, "dst_owns");
  close(sfd); close(dfd);
  Redo(r, shift_us, false);
}

static void Recover() {
  std::vector<ftlog::Record> all;
  if (!ftlog::LoadAll(*g_store, g_root, &all)) { Log("★ cannot read the log root %s", g_root.c_str()); return; }
  int redo = 0, undo = 0;
  for (auto& r : all) {
    if (ftlog::IsCommitted(r.state)) { std::lock_guard<std::mutex> lk(g_clients_mu); g_routes.push_back({r.lo, r.hi, (uint64_t)r.src, (uint64_t)r.dst}); }
  }
  Log("[ft] t6 log_read epoch_ms=%lld migrations=%zu", NowMs(), all.size());
  for (auto& r : all) {
    if (ftlog::IsFinal(r.state)) continue;
    if (r.state == ftlog::State::Committed) { redo++; Redo(r, 0, true); }
    else { undo++; Abort(r, "unfinished at restart"); }
  }
  Log("[ft] t7 recovery_done epoch_ms=%lld redo=%d undo=%d", NowMs(), redo, undo);
}

int main(int argc, char** argv) {
  Log("[ft] t3 mm main epoch_ms=%lld pid=%d", NowMs(), (int)getpid());
  Config f; f.Init(argc, argv);
  for (const auto& a : [&] { std::vector<std::string> v; std::string s = f.Str("shards", ""), cur; for (char c : s) { if (c == ',') { v.push_back(cur); cur.clear(); } else cur.push_back(c); } if (!cur.empty()) v.push_back(cur); return v; }()) {
    auto c = a.rfind(':'); g_shards.push_back({a.substr(0, c), std::stoi(a.substr(c + 1))});
  }
  g_opt.mode = f.Str("mig_mode", "stopgo"); g_opt.batch_kb = (uint32_t)f.U64("batch_kb", 256);
  g_opt.drop_delay_s = f.Dbl("drop_delay_s", 5.0); g_opt.step_gap_s = f.Dbl("step_gap_s", 0.0);
  g_root = f.Str("ft_log_root", "");
  const std::string hdfs = f.Str("ft_hdfs", "localhost:9000");
  const std::string out = f.Str("out", "");
  g_inject_dir = f.Str("inject_dir", out.find('/') == std::string::npos ? "." : out.substr(0, out.rfind('/')));
  if (g_shards.empty() || g_root.empty()) { fprintf(stderr, "need --shards and --ft_log_root\n"); return 1; }
  if (!out.empty()) { g_timeline = fopen(out.c_str(), "a"); }
#ifdef MIGRATION_LOG_HDFS
  const char* user = getenv("HADOOP_USER_NAME");
  auto* hs = new ftlog::HdfsStore(hdfs.substr(0, hdfs.rfind(':')), std::stoi(hdfs.substr(hdfs.rfind(':') + 1)), user ? user : "");
  if (!hs->ok()) { fprintf(stderr, "hdfs connect to %s failed\n", hdfs.c_str()); return 1; }
  g_store = hs;
  Log("[ft] t5 hdfs_connected epoch_ms=%lld", NowMs());   // process start + HDFS client = the MM's "engine" segment; t5->t6 = the log read
#else
  fprintf(stderr, "migcoord must be built with MIGRATION_LOG_HDFS=1 (libhdfs)\n"); return 1;
#endif
  g_store->MkDirs(g_root);
  std::thread(ControlServer, (int)f.U64("mm_port", 50200)).detach();
  Recover();
  if (f.U64("recover_only", 0)) { Log("recover_only: done"); return 0; }
  // plan: lo:hi:src:dst@at_s;...  at_s counts from the FIRST start of this Migration Module: that start time is persisted
  // next to the log root (<root>.t0), so a restarted MM keeps the original schedule and skips the items that were due
  // before it came back (the one in flight at the crash was finished by Recover(); the earlier ones already ran).
  const long long proc_start_ms = NowMs();
  long long t0_ms = 0;
  {
    const auto slash = g_root.rfind('/');
    const std::string parent = slash == std::string::npos ? "/" : g_root.substr(0, slash), t0name = g_root.substr(slash + 1) + ".t0";
    std::vector<std::string> names; std::string txt;
    if (g_store->List(parent, &names) && std::find(names.begin(), names.end(), t0name) != names.end() &&
        g_store->Read(g_root + ".t0", &txt) && !txt.empty() && txt.find_first_not_of("0123456789\n ") == std::string::npos) {
      t0_ms = std::stoll(txt);
      Log("plan: t0=%lld restored (this start is +%.1fs after it)", t0_ms, (proc_start_ms - t0_ms) / 1000.0);
    } else {
      t0_ms = proc_start_ms; std::string err;
      if (!g_store->Write(g_root + ".t0", std::to_string(t0_ms), &err)) Log("\u2605 cannot persist the plan start %s: %s", (g_root + ".t0").c_str(), err.c_str());
      Log("plan: t0=%lld (first start)", t0_ms);
    }
  }
  std::string plan = f.Str("plan", ""), item;
  std::vector<std::string> items;
  for (char c : plan) { if (c == ';') { items.push_back(item); item.clear(); } else item.push_back(c); }
  if (!item.empty()) items.push_back(item);
  for (const auto& it : items) {
    unsigned long long lo, hi; int src, dst; double at;
    if (sscanf(it.c_str(), "%llu:%llu:%d:%d@%lf", &lo, &hi, &src, &dst, &at) != 5) { Log("bad plan item %s", it.c_str()); continue; }
    const long long due_ms = t0_ms + (long long)(at * 1000.0);
    if (due_ms < proc_start_ms) { Log("plan: [%llu,%llu)@%.0fs was due before this start -> skipped (an earlier incarnation ran it)", lo, hi, at); continue; }
    while (NowMs() < due_ms) std::this_thread::sleep_for(milliseconds(std::min<long long>(due_ms - NowMs(), 200)));
    {   // the plan names a direction; if the log says the destination already owns X (the previous attempt completed), go back
      int owner = src;
      std::lock_guard<std::mutex> lk(g_clients_mu);
      for (const auto& r : g_routes) if (r[0] == lo && r[1] == hi) owner = (int)r[3];
      if (owner == dst) { std::swap(src, dst); Log("plan: X is at s%d already -> direction swapped", owner); }
      else if (owner != src) { Log("plan: X is at s%d (neither src nor dst) -> moving it from there", owner); src = owner; }
    }
    Log("plan: [%llu,%llu) s%d -> s%d (at %.0fs)", lo, hi, src, dst, at);
    RunMigration(lo, hi, src, dst);
  }
  Log("plan done");
  std::this_thread::sleep_for(seconds(f.U64("linger_s", 3600)));   // keep the control channel up for the rest of the run
  return 0;
}
