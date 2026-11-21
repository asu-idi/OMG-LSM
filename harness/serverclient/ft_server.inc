#include <shared_mutex>
#include <thread>
#include <functional>
// serverclient/ft_server.inc -- [ft 2026-11-04] failure-tolerance support.
// Included from server_main.cc after the migration-ownership helpers: this is NOT a standalone header, it uses
// EncKey/DecKey, MigGroup, g_ownership / OwnDelta / Owned, WriteN/ReadN, ConnectToShard, the memtable-block wire
// constants (common/wire.h), RoundUp8, MemTableEntryBytes, g_my_port, g_my_index, FtEpochMs. Everything here is inert
// unless --ft_mode=1.
#include <condition_variable>
#include <map>
#include <set>
#include <tuple>
#include <unordered_set>

static int g_ft_mode = 0;              // --ft_mode=1: FT opcodes, PUT "moved" replies, the fence, the log restore
static std::string g_ft_log_root;      // --ft_log_root=/ftlog/<cell>: the migration log root (bare HDFS path)
// live cutover fence: PUTs of [lo,hi) park here until the Migration Module lifts it (OP_MIG_FENCE on=0)
static std::mutex g_ft_fence_mu;
static std::condition_variable g_ft_fence_cv;
static std::atomic<bool> g_ft_fenced{false};
static std::atomic<uint64_t> g_ft_fence_lo{0}, g_ft_fence_hi{0};
// [ft 2026-11-05] Write barrier of the fence. A PUT holds g_ft_put_rw shared from its fence check to the end of its DB write;
// FENCE(on) takes it exclusively once, so every PUT admitted before the fence has reached the WAL before the fence is
// acknowledged and the Migration Module reads the final WAL slice. Without it, PUTs admitted a few microseconds before the fence
// landed after the slice, were acknowledged by the source, and never reached the destination (live smoke 1105_ftls_1: 87 stale).
static std::shared_mutex g_ft_put_rw;
// the newest sequence number known to be flushed (FtFlushSeqTracer): wal_lo = this + 1 at an export
static std::atomic<uint64_t> g_ft_last_flushed_seq{0};
// facts of the last relink export on this source, appended to the EXPORT reply under --ft_mode=1
static std::atomic<uint64_t> g_ft_exp_mem_keys{0}, g_ft_exp_mem_bytes{0}, g_ft_exp_seal_seq{0}, g_ft_exp_wal_lo{0};
// destination: memtable copies installed but not yet flushed, (lo, hi, gsn)
static std::mutex g_ft_memcopy_mu;
static std::set<std::tuple<uint64_t, uint64_t, uint64_t>> g_ft_memcopy_pending;
// destination restarted with an in-flight migration: the incoming range is re-pinned until OP_MIG_UNDO / SETOWN
static std::mutex g_ft_imports_mu;
static std::map<std::pair<uint64_t, uint64_t>, uint64_t> g_ft_restored_imports;

// A client PUT under --ft_mode=1: wait out the fence if the key is inside it, then answer "moved" (st=2) unless this
// shard owns the key now. Parked PUTs released by the flip therefore bounce to the client, which re-routes them.
static inline bool FtFencedKey(uint64_t key) {
  return g_ft_fenced.load(std::memory_order_acquire) && key >= g_ft_fence_lo.load(std::memory_order_relaxed) &&
         key < g_ft_fence_hi.load(std::memory_order_relaxed);
}
// Returns with `sl` (a deferred shared lock on g_ft_put_rw) HELD in both outcomes; the caller keeps it until its DB write is done.
static bool FtAdmitPut(uint64_t key, std::shared_lock<std::shared_mutex>& sl) {
  for (;;) {
    sl.lock();
    if (!FtFencedKey(key)) return Owned(key);
    sl.unlock();
    std::unique_lock<std::mutex> lk(g_ft_fence_mu);
    g_ft_fence_cv.wait(lk, [&] { return !FtFencedKey(key); });
  }
}

// [ft 2026-11-05] Absorption of relinked (in-place external) files. A relinked file keeps one GSN for all its keys; when it is
// re-exported later from a level that also holds native files of the same keys (the bounce of the FT cells: X returns every
// 180 s), the per-level GSN of the export cannot order it against them and the destination may read a stale version (live
// smokes 1105_ftls_1/2: 87-89 stale). The destination therefore rewrites X's range right after it registers the files, and a
// source that still holds external files inside X rewrites them before it exports. Returns the number of external files
// overlapping [lo,hi) before the rewrite.
static size_t FtExternalFilesIn(rocksdb::DB* db, uint64_t lo, uint64_t hi) {
  std::vector<rocksdb::LiveFileMetaData> live;
  db->GetLiveFilesMetaData(&live);
  size_t n = 0;
  for (const auto& m : live) {
    if (m.external_path.empty() || m.smallestkey.size() != 8 || m.largestkey.size() != 8) continue;
    const uint64_t a = DecKey(rocksdb::Slice(m.smallestkey)), b = DecKey(rocksdb::Slice(m.largestkey));
    if (b >= lo && a < hi) n++;
  }
  return n;
}
// Files (native or external) at level >= min_level that lie wholly inside [lo,hi). L0 is excluded by the undo: RocksDB's
// DeleteFilesInRange never removes L0 files, L0 files may overlap each other, and once the range is un-owned their keys are
// dropped by the next compaction anyway (full cell 1105_fts_3: the undo waited its whole 60 s on L0 files).
static size_t FtFilesWhollyIn(rocksdb::DB* db, uint64_t lo, uint64_t hi, int* deepest = nullptr, int min_level = 1) {
  std::vector<rocksdb::LiveFileMetaData> live;
  db->GetLiveFilesMetaData(&live);
  size_t n = 0; if (deepest) *deepest = -1;
  for (const auto& m : live) {
    if (m.level < min_level || m.smallestkey.size() != 8 || m.largestkey.size() != 8) continue;
    const uint64_t a = DecKey(rocksdb::Slice(m.smallestkey)), b = DecKey(rocksdb::Slice(m.largestkey));
    if (a >= lo && b < hi) { n++; if (deepest && m.level > *deepest) *deepest = m.level; }
  }
  return n;
}
// [ft 2026-11-05] After an abort the destination must hold NO file inside the range: the memtable copies of the aborted attempts
// were flushed and, pinned while in flight, compacted into this shard's own L1+ files; the next register at the same levels then
// fails RocksDB's consistency check ("L3 has overlapping ranges", full cell 1105_fts_2 migration 4). Drops every file wholly
// inside [lo,hi), retrying while a compaction still holds one. Returns the files left.
static size_t FtDropRange(rocksdb::DB* db, uint64_t lo, uint64_t hi, double max_wait_s, const char* why = "undo") {
  const std::string klo = EncKey(lo), khi = EncKey(hi);
  rocksdb::Slice slo(klo), shi(khi);
  const auto t0 = std::chrono::steady_clock::now();
  const size_t before = FtFilesWhollyIn(db, lo, hi);
  size_t left = before; int deepest = -1;
  for (;;) {
    rocksdb::DeleteFilesInRange(db, db->DefaultColumnFamily(), &slo, &shi, /*include_end=*/false).PermitUncheckedError();
    left = FtFilesWhollyIn(db, lo, hi, &deepest);
    if (left == 0 || std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() > max_wait_s) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
  }
  fprintf(stderr, "[ft] %s: L1+ files wholly inside [%llu,%llu): %zu -> %zu (deepest level left %d) in %.1f s epoch_ms=%lld\n", why,
          (unsigned long long)lo, (unsigned long long)hi, before, left, deepest,
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count(), FtEpochMs());
  return left;
}
// [ft 2026-11-05] A range that RETURNS to a shard may still find that shard's own stale versions of its keys in the memtable or
// in L0 (keys written while the range was last owned here, or replayed from the WAL after a crash and flushed by the recovery
// flush), and a GET reads memtable and L0 before the relinked L1+ files (full cell 1105_fts_6: 1,873 stale keys at s1 after it
// crashed at step 7 and X came back 4 min later). Automatic compactions run on the remote CSA, which has no OwnershipFilter, so
// those remnants are never reclaimed there. At PREPARE, after the L1+ drop: flush the memtable; unregister the L0 files that
// lie wholly inside the range (metadata only); compact the L0 files that straddle its edges in place (intra-L0, forced LOCAL
// so the OwnershipFilter discards the range's keys -- it is not owned here yet). Files held by a running compaction are
// waited for (their outputs land at L1+ and the next PREPARE drops them). Returns true when no L0 file overlaps the range.
// (v1 ran CompactRange(X): remote, no filter, queued behind s0's 174-file L0 backlog -> the PREPARE timed out, fts_7.)
// (v3) One loop for every level: a file inside the range can be trivially moved L0 -> L1 -> L2 between a level-by-level drop
// and the L0 scan (fts_8 migration 7: #1218 moved twice within 20 ms and the register found it at L2), so each round drops
// the L1+ files wholly inside the range, handles L0, and the loop ends only when a scan AFTER the actions finds nothing.
// ---- [ft reclaim 2026-11-06] ONE routine reclaims a range this shard does not own ----
// Callers: the destination at PREPARE (safety net, bounded by the Migration Module's patience) and the source after it hands a
// range over (background, when calm: after the move, under low load, it compacts only the SSTs that hold the range so the
// OwnershipFilter drops its keys). Flush (allow_write_stall) -> loop { DeleteFilesInRange (L1+ files wholly inside, metadata) ->
// scan -> unregister L0 files wholly inside (metadata) -> ONE filtered LOCAL CompactFiles per file that straddles a boundary (its
// un-owned keys drop; the output is remembered as clean even though its key range may still span the range as a hole -- 1106_fts_1
// migration 4 re-rewrote such an output 75 times and refused the PREPARE) -> rescan } until no file of the range is left or
// max_wait_s passes. Files held by a running compaction are retried next round.
struct FtReclaimStats {
  bool flush_ok = true; double flush_s = 0;
  size_t unreg = 0, compacted = 0, rounds = 0, left = 0, busy = 0, l1p_seen = 0, whole_before = 0, overlap_before = 0;
  std::string err;
};
static uint64_t FtFileNumberOf(const std::string& name) {   // ".../000123.sst" -> 123
  const size_t e = name.rfind(".sst"); if (e == std::string::npos) return 0;
  size_t b = name.rfind('/', e); b = (b == std::string::npos) ? 0 : b + 1;
  return std::strtoull(name.substr(b, e - b).c_str(), nullptr, 10);
}
static size_t FtReclaimPass(rocksdb::DB* db, uint64_t lo, uint64_t hi, double max_wait_s, FtReclaimStats* st) {
  const auto t0 = std::chrono::steady_clock::now();
  // allow_write_stall: a manual flush otherwise parks in WaitUntilFlushWouldNotStallWrites until the L0 stall clears (fts_11:
  // 32 L0 files, the flush never returned, PREPARE timed out at 300 s). The flush may add L0 files; the stop trigger only throttles.
  rocksdb::FlushOptions fo; fo.wait = true; fo.allow_write_stall = true;
  const rocksdb::Status fs = db->Flush(fo);
  st->flush_ok = fs.ok(); if (!fs.ok()) st->err = "flush: " + fs.ToString();
  st->flush_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  const std::string klo = EncKey(lo), khi = EncKey(hi);
  rocksdb::Slice slo(klo), shi(khi);
  std::set<uint64_t> clean;   // outputs of our own filtered rewrites
  bool first = true;
  for (;;) {
    st->rounds++;
    rocksdb::DeleteFilesInRange(db, db->DefaultColumnFamily(), &slo, &shi, /*include_end=*/false).PermitUncheckedError();   // L1+ wholly inside
    std::vector<rocksdb::LiveFileMetaData> live;
    db->GetLiveFilesMetaData(&live);
    std::vector<std::pair<int, uint64_t>> whole_l0;
    std::vector<std::pair<int, std::string>> straddle;   // (level, name)
    size_t left = 0, busy = 0, whole_now = 0, overlap_now = 0, l1p_pending = 0;
    for (const auto& m : live) {
      if (m.smallestkey.size() != 8 || m.largestkey.size() != 8) continue;
      const uint64_t a = DecKey(rocksdb::Slice(m.smallestkey)), b = DecKey(rocksdb::Slice(m.largestkey));
      if (b < lo || a >= hi) continue;
      overlap_now++;
      const bool inside = a >= lo && b < hi;
      if (inside) whole_now++;
      if (clean.count(m.file_number)) continue;   // rewritten with the filter already: no un-owned key left
      left++;
      if (m.being_compacted) { busy++; continue; }
      if (inside) {
        if (m.level == 0) whole_l0.push_back({0, m.file_number});
        else { l1p_pending++; st->l1p_seen++; }   // DeleteFilesInRange takes it at the next round's start
      } else {
        straddle.push_back({m.level, m.name});
      }
    }
    if (first) { st->whole_before = whole_now; st->overlap_before = overlap_now; first = false; }
    st->left = left; st->busy = busy;
    if (left == 0) break;
    if (!whole_l0.empty()) {
      rocksdb::UnregisterInPlaceStats us;
      const rocksdb::Status s = RootDB(db)->UnregisterFilesInPlace(db->DefaultColumnFamily(), whole_l0, &us);
      if (s.ok()) st->unreg += us.dropped; else st->err = "unregister: " + s.ToString();
    }
    for (const auto& f : straddle) {   // one file per job: a merged output would span the range as a hole
      std::vector<std::string> outs;
      rocksdb::StorageCpForceLocalCompactions(+1);   // the OwnershipFilter lives in this process, not on the CSA
      const rocksdb::Status s = RootDB(db)->CompactFiles(rocksdb::CompactionOptions(), std::vector<std::string>{f.second}, f.first, -1, &outs);
      rocksdb::StorageCpForceLocalCompactions(-1);
      if (s.ok()) { st->compacted++; for (const auto& o : outs) clean.insert(FtFileNumberOf(o)); }
      else st->err = "compact: " + s.ToString();
    }
    if (std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() > max_wait_s) break;
    if (whole_l0.empty() && straddle.empty()) {
      if (busy == 0 && l1p_pending == 0) break;   // nothing we can act on (should not happen)
      std::this_thread::sleep_for(std::chrono::milliseconds(500));   // busy files or a pending L1+ drop: wait, rescan
    }
  }
  return st->left;
}
static std::mutex g_ft_reclaim_mu;
static std::vector<std::pair<uint64_t, uint64_t>> g_ft_reclaim_running;
static bool FtReclaimRunning(uint64_t lo, uint64_t hi) {
  std::lock_guard<std::mutex> lk(g_ft_reclaim_mu);
  for (const auto& r : g_ft_reclaim_running) if (r.first == lo && r.second == hi) return true;
  return false;
}
// PREPARE (destination): the range must hold NO file of an earlier ownership era before the incoming files are registered
// (register overlap, stale reads). If the source-side pass for the same range is still running here (this shard handed the range
// over and gets it back), let it finish first instead of contending with it.
static bool FtPurgeRangeRemnants(rocksdb::DB* db, uint64_t lo, uint64_t hi, double max_wait_s) {
  const auto t0 = std::chrono::steady_clock::now();
  double waited_reclaim_s = 0.0;
  while (FtReclaimRunning(lo, hi) && waited_reclaim_s < 60.0) { std::this_thread::sleep_for(std::chrono::milliseconds(500)); waited_reclaim_s += 0.5; }
  FtReclaimStats st;
  const size_t left = FtReclaimPass(db, lo, hi, max_wait_s, &st);
  const bool ok = left == 0;
  fprintf(stderr, "[ft] prepare: remnants of [%llu,%llu): %sflush %s %.1f s; L0 unregistered=%zu compacted(filtered, local)=%zu L1+ seen-after-drop=%zu rounds=%zu "
                  "left=%zu (busy=%zu) %s -> %s in %.1f s epoch_ms=%lld\n",
          (unsigned long long)lo, (unsigned long long)hi, waited_reclaim_s > 0 ? "(waited for the reclaim pass) " : "",
          st.flush_ok ? "ok" : "FAILED", st.flush_s, st.unreg, st.compacted, st.l1p_seen, st.rounds, left, st.busy,
          st.err.empty() ? "" : st.err.c_str(), ok ? "clean" : "NOT clean (PREPARE refused)",
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count(), FtEpochMs());
  return ok;
}
// Background (source, after SETOWN 0): wait for calm, then the same pass. Calm = no write stop, no delayed writes, pending
// compaction below the soft limit (the L0 count is NOT a criterion: this platform runs at or above its L0 slowdown trigger under
// load). Skipped if the range is owned or being imported again by the time it would run. Idempotent: the restart path schedules
// it again for every range the shard does not own. --ft_reclaim=0 disables (FT_MODE only).
static int g_ft_reclaim = 1;
static const double kFtReclaimCalmWaitS = 240.0;   // the cells leave >= 600 s between migrations: calm wait + pass fit in the gap
static bool FtCalm(rocksdb::DB* db, std::string* state) {
  uint64_t stopped = 0, delayed = 0, pcb = 0, l0 = 0;
  db->GetIntProperty(rocksdb::DB::Properties::kIsWriteStopped, &stopped);
  db->GetIntProperty(rocksdb::DB::Properties::kActualDelayedWriteRate, &delayed);
  db->GetIntProperty(rocksdb::DB::Properties::kEstimatePendingCompactionBytes, &pcb);
  db->GetIntProperty(rocksdb::DB::Properties::kNumFilesAtLevelPrefix + std::string("0"), &l0);
  const rocksdb::Options o = db->GetOptions();
  const bool calm = stopped == 0 && delayed == 0 && pcb < o.soft_pending_compaction_bytes_limit;
  if (state) {
    char b[160];
    snprintf(b, sizeof(b), "stopped=%llu delayed_rate=%llu pending=%.1fGiB L0=%llu", (unsigned long long)stopped,
             (unsigned long long)delayed, pcb / 1073741824.0, (unsigned long long)l0);
    *state = b;
  }
  return calm;
}
static void FtReclaimRange(rocksdb::DB* db, uint64_t lo, uint64_t hi, const char* why) {
  {
    std::lock_guard<std::mutex> lk(g_ft_reclaim_mu);
    for (const auto& r : g_ft_reclaim_running) if (r.first == lo && r.second == hi) return;   // one pass per range at a time
    g_ft_reclaim_running.push_back({lo, hi});
  }
  const auto t0 = std::chrono::steady_clock::now();
  fprintf(stderr, "[ft] reclaim(%s) [%llu,%llu): scheduled epoch_ms=%lld\n", why, (unsigned long long)lo, (unsigned long long)hi, FtEpochMs());
  fflush(stderr);
  const bool def = DefaultOwner(lo) == g_my_index;
  std::string state; double waited_s = 0.0; bool skipped = false;
  while (!FtCalm(db, &state)) {
    if (g_ownership.Owned(lo, def) || g_ownership.Importing(lo)) { skipped = true; break; }   // it came back: nothing to reclaim
    if (waited_s >= kFtReclaimCalmWaitS) break;
    std::this_thread::sleep_for(std::chrono::seconds(5)); waited_s += 5.0;
  }
  if (!skipped && (g_ownership.Owned(lo, def) || g_ownership.Importing(lo))) skipped = true;
  FtReclaimStats st; size_t after = 0, after_whole = 0, left = 0;
  if (!skipped) {
    fprintf(stderr, "[ft] reclaim(%s) [%llu,%llu): running after %.0f s (%s) epoch_ms=%lld\n", why, (unsigned long long)lo,
            (unsigned long long)hi, waited_s, state.c_str(), FtEpochMs());
    fflush(stderr);
    left = FtReclaimPass(db, lo, hi, 300.0, &st);
    std::vector<rocksdb::LiveFileMetaData> live; db->GetLiveFilesMetaData(&live);
    for (const auto& m : live) {
      if (m.smallestkey.size() != 8 || m.largestkey.size() != 8) continue;
      const uint64_t a = DecKey(rocksdb::Slice(m.smallestkey)), b = DecKey(rocksdb::Slice(m.largestkey));
      if (b < lo || a >= hi) continue;
      after++; if (a >= lo && b < hi) after_whole++;
    }
  }
  fprintf(stderr, "[ft] reclaim(%s) [%llu,%llu): %s waited %.0f s for calm (%s); flush %s %.1f s, L0 unregistered=%zu compacted(filtered, local)=%zu "
                  "rounds=%zu; files overlapping before=%zu (whole=%zu) after=%zu (whole=%zu) left=%zu (busy=%zu) %s total %.1f s epoch_ms=%lld\n",
          why, (unsigned long long)lo, (unsigned long long)hi, skipped ? "SKIPPED (owned or importing again)" : "ran:", waited_s, state.c_str(),
          st.flush_ok ? "ok" : "FAILED", st.flush_s, st.unreg, st.compacted, st.rounds, st.overlap_before, st.whole_before, after, after_whole,
          left, st.busy, st.err.empty() ? "" : st.err.c_str(), std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count(), FtEpochMs());
  fflush(stderr);
  std::lock_guard<std::mutex> lk(g_ft_reclaim_mu);
  for (auto it = g_ft_reclaim_running.begin(); it != g_ft_reclaim_running.end(); ++it)
    if (it->first == lo && it->second == hi) { g_ft_reclaim_running.erase(it); break; }
}
// [ft 2026-11-06 03:40] Destination auto-compaction gate. The memtable copy is flushed as soon as it is installed (request_flush)
// and its bucketed L0 files overlap nothing at L1 (the range is empty here), so the picker trivially moves them to L1 within a
// second; when the register of the relinked L1 files comes later than that -- 1106_fts_2 OM3: the Ownership Module's outage
// delayed it by 2 s -- RocksDB refuses "L1 has overlapping ranges" and the migration aborts. Automatic compactions are off on the
// destination from PREPARE until the register has run (or the undo / ownership gain, or 120 s). Flushes and manual compactions
// (the purge's CompactFiles) are unaffected; after the register the copy's L0 files overlap the registered L1 files, so they are
// merged by a real compaction instead of moved.
static std::atomic<uint64_t> g_ft_ac_gen{0};
static std::atomic<bool> g_ft_ac_off{false};
static void FtDstAutoCompaction(rocksdb::DB* db, bool enable, const char* why) {
  if (!g_ft_mode) return;
  if (enable == !g_ft_ac_off.load()) return;   // already in that state
  const rocksdb::Status s = db->SetOptions({{"disable_auto_compactions", enable ? "false" : "true"}});
  g_ft_ac_off.store(!enable);
  const uint64_t gen = g_ft_ac_gen.fetch_add(1) + 1;
  fprintf(stderr, "[ft] dst auto-compaction %s (%s) %s epoch_ms=%lld\n", enable ? "ON" : "OFF", why, s.ok() ? "ok" : s.ToString().c_str(), FtEpochMs());
  fflush(stderr);
  if (!enable) std::thread([db, gen] {   // safety: never stay off for long if nobody turns it back on
    std::this_thread::sleep_for(std::chrono::seconds(120));
    if (g_ft_ac_off.load() && g_ft_ac_gen.load() == gen) FtDstAutoCompaction(db, true, "120 s safety");
  }).detach();
}
static void FtScheduleReclaim(rocksdb::DB* db, uint64_t lo, uint64_t hi, const char* why) {   // why: a string literal
  if (!g_ft_mode || !g_ft_reclaim) return;
  std::thread([db, lo, hi, why] { FtReclaimRange(db, lo, hi, why); }).detach();
}
static size_t FtAbsorbRange(rocksdb::DB* db, uint64_t lo, uint64_t hi, const char* why, bool only_if_external) {
  const size_t before = FtExternalFilesIn(db, lo, hi);
  if (only_if_external && before == 0) return 0;
  const auto t0 = std::chrono::steady_clock::now();
  const std::string klo = EncKey(lo), khi = EncKey(hi);
  rocksdb::Slice slo(klo), shi(khi);
  rocksdb::CompactRangeOptions cro;
  cro.exclusive_manual_compaction = false;
  const rocksdb::Status s = db->CompactRange(cro, &slo, &shi);
  fprintf(stderr, "[ft] absorb %s [%llu,%llu): external files before=%zu after=%zu %s in %.1f s epoch_ms=%lld\n", why,
          (unsigned long long)lo, (unsigned long long)hi, before, FtExternalFilesIn(db, lo, hi), s.ok() ? "ok" : s.ToString().c_str(),
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count(), FtEpochMs());
  return before;
}

struct FtFlushSeqTracer : public rocksdb::EventListener {
  void OnFlushCompleted(rocksdb::DB*, const rocksdb::FlushJobInfo& fi) override {
    uint64_t cur = g_ft_last_flushed_seq.load();
    while (fi.largest_seqno > cur && !g_ft_last_flushed_seq.compare_exchange_weak(cur, fi.largest_seqno)) {
    }
  }
};

// The migration log through the DB's own Env (HDFS): list / read / write-with-fsync.
class FtEnvStore final : public ftlog::Store {
 public:
  explicit FtEnvStore(rocksdb::Env* env) : env_(env) {}
  bool List(const std::string& dir, std::vector<std::string>* names) override {
    names->clear();
    if (!env_->FileExists(dir).ok()) return true;
    std::vector<std::string> ch;
    if (!env_->GetChildren(dir, &ch).ok()) return false;
    for (auto& c : ch) {
      if (c == "." || c == "..") continue;
      size_t sl = c.find_last_of('/');
      names->push_back(sl == std::string::npos ? c : c.substr(sl + 1));
    }
    return true;
  }
  bool Read(const std::string& path, std::string* out) override {
    out->clear();
    return rocksdb::ReadFileToString(env_, path, out).ok();
  }
  bool Write(const std::string& path, const std::string& data, std::string* err) override {
    std::unique_ptr<rocksdb::WritableFile> f;
    rocksdb::Status s = env_->NewWritableFile(path, &f, rocksdb::EnvOptions());
    if (s.ok()) s = f->Append(data);
    if (s.ok()) s = f->Fsync();
    if (s.ok()) s = f->Close();
    if (!s.ok() && err) *err = s.ToString();
    return s.ok();
  }
  bool MkDirs(const std::string& path) override { return env_->CreateDirIfMissing(path).ok(); }
 private:
  rocksdb::Env* env_;
};

static void FtMemCopyPending(uint64_t lo, uint64_t hi, uint64_t gsn, bool add) {
  std::lock_guard<std::mutex> lk(g_ft_memcopy_mu);
  if (add) g_ft_memcopy_pending.insert({lo, hi, gsn});
  else g_ft_memcopy_pending.erase({lo, hi, gsn});
}
static std::string FtMemCopyMarker(uint64_t lo, uint64_t hi, uint64_t gsn) {
  return g_ft_log_root + "/_memtable_flushed/" + std::to_string((unsigned long long)lo) + "_" +
         std::to_string((unsigned long long)hi) + "_" + std::to_string((unsigned long long)gsn);
}
// The destination's flush of a memtable copy is durable in its MANIFEST, but nobody else can tell that L0 file from
// another: a marker on shared storage says "the copy stamped gsn is flushed", so a restarted destination (or the
// Migration Module) knows whether the copy must be rebuilt from the source's write-ahead log.
static void FtMemCopyFlushedMarker(uint64_t lo, uint64_t hi, uint64_t gsn) {
  if (!g_ft_mode || g_ft_log_root.empty()) return;
  FtEnvStore st(rocksdb::Env::Default());
  std::string err;
  st.MkDirs(g_ft_log_root + "/_memtable_flushed");
  if (!st.Write(FtMemCopyMarker(lo, hi, gsn), "flushed\n", &err))
    fprintf(stderr, "[ft] ★ memtable-copy flushed marker write failed: %s\n", err.c_str());
  else
    fprintf(stderr, "[ft] memtable copy [%llu,%llu) gsn=%llu flushed, marker written epoch_ms=%lld\n",
            (unsigned long long)lo, (unsigned long long)hi, (unsigned long long)gsn, FtEpochMs());
}
// 0 = flushed (marker), 1 = installed and pending, 2 = neither (the copy was lost with the process: rebuild it)
static uint8_t FtMemCopyState(uint64_t lo, uint64_t hi, uint64_t gsn) {
  {
    std::lock_guard<std::mutex> lk(g_ft_memcopy_mu);
    if (g_ft_memcopy_pending.count({lo, hi, gsn})) return 1;
  }
  if (g_ft_log_root.empty()) return 2;
  return rocksdb::Env::Default()->FileExists(FtMemCopyMarker(lo, hi, gsn)).ok() ? 0 : 2;
}

// Restart: the ownership map is the sum of the committed migrations in the log (oldest first, later ones override),
// and an in-flight migration whose destination is this shard keeps its incoming range retained until the Migration
// Module's undo or redo. Logged as the t6 point of the recovery timeline.
static void FtRestoreFromLog(rocksdb::DB* db) {
  const auto t0 = std::chrono::steady_clock::now();
  FtEnvStore st(rocksdb::Env::Default());
  std::vector<ftlog::Record> all;
  if (!ftlog::LoadAll(st, g_ft_log_root, &all)) {
    fprintf(stderr, "[ft] t6 state_restored epoch_ms=%lld log_unreadable root=%s\n", FtEpochMs(), g_ft_log_root.c_str());
    return;
  }
  int gained = 0, lost = 0, pinned = 0;
  std::map<std::pair<uint64_t, uint64_t>, bool> final_owned;   // [ft reclaim 2026-11-06] last delta per range, in log order
  for (const auto& r : all) {
    MigGroup g; g.is_range = true; g.lo = r.lo; g.hi = r.hi;
    if (ftlog::IsCommitted(r.state)) {
      if (r.dst == g_my_index) { OwnDelta(g, true); gained++; final_owned[{r.lo, r.hi}] = true; }
      if (r.src == g_my_index) { OwnDelta(g, false); lost++; final_owned[{r.lo, r.hi}] = false; }
    } else if (!ftlog::IsFinal(r.state) && r.dst == g_my_index) {
      const uint64_t tok = g_ownership.BeginImport(g);
      std::lock_guard<std::mutex> lk(g_ft_imports_mu);
      g_ft_restored_imports[{r.lo, r.hi}] = tok;
      pinned++;
    }
  }
  fprintf(stderr, "[ft] t6 state_restored epoch_ms=%lld migrations=%zu gained=%d lost=%d pinned=%d ms=%.1f root=%s\n",
          FtEpochMs(), all.size(), gained, lost, pinned,
          std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count(), g_ft_log_root.c_str());
  for (const auto& kv : final_owned)   // [ft reclaim 2026-11-06] a range this shard handed over before the crash: reclaim again (idempotent)
    if (!kv.second) FtScheduleReclaim(db, kv.first.first, kv.first.second, "restore");
}

// ---- write-ahead-log slices (the source side of the live catch-up and of the memtable-copy rebuild) ----
struct FtWalHandler : public rocksdb::WriteBatch::Handler {
  uint64_t lo = 0, hi = 0, seq_lo = 0, seq_hi = 0, batch_seq = 0, idx = 0, matched = 0;
  std::map<std::string, std::string>* out = nullptr;   // encoded key (sorted) -> last value
  rocksdb::Status PutCF(uint32_t, const rocksdb::Slice& key, const rocksdb::Slice& value) override {
    const uint64_t seq = batch_seq + idx++;
    if (key.size() == 8 && seq >= seq_lo && seq <= seq_hi) {
      const uint64_t k = DecKey(key);
      if (k >= lo && k < hi) { (*out)[key.ToString()] = value.ToString(); matched++; }
    }
    return rocksdb::Status::OK();
  }
  rocksdb::Status DeleteCF(uint32_t, const rocksdb::Slice&) override { idx++; return rocksdb::Status::OK(); }
  rocksdb::Status SingleDeleteCF(uint32_t, const rocksdb::Slice&) override { idx++; return rocksdb::Status::OK(); }
  rocksdb::Status DeleteRangeCF(uint32_t, const rocksdb::Slice&, const rocksdb::Slice&) override { idx++; return rocksdb::Status::OK(); }
  rocksdb::Status MergeCF(uint32_t, const rocksdb::Slice&, const rocksdb::Slice&) override { idx++; return rocksdb::Status::OK(); }
  void LogData(const rocksdb::Slice&) override {}
};

// Every version of a key of [lo,hi) written with seq_lo <= seq <= seq_hi, the last one per key (DB::GetUpdatesSince
// over the live + archived WAL files). The workloads never delete, so deletes are counted for the sequence and skipped.
static bool FtWalCollect(rocksdb::DB* db, const MigGroup& g, uint64_t seq_lo, uint64_t seq_hi,
                         std::map<std::string, std::string>* kv, uint64_t* batches, uint64_t* matched) {
  *batches = 0; *matched = 0;
  if (seq_hi == 0) seq_hi = db->GetLatestSequenceNumber();
  if (seq_lo == 0) seq_lo = 1;
  if (seq_lo > seq_hi) return true;
  std::unique_ptr<rocksdb::TransactionLogIterator> it;
  rocksdb::Status s = db->GetUpdatesSince(seq_lo, &it);
  if (!s.ok()) {
    if (s.IsNotFound()) return true;   // nothing at or after seq_lo yet
    fprintf(stderr, "[ft] wal: GetUpdatesSince(%llu) failed: %s\n", (unsigned long long)seq_lo, s.ToString().c_str());
    return false;
  }
  FtWalHandler h; h.lo = g.lo; h.hi = g.hi; h.seq_lo = seq_lo; h.seq_hi = seq_hi; h.out = kv;
  bool first = true;
  for (; it->Valid(); it->Next()) {
    rocksdb::BatchResult br = it->GetBatch();
    if (first) {   // [ft 2026-11-05] RocksDB's first seek is NOT strict: if the archived WAL that held seq_lo was purged, the
      first = false;   // iterator silently starts at the oldest file left (live cell 1105_ftl_1: 1.11M stale keys at the destination)
      if (br.sequence > seq_lo) {
        fprintf(stderr, "[ft] wal: \u2605GAP seq_lo=%llu but the oldest available batch starts at %llu (archived WAL purged) -> refusing the slice\n",
                (unsigned long long)seq_lo, (unsigned long long)br.sequence);
        return false;
      }
    }
    if (br.sequence > seq_hi) break;
    h.batch_seq = br.sequence; h.idx = 0;
    rocksdb::Status is = br.writeBatchPtr->Iterate(&h);
    if (!is.ok()) { fprintf(stderr, "[ft] wal: batch iterate failed: %s\n", is.ToString().c_str()); return false; }
    (*batches)++;
  }
  if (!it->status().ok()) {
    fprintf(stderr, "[ft] wal: iterator ended with %s after %llu batches\n", it->status().ToString().c_str(),
            (unsigned long long)*batches);
    return false;
  }
  *matched = h.matched;
  return true;
}

// The collected versions as an OP_MIG_RECV_KV stream: the destination applies them as ordinary Puts (= catch-up).
static bool FtSendKvStream(int dfd, const MigGroup& g, const std::map<std::string, std::string>& kv, uint64_t* bytes) {
  char h[17]; h[0] = (char)OP_MIG_RECV_KV; memcpy(h + 1, &g.lo, 8); memcpy(h + 9, &g.hi, 8);
  if (!WriteN(dfd, h, 17)) return false;
  std::string payload;
  const size_t cap = 256u << 10;
  auto flush = [&]() {
    uint32_t plen = (uint32_t)payload.size();
    if (!WriteN(dfd, &plen, 4) || (plen && !WriteN(dfd, payload.data(), plen))) return false;
    *bytes += plen; payload.clear(); return true;
  };
  for (const auto& e : kv) {
    const uint64_t k = DecKey(rocksdb::Slice(e.first));
    const uint32_t vl = (uint32_t)e.second.size();
    payload.append((const char*)&k, 8); payload.append((const char*)&vl, 4); payload.append(e.second);
    if (payload.size() >= cap && !flush()) return false;
  }
  if (!payload.empty() && !flush()) return false;
  const uint32_t zero = 0;
  if (!WriteN(dfd, &zero, 4)) return false;
  uint8_t st = 1;
  return ReadN(dfd, &st, 1) && st == 0;
}

// The collected versions as ONE sorted memtable block stamped gsn, shipped exactly like the export's tcp path
// (OP_MIG_MEMTABLE_BLOCK): the destination installs it as an immutable memtable at the same version number the lost
// copy had, so it sits below every catch-up write and above the transferred SSTs, as the original did.
static bool FtSendMemTableBlockTcp(int dfd, const MigGroup& g, uint64_t gsn, const std::map<std::string, std::string>& kv,
                                   uint64_t* bytes) {
  size_t reserve = 0;
  for (const auto& e : kv) reserve += MemTableEntryBytes(e.first.size(), e.second.size());
  rocksdb::ExternalMemTableBlockBuilder b(reserve);
  for (const auto& e : kv) b.Add(rocksdb::Slice(e.first), gsn, rocksdb::kExternalMemTableTypeValue, rocksdb::Slice(e.second));
  std::string data; std::vector<uint32_t> off;
  rocksdb::SequenceNumber s_min = 0, s_max = 0; uint64_t n = 0;
  rocksdb::Status fs = b.Finish(&data, &off, &s_min, &s_max, &n);
  if (!fs.ok()) { fprintf(stderr, "[ft] rebuild: block builder: %s\n", fs.ToString().c_str()); return false; }
  const uint64_t mem_block_bytes = data.size(), mem_offsets_bytes = 4 * n;
  {
    char hdr[1 + kMemTableBlockHdrBytes];
    size_t o = 0;
    const uint8_t op = OP_MIG_MEMTABLE_BLOCK;
    const uint16_t version = kMemTableBlockWireVersion;
    const uint16_t flags = kMemTableBlockWireFlagTcp;
    const uint16_t src_port = static_cast<uint16_t>(g_my_port);
    const uint64_t u64s[7] = {g.lo, g.hi, gsn, gsn, n, mem_block_bytes, mem_offsets_bytes};
    const uint32_t crc = 0;
    memcpy(hdr + o, &op, 1); o += 1;
    memcpy(hdr + o, &version, 2); o += 2;
    memcpy(hdr + o, &flags, 2); o += 2;
    memcpy(hdr + o, &src_port, 2); o += 2;
    memcpy(hdr + o, u64s, sizeof(u64s)); o += sizeof(u64s);
    memcpy(hdr + o, &crc, 4); o += 4;
    if (o != sizeof(hdr) || !WriteN(dfd, hdr, o)) { fprintf(stderr, "[ft] rebuild: header write failed\n"); return false; }
  }
  uint8_t status = 0;
  if (!ReadN(dfd, &status, kMemTableBlockTcpReplyBytes)) { fprintf(stderr, "[ft] rebuild: reply read failed\n"); return false; }
  if (status != MEMTABLE_BLOCK_OK) { fprintf(stderr, "[ft] rebuild: dst declined status=%u\n", (unsigned)status); return false; }
  const auto t_w = std::chrono::steady_clock::now();
  for (uint64_t po = 0; po < mem_block_bytes; po += kRdmaBulkPieceBytes) {
    const size_t len = static_cast<size_t>(std::min<uint64_t>(kRdmaBulkPieceBytes, mem_block_bytes - po));
    if (!WriteN(dfd, data.data() + po, len)) { fprintf(stderr, "[ft] rebuild: data write failed\n"); return false; }
  }
  if (mem_offsets_bytes && !WriteN(dfd, off.data(), mem_offsets_bytes)) { fprintf(stderr, "[ft] rebuild: offsets write failed\n"); return false; }
  const double write_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_w).count();
  {
    char dn[kMemTableBlockDoneBytes];
    const uint8_t done = 0;
    memcpy(dn, &done, 1);
    memcpy(dn + 1, &write_secs, 8);
    if (!WriteN(dfd, dn, sizeof(dn))) { fprintf(stderr, "[ft] rebuild: done write failed\n"); return false; }
  }
  char ack[kMemTableBlockAckBytes];
  if (!ReadN(dfd, ack, sizeof(ack))) { fprintf(stderr, "[ft] rebuild: install ack read failed\n"); return false; }
  uint8_t ist = 0; uint64_t memtable_id = 0; double install_secs = 0;
  memcpy(&ist, ack, 1); memcpy(&memtable_id, ack + 1, 8); memcpy(&install_secs, ack + 9, 8);
  *bytes += mem_block_bytes + mem_offsets_bytes;
  fprintf(stderr, "[ft] rebuild: keys=%llu bytes=%.1fMB gsn=%llu write=%.3fs dst_install=%.3fs st=%u\n",
          (unsigned long long)n, mem_block_bytes / 1048576.0, (unsigned long long)gsn, write_secs, install_secs, (unsigned)ist);
  return ist == 0;
}

// OP_MIG_WAL_SLICE / OP_MIG_WAL_REBUILD on the source.
static bool FtWalShip(rocksdb::DB* db, const MigGroup& g, uint64_t seq_lo, uint64_t seq_hi, bool rebuild, uint64_t gsn,
                      const std::string& dhost, int dport, uint64_t* keys, uint64_t* bytes, uint64_t* last_seq) {
  *keys = 0; *bytes = 0;
  if (seq_hi == 0) seq_hi = db->GetLatestSequenceNumber();
  *last_seq = seq_hi;
  std::map<std::string, std::string> kv;
  uint64_t batches = 0, matched = 0;
  const auto t0 = std::chrono::steady_clock::now();
  if (!FtWalCollect(db, g, seq_lo, seq_hi, &kv, &batches, &matched)) return false;
  const double collect_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  *keys = kv.size();
  bool ok = true;
  if (!kv.empty() && rebuild) {
    const int dfd = ConnectToShard(dhost, dport);
    if (dfd < 0) { fprintf(stderr, "[ft] wal rebuild: cannot connect to %s:%d\n", dhost.c_str(), dport); return false; }
    ok = FtSendMemTableBlockTcp(dfd, g, gsn, kv, bytes);
    close(dfd);
  } else if (!kv.empty()) {
    // [ft 2026-11-05] FT_WAL_STREAMS (default 8) parallel streams, keys striped by hash so every version of a key travels on one
    // stream (order kept). One stream applied ~15k keys/s at the destination while the hot range received ~35k versions/s
    // (full live cell 1105_ftl_1 migration 6: slices of 0.2M -> 0.8M -> 1.6M -> 2.9M keys, never converging).
    static const int nstreams = [] { const char* v = std::getenv("FT_WAL_STREAMS"); const int n = v ? atoi(v) : 8; return n < 1 ? 1 : (n > 64 ? 64 : n); }();
    std::vector<std::map<std::string, std::string>> parts((size_t)nstreams);
    for (auto& e : kv) parts[(size_t)(std::hash<std::string>{}(e.first) % (size_t)nstreams)].emplace(e.first, std::move(e.second));
    std::vector<uint64_t> pbytes((size_t)nstreams, 0);
    std::vector<int> pok((size_t)nstreams, 1);
    std::vector<std::thread> ths;
    for (int i = 0; i < nstreams; i++) {
      if (parts[(size_t)i].empty()) continue;
      ths.emplace_back([&, i] {
        const int dfd = ConnectToShard(dhost, dport);
        if (dfd < 0) { pok[(size_t)i] = 0; return; }
        pok[(size_t)i] = FtSendKvStream(dfd, g, parts[(size_t)i], &pbytes[(size_t)i]) ? 1 : 0;
        close(dfd);
      });
    }
    for (auto& t : ths) t.join();
    for (int i = 0; i < nstreams; i++) { *bytes += pbytes[(size_t)i]; if (!pok[(size_t)i]) ok = false; }
    if (!ok) fprintf(stderr, "[ft] wal slice: a stream to %s:%d failed\n", dhost.c_str(), dport);
  }
  fprintf(stderr, "[ft] wal %s [%llu,%llu) seq [%llu,%llu]: batches=%llu versions=%llu keys=%llu bytes=%.1fMB collect=%.3fs "
                  "send=%.3fs ok=%d epoch_ms=%lld\n", rebuild ? "rebuild" : "slice", (unsigned long long)g.lo,
          (unsigned long long)g.hi, (unsigned long long)seq_lo, (unsigned long long)seq_hi, (unsigned long long)batches,
          (unsigned long long)matched, (unsigned long long)kv.size(), *bytes / 1048576.0, collect_s,
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() - collect_s, ok ? 1 : 0, FtEpochMs());
  return ok;
}

// OP_FT_LIST: the live files of this DB whose key range overlaps [lo,hi) -- on the source this is a superset of the
// files an export of that range transferred (the Migration Module's undo list when the export reply was lost).
static void FtListFiles(rocksdb::DB* db, const MigGroup& g, std::vector<std::string>* paths) {
  paths->clear();
  std::vector<rocksdb::LiveFileMetaData> live;
  db->GetLiveFilesMetaData(&live);
  for (const auto& m : live) {
    if (m.smallestkey.size() == 8 && m.largestkey.size() == 8) {
      const uint64_t a = DecKey(rocksdb::Slice(m.smallestkey)), b = DecKey(rocksdb::Slice(m.largestkey));
      if (b < g.lo || a >= g.hi) continue;
    }
    paths->push_back(m.external_path.empty() ? m.directory + "/" + m.relative_filename : m.external_path);
  }
}
