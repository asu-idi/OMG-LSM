// migagent/host_test.cc -- [migagent 2026-10-20] host-side test of libmigagent.so.
//
// Two 2-CF DBs (`default` + `__system__`, bytewise, no compression, max_open_files=512, WAL off) with keys of
// MyRocks shape ([u32 index_id BE][u64 pk BE], 12 bytes) for several index ids, one agent per DB, a signal
// file written by migagent/host_test.sh after the UNMODIFIED userclient ran its migration-only command, then
// the checks of §4.7: B holds every key of the moved id range, A's migagent_key_decision says drop for them
// and keep for the others, keys outside the range are untouched on both sides, `__system__` is unchanged on
// both sides, and after a CompactRange on A the moved keys are physically gone from A.
//
// Shape: the agent keeps the KV server's process-wide state (one shard
// identity, one ownership view, one listener), so ONE process cannot host two agents. This binary therefore
// forks two children -- role A = shard 0 = source, role B = shard 1 = destination -- each with its own DB and
// its own agent; the parent only orchestrates and aggregates their result files. Every check that needs the
// live agent (migagent_key_decision, the compaction filter it drives) runs inside the owning child.
//
//   migagent_host_test --dir_a=D --dir_b=D --port_a=P --port_b=P --ready=F --signal=F
//                      [--keys=N (2000)] [--ids_a=1,2,3,4] [--ids_b=5,6] [--move_lo=2 --move_hi=4]
//                      [--timeout_s=600] [--flush_tail=0|1 (0, default: the last quarter of every id stays in the memtable; 1: everything is flushed)]
//                      [--listen=127.0.0.1] [--cache_mb=0] [--warm=2] [--warm_b=0] [--expect_cache=any|all|none]
// Exit 0 = every check of both children passed. The children write <dir>/host_result.txt (PASS/FAIL lines).
//
// [migagent rdma 2026-10-26] block-cache handoff checks (MIG_CACHE_POLICY=full; the transports tcp / tcp select /
// rdma_push+stage). --listen = the agents' address: an RDMA stream needs the fabric address (the verbs device is chosen
// by the OP 20 socket's local IP; 127.0.0.1 has none) -- on a CN that is its data-network address, and
// both children on one host then talk RoCE through the same port (loopback). --cache_mb > 0 gives both DBs an LRU block
// cache (the agent borrows it, as it borrows MyRocks'); A reads every key of the moved ids --warm times AFTER its agent
// started (per-block hit counting starts there), B reads its own keys --warm_b times. After the migration B opens every
// table reader (GetPropertiesOfAllTables: footer/index/filter, no data block) and its first read pass over the moved keys
// (which must return A's values) is tallied with the data-block hit/miss tickers: a hit is a block the handoff left in B's
// cache (its bytes decoded to A's value), a miss a block B had to load itself. With --flush_tail=1 every moved key sits in
// A's relinked files, so --expect_cache=all (a transfer-everything arm) needs 0 misses and --expect_cache=none (no
// transfer) at least one; any = report only. (Get with kBlockCacheTier / KeyMayExist(value_found) cannot be the oracle on
// this fork: both report cached blocks of relinked files as not loadable.)

#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <rocksdb/cache.h>
#include <rocksdb/compaction_filter.h>
#include <rocksdb/db.h>
#include <rocksdb/statistics.h>
#include <rocksdb/table.h>
#include <rocksdb/options.h>
#include <rocksdb/utilities/transaction_db.h>

#include "migagent/migagent.h"

namespace {

std::atomic<migagent_handle*> g_handle{nullptr};

// The host's compaction filter on the data CF (MyRocks: Rdb_compact_filter asks rdb_migagent_should_drop).
class DecisionFilter : public rocksdb::CompactionFilter {
 public:
  const char* Name() const override { return "MigagentDecisionFilter"; }
  bool Filter(int, const rocksdb::Slice& key, const rocksdb::Slice&, std::string*, bool*) const override {
    migagent_handle* h = g_handle.load();
    return h != nullptr && migagent_key_decision(h, key.data(), key.size()) == 1;
  }
};

struct Cfg {
  std::string dir_a, dir_b, ready, signal;
  int port_a = 0, port_b = 0;
  uint64_t keys = 2000;
  std::vector<uint32_t> ids_a{1, 2, 3, 4}, ids_b{5, 6};
  uint32_t move_lo = 2, move_hi = 4;   // ids [move_lo, move_hi) move A -> B
  int timeout_s = 600;
  bool flush_tail = false;
  std::string listen = "127.0.0.1";   // [migagent rdma 2026-10-26]
  size_t cache_mb = 0;
  int warm = 2, warm_b = 0;
  std::string expect_cache = "any";
  bool hold_files = false;   // A: DisableFileDeletions from before the move until B's checks are done (in-place, no Storage-CP)
};

std::vector<uint32_t> ParseIds(const std::string& s) {
  std::vector<uint32_t> out;
  std::stringstream ss(s);
  std::string tok;
  while (std::getline(ss, tok, ',')) if (!tok.empty()) out.push_back((uint32_t)std::stoul(tok));
  return out;
}

bool ParseArgs(int argc, char** argv, Cfg* c) {
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    auto eq = a.find('=');
    if (a.rfind("--", 0) != 0 || eq == std::string::npos) { fprintf(stderr, "bad arg %s\n", argv[i]); return false; }
    const std::string k = a.substr(2, eq - 2), v = a.substr(eq + 1);
    if (k == "dir_a") c->dir_a = v;
    else if (k == "dir_b") c->dir_b = v;
    else if (k == "ready") c->ready = v;
    else if (k == "signal") c->signal = v;
    else if (k == "port_a") c->port_a = std::stoi(v);
    else if (k == "port_b") c->port_b = std::stoi(v);
    else if (k == "keys") c->keys = std::stoull(v);
    else if (k == "ids_a") c->ids_a = ParseIds(v);
    else if (k == "ids_b") c->ids_b = ParseIds(v);
    else if (k == "move_lo") c->move_lo = (uint32_t)std::stoul(v);
    else if (k == "move_hi") c->move_hi = (uint32_t)std::stoul(v);
    else if (k == "timeout_s") c->timeout_s = std::stoi(v);
    else if (k == "flush_tail") c->flush_tail = v != "0";
    else if (k == "listen") c->listen = v;
    else if (k == "cache_mb") c->cache_mb = std::stoull(v);
    else if (k == "warm") c->warm = std::stoi(v);
    else if (k == "warm_b") c->warm_b = std::stoi(v);
    else if (k == "expect_cache") c->expect_cache = v;
    else if (k == "hold_files") c->hold_files = v != "0";
    else { fprintf(stderr, "unknown arg %s\n", argv[i]); return false; }
  }
  if (c->dir_a.empty() || c->dir_b.empty() || c->ready.empty() || c->signal.empty() || !c->port_a || !c->port_b) {
    fprintf(stderr, "need --dir_a --dir_b --port_a --port_b --ready --signal\n");
    return false;
  }
  return true;
}

std::string Key(uint32_t id, uint64_t pk) {
  std::string k(12, '\0');
  for (int i = 0; i < 4; i++) k[3 - i] = (char)((id >> (8 * i)) & 0xff);
  for (int i = 0; i < 8; i++) k[11 - i] = (char)((pk >> (8 * i)) & 0xff);
  return k;
}
std::string Value(char role, uint32_t id, uint64_t pk) {
  std::string v = "v:" + std::string(1, role) + ":" + std::to_string(id) + ":" + std::to_string(pk) + ":";
  while (v.size() < 64) v.push_back('x');
  return v;
}
std::string SysKey(int i) { return "sys_" + std::to_string(i); }
std::string SysValue(char role, int i) { return "sys:" + std::string(1, role) + ":" + std::to_string(i); }

bool Exists(const std::string& p) { struct stat st; return stat(p.c_str(), &st) == 0; }
void Touch(const std::string& p) { std::ofstream(p, std::ios::app).flush(); }

struct Hooks {
  std::atomic<int> pauses{0}, resumes{0}, own_gain{0}, own_drop{0};
  std::string last_lo, last_hi;
  std::mutex mu;
};
Hooks g_hooks;

void OnPause(void*, const char*, size_t, const char*, size_t) { g_hooks.pauses++; }
void OnResume(void*) { g_hooks.resumes++; }
void OnOwnership(void*, const char* lo, size_t lo_len, const char* hi, size_t hi_len, int owned) {
  std::lock_guard<std::mutex> lk(g_hooks.mu);
  g_hooks.last_lo.assign(lo ? lo : "", lo_len);
  g_hooks.last_hi.assign(hi ? hi : "", hi_len);
  if (owned) g_hooks.own_gain++; else g_hooks.own_drop++;
}

struct Result {
  std::vector<std::string> lines;
  int fails = 0;
  void Check(bool ok, const std::string& name, const std::string& detail = "") {
    lines.push_back((ok ? "PASS " : "FAIL ") + name + (ok || detail.empty() ? "" : ": " + detail));
    if (!ok) fails++;
  }
};

bool Moved(const Cfg& c, uint32_t id) { return id >= c.move_lo && id < c.move_hi; }

int Child(char role, const Cfg& c) {
  const std::string dir = role == 'A' ? c.dir_a : c.dir_b;
  const int port = role == 'A' ? c.port_a : c.port_b;
  const int shard_id = role == 'A' ? 0 : 1;
  const std::vector<uint32_t>& ids = role == 'A' ? c.ids_a : c.ids_b;
  Result res;
  auto finish = [&](int code) {
    std::ofstream o(dir + "/host_result.txt");
    for (const auto& l : res.lines) o << l << "\n";
    o << "SUMMARY role=" << role << " fails=" << res.fails << "\n";
    return code;
  };

  rocksdb::Options base;
  if (c.cache_mb > 0) base.statistics = rocksdb::CreateDBStatistics();   // [migagent rdma 2026-10-26] B's hit/miss tally
  base.create_if_missing = true;
  base.create_missing_column_families = true;
  base.compression = rocksdb::kNoCompression;
  base.max_open_files = 512;
  base.write_buffer_size = 64 << 20;
  base.level0_file_num_compaction_trigger = 1000;   // keep the flushed files as L0 (relink/sst_copy see them)
  DecisionFilter filter;
  rocksdb::ColumnFamilyOptions data_opts(base), sys_opts(base);
  data_opts.compaction_filter = &filter;
  // [migagent rdma 2026-10-26] the host's block cache (MyRocks: one LRUCache shared by its CFs); index/filter blocks stay
  // in the table readers (cache_index_and_filter_blocks=0) so B's cache-only check below needs only the data blocks.
  std::shared_ptr<rocksdb::Cache> cache;
  if (c.cache_mb > 0) {
    cache = rocksdb::NewLRUCache(c.cache_mb << 20, -1, false, 0.5);
    rocksdb::BlockBasedTableOptions bbt;
    bbt.block_cache = cache;
    data_opts.table_factory.reset(rocksdb::NewBlockBasedTableFactory(bbt));
  }
  std::vector<rocksdb::ColumnFamilyDescriptor> cfds = {{rocksdb::kDefaultColumnFamilyName, data_opts},
                                                       {"__system__", sys_opts}};
  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  rocksdb::TransactionDB* tdb = nullptr;
  rocksdb::TransactionDBOptions topts;
  rocksdb::Status s = rocksdb::TransactionDB::Open(rocksdb::DBOptions(base), topts, dir, cfds, &handles, &tdb);
  if (!s.ok()) {
    res.Check(false, "open", s.ToString());
    return finish(2);
  }
  rocksdb::DB* db = tdb;
  rocksdb::ColumnFamilyHandle* data = handles[0];
  rocksdb::ColumnFamilyHandle* sys = handles[1];
  rocksdb::WriteOptions wo;
  wo.disableWAL = true;

  // Load: one L0 file per index id (whole-file candidates for relink), then -- flush_tail=0 -- the last quarter
  // of every id stays in the memtable (the flush-before-relink / typed-block path has something to do).
  const uint64_t tail = c.flush_tail ? c.keys : (c.keys - c.keys / 4);
  for (uint32_t id : ids) {
    for (uint64_t pk = 0; pk < tail; pk++) {
      s = db->Put(wo, data, Key(id, pk), Value(role, id, pk));
      if (!s.ok()) { res.Check(false, "load", s.ToString()); return finish(2); }
    }
    rocksdb::FlushOptions fo;
    fo.wait = true;
    s = db->Flush(fo, data);
    if (!s.ok()) { res.Check(false, "flush", s.ToString()); return finish(2); }
  }
  for (uint32_t id : ids)
    for (uint64_t pk = tail; pk < c.keys; pk++) {
      s = db->Put(wo, data, Key(id, pk), Value(role, id, pk));
      if (!s.ok()) { res.Check(false, "load-tail", s.ToString()); return finish(2); }
    }
  for (int i = 0; i < 5; i++) {
    s = db->Put(wo, sys, SysKey(i), SysValue(role, i));
    if (!s.ok()) { res.Check(false, "load-sys", s.ToString()); return finish(2); }
  }
  {
    rocksdb::FlushOptions fo;
    fo.wait = true;
    db->Flush(fo, sys).PermitUncheckedError();
  }

  migagent_options o{};
  o.abi_version = MIGAGENT_ABI_VERSION;
  o.db = db;
  o.data_cf = data;
  o.db_dir = dir.c_str();
  o.listen_addr = c.listen.c_str();
  o.listen_port = port;
  o.shard_id = shard_id;
  const std::string log_path = dir + "/migagent.log";
  o.log_path = log_path.c_str();
  o.log = nullptr;   // exercise log_path
  o.on_pause = OnPause;
  o.on_resume = OnResume;
  o.on_ownership = OnOwnership;
  o.user = nullptr;
  migagent_handle* h = nullptr;
  const int rc = migagent_start(&o, &h);
  if (rc != 0) {
    res.Check(false, "migagent_start", "rc=" + std::to_string(rc) + " (" + strerror(rc) + ")");
    return finish(3);
  }
  g_handle.store(h);
  res.Check(true, std::string("migagent_start ") + migagent_version());
  // Before any migration the decision is "keep" for everything (no ownership state yet).
  res.Check(migagent_key_decision(h, Key(ids[0], 0).data(), 12) == 0, "key_decision before migration = keep");
  // [migagent rdma 2026-10-26] warm the cache after the agent started (block hit counting is on from there): A reads the
  // ids it will ship, B its own (so a select arm sees a destination density); each pass after the first adds a hit
  if (cache) {
    const int passes = role == 'A' ? c.warm : c.warm_b;
    uint64_t got = 0;
    for (int pass = 0; pass < passes; pass++)
      for (uint32_t id : ids) {
        if (role == 'A' && !Moved(c, id)) continue;
        for (uint64_t pk = 0; pk < c.keys; pk++) {
          std::string v;
          if (db->Get(rocksdb::ReadOptions(), data, Key(id, pk), &v).ok()) got++;
        }
      }
    res.Check(true, std::string(1, role) + " warm: " + std::to_string(passes) + " pass(es), " + std::to_string(got) +
                        " gets, cache usage " + std::to_string(cache->GetUsage() >> 10) + " KiB");
  }

  // [migagent rdma 2026-10-26] in-place relink without Storage-CP: nothing refcounts A's files that B references (the
  // agent's deferred release ends at SETOWN), so A keeps every obsolete file until B's checks are done (--hold_files).
  if (role == 'A' && c.hold_files) {
    s = db->DisableFileDeletions();
    res.Check(s.ok(), "A file deletions held for B (in-place, no Storage-CP)", s.ToString());
  }
  Touch(c.ready + "." + std::string(1, role));
  const auto t0 = std::chrono::steady_clock::now();
  while (!Exists(c.signal)) {
    if (std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() > c.timeout_s) {
      res.Check(false, "signal", "no signal file after " + std::to_string(c.timeout_s) + " s");
      migagent_stop(h);
      return finish(4);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  // ---- checks (the agent is still live: key_decision needs its ownership view) ----
  rocksdb::ReadOptions ro;
  std::string v;
  uint64_t bad = 0, n = 0;
  if (role == 'A') {
    // key_decision: drop for the moved ids, keep for the others
    for (uint32_t id : c.ids_a)
      for (uint64_t pk = 0; pk < c.keys; pk++) {
        const std::string k = Key(id, pk);
        const int d = migagent_key_decision(h, k.data(), k.size());
        if (d != (Moved(c, id) ? 1 : 0)) bad++;
        n++;
      }
    res.Check(bad == 0, "A key_decision drop(moved)/keep(others)", std::to_string(bad) + "/" + std::to_string(n) + " wrong");
    res.Check(g_hooks.own_drop.load() >= 1 && g_hooks.own_gain.load() == 0, "A on_ownership(owned=0) called",
              "drop=" + std::to_string(g_hooks.own_drop.load()) + " gain=" + std::to_string(g_hooks.own_gain.load()));
    // [migagent rdma 2026-10-26] an in-place relink leaves B reading A's files (no Storage-CP refcount in a POSIX test):
    // A's CompactRange below rewrites and deletes them, so it waits until B has finished every check that reads them.
    {
      const std::string done = c.dir_b + "/b_checks_done";
      const auto w0 = std::chrono::steady_clock::now();
      while (!Exists(done) &&
             std::chrono::duration<double>(std::chrono::steady_clock::now() - w0).count() < c.timeout_s)
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      res.Check(Exists(done), "A waited for B's checks before its CompactRange");
      if (c.hold_files) {
        s = db->EnableFileDeletions(/*force=*/false);
        res.Check(s.ok(), "A file deletions released", s.ToString());
      }
    }
    // CompactRange on A removes the moved keys physically
    rocksdb::CompactRangeOptions cro;
    cro.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
    s = db->CompactRange(cro, data, nullptr, nullptr);
    res.Check(s.ok(), "A CompactRange", s.ToString());
    bad = 0; n = 0;
    uint64_t kept_bad = 0;
    for (uint32_t id : c.ids_a)
      for (uint64_t pk = 0; pk < c.keys; pk++) {
        s = db->Get(ro, data, Key(id, pk), &v);
        if (Moved(c, id)) { if (!s.IsNotFound()) bad++; }
        else if (!s.ok() || v != Value('A', id, pk)) kept_bad++;
        n++;
      }
    res.Check(bad == 0, "A moved keys gone after CompactRange", std::to_string(bad) + " still present");
    res.Check(kept_bad == 0, "A keys outside the range untouched", std::to_string(kept_bad) + " wrong");
    uint64_t cnt = 0;
    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro, data));
    for (it->SeekToFirst(); it->Valid(); it->Next()) cnt++;
    const uint64_t expect = (uint64_t)(c.ids_a.size() - (c.move_hi - c.move_lo)) * c.keys;
    res.Check(cnt == expect, "A default CF key count", std::to_string(cnt) + " != " + std::to_string(expect));
  } else {
    if (cache) {
      // [migagent rdma 2026-10-26] open every table reader first (footer/index/filter, no data block), so the first read
      // pass below counts only data blocks. (A cache-only oracle -- Get with kBlockCacheTier or KeyMayExist(value_found) --
      // does not work here: on this fork both report cached blocks of relinked files as not loadable.)
      rocksdb::TablePropertiesCollection props;
      s = db->GetPropertiesOfAllTables(data, &props);
      res.Check(s.ok(), "B table readers opened (" + std::to_string(props.size()) + " files), cache usage " +
                            std::to_string(cache->GetUsage() >> 10) + " KiB", s.ToString());
    }
    bad = 0; n = 0;
    const uint64_t dh0 = base.statistics ? base.statistics->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT) : 0;
    const uint64_t dm0 = base.statistics ? base.statistics->getTickerCount(rocksdb::BLOCK_CACHE_DATA_MISS) : 0;
    for (uint32_t id = c.move_lo; id < c.move_hi; id++)
      for (uint64_t pk = 0; pk < c.keys; pk++) {
        s = db->Get(ro, data, Key(id, pk), &v);
        if (!s.ok() || v != Value('A', id, pk)) bad++;
        n++;
      }
    res.Check(bad == 0, "B holds every moved key with A's value", std::to_string(bad) + "/" + std::to_string(n) + " missing/wrong");
    if (base.statistics) {
      // The first normal read pass over the moved keys (A's values, checked just above): every data block the handoff left
      // in B's cache is a HIT, every other one is loaded from storage once (a MISS) and then hit by its next keys. With
      // --flush_tail=1 all moved keys sit in A's relinked files, so: transfer-everything => 0 misses; no transfer => one
      // miss per data block. The hits on shipped blocks are also what proves their bytes decode to A's values.
      const uint64_t dh = base.statistics->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT) - dh0;
      const uint64_t dm = base.statistics->getTickerCount(rocksdb::BLOCK_CACHE_DATA_MISS) - dm0;
      const std::string tally = "data block hits " + std::to_string(dh) + " misses " + std::to_string(dm) +
                                ", cache usage now " + std::to_string(cache->GetUsage() >> 10) + " KiB";
      if (c.expect_cache == "all") res.Check(dm == 0 && dh > 0, "B cache held every moved data block (expect all): " + tally, tally);
      else if (c.expect_cache == "none") res.Check(dm > 0, "B cache held none of them (expect none): " + tally, tally);
      else res.Check(true, "B first read pass over the moved keys (expect any): " + tally);
    }
    bad = 0;
    for (uint32_t id : c.ids_b)
      for (uint64_t pk = 0; pk < c.keys; pk++) {
        s = db->Get(ro, data, Key(id, pk), &v);
        if (!s.ok() || v != Value('B', id, pk)) bad++;
      }
    res.Check(bad == 0, "B own keys untouched", std::to_string(bad) + " wrong");
    bad = 0; n = 0;
    for (uint32_t id = c.move_lo; id < c.move_hi; id++)
      for (uint64_t pk = 0; pk < c.keys; pk++) {
        const std::string k = Key(id, pk);
        if (migagent_key_decision(h, k.data(), k.size()) != 0) bad++;
        n++;
      }
    for (uint32_t id : c.ids_b) {
      const std::string k = Key(id, 0);
      if (migagent_key_decision(h, k.data(), k.size()) != 0) bad++;
      n++;
    }
    res.Check(bad == 0, "B key_decision keep(moved+own)", std::to_string(bad) + "/" + std::to_string(n) + " wrong");
    res.Check(g_hooks.own_gain.load() >= 1, "B on_ownership(owned=1) called", "gain=" + std::to_string(g_hooks.own_gain.load()));
    {
      std::lock_guard<std::mutex> lk(g_hooks.mu);
      const std::string lo = Key(c.move_lo, 0).substr(0, 8), hi = Key(c.move_hi, 0).substr(0, 8);
      res.Check(g_hooks.last_lo == lo && g_hooks.last_hi == hi, "B on_ownership prefix-8 bounds = [id_lo<<32, id_hi<<32)");
    }
    // A compaction on B keeps everything (owned + own)
    rocksdb::CompactRangeOptions cro;
    s = db->CompactRange(cro, data, nullptr, nullptr);
    res.Check(s.ok(), "B CompactRange", s.ToString());
    uint64_t cnt = 0;
    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro, data));
    for (it->SeekToFirst(); it->Valid(); it->Next()) cnt++;
    const uint64_t expect = (uint64_t)(c.ids_b.size() + (c.move_hi - c.move_lo)) * c.keys;
    res.Check(cnt == expect, "B default CF key count after CompactRange", std::to_string(cnt) + " != " + std::to_string(expect));
  }
  // __system__ unchanged on both sides
  bad = 0;
  for (int i = 0; i < 5; i++) {
    s = db->Get(ro, sys, SysKey(i), &v);
    if (!s.ok() || v != SysValue(role, i)) bad++;
  }
  {
    uint64_t cnt = 0;
    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro, sys));
    for (it->SeekToFirst(); it->Valid(); it->Next()) cnt++;
    if (cnt != 5) bad++;
  }
  res.Check(bad == 0, std::string(1, role) + " __system__ unchanged", std::to_string(bad) + " wrong");
  if (role == 'B') Touch(c.dir_b + "/b_checks_done");   // A's CompactRange may run now (see A's checks)
  res.Check(g_hooks.pauses.load() >= 1 && g_hooks.resumes.load() >= 1,
            std::string(1, role) + " on_pause/on_resume called",
            "pauses=" + std::to_string(g_hooks.pauses.load()) + " resumes=" + std::to_string(g_hooks.resumes.load()));

  migagent_stop(h);
  g_handle.store(nullptr);
  res.Check(true, "migagent_stop");
  for (auto* hd : handles) db->DestroyColumnFamilyHandle(hd);
  s = db->Close();
  res.Check(s.ok(), "close", s.ToString());
  delete tdb;
  return finish(res.fails == 0 ? 0 : 1);
}

int Parent(const Cfg& c) {
  mkdir(c.dir_a.c_str(), 0755);
  mkdir(c.dir_b.c_str(), 0755);
  pid_t pa = fork();
  if (pa == 0) _exit(Child('A', c));
  pid_t pb = fork();
  if (pb == 0) _exit(Child('B', c));
  int sta = 0, stb = 0;
  waitpid(pa, &sta, 0);
  waitpid(pb, &stb, 0);
  int fails = 0;
  for (const std::string& d : {c.dir_a, c.dir_b}) {
    std::ifstream in(d + "/host_result.txt");
    std::string line;
    printf("---- %s/host_result.txt\n", d.c_str());
    while (std::getline(in, line)) {
      printf("%s\n", line.c_str());
      if (line.rfind("FAIL ", 0) == 0) fails++;
    }
  }
  const int ca = WIFEXITED(sta) ? WEXITSTATUS(sta) : 128, cb = WIFEXITED(stb) ? WEXITSTATUS(stb) : 128;
  printf("HOST_TEST %s (A exit=%d B exit=%d fails=%d)\n", (ca == 0 && cb == 0 && fails == 0) ? "PASS" : "FAIL", ca, cb,
         fails);
  return (ca == 0 && cb == 0 && fails == 0) ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  Cfg c;
  if (!ParseArgs(argc, argv, &c)) return 2;
  return Parent(c);
}
