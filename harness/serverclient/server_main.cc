// keygroup_exp/serverclient/server_main.cc
//
// Raw-TCP shard server wrapping ONE CaaS-LSM RocksDB instance. No gRPC: links
// only librocksdb.so. Knows nothing about grouping — just Put / Scan over its
// slice of the 1-D key space. thread-per-connection (RocksDB is thread-safe);
// the process is core-pinned so a hot shard saturates (= "shard = small node").
//
// 1st cut: local RocksDB. Disaggregated later: opt.env=HDFS + compaction_service.
//
// Run (one per shard, core-pinned; needs jvm/hadoop-native on LD_LIBRARY_PATH):
//   taskset -c 0-15 ./serverclient --port=50051 --db_path=/kg/s0
#include <arpa/inet.h>
#include <fcntl.h>
#include <ifaddrs.h>      // [rdma arena 2026-09-23] FirstFabricIp(): the process-wide RdmaDevice needs an IP at startup
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/resource.h>  // [vs-decomp] getrusage: per-process CPU in StatsDumper
#include <sys/mman.h>      // [rdma push/bulk 2026-09-23] madvise(MADV_HUGEPAGE) on receive/staging regions
#include <sys/socket.h>
#include <sys/time.h>
#include <sched.h>         // [rdma pull] sched_yield between empty CQ polls; [warmup insert] sched_getaffinity
#include <time.h>          // [push src 2026-09-27] clock_gettime(CLOCK_THREAD_CPUTIME_ID): src_cpu_secs
#include <unistd.h>        // [warmup insert 2026-09-23] sysconf(_SC_NPROCESSORS_ONLN)

#include <algorithm>
#include <cerrno>
#include <cmath>           // [warmup insert 2026-09-23] lround
#include <csignal>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>   // [sst access stats 2026-10-04] SelStatsSnapshot filter
#include <vector>

#include <rocksdb/cache.h>
#include <rocksdb/compaction_filter.h>
#include <rocksdb/convenience.h>       // [copy src reclaim 2026-11-02] DeleteFilesInRange
#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/metadata.h>
#include <rocksdb/options.h>
#include <rocksdb/caas_remote_compaction.h>  // [relink] remote compaction (ProCP->CSA)
#include <rocksdb/sst_file_reader.h>  // [relink] L0 copy-extract
#include <rocksdb/sst_file_writer.h>
#include <rocksdb/sst_partitioner.h>  // [relink] Key-Group Aligned SST (registered Customizable)
#include <rocksdb/statistics.h>
#include <rocksdb/system_clock.h>                  // [cache-handoff] CacheDumpOptions.clock
#include <rocksdb/utilities/cache_dump_load.h>     // [cache-handoff] hot-block dump/load
#include <rocksdb/utilities/sst_access_stats.h>    // [sst access stats 2026-10-04] per-SST fg hit/miss counters + LRU pool stats (MIG_CACHE_SELECT=file)
#include <rocksdb/memory_allocator.h>              // [warmup insert 2026-09-23] CacheAllocationPtr/AllocateBlock
#include <rocksdb/listener.h>  // [comptrace] EventListener for per-compaction tracing
#include <shared_mutex>
#include <rocksdb/transaction_log.h>   // [ft 2026-11-04] DB::GetUpdatesSince (write-ahead-log slices)
#include <rocksdb/write_batch.h>       // [ft] WriteBatch::Handler
#include <rocksdb/storage_cp_release.h>  // [ft] StorageCpReleaseReferences (undo of an uncommitted migration)
#include <rocksdb/external_memtable.h>  // [memtable block 2026-09-24] ExternalMemTableBlock(Builder) (db.h pulls it too)
#include <rocksdb/perf_context.h>  // [perfprobe] frontend decomposition sampling
#include <rocksdb/perf_level.h>    // [perfprobe]
#include <rocksdb/table.h>
#include <rocksdb/write_batch.h>  // [gsn window 2026-09-28] OP_MIG_GETSEQ_RELINK reservation batch

#include <atomic>
#include <chrono>
#include <condition_variable>  // [stopgo] OP_PAUSE parking
#include <cstdlib>
#include <fstream>
#include <map>
#include <functional>  // [per-destination warmup workers] dispatcher factory
#include <deque>
#include <set>
#include <mutex>

#include "config.h"
#include "migration_ownership.h"
#include "wire.h"
#include "ft_log.h"     // [ft 2026-11-04] the migration log (common/ft_log.h)
#include "ft_crash.h"   // [ft] cooperative crash points
#ifdef HAVE_IBVERBS
#include "rdma_peer.h"    // [rdma pull 2026-09-23] destination-driven one-sided READ block-cache handoff
#endif
// [rdma arena 2026-09-23] Pinned, huge-page-backed block-cache payload region (rocksdb::MemoryAllocator).
// Compiled always (the verbs parts of the arena are #ifdef HAVE_IBVERBS inside it) so a tcp/none build
// can run the arena-on/arena-off G0 A/B on any node.
#include "rdma_arena.h"
// [push src 2026-09-27] Pure planning (stage pieces, pin spans, /proc/self/maps parsing) for the arena-free
// rdma_push sources; header-only, no verbs/RocksDB dependency, so it is unit-testable anywhere.
#include "push_src_plan.h"
// [gsn window 2026-09-28] Pure relink GSN-window arithmetic (W, window from the first seqno, the
// source's fail-closed layout check); header-only, unit-testable anywhere.
#include "gsn_window.h"
// [sst_copy pipeline readers 2026-10-16] Claim-in-order unit scheduler (per-unit bounded queues, the
// single slice slot, stop/wake-all) for --mig_copy_pipe_readers=N > 1; header-only, std:: only, so
// tools/test_ordered_unit_pipe.cc exercises it under TSan/ASan without HDFS or rocksdb.
#include "ordered_unit_pipe.h"
// [parallel memtable 2026-10-24, ported onto unified-1024 2026-10-25] Independent range walks, joined into the same OP 23 block.
#include "memtable_block_export.h"

#ifdef MIGAGENT_LIB
// [migagent 2026-10-20] Library mode: this file compiled with -DMIGAGENT_LIB has no
// main(); it exports the C ABI of migagent/migagent.h and serves the coordinator's / peer agent's migration
// ops on an injected, already-open DB (MyRocks: a TransactionDB over {default, __system__}). Everything
// below the `#ifdef MIGAGENT_LIB` section at the END of this file is the library itself; the handful of
// `#ifdef MIGAGENT_LIB` branches in the shared code are gated at run time by g_migagent_lib as well, and
// every one of them keeps the vanilla token stream intact (`g++ -E` of the default build is identical to
// the pre-library file modulo line/whitespace, see migagent/host_test.sh).
#include "migagent/migagent.h"
static bool g_migagent_lib = false;                  // set once by migagent_start, before the listener
#ifdef MIGAGENT_LIB
static thread_local bool t_migagent_pause_owner = false;   // [migagent review 2026-10-20] this thread holds the pause
#endif
static bool g_migagent_memtable_block = false;       // MIGAGENT_MEMTABLE=block (typed block via ExportMemTableRange) vs flush (default)
static rocksdb::ColumnFamilyHandle* g_migagent_data_cf = nullptr;   // the injected "default" CF handle
struct MigagentFatal { int code; };                  // thrown where main()'s startup parses call exit(1)
[[noreturn]] static void MigagentFatalExit(int code);
#define exit(code) MigagentFatalExit(code)
static int MigagentFprintf(FILE* f, const char* fmt, ...) __attribute__((format(printf, 2, 3)));
#define fprintf MigagentFprintf                      // stderr lines -> host logger / log file; other FILE*s pass through
static void MigagentOnPause();
static void MigagentOnResume(const char* why);
static void MigagentOnOwnership(const keygroup::MigGroup& g, bool owned);
static void MigagentOnExportFence(const keygroup::MigGroup& g);
static bool MigagentOpServed(uint8_t op);
static bool MigagentXferServed(uint8_t transfer, bool is_range);
static void MigagentRefuse(const char* what, int code);
static bool MigagentApplyKvBatch(rocksdb::DB* db, const rocksdb::WriteOptions& wo, const char* p,
                                 uint32_t plen, uint64_t* nkeys, std::string* err);
// "root!" APIs (§4.6): the injected DB may be a StackableDB; the fork forwards these, GetRootDB() is belt and braces.
#define RootDB(d) d->GetRootDB()
#else
#define RootDB(d) d
#endif

using namespace keygroup;

// [kg-instrument] per-cause write-stall micros from patched librocksdb. 8 buckets
// indexed by active-cause mask (bit0=memtable, bit1=L0-files, bit2=pending-comp):
// net-per-cause = single-bit bucket, overlap = multi-bit buckets.
extern "C" void kg_stall_read(uint64_t* out8);

// Big-endian 8B key so RocksDB lexicographic order == numeric order (KEY-RANGE
// contiguity + correct Scan). Wire keys are raw LE; convert at the boundary.
static std::string EncKey(uint64_t k) {
  std::string s(8, '\0');
  for (int i = 0; i < 8; i++) s[7 - i] = (char)((k >> (i * 8)) & 0xff);
  return s;
}
static uint64_t DecKey(const rocksdb::Slice& s) {
  uint64_t k = 0;
  for (size_t i = 0; i < 8 && i < s.size(); i++) k = (k << 8) | (uint8_t)s[i];
  return k;
}

// ===== migration (plan §3 = kvrocks-style) =====
static std::string g_db_path;                 // this shard's DB dir (for dst temp SST files)
static std::atomic<uint64_t> g_mig_seq{0};    // unique temp-file suffix
// [migration metrics] (StatsDumper exposes these; coordinator also times the window)
static std::atomic<uint64_t> g_mig_export_keys{0}, g_mig_export_bytes{0},
                             g_mig_recv_keys{0}, g_mig_recv_bytes{0}, g_mig_ingest_files{0};
static std::atomic<uint64_t> g_mig_relink_files{0};  // [relink] # files relinked (L1+) + L0 extract
static int g_my_port = 0;  // [memtable block 2026-09-24] this shard's listen port = OP 23 src_port (dst sends OP 24 back to it)
// [warmup-progress 2026-09-22] cumulative bytes moved by the two ASYNC cache-warmup streams (src side:
// tx, dst side: rx) plus the final admitted/installed counts, sampled into kgstats every interval so
// the transfer window sits on the SAME 2 s timeline as bc_data_hit/miss, file_opens and hdfs_rd_mb.
// Without these the only trace of a stream is a stderr line carrying an elapsed time that cannot be
// aligned to the CSV, so "during transfer" vs "right after" is not separable. Driver-only relaxed
// atomics; the engine is untouched.
static std::atomic<uint64_t> g_wu_blk_tx_bytes{0}, g_wu_blk_rx_bytes{0},
                             g_wu_tbl_tx_bytes{0}, g_wu_tbl_rx_bytes{0},
                             g_wu_blk_admitted{0}, g_wu_tbl_installed{0};
// [sst access stats 2026-10-04] DESTINATION-side pre-selection totals (MIG_CACHE_SELECT=file; both
// stay 0 under off): catalog records this node accepted that landed / declined (duplicate + cold
// file + no room)
// over every hand-off it received. kgstats wu_sel_accepted / wu_sel_skipped, appended at the END of
// the row (schema-compatible: analysis reads columns by name).
static std::atomic<uint64_t> g_wu_sel_accepted{0}, g_wu_sel_skipped{0};
// [dbl-read v2 2026-10-30] per-shard double-read counters (cumulative; appended at the END of kgstats). A request is counted when the
// client flagged it OP_FLAG_DBL: "first" = a GET issued inside the relink window / either side of a relink-window SCAN pair, "hop" =
// the second read (GET repair hop, stale-route redirect, SCAN redirect). Bytes = RocksDB PerfContext block_read_byte of that request
// (storage bytes, block-cache hits read 0). GET split by whether it found the key; a not-found read is wasted by construction (every
// key exists in this harness). SCAN: block bytes and the payload bytes it returned. DBL_ROWS=1 (env) additionally writes each flagged
// request as a gpsamples/spsamples row (dbl=1) -- off by default: ~30-65 K rows/s inside an OMG window would perturb it.
static std::atomic<uint64_t> g_dbl_get_first_n{0}, g_dbl_get_first_found{0}, g_dbl_get_first_found_b{0}, g_dbl_get_first_miss_b{0},
    g_dbl_get_hop_n{0}, g_dbl_get_hop_found{0}, g_dbl_get_hop_found_b{0}, g_dbl_get_hop_miss_b{0},
    g_dbl_scan_first_n{0}, g_dbl_scan_first_b{0}, g_dbl_scan_first_payload{0}, g_dbl_scan_hop_n{0}, g_dbl_scan_hop_b{0},
    g_dbl_scan_hop_payload{0};
static bool g_dbl_rows = [] { const char* e = getenv("DBL_ROWS"); return e && *e == '1'; }();
static void DblNoteGet(bool hop, bool found, uint64_t b) {
  auto& n = hop ? g_dbl_get_hop_n : g_dbl_get_first_n;
  n.fetch_add(1, std::memory_order_relaxed);
  if (found) {
    (hop ? g_dbl_get_hop_found : g_dbl_get_first_found).fetch_add(1, std::memory_order_relaxed);
    (hop ? g_dbl_get_hop_found_b : g_dbl_get_first_found_b).fetch_add(b, std::memory_order_relaxed);
  } else {
    (hop ? g_dbl_get_hop_miss_b : g_dbl_get_first_miss_b).fetch_add(b, std::memory_order_relaxed);
  }
}
static void DblNoteScan(bool hop, uint64_t payload, uint64_t b) {
  (hop ? g_dbl_scan_hop_n : g_dbl_scan_first_n).fetch_add(1, std::memory_order_relaxed);
  (hop ? g_dbl_scan_hop_b : g_dbl_scan_first_b).fetch_add(b, std::memory_order_relaxed);
  (hop ? g_dbl_scan_hop_payload : g_dbl_scan_first_payload).fetch_add(payload, std::memory_order_relaxed);
}
// [sst access stats 2026-10-04] This node's data-block hit HISTORY (MIG_CACHE_SELECT=file only), the
// measurement behind the destination's own hit density mu_dst (SelectPushRecordsByFile). Every stats
// tick appends the process-wide data-block hit count (the BLOCK_CACHE_DATA_HIT ticker: per-core
// counters, read without touching any cache lock; kgstats reads it already) and the bytes the block
// cache has inserted so far. [2026-10-05] It used to sum per-reader counter deltas, which meant
// walking the table cache under its shard mutexes every tick -- the stats thread's only touch on
// the GET path; a process-wide count is enough because the window is cut by TIME (it ends at the
// redirect), never by which reader served a hit. The cache usage the hits are spread over is derived
// from the window (a turned-over cache is full; before that, usage = bytes inserted) rather than
// read per tick: GetUsage() would take every block-cache shard mutex. The ticker also counts a
// compaction's lookups when compaction runs in this process (it does not under REMOTE=1; and a
// compaction input's blocks are about to vanish anyway, so no correction; a nonzero compact_rd_mb
// in the kgstats rows of the decision window -- the [warmup:select] line's mu_window_s locates it
// -- says compaction did run here and H holds up to compact_rd_mb / block size of its hits). The
// ticker must never be reset while select=file is on (H is a difference of two readings; a reset
// falls back to the per-reader stand-in, see SelectPushRecordsByFile). The window choice is pure
// and unit-tested: push_src_plan.h section D (HitSample; HitWindow).
using FgHitSample = push_src_plan::HitSample;
static std::mutex g_fg_hist_mu;
static std::deque<FgHitSample> g_fg_hist;
static constexpr size_t kFgHistMaxSamples = 43200;   // memory bound (a day of 2 s ticks), not a policy
// [2026-10-05, one popularity metric on both sides] Alongside it, every tick's per-reader counters
// (push_src_plan::ReaderTick: one table-cache walk per tick -- each shard mutex briefly, the LRU
// untouched), pushed in lockstep with g_fg_hist (same db_us) under the same mutex. A FILE's rate at
// hand-off time is its counter growth over this node's own window (SelWindowedStats), the same
// "last cache turnover" the destination measures its density over -- not the reader's lifetime
// average, which lagged behind a moving hot spot by the reader's age. Capped shorter than the hit
// history (memory: 32 B per reader per tick); a window older than the cap is truncated to the cap
// (the log then says window_from=cap).
static std::deque<push_src_plan::ReaderTick> g_rd_hist;
static constexpr size_t kRdHistMaxTicks = 900;   // 30 min at 2 s ticks (32 B per reader per tick: ~20 MB at 700 readers)
// Engine clock (SstAccessStatsNowMicros) at the start of the latest relink batch-register this node
// served (select=file only; 0 = none yet): the moment the arriving files became readable here. The
// density window ends at the last tick at or before it, so no hit on the arriving files -- and no
// post-redirect hit at all -- counts as this node's own (SelectPushRecordsByFile, HitWindow cutoff).
static std::atomic<uint64_t> g_relink_register_db_us{0};
// [sst_all pipeline 2026-09-18] --sst_pipeline_depth=N (default 0 = the original strictly serial
// per-file loop of XFER_SST_ALL_1W, byte-identical). N>0: a producer thread extracts file i+1..i+N
// into the MemEnv (bounded queue of N slices) while the calling thread ships file i and blocks on the
// dst's write-once+register ack. Overlaps P1_extract with P2_ship+P3_install_ack => window ~ max
// instead of sum (16 GB/249 files measured: 117 s extract vs 137 s ship+install; serial 258 s).
static int g_sst_pipeline_depth = 0;
// [sst_copy 2026-10-12] --mig_copy_streams=N (1..64, default 1): source copy streams of XFER_SST_COPY. 1 = the
// whole export on the single data conn (file after file, like sst_all); N>1 = N-1 extra data conns to the dst
// and the files of one level batch shipped by N threads (barrier per level: bottom-up order kept). Read ONLY by
// ExportSstCopy; the startup banner shows the token only when N>1 (default line byte-identical).
static int g_mig_copy_streams = 1;
// [iter streams 2026-10-28] --mig_iter_streams=N (1..64, default 1 = ONE iterator on ONE data conn: today's code path
// and argv). N>1 (key iteration of a key-range group over the tcp copy transport, standalone server): the source cuts
// [lo,hi) into N byte-balanced sub-ranges (GetApproximateSizes over 64 x N equal key slices), opens N-1 more data
// connections to the dst and runs N ExportIter loops in parallel on ONE shared snapshot. The dst needs no change: each
// OP 7 stream is independent (its header range is not used) and the server is thread-per-connection. Why: the
// single-stream export of 1028_ili_1 (IBM043 x4 live, 56 GB) spent 160.6 s of its ~177-s stream in the source's ONE
// iterator (P1_iterate) and 16.7 s blocked on the dst (P2_write): the source iterator set the pace, not the dst or the
// network. The copy baselines' pipelining degree was raised so their I/O lands inside the window.
static int g_mig_iter_streams = 1;
// [sst_copy pipeline 2026-10-16] --mig_copy_pipeline=0|1 (default 0 = the stop-and-wait loop above, byte-identical).
// 1 (with mig_copy_streams=1): the src streams every file back-to-back on the data conn as OP_MIG_RECV_SST_PIPE (30)
// instead of OP 16 + waiting for each file's write-once + register ack. A reader thread opens and reads the files
// in ship order into a bounded queue of 64 MiB segments (--mig_copy_pipe_readahead, default 4) while the sending
// thread writes them out, so the source reads continuously; the per-file acks are read after the last file. The
// dst (OP 30 handler) keeps receiving while --mig_copy_pipe_writers (default 1) threads write the received files
// to HDFS and ONE registrar registers them strictly in arrival order -- the same order, levels, GSNs and one
// RegisterExternalFilesInPlace per file as the serial loop, so only the waiting between files changes.
// --mig_copy_pipe_buf_mb (default 4096) bounds the received-but-not-yet-written bytes at the dst (backpressure).
// The dst knobs are read by whichever server receives OP 30, so the harness passes them to every server.
static int g_mig_copy_pipeline = 0;
static int g_mig_copy_pipe_writers = 1;
static int g_mig_copy_pipe_buf_mb = 4096;
static int g_mig_copy_pipe_readahead = 4;
// [sst_copy pipeline readers 2026-10-16] --mig_copy_pipe_readers=N (1..16, default 1 = the single reader thread
// above, byte-identical; N>1 needs mig_copy_pipeline=1). N>1: N reader threads claim the units strictly in ship
// order (common/ordered_unit_pipe.h) and read the NEXT few files from HDFS concurrently, each into its own
// unit's queue bounded at g_mig_copy_pipe_readahead 64 MiB segments; claims are gated at N units in flight, so
// memory <= N x readahead x 64 MiB (+ at most ONE extracted slice resident in menvs[0], as with N=1). The sender
// walks the unit queues in order and writes the records on the SAME one data conn, so the wire bytes are
// identical to N=1. Why: at W=16 pipe writers the dst stopped being the bound (writers busy 3.04/16 on average,
// receive-buffer wait 0 s; 2026-10-16, 47 GB move, 79.7 GB SST, ~700 files) while the src's ONE reader thread
// was busy 235 s of the 318 s stream (~340 MB/s per HDFS read stream) and the sender ~91 % busy incl. waiting
// for it -- the single source HDFS read stream is the bound these readers remove.
static int g_mig_copy_pipe_readers = 1;
// [sst_copy L0 dump 2026-10-30] --mig_copy_l0=0|1 (default 0 = the copy-and-register above, byte-identical). 1 = the
// SST-shipping baseline in its plain form: EVERY shipped unit -- each whole L1+ file,
// each straddling slice, each L0 item and the memtable slice -- is registered at the destination's L0, one GSN per
// unit, increasing in ship order (deepest source level first, source L0 oldest-first, memtable last = base), so the
// newest version of any key is always the newest L0 file (version_builder's L0 check: strictly increasing external
// seqnos). Nothing is placed at its original level: the destination gets the files the way IngestExternalFile places
// mutually overlapping files, and its L0 stop trigger / compaction debt follow. The GSN window is sized to the unit
// count and reserved AFTER the plan (OP_MIG_GETSEQ_RELINK_N). Read ONLY by ExportSstCopy (source side); the dst
// needs nothing new (level and GSN come over the wire). Placing at the original level was our design's idea
// (relink's register path) leaking into the baseline -- that is why SST shipping never stalled.
static int g_mig_copy_l0 = 0;
// [sst_copy whole 2026-11-04] --mig_copy_whole=0|1 (default 0 = byte-identical). 1 = SST shipping copies EVERY file that
// overlaps [lo,hi) as its bytes, a plain copy: no L0 copy-extract (the
// single-threaded merge of the whole overlapping L0 set that ran BEFORE any byte shipped -- 28.7 s of the 73.6-s Nutanix
// live copy nlm195, 45.3 s of nll195) and no straddling-L1+ slices. The keys outside [lo,hi) that ride along stay the
// source's: the dst hides them at read time (Owned) and its OwnershipFilter drops them at compaction -- the treatment
// relink already gives the straddling L0 files it shares in place. Requires --mig_copy_l0=1 (every unit lands at the dst's
// L0, so a straddling file never sits at a level next to files it could overlap). The memtable still ships as its
// [lo,hi) slice (it is not a file). And the copy itself goes fully parallel, with no single-threaded stage:
// every unit -- all levels, the L0 files, the memtable slice -- on the N streams from ONE queue with no level barrier and
// no one-stream L0 batch, each as OP_MIG_RECV_SST_DEFER (33: the dst writes it once and queues it unregistered); after
// the last ack the source sends OP_MIG_SST_REGISTER_DEFERRED (34) and the dst registers the whole set in ONE
// RegisterExternalFilesInPlace (one MANIFEST write) -- with nothing visible before that, arrival order cannot matter.
// (Per-file registration on arrival is why the default path needs level barriers: nlm195 kept 23.8 of 64 streams busy.)
// Source: ExportSstCopy; destination: the OP 33 / 34 handlers. Not with --mig_copy_pipeline=1.
static int g_mig_copy_whole = 0;
// [copy src reclaim 2026-11-02] --copy_src_reclaim=0|1 (default 0 = byte-identical). 1 = when the coordinator drops a key-range
// group on this SOURCE after a COPY transfer (iter / sst_copy / sst_all / sst_merged; SETOWN add=0), delete the SST files that
// lie entirely inside the range with DeleteFilesInRange (no compaction, no range tombstone -- the bucketed memtable cannot take
// one). Only groups this server exported by a copy are reclaimed (recorded at the export dispatch), so a relink export (whose
// files are SHARED with the destination) is never touched even if the flag is on. Why: under BucketLSM the un-owned keys were
// only hidden by the ownership filter and reclaimed when compaction happened to rewrite them; an overloaded source therefore
// kept the moved range's files and their pending-compaction debt forever (ijp32 / iji32, 2026-11-01).
static int g_copy_src_reclaim = 0;
// [live dst lift 2026-11-02] --live_dst_lift=0|1 (default 0 = byte-identical). 1 = on the DESTINATION of a live COPY transfer the
// write-stall triggers (L0 slowdown/stop, soft/hard pending-compaction limits) are lifted when the first copied data arrives and
// restored at SETOWN add=1 (the flip), reusing the stop-and-go StallLift/StallRestore: the copy lands in L0 without a stop,
// and the full triggers return at the flip, so the copy is fast and the stall is paid afterwards. Replaces the permanent DST_L0_STOP=1000
// (which exempted the landed data from every stop rule for the whole run, unlike OMG's relinked files).
static int g_live_dst_lift = 0;
// [live lift-barrier 2026-11-02] --live_lift_barrier=0|1 (default 0 = byte-identical). 1 = accept OP_STOPGO_LIFT (31) in live mode
// (the coordinator sends it right before its arm / cutover barriers so PUTs parked in this source's write stop land now) and
// restore the triggers at the next OP_MIG_EXPORT (arm) or SETOWN add=0 (cutover) on this source. See the client flag.
static int g_live_lift_barrier = 0;
static std::mutex g_copy_groups_mu;
static std::vector<std::pair<uint64_t, uint64_t>> g_copy_groups;   // key-range groups exported from here by a copy transfer
static void CopyGroupRecord(uint64_t lo, uint64_t hi) {
  std::lock_guard<std::mutex> lk(g_copy_groups_mu);
  for (auto& r : g_copy_groups) if (r.first == lo && r.second == hi) return;
  g_copy_groups.emplace_back(lo, hi);
}
static bool CopyGroupTake(uint64_t lo, uint64_t hi) {   // true once per recorded group
  std::lock_guard<std::mutex> lk(g_copy_groups_mu);
  for (size_t i = 0; i < g_copy_groups.size(); i++)
    if (g_copy_groups[i].first == lo && g_copy_groups[i].second == hi) { g_copy_groups.erase(g_copy_groups.begin() + i); return true; }
  return false;
}
// [double-read copies 2026-10-30] --import_dirty_guard=0|1 (default 0 = byte-identical). 1 = the destination of a copy under the
// OWNERSHIP-FIRST protocol (client --copy_double_read=1: the dst owns the group from the arm and receives the group's writes
// while the copy is still arriving) must not let a copied OLD version overwrite a NEWER client write. SST copies are safe by
// construction (files register with GSNs below every post-arm seqno); key iteration re-PUTs each copied key with a fresh seqno
// and would win. So, while an import is pinned, every client PUT to an importing key is recorded (64-way striped sets) and
// MigApplyKvBatch skips a copied key that is already in the set -- both under the key's stripe lock, so the check and the
// Put are atomic against each other. The sets reset at the next PREPARE. Off, or no import pinned: the plain Put path.
static int g_import_dirty_guard = 0;
static constexpr int kImpDirtyStripes = 64;
static std::mutex g_imp_dirty_mu[kImpDirtyStripes];
static std::unordered_set<uint64_t> g_imp_dirty[kImpDirtyStripes];
static std::atomic<uint64_t> g_imp_dirty_skipped{0}, g_imp_dirty_recorded{0};
static inline int ImpDirtyStripe(uint64_t k) { return (int)((k * 0x9E3779B97F4A7C15ull) >> 58) & (kImpDirtyStripes - 1); }
static void ImpDirtyReset() {
  for (int i = 0; i < kImpDirtyStripes; ++i) { std::lock_guard<std::mutex> lk(g_imp_dirty_mu[i]); g_imp_dirty[i].clear(); }
  g_imp_dirty_skipped.store(0); g_imp_dirty_recorded.store(0);
}
// [relink fast-register 2026-09-19] --relink_ship_meta=1: send the six table-stat fields the src
// already holds with every relink-registered file (OP_MIG_RELINK_REG_BATCH2) and give the memtable
// SST its bounds+size too. 0 (default) = the original OP_MIG_RELINK_REG_BATCH payload, byte-identical.
// The dst-side savings are separately gated in the engine by RELINK_PRELOAD_THREADS /
// RELINK_DEFER_PRELOAD, so sender and engine can be turned on independently for A/B.
static int g_relink_ship_meta = 0;
// [rename 2026-10-10] --relink_mode=inplace|rename (default from env MIG_RELINK_MODE, the same
// pattern as MIG_CACHE_POLICY; anything else is fatal at startup). 0 = inplace (default): the dst
// references the handed-off SSTs IN PLACE via external_path + Storage-CP refcount, compaction keeps
// running at the src. 1 = rename: the June baseline (engine a38c602 / driver a86699d) re-added as an
// option -- the src quiesces background work (PauseBackgroundWork, measured as migphase
// relink/src/P0_wait_compaction), the dst hdfsRenames each file into its own dir and registers it
// without external_path, bucket-pure L0 files are renamed like L1+ and a straddling L0 set is
// copy-extracted into one dst-private SST (P1_l0_extract), the src unregisters everything it handed
// off, and no NotifyLink is issued (empty path list). Requires stopgo scope=all and MIG_CACHE_POLICY
// none|meta (run/run_group.sh enforces; the server refuses rename + meta_table|full). Every branch
// below is skipped when 0, so the default wire/launch/log bytes are unchanged.
static int g_relink_rename = 0;
// [release defer 2026-10-12] --relink_defer_release=0|1 (default from env MIG_RELINK_DEFER_RELEASE, the same
// pattern as --relink_mode; anything else is fatal at startup). 0 (default) = ExportRelink's deletion unpin
// (the fork's EnableFileDeletionsNoFullScan = FindObsoleteFiles + PurgeObsoleteFiles, SYNCHRONOUS on the
// caller) runs at the export's scope exit, i.e. BEFORE the export's st byte and therefore INSIDE the stop
// window. 1 = a successful export keeps the pin and hands ONE release token to the registry above
// ExportRelink (RelinkDeferredRelease*), consumed by the coordinator's post-resume SETOWN(0) on this src --
// design step (7), release, outside the window -- or by a per-token watchdog after
// MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS (env only, 1..3600000, default 30000) if that SETOWN never comes.
// Every branch is skipped when 0 (and only ExportRelink arms a token), so baselines and the default
// launch/banner/log bytes are unchanged.
static int g_relink_defer_release = 0;
static int g_relink_defer_release_timeout_ms = 30000;

// ===== [perfprobe] frontend decomposition: 1/N OP_PUTs run under PerfContext(kEnableTime) and
// log one raw CSV row (offline pandas splits leader/follower bimodality, tails, switch events).
// perf_sample=0 (default) => hot path byte-identical, no file opened.
static std::atomic<uint64_t> g_pp_seq{0};
static int g_pp_every = 0;      // --perf_sample=N
static FILE* g_pp_f = nullptr;  // --perf_csv=path
static std::mutex g_pp_mu;
// [wallstats 2026-09-07] FULL-POPULATION per-PUT wall split with cheap steady_clock reads only
// (no PerfContext): read = op byte seen -> key/vlen/value read (socket -> buffer, includes the
// value's wire transfer); put = db->Put; ack = WriteN. Closes the gap between the 1/N PerfContext
// samples and the throughput: 256/put_rate = client_rtt = read + put + ack + network, and the
// sampled-vs-full mean of `put` IS the sampling error. --wall_stats=0 (default) => byte-identical
// hot path. Per connection accumulated locally, flushed to these globals every 64 PUTs; the
// StatsDumper emits per-interval deltas (kgstats ws_* columns).
static int g_ws_on = 0;  // --wall_stats=1
struct WallAcc { std::atomic<uint64_t> n{0}, read_ns{0}, put_ns{0}, ack_ns{0}; };
static WallAcc g_ws;
// [put status 2026-10-16] A failed db->Put used to leave no trace here: the st=1 ack was the only
// signal and the client ignored it (migration_mechanism_1016_nxeb4k65_1: the source DB stopped on a
// background error and rejected every PUT for 25 min with an empty srv log). Only the !ok branch
// calls this, so a healthy run executes exactly the same code. Prints the first failure with its
// status, then the running count at every power of two.
static std::atomic<uint64_t> g_put_fail{0};
static void NotePutFail(const rocksdb::Status& s) {
  const uint64_t n = g_put_fail.fetch_add(1, std::memory_order_relaxed) + 1;
  if ((n & (n - 1)) != 0) return;
  if (n == 1) {
    fprintf(stderr, "[put-fail] first failed PUT: %s\n", s.ToString().c_str());
  } else {
    fprintf(stderr, "[put-fail] %llu failed PUTs so far (latest: %s)\n",
            (unsigned long long)n, s.ToString().c_str());
  }
}
// ===== [getprobe] read-path decomposition: 1/N OP_GETs run under PerfContext(kEnableTime) and
// dump per-op timers to CSV (the GET-side mirror of [perfprobe] above, for the CN-read-ceiling
// experiment). gperf_sample=0 (default) => hot path byte-identical, no file opened.
static std::atomic<uint64_t> g_gp_seq{0};
static int g_gp_every = 0;      // --gperf_sample=N
static FILE* g_gp_f = nullptr;  // --gperf_csv=path
static std::mutex g_gp_mu;
// [scanprobe 2026-09-22] SCAN twin of getprobe: 1/N OP_SCANs run under PerfContext(kEnableTime) and
// log (ts, engine wall, response write, keys, bytes, block read/checksum/decompress time, mutex/cond
// waits, block-cache hits, block reads (+bytes), internal keys skipped). Foreground-only by
// construction: the migration iterator's traffic never lands here.
static int g_sp_every = 0;      // --sperf_sample=N
static FILE* g_sp_f = nullptr;  // --sperf_csv=path
static std::atomic<uint64_t> g_sp_seq{0};
static std::mutex g_sp_mu;
// [iter-cache 2026-09-22] key-iteration export (ExportIter): fill_cache switch + the iterator's OWN
// block-cache traffic. A stock RocksDB iterator fills the block cache (ReadOptions::fill_cache=true),
// so a live key-iteration migration streams the whole victim range THROUGH the source's block cache
// (LRU: anything not re-touched within cache_size/insert_rate is evicted). --mig_iter_fill_cache=0 is
// the attribution control (same reads, no inserts). The perf-context deltas are sampled into kgstats
// (mig_bc_hit / mig_blk_read / mig_blk_read_mb) so the process-global BLOCK_CACHE_* tickers can be
// split into foreground vs migration, and the insert rate R is measured rather than assumed.
static int g_mig_iter_fill_cache = 1;
// [iter-readahead 2026-09-22] --mig_iter_readahead_mb=N (0 = stock auto-readahead, capped at 256 KiB by
// RocksDB). 0922 pilot: 91% of the export time was the SOURCE read -- 2.00 ms per 256 KiB payload, i.e.
// one synchronous HDFS read per auto-readahead chunk -> 125 MB/s ceiling while the dst sat idle
// (P2_write 0.19 ms). A fixed ReadOptions::readahead_size lets FilePrefetchBuffer fetch N MiB per
// request (the same fix compaction_readahead=2MB applied to compaction on 0807). Export path only.
static int g_mig_iter_readahead_mb = 0;
static std::atomic<uint64_t> g_mig_bc_hit{0}, g_mig_blk_read{0}, g_mig_blk_read_bytes{0};
// ★ block_read_count/byte count FILE reads only: a sequential iterator is fed by the auto-readahead
// FilePrefetchBuffer, whose blocks never pass through BlockFetcher's file-read counter (0922 pilot: 968,750
// blocks iterated, 372 "reads"). The cache LOOKUP still happens for every block, so the per-level perf
// context's block_cache_miss_count (EnablePerLevelPerfContext) is the exact count of the iterator's misses
// = its inserts when fill_cache=1. That is g_mig_bc_miss; kgstats also samples the process-global insert
// tickers (BLOCK_CACHE_DATA_ADD / DATA_BYTES_INSERT) as the cross-check.
static std::atomic<uint64_t> g_mig_bc_miss{0};
// ===== [echo-ablation] --echo_get=N (bytes): OP_GET answers a canned N-byte value WITHOUT touching
// the engine — parsing and the 3-write response path stay identical. The ceiling delta vs a normal
// run isolates the DB::Get term of the per-op cost (1/ceiling_normal - 1/ceiling_echo). Default 0 =
// off, hot path byte-identical. DIAGNOSTIC ONLY — never a measurement arm for the paper's curves.
static uint32_t g_echo_get = 0;
static std::string g_echo_val;

// ===== [stopgo §26] foreground pause gate (OP_PAUSE/OP_RESUME, MIG_MODE=stopgo) =====
// Gated by --stopgo=1 (default 0): when OFF the per-op cost is ONE plain bool test and the wire
// behavior is unchanged (OP_PAUSE/OP_RESUME answer st=1 = refused) — live/baseline bit-identical.
// When ON, OP_PAUSE blocks every SUBSEQUENT foreground op (OP_PUT/OP_SCAN/OP_GET) at the dispatch
// point until OP_RESUME (ops PEND, never dropped); the pause ack is sent only after the in-flight
// foreground ops drained. OP_MIG_* and the src->dst data plane are NEVER gated (gating them would
// deadlock the migration: EXPORT's data conn lands on a paused dst). The conn that sent OP_PAUSE
// is privileged — its own later ops bypass the gate — so the coordinator's catch-up re-PUTs pass.
// [stopgo scope 2026-09-09, design §26.5] --stopgo_scope=all|write (default all = the above).
// scope=write gates OP_PUT ONLY: GET/SCAN keep being served by a paused server for the whole
// window — the "freeze with a read lock" form of stop-and-copy (Slacker EDBT'12 / NetMigrate §2.2).
// Consistency-safe for both families (no client write is applied or acked while paused, and
// reads never allocate a seqno, so relink's GSN ordering and the baselines' snapshot+drain
// argument hold unchanged); the pause-drain/parked counters then count PUTs only. Consequence
// to remember when reading numbers: the export now runs UNDER read load (HDFS reads, CPU, and
// the block cache it pollutes), so scope=write windows are not comparable with scope=all ones.
static bool g_stopgo_enabled = false;       // --stopgo=1
static bool g_stopgo_gate_reads = true;     // --stopgo_scope=all (true) | write (false)
static std::atomic<bool> g_paused{false};
static std::mutex g_pause_mu;
static std::condition_variable g_pause_cv;
static std::atomic<long> g_fg_inflight{0};  // foreground ops currently executing
static std::atomic<long> g_fg_parked{0};    // conn threads parked at the gate (observability)
// Dekker-style admission: inflight++ BEFORE the paused check (both seq_cst) pairs with the pauser's
// paused=true store before its inflight read — an op either parks or is counted, so the OP_PAUSE
// drain can never miss one (no op slips through after the pause ack).
static void PauseAdmit() {
  g_fg_inflight.fetch_add(1, std::memory_order_seq_cst);
  if (g_paused.load(std::memory_order_seq_cst)) {
    g_fg_inflight.fetch_sub(1, std::memory_order_seq_cst);
    g_fg_parked.fetch_add(1, std::memory_order_seq_cst);
    std::unique_lock<std::mutex> lk(g_pause_mu);
    g_pause_cv.wait(lk, [] { return !g_paused.load(std::memory_order_seq_cst); });
    g_fg_parked.fetch_sub(1, std::memory_order_seq_cst);
    g_fg_inflight.fetch_add(1, std::memory_order_seq_cst);
    // no paused re-check: a single coordinator never re-pauses mid-op, and even if it did the
    // next drain would simply wait for this op — semantics unchanged.
  }
}
static void PauseRelease() { g_fg_inflight.fetch_sub(1, std::memory_order_seq_cst); }
// [stopgo lift-stall 2026-10-22] --stopgo_lift_stall=1 (default 0: nothing below runs, byte-identical). When a
// migration is commanded, the writes already inside RocksDB must not wait for the write stall; they all go into the
// memtable. OP_PAUSE closes the gate, waits kLiftGraceMs for the in-flight foreground ops as before,
// and if some are still inside (write-delayed in DBImpl::DelayWrite or write-stopped) it raises the stall triggers through
// SetOptions. DelayWrite re-checks NeedsDelay() every ~1 ms and SetOptions signals bg_cv_ for stopped writers, so those PUTs land
// in the memtable before the export captures it (cluster A 10:90: the drain waited 14.3 s, and 60 s + watchdog at 72k). Only
// the writers already inside pass: the gate is closed, so no new load gets through. OP_RESUME restores the saved values.
static bool g_stopgo_lift_stall = false;
static std::mutex g_lift_mu;
static rocksdb::DB* g_lift_db = nullptr;                          // the DB whose triggers are lifted (nullptr = none)
static std::unordered_map<std::string, std::string> g_lift_saved;  // option -> value before the lift
static constexpr int kLiftGraceMs = 200;
// [lift-at-arm 2026-10-23] `when` names the caller in the log line: the OP_PAUSE drain ("after 200 ms", the line as before) or
// OP_STOPGO_LIFT (31), which the copy baselines send at the arm, before their put-pipeline quiesce. A second call is a no-op.
static void StallLift(rocksdb::DB* db, long inflight, const char* when) {
  std::lock_guard<std::mutex> lk(g_lift_mu);
  if (db == nullptr || g_lift_db != nullptr) return;
  const rocksdb::Options o = db->GetOptions();
  g_lift_saved = {{"level0_slowdown_writes_trigger", std::to_string(o.level0_slowdown_writes_trigger)},
                  {"level0_stop_writes_trigger", std::to_string(o.level0_stop_writes_trigger)},
                  {"soft_pending_compaction_bytes_limit", std::to_string(o.soft_pending_compaction_bytes_limit)},
                  {"hard_pending_compaction_bytes_limit", std::to_string(o.hard_pending_compaction_bytes_limit)}};
  const rocksdb::Status st = db->SetOptions({{"level0_slowdown_writes_trigger", "1000000"},
                                             {"level0_stop_writes_trigger", "1000000"},
                                             {"soft_pending_compaction_bytes_limit", "0"},
                                             {"hard_pending_compaction_bytes_limit", "0"}});
  if (st.ok()) g_lift_db = db;
  fprintf(stderr, "[stopgo] lift-stall: %ld in-flight fg op(s) %s -> stall triggers lifted (saved l0 %s/%s, pcb %s/%s): %s\n",
          inflight, when, g_lift_saved["level0_slowdown_writes_trigger"].c_str(),
          g_lift_saved["level0_stop_writes_trigger"].c_str(), g_lift_saved["soft_pending_compaction_bytes_limit"].c_str(),
          g_lift_saved["hard_pending_compaction_bytes_limit"].c_str(), st.ToString().c_str());
  fflush(stderr);
}
static void StallRestore() {
  std::lock_guard<std::mutex> lk(g_lift_mu);
  if (g_lift_db == nullptr) return;
  const rocksdb::Status st = g_lift_db->SetOptions(g_lift_saved);
  fprintf(stderr, "[stopgo] lift-stall: triggers restored: %s\n", st.ToString().c_str()); fflush(stderr);
  g_lift_db = nullptr;
}
// [live dst lift 2026-11-02] see g_live_dst_lift: idempotent (StallLift is a no-op while a lift is active)
static void LiveLandingLift(rocksdb::DB* db) {
  if (g_live_dst_lift) StallLift(db, 0, "at the live landing (copied data arriving; restored at the flip)");
}

static void PauseResume(const char* why) {
  { std::lock_guard<std::mutex> lk(g_pause_mu);  // store under the lock => no lost cv wakeup
    g_paused.store(false, std::memory_order_seq_cst); }
  if (g_stopgo_lift_stall) StallRestore();   // [lift-stall] before the parked ops run again
  g_pause_cv.notify_all();
  fprintf(stderr, "[stopgo] RESUMED (%s)\n", why); fflush(stderr);
#ifdef MIGAGENT_LIB
  if (g_migagent_lib) MigagentOnResume(why);   // [migagent] host hook: OP_RESUME and the pause-owner-died auto-resume alike
#endif
}

// --- ownership (plan §2.3): this shard's identity + migration deltas → Owned(key) ---
static int g_my_index = 0, g_n = 1; static uint64_t g_ks = 1; static bool g_is_hash = false;
static uint64_t g_l0_bucket_count = 0;  // [BucketLSM] >1 on G5/relink shards; gates bucketed paths

// ───────────────────────────────────────────────────────────────────────────
// [migphase] Per-phase migration timing. Every mechanism (iter / sst / sst_all /
// relink) is decomposed into the SAME phase vocabulary so the strategies can be
// drawn on one x=time axis with labelled segments:
//   P0_*   arm      — pin / snapshot / seqno preallocation (near-zero-width markers)
//   P1_*   extract  — produce the records/bytes to move, on src
//                     [memtable block 2026-09-24] relink: P1_memtable_block = memtable walk + block
//                     build + copy into the staging slot (bytes = data_size, items = keys)
//   P2_*   transfer — move them over the network
//                     relink: P2_memtable_rdma (src: Connect + RDMA WRITEs + done; bytes = data +
//                     offsets, items = WRs) / P2_memtable_recv (dst: header -> done)
//   P3a_*  install-data / P3b_* install-meta — admit them at dst
//                     relink: P3a_install_memtable (dst: DB::InstallExternalMemTable)
//   P5_*   commit   — src drop / ownership change
//                     relink: P5_memtable_flushed (dst, async: install -> the block's release
//                     callback after its L0 flush; bytes = L0 data+index+filter when traced)
// Each event carries its own duration AND bytes/items, so the figure gets both a
// time lane and a byte-touch lane. Events go to an in-memory vector (64B each) and
// are flushed ONCE per connection — never per-record file I/O. The 50k-payload iter
// path therefore pays 2 steady_clock reads + 1 push_back per payload (~100 ns each,
// i.e. ~10 ms total across a 259 s export).
// Observational only, and gated by trace_phase: with trace_phase=0 every PhaseAdd
// returns on the first branch, so the code path is the pre-instrumentation one
// (isolation invariant — baselines stay bit-identical).

// [bottommost-trigger] Migration exports are the ONLY snapshot takers in this system, and
// releasing the DB's last snapshot arms RocksDB's bottommost seqno-zeroing sweep — on our
// large static datasets that marks the entire bottom level for rewrite (measured: 16KB row,
// 244 BottommostFiles compactions from the migration minute to run end, src GET 12.5→26.9ms,
// net −8.5%). Routing every migration snapshot through GetSnapshotNoBottommostTrigger() keeps
// the release from arming the sweep. DEFAULT ON since the A/B verified it (0820_c16k_2:
// sweep 0 compactions, src svc 12.2ms, steady −8.5% → +119.5%); set MIG_SNAP_NOTRIGGER=0
// to reproduce the old behavior (the sweep-armed control).
static const rocksdb::Snapshot* MigSnapshot(rocksdb::DB* db) {
  static const bool no_trig = [] {
    const char* e = getenv("MIG_SNAP_NOTRIGGER");
    return e == nullptr || atoi(e) != 0;
  }();
  return no_trig ? RootDB(db)->GetSnapshotNoBottommostTrigger() : db->GetSnapshot();
}

// [hdfs-io-stats] defined in CaaS-LSM plugin/hdfs/env_hdfs_impl.cc (linked via librocksdb);
// declared here because plugin headers aren't on the include path.
namespace rocksdb {
#ifdef MIGAGENT_LIB
// [migagent] weak: a WITH_HDFS=OFF fork (local tests) has no plugin; only StatsDumper calls it and the
// library never starts StatsDumper, so an unresolved weak reference must not fail dlopen(RTLD_NOW).
void GetHdfsIoBytes(uint64_t* rd, uint64_t* wr) __attribute__((weak));
#else
void GetHdfsIoBytes(uint64_t* rd, uint64_t* wr);
#endif
}

struct PhaseEvt {
  const char* mech;   // iter | sst | sst_all | relink
  const char* role;   // src | dst
  const char* phase;  // P1_iterate | P2_write | ...
  uint64_t seq;       // instance index (payload #, file #, ...)
  uint64_t t0_us;     // start, microseconds since process phase-epoch
  uint64_t dur_us;
  uint64_t bytes;
  uint64_t items;
};
static bool g_trace_phase = false;
static std::string g_phase_csv;
static std::mutex g_phase_mu;
static std::vector<PhaseEvt> g_phase_evts;
static std::chrono::steady_clock::time_point g_phase_t0;  // phase-epoch (steady)
static long long g_phase_epoch_ms = 0;                    // the same instant, wall clock

static inline uint64_t PhaseNowUs() {
  return (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::steady_clock::now() - g_phase_t0)
      .count();
}
// Record [t0_us, now). Caller takes t0_us with PhaseNowUs() right before the work.
static inline void PhaseAdd(const char* mech, const char* role, const char* phase,
                            uint64_t seq, uint64_t t0_us, uint64_t bytes,
                            uint64_t items) {
  if (!g_trace_phase) return;
  uint64_t now = PhaseNowUs();
  std::lock_guard<std::mutex> g(g_phase_mu);
  if (g_phase_evts.size() < ((size_t)4 << 20))  // 4M evt runaway guard (~256 MB)
    g_phase_evts.push_back({mech, role, phase, seq, t0_us, now - t0_us, bytes, items});
}
// [copy rdma 2026-09-24] The same row with an EXPLICIT duration: the summed rows (src P2_stage /
// P2_credit_wait, dst P3a_write_once under MIG_COPY_TRANSPORT=rdma) accumulate several sub-intervals
// of one file/batch and land as one row. Only referenced from the verbs code.
[[maybe_unused]] static inline void PhaseAddDur(const char* mech, const char* role, const char* phase,
                                                uint64_t seq, uint64_t t0_us, uint64_t dur_us,
                                                uint64_t bytes, uint64_t items) {
  if (!g_trace_phase) return;
  std::lock_guard<std::mutex> g(g_phase_mu);
  if (g_phase_evts.size() < ((size_t)4 << 20))
    g_phase_evts.push_back({mech, role, phase, seq, t0_us, dur_us, bytes, items});
}
// Append + clear. Called on every migration-carrying return path so a FAILED export
// still lands its rows (that is exactly the case we most need to see).
static std::mutex g_phase_io_mu;   // serializes the append itself (thread-per-conn: the coordinator's
                                   // SETOWN conn and the export conn can close at nearly the same
                                   // instant, and two ofstreams appending to one file interleave
                                   // mid-LINE, which silently corrupts rows rather than losing them)
static void PhaseFlush() {
  if (!g_trace_phase) return;
  std::vector<PhaseEvt> v;
  { std::lock_guard<std::mutex> g(g_phase_mu); v.swap(g_phase_evts); }
  if (v.empty()) return;
  std::lock_guard<std::mutex> gio(g_phase_io_mu);
  std::ofstream o(g_phase_csv, std::ios::app);
  if (!o) return;
  for (const auto& e : v)
    o << (g_phase_epoch_ms + (long long)(e.t0_us / 1000)) << "," << g_my_index << ","
      << e.role << "," << e.mech << "," << e.phase << "," << e.seq << "," << e.t0_us
      << "," << e.dur_us << "," << e.bytes << "," << e.items << "\n";
  o.flush();
}
static uint64_t H64(uint64_t x) {  // splitmix64 — must match userclient router.h Hash64
  x += 0x9e3779b97f4a7c15ull;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}
static int DefaultOwner(uint64_t key) {  // must match router.h ShardForKey
#ifdef MIGAGENT_LIB
  // [migagent] one agent = one shard with no global key->shard map: every key is this shard's unless a
  // SETOWN delta says otherwise (the host decides routing; Retained()/Owned() only see the deltas).
  if (g_migagent_lib) return g_my_index;
#endif
  if (g_is_hash) return (int)(H64(key) % (uint64_t)g_n);
  uint64_t s = (uint64_t)((__uint128_t)key * (uint64_t)g_n / g_ks);
  return s >= (uint64_t)g_n ? g_n - 1 : (int)s;
}

static MigrationOwnership g_ownership;
// is `key` owned by THIS shard? default slice, overridden by migration deltas (last wins).
static bool Owned(uint64_t key) { return g_ownership.Owned(key, DefaultOwner(key) == g_my_index); }
// [double-read copies 2026-10-30] a client PUT at this shard: recorded as dirty while its group's import is pinned (see
// g_import_dirty_guard); the plain Put otherwise. Lock + insert + Put stay together so a concurrent copied version of the
// same key (MigApplyKvBatch, same stripe lock) either sees the record and skips, or lands before this write.
static rocksdb::Status DstPutGuarded(rocksdb::DB* db, const rocksdb::WriteOptions& wo, uint64_t key, const std::string& val) {
  if (g_import_dirty_guard && g_ownership.HasImports() && g_ownership.Importing(key)) {
    const int st = ImpDirtyStripe(key);
    std::lock_guard<std::mutex> lk(g_imp_dirty_mu[st]);
    if (g_imp_dirty[st].insert(key).second) g_imp_dirty_recorded.fetch_add(1, std::memory_order_relaxed);
    return db->Put(wo, EncKey(key), val);
  }
  return db->Put(wo, EncKey(key), val);
}
static void OwnDelta(const MigGroup& g, bool owned) {   // SETOWN: copy-on-write append
  g_ownership.SetOwned(g, owned);
}

// Incoming data (copies AND relink) must survive compaction from PREPARE until SETOWN makes it
// visible to ownership-filtered reads. [own-before-add 2026-10-10] OP_MIG_PREPARE is now the first
// wire op of every mechanism, so Retained() is true for the group before its first byte arrives --
// the dst's register call schedules LOCAL compactions (GSN-bearing inputs) through this filter.
// [OMG design] Shard-mixed SSTs (docs/DESIGN.md §3): every compaction of this instance drops the keys it does not own.
class OwnershipFilter : public rocksdb::CompactionFilter {
 public:
  const char* Name() const override { return "OwnershipFilter"; }
  bool Filter(int level, const rocksdb::Slice& key, const rocksdb::Slice&, std::string*,
              bool*) const override {
    const uint64_t k = DecKey(key);
    const bool def = DefaultOwner(k) == g_my_index;
    const bool drop = !g_ownership.Retained(k, def);
    static const bool ft_cell = std::getenv("FT_CRASH_FILE") != nullptr;   // g_ft_mode / FtEpochMs are defined further down
    if (drop && ft_cell) {   // [ft diag 2026-11-05] smoke 1105_ftss_5: a dst compaction dropped every relinked key under a live import pin
      static std::atomic<uint64_t> n{0};
      const uint64_t c = n.fetch_add(1, std::memory_order_relaxed) + 1;
      if (c == 1 || c % 50000 == 0)
        fprintf(stderr, "[ownfilter] drop #%llu level=%d key=%llu default_owner=%d me=%d owned=%d importing=%d has_imports=%d epoch_ms=%lld\n",
                (unsigned long long)c, level, (unsigned long long)k, DefaultOwner(k), g_my_index, g_ownership.Owned(k, def) ? 1 : 0,
                g_ownership.Importing(k) ? 1 : 0, g_ownership.HasImports() ? 1 : 0,
                (long long)std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    }
    return drop;
  }
};

// read a group spec from a socket: [kind(1)] kind=0:[lo8][hi8] kind=1:[B8][n4][bucket8×n]
static bool ReadGroup(int fd, MigGroup* g) {
  uint8_t kind; if (!ReadN(fd, &kind, 1)) return false;
  if (kind == 0) { g->is_range = true; return ReadN(fd, &g->lo, 8) && ReadN(fd, &g->hi, 8); }
  g->is_range = false;
  uint32_t n; if (!ReadN(fd, &g->B, 8) || !ReadN(fd, &n, 4)) return false;
  g->buckets.resize(n);
  for (uint32_t i = 0; i < n; i++) if (!ReadN(fd, &g->buckets[i], 8)) return false;
  std::sort(g->buckets.begin(), g->buckets.end());
  return true;
}

// Outbound connect (src → dst data plane). Returns -1 on failure (server never exits).
static int ConnectToShard(const std::string& host, int port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  int nd = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
  sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port);
  if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) { close(fd); return -1; }
  if (connect(fd, (sockaddr*)&a, sizeof(a)) < 0) { close(fd); return -1; }
#ifdef MIGAGENT_LIB
  if (g_migagent_lib) {   // [migagent review 2026-10-20] a stalled peer must not pin a host thread forever
    static const int to_s = [] { const char* e = getenv("MIGAGENT_IO_TIMEOUT_S"); const int v = e ? atoi(e) : 600;
                                 return v > 0 ? v : 600; }();
    timeval tv{to_s, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  }
#endif
  return fd;
}

// ============================ [cache-handoff] =================================
// relink moves data by reference, so the destination starts with a stone-cold
// block cache: at 128B the service resumes at 21% of steady for ~60s while 4KB
// misses (14ms HDFS RTT each) re-warm what the SOURCE already holds in DRAM.
// MIG_WARMUP=1: right after the relink export, the src streams the moved files'
// hot blocks straight out of its block cache to the dst (CacheDumper filtered to
// the relinked files), and the dst installs them into its primary cache. Valid
// because the physical files are unchanged => cache keys (derived from ids
// embedded in the file at creation) are identical on both sides. Bytes shipped
// = hot set only (<= src cache), over the CN-CN link — shared HDFS untouched.
// Selection is src-cache-resident-ness = the LRU's own popularity estimate, so
// this stays correct when a future config has moved-set >> dst cache.
static std::shared_ptr<rocksdb::Cache> g_block_cache;   // set at DB open
static rocksdb::BlockBasedTableOptions g_bbt_opts;      // loader needs table opts
// A bounded source dispatcher below serializes outgoing warmups. Destination
// workers use a non-blocking admission mutex so concurrent senders receive
// backpressure instead of accumulating sleeping connection threads.
static std::mutex g_cache_handoff_dst_mu;
static std::mutex g_table_cache_handoff_dst_mu;

// Wire/allocation limits shared by the table-cache sender and receiver. Exact
// TableReader metadata normally has only a handful of ranges and a short path;
// these generous hard caps make malformed/extreme streams fail predictably.
static constexpr uint32_t kTableWarmupMaxPathBytes = 1u << 20;
static constexpr uint32_t kTableWarmupMaxRangesPerEntry = 1u << 16;
static constexpr uint64_t kTableWarmupMaxEntries = 1u << 20;
// [cache policy 2026-09-20] ONE knob names the ablation arm, so a run can never silently mix
// cells. The old scheme was a pile of independent env gates whose defaults disagreed across the
// harness (MIG_WARMUP defaulted OFF in this server but run/ycsb_e_stopgo_sweep.sh forced it ON),
// which is how the existing stop-and-go figure set ended up containing both warm-on and warm-off
// cells. The arm name is printed in the banner and is monotone: each level includes the ones
// below it.
//   MIG_CACHE_POLICY=none        baseline 1. NO cache or metadata state is transferred at all.
//                                The dst resumes with an empty table cache and an empty block
//                                cache and opens/reads everything itself, lazily.
//   MIG_CACHE_POLICY=meta        + ship the six per-file table stats (48 B/file, the
//                                --relink_ship_meta payload) so the dst skips a properties read.
//   MIG_CACHE_POLICY=meta_table  + asynchronously ship source-resident TableReader metadata and
//                                admit the dst resident+incoming union by current LSM level.
//   MIG_CACHE_POLICY=full        + block-cache data-block handoff (the CacheDumper path below).
// Default is 'full' (our policy). Baselines are unaffected either way: G0/G1/G2 never reach the
// relink export path, so none of this is on their code path.
// Legacy: if MIG_CACHE_POLICY is unset, MIG_WARMUP=1 still selects 'full' and MIG_WARMUP=0
// selects 'meta', matching what those runs actually did.
enum MigCachePolicy {
  MIG_CP_NONE = 0,
  MIG_CP_META = 1,
  MIG_CP_META_TABLE = 2,
  MIG_CP_FULL = 3,
};
static MigCachePolicy MigCachePolicyGet() {
  static const MigCachePolicy p = [] {
    const char* e = getenv("MIG_CACHE_POLICY");
    if (e != nullptr && *e) {
      std::string s(e);
      if (s == "none") return MIG_CP_NONE;
      if (s == "meta") return MIG_CP_META;
      if (s == "meta_table") return MIG_CP_META_TABLE;
      if (s == "full") return MIG_CP_FULL;
      std::cerr << "[fatal] unknown MIG_CACHE_POLICY=" << s
                << " (none|meta|meta_table|full)\n";
      exit(1);
    }
    const char* w = getenv("MIG_WARMUP");
    if (w != nullptr && *w) return atoi(w) != 0 ? MIG_CP_FULL : MIG_CP_META;
    return MIG_CP_FULL;  // default = our policy
  }();
  return p;
}
static const char* MigCachePolicyName() {
  switch (MigCachePolicyGet()) {
    case MIG_CP_NONE: return "none";
    case MIG_CP_META: return "meta";
    case MIG_CP_META_TABLE: return "meta_table";
    case MIG_CP_FULL: return "full";
  }
  return "?";
}
// Ship the moved files' hot data blocks over the CN-CN link (the CacheDumper path).
static bool MigWarmupOn() { return MigCachePolicyGet() >= MIG_CP_FULL; }
// Ship source-resident TableReader metadata on its own asynchronous stream.
static bool MigTableWarmupOn() {
  return MigCachePolicyGet() >= MIG_CP_META_TABLE;
}
// [rdma pull 2026-09-23] Which transport carries the 'full' arm's data-block handoff (OP 20).
// Measured 2026-09-22 on the TCP push (SocketCacheDumpWriter/Reader below): ~15 us of CPU per
// 4 KiB block on BOTH nodes (lookup/lease/copy/CRC/send + decode/insert) and 200-270 MB/s on the
// 100 GbE CN-CN link (2% of it) -- a per-block fixed cost that the overloaded SOURCE pays in the
// very window it is trying to shed load. ib_read_bw between the two CNs: 4 KiB RDMA READ =
// 10.5 GB/s (2.7 M reads/s) with one RC QP and 16 outstanding, 10.57 GB/s through an implicit-ODP
// region, 11.7 GB/s at 1 MiB. So 'rdma' inverts the push: the source only catalogs its resident
// blocks (key, priority, payload address, length) and holds no-touch leases; the DESTINATION
// RDMA-READs the payloads straight out of the source's heap (registered once as an implicit ODP
// region) into a pinned pool and admits them itself. No per-block copy, CRC or send on the source.
//   MIG_CACHE_TRANSPORT=tcp   (default) the existing push, byte-identical.
//   MIG_CACHE_TRANSPORT=rdma  destination-driven pull; needs HAVE_IBVERBS on BOTH peers, else a
//                             mismatched pair runs cold with a log line (BAD_HEADER handshake).
//   MIG_CACHE_TRANSPORT=rdma_push  [ablation 2026-09-23] SOURCE-driven one-sided RDMA WRITE: the
//                             source selects exactly as the pull does (catalog + arena filter) but
//                             posts the WRITEs itself into a receive region the destination
//                             registers; the destination only admits afterwards. Same device/arena
//                             prerequisites as rdma. Why it exists: the measured pull spends only
//                             ~0.05 s of a 0.75-1.11 s handoff on the wire (99k-140k 1 KiB blocks),
//                             the rest being the destination's per-block insert (~7.5 us/block);
//                             the push moves the WR posting (~0.3 us/block) back to the source so
//                             the paper can separate "who drives the NIC" from "who admits".
//   MIG_CACHE_RDMA_MODE=selective|bulk  (rdma only) selective = the pull as shipped; bulk = the
//                             destination READs the source's WHOLE arena region in 64 MiB pieces
//                             and filters by the catalog locally (see MigCacheRdmaModeGet).
// Unknown value = fatal at startup; rdma without HAVE_IBVERBS = fatal at startup (build.sh defines
// HAVE_IBVERBS when /usr/include/infiniband/verbs.h exists and links -libverbs). Only consulted
// when the policy is 'full' (the only arm with a block stream); the table stream (OP 22) is TCP
// in both cases.
enum MigCacheTransport { MIG_CT_TCP = 0, MIG_CT_RDMA = 1, MIG_CT_RDMA_PUSH = 2 };
static constexpr int MigRdmaBuilt() {
#ifdef HAVE_IBVERBS
  return 1;
#else
  return 0;
#endif
}
static MigCacheTransport MigCacheTransportGet() {
  static const MigCacheTransport t = [] {
    const char* e = getenv("MIG_CACHE_TRANSPORT");
    if (e == nullptr || *e == '\0') return MIG_CT_TCP;
    const std::string s(e);
    if (s == "tcp") return MIG_CT_TCP;
    if (s == "rdma" || s == "rdma_push") {
      if (MigRdmaBuilt() == 0) {
        std::cerr << "[fatal] MIG_CACHE_TRANSPORT=" << s << " but this serverclient was built without "
                     "HAVE_IBVERBS (no /usr/include/infiniband/verbs.h at build time)\n";
        exit(1);
      }
      return s == "rdma" ? MIG_CT_RDMA : MIG_CT_RDMA_PUSH;
    }
    std::cerr << "[fatal] unknown MIG_CACHE_TRANSPORT=" << s << " (tcp|rdma|rdma_push)\n";
    exit(1);
  }();
  return t;
}
static const char* MigCacheTransportName() {
  switch (MigCacheTransportGet()) {
    case MIG_CT_RDMA: return "rdma";
    case MIG_CT_RDMA_PUSH: return "rdma_push";
    default: return "tcp";
  }
}
// rdma = the destination-driven READ pull only (what the OP 20 receiver must be to serve a pull
// and what the dispatcher routes to RelinkCacheHandoffRdma). RdmaAny = either verbs transport:
// what the process-wide device, the arena default and the banner's rdma tokens key on.
static bool MigCacheTransportRdma() { return MigCacheTransportGet() == MIG_CT_RDMA; }
static bool MigCacheTransportRdmaPush() { return MigCacheTransportGet() == MIG_CT_RDMA_PUSH; }
static bool MigCacheTransportRdmaAny() { return MigCacheTransportGet() != MIG_CT_TCP; }
// [push src 2026-09-27] MIG_CACHE_PUSH_SRC=arena|stage|pin: where the rdma_push SOURCE's RDMA WRITEs
// read their payload from. Design decision 2026-09-27: the PinnedArena (the block cache's allocator
// in registered memory) is out of the paper -- the block cache's memory layout must not be touched
// -- so the push needs sources that work on the glibc heap RocksDB allocates from:
//   arena (default) = today's behaviour: the WRITEs gather out of the pinned arena (lkey = the
//                     arena MR's); MIG_CACHE_ARENA / MIG_CACHE_RDMA_MEMORY rules unchanged.
//   stage           = (A) the source memcpy's the cataloged (leased) heap blocks into a 256 MiB
//                     process-lifetime registered staging region (4 x 64 MiB slots) and posts ONE
//                     WRITE per staged piece into the destination's receive region.
//   pin             = (B) per handoff the source registers the heap spans holding the cataloged
//                     blocks (one MR per /proc/self/maps VMA that holds >= 1 block) and gather-
//                     WRITEs straight out of them (zero copy on the source), then deregisters.
// stage/pin: no arena (MIG_CACHE_ARENA defaults to 0 and an explicit 1 is fatal), the destination
// always grants its receive region (grant mode 0, created at startup from cache_mb), so the ONLY
// difference between the two arms is the source mechanism. Only meaningful with
// MIG_CACHE_TRANSPORT=rdma_push: a non-arena value with another transport is fatal at startup, as
// is an unknown value (an arm must never silently run something else). Banner token push_src=.
enum MigCachePushSrc { MIG_PS_ARENA = 0, MIG_PS_STAGE = 1, MIG_PS_PIN = 2 };
static MigCachePushSrc MigCachePushSrcGet() {
  static const MigCachePushSrc v = [] {
    const char* e = getenv("MIG_CACHE_PUSH_SRC");
    if (e == nullptr || *e == '\0') return MIG_PS_ARENA;
    const std::string s(e);
    MigCachePushSrc r = MIG_PS_ARENA;
    if (s == "arena") r = MIG_PS_ARENA;
    else if (s == "stage") r = MIG_PS_STAGE;
    else if (s == "pin") r = MIG_PS_PIN;
    else {
      std::cerr << "[fatal] unknown MIG_CACHE_PUSH_SRC=" << s << " (arena|stage|pin)\n";
      exit(1);
    }
    if (r != MIG_PS_ARENA && !MigCacheTransportRdmaPush()) {
      std::cerr << "[fatal] MIG_CACHE_PUSH_SRC=" << s << " needs MIG_CACHE_TRANSPORT=rdma_push (got "
                << MigCacheTransportName() << "): it selects the rdma_push source only\n";
      exit(1);
    }
    return r;
  }();
  return v;
}
static const char* MigCachePushSrcName() {
  switch (MigCachePushSrcGet()) {
    case MIG_PS_STAGE: return "stage";
    case MIG_PS_PIN: return "pin";
    default: return "arena";
  }
}
// stage or pin: the arena-free push sources (no arena, no RegisterArena, grant mode 0).
static bool MigCachePushSrcArenaFree() { return MigCachePushSrcGet() != MIG_PS_ARENA; }
// [sst access stats 2026-10-04] MIG_CACHE_SELECT=off|file: whether the DESTINATION pre-selects, per
// source FILE, the blocks the rdma_push source may send. Why: into a FULL destination cache
// (fullcache_1003, 2 GB, mixgraph) 43-51 % of the pushed blocks were rejected at admission and the
// BOTTOM-class rejects alone walked the destination's LRU for 2.7-4.3 s (its GET p99 x2-x14
// meanwhile) -- wire, copy and insert were paid for blocks the destination could never keep. A
// block's LRU class is a rank inside ONE node's cache and says nothing across nodes; a per-SST hit
// RATE per resident byte does (rocksdb/utilities/sst_access_stats.h), and that is what is compared.
//   off  (default) today's behaviour; the wire (handshake version 3) is byte-identical.
//   file the catalog carries per-SST {fg hits, fg misses, age, resident bytes} (wire version 5);
//        the destination computes its own hit density per resident byte over its OTHER files, keeps
//        only the source files whose density beats it (the break-even of swapping one of its bytes
//        for one of the source's -- no threshold), fits their records into its per-shard free /
//        evictable room, and answers with the accepted record list in its emission order. Only
//        those records are copied, written and admitted; the rest are never touched.
// file is valid only with MIG_CACHE_TRANSPORT=rdma_push and MIG_CACHE_PUSH_SRC=stage|pin (the
// grant-mode-0 sources: the accepted subsequence is laid out densely in the destination's receive
// region); any other combination and any unknown value are fatal at startup, as for
// MIG_CACHE_PUSH_SRC. Banner token select=off|file (forces the parse at startup).
// [block hit count 2026-10-06] block = the destination selects per BLOCK: every cataloged block
// carries its own hits since it entered the source cache and its age there (wire v6; the engine's
// per-entry counters, SetBlockCacheHitCounting), and the destination keeps the blocks whose hits/s
// per byte beat its own density -- no file table, no periodic reader walk (the stats thread only
// samples the hit ticker), nothing but one increment per cache hit on the GET path. The table-cache
// stream behaves as under file, with lifetime reader rates (no reader history to window over).
// Same transport constraints as file.
// [recency 2026-10-06] age = the destination merges by RECENCY, the LRU's own measure: every cataloged
// block carries "seconds since its last reference" in the source cache (wire v7; the engine's
// per-entry last-reference time) and the destination asks only for the blocks that would survive in
// its own LRU -- evicting, oldest-referenced first, only entries referenced before the block
// (InsertForCacheWarmupByRecency) -- with no density, no rate, no window and no prior. The
// flow: the source sends its pools' summary (bytes, oldest, newest), the destination decides how far
// into its own lists to evict. Same transport constraints as file / block.
enum MigCacheSelect { MIG_SEL_OFF = 0, MIG_SEL_FILE = 1, MIG_SEL_BLOCK = 2, MIG_SEL_AGE = 3 };
static MigCacheSelect MigCacheSelectGet() {
  static const MigCacheSelect v = [] {
    const char* e = getenv("MIG_CACHE_SELECT");
    if (e == nullptr || *e == '\0') return MIG_SEL_OFF;
    const std::string s(e);
    MigCacheSelect r = MIG_SEL_OFF;
    if (s == "off") r = MIG_SEL_OFF;
    else if (s == "file") r = MIG_SEL_FILE;
    else if (s == "block") r = MIG_SEL_BLOCK;
    else if (s == "age") r = MIG_SEL_AGE;
    else {
      std::cerr << "[fatal] unknown MIG_CACHE_SELECT=" << s << " (off|file|block|age)\n";
      exit(1);
    }
#ifdef MIGAGENT_LIB
    // [migagent select 2026-10-25] the library has no RDMA plane: file|block ride its tcp select stream
    // (RelinkCacheHandoffTcpSelect: catalog + table -> the destination's accept list -> only the accepted
    // payloads, same selection functions as rdma_push). age needs the recency-ordered admission
    // (InsertForCacheWarmupByRecency per shard) that path does not carry -> refused like any bad value.
    if (r == MIG_SEL_AGE) {
      std::cerr << "[fatal] MIG_CACHE_SELECT=age is not served by the library's tcp select stream (off|file|block)\n";
      exit(1);
    }
    // [migagent rdma 2026-10-26] ... or the rdma_push + stage arm, where the accept list rides the push grant exactly as
    // in the KV server (RelinkCacheHandoffRdmaPush / RdmaPushWarmupReceive, versions 5 / 6).
    if (r != MIG_SEL_OFF && MigCacheTransportRdmaAny() &&
        !(MigCacheTransportRdmaPush() && MigCachePushSrcArenaFree())) {
      std::cerr << "[fatal] MIG_CACHE_SELECT=" << s << " in the library needs MIG_CACHE_TRANSPORT=tcp or rdma_push "
                << "with MIG_CACHE_PUSH_SRC=stage (got " << MigCacheTransportName() << ")\n";
      exit(1);
    }
    return r;
#endif
    if (r != MIG_SEL_OFF && !MigCacheTransportRdmaPush()) {
      std::cerr << "[fatal] MIG_CACHE_SELECT=" << s << " needs MIG_CACHE_TRANSPORT=rdma_push (got "
                << MigCacheTransportName() << "): the accept list rides the rdma_push grant\n";
      exit(1);
    }
    if (r != MIG_SEL_OFF && !MigCachePushSrcArenaFree()) {
      std::cerr << "[fatal] MIG_CACHE_SELECT=" << s << " needs MIG_CACHE_PUSH_SRC=stage|pin (got "
                << MigCachePushSrcName() << "): the accepted records are laid out densely in the "
                   "destination's receive region (grant mode 0), which the arena source never uses\n";
      exit(1);
    }
    return r;
  }();
  return v;
}
static const char* MigCacheSelectName() {
  switch (MigCacheSelectGet()) {
    case MIG_SEL_FILE: return "file";
    case MIG_SEL_BLOCK: return "block";
    case MIG_SEL_AGE: return "age";
    default: return "off";
  }
}
// EVERY select=file behaviour -- the version-4 handshake, the file table, the accept list, the
// destination's selection, the extra log tokens -- sits behind this predicate; with it false the
// code paths, the bytes on the wire and the log lines are exactly today's.
static bool MigCacheSelectFile() { return MigCacheSelectGet() == MIG_SEL_FILE; }
static bool MigCacheSelectBlock() { return MigCacheSelectGet() == MIG_SEL_BLOCK; }
static bool MigCacheSelectAge() { return MigCacheSelectGet() == MIG_SEL_AGE; }
// file or block: the per-SST counters, the pre-drop snapshot, the table stream's rate mode, the
// redirect stamp and the hit-ticker history are shared by the two selecting modes.
static bool MigCacheSelectOn() { return MigCacheSelectGet() != MIG_SEL_OFF; }
// [sst access stats 2026-10-04] The SOURCE's per-SST counters for the relinked files, taken inside
// ExportRelink BEFORE the src drop and handed to the async block job. Why not read them in the job:
// the job runs after UnregisterFilesInPlace, and once the dropped files go obsolete PurgeObsoleteFiles
// evicts their TableReaders from the table cache (db_impl_files.cc TableCache::Evict) -- reading then
// races that eviction and reports every moved file as "no open reader" = cold, so the destination
// would accept nothing (the same trap as the 0821 property capture: capture before the drop).
// age_micros is frozen at the snapshot: after the drop the source no longer serves the range, so its
// counters stop moving anyway. taken == false = no snapshot (select=off, or the call failed: err).
struct SelStatsSnapshot {
  bool taken = false;
  std::string err;
  uint64_t now_micros = 0;                      // SstAccessStatsNowMicros at the snapshot
  std::vector<rocksdb::SstAccessStats> files;   // only the relinked files that had an open reader
};
// [rdma arena 2026-09-23] WHERE the block-cache payloads live on the SOURCE. Measured 2026-09-23
// (53<->54, 200k scattered 4 KiB blocks = 819 MB): the implicit-ODP region is unusable for the pull --
// with PREFETCH|FLUSH the pull itself takes 0.10 s but the prefetch 4.1-4.3 s (~22 us per block);
// without prefetch the first-touch NIC faults make the pull take 22 s (~110 us per block); the async
// prefetch variants return in 20-70 ms but the pull then takes 2.9-3.2 s = exactly the TCP push's
// time. Transparent huge pages behind the region change NOTHING for ODP (the cost is per touched
// range, not per page). A region registered PINNED with REMOTE_READ instead: registration 0.030-0.048 s
// for 3.3 GB when THP-backed (0.6 s with 4 KiB pages) and the pull then runs at 10.7 GB/s = 0.077 s
// for the same 200k blocks with no prefetch at all (ib_read_bw reference: 10.5 GB/s). So the cache's
// data blocks are allocated out of ONE region that is mmap'd + MADV_HUGEPAGE'd + registered pinned
// once at process start (rdma::PinnedArena, plugged in through LRUCacheOptions::memory_allocator --
// no engine change), and the destination's READs never fault and the source never prefetches.
//   MIG_CACHE_ARENA=0|1          allocate data blocks from the arena. Default: 1 when
//                                MIG_CACHE_TRANSPORT=rdma, else 0; an explicit value wins, so a G0
//                                A/B (arena on vs off, no migration, tcp/none) can measure the
//                                allocator's own cost on the baseline.
//   MIG_CACHE_ARENA_SLACK_PCT=N  region = cache_mb MiB * (100+N)/100 (default 25): the LRU charges
//                                the slot size (UsableSize is honest), so the region must hold the
//                                capacity plus size-class rounding + per-class chunk tails.
//   MIG_CACHE_ARENA_HUGE=0|1     madvise(MADV_HUGEPAGE) on the region (default 1; 0 = 4 KiB pages,
//                                the 0.6 s-registration variant, kept only for that comparison).
//   MIG_CACHE_RDMA_MEMORY=arena|odp  arena (default): the catalog skips every block whose payload is
//                                outside the arena (counted, logged as arena_skipped=N) and no
//                                prefetch is issued; odp = the previous behaviour (implicit-ODP MR
//                                over the whole address space + ibv_advise_mr prefetch), fallback.
// Unknown values are fatal at startup. None of this is on the tcp push's code path.
// [push src 2026-09-27] MIG_CACHE_PUSH_SRC=stage|pin: the default becomes 0 and an explicit 1 is
// fatal -- those arms exist to measure the push WITHOUT the arena, so one must never carry it.
static bool MigCacheArenaOn() {
  static const bool on = [] {
    const char* e = getenv("MIG_CACHE_ARENA");
    if (e == nullptr || *e == '\0') return MigCacheTransportRdmaAny() && !MigCachePushSrcArenaFree();
    const std::string s(e);
    if (s == "0") return false;
    if (s == "1") {
      if (MigCachePushSrcArenaFree()) {
        std::cerr << "[fatal] MIG_CACHE_ARENA=1 with MIG_CACHE_PUSH_SRC=" << MigCachePushSrcName()
                  << ": stage/pin are the arena-free source paths (unset MIG_CACHE_ARENA or set 0)\n";
        exit(1);
      }
      return true;
    }
    std::cerr << "[fatal] unknown MIG_CACHE_ARENA=" << s << " (0|1)\n";
    exit(1);
  }();
  return on;
}
static int MigCacheArenaSlackPct() {
  static const int pct = [] {
    const char* e = getenv("MIG_CACHE_ARENA_SLACK_PCT");
    if (e == nullptr || *e == '\0') return 25;
    char* end = nullptr;
    const long v = strtol(e, &end, 10);
    if (end == e || *end != '\0' || v < 0 || v > 1000) {
      std::cerr << "[fatal] invalid MIG_CACHE_ARENA_SLACK_PCT=" << e << " (0..1000)\n";
      exit(1);
    }
    return static_cast<int>(v);
  }();
  return pct;
}
static bool MigCacheArenaHuge() {
  static const bool huge = [] {
    const char* e = getenv("MIG_CACHE_ARENA_HUGE");
    if (e == nullptr || *e == '\0') return true;
    const std::string s(e);
    if (s == "0") return false;
    if (s == "1") return true;
    std::cerr << "[fatal] unknown MIG_CACHE_ARENA_HUGE=" << s << " (0|1)\n";
    exit(1);
  }();
  return huge;
}
enum MigCacheRdmaMemory { MIG_RM_ARENA = 0, MIG_RM_ODP = 1 };
static MigCacheRdmaMemory MigCacheRdmaMemoryGet() {
  static const MigCacheRdmaMemory m = [] {
    const char* e = getenv("MIG_CACHE_RDMA_MEMORY");
    if (e == nullptr || *e == '\0') return MIG_RM_ARENA;
    const std::string s(e);
    if (s == "arena") return MIG_RM_ARENA;
    if (s == "odp") return MIG_RM_ODP;
    std::cerr << "[fatal] unknown MIG_CACHE_RDMA_MEMORY=" << s << " (arena|odp)\n";
    exit(1);
  }();
  return m;
}
[[maybe_unused]] static const char* MigCacheRdmaMemoryName() {  // used only under HAVE_IBVERBS
  return MigCacheRdmaMemoryGet() == MIG_RM_ODP ? "odp" : "arena";
}
[[maybe_unused]] static bool MigCacheRdmaMemoryArena() { return MigCacheRdmaMemoryGet() == MIG_RM_ARENA; }
// [rdma bulk 2026-09-23] MIG_CACHE_RDMA_MODE=selective|bulk, consulted only under
// MIG_CACHE_TRANSPORT=rdma (the pull). selective (default) = the pull exactly as shipped: the
// source catalogs its resident blocks and the destination READs each one (29 B record + one WR per
// block). bulk = the source still ships the catalog (it is the filter) plus its arena's
// [base, len); the destination READs the WHOLE region with contiguous 64 MiB READs (8 in flight)
// into a staging buffer and then admits every cataloged block from staging by offset. Why: the
// selective pull already spends only ~0.05 s of 0.75-1.11 s on the wire, so the ablation question
// is whether the per-block WR/catalog machinery buys anything over shipping region_len bytes at
// the 1 MiB-READ rate (11.7 GB/s: a 2.5 GB region = ~0.22 s) and filtering at the destination,
// which is the node with spare CPU. Requires the arena (bulk over an implicit-ODP heap has no
// region to read) and is fatal with tcp/rdma_push, so a banner token rdma_mode=bulk can gate it.
enum MigCacheRdmaMode { MIG_RMODE_SELECTIVE = 0, MIG_RMODE_BULK = 1 };
static MigCacheRdmaMode MigCacheRdmaModeGet() {
  static const MigCacheRdmaMode m = [] {
    const char* e = getenv("MIG_CACHE_RDMA_MODE");
    if (e == nullptr || *e == '\0') return MIG_RMODE_SELECTIVE;
    const std::string s(e);
    if (s == "selective") return MIG_RMODE_SELECTIVE;
    if (s == "bulk") {
      if (!MigCacheTransportRdma()) {
        std::cerr << "[fatal] MIG_CACHE_RDMA_MODE=bulk needs MIG_CACHE_TRANSPORT=rdma (the pull; got "
                  << MigCacheTransportName() << ")\n";
        exit(1);
      }
      if (!MigCacheRdmaMemoryArena()) {
        std::cerr << "[fatal] MIG_CACHE_RDMA_MODE=bulk needs MIG_CACHE_RDMA_MEMORY=arena (the whole "
                     "region is what the destination reads; an implicit-ODP heap has no region)\n";
        exit(1);
      }
      return MIG_RMODE_BULK;
    }
    std::cerr << "[fatal] unknown MIG_CACHE_RDMA_MODE=" << s << " (selective|bulk)\n";
    exit(1);
  }();
  return m;
}
[[maybe_unused]] static const char* MigCacheRdmaModeName() {  // used only under HAVE_IBVERBS
  return MigCacheRdmaModeGet() == MIG_RMODE_BULK ? "bulk" : "selective";
}
[[maybe_unused]] static bool MigCacheRdmaModeBulk() { return MigCacheRdmaModeGet() == MIG_RMODE_BULK; }
// [warmup insert 2026-09-23] DESTINATION-side insertion policy for the block-cache handoff. Every
// transport (tcp stream, rdma pull, rdma_push, bulk) ends in the same per-block admission, and that
// admission -- measured 2026-09-23 on one thread -- costs 6.7-7.5 us/block = 90-95 % of a 0.9-1.3 s
// handoff (117k-163k blocks) while the RDMA wire is 0.03-0.06 s and the destination sits ~20 % busy
// on 48 cores. So the receiver now inserts in two phases with a pool of workers (each with its own
// loader + stats; the LRU's 64 shard mutexes carry the concurrency): HIGH blocks (re-hit at the
// source) first on threads_high workers, then LOW+BOTTOM on threads_bottom workers under a wall
// budget; whatever is left when the budget ends is dropped (skipped_budget on the dst line).
//   MIG_WARMUP_INSERT_THREADS=auto|N   HIGH-phase workers. auto = clamp(round(idle_cores) - reserve, 1, MAX_THREADS)
//   MIG_WARMUP_BOTTOM_THREADS=auto|N   BOTTOM-phase workers. auto = clamp((round(idle_cores) - reserve) / 4, 1, max(1, MAX_THREADS/4))
//   MIG_WARMUP_MAX_THREADS=N           [push gather 2026-09-23] the auto caps above (default 48; was a
//                                      hard-coded 16 / 4 -- MIG_WARMUP_MAX_THREADS=16 reproduces that)
//   MIG_WARMUP_GATHER_MAX=N            [push gather 2026-09-23] rdma_push: most blocks per gather-WRITE
//                                      run (default 32, 1..64); the wire uses min(this, src max_sge,
//                                      dst max_sge) -- 30 on mlx5
//   MIG_WARMUP_RESERVE_CORES=N         cores left to the service threads (default 2)
//   MIG_WARMUP_BOTTOM_BUDGET_MS=N      BOTTOM phase wall budget (default 2000; 0 = unlimited)
//   MIG_WARMUP_HIGH_BUDGET_MS=N        HIGH phase wall budget (default 0 = unlimited)
//   MIG_WARMUP_ZERO_COPY=0|1           rdma / rdma_push: land each block's RDMA bytes straight in an
//                                      arena slot (AllocateBlock from the cache's allocator) that the
//                                      cache then owns -- no malloc, no memcpy, and the warmed block
//                                      is arena-resident (shippable when this node is a source
//                                      later). Default 1; 0 = the pinned pool / receive region +
//                                      a copy into malloc, as before.
// idle_cores = host idle fraction (two /proc/stat samples 100 ms apart) x online CPUs, clamped to
// this process's affinity mask (CN_CORES taskset). Old numbers: MIG_WARMUP_INSERT_THREADS=1
// MIG_WARMUP_BOTTOM_THREADS=1 MIG_WARMUP_BOTTOM_BUDGET_MS=0 MIG_WARMUP_ZERO_COPY=0. Nothing here runs
// under MIG_CACHE_POLICY=none (no receiver is entered) and none of it is on the foreground path.
static int MigWarmupThreadsKnob(const char* name) {   // 0 = auto
  const char* e = getenv(name);
  if (e == nullptr || *e == '\0' || strcmp(e, "auto") == 0) return 0;
  char* end = nullptr;
  const long v = strtol(e, &end, 10);
  if (end == e || *end != '\0' || v < 1 || v > 64) {
    std::cerr << "[fatal] invalid " << name << "=" << e << " (auto|1..64)\n";
    exit(1);
  }
  return static_cast<int>(v);
}
static int MigWarmupIntKnob(const char* name, int def, long lo, long hi) {
  const char* e = getenv(name);
  if (e == nullptr || *e == '\0') return def;
  char* end = nullptr;
  const long v = strtol(e, &end, 10);
  if (end == e || *end != '\0' || v < lo || v > hi) {
    std::cerr << "[fatal] invalid " << name << "=" << e << " (" << lo << ".." << hi << ")\n";
    exit(1);
  }
  return static_cast<int>(v);
}
static int MigWarmupInsertThreads() {   // 0 = auto
  static const int v = MigWarmupThreadsKnob("MIG_WARMUP_INSERT_THREADS");
  return v;
}
static int MigWarmupBottomThreads() {   // 0 = auto
  static const int v = MigWarmupThreadsKnob("MIG_WARMUP_BOTTOM_THREADS");
  return v;
}
static int MigWarmupReserveCores() {
  static const int v = MigWarmupIntKnob("MIG_WARMUP_RESERVE_CORES", 2, 0, 1024);
  return v;
}
static int MigWarmupBottomBudgetMs() {
  static const int v = MigWarmupIntKnob("MIG_WARMUP_BOTTOM_BUDGET_MS", 2000, 0, 3600000);
  return v;
}
static int MigWarmupHighBudgetMs() {
  static const int v = MigWarmupIntKnob("MIG_WARMUP_HIGH_BUDGET_MS", 0, 0, 3600000);
  return v;
}
// [push gather 2026-09-23]
static int MigWarmupGatherMax() {
  static const int v = MigWarmupIntKnob("MIG_WARMUP_GATHER_MAX", 32, 1, 64);
  return v;
}
static int MigWarmupMaxThreads() {
  static const int v = MigWarmupIntKnob("MIG_WARMUP_MAX_THREADS", 48, 1, 1024);
  return v;
}
static bool MigWarmupZeroCopy() {
  static const bool on = [] {
    const char* e = getenv("MIG_WARMUP_ZERO_COPY");
    if (e == nullptr || *e == '\0') return true;
    const std::string s(e);
    if (s == "0") return false;
    if (s == "1") return true;
    std::cerr << "[fatal] unknown MIG_WARMUP_ZERO_COPY=" << s << " (0|1)\n";
    exit(1);
  }();
  return on;
}
static std::string MigWarmupThreadsName(int v) { return v == 0 ? std::string("auto") : std::to_string(v); }
// [memtable block 2026-09-24] The relink memtable slice ALWAYS travels as ONE sorted block, landed in
// a slot at the dst and installed as an immutable memtable (OP 23, wire.h); the old migmemt_*.sst
// extract + batch item (0) is gone and there is no SST fallback (a decline or a failure aborts the
// export loudly). The pool of pinned slots exists on BOTH CNs from startup whenever the verbs device
// opens (independent of MIG_CACHE_TRANSPORT). Knobs (all read once, like MIG_WARMUP_*):
//   MIG_MEMTABLE_TRANSPORT=rdma|tcp  [T6 2026-09-24] rdma (default) = the src stages the block in its
//                                    own pool slot and RDMA-WRITEs it into the dst's pool slot (needs
//                                    the pool on both CNs); tcp = the SAME block streamed over the
//                                    export conn (64 MiB write()s), landed in the dst's pool slot when
//                                    it has one, else a plain 2 MiB-aligned malloc -- works on a CN
//                                    without verbs, no src staging slot. Same header/done/ack/OP 24.
//   MIG_MEMTABLE_POOL_SLOTS=N        slots per node (1..16); unset = 2, or 1 when a persistent recv
//                                    region is pinned together with the arena (bulk / rdma_push
//                                    zero_copy=0; [push src 2026-09-27] NOT the arena-free
//                                    MIG_CACHE_PUSH_SRC=stage|pin, whose recv region alone leaves
//                                    room for 2), then shrunk so arena + recv + push staging + pool
//                                    <= hard RLIMIT_MEMLOCK - 256 MiB
//                                    (T1; '[memtable-block] pool budget:' line). A slot is busy from
//                                    acquire until the dst's release callback (dst) / OP 24 or the
//                                    flush timeout (src)
//   MIG_MEMTABLE_POOL_MB=N           slot DATA size in MiB (default = this server's write_buffer_mb;
//                                    1..4095, the engine rejects data_size >= 4 GiB); the slot also
//                                    carries +25 % for the offsets array. NOTE the memtable-tier
//                                    walk covers active + immutable memtables, so a whole-shard move
//                                    may carry up to max_write_buffer_number x write_buffer_mb and
//                                    then ABORTs with 'block N MB > slot M MB' -- raise this per cell
//   MIG_MEMTABLE_VERIFY=0|1          crc32c over the data on both sides, compared at the dst before
//                                    the install (default 0: RDMA is link-protected; 3 GiB ~ 2.6 s)
//   MIG_MEMTABLE_BUILD_THREADS=N    relink DBIter range/build workers (1..64; 1 = serial). Same snapshot,
//                                    disjoint key ranges, one final block. [unified port 2026-10-25] default 1 here
//                                    (the B branch 3f7b96c defaults to 16): unset = the serial walk's output, so
//                                    other runs on the shared cluster are unchanged unless they set the knob.
//   MIG_MEMTABLE_FLUSH_TIMEOUT_S=N   src keeps its staging slot until OP 24 or this many seconds
//                                    (default 600), then frees it with a loud warning
//   MIG_MEMTABLE_REQUEST_FLUSH=0|1   ExternalMemTableBlock::request_flush: 1 (default) = the dst
//                                    queues a flush of the block at install; 0 = the block waits in
//                                    the immutable list for the next memtable switch
// Banner: memtable_handoff=rdma|tcp pool=<slots>x<MB>MB|absent verify=<v> request_flush=<f>, or
// memtable_handoff=absent (transport rdma and no pool: every relink export on this node aborts).
static bool MigMemTableTransportTcp() {
  static const bool tcp = [] {
    const char* e = getenv("MIG_MEMTABLE_TRANSPORT");
#ifdef MIGAGENT_LIB
    if (e == nullptr || *e == '\0') return true;    // [migagent review 2026-10-20] library default = tcp (no setenv into the host's environment)
#else
    if (e == nullptr || *e == '\0') return false;
#endif
    const std::string s(e);
    if (s == "rdma") return false;
    if (s == "tcp") return true;
    std::cerr << "[fatal] unknown MIG_MEMTABLE_TRANSPORT=" << s << " (rdma|tcp)\n";
    exit(1);
  }();
  return tcp;
}
static const char* MigMemTableTransportName() { return MigMemTableTransportTcp() ? "tcp" : "rdma"; }
static size_t MigMemTableBuildThreads() {
  static const size_t v = static_cast<size_t>(
      MigWarmupIntKnob("MIG_MEMTABLE_BUILD_THREADS", 1, 1, 64));
  return v;
}
// 0 = unset (main() resolves the default from the memlock budget, T1); 1..16 = explicit, always wins.
[[maybe_unused]] static int MigMemTablePoolSlotsKnob() {
  static const int v = MigWarmupIntKnob("MIG_MEMTABLE_POOL_SLOTS", 0, 1, 16);
  return v;
}
[[maybe_unused]] static size_t MigMemTablePoolMb(size_t def_write_buffer_mb) {  // first call fixes the default
  static const size_t v = static_cast<size_t>(MigWarmupIntKnob(
      "MIG_MEMTABLE_POOL_MB", static_cast<int>(std::min<size_t>(def_write_buffer_mb, 4095)), 1, 4095));
  return v;
}
[[maybe_unused]] static bool MigMemTableVerify() {
  static const bool on = MigWarmupIntKnob("MIG_MEMTABLE_VERIFY", 0, 0, 1) != 0;
  return on;
}
[[maybe_unused]] static int MigMemTableFlushTimeoutS() {
  static const int v = MigWarmupIntKnob("MIG_MEMTABLE_FLUSH_TIMEOUT_S", 600, 1, 86400);
  return v;
}
[[maybe_unused]] static bool MigMemTableRequestFlush() {
  static const bool on = MigWarmupIntKnob("MIG_MEMTABLE_REQUEST_FLUSH", 1, 0, 1) != 0;
  return on;
}
// [copy rdma 2026-09-24] MIG_COPY_TRANSPORT=tcp|rdma: the DATA path of the copy-based baselines --
// key iteration (XFER_ITER, OP 7) and SST shipping (XFER_SST_ALL_1W / XFER_SST_MERGED through
// ShipSstDirect, OP 16). tcp (default, unset) = today's socket stream, every statement unchanged.
// rdma = the src stages each 64 MiB SST piece / KV batch in pinned memory and one-sided RDMA-WRITEs
// it into a pinned landing ring the dst registered once at startup; the export conn stays the control
// plane (OP 25 session open, per-piece frames, 1 B credits, OP 26/27; wire.h). No tcp fallback: a
// decline or failure -> '[copy-rdma] src: ABORT ...' and the export returns false (coordinator:
// ABORTING migration). XFER_SST (G2/G4), sst_all_legacy and relink stay tcp under either value.
// rdma on a build without HAVE_IBVERBS is fatal at startup (the banner token forces the parse).
// Knobs (all read once):
//   MIG_COPY_RDMA_SST_SLOTS=N     dst SST landing ring slots (default 8, 2..64); slot = 64 MiB = piece
//   MIG_COPY_RDMA_SST_INFLIGHT=N  src WRITEs in flight = src staging slots (default 4, 1..64; must be
//                                 <= SST_SLOTS and <= kRdmaPushWindow)
//   MIG_COPY_RDMA_KV_SLOTS=N      dst KV ring slots (default 64, 2..1024)
//   MIG_COPY_RDMA_KV_SLOT_KB=N    KV slot bytes (default 1024 KiB, 256..65536); one batch =
//                                 batch_kb*1024 + 12 + value bytes must fit, else the src ABORTs
//   MIG_COPY_RDMA_VERIFY=0|1      crc32c per piece/batch carried in the frame, checked at the dst
//                                 before Append/Put (default 0: RDMA is link-protected)
// Ring = [sst slots][kv slots][src SST staging INFLIGHT x 64 MiB][src KV staging 1 slot], one region on
// every CN under rdma (each CN is a source or a destination), memlock-budgeted like the memtable pool
// ('[copy-rdma] ring budget:' line: the DEFAULT geometry shrinks, explicit knobs fail loudly).
// Banner: copy_transport=tcp|rdma (+ copy_ring=sst:SxMB,kv:SxKB inflight= verify= ring_touch= ring_reg=).
static bool MigCopyTransportRdma() {
  static const bool on = [] {
    const char* e = getenv("MIG_COPY_TRANSPORT");
    if (e == nullptr || *e == '\0') return false;
    const std::string s(e);
    if (s == "tcp") return false;
    if (s == "rdma") {
      if (MigRdmaBuilt() == 0) {
        std::cerr << "[fatal] MIG_COPY_TRANSPORT=rdma but this serverclient was built without "
                     "HAVE_IBVERBS (no /usr/include/infiniband/verbs.h at build time)\n";
        exit(1);
      }
      return true;
    }
    std::cerr << "[fatal] unknown MIG_COPY_TRANSPORT=" << s << " (tcp|rdma)\n";
    exit(1);
  }();
  return on;
}
static const char* MigCopyTransportName() { return MigCopyTransportRdma() ? "rdma" : "tcp"; }
[[maybe_unused]] static int MigCopyRdmaSstSlots() {
  static const int v = MigWarmupIntKnob("MIG_COPY_RDMA_SST_SLOTS", 8, 2, 64);
  return v;
}
[[maybe_unused]] static int MigCopyRdmaSstInflight() {
  static const int v = MigWarmupIntKnob("MIG_COPY_RDMA_SST_INFLIGHT", 4, 1, 64);
  return v;
}
[[maybe_unused]] static int MigCopyRdmaKvSlots() {
  static const int v = MigWarmupIntKnob("MIG_COPY_RDMA_KV_SLOTS", 64, 2, 1024);
  return v;
}
[[maybe_unused]] static int MigCopyRdmaKvSlotKb() {
  static const int v = MigWarmupIntKnob("MIG_COPY_RDMA_KV_SLOT_KB", 1024, 256, 65536);
  return v;
}
[[maybe_unused]] static bool MigCopyRdmaVerify() {
  static const bool on = MigWarmupIntKnob("MIG_COPY_RDMA_VERIFY", 0, 0, 1) != 0;
  return on;
}
// [copy rdma fix F3 2026-09-24] MIG_COPY_RDMA_IO_TIMEOUT_S (default 120, 1..86400): per-message
// inactivity bound on every control-plane read/write of a copy-rdma session (OP 25 handshake, OP
// 26/27 headers, piece/batch frames, credits, final [st]) AND the CQ stuck guard (a posted WRITE
// without a completion). The side that times out tears down its socket + QP and logs a
// '[copy-rdma] ... timeout' line; the export fails (no retry). Not applied to the op-byte read
// between messages (the src legitimately extracts for minutes there). 120 s > the 68 s link flaps.
[[maybe_unused]] static int MigCopyRdmaIoTimeoutS() {
  static const int v = MigWarmupIntKnob("MIG_COPY_RDMA_IO_TIMEOUT_S", 120, 1, 86400);
  return v;
}
// OP 25 reply status names (wire.h), for the decline lines on both sides.
static const char* CopyRdmaStatusName(uint8_t st) {
  switch (st) {
    case COPY_RDMA_OK: return "ok";
    case COPY_RDMA_BAD_HEADER: return "bad_header";
    case COPY_RDMA_NO_RING: return "no_ring";
    case COPY_RDMA_BUSY: return "busy";
    case COPY_RDMA_RDMA_SETUP: return "rdma_setup";
    default: return "?";
  }
}
// OP 23 reply status names (wire.h), for the decline lines on both sides.
static const char* MemTableBlockStatusName(uint8_t st) {
  switch (st) {
    case MEMTABLE_BLOCK_OK: return "ok";
    case MEMTABLE_BLOCK_BAD_HEADER: return "bad_header";
    case MEMTABLE_BLOCK_NO_POOL: return "no_pool";
    case MEMTABLE_BLOCK_BUSY: return "busy";
    case MEMTABLE_BLOCK_OVERSIZE: return "oversize";
    case MEMTABLE_BLOCK_RDMA_SETUP: return "rdma_setup";
    case MEMTABLE_BLOCK_DUP_SEQ: return "dup_seq";   // [T3 2026-09-24]
    default: return "?";
  }
}
// The process-wide arena (null when MIG_CACHE_ARENA=0 or the block cache is disabled). Created in
// main() BEFORE the block cache and handed to it as its MemoryAllocator; the rdma catalog filters on
// Contains() and kgstats samples Stats().
static std::shared_ptr<rdma::PinnedArena> g_cache_arena;
#ifdef HAVE_IBVERBS
// The process-wide verbs device (context + PD + the arena MR), opened in main() when
// MIG_CACHE_TRANSPORT=rdma; every per-handoff RdmaPeer (source and destination side) is built on it
// so the arena's rkey is the one shipped in RdmaEndpoint and the QP shares the PD the MR lives in.
static std::shared_ptr<rdma::RdmaDevice> g_rdma_dev;
#endif
// Keep each background handoff's per-entry copy bounded even if a cache contains
// an unusually large block. The warmup dumper owns at most one staging string
// at a time; this cap makes that bound explicit. Zero is deliberately rejected
// by both the sender and receiver.
static size_t MigCacheMaxEntryBytes() {
  static const size_t bytes = [] {
    constexpr uint64_t kDefaultMb = 8;
    const char *e = getenv("MIG_CACHE_MAX_ENTRY_MB");
    uint64_t mb = kDefaultMb;
    if (e != nullptr && *e != '\0') {
      char *end = nullptr;
      errno = 0;
      const unsigned long long parsed = strtoull(e, &end, 10);
      if (errno != 0 || end == e || *end != '\0' || parsed == 0 ||
          parsed > std::numeric_limits<size_t>::max() / (1u << 20)) {
        std::cerr << "[fatal] invalid MIG_CACHE_MAX_ENTRY_MB=" << e
                  << " (expected a positive integer fitting size_t)\n";
        exit(1);
      }
      mb = parsed;
    }
    return static_cast<size_t>(mb) * (1u << 20);
  }();
  return bytes;
}
// Per-socket inactivity bound for the asynchronous cache plane. It applies to
// connect, the protocol handshake, and every blocking stream read/write. A
// stalled peer therefore cannot retain the one source worker or a destination
// connection worker forever.
static int MigCacheIoTimeoutSeconds() {
  static const int seconds = [] {
    constexpr unsigned long long kDefault = 15;
    constexpr unsigned long long kMax = 3600;
    const char* e = getenv("MIG_CACHE_IO_TIMEOUT_S");
    if (e == nullptr || *e == '\0') return static_cast<int>(kDefault);
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = strtoull(e, &end, 10);
    if (errno != 0 || end == e || *end != '\0' || parsed == 0 || parsed > kMax) {
      std::cerr << "[fatal] invalid MIG_CACHE_IO_TIMEOUT_S=" << e
                << " (expected 1.." << kMax << ")\n";
      exit(1);
    }
    return static_cast<int>(parsed);
  }();
  return seconds;
}

// Absolute lifetime of one asynchronous cache transfer, including connect,
// handshake, streaming, and decode. SO_{RCV,SND}TIMEO below remains the
// shorter inactivity guard; this deadline also stops a peer that makes tiny
// periodic progress forever.
static int MigCacheTotalTimeoutSeconds() {
  static const int seconds = [] {
    constexpr unsigned long long kDefault = 300;
    constexpr unsigned long long kMax = 86400;
    const char* e = getenv("MIG_CACHE_TOTAL_TIMEOUT_S");
    if (e == nullptr || *e == '\0') return static_cast<int>(kDefault);
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = strtoull(e, &end, 10);
    if (errno != 0 || end == e || *end != '\0' || parsed == 0 ||
        parsed > kMax) {
      std::cerr << "[fatal] invalid MIG_CACHE_TOTAL_TIMEOUT_S=" << e
                << " (expected 1.." << kMax << ")\n";
      exit(1);
    }
    return static_cast<int>(parsed);
  }();
  return seconds;
}

static size_t MigBlockCacheMaxTotalBytes() {
  static const size_t bytes = [] {
    constexpr unsigned long long kDefaultMb = 4096;
    const char* e = getenv("MIG_BLOCK_CACHE_MAX_TOTAL_MB");
    unsigned long long mb = kDefaultMb;
    if (e != nullptr && *e != '\0') {
      char* end = nullptr;
      errno = 0;
      mb = strtoull(e, &end, 10);
      if (errno != 0 || end == e || *end != '\0' || mb == 0 ||
          mb > std::numeric_limits<size_t>::max() / (1u << 20)) {
        std::cerr << "[fatal] invalid MIG_BLOCK_CACHE_MAX_TOTAL_MB=" << e
                  << " (expected a positive integer fitting size_t)\n";
        exit(1);
      }
    }
    return static_cast<size_t>(mb) * (1u << 20);
  }();
  return bytes;
}

static uint64_t MigBlockCacheMaxEntries() {
  static const uint64_t entries = [] {
    constexpr unsigned long long kDefault = 4u << 20;
    const char* e = getenv("MIG_BLOCK_CACHE_MAX_ENTRIES");
    if (e == nullptr || *e == '\0') return static_cast<uint64_t>(kDefault);
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = strtoull(e, &end, 10);
    if (errno != 0 || end == e || *end != '\0' || parsed == 0) {
      std::cerr << "[fatal] invalid MIG_BLOCK_CACHE_MAX_ENTRIES=" << e
                << " (expected a positive integer)\n";
      exit(1);
    }
    return static_cast<uint64_t>(parsed);
  }();
  return entries;
}

// One transfer may run and this many may wait. Submission is try-only: a full
// queue drops optional warmup work rather than delaying migration completion.
static size_t MigCacheMaxPendingJobs() {
  static const size_t jobs = [] {
    constexpr unsigned long long kDefault = 1;
    constexpr unsigned long long kMax = 64;
    const char* e = getenv("MIG_CACHE_MAX_PENDING");
    if (e == nullptr || *e == '\0') return static_cast<size_t>(kDefault);
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = strtoull(e, &end, 10);
    if (errno != 0 || end == e || *end != '\0' || parsed == 0 || parsed > kMax) {
      std::cerr << "[fatal] invalid MIG_CACHE_MAX_PENDING=" << e
                << " (expected 1.." << kMax << ")\n";
      exit(1);
    }
    return static_cast<size_t>(parsed);
  }();
  return jobs;
}

// Receiver-side safety ceiling for the aggregate table-cache metadata held
// while the destination ranks the incoming+resident union. It is not an
// admission budget; normal admission is still exactly the table-cache capacity.
static size_t MigTableCacheMaxTotalBytes() {
  static const size_t bytes = [] {
    constexpr uint64_t kDefaultMb = 512;
    const char* e = getenv("MIG_TABLE_CACHE_MAX_TOTAL_MB");
    uint64_t mb = kDefaultMb;
    if (e != nullptr && *e != '\0') {
      char* end = nullptr;
      errno = 0;
      const unsigned long long parsed = strtoull(e, &end, 10);
      if (errno != 0 || end == e || *end != '\0' || parsed == 0 ||
          parsed > std::numeric_limits<size_t>::max() / (1u << 20)) {
        std::cerr << "[fatal] invalid MIG_TABLE_CACHE_MAX_TOTAL_MB=" << e
                  << " (expected a positive integer fitting size_t)\n";
        exit(1);
      }
      mb = parsed;
    }
    return static_cast<size_t>(mb) * (1u << 20);
  }();
  return bytes;
}

using CacheTransferDeadline = std::chrono::steady_clock::time_point;

static CacheTransferDeadline NewCacheTransferDeadline() {
  return std::chrono::steady_clock::now() +
         std::chrono::seconds(MigCacheTotalTimeoutSeconds());
}

static bool CacheTransferDeadlineExpired(
    const CacheTransferDeadline& deadline) {
  return std::chrono::steady_clock::now() >= deadline;
}

static uint64_t CacheTransferRemainingMicros(
    const CacheTransferDeadline& deadline) {
  const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
                             deadline - std::chrono::steady_clock::now())
                             .count();
  return remaining > 0 ? static_cast<uint64_t>(remaining) : 1;
}

static int CacheTransferRemainingMillis(
    const CacheTransferDeadline& deadline, int upper_bound_ms) {
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                             deadline - std::chrono::steady_clock::now())
                             .count();
  if (remaining <= 0) return 0;
  const int64_t rounded = std::min<int64_t>(
      remaining + 1, static_cast<int64_t>(upper_bound_ms));
  return static_cast<int>(rounded);
}

static bool BoundCacheSocketOperation(
    int fd, int timeout_option, const CacheTransferDeadline& deadline) {
  const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
                             deadline - std::chrono::steady_clock::now())
                             .count();
  if (remaining <= 0) {
    errno = ETIMEDOUT;
    return false;
  }
  const int64_t inactivity_micros =
      static_cast<int64_t>(MigCacheIoTimeoutSeconds()) * 1000000;
  if (remaining >= inactivity_micros) {
    return true;
  }
  timeval tv{static_cast<time_t>(remaining / 1000000),
             static_cast<suseconds_t>(remaining % 1000000)};
  return setsockopt(fd, SOL_SOCKET, timeout_option, &tv, sizeof(tv)) == 0;
}

static bool CacheReadN(int fd, void* buf, size_t n,
                       const CacheTransferDeadline& deadline) {
  char* p = static_cast<char*>(buf);
  size_t got = 0;
  while (got < n) {
    if (CacheTransferDeadlineExpired(deadline)) {
      errno = ETIMEDOUT;
      return false;
    }
    if (!BoundCacheSocketOperation(fd, SO_RCVTIMEO, deadline)) return false;
    const ssize_t r = ::read(fd, p + got, n - got);
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) return false;
    got += static_cast<size_t>(r);
  }
  return true;
}

static bool CacheWriteN(int fd, const void* buf, size_t n,
                        const CacheTransferDeadline& deadline) {
  const char* p = static_cast<const char*>(buf);
  size_t put = 0;
  while (put < n) {
    if (CacheTransferDeadlineExpired(deadline)) {
      errno = ETIMEDOUT;
      return false;
    }
    if (!BoundCacheSocketOperation(fd, SO_SNDTIMEO, deadline)) return false;
    const ssize_t r = ::write(fd, p + put, n - put);
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) return false;
    put += static_cast<size_t>(r);
  }
  return true;
}

static bool CacheWritevN(int fd, struct iovec* iov, int count,
                         const CacheTransferDeadline& deadline) {
  while (count > 0) {
    if (CacheTransferDeadlineExpired(deadline)) {
      errno = ETIMEDOUT;
      return false;
    }
    if (!BoundCacheSocketOperation(fd, SO_SNDTIMEO, deadline)) return false;
    const ssize_t r = ::writev(fd, iov, count);
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) return false;
    size_t written = static_cast<size_t>(r);
    while (written > 0 && count > 0) {
      if (written >= iov[0].iov_len) {
        written -= iov[0].iov_len;
        ++iov;
        --count;
      } else {
        iov[0].iov_base = static_cast<char*>(iov[0].iov_base) + written;
        iov[0].iov_len -= written;
        written = 0;
      }
    }
    while (count > 0 && iov[0].iov_len == 0) {
      ++iov;
      --count;
    }
  }
  return true;
}

class ScopedFd {
 public:
  explicit ScopedFd(int fd) : fd_(fd) {}
  ~ScopedFd() {
    if (fd_ >= 0) close(fd_);
  }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;

 private:
  int fd_;
};

static bool SetCacheSocketTimeouts(int fd) {
  timeval tv{MigCacheIoTimeoutSeconds(), 0};
  return setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) == 0 &&
         setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) == 0;
}

// connect(2) is not covered portably by SO_SNDTIMEO, so use a non-blocking
// connect plus poll and then restore blocking mode for CacheDumpReader/Writer.
static int ConnectToShardForCacheWarmup(
    const std::string& host, int port,
    const CacheTransferDeadline& deadline) {
  if (CacheTransferDeadlineExpired(deadline)) return -1;
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  int nd = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
  if (!SetCacheSocketTimeouts(fd)) {
    close(fd);
    return -1;
  }
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(port);
  if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) {
    close(fd);
    return -1;
  }
  const int old_flags = fcntl(fd, F_GETFL, 0);
  if (old_flags < 0 || fcntl(fd, F_SETFL, old_flags | O_NONBLOCK) < 0) {
    close(fd);
    return -1;
  }
  int rc = connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a));
  if (rc < 0 && errno == EINPROGRESS) {
    pollfd pfd{fd, POLLOUT, 0};
    do {
      const int poll_timeout_ms = CacheTransferRemainingMillis(
          deadline, MigCacheIoTimeoutSeconds() * 1000);
      if (poll_timeout_ms == 0) {
        close(fd);
        return -1;
      }
      rc = poll(&pfd, 1, poll_timeout_ms);
    } while (rc < 0 && errno == EINTR);
    if (rc > 0) {
      int socket_error = 0;
      socklen_t len = sizeof(socket_error);
      rc = getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &len);
      if (rc == 0 && socket_error != 0) {
        errno = socket_error;
        rc = -1;
      }
    } else {
      rc = -1;
    }
  }
  if (rc < 0 || fcntl(fd, F_SETFL, old_flags) < 0) {
    close(fd);
    return -1;
  }
  return fd;
}
// Ship the six per-file table stats inside the register RPC. 'none' must not send them: that
// arm is defined as transferring no cache or metadata state whatsoever, and the dst can get
// them itself now that Version::GetTableProperties honours fd.external_path.
static bool MigShipMetaOn() { return MigCachePolicyGet() >= MIG_CP_META; }

// Frame = [len(4B)][bytes]; the dump's own kFooter packet terminates the
// stream. [cache-handoff perf] Frames are COALESCED into a buffer and flushed
// in ~1 MiB writes. WriteBlock emits two frames per cached block (metadata,
// then the dump unit), and the unbuffered version turned each into two write()
// calls — 4 syscalls per 4 KiB block, two of them 4 bytes. Measured cost was
// ~18.4 us/block = 213 MiB/s, i.e. ~2% of the 11.2 GiB/s this 100GbE link
// sustains; the rate rose with block size (439 MiB/s at 512 KiB values), the
// signature of a per-block fixed cost rather than a bandwidth limit. Same
// lesson as the GET response path (see WritevN in common/wire.h). The legacy
// general dump called its writer while holding a block-cache shard lock. The
// warmup API used here no longer does: it copies one pinned entry into an owned
// encoded record, releases it, and only then computes CRC/framing and performs
// writer I/O. Coalescing is still useful for reducing network syscalls. The 1
// MiB flush threshold keeps each burst bounded while cutting syscalls ~256x at
// 4 KiB blocks. Buffered bytes own their storage and never alias a cache entry.
class SocketCacheDumpWriter : public rocksdb::CacheDumpWriter {
 public:
  SocketCacheDumpWriter(int fd, CacheTransferDeadline deadline)
      : fd_(fd), deadline_(deadline) {
    buf_.reserve(kFlushBytes + (64u << 10));
  }
  rocksdb::IOStatus WriteMetadata(const rocksdb::Slice& m) override { return Frame(m); }
  rocksdb::IOStatus WritePacket(const rocksdb::Slice& d) override { return Frame(d); }
  rocksdb::IOStatus Close() override { return Flush(); }
  uint64_t sent = 0;   // total framed bytes handed to this writer (unchanged meaning)

 private:
  static const size_t kFlushBytes = 1u << 20;
  rocksdb::IOStatus Frame(const rocksdb::Slice& d) {
    if (d.size() > std::numeric_limits<uint32_t>::max()) {
      return rocksdb::IOStatus::InvalidArgument(
          "cache-warmup frame exceeds uint32 wire limit");
    }
    uint32_t n = (uint32_t)d.size();
    // Do not copy a large encoded cache record into the coalescing buffer. The
    // CacheDumper-owned Slice remains valid until this call returns, so send
    // any buffered metadata plus [length,payload] directly in one writev.
    if (d.size() + sizeof(n) >= kFlushBytes) {
      struct iovec iov[3];
      int iov_count = 0;
      if (!buf_.empty()) {
        iov[iov_count++] = {&buf_[0], buf_.size()};
      }
      iov[iov_count++] = {&n, sizeof(n)};
      if (!d.empty()) {
        iov[iov_count++] = {const_cast<char*>(d.data()), d.size()};
      }
      sent += sizeof(n) + d.size();
      g_wu_blk_tx_bytes.fetch_add(sizeof(n) + d.size(), std::memory_order_relaxed);
      const bool ok = CacheWritevN(fd_, iov, iov_count, deadline_);
      buf_.clear();
      return ok ? rocksdb::IOStatus::OK()
                : rocksdb::IOStatus::IOError(
                      "cache-warmup direct socket write");
    }
    buf_.append(reinterpret_cast<const char*>(&n), 4);
    if (n) buf_.append(d.data(), n);
    sent += 4 + n;
    g_wu_blk_tx_bytes.fetch_add(4 + n, std::memory_order_relaxed);
    return buf_.size() >= kFlushBytes ? Flush() : rocksdb::IOStatus::OK();
  }
  rocksdb::IOStatus Flush() {
    if (buf_.empty()) return rocksdb::IOStatus::OK();
    bool ok = CacheWriteN(fd_, buf_.data(), buf_.size(), deadline_);
    buf_.clear();
    return ok ? rocksdb::IOStatus::OK()
              : rocksdb::IOStatus::IOError("cache-dump socket write");
  }
  int fd_;
  CacheTransferDeadline deadline_;
  std::string buf_;
};

class SocketCacheDumpReader : public rocksdb::CacheDumpReader {
 public:
   SocketCacheDumpReader(int fd, size_t max_packet_bytes,
                         CacheTransferDeadline deadline)
       : fd_(fd), max_packet_bytes_(max_packet_bytes), deadline_(deadline) {}
   rocksdb::IOStatus ReadMetadata(std::string *m) override {
     return Frame(m, 64);
   }
   rocksdb::IOStatus ReadPacket(std::string *d) override {
     return Frame(d, max_packet_bytes_);
   }

 private:
   rocksdb::IOStatus Frame(std::string *out, size_t max_bytes) {
     out->clear();
     uint32_t n;
     if (!CacheReadN(fd_, &n, 4, deadline_))
       return rocksdb::IOStatus::IOError("cache-dump socket read");
     if (n == 0)
       return rocksdb::IOStatus::OK(); // EOF convention: empty string
     if (n > max_bytes) {
       return rocksdb::IOStatus::Corruption(
           "cache-warmup frame exceeds destination limit");
     }
     out->resize(n);
     if (!CacheReadN(fd_, &(*out)[0], n, deadline_))
       return rocksdb::IOStatus::IOError("cache-dump socket read");
     g_wu_blk_rx_bytes.fetch_add(4 + n, std::memory_order_relaxed);
     return rocksdb::IOStatus::OK();
   }
  int fd_;
  size_t max_packet_bytes_;
  CacheTransferDeadline deadline_;
};

// =============================================================================================
// [warmup insert 2026-09-23] Parallel, priority-phased DESTINATION insertion, shared by every
// block-cache handoff receiver (tcp stream via the loader's unit sink, rdma pull, rdma_push, bulk).
// Why: the destination's single-threaded admit loop was 6.7-7.5 us/block = 90-95 % of a handoff
// (0.9-1.3 s for 117k-163k blocks) while the wire was 0.03-0.06 s and the node ~20 % busy on 48
// cores. Each worker owns a CacheDumpedLoader + CacheWarmupTransferStats (the engine's admission
// unit touches no shared mutable state beyond the cache, whose InsertForCacheWarmup takes one
// per-shard mutex; 64 shards at this capacity), so N workers spread over the shards with no
// partitioning. Phase 1 = HIGH (re-hit at the source, ~45-50 % of a catalog) on threads_high
// workers; phase 2 = LOW+BOTTOM on threads_bottom workers under MIG_WARMUP_BOTTOM_BUDGET_MS, the
// rest dropped and counted. Every item is admitted through InsertWarmupDataBlockOwned: the buffer
// is either already the block's home (zero-copy landing, an arena slot the RDMA bytes landed in)
// or is made here by one copy (bulk staging / tcp unit payload -> AllocateBlock(len, allocator)).
// Two modes: batch (Add() everything, then RunPhased()) for the one-sided transports, and streaming
// (StartStreaming(), Sink() fed by the loader's reader thread, CloseAndJoin()) for the tcp stream.
// =============================================================================================
static constexpr size_t kWarmupInsertQueueCap = 8192;   // streaming mode: items buffered ahead of the workers
// (auto thread caps: MIG_WARMUP_MAX_THREADS and MAX_THREADS/4 since 2026-09-23; were 16 / 4)
static constexpr uint64_t kWarmupInsertCheckEvery = 4096;  // deadline/budget check cadence per worker

struct WarmupItem {
  char key[16];
  uint8_t prio = 0;         // rocksdb::Cache::Priority on the wire: 0 HIGH, 1 LOW, 2 BOTTOM
  uint32_t len = 0;
  rocksdb::CacheAllocationPtr buf;   // owned mode: the block's bytes, already in their final buffer
  const char* data = nullptr;        // copy mode (buf null): the worker copies len bytes from here
  // [recency 2026-10-06] select=age: the block's last-reference time as it should read in THIS
  // cache (engine clock); 0 = admit through the class rule (InsertWarmupDataBlockOwned).
  uint64_t last_ref_us = 0;
  uint32_t shard = 0;       // its key's cache shard (WarmupInserter::SetSequentialShards)
};

struct WarmupInsertReport {
  int threads_high = 0, threads_bottom = 0;
  double idle_cores = 0.0, high_secs = 0.0, bottom_secs = 0.0;
  uint64_t skipped_budget = 0;
  int zero_copy = 0;
  uint64_t arena_slots = 0, slot_fallback = 0;
  // Appended to every dst result line right before " in %.2fs (%s/%s)"; analysis/cache_handoff_ch.py's
  // KV regex picks the nine keys up (none collides with the existing tokens).
  std::string Token() const {
    char b[320];
    snprintf(b, sizeof(b),
             " insert(threads_high=%d threads_bottom=%d idle_cores=%.1f high_secs=%.3f "
             "bottom_secs=%.3f skipped_budget=%llu zero_copy=%d arena_slots=%llu slot_fallback=%llu)",
             threads_high, threads_bottom, idle_cores < 0 ? 0.0 : idle_cores, high_secs, bottom_secs,
             (unsigned long long)skipped_budget, zero_copy, (unsigned long long)arena_slots,
             (unsigned long long)slot_fallback);
    return b;
  }
};

static void AddWarmupPriorityStats(rocksdb::CacheWarmupPriorityTransferStats* d,
                                   const rocksdb::CacheWarmupPriorityTransferStats& s) {
  d->cataloged_entries += s.cataloged_entries;
  d->data_candidates += s.data_candidates;
  d->entries_staged += s.entries_staged;
  d->entries_written += s.entries_written;
  d->entries_received += s.entries_received;
  d->entries_inserted += s.entries_inserted;
  d->entries_duplicate += s.entries_duplicate;
  d->entries_rejected_no_space += s.entries_rejected_no_space;
  d->payload_bytes += s.payload_bytes;
}
// Every field (16 top-level + the three per-priority sub-structs): the receiver sums its workers'
// stats into the ws it reports/acks. Dump-side fields stay 0 on a loader, so summing them is inert.
static void AddWarmupStats(rocksdb::CacheWarmupTransferStats* d,
                           const rocksdb::CacheWarmupTransferStats& s) {
  d->cataloged_entries += s.cataloged_entries;
  d->data_candidates += s.data_candidates;
  d->entries_staged += s.entries_staged;
  d->entries_written += s.entries_written;
  d->payload_bytes += s.payload_bytes;
  d->skipped_disappeared += s.skipped_disappeared;
  d->skipped_replaced += s.skipped_replaced;
  d->skipped_type_changed += s.skipped_type_changed;
  d->skipped_unsupported += s.skipped_unsupported;
  d->skipped_too_large += s.skipped_too_large;
  d->priority_changed_after_catalog += s.priority_changed_after_catalog;
  d->entries_received += s.entries_received;
  d->entries_inserted += s.entries_inserted;
  d->entries_duplicate += s.entries_duplicate;
  d->entries_rejected_no_space += s.entries_rejected_no_space;
  d->skipped_invalid += s.skipped_invalid;
  AddWarmupPriorityStats(&d->high, s.high);
  AddWarmupPriorityStats(&d->low, s.low);
  AddWarmupPriorityStats(&d->bottom, s.bottom);
}

// Idle cores right now: (idle+iowait) / total over two /proc/stat 'cpu' samples 100 ms apart,
// times the online CPU count, clamped to this process's affinity mask (CN_CORES taskset / cgroup
// cpusets: /proc/stat is host-wide and would otherwise count cores this process cannot run on).
// -1 when /proc/stat cannot be read (non-Linux, or a container without it).
static double IdleCoresSample() {
  auto sample = [](uint64_t* idle, uint64_t* total) -> bool {
    std::ifstream f("/proc/stat");
    std::string tag;
    if (!f || !(f >> tag) || tag != "cpu") return false;
    uint64_t v[10] = {0};
    int n = 0;
    while (n < 10 && (f >> v[n])) n++;
    if (n < 4) return false;
    *idle = v[3] + (n > 4 ? v[4] : 0);   // idle + iowait
    uint64_t t = 0;
    for (int i = 0; i < n; i++) t += v[i];
    *total = t;
    return true;
  };
  uint64_t i0 = 0, t0 = 0, i1 = 0, t1 = 0;
  if (!sample(&i0, &t0)) return -1.0;
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  if (!sample(&i1, &t1) || t1 <= t0) return -1.0;
  const double frac = static_cast<double>(i1 - i0) / static_cast<double>(t1 - t0);
  long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
  if (ncpu < 1) ncpu = 1;
  double cores = frac * static_cast<double>(ncpu);
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);
  if (sched_getaffinity(0, sizeof(set), &set) == 0) {
    const int allowed = CPU_COUNT(&set);
    if (allowed > 0 && cores > allowed) cores = allowed;
  }
#endif
  return cores;
}

// [warmup insert review 2026-09-23] The 100 ms sample must not sit on a handoff's critical path
// (the tcp receiver joined it before reading its first frame, inflating that arm's dst secs by
// ~0.1 s that the rdma arms hid behind their wire phase). A process-wide background sampler
// refreshes the estimate every ~0.5 s from startup (StartIdleCoreSampler(), main()); IdleCoresNow()
// returns the fresh cached value at once and only falls back to a synchronous sample when the
// sampler is absent or stale (>3 s, e.g. non-Linux).
static std::atomic<double> g_idle_cores_cached{-1.0};
static std::atomic<int64_t> g_idle_cores_stamp_ms{0};
static int64_t MonoMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch()).count();
}
static void StartIdleCoreSampler() {
  std::thread([] {
    for (;;) {
      const double c = IdleCoresSample();   // 100 ms inside
      g_idle_cores_cached.store(c, std::memory_order_relaxed);
      g_idle_cores_stamp_ms.store(MonoMs(), std::memory_order_release);
      std::this_thread::sleep_for(std::chrono::milliseconds(400));
    }
  }).detach();
}
static double IdleCoresNow() {
  const int64_t stamp = g_idle_cores_stamp_ms.load(std::memory_order_acquire);
  const double c = g_idle_cores_cached.load(std::memory_order_relaxed);
  if (stamp > 0 && c >= 0 && MonoMs() - stamp < 3000) return c;
  return IdleCoresSample();
}

class WarmupInserter {
 public:
  // allocator: where copy-mode items are placed (the arena => arena-resident copies; nullptr =>
  // malloc). zero_copy: reported in the token (1 only when the caller lands RDMA bytes directly).
  WarmupInserter(const CacheTransferDeadline& deadline, rocksdb::MemoryAllocator* allocator,
                 int zero_copy)
      : deadline_(deadline), allocator_(allocator) {
    report_.zero_copy = zero_copy;
    report_.threads_high = MigWarmupInsertThreads();
    report_.threads_bottom = MigWarmupBottomThreads();
    // The CPU sample (100 ms) runs on its own thread from construction so that in batch mode it
    // overlaps the wire; Resolve() joins it. Skipped when both counts are explicit.
    if (report_.threads_high == 0 || report_.threads_bottom == 0) {
      sampler_ = std::thread([this] { idle_cores_ = IdleCoresNow(); });
    }
  }
  ~WarmupInserter() {
    if (sampler_.joinable()) sampler_.join();
    if (streaming_) CloseAndJoin();
    // Batch items never run (caller bailed out): released here, after the caller's peer.Close().
    items_.clear();
  }
  WarmupInserter(const WarmupInserter&) = delete;
  WarmupInserter& operator=(const WarmupInserter&) = delete;

  // [recency 2026-10-06] on: RunPhase hands each worker whole cache shards (every item of a shard,
  // in Add() order) instead of single items, so a shard admits in the order the plan simulated
  // (SelectPushRecordsByAge). WarmupItem::shard must be set. Off (default): items as before.
  void SetSequentialShards(bool on) { sequential_shards_ = on; }
  // ---- batch mode (rdma pull / rdma_push / bulk): Add() from the receiver thread, then RunPhased()
  void Add(WarmupItem&& it) { items_.push_back(std::move(it)); }
  size_t pending() const { return items_.size(); }
  void RunPhased() {
    Resolve();
    std::vector<WarmupItem> high, bottom;
    high.reserve(items_.size());
    for (WarmupItem& it : items_) {
      (it.prio == static_cast<uint8_t>(rocksdb::Cache::Priority::HIGH) ? high : bottom)
          .push_back(std::move(it));
    }
    items_.clear();
    // LOW (unused here: low_pri_pool_ratio=0, but legal on the wire) rides the BOTTOM phase: it is
    // strictly below HIGH in the cache's own admission order as well.
    report_.high_secs = RunPhase(&high, report_.threads_high, MigWarmupHighBudgetMs());
    report_.bottom_secs = RunPhase(&bottom, report_.threads_bottom, MigWarmupBottomBudgetMs());
  }
  // [recv ring 2026-10-11] ring mode (MIG_CACHE_RECV_RING_MB): the items Add()ed since the last call
  // are ONE ring piece; admit them with RunPhased's rules (HIGH phase, then LOW+BOTTOM, same thread
  // counts, same sequential-shard mode) before the piece's slot is credited back to the source.
  // The phase budgets and wall clocks are the HANDOFF's, not the piece's: each piece's phase runs
  // under what is left of MIG_WARMUP_{HIGH,BOTTOM}_BUDGET_MS after the earlier pieces' phases
  // (nothing left = the phase's items are dropped and counted skipped_budget, as the tail of a phase
  // cut short in RunPhased), and high_secs / bottom_secs / the stats accumulate across pieces. The
  // send order is HIGH first (catalog order, or every select mode's emission order), so per-piece
  // phases keep the handoff-wide HIGH-before-the-rest admission order. RunPhase joins its workers
  // before returning: no item references the slot afterwards.
  void RunPiecePhased() {
    Resolve();
    std::vector<WarmupItem> high, bottom;
    high.reserve(items_.size());
    for (WarmupItem& it : items_) {
      (it.prio == static_cast<uint8_t>(rocksdb::Cache::Priority::HIGH) ? high : bottom)
          .push_back(std::move(it));
    }
    items_.clear();
    report_.high_secs +=
        RunPhaseWithin(&high, report_.threads_high, MigWarmupHighBudgetMs(), report_.high_secs);
    report_.bottom_secs +=
        RunPhaseWithin(&bottom, report_.threads_bottom, MigWarmupBottomBudgetMs(), report_.bottom_secs);
  }

  // ---- streaming mode (tcp): the loader's reader thread feeds Sink(); threads_high workers pop.
  void StartStreaming() {
    Resolve();
    streaming_ = true;
    stream_t0_ = std::chrono::steady_clock::now();
    states_.resize(static_cast<size_t>(report_.threads_high));
    for (int t = 0; t < report_.threads_high; t++) {
      workers_.emplace_back([this, t] { StreamWorker(&states_[static_cast<size_t>(t)]); });
    }
  }
  rocksdb::CacheDumpedLoader::WarmupUnitSink Sink() {
    return [this](const rocksdb::Slice& key, rocksdb::Cache::Priority priority,
                  rocksdb::CacheAllocationPtr&& buf, size_t size) -> rocksdb::IOStatus {
      if (key.size() != 16 || size > std::numeric_limits<uint32_t>::max()) {
        return rocksdb::IOStatus::Corruption("warmup unit sink: key/size outside the wire contract");
      }
      WarmupItem it;
      memcpy(it.key, key.data(), 16);
      it.prio = static_cast<uint8_t>(priority);
      it.len = static_cast<uint32_t>(size);
      it.buf = std::move(buf);
      std::unique_lock<std::mutex> l(mu_);
      // Backpressure blocks the connection thread (the TCP stream stalls), bounded by the transfer
      // deadline so a stuck worker cannot outlive MIG_CACHE_TOTAL_TIMEOUT_S.
      if (!not_full_.wait_until(l, deadline_, [&] { return q_.size() < kWarmupInsertQueueCap || stop_; })) {
        return rocksdb::IOStatus::TimedOut("warmup insert queue full past the transfer deadline");
      }
      if (stop_) return rocksdb::IOStatus::TimedOut("warmup insert workers hit the transfer deadline");
      q_.push_back(std::move(it));
      l.unlock();
      not_empty_.notify_one();
      return rocksdb::IOStatus::OK();
    };
  }
  void CloseAndJoin() {
    if (!streaming_) return;
    {
      std::lock_guard<std::mutex> l(mu_);
      closed_ = true;
    }
    not_empty_.notify_all();
    not_full_.notify_all();
    for (std::thread& w : workers_) if (w.joinable()) w.join();
    workers_.clear();
    streaming_ = false;
    const auto t_end = std::chrono::steady_clock::now();
    const Clock::rep b0 = bottom_start_.load(std::memory_order_relaxed);
    if (b0 == 0) {
      report_.high_secs = std::chrono::duration<double>(t_end - stream_t0_).count();
      report_.bottom_secs = 0.0;
    } else {
      const Clock::time_point tb{Clock::duration(b0)};
      report_.high_secs = std::chrono::duration<double>(tb - stream_t0_).count();
      report_.bottom_secs = std::chrono::duration<double>(t_end - tb).count();
    }
    Collect();
  }

  // ---- results (valid after RunPhased() / CloseAndJoin())
  const rocksdb::CacheWarmupTransferStats& Sum() const { return sum_; }
  const WarmupInsertReport& Report() const { return report_; }
  bool timed_out() const { return timed_out_.load(std::memory_order_relaxed); }
  rocksdb::Status loader_status() const {
    std::lock_guard<std::mutex> l(status_mu_);
    return loader_status_;
  }

 private:
  struct WorkerState {
    rocksdb::CacheWarmupTransferStats stats;
    uint64_t arena_slots = 0, slot_fallback = 0, dropped = 0;
  };
  using Clock = std::chrono::steady_clock;

  void Resolve() {
    if (resolved_) return;
    resolved_ = true;
    if (sampler_.joinable()) sampler_.join();
    report_.idle_cores = idle_cores_;
    const int reserve = MigWarmupReserveCores();
    if (report_.threads_high == 0 || report_.threads_bottom == 0) {
      if (idle_cores_ < 0) {
        fprintf(stderr, "[warmup] dst: IdleCoresNow() failed (/proc/stat); insert threads fall back to 1\n");
      }
      const int idle = idle_cores_ < 0 ? 0 : static_cast<int>(std::lround(idle_cores_));
      const int spare = idle - reserve;
      if (report_.threads_high == 0) {
        report_.threads_high = std::max(1, std::min(MigWarmupMaxThreads(), spare));
      }
      if (report_.threads_bottom == 0) {
        report_.threads_bottom =
            std::max(1, std::min(std::max(1, MigWarmupMaxThreads() / 4), spare / 4));
      }
    }
  }

  static std::unique_ptr<rocksdb::CacheDumpedLoader> NewLoader(rocksdb::Status* st) {
    rocksdb::CacheDumpOptions cdo;
    cdo.clock = rocksdb::SystemClock::Default().get();
    std::unique_ptr<rocksdb::CacheDumpedLoader> loader;
    *st = rocksdb::NewDefaultCacheDumpedLoaderToPrimary(cdo, g_bbt_opts, g_block_cache, nullptr,
                                                        &loader);
    if (!st->ok()) loader.reset();
    return loader;
  }
  void NoteStatus(const rocksdb::Status& st) {
    std::lock_guard<std::mutex> l(status_mu_);
    if (loader_status_.ok()) loader_status_ = st;
  }
  // One item: materialize a copy-mode item into its final buffer, count where that buffer lives,
  // hand ownership to the cache. A non-OK admit (invalid key / oversize) is already counted in the
  // worker's stats (skipped_invalid / skipped_too_large) by the engine; the buffer is freed there.
  void InsertOne(rocksdb::CacheDumpedLoader* loader, WarmupItem* it, WorkerState* st) {
    rocksdb::CacheAllocationPtr buf = std::move(it->buf);
    if (!buf) {
      buf = rocksdb::AllocateBlock(it->len, allocator_);
      if (it->len != 0 && buf) memcpy(buf.get(), it->data, it->len);
    }
    if (g_cache_arena && buf && g_cache_arena->Contains(buf.get())) st->arena_slots++;
    else st->slot_fallback++;
    if (it->last_ref_us != 0) {
      // [recency 2026-10-06] the destination evicts, oldest-referenced first, only entries
      // referenced before this block (and any entry of a lower class, as always)
      loader->InsertWarmupDataBlockOwnedByRecency(
          rocksdb::Slice(it->key, 16), static_cast<rocksdb::Cache::Priority>(it->prio),
          std::move(buf), it->len, it->last_ref_us, &st->stats);
    } else {
      loader->InsertWarmupDataBlockOwned(rocksdb::Slice(it->key, 16),
                                         static_cast<rocksdb::Cache::Priority>(it->prio),
                                         std::move(buf), it->len, &st->stats);
    }
  }
  static void Drop(WarmupItem* it, WorkerState* st) {
    it->buf.reset();
    st->dropped++;
  }

  // Batch phase: `threads` workers claim indices from a shared counter (whole shards under
  // SetSequentialShards); every kWarmupInsertCheckEvery items each worker checks the transfer
  // deadline and the phase budget. Leftovers are freed and counted skipped_budget. Returns the
  // phase's wall seconds.
  double RunPhase(std::vector<WarmupItem>* items, int threads, int budget_ms) {
    if (items->empty()) return 0.0;
    const auto t0 = Clock::now();
    const Clock::time_point phase_deadline =
        budget_ms > 0 ? t0 + std::chrono::milliseconds(budget_ms) : Clock::time_point::max();
    // [recency 2026-10-06] sequential_shards_: the unit a worker claims is a whole cache shard (all
    // of its items, in list order) instead of one item, so every shard admits in the order the plan
    // simulated -- under the recency rule the outcome of a shard depends on that order (two of its
    // blocks reaching the shard mutex swapped can turn a planned admit into a reject after the
    // bytes moved). The shards lock separately, so the parallelism is across shards (64 here) and
    // each shard mutex sees one warm-up worker at a time.
    std::vector<std::vector<size_t>> shard_items;
    if (sequential_shards_) {
      size_t nshards = 0;
      for (const WarmupItem& it : *items) nshards = std::max<size_t>(nshards, it.shard + 1);
      shard_items.resize(nshards);
      for (size_t i = 0; i < items->size(); i++) shard_items[(*items)[i].shard].push_back(i);
    }
    const size_t n_units = sequential_shards_ ? shard_items.size() : items->size();
    threads = std::max(1, std::min<int>(threads, static_cast<int>(n_units)));
    std::atomic<size_t> next{0};
    std::atomic<bool> stop{false};
    std::vector<WorkerState> states(static_cast<size_t>(threads));
    std::vector<std::thread> ths;
    ths.reserve(static_cast<size_t>(threads));
    for (int t = 0; t < threads; t++) {
      ths.emplace_back([&, t] {
        rocksdb::Status st;
        std::unique_ptr<rocksdb::CacheDumpedLoader> loader = NewLoader(&st);
        if (!loader) {
          NoteStatus(st);
          stop.store(true, std::memory_order_relaxed);
          return;
        }
        WorkerState* ws = &states[static_cast<size_t>(t)];
        uint64_t n = 0;
        auto check = [&]() {   // every kWarmupInsertCheckEvery items: deadline, phase budget
          if ((n++ % kWarmupInsertCheckEvery) == 0) {
            if (CacheTransferDeadlineExpired(deadline_)) {
              timed_out_.store(true, std::memory_order_relaxed);
              stop.store(true, std::memory_order_relaxed);
            } else if (Clock::now() >= phase_deadline) {
              stop.store(true, std::memory_order_relaxed);
            }
            return !stop.load(std::memory_order_relaxed);
          }
          return true;
        };
        if (!sequential_shards_) {
          while (true) {
            if (!check()) return;
            const size_t i = next.fetch_add(1, std::memory_order_relaxed);
            if (i >= items->size()) return;
            InsertOne(loader.get(), &(*items)[i], ws);
          }
        }
        while (true) {
          const size_t u = next.fetch_add(1, std::memory_order_relaxed);
          if (u >= n_units) return;
          const std::vector<size_t>& unit = shard_items[u];
          for (size_t k = 0; k < unit.size(); k++) {
            if (!check()) {
              for (; k < unit.size(); k++) Drop(&(*items)[unit[k]], ws);   // the rest of this shard
              return;
            }
            InsertOne(loader.get(), &(*items)[unit[k]], ws);
          }
        }
      });
    }
    for (std::thread& th : ths) th.join();
    // Items no worker claimed (budget / deadline / loader failure): freed now, counted.
    const size_t claimed = std::min(next.load(std::memory_order_relaxed), n_units);
    if (!sequential_shards_) {
      for (size_t i = claimed; i < items->size(); i++) {
        (*items)[i].buf.reset();
        report_.skipped_budget++;
      }
    } else {
      for (size_t u = claimed; u < n_units; u++) {
        for (const size_t i : shard_items[u]) {
          (*items)[i].buf.reset();
          report_.skipped_budget++;
        }
      }
    }
    for (const WorkerState& ws : states) {
      AddWarmupStats(&sum_, ws.stats);
      report_.arena_slots += ws.arena_slots;
      report_.slot_fallback += ws.slot_fallback;
      report_.skipped_budget += ws.dropped;
    }
    items->clear();
    return std::chrono::duration<double>(Clock::now() - t0).count();
  }
  // [recv ring 2026-10-11] RunPhase for one ring piece under a handoff-wide budget of which used_secs
  // were spent by the earlier pieces' phases (budget_ms 0 = unlimited, as in RunPhase).
  double RunPhaseWithin(std::vector<WarmupItem>* items, int threads, int budget_ms, double used_secs) {
    if (items->empty()) return 0.0;
    if (budget_ms <= 0) return RunPhase(items, threads, 0);
    const double left_ms = static_cast<double>(budget_ms) - used_secs * 1000.0;
    if (left_ms < 1.0) {   // spent: RunPhase(.., 0) would mean unlimited, so drop here (counted)
      for (WarmupItem& it : *items) it.buf.reset();
      report_.skipped_budget += items->size();
      items->clear();
      return 0.0;
    }
    return RunPhase(items, threads, static_cast<int>(left_ms));
  }

  // Streaming worker: pops until the queue is closed and drained. The bottom clock starts at the
  // first non-HIGH item popped (the stream is ordered HIGH -> LOW -> BOTTOM, wire.h); items past
  // their phase budget, or after the transfer deadline, are dropped without blocking the reader.
  void StreamWorker(WorkerState* st) {
    rocksdb::Status lst;
    std::unique_ptr<rocksdb::CacheDumpedLoader> loader = NewLoader(&lst);
    if (!loader) NoteStatus(lst);
    const int high_budget_ms = MigWarmupHighBudgetMs();
    const int bottom_budget_ms = MigWarmupBottomBudgetMs();
    uint64_t n = 0;
    while (true) {
      WarmupItem it;
      {
        std::unique_lock<std::mutex> l(mu_);
        not_empty_.wait(l, [&] { return !q_.empty() || closed_; });
        if (q_.empty()) return;
        it = std::move(q_.front());
        q_.pop_front();
      }
      not_full_.notify_one();
      if ((n++ % kWarmupInsertCheckEvery) == 0 && CacheTransferDeadlineExpired(deadline_)) {
        timed_out_.store(true, std::memory_order_relaxed);
        {
          std::lock_guard<std::mutex> l(mu_);   // pairs with the Sink's wait predicate
          stop_.store(true, std::memory_order_relaxed);
        }
        not_full_.notify_all();   // a Sink blocked on a full queue must see stop_ now
      }
      if (!loader || stop_.load(std::memory_order_relaxed)) {
        Drop(&it, st);
        continue;
      }
      const auto now = Clock::now();
      if (it.prio == static_cast<uint8_t>(rocksdb::Cache::Priority::HIGH)) {
        if (high_budget_ms > 0 && now - stream_t0_ > std::chrono::milliseconds(high_budget_ms)) {
          Drop(&it, st);
          continue;
        }
      } else {
        Clock::rep expect = 0;
        const Clock::rep now_rep = now.time_since_epoch().count();
        bottom_start_.compare_exchange_strong(expect, now_rep, std::memory_order_relaxed);
        const Clock::rep b0 = bottom_start_.load(std::memory_order_relaxed);
        if (bottom_budget_ms > 0 &&
            Clock::duration(now_rep - b0) > std::chrono::milliseconds(bottom_budget_ms)) {
          Drop(&it, st);
          continue;
        }
      }
      InsertOne(loader.get(), &it, st);
    }
  }
  void Collect() {
    for (const WorkerState& ws : states_) {
      AddWarmupStats(&sum_, ws.stats);
      report_.arena_slots += ws.arena_slots;
      report_.slot_fallback += ws.slot_fallback;
      report_.skipped_budget += ws.dropped;
    }
    states_.clear();
    // The workers drain the queue before exiting; this only frees what a loader-less worker set
    // could have left behind. Counted like any other drop.
    std::lock_guard<std::mutex> l(mu_);
    for (WarmupItem& it : q_) {
      it.buf.reset();
      report_.skipped_budget++;
    }
    q_.clear();
  }

  const CacheTransferDeadline deadline_;
  rocksdb::MemoryAllocator* const allocator_;
  WarmupInsertReport report_;
  rocksdb::CacheWarmupTransferStats sum_;
  std::thread sampler_;
  double idle_cores_ = -1.0;
  bool resolved_ = false;
  bool sequential_shards_ = false;   // [recency 2026-10-06] see SetSequentialShards
  std::atomic<bool> timed_out_{false};
  mutable std::mutex status_mu_;
  rocksdb::Status loader_status_;
  // batch
  std::vector<WarmupItem> items_;
  // streaming
  bool streaming_ = false;
  Clock::time_point stream_t0_;
  std::mutex mu_;
  std::condition_variable not_empty_, not_full_;
  std::deque<WarmupItem> q_;
  bool closed_ = false;
  std::atomic<bool> stop_{false};
  std::atomic<Clock::rep> bottom_start_{0};   // Clock::time_point of the first non-HIGH pop; 0 = none yet
  std::vector<WorkerState> states_;
  std::vector<std::thread> workers_;
};

// Src-side background worker after relink export: ship resident data blocks whose
// stable prefixes belong to relink-relevant SSTs. Prefixes come from MANIFEST
// metadata, independently of table-cache residency. Migration never joins or
// waits here.
static void RelinkCacheHandoff(std::string dhost, int dport,
                               std::vector<std::string> cache_prefixes) {
  if (cache_prefixes.empty()) {
    fprintf(stderr, "[warmup] src: no stable relink block-cache prefixes; "
                    "cache handoff skipped "
                    "(no storage fallback)\n");
    return;
  }
  auto t0 = std::chrono::steady_clock::now();
  const CacheTransferDeadline deadline = NewCacheTransferDeadline();
  int fd = ConnectToShardForCacheWarmup(dhost, dport, deadline);
  if (fd < 0) { fprintf(stderr, "[warmup] src: connect to dst failed\n"); return; }
  ScopedFd scoped_fd(fd);
  uint8_t op = OP_MIG_CACHE_WARMUP;
  uint32_t magic = kCacheWarmupWireMagic;
  uint16_t version = kCacheWarmupWireVersion;
  uint16_t flags = kCacheWarmupWireFlagPriority;
  uint64_t max_entry_bytes = MigCacheMaxEntryBytes();
  struct iovec preamble[5] = {
      {&op, sizeof(op)}, {&magic, sizeof(magic)}, {&version, sizeof(version)},
      {&flags, sizeof(flags)}, {&max_entry_bytes, sizeof(max_entry_bytes)}};
  uint8_t ack = CACHE_WARMUP_ACK_BAD_HEADER;
  if (!CacheWritevN(fd, preamble, 5, deadline) ||
      !CacheReadN(fd, &ack, sizeof(ack), deadline) ||
      ack != CACHE_WARMUP_ACK_OK) {
    fprintf(stderr,
            "[warmup] src: destination rejected/failed versioned handshake "
            "(ack=%u, timeout=%ds)\n",
            static_cast<unsigned>(ack), MigCacheIoTimeoutSeconds());
    return;
  }
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  uint64_t sent = 0;
  rocksdb::CacheDumpOptions cdo;
  cdo.clock = rocksdb::SystemClock::Default().get();
  auto* w = new SocketCacheDumpWriter(fd, deadline);
  std::unique_ptr<rocksdb::CacheDumpWriter> wp(w);
  std::unique_ptr<rocksdb::CacheDumper> dumper;
  s = rocksdb::NewDefaultCacheDumper(cdo, g_block_cache, std::move(wp), &dumper);
  if (s.ok()) s = dumper->SetDumpFilterPrefixes(cache_prefixes);
  if (s.ok()) {
    rocksdb::CacheWarmupOptions warmup_options;
    warmup_options.max_entry_bytes = max_entry_bytes;
    warmup_options.max_entries = MigBlockCacheMaxEntries();
    warmup_options.max_total_bytes = MigBlockCacheMaxTotalBytes();
    warmup_options.max_transfer_duration_micros =
        CacheTransferRemainingMicros(deadline);
    ios = dumper->DumpWarmupCacheEntriesToWriter(warmup_options, &ws);
    sent = w->sent;
  }
  double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  fprintf(
      stderr,
      "[warmup] src: stable_prefixes=%zu cataloged=%llu "
      "candidates=%llu staged=%llu "
      "sent=%llu payload=%.1fMB framed=%.1fMB skipped(disappeared=%llu "
      "replaced=%llu "
      "type_changed=%llu unsupported=%llu oversize=%llu) priority_changed=%llu "
      "in %.2fs (%s/%s)\n",
      cache_prefixes.size(), (unsigned long long)ws.cataloged_entries,
      (unsigned long long)ws.data_candidates,
      (unsigned long long)ws.entries_staged,
      (unsigned long long)ws.entries_written, ws.payload_bytes / 1048576.0,
      sent / 1048576.0, (unsigned long long)ws.skipped_disappeared,
      (unsigned long long)ws.skipped_replaced,
      (unsigned long long)ws.skipped_type_changed,
      (unsigned long long)ws.skipped_unsupported,
      (unsigned long long)ws.skipped_too_large,
      (unsigned long long)ws.priority_changed_after_catalog, secs,
      s.ToString().c_str(), ios.ToString().c_str());
}

// [rdma pull 2026-09-23] Local address of a connected socket, dotted quad. Both RdmaPeer::Open
// callers use it to pick the verbs device whose netdev owns the IP this TCP bootstrap runs on
// (each CN's RDMA NIC carries its data-network address). rdma_cm is not required: the OP 20 TCP connection IS the
// bootstrap.
static std::string LocalIpOfSocket(int fd) {
  sockaddr_in a{};
  socklen_t len = sizeof(a);
  if (getsockname(fd, reinterpret_cast<sockaddr*>(&a), &len) != 0 ||
      a.sin_family != AF_INET) {
    return "";
  }
  char buf[INET_ADDRSTRLEN] = {0};
  if (inet_ntop(AF_INET, &a.sin_addr, buf, sizeof(buf)) == nullptr) return "";
  return buf;
}
// [rdma arena 2026-09-23] The IP the process-wide RdmaDevice is opened on at startup, before any
// socket exists: the shard listens on INADDR_ANY, so "the bind address" is the first interface address that starts
// with OMG_FABRIC_PREFIX (the CN-CN data network every LocalIpOfSocket() bootstrap lands on, e.g. "10.0.0.").
// Without the variable: the first non-loopback IPv4 address. Empty when there is none.
[[maybe_unused]] static const std::string& FabricPrefix() {
  static const std::string prefix = [] {
    const char* v = getenv("OMG_FABRIC_PREFIX");
    return std::string(v != nullptr ? v : "");
  }();
  return prefix;
}
[[maybe_unused]] static std::string FirstFabricIp() {  // only called under HAVE_IBVERBS
  ifaddrs* ifs = nullptr;
  if (getifaddrs(&ifs) != 0) return "";
  std::string found;
  for (ifaddrs* p = ifs; p != nullptr && found.empty(); p = p->ifa_next) {
    if (p->ifa_addr == nullptr || p->ifa_addr->sa_family != AF_INET) continue;
    char buf[INET_ADDRSTRLEN] = {0};
    const sockaddr_in* a = reinterpret_cast<const sockaddr_in*>(p->ifa_addr);
    if (inet_ntop(AF_INET, &a->sin_addr, buf, sizeof(buf)) == nullptr) continue;
    if (FabricPrefix().empty() ? strncmp(buf, "127.", 4) != 0
                               : strncmp(buf, FabricPrefix().c_str(), FabricPrefix().size()) == 0) {
      found = buf;
    }
  }
  freeifaddrs(ifs);
  return found;
}

// [memtable block 2026-09-24] Region geometry + the 2 MiB-aligned allocator live OUTSIDE the verbs
// block: the memtable landing pool / the tcp transport's ad-hoc landing buffer use them in both builds.
static constexpr size_t kRdmaRegionAlign = 2u << 20;          // receive/staging regions: THP-sized
static constexpr uint32_t kRdmaBulkPieceBytes = 64u << 20;    // one contiguous READ per piece
static_assert(kRdmaBulkPieceBytes % kRdmaRegionAlign == 0, "pieces stay 2 MiB aligned");
// [copy rdma 2026-09-24] the copy ring's SST slot / piece is the same 64 MiB unit
static_assert(kCopyRdmaPieceBytes == kRdmaBulkPieceBytes, "copy pieces are the bulk pieces");
// [recv ring 2026-10-11] MIG_CACHE_RECV_RING_MB=N (wire.h, the RecvRing block): the rdma_push
// DESTINATION receives into a bounded ring of N MiB = N/64 slots of one stage piece
// (kRdmaBulkPieceBytes) instead of a region that holds the whole accepted payload, and the payload
// streams through it with per-piece credits. Why: the startup region is min(cache_mb,
// MIG_BLOCK_CACHE_MAX_TOTAL_MB) on every CN and node 54's hard memlock caps it at ~4 GiB, while a
// catalog above MIG_BLOCK_CACHE_MAX_TOTAL_MB is truncated at the source in hash-bucket order (not
// hotness order) -- with the ring the ceiling can be the cache size without pinning it.
//   unset / 0  off: the startup region, the wire and every log line are exactly today's.
//   N          64..4096, a multiple of 64. The startup recv region becomes the N MiB ring (the memtable
//              pool's budget line then shows recv=N); the src/dst result lines gain ring=1 slots=
//              credit_wait_secs=; the banner gains recv_ring=1 recv_ring_slots=.
// Valid only with MIG_CACHE_TRANSPORT=rdma_push and MIG_CACHE_PUSH_SRC=stage|pin (no arena: the grant
// is never the zero-copy mode 2, whatever MIG_WARMUP_ZERO_COPY says); any other combination, a bad
// value, MIG_CACHE_RECV_REGION=0 or MIG_CACHE_MAX_ENTRY_MB above one piece is fatal at startup (main()
// forces the parse). Both CNs must run the same value: the OP 20 flag makes a mismatch BAD_HEADER.
static constexpr size_t kRecvRingPieceMb = kRdmaBulkPieceBytes >> 20;   // 64
static size_t MigCacheRecvRingMb() {   // 0 = off
  static const size_t mb = [] {
    const char* e = getenv("MIG_CACHE_RECV_RING_MB");
    if (e == nullptr || *e == '\0') return static_cast<size_t>(0);
    char* end = nullptr;
    errno = 0;
    const unsigned long long v = strtoull(e, &end, 10);
    if (errno != 0 || end == e || *end != '\0' ||
        (v != 0 && (v < kRecvRingPieceMb || v > 4096 || v % kRecvRingPieceMb != 0))) {
      std::cerr << "[fatal] invalid MIG_CACHE_RECV_RING_MB=" << e << " (0 = off, else " << kRecvRingPieceMb
                << "..4096 and a multiple of the " << kRecvRingPieceMb << " MiB piece)\n";
      exit(1);
    }
    if (v == 0) return static_cast<size_t>(0);
    if (!MigCacheTransportRdmaPush()) {
      std::cerr << "[fatal] MIG_CACHE_RECV_RING_MB=" << e << " needs MIG_CACHE_TRANSPORT=rdma_push (got "
                << MigCacheTransportName() << "): the ring is the rdma_push receive region\n";
      exit(1);
    }
    if (!MigCachePushSrcArenaFree()) {
      std::cerr << "[fatal] MIG_CACHE_RECV_RING_MB=" << e << " needs MIG_CACHE_PUSH_SRC=stage|pin (got "
                << MigCachePushSrcName() << "): only those sources cut the payload into pieces "
                   "(grant mode 0 sources; the arena source writes per block / zero-copy runs)\n";
      exit(1);
    }
    return static_cast<size_t>(v);
  }();
  return mb;
}
static bool MigCacheRecvRingOn() { return MigCacheRecvRingMb() != 0; }

// 2 MiB aligned + MADV_HUGEPAGE, NOT pre-touched. Used for the AD-HOC per-handoff region (the
// fallback below): ibv_reg_mr then faults, allocates and zeroes every page itself, which is NOT the
// 0.03-0.05 s / 3.3 GB walk the pre-touched arena measured but a kernel memset of the region plus
// the pin (measured 2026-09-23 on node 54, 4 KiB pages: 0.16-0.21 s per 0.5 GB push region, i.e.
// ~1 s for a 3 GiB bulk staging) -- and it lands inside the timed handoff. The persistent recv
// region (RdmaRecvRegion) exists so that the measured arms do not pay this per handoff.
static void* AllocRdmaRegion(size_t len) {
  void* p = nullptr;
  const size_t rounded = (len + kRdmaRegionAlign - 1) / kRdmaRegionAlign * kRdmaRegionAlign;
  if (rounded == 0 || posix_memalign(&p, kRdmaRegionAlign, rounded) != 0 || p == nullptr) {
    return nullptr;
  }
#ifdef MADV_HUGEPAGE
  madvise(p, rounded, MADV_HUGEPAGE);  // Linux-only hint; ignored failures are fine here
#endif
  return p;
}

#ifdef HAVE_IBVERBS
// Pull geometry shared by the two peers. 64 reads is the window the destination keeps posted:
// the RC QP's max_rd_atomic (16) caps what the HCA actually has outstanding, the extra depth only
// keeps the send queue non-empty across CQ polls (ib_read_bw hit 10.5 GB/s at 16). The pool is
// 128 slots x 256 KiB = 32 MiB, pinned once per handoff and sized so every block of every value
// size the harness runs (4 KiB at VS=1 KiB up to ~130 KiB at VS=128 KiB) fits one slot; a bigger
// block (up to MIG_CACHE_MAX_ENTRY_MB) gets a one-off pinned buffer that lives until Close().
static constexpr int kRdmaPullWindow = 64;
static constexpr size_t kRdmaPullSlotBytes = 256u << 10;
static constexpr size_t kRdmaPullSlots = 128;
// [rdma arena 2026-09-23] Per-handoff peer on the process-wide device when one was opened at startup
// (its Local().rkey is then the pinned arena's), else a self-contained peer exactly as before.
// RdmaPeer is neither copyable nor movable, hence the unique_ptr.
static std::unique_ptr<rdma::RdmaPeer> NewRdmaPeer() {
  if (g_rdma_dev) return std::unique_ptr<rdma::RdmaPeer>(new rdma::RdmaPeer(g_rdma_dev));
  return std::unique_ptr<rdma::RdmaPeer>(new rdma::RdmaPeer());
}
static_assert(kRdmaPullSlots > static_cast<size_t>(kRdmaPullWindow),
              "the window must never run out of pool slots");
// qpn == 0 is never a user RC QP (it is the SMI QP on IB, reserved on RoCE), so the wire uses an
// all-zero endpoint with qpn 0 as "no QP / declined" (wire.h).
static bool RdmaEndpointIsNull(const rdma::RdmaEndpoint& ep) { return ep.qpn == 0; }
#endif  // HAVE_IBVERBS

// [migagent select 2026-10-25] The catalog record codec below and the destination's selection
// (PushSelFile .. SelectPushRecordsByAge) touch no verbs object; the library (no HAVE_IBVERBS) compiles
// them too for its tcp select stream (RelinkCacheHandoffTcpSelect / TcpSelectWarmupReceive). Only the
// guards moved: a default (verbs) build preprocesses to the same tokens.
#if defined(HAVE_IBVERBS) || defined(MIGAGENT_LIB)
// The packed 29 B catalog record (key 16 B, priority u8, len u32, addr u64). The rest of this file
// ships raw structs, but a struct with a trailing u64 after 21 bytes would need either
// __attribute__((packed)) or 3 B of padding, so the record is memcpy'd field by field instead.
static void RdmaPutCatalogRecord(std::string* buf, const std::string& key,
                                 uint8_t prio, uint32_t len, uint64_t addr) {
  buf->append(key.data(), 16);
  buf->push_back(static_cast<char>(prio));
  buf->append(reinterpret_cast<const char*>(&len), sizeof(len));
  buf->append(reinterpret_cast<const char*>(&addr), sizeof(addr));
}
struct RdmaCatalogRecord {
  const char* key;   // 16 B, points into the received catalog buffer
  uint8_t prio;
  uint32_t len;
  uint64_t addr;
};
static RdmaCatalogRecord RdmaGetCatalogRecord(const std::string& recs, uint32_t i) {
  const char* p = recs.data() + static_cast<size_t>(i) * kCacheWarmupRdmaRecordBytes;
  RdmaCatalogRecord r;
  r.key = p;
  r.prio = static_cast<uint8_t>(p[16]);
  memcpy(&r.len, p + 17, sizeof(r.len));
  memcpy(&r.addr, p + 21, sizeof(r.addr));
  return r;
}
#endif  // HAVE_IBVERBS || MIGAGENT_LIB
#ifdef HAVE_IBVERBS

// Src-side worker for MIG_CACHE_TRANSPORT=rdma (same BlockCacheWarmupDispatcher job, same
// destination, as the push in RelinkCacheHandoff). What the source does here, and deliberately
// nothing more: catalog (one no-touch lease per resident data block of the relinked files, HIGH ->
// LOW -> BOTTOM, same selection and limits as the push), ship the 29 B/block catalog, wait for the
// destination's ack, release. No per-block copy, CRC or socket send -- that was the ~15 us/block
// the push charged this already-overloaded node. The leases pin the Block payloads at the
// cataloged addresses for the whole pull, bounded by MIG_CACHE_TOTAL_TIMEOUT_S (and by the
// SO_RCVTIMEO inactivity guard while waiting for the ack).
// Memory safety on every exit path: the QP and the ODP MR are torn down (Close) BEFORE the leases
// are released. A destination that is still reading after this side gave up therefore completes
// with a transport error on a dead QP instead of reading whatever the allocator put in the freed
// pages next -- and it drops such blocks rather than inserting them.
static void RelinkCacheHandoffRdma(std::string dhost, int dport,
                                   std::vector<std::string> cache_prefixes) {
  if (cache_prefixes.empty()) {
    fprintf(stderr, "[warmup] src: no stable relink block-cache prefixes; "
                    "cache handoff skipped "
                    "(no storage fallback)\n");
    return;
  }
  auto t0 = std::chrono::steady_clock::now();
  const CacheTransferDeadline deadline = NewCacheTransferDeadline();
  int fd = ConnectToShardForCacheWarmup(dhost, dport, deadline);
  if (fd < 0) { fprintf(stderr, "[warmup] src: connect to dst failed\n"); return; }
  ScopedFd scoped_fd(fd);
  uint8_t op = OP_MIG_CACHE_WARMUP;
  uint32_t magic = kCacheWarmupWireMagic;
  uint16_t version = kCacheWarmupWireVersion;
  // [rdma bulk] the Bulk bit rides on the pull flag: the catalog is still sent (it is the
  // destination's filter), the region [base, len) follows the endpoint, and the destination
  // reads the region instead of the catalog's addresses.
  const bool bulk = MigCacheRdmaModeBulk();
  uint16_t flags = kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPull |
                   (bulk ? kCacheWarmupWireFlagRdmaBulk : 0);
  uint64_t max_entry_bytes = MigCacheMaxEntryBytes();
  struct iovec preamble[5] = {
      {&op, sizeof(op)}, {&magic, sizeof(magic)}, {&version, sizeof(version)},
      {&flags, sizeof(flags)}, {&max_entry_bytes, sizeof(max_entry_bytes)}};
  uint8_t ack = CACHE_WARMUP_ACK_BAD_HEADER;
  if (!CacheWritevN(fd, preamble, 5, deadline) ||
      !CacheReadN(fd, &ack, sizeof(ack), deadline) ||
      ack != CACHE_WARMUP_ACK_OK) {
    fprintf(stderr,
            "[warmup] src: destination rejected/failed versioned handshake "
            "(ack=%u, timeout=%ds, rdma_pull=1%s: is the destination "
            "MIG_CACHE_TRANSPORT=rdma%s and rdma_built=1?)\n",
            static_cast<unsigned>(ack), MigCacheIoTimeoutSeconds(),
            bulk ? " rdma_bulk=1" : "", bulk ? " MIG_CACHE_RDMA_MODE=bulk" : "");
    return;
  }
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  std::unique_ptr<rocksdb::CacheWarmupPullCatalog> catalog;
  std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
  rdma::RdmaPeer& peer = *peer_holder;
  // Close() BEFORE Release(), once, on every exit path (see the function comment). Declared after
  // both so it is destroyed before either.
  struct Teardown {
    rdma::RdmaPeer& p;
    std::unique_ptr<rocksdb::CacheWarmupPullCatalog>& c;
    bool done = false;
    void Run() {
      if (done) return;
      done = true;
      p.Close();
      if (c) c->Release();
    }
    ~Teardown() { Run(); }
  } teardown{peer, catalog};
  std::string err;
  // Fallible verbs setup BEFORE any lease is taken. On a node without a usable device this fails
  // here; the socket then closes, the destination's catalog read fails, it logs and runs cold.
  const std::string local_ip = LocalIpOfSocket(fd);
  // [rdma arena] arena: the payloads the catalog will ship live in the pinned arena registered at
  // startup (rkey = the device's arena rkey, no ODP MR, no prefetch); odp: the previous whole-
  // address-space implicit-ODP MR (+ AdvisePrefetch below) as a fallback.
  const bool arena_mem = MigCacheRdmaMemoryArena();
  bool setup_ok = peer.Open(local_ip, &err);
  if (setup_ok && arena_mem) {
    if (!g_rdma_dev || !g_rdma_dev->has_arena() || !g_cache_arena) {
      err = "MIG_CACHE_RDMA_MEMORY=arena but no pinned arena is registered on the process device";
      setup_ok = false;
    }
  } else if (setup_ok) {
    setup_ok = peer.RegisterImplicitOdp(&err);
  }
  if (setup_ok) setup_ok = peer.CreateQp(kRdmaPullWindow, &err);
  if (!setup_ok) {
    fprintf(stderr, "[warmup] src: rdma setup failed (local_ip=%s memory=%s): %s\n",
            local_ip.c_str(), MigCacheRdmaMemoryName(), err.c_str());
    return;
  }
  rocksdb::CacheDumpOptions cdo;
  cdo.clock = rocksdb::SystemClock::Default().get();
  std::unique_ptr<rocksdb::CacheDumper> dumper;
  // No writer: the catalog path never writes and the factory only stores the pointer.
  s = rocksdb::NewDefaultCacheDumper(cdo, g_block_cache, nullptr, &dumper);
  if (s.ok()) s = dumper->SetDumpFilterPrefixes(cache_prefixes);
  if (s.ok()) {
    rocksdb::CacheWarmupOptions warmup_options;
    warmup_options.max_entry_bytes = max_entry_bytes;
    warmup_options.max_entries = MigBlockCacheMaxEntries();
    warmup_options.max_total_bytes = MigBlockCacheMaxTotalBytes();
    warmup_options.max_transfer_duration_micros =
        CacheTransferRemainingMicros(deadline);
    s = dumper->CatalogWarmupDataBlocksForPull(warmup_options, &catalog, &ws);
  }
  uint64_t pulled = 0, admitted = 0, duplicate = 0, rejected = 0, pulled_bytes = 0;
  uint64_t arena_skipped = 0, arena_skipped_bytes = 0;  // [rdma arena] cataloged but not in the arena
  double dst_secs = 0.0;
  unsigned status = 1;
  if (s.ok() && catalog) {
    const std::vector<rocksdb::CacheWarmupPulledBlock>& blocks = catalog->blocks();
    if (blocks.size() > std::numeric_limits<uint32_t>::max()) {
      s = rocksdb::Status::InvalidArgument("catalog exceeds uint32 wire count");
    } else {
      const rdma::RdmaEndpoint local = peer.Local();
      // Records first, header after: in arena mode the wire count/payload are only known once the
      // out-of-arena entries have been dropped (they are readable through neither the arena rkey
      // nor, without an ODP MR, anything else -- a READ against them would complete with a
      // protection error and cost the destination the retry budget).
      std::string recs;
      recs.reserve(blocks.size() * kCacheWarmupRdmaRecordBytes);
      std::vector<std::pair<uint64_t, uint32_t>> ranges;  // odp prefetch only
      if (!arena_mem) ranges.reserve(blocks.size());
      uint64_t wire_count = 0, wire_payload = 0;
      for (const rocksdb::CacheWarmupPulledBlock& b : blocks) {
        if (b.key.size() != 16 || b.data == nullptr || b.size == 0 ||
            b.size > std::numeric_limits<uint32_t>::max()) {
          s = rocksdb::Status::Corruption("catalog entry violates the 16 B key / u32 len contract");
          break;
        }
        const uint64_t addr = reinterpret_cast<uint64_t>(b.data);
        const uint32_t len = static_cast<uint32_t>(b.size);
        if (arena_mem && !g_cache_arena->Contains(b.data)) {
          // Payload outside the arena: a malloc fallback (request above the largest size class,
          // or the region was exhausted -- both counted by the arena, see kgstats arena_fallback)
          // or a block allocated before the arena existed. Skipped, never sent.
          ++arena_skipped;
          arena_skipped_bytes += len;
          continue;
        }
        RdmaPutCatalogRecord(&recs, b.key, static_cast<uint8_t>(b.priority), len, addr);
        ++wire_count;
        wire_payload += len;
        if (!arena_mem) ranges.emplace_back(addr, len);
      }
      const uint32_t count = static_cast<uint32_t>(wire_count);
      const uint64_t payload_bytes = wire_payload;
      std::string hdr;
      hdr.reserve(sizeof(local) + kCacheWarmupRdmaBulkRegionBytes + sizeof(count) +
                  sizeof(payload_bytes) + recs.size());
      hdr.append(reinterpret_cast<const char*>(&local), sizeof(local));
      if (bulk) {
        // [rdma bulk] the region the destination will read whole: the pinned arena registered at
        // startup (MigCacheRdmaModeGet() guarantees arena mode, so g_rdma_dev has it).
        const uint64_t region_base = reinterpret_cast<uint64_t>(g_rdma_dev->arena_base());
        const uint64_t region_len = g_rdma_dev->arena_len();
        hdr.append(reinterpret_cast<const char*>(&region_base), sizeof(region_base));
        hdr.append(reinterpret_cast<const char*>(&region_len), sizeof(region_len));
      }
      hdr.append(reinterpret_cast<const char*>(&count), sizeof(count));
      hdr.append(reinterpret_cast<const char*>(&payload_bytes), sizeof(payload_bytes));
      hdr.append(recs);
      // odp only. Implicit ODP maps a page into the HCA on first touch (one page fault per 4 KiB
      // the first time the destination reads it); ibv_advise_mr pre-populates the catalog's pages
      // so the pull runs at the prefaulted 10.5 GB/s rather than at page-fault rate -- but the
      // prefetch itself costs ~22 us per block (4.1-4.3 s for 200k blocks, measured 2026-09-23),
      // which is exactly why the arena exists: its pages are mapped in the NIC once at startup, so
      // nothing is advised here in arena mode. Best effort only.
      if (!arena_mem && !ranges.empty() && !peer.AdvisePrefetch(ranges, &err)) {
        fprintf(stderr, "[warmup] src: rdma prefetch advice failed (continuing): %s\n",
                err.c_str());
      }
      rdma::RdmaEndpoint remote{};
      bool exchanged = false;
      if (!s.ok()) {
        // Malformed catalog: nothing was sent, the socket closes, the destination logs and runs cold.
      } else if (!CacheWriteN(fd, hdr.data(), hdr.size(), deadline) ||
                 !CacheReadN(fd, &remote, sizeof(remote), deadline)) {
        ios = rocksdb::IOStatus::IOError("cache-warmup rdma catalog exchange");
      } else if ((exchanged = true), RdmaEndpointIsNull(remote)) {
        // The destination declined (limits / verbs setup); its failure ack follows.
        ios = rocksdb::IOStatus::IOError("destination declined the rdma pull");
      } else if (count > 0 && !peer.Connect(remote, &err)) {
        ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
      }
      // [ready] The destination must not post its first READ before this QP is in RTS: an RC
      // READ that reaches a responder still in INIT is silently dropped, and only the requester's
      // ack timeout recovers it (2^14 x 4.096 us = 67 ms per retry, retry_cnt 7) -- a stall of
      // the same order as the whole pull. One byte over the bootstrap socket removes the race;
      // 0 tells the destination this side failed to connect so it acks and logs instead of
      // burning the retries against a QP that never comes up.
      if (exchanged && !RdmaEndpointIsNull(remote) && count > 0) {
        const uint8_t ready = ios.ok() ? 1 : 0;
        if (!CacheWriteN(fd, &ready, sizeof(ready), deadline) && ios.ok()) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma ready write");
        }
      }
      // Wait for the pull. The leases (and the QP) stay up until the ack, the deadline, or the
      // SO_RCVTIMEO inactivity guard: a pull of this size takes O(100 ms) at 10 GB/s, so a
      // silence of MIG_CACHE_IO_TIMEOUT_S means the destination is stuck, not slow.
      char ackbuf[kCacheWarmupRdmaAckBytes];
      if (exchanged && (ios.ok() || RdmaEndpointIsNull(remote))) {
        if (!CacheReadN(fd, ackbuf, sizeof(ackbuf), deadline)) {
          if (ios.ok()) ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack read");
        } else {
          const char* p = ackbuf;
          status = static_cast<uint8_t>(*p);
          p += 1;
          memcpy(&pulled, p, 8); p += 8;
          memcpy(&admitted, p, 8); p += 8;
          memcpy(&duplicate, p, 8); p += 8;
          memcpy(&rejected, p, 8); p += 8;
          memcpy(&pulled_bytes, p, 8); p += 8;
          memcpy(&dst_secs, p, 8);
          if (status != 0 && ios.ok()) {
            ios = rocksdb::IOStatus::IOError("destination reported pull status=" +
                                             std::to_string(status));
          }
        }
      }
    }
  }
  teardown.Run();  // Close() the QP/MR, then Release() the leases
  // kgstats wu_blk_tx_mb keeps meaning "bytes moved out of this node's cache".
  g_wu_blk_tx_bytes.fetch_add(pulled_bytes, std::memory_order_relaxed);
  double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  // Same leading tokens as the push line (the harness greps sent=/payload=/(OK/OK)); sent = the
  // blocks the destination actually pulled, the two statuses = catalog Status / transfer status.
  fprintf(
      stderr,
      "[warmup] src: stable_prefixes=%zu cataloged=%llu "
      "candidates=%llu staged=%llu "
      "sent=%llu payload=%.1fMB pulled=%.1fMB "
      "dst(admitted=%llu duplicate=%llu rejected=%llu secs=%.2f status=%u) "
      "skipped(disappeared=%llu replaced=%llu "
      "type_changed=%llu unsupported=%llu oversize=%llu) priority_changed=%llu "
      "rdma_memory=%s arena_skipped=%llu arena_skipped_mb=%.1f "
      "%stransport=rdma in %.2fs (%s/%s)\n",
      cache_prefixes.size(), (unsigned long long)ws.cataloged_entries,
      (unsigned long long)ws.data_candidates,
      (unsigned long long)ws.entries_staged,
      (unsigned long long)pulled, ws.payload_bytes / 1048576.0,
      pulled_bytes / 1048576.0, (unsigned long long)admitted,
      (unsigned long long)duplicate, (unsigned long long)rejected, dst_secs, status,
      (unsigned long long)ws.skipped_disappeared,
      (unsigned long long)ws.skipped_replaced,
      (unsigned long long)ws.skipped_type_changed,
      (unsigned long long)ws.skipped_unsupported,
      (unsigned long long)ws.skipped_too_large,
      (unsigned long long)ws.priority_changed_after_catalog,
      MigCacheRdmaMemoryName(), (unsigned long long)arena_skipped,
      arena_skipped_bytes / 1048576.0,
      // [rdma bulk] token only in bulk mode so the selective line stays byte-identical; the
      // harness gates the bulk arm on "rdma_mode=bulk .*transport=rdma in".
      bulk ? "rdma_mode=bulk " : "", secs,
      s.ToString().c_str(), ios.ToString().c_str());
}

// Dst side of MIG_CACHE_TRANSPORT=rdma. Called from the OP_MIG_CACHE_WARMUP receiver with
// g_cache_handoff_dst_mu held (the same one-restore-at-a-time try-lock as the push) right after
// the OK ack. Reads the catalog, brings up its own RC QP, RDMA-READs every payload out of the
// source's heap into a pinned pool with a sliding window, admits each block through the SAME
// InsertWarmupDataBlock the streamed path is factored on (so both transports admit identically:
// priority-aware, no duplicate overwrite, no displacement of equal/higher residents), then acks
// the counts so the source can drop its leases. The destination is the node with spare CPU, which
// is why every per-block cycle lives on this side.
// [warmup insert 2026-09-23] MIG_WARMUP_ZERO_COPY=1 (default): each READ lands straight in an
// arena slot (AllocateBlock from the cache's allocator, lkey = the arena MR's) that the block cache
// then owns -- no pool copy, no malloc; a block the arena cannot slot (exhausted / oversize / no
// arena MR) takes the pool path and is copied out at completion. Admission no longer happens
// inline: completed blocks become WarmupInserter items and the phased parallel insert runs after
// the window drained (HIGH first, then BOTTOM under its budget), before the ack.
static void RdmaPullWarmupReceive(int cfd, const CacheTransferDeadline& deadline,
                                  size_t max_entry_bytes) {
  auto t0 = std::chrono::steady_clock::now();
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  uint64_t pulled = 0, pulled_bytes = 0, pull_failed = 0, invalid = 0;
  uint64_t zc_direct = 0, zc_copy = 0;   // [warmup insert] READ landed in its arena slot / pool + copy
  // [review 2026-09-23] same predicate as the push receiver: without the arena MR (odp memory
  // mode) no READ can land in a slot, so the token must not claim zero_copy=1.
  const bool zero_copy = MigWarmupZeroCopy() && g_cache_arena && g_rdma_dev && g_rdma_dev->has_arena();
  WarmupInserter inserter(deadline, zero_copy ? g_cache_arena.get() : nullptr, zero_copy ? 1 : 0);
  bool timed_out = false;
  std::string err, first_read_err;
  const rdma::RdmaEndpoint null_ep{};
  auto elapsed = [&]() {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  };
  auto send_ack = [&](uint8_t status) {
    char buf[kCacheWarmupRdmaAckBytes];
    char* p = buf;
    *p++ = static_cast<char>(status);
    const uint64_t admitted = ws.entries_inserted, duplicate = ws.entries_duplicate,
                   rejected = ws.entries_rejected_no_space;
    memcpy(p, &pulled, 8); p += 8;
    memcpy(p, &admitted, 8); p += 8;
    memcpy(p, &duplicate, 8); p += 8;
    memcpy(p, &rejected, 8); p += 8;
    memcpy(p, &pulled_bytes, 8); p += 8;
    const double secs = elapsed();
    memcpy(p, &secs, 8);
    return CacheWriteN(cfd, buf, sizeof(buf), deadline);
  };
  auto log_result = [&]() {
    // Same format as the push's dst line (the harness greps received=/admitted=/(OK/OK));
    // received = blocks whose RDMA READ completed, payload = the bytes that landed in the pool.
    g_wu_blk_admitted.fetch_add(ws.entries_inserted, std::memory_order_relaxed);
    fprintf(stderr,
            "[warmup] dst: received=%llu payload=%.1fMB admitted=%llu "
            "duplicate=%llu "
            "rejected_no_space=%llu invalid=%llu classes(admitted high=%llu "
            "low=%llu "
            "bottom=%llu)%s in %.2fs (%s/%s)\n",
            (unsigned long long)pulled, pulled_bytes / 1048576.0,
            (unsigned long long)ws.entries_inserted,
            (unsigned long long)ws.entries_duplicate,
            (unsigned long long)ws.entries_rejected_no_space,
            (unsigned long long)(ws.skipped_invalid + invalid),
            (unsigned long long)ws.high.entries_inserted,
            (unsigned long long)ws.low.entries_inserted,
            (unsigned long long)ws.bottom.entries_inserted,
            inserter.Report().Token().c_str(), elapsed(),
            s.ToString().c_str(), ios.ToString().c_str());
    // zc_direct = READs that landed in their arena slot, zc_copy = pool path + one copy.
    fprintf(stderr,
            "[warmup] dst: rdma pull detail: read_failed=%llu timed_out=%d "
            "zc_direct=%llu zc_copy=%llu (%s)\n",
            (unsigned long long)pull_failed, timed_out ? 1 : 0,
            (unsigned long long)zc_direct, (unsigned long long)zc_copy,
            pulled ? "" : "nothing pulled");
  };

  // --- catalog ---
  rdma::RdmaEndpoint src_ep{};
  uint32_t count = 0;
  uint64_t payload_bytes = 0;
  if (!CacheReadN(cfd, &src_ep, sizeof(src_ep), deadline) ||
      !CacheReadN(cfd, &count, sizeof(count), deadline) ||
      !CacheReadN(cfd, &payload_bytes, sizeof(payload_bytes), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma catalog header read");
    log_result();
    return;
  }
  if (count > MigBlockCacheMaxEntries() || payload_bytes > MigBlockCacheMaxTotalBytes()) {
    // The source bounds its catalog by the same knobs; a bigger one is a misconfigured pair.
    // Decline (null endpoint) and ack so the source releases its leases immediately.
    ios = rocksdb::IOStatus::Corruption("rdma catalog exceeds destination limits");
    if (CacheWriteN(cfd, &null_ep, sizeof(null_ep), deadline)) send_ack(1);
    log_result();
    return;
  }
  std::string recs(static_cast<size_t>(count) * kCacheWarmupRdmaRecordBytes, '\0');
  if (count > 0 && !CacheReadN(cfd, &recs[0], recs.size(), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma catalog read");
    log_result();
    return;
  }

  // --- verbs: pinned pool + RC QP ---
  void* pool = nullptr;
  const size_t pool_bytes = kRdmaPullSlots * kRdmaPullSlotBytes;
  if (posix_memalign(&pool, 4096, pool_bytes) != 0) pool = nullptr;
  struct PoolFree {
    void* p;
    ~PoolFree() { free(p); }
  } pool_free{pool};
  // [rdma arena] On the shared device when one exists (a destination is also a potential source, so
  // the process opened it at startup); its Open() below is then a no-op on the matching IP.
  std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
  rdma::RdmaPeer& peer = *peer_holder;
  uint32_t pool_lkey = 0;
  const std::string local_ip = LocalIpOfSocket(cfd);
  if (pool == nullptr || !peer.Open(local_ip, &err) ||
      !peer.RegisterPinned(pool, pool_bytes, &pool_lkey, &err) ||
      !peer.CreateQp(kRdmaPullWindow, &err)) {
    ios = rocksdb::IOStatus::IOError("rdma setup (local_ip=" + local_ip + "): " +
                                     (pool ? err : std::string("pool alloc")));
    if (CacheWriteN(cfd, &null_ep, sizeof(null_ep), deadline)) send_ack(1);
    peer.Close();
    log_result();
    return;
  }
  const rdma::RdmaEndpoint local = peer.Local();
  if (!CacheWriteN(cfd, &local, sizeof(local), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma endpoint write");
    peer.Close();
    log_result();
    return;
  }
  if (count > 0 && !peer.Connect(src_ep, &err)) {
    ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
    peer.Close();
    send_ack(1);
    log_result();
    return;
  }
  // [ready] Do not post a READ until the source says its QP is in RTS (see the source side): a
  // READ against a responder still in INIT is dropped and costs a 67 ms ack-timeout retry.
  if (count > 0) {
    uint8_t ready = 0;
    if (!CacheReadN(cfd, &ready, sizeof(ready), deadline) || ready != 1) {
      ios = rocksdb::IOStatus::IOError("source rdma not ready (ready=" +
                                       std::to_string(static_cast<unsigned>(ready)) + ")");
      peer.Close();
      send_ack(1);
      log_result();
      return;
    }
  }
  // [warmup insert] the loaders live in the inserter's workers (one per thread).

  // --- pull: sliding window of <= kRdmaPullWindow one-sided reads ---
  struct Inflight {
    uint32_t idx;
    int slot;            // pool slot, or -1 when `big` / `owned` is used
    char* big;           // one-off pinned buffer for a block larger than a slot
    uint32_t big_lkey;   // its MR, dropped again right after the completion
    rocksdb::CacheAllocationPtr owned;   // [warmup insert] zero-copy: the READ target is this arena slot
  };
  std::vector<int> free_slots;
  free_slots.reserve(kRdmaPullSlots);
  for (size_t i = 0; i < kRdmaPullSlots; i++) free_slots.push_back(static_cast<int>(i));
  std::unordered_map<uint64_t, Inflight> inflight;
  std::vector<char*> big_buffers;  // one-off buffers whose MR could not be dropped early:
                                   // freed only after Close() has deregistered them
  std::vector<rocksdb::CacheAllocationPtr> late;   // [warmup insert] arena slots released after Close()
  uint32_t next = 0;
  uint64_t wr_ids[kRdmaPullWindow];
  bool failed[kRdmaPullWindow];
  bool stop = false;   // stop posting; keep polling until the window drains
  while (s.ok() && (next < count || !inflight.empty())) {
    if (CacheTransferDeadlineExpired(deadline)) {
      timed_out = true;
      break;
    }
    while (!stop && next < count && inflight.size() < static_cast<size_t>(kRdmaPullWindow)) {
      const uint32_t i = next++;
      const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, i);
      if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 || r.addr == 0) {
        invalid++;
        continue;
      }
      Inflight f{i, -1, nullptr, 0, {}};
      char* dst_buf = nullptr;
      uint32_t lkey = pool_lkey;
      if (zero_copy) {
        // [warmup insert] the block's final home: an arena slot inside the registered MR. A slot the
        // arena could not provide inside the MR (malloc fallback: exhausted / oversize) is released
        // right here (nothing posted against it) and the block takes the pool path below.
        rocksdb::CacheAllocationPtr b = rocksdb::AllocateBlock(r.len, g_cache_arena.get());
        if (b && g_rdma_dev && g_rdma_dev->ArenaContains(b.get(), r.len)) {
          dst_buf = b.get();
          lkey = g_rdma_dev->arena_lkey();
          f.owned = std::move(b);
        }
      }
      if (f.owned) {
        // posted straight into the arena slot
      } else if (r.len <= kRdmaPullSlotBytes) {
        f.slot = free_slots.back();   // never empty: slots > window (static_assert above)
        free_slots.pop_back();
        dst_buf = static_cast<char*>(pool) + static_cast<size_t>(f.slot) * kRdmaPullSlotBytes;
      } else {
        void* b = nullptr;
        if (posix_memalign(&b, 4096, r.len) != 0 || b == nullptr ||
            !peer.RegisterPinned(b, r.len, &lkey, &err)) {
          free(b);
          invalid++;
          continue;
        }
        f.big = static_cast<char*>(b);
        f.big_lkey = lkey;
        dst_buf = f.big;
      }
      if (!peer.PostRead(i, dst_buf, lkey, r.addr, src_ep.rkey, r.len, &err)) {
        ios = rocksdb::IOStatus::IOError("rdma post read: " + err);
        if (f.owned) {
          f.owned.reset();   // nothing was posted: the slot can go back at once
        } else if (f.slot >= 0) {
          free_slots.push_back(f.slot);
        } else {
          big_buffers.push_back(f.big);
        }
        stop = true;
        break;
      }
      inflight.emplace(i, std::move(f));
    }
    if (inflight.empty()) {
      if (stop) break;
      continue;   // everything left was invalid; loop condition ends it
    }
    const int n = peer.PollCompletions(kRdmaPullWindow, wr_ids, failed, &err);
    if (n < 0) {
      ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
      break;
    }
    if (n == 0) {
      sched_yield();   // completions arrive every ~0.4 us at 4 KiB / 10 GB/s; no sleep here
      continue;
    }
    for (int k = 0; k < n; k++) {
      auto it = inflight.find(wr_ids[k]);
      if (it == inflight.end()) continue;
      Inflight f = std::move(it->second);
      inflight.erase(it);
      const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, f.idx);
      const char* data = f.owned ? f.owned.get()
                         : f.big != nullptr
                             ? f.big
                             : static_cast<const char*>(pool) +
                                   static_cast<size_t>(f.slot) * kRdmaPullSlotBytes;
      if (failed[k]) {
        // Remote error / retry exhausted: the source tore its QP down (timeout) or the address
        // is gone. Never insert such bytes; stop posting and drain what is left. Keep the FIRST
        // status text (the rest are WR_FLUSH_ERR) -- it says why (REM_ACCESS_ERR = rkey/ODP on
        // the source, RETRY_EXC_ERR = the source QP went away or the link died).
        if (pull_failed == 0) first_read_err = err;
        pull_failed++;
        stop = true;
        // A failed WR's arena slot is released only after Close() like the rest (see below).
        if (f.owned) late.push_back(std::move(f.owned));
      } else {
        pulled++;
        pulled_bytes += r.len;
        g_wu_blk_rx_bytes.fetch_add(r.len, std::memory_order_relaxed);
        // [warmup insert] deferred admission: the block becomes an owned item. Zero-copy: the
        // arena slot itself. Pool/big path: the slot is recycled right below, so copy out now
        // (into the arena when zero_copy, so the block is arena-resident anyway; else malloc =
        // today's AllocateBlock(size, nullptr) + memcpy, just moved before the insert).
        WarmupItem item;
        memcpy(item.key, r.key, 16);
        item.prio = r.prio;
        item.len = r.len;
        if (f.owned) {
          item.buf = std::move(f.owned);
          zc_direct++;
        } else {
          item.buf = rocksdb::AllocateBlock(r.len, zero_copy ? g_cache_arena.get() : nullptr);
          memcpy(item.buf.get(), data, r.len);
          zc_copy++;
        }
        inserter.Add(std::move(item));
      }
      if (f.slot >= 0) {
        free_slots.push_back(f.slot);
      } else if (f.big == nullptr) {
        // owned (arena) target: nothing to recycle
      } else if (peer.UnregisterPinned(f.big_lkey, &err)) {
        free(f.big);                 // MR dropped: the buffer can go now
      } else {
        big_buffers.push_back(f.big);  // still registered: outlive Close()
      }
    }
  }
  // [warmup insert] Arena slots whose READ may still be in flight (deadline / stop exits leave
  // the window undrained) are moved out of the map and released only AFTER Close() flushed the
  // QP: freed earlier, the arena would hand the slot to a foreground block that a late DMA then
  // overwrites. (Undrained one-off big buffers join big_buffers for the same reason.)
  for (auto& kv : inflight) {
    if (kv.second.owned) late.push_back(std::move(kv.second.owned));
    else if (kv.second.big != nullptr) big_buffers.push_back(kv.second.big);
  }
  inflight.clear();
  // Close() destroys the QP (flushing anything still posted after a timeout) and deregisters
  // the pool and any remaining one-off buffers, so those are freed only after it.
  peer.Close();
  late.clear();
  for (char* b : big_buffers) free(b);
  // [warmup insert] phased parallel admission of everything that landed (HIGH first, then
  // BOTTOM under its budget); the ack below carries the summed worker counts.
  inserter.RunPhased();
  AddWarmupStats(&ws, inserter.Sum());
  if (inserter.timed_out()) timed_out = true;
  if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
  if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma pull deadline");
  if (pull_failed > 0 && ios.ok()) {
    ios = rocksdb::IOStatus::IOError("rdma read completions failed: " +
                                     std::to_string(pull_failed) + " (first: " +
                                     first_read_err + ")");
  }
  const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
  if (!send_ack(status) && ios.ok()) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack write");
  }
  log_result();
}

// =============================================================================================
// [rdma push / bulk 2026-09-23] The two other one-sided shapes for the paper's transport ablation
// (TCP selective push | RDMA selective pull | RDMA selective push | RDMA bulk). Built from the same
// primitives as the pull above and admitting through the same InsertWarmupDataBlock, so the ONLY
// things that differ between the arms are which side drives the NIC and whether the selection
// happens at the source (catalog + leases) or at the destination (whole region + filter).
// Measured baseline they are compared against (YCSB-C hotspot 1 KiB, 2 GB cache, three relinks):
// the selective pull moved 99k-140k blocks (393-554 MB) in 0.75-1.11 s with the wire busy for only
// ~0.05 s of it; the rest is the destination's per-block Block construction + InsertForCacheWarmup
// (~7.5 us/block, one thread). The TCP push: 1.7-2.8 s at ~15 us CPU/block on BOTH nodes.
// =============================================================================================
static constexpr int kRdmaPushWindow = kRdmaPullWindow;       // signaled WRITEs kept posted
static constexpr int kRdmaBulkWindow = 8;                     // pieces in flight (512 MiB)

// [recv region 2026-09-23] Process-lifetime, pre-touched, pre-registered (LOCAL_WRITE|REMOTE_WRITE)
// receive region for the DESTINATION side of rdma_push (the source WRITEs into it) and of bulk
// (this side READs the source's whole arena into it). Created in main() when the transport/mode
// can need it, sized like the arena (cache x (1 + slack): the source's bulk region and any push
// payload fit, both sides run the same config), so no page allocation + zeroing + ibv_reg_mr sits
// inside a timed handoff. One handoff at a time per process (the OP20 try-lock) but guarded
// anyway; a handoff whose region does not fit, or that finds the region busy, takes the ad-hoc
// path and says so on its detail line (recv_region=adhoc). MIG_CACHE_RECV_REGION=0 disables it.
struct RdmaRecvRegion {
  std::mutex mu;
  void* base = nullptr;
  size_t len = 0;
  uint32_t lkey = 0, rkey = 0;
  bool busy = false;
  double touch_secs = 0, reg_secs = 0;
};
static RdmaRecvRegion g_rdma_recv;
static bool MigCacheRecvRegionOn() {
  static const bool on = [] {
    const char* e = getenv("MIG_CACHE_RECV_REGION");
    return !(e != nullptr && *e == '0');
  }();
  return on;
}
// The region for a handoff that needs `need` bytes, or nullptr (take the ad-hoc path).
static void* RdmaRecvRegionAcquire(uint64_t need, uint32_t* lkey, uint32_t* rkey) {
  std::lock_guard<std::mutex> g(g_rdma_recv.mu);
  if (g_rdma_recv.base == nullptr || g_rdma_recv.busy || need > g_rdma_recv.len) return nullptr;
  g_rdma_recv.busy = true;
  *lkey = g_rdma_recv.lkey;
  *rkey = g_rdma_recv.rkey;
  return g_rdma_recv.base;
}
static void RdmaRecvRegionRelease(void* p) {
  if (p == nullptr) return;
  std::lock_guard<std::mutex> g(g_rdma_recv.mu);
  if (p == g_rdma_recv.base) g_rdma_recv.busy = false;
}

// [push src 2026-09-27] MIG_CACHE_PUSH_SRC=stage: the source's process-lifetime staging region,
// kPushStagePieces slots of one 64 MiB piece each (256 MiB), allocated + pre-touched + registered
// (RegisterExtraRegion, local only: nothing is ever written INTO it by a peer) once in main(), so no
// allocation / page fault / ibv_reg_mr lands inside a timed handoff and the memlock budget sees it
// at startup (the memtable pool's and copy ring's budget lines count it as push_stage=). One push
// handoff uses it at a time. The per-destination dispatchers CAN run two push handoffs
// concurrently; the second one WAITS for the region (bounded by its own transfer deadline) instead
// of falling back to anything else -- a fallback would make the arm measure a different source
// mechanism. The wait is outside every timing token and gets its own '[warmup] src: push stage
// busy' line when it is non-zero.
static constexpr int kPushStagePieces = 4;   // staging slots = stage pieces in flight
struct PushStageRegion {
  std::mutex mu;
  std::condition_variable cv;
  char* base = nullptr;
  size_t len = 0;
  uint32_t lkey = 0;
  bool busy = false;
  double touch_secs = 0, reg_secs = 0;
};
static PushStageRegion g_push_stage;
// The region, or nullptr when it does not exist or the deadline passed while another handoff held
// it; *wait_secs = the time spent waiting either way.
static char* PushStageAcquire(const CacheTransferDeadline& deadline, double* wait_secs) {
  const auto t0 = std::chrono::steady_clock::now();
  std::unique_lock<std::mutex> g(g_push_stage.mu);
  const bool free_now = g_push_stage.base != nullptr &&
                        g_push_stage.cv.wait_until(g, deadline, [] { return !g_push_stage.busy; });
  *wait_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  if (!free_now) return nullptr;
  g_push_stage.busy = true;
  return g_push_stage.base;
}
static void PushStageRelease() {
  {
    std::lock_guard<std::mutex> g(g_push_stage.mu);
    g_push_stage.busy = false;
  }
  g_push_stage.cv.notify_one();
}

// ---- MIG_CACHE_TRANSPORT=rdma_push, source side -------------------------------------------------
// Same job, same destination, same catalog + arena filter as RelinkCacheHandoffRdma. What differs:
// the source posts the RDMA WRITEs itself (local = the Block payload inside the pinned arena,
// lkey = the arena MR's; window kRdmaPushWindow; completions polled) and tells the destination
// when everything is written. The destination admits only after that message, so a partially
// written grant (timeout, WR failure) is never admitted.
// [push gather 2026-09-23] Zero-copy grant = mode 2: the catalog goes out sorted by (arena class,
// HIGH first) and the destination answers with RUNS of consecutive same-class arena slots; each
// run is landed with ONE SGE gather-WRITE (PostWriteGather: nseg = run count, seg_len = class),
// so WRs, completions, grant bytes and destination allocator lock acquisitions all drop by ~the
// run length while the bytes on the wire and the zero copy on both sides stay identical. Mode 0
// (MIG_WARMUP_ZERO_COPY=0 at the destination) keeps one WRITE per block into a dense region.
// Memory safety: the leases pin the SOURCE payloads while the WRITEs read them; Close() (QP down)
// happens before Release() exactly as in the pull. The destination owns its region outright, so
// nothing on this side ever references destination memory after the ack.
// [push src 2026-09-27] MIG_CACHE_PUSH_SRC=stage|pin (see MigCachePushSrcGet): the blocks stay on
// the glibc heap, the catalog is sent in catalog order (HIGH -> LOW -> BOTTOM, no class sort: a
// class means nothing without an arena) with DENSE offsets, and the destination must answer grant
// mode 0 (its receive region). stage memcpy's pieces of <= 64 MiB into the registered staging
// region and WRITEs each piece once; pin registers the heap spans that hold the blocks (after the
// catalog is built, BEFORE it is sent) and gather-WRITEs from them. Both append push_src= pieces=
// stage_secs= pin_secs= pin_mb= pin_mrs= maps_secs= dereg_secs= src_cpu_secs= to the src line
// (src_cpu_secs for every source, arena included).
// [sst access stats 2026-10-04] MIG_CACHE_SELECT=file (see MigCacheSelectGet; stage|pin only): the
// handshake is version 5, the catalog header carries one {prefix, fg_hits, fg_misses, age,
// resident_bytes} record per relinked file (from the SelStatsSnapshot ExportRelink took before the src
// drop, while the files' TableReaders were still open), and the mode-0
// grant comes back with the destination's ACCEPT LIST (record indices in its emission order). The
// source then re-derives the dense offsets over exactly that subsequence with the same pure
// function the destination used (push_src_plan::DenseOffsetsForAccepted), plans/copies/WRITEs only
// the accepted records, reports written == n_accept, and appends select=file accepted=
// skipped_by_dst= to the src line. Declined records are never copied, written or counted as sent.
// CPU seconds of the CALLING thread (the dispatcher thread runs the whole source handoff).
static double PushThreadCpuSecs() {
  struct timespec ts{};
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) return 0.0;
  return static_cast<double>(ts.tv_sec) + static_cast<double>(ts.tv_nsec) * 1e-9;
}
// /proc/self/maps as one string (pin: the VMAs the heap spans are clipped to). false if unreadable.
static bool ReadProcSelfMaps(std::string* out) {
  out->clear();
  const int fd = open("/proc/self/maps", O_RDONLY | O_CLOEXEC);
  if (fd < 0) return false;
  char buf[1 << 16];
  bool ok = true;
  while (true) {
    const ssize_t n = read(fd, buf, sizeof(buf));
    if (n > 0) { out->append(buf, static_cast<size_t>(n)); continue; }
    if (n < 0 && errno == EINTR) continue;
    ok = n == 0;
    break;
  }
  close(fd);
  return ok && !out->empty();
}
static void RelinkCacheHandoffRdmaPush(std::string dhost, int dport,
                                       std::vector<std::string> cache_prefixes,
                                       SelStatsSnapshot sel_snap) {
  // [push src 2026-09-27] src_cpu_secs = this thread's CPU over the whole function: catalog, the
  // stage memcpy's / the pin registration, posting, AND the completion poll, which spins
  // (sched_yield between empty polls) -- so it is an upper bound on the work, not only the work.
  const double cpu0 = PushThreadCpuSecs();
  if (cache_prefixes.empty()) {
    fprintf(stderr, "[warmup] src: no stable relink block-cache prefixes; "
                    "cache handoff skipped "
                    "(no storage fallback)\n");
    return;
  }
  auto t0 = std::chrono::steady_clock::now();
  const CacheTransferDeadline deadline = NewCacheTransferDeadline();
  int fd = ConnectToShardForCacheWarmup(dhost, dport, deadline);
  if (fd < 0) { fprintf(stderr, "[warmup] src: connect to dst failed\n"); return; }
  ScopedFd scoped_fd(fd);
  uint8_t op = OP_MIG_CACHE_WARMUP;
  uint32_t magic = kCacheWarmupWireMagic;
  // [sst access stats 2026-10-04] select=file speaks version 5 (file table + accept list); off
  // stays at 3, so a select=off pair is byte-identical to today (wire.h).
  // [block hit count 2026-10-06] select=block speaks version 6 (access table + accept list).
  // select_any = either selecting mode: the accept list, the dense layout and the n_accept
  // accounting are shared; only the table the catalog carries differs.
  const bool select_file = MigCacheSelectFile();
  const bool select_block = MigCacheSelectBlock();
  const bool select_age = MigCacheSelectAge();   // [recency 2026-10-06] wire v7
  const bool select_any = select_file || select_block || select_age;
  uint16_t version = select_file    ? kCacheWarmupWireVersionSelect
                     : select_block ? kCacheWarmupWireVersionSelectBlock
                     : select_age   ? kCacheWarmupWireVersionSelectAge
                                    : kCacheWarmupWireVersion;
  uint16_t flags = kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPush;
  // [recv ring 2026-10-11] ring mode ORs the RecvRing flag in (the destination must run the same
  // MIG_CACHE_RECV_RING_MB, else BAD_HEADER = cold, wire.h); off: the preamble is byte-identical.
  const bool ring = MigCacheRecvRingOn();
  if (ring) flags |= kCacheWarmupWireFlagRecvRing;
  uint64_t max_entry_bytes = MigCacheMaxEntryBytes();
  struct iovec preamble[5] = {
      {&op, sizeof(op)}, {&magic, sizeof(magic)}, {&version, sizeof(version)},
      {&flags, sizeof(flags)}, {&max_entry_bytes, sizeof(max_entry_bytes)}};
  uint8_t ack = CACHE_WARMUP_ACK_BAD_HEADER;
  if (!CacheWritevN(fd, preamble, 5, deadline) ||
      !CacheReadN(fd, &ack, sizeof(ack), deadline) ||
      ack != CACHE_WARMUP_ACK_OK) {
    fprintf(stderr,
            "[warmup] src: destination rejected/failed versioned handshake "
            "(ack=%u, timeout=%ds, rdma_push=1: is the destination "
            "MIG_CACHE_TRANSPORT=rdma_push and rdma_built=1?%s)\n",
            static_cast<unsigned>(ack), MigCacheIoTimeoutSeconds(),
            ring ? " recv_ring=1: is the destination's MIG_CACHE_RECV_RING_MB set too?" : "");
    return;
  }
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  // [push src 2026-09-27] stage: the staging region this handoff holds. Declared BEFORE the
  // catalog/peer/teardown so that, when the write loop could not drain (WRITEs possibly still
  // reading a slot), it is released only after teardown's Close() destroyed the QP; a drained loop
  // releases it early (the next handoff may start copying while this one waits for the ack).
  struct StageHold {
    bool held = false;
    void Release() {
      if (!held) return;
      held = false;
      PushStageRelease();
    }
    ~StageHold() { Release(); }
  } stage_hold;
  std::unique_ptr<rocksdb::CacheWarmupPullCatalog> catalog;
  std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
  rdma::RdmaPeer& peer = *peer_holder;
  struct Teardown {
    rdma::RdmaPeer& p;
    std::unique_ptr<rocksdb::CacheWarmupPullCatalog>& c;
    bool done = false;
    void Run() {
      if (done) return;
      done = true;
      p.Close();
      if (c) c->Release();
    }
    ~Teardown() { Run(); }
  } teardown{peer, catalog};
  std::string err;
  const std::string local_ip = LocalIpOfSocket(fd);
  // [push src 2026-09-27] stage/pin never read through the arena (there is none) nor an ODP MR:
  // arena_mem is false for them, so the catalog keeps every block (no arena filter) and the setup
  // below registers nothing; their lkeys are the staging region's / the per-handoff pin spans'.
  const MigCachePushSrc push_src = MigCachePushSrcGet();
  const bool arena_free = push_src != MIG_PS_ARENA;
  const bool arena_mem = MigCacheRdmaMemoryArena() && !arena_free;
  const char* const memory_name = arena_free ? "none" : MigCacheRdmaMemoryName();
  // lkey of the MR the WRITEs read their payload from: the arena MR (registered at startup), or
  // in odp mode the per-handoff implicit-ODP MR (any heap address; first-touch NIC faults apply
  // to the WRITE's source pages exactly as they did to the pull's READ targets).
  uint32_t local_lkey = 0;
  bool setup_ok = peer.Open(local_ip, &err);
  if (setup_ok && push_src == MIG_PS_STAGE) {
    if (g_push_stage.base == nullptr) {   // main() makes it fatal; defensive
      err = "MIG_CACHE_PUSH_SRC=stage but no staging region is registered on the process device";
      setup_ok = false;
    } else {
      local_lkey = g_push_stage.lkey;
    }
  } else if (setup_ok && push_src == MIG_PS_PIN) {
    // lkeys come from the per-handoff spans registered after the catalog
  } else if (setup_ok && arena_mem) {
    if (!g_rdma_dev || !g_rdma_dev->has_arena() || !g_cache_arena) {
      err = "MIG_CACHE_RDMA_MEMORY=arena but no pinned arena is registered on the process device";
      setup_ok = false;
    } else {
      local_lkey = g_rdma_dev->arena_lkey();
    }
  } else if (setup_ok) {
    setup_ok = peer.RegisterImplicitOdp(&err);
    if (setup_ok) local_lkey = peer.odp_lkey();
  }
  // No remote_write here: nothing is written INTO the source; only the destination's QP needs it.
  // [push gather 2026-09-23] max_send_sge = min(device max_sge, MIG_WARMUP_GATHER_MAX) so that
  // PostWriteGather() can carry a whole run (and the knob can lower the QP's SGE width should a
  // provider refuse the device maximum); every other QP in this file keeps the default 1. The
  // same value is advertised to the destination as src_max_sge (it sizes the runs by it).
  const int src_sge_cap = std::max(1, std::min(peer.max_sge(), MigWarmupGatherMax()));
  if (setup_ok) {
    setup_ok = peer.CreateQp(kRdmaPushWindow, &err, /*remote_write=*/false,
                             /*max_send_sge=*/src_sge_cap);
  }
  if (!setup_ok) {
    fprintf(stderr, "[warmup] src: rdma setup failed (local_ip=%s memory=%s transport=rdma_push "
                    "push_src=%s): %s\n",
            local_ip.c_str(), memory_name, MigCachePushSrcName(), err.c_str());
    return;
  }
  const auto t_cat0 = std::chrono::steady_clock::now();   // [push gather] catalog_secs starts here
  rocksdb::CacheDumpOptions cdo;
  cdo.clock = rocksdb::SystemClock::Default().get();
  std::unique_ptr<rocksdb::CacheDumper> dumper;
  s = rocksdb::NewDefaultCacheDumper(cdo, g_block_cache, nullptr, &dumper);
  if (s.ok()) s = dumper->SetDumpFilterPrefixes(cache_prefixes);
  if (s.ok()) {
    rocksdb::CacheWarmupOptions warmup_options;
    warmup_options.max_entry_bytes = max_entry_bytes;
    warmup_options.max_entries = MigBlockCacheMaxEntries();
    warmup_options.max_total_bytes = MigBlockCacheMaxTotalBytes();
    warmup_options.max_transfer_duration_micros =
        CacheTransferRemainingMicros(deadline);
    s = dumper->CatalogWarmupDataBlocksForPull(warmup_options, &catalog, &ws);
  }
  uint64_t received = 0, admitted = 0, duplicate = 0, rejected = 0, ack_bytes = 0;
  uint64_t written = 0, written_bytes = 0, write_failed = 0, region_len = 0;
  uint64_t arena_skipped = 0, arena_skipped_bytes = 0;
  uint64_t no_slot = 0;          // grant mode 2: records of runs the destination could not slot
  unsigned grant_mode = 0;       // 0 = receive region (MIG_WARMUP_ZERO_COPY=0 there), 2 = slot runs
  double dst_secs = 0.0, write_secs = 0.0;
  // [push gather 2026-09-23] gather accounting + the per-phase split of this side's time.
  uint64_t gather_wrs = 0, runs = 0;
  unsigned run_max = 0;
  double catalog_secs = 0.0, grant_wait_secs = 0.0, post_secs = 0.0, done_wait_secs = 0.0;
  bool timed_out = false;
  unsigned status = 1;
  std::string first_write_err;
  // [push src 2026-09-27] stage/pin accounting (zeros for the arena source). stage_pieces = stage
  // WRITEs posted; pin_bytes / pin_mrs = the registered heap spans; the pin's gather-WRITEs count
  // in gather_wrs (gather_max = the SGE cap they were cut by).
  uint64_t stage_pieces = 0, pin_mrs = 0, pin_bytes = 0;
  double stage_secs = 0.0, pin_secs = 0.0, maps_secs = 0.0, dereg_secs = 0.0;
  // [sst access stats 2026-10-04] select=file accounting (all 0 under off, and nothing is logged):
  // n_accept = records the destination asked for, skipped_by_dst = catalog records it declined,
  // sel_files = file-table records shipped, sel_files_open = those with an open reader here.
  uint64_t n_accept = 0, skipped_by_dst = 0, sel_files = 0, sel_files_open = 0;
  double age_shift_s = 0.0;   // [recency 2026-10-06] catalog build -> send: added to every age
  // [recv ring 2026-10-11] ring accounting (all 0 with the ring off, and nothing is logged then):
  // ring_slots = the granted slot count, ring_ready_sent = pieces announced ready (ring_pieces=),
  // ring_credits = credits taken, ring_dst_abort = a status-1 credit arrived (no further credit
  // follows, the ack does), credit_wait_secs = time spent waiting for a slot's credit.
  uint32_t ring_slots = 0;
  uint64_t ring_ready_sent = 0, ring_credits = 0;
  bool ring_dst_abort = false;
  double credit_wait_secs = 0.0;
  if (s.ok() && catalog) {
    const std::vector<rocksdb::CacheWarmupPulledBlock>& blocks = catalog->blocks();
    if (blocks.size() > std::numeric_limits<uint32_t>::max()) {
      s = rocksdb::Status::InvalidArgument("catalog exceeds uint32 wire count");
    } else {
      const rdma::RdmaEndpoint local = peer.Local();
      // [push gather 2026-09-23] cls = the destination slot class this block needs, computed from
      // len exactly as the destination does (ClassBytes(len)); NOT this side's UsableSize, which
      // can be one class larger (RocksDB allocated len + 5 B trailer) and would overrun the
      // neighbouring destination slot of a run. 0 = above the max class -> the destination skips
      // it (no_slot). key points into the (const) catalog, which the leases keep alive.
      // [block hit count 2026-10-06] hits / age_us: the block's lookup hits since it entered this
      // cache and its time here as of now (select=block only; 0 / 0 otherwise). age 0 = the entry
      // predates the counting switch (cannot happen: it is set before the DB opens) or a clock that
      // stepped back; the destination treats it as cold.
      struct PushItem {
        uint64_t addr; uint32_t len; uint64_t off; uint8_t prio; uint32_t cls; const std::string* key;
        uint32_t hits; uint64_t age_us;
      };
      std::vector<PushItem> items;
      items.reserve(blocks.size());
      std::string recs;
      recs.reserve(blocks.size() * kCacheWarmupRdmaPushRecordBytes);
      uint64_t wire_payload = 0, next_off = 0;
      // the clock LRUHandle::insert_time_us is stamped with (SystemClock::Default())
      const uint64_t cat_now_us =
          (select_block || select_age) ? rocksdb::SystemClock::Default()->NowMicros() : 0;
      size_t hdr_sum_off = 0, hdr_atab_off = 0;   // where the ages sit in hdr (re-stamped before the send)
      // [recency 2026-10-06] select=age: per pool {bytes, oldest age, newest age} of the catalog
      uint64_t pool_bytes[3] = {0, 0, 0}, pool_oldest[3] = {0, 0, 0}, pool_newest[3] = {0, 0, 0};
      bool pool_any[3] = {false, false, false};
      for (const rocksdb::CacheWarmupPulledBlock& b : blocks) {
        if (b.key.size() != 16 || b.data == nullptr || b.size == 0 ||
            b.size > std::numeric_limits<uint32_t>::max()) {
          s = rocksdb::Status::Corruption("catalog entry violates the 16 B key / u32 len contract");
          break;
        }
        const uint64_t addr = reinterpret_cast<uint64_t>(b.data);
        const uint32_t len = static_cast<uint32_t>(b.size);
        if (arena_mem && !g_cache_arena->Contains(b.data)) {
          ++arena_skipped;  // same rule as the pull: not readable through the arena lkey
          arena_skipped_bytes += len;
          continue;
        }
        // Sequential, 64 B aligned offsets (mode 0 only): the destination's region is dense (no
        // size-class rounding) and every WRITE target starts on a cache line. Assigned before the
        // sort below; they are absolute, so record order does not matter to the region path.
        const uint64_t off = next_off;
        if (arena_free) {
          // [push src 2026-09-27] DENSE offsets instead (off[i+1] = off[i] + len[i]) in catalog
          // order: pin's gather-WRITE lands its segments back-to-back (a gap would need a pad
          // segment), and a stage piece is then one contiguous memcpy target. Wire unchanged, no
          // version bump: the record still carries key/prio/len/off, and the destination's mode-0
          // path only bounds off+len (region_len = max(off+len), items outside it are invalid) and
          // copies each block out of the region, so it neither needs nor checks the alignment.
          next_off = off + len;
        } else {
          next_off = (off + len + kCacheWarmupRdmaPushOffsetAlign - 1) /
                     kCacheWarmupRdmaPushOffsetAlign * kCacheWarmupRdmaPushOffsetAlign;
        }
        const uint32_t cls = (arena_mem && g_cache_arena)
                                 ? static_cast<uint32_t>(g_cache_arena->ClassBytes(len)) : 0;
        // block: age = time in this cache (since insert); age: time since the last reference
        const uint64_t age_us =
            (select_block && b.insert_time_us > 0 && cat_now_us > b.insert_time_us)
                ? cat_now_us - b.insert_time_us
            : (select_age && b.last_ref_us > 0 && cat_now_us > b.last_ref_us)
                ? cat_now_us - b.last_ref_us : 0;
        if (select_age) {
          const unsigned p = static_cast<unsigned>(b.priority) > 2 ? 2 : static_cast<unsigned>(b.priority);
          pool_bytes[p] += len;
          if (age_us > 0) {
            pool_oldest[p] = pool_any[p] ? std::max(pool_oldest[p], age_us) : age_us;
            pool_newest[p] = pool_any[p] ? std::min(pool_newest[p], age_us) : age_us;
            pool_any[p] = true;
          }
        }
        items.push_back(PushItem{addr, len, off, static_cast<uint8_t>(b.priority), cls, &b.key,
                                 (select_block || select_age) ? b.hits : 0u, age_us});
        wire_payload += len;
      }
      region_len = next_off;
      // [push gather 2026-09-23] same-class records consecutive (class ascending), HIGH first
      // inside a class (the wire priority enum is 0 HIGH, 1 LOW, 2 BOTTOM) so the destination's
      // runs -- and the HIGH insert phase -- see them in that order. stable: hash order kept.
      // [push src 2026-09-27] skipped for stage/pin: cls is 0 without an arena, and the records
      // must go out in offset order (= catalog order, HIGH -> LOW -> BOTTOM) for the dense region.
      if (!arena_free) {
        std::stable_sort(items.begin(), items.end(), [](const PushItem& a, const PushItem& b) {
          return a.cls != b.cls ? a.cls < b.cls : a.prio < b.prio;
        });
      }
      for (const PushItem& it : items) RdmaPutCatalogRecord(&recs, *it.key, it.prio, it.len, it.off);
      const uint32_t count = static_cast<uint32_t>(items.size());
      const uint64_t payload_bytes = wire_payload;
      const uint16_t src_max_sge = static_cast<uint16_t>(src_sge_cap);   // <= 64
      std::string hdr;
      hdr.reserve(sizeof(local) + sizeof(count) + sizeof(src_max_sge) + sizeof(payload_bytes) +
                  recs.size());
      hdr.append(reinterpret_cast<const char*>(&local), sizeof(local));
      hdr.append(reinterpret_cast<const char*>(&count), sizeof(count));
      hdr.append(reinterpret_cast<const char*>(&src_max_sge), sizeof(src_max_sge));
      hdr.append(reinterpret_cast<const char*>(&payload_bytes), sizeof(payload_bytes));
      if (select_file) {
        // [sst access stats 2026-10-04] wire v5: the per-file access table rides between the header
        // and the records. One record per relinked file = the catalog's prefix filter (so the
        // destination excludes exactly these just-relinked files from its own hit density), in
        // filter order, plus -- defensively -- any catalog prefix the filter did not list, so every
        // record maps to a table entry. Filled from the snapshot ExportRelink took BEFORE the src
        // drop (SelStatsSnapshot: after the drop the readers of these files get evicted): a file
        // without an open reader at that moment had not been read since its reader was evicted ->
        // hits = misses = 0, age = 0 (the destination treats it as cold). resident_bytes = this
        // catalog's bytes of the file = what the destination would receive for it.
        if (!sel_snap.taken) {
          fprintf(stderr, "[warmup] src: ★SELECT no per-SST snapshot (%s): every file is shipped as "
                          "cold, the destination will accept nothing\n",
                  sel_snap.err.empty() ? "not taken" : sel_snap.err.c_str());
        }
        const std::vector<rocksdb::SstAccessStats>& stats = sel_snap.files;
        const uint64_t now_us = sel_snap.now_micros;
        std::unordered_map<std::string, const rocksdb::SstAccessStats*> by_prefix;
        by_prefix.reserve(stats.size());
        for (const rocksdb::SstAccessStats& a : stats) {
          by_prefix.emplace(std::string(a.cache_key_prefix, sizeof(a.cache_key_prefix)), &a);
        }
        std::unordered_map<std::string, uint64_t> resident;   // prefix -> catalog bytes of the file
        std::vector<std::string> table_order;                  // distinct 8-byte prefixes, filter first
        resident.reserve(cache_prefixes.size() + 16);
        table_order.reserve(cache_prefixes.size() + 16);
        for (const std::string& pfx : cache_prefixes) {
          if (pfx.size() != 8) continue;   // never (CommonPrefixSlice is 8 B); unmatchable anyway
          if (resident.emplace(pfx, 0).second) table_order.push_back(pfx);
        }
        for (const PushItem& it : items) {
          const std::string pfx = it.key->substr(0, 8);
          auto ins = resident.emplace(pfx, 0);
          if (ins.second) table_order.push_back(pfx);
          ins.first->second += it.len;
        }
        std::string ftab;
        ftab.reserve(table_order.size() * kCacheWarmupRdmaPushFileRecordBytes);
        for (const std::string& pfx : table_order) {
          uint64_t hits = 0, misses = 0, age = 0;
          const auto a = by_prefix.find(pfx);
          if (a != by_prefix.end()) {
            hits = a->second->fg_data_block_hits;
            misses = a->second->fg_data_block_misses;
            // age 0 = "no rate" (wire.h); a wall clock that stepped back must not turn a busy
            // file into an enormous rate.
            age = now_us > a->second->open_time_micros ? now_us - a->second->open_time_micros : 0;
            if (age > 0) sel_files_open++;
          }
          const uint64_t res = resident[pfx];
          ftab.append(pfx.data(), 8);
          ftab.append(reinterpret_cast<const char*>(&hits), sizeof(hits));
          ftab.append(reinterpret_cast<const char*>(&misses), sizeof(misses));
          ftab.append(reinterpret_cast<const char*>(&age), sizeof(age));
          ftab.append(reinterpret_cast<const char*>(&res), sizeof(res));
        }
        const uint32_t nfiles = static_cast<uint32_t>(table_order.size());
        sel_files = nfiles;
        hdr.append(reinterpret_cast<const char*>(&nfiles), sizeof(nfiles));
        hdr.append(ftab);
      }
      if (select_age) {
        // [recency 2026-10-06] wire v7: the pool summary precedes the records (wire.h)
        hdr_sum_off = hdr.size();
        for (unsigned p = 0; p < 3; p++) {
          hdr.append(reinterpret_cast<const char*>(&pool_bytes[p]), sizeof(uint64_t));
          hdr.append(reinterpret_cast<const char*>(&pool_oldest[p]), sizeof(uint64_t));
          hdr.append(reinterpret_cast<const char*>(&pool_newest[p]), sizeof(uint64_t));
        }
        fprintf(stderr,
                "[warmup] src: age pools: high(mb=%.1f oldest_s=%.1f newest_s=%.3f) "
                "low(mb=%.1f oldest_s=%.1f newest_s=%.3f) bottom(mb=%.1f oldest_s=%.1f newest_s=%.3f)\n",
                pool_bytes[0] / 1048576.0, pool_oldest[0] * 1e-6, pool_newest[0] * 1e-6,
                pool_bytes[1] / 1048576.0, pool_oldest[1] * 1e-6, pool_newest[1] * 1e-6,
                pool_bytes[2] / 1048576.0, pool_oldest[2] * 1e-6, pool_newest[2] * 1e-6);
      }
      hdr.append(recs);
      if (select_block || select_age) {
        // [block hit count 2026-10-06] wire v6 / v7: the access table follows the records, one
        // 12 B entry per record in record order (wire.h); under age the age is since the LAST
        // REFERENCE, not since the insert.
        std::string atab;
        atab.reserve(items.size() * kCacheWarmupRdmaPushAccessRecordBytes);
        for (const PushItem& it : items) {
          atab.append(reinterpret_cast<const char*>(&it.hits), sizeof(it.hits));
          atab.append(reinterpret_cast<const char*>(&it.age_us), sizeof(it.age_us));
        }
        hdr_atab_off = hdr.size();
        hdr.append(atab);
      }
      catalog_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_cat0).count();
      // [push src 2026-09-27] stage/pin source resources, set up AFTER the catalog is built
      // (catalog_secs excludes them) and BEFORE it is sent, so grant_wait_secs stays the
      // destination's own reaction time and post_secs the pure write loop, and a failure here
      // aborts with nothing sent (the socket closes; the destination logs its failed catalog read
      // and runs cold, exactly as for a malformed catalog). stage: plan the pieces + take the
      // staging region. pin: /proc/self/maps -> one page-aligned span per rw VMA holding blocks ->
      // raise RLIMIT_MEMLOCK for the process total -> RegisterPinned each span on this handoff's
      // peer (Close() drops any span still registered, after destroying the QP).
      // Why pinning a heap span is safe: every span ends at (the page of) a live, leased block, so
      // glibc cannot trim its heap below that end while the MR exists (it only returns memory above
      // the top chunk, and a heap holding a live chunk is never unmapped); memory freed INSIDE a
      // span stays pinned by the MR until the dereg (harmless: malloc may reuse it, or madvise it
      // away and the MR keeps a stale physical page -- no WRITE ever reads a freed byte); and the
      // WRITEs read only the leased blocks, which are neither freed nor rewritten while leased.
      std::vector<push_src_plan::StagePiece> stage_plan;
      push_src_plan::PinPlan pin_plan;
      std::vector<uint32_t> pin_lkeys;   // one per registered span, in span order
      if (s.ok() && count > 0 && push_src == MIG_PS_STAGE) {
        size_t bad = 0;
        // [sst access stats 2026-10-04] select=file: the pieces can only be cut once the accept
        // list is known (after the grant, below); only the staging region is taken here, so a busy
        // region still aborts before anything is sent, exactly as today.
        if (!select_any &&
            !push_src_plan::PlanStagePieces(
                items.size(), [&](size_t i) { return items[i].off; },
                [&](size_t i) { return items[i].len; }, kRdmaBulkPieceBytes, &stage_plan, &bad)) {
          ios = rocksdb::IOStatus::Corruption(
              "stage plan: record " + std::to_string(bad) + " (len " +
              std::to_string(bad < items.size() ? items[bad].len : 0) +
              ") exceeds a 64 MiB staging slot or breaks the dense offsets");
        } else {
          double wait_secs = 0.0;
          if (PushStageAcquire(deadline, &wait_secs) == nullptr) {
            timed_out = true;
            ios = rocksdb::IOStatus::TimedOut("stage region still busy at the transfer deadline");
          } else {
            stage_hold.held = true;
          }
          if (wait_secs >= 0.001 || !stage_hold.held) {
            fprintf(stderr, "[warmup] src: push stage busy: waited %.3fs for the staging region "
                            "(a concurrent push handoff held it)%s\n",
                    wait_secs, stage_hold.held ? "" : " -- deadline passed, handoff aborted");
          }
        }
      } else if (s.ok() && count > 0 && push_src == MIG_PS_PIN) {
        const auto t_maps0 = std::chrono::steady_clock::now();
        std::string maps;
        const bool maps_ok = ReadProcSelfMaps(&maps);
        const std::vector<push_src_plan::Vma> vmas =
            maps_ok ? push_src_plan::ParseRwVmas(maps) : std::vector<push_src_plan::Vma>();
        maps_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_maps0).count();
        const long page = sysconf(_SC_PAGESIZE);
        if (vmas.empty()) {
          ios = rocksdb::IOStatus::IOError("pin: /proc/self/maps unreadable or without rw mappings");
        } else {
          push_src_plan::BuildPinSpans(
              vmas, items.size(), [&](size_t i) { return items[i].addr; },
              [&](size_t i) { return items[i].len; },
              static_cast<uint64_t>(page > 0 ? page : 4096), &pin_plan);
          if (pin_plan.unplaced > 0) {
            // Must not happen with glibc heap blocks; never drop them silently -- the destination
            // expects every cataloged block (src_written == count).
            const PushItem& it = items[pin_plan.first_unplaced];
            ios = rocksdb::IOStatus::IOError(
                "pin: " + std::to_string(pin_plan.unplaced) + " of " + std::to_string(count) +
                " cataloged blocks are not inside one rw mapping (pin_skipped; first: record " +
                std::to_string(pin_plan.first_unplaced) + " len " + std::to_string(it.len) + ")");
            fprintf(stderr, "[warmup] src: ★PIN_SKIPPED=%zu of %u blocks not inside one rw VMA "
                            "(first addr=0x%llx len=%u, %zu rw VMAs); handoff aborted\n",
                    pin_plan.unplaced, count, (unsigned long long)it.addr, it.len, vmas.size());
          } else {
            pin_bytes = pin_plan.bytes;
            std::string note;
            rdma::RaiseMemlockAtLeast(
                static_cast<size_t>(pin_bytes) + (g_rdma_dev ? g_rdma_dev->pinned_bytes() : 0), &note);
            const auto t_pin0 = std::chrono::steady_clock::now();
            pin_lkeys.reserve(pin_plan.spans.size());
            for (size_t k = 0; k < pin_plan.spans.size(); k++) {
              const push_src_plan::PinSpan& sp = pin_plan.spans[k];
              uint32_t lk = 0;
              if (!peer.RegisterPinned(reinterpret_cast<void*>(sp.start),
                                       static_cast<size_t>(sp.end - sp.start), &lk, &err)) {
                ios = rocksdb::IOStatus::IOError(
                    "pin: RegisterPinned(span " + std::to_string(k) + "/" +
                    std::to_string(pin_plan.spans.size()) + ", " +
                    std::to_string((sp.end - sp.start) >> 20) + " MiB; all spans " +
                    std::to_string(pin_bytes >> 20) + " MiB + device-pinned " +
                    std::to_string((g_rdma_dev ? g_rdma_dev->pinned_bytes() : 0) >> 20) +
                    " MiB): " + err + " [" + note + "]");
                break;
              }
              pin_lkeys.push_back(lk);
            }
            pin_mrs = pin_lkeys.size();
            pin_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_pin0).count();
          }
        }
      }
      rdma::RdmaEndpoint remote{};
      uint64_t region_addr = 0;
      uint32_t region_rkey = 0;
      // [push gather] grant mode 2: runs in record order (addr 0 = skipped run).
      struct GrantRun { uint16_t count; uint32_t cls; uint64_t addr; };
      std::vector<GrantRun> grant_runs;
      // [sst access stats 2026-10-04] select=file, grant mode 0: the destination's accept list
      // (record indices in its emission order) and the dense offsets re-derived over it -- the
      // same function the destination ran (push_src_plan::DenseOffsetsForAccepted), so accepted
      // record k is read from items[accept[k]] and lands at region_addr + acc_off[k]. Empty under off.
      std::vector<uint32_t> accept;
      std::vector<uint64_t> acc_off;
      uint64_t acc_total = 0;
      bool exchanged = false;
      uint8_t mode_byte = 0;
      char region_tuple[kCacheWarmupRdmaPushRegionBytes];
      // [recency 2026-10-06] select=age: the ages were stamped when the catalog was built, and the
      // stage/pin setup above ran since (a wait for a busy staging region, /proc/self/maps, GBs of
      // pins: 0.1 s to seconds). Shift every age by that time now, right before the send, so the
      // destination's "now - age" is the block's real last reference and not that much later
      // (the error is one-directional: it would favour the incoming blocks over this node's own).
      // Record k of the table is items[k]: the sort above ran before the table was built.
      if (select_age && s.ok() && ios.ok()) {
        const uint64_t send_now_us = rocksdb::SystemClock::Default()->NowMicros();
        const uint64_t shift = send_now_us > cat_now_us ? send_now_us - cat_now_us : 0;
        age_shift_s = static_cast<double>(shift) * 1e-6;
        if (shift > 0) {
          for (size_t k = 0; k < items.size(); k++) {
            if (items[k].age_us == 0) continue;   // unknown stays unknown
            const uint64_t v = items[k].age_us + shift;
            memcpy(&hdr[hdr_atab_off + k * kCacheWarmupRdmaPushAccessRecordBytes + sizeof(uint32_t)],
                   &v, sizeof(v));
          }
          for (unsigned p = 0; p < 3; p++) {
            if (!pool_any[p]) continue;
            const uint64_t o = pool_oldest[p] + shift, nw = pool_newest[p] + shift;
            memcpy(&hdr[hdr_sum_off + (p * 3 + 1) * sizeof(uint64_t)], &o, sizeof(o));
            memcpy(&hdr[hdr_sum_off + (p * 3 + 2) * sizeof(uint64_t)], &nw, sizeof(nw));
          }
        }
      }
      const auto t_grant0 = std::chrono::steady_clock::now();
      if (!s.ok() || !ios.ok()) {
        // Malformed catalog: nothing was sent, the socket closes, the destination logs and runs cold.
        // [push src 2026-09-27] same for a stage/pin setup failure above (ios).
      } else if (!CacheWriteN(fd, hdr.data(), hdr.size(), deadline) ||
                 !CacheReadN(fd, &remote, sizeof(remote), deadline) ||
                 !CacheReadN(fd, &mode_byte, sizeof(mode_byte), deadline)) {
        ios = rocksdb::IOStatus::IOError("cache-warmup rdma push catalog exchange");
      } else if (ring) {
        // [recv ring 2026-10-11] grant mode 3: [region_addr u64][region_rkey u32][region_len u64]
        // [slot_bytes u32][slots u32], then the accept list under select exactly as under mode 0
        // (wire.h). A destination that accepted the RecvRing flag answers nothing else. The pieces
        // are planned below, once the send positions are known.
        char ring_tuple[kCacheWarmupRdmaPushRingGrantBytes];
        uint64_t ring_len_wire = 0;
        uint32_t slot_bytes_wire = 0;
        bool grant_read = false;
        if (mode_byte != kCacheWarmupRdmaPushGrantRing) {
          ios = rocksdb::IOStatus::Corruption(
              "rdma push grant: mode " + std::to_string(static_cast<unsigned>(mode_byte)) +
              " to a ring-mode source (expected " +
              std::to_string(static_cast<unsigned>(kCacheWarmupRdmaPushGrantRing)) + ")");
        } else if (!CacheReadN(fd, ring_tuple, sizeof(ring_tuple), deadline)) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring grant read");
        } else {
          size_t o = 0;
          memcpy(&region_addr, ring_tuple + o, sizeof(region_addr)); o += sizeof(region_addr);
          memcpy(&region_rkey, ring_tuple + o, sizeof(region_rkey)); o += sizeof(region_rkey);
          memcpy(&ring_len_wire, ring_tuple + o, sizeof(ring_len_wire)); o += sizeof(ring_len_wire);
          memcpy(&slot_bytes_wire, ring_tuple + o, sizeof(slot_bytes_wire)); o += sizeof(slot_bytes_wire);
          memcpy(&ring_slots, ring_tuple + o, sizeof(ring_slots));
          grant_read = true;
          if (select_any) {
            uint32_t n_wire = 0;
            if (!CacheReadN(fd, &n_wire, sizeof(n_wire), deadline)) {
              ios = rocksdb::IOStatus::IOError("cache-warmup rdma push accept count read");
              grant_read = false;
            } else if (n_wire > count) {
              ios = rocksdb::IOStatus::Corruption("rdma push accept list: " + std::to_string(n_wire) +
                                                  " accepted of " + std::to_string(count) + " records");
              grant_read = false;
            } else {
              accept.resize(n_wire);
              if (n_wire > 0 &&
                  !CacheReadN(fd, accept.data(), accept.size() * kCacheWarmupRdmaPushAcceptIndexBytes,
                              deadline)) {
                ios = rocksdb::IOStatus::IOError("cache-warmup rdma push accept list read");
                grant_read = false;
              }
            }
          }
        }
        if (grant_read) {
          exchanged = true;
          grant_mode = kCacheWarmupRdmaPushGrantRing;
          grant_wait_secs =
              std::chrono::duration<double>(std::chrono::steady_clock::now() - t_grant0).count();
          size_t bad = 0;
          if (select_any &&
              !push_src_plan::DenseOffsetsForAccepted(
                  accept.data(), accept.size(), count,
                  [&](uint32_t i) { return items[i].len; }, &acc_off, &acc_total, &bad)) {
            ios = rocksdb::IOStatus::Corruption(
                "rdma push accept list: index " + std::to_string(accept[bad]) + " at position " +
                std::to_string(bad) + " is out of range or repeated");
            exchanged = false;   // as under mode 0: no done message, no ack read -- the socket closes
          } else {
            if (select_any) {
              n_accept = accept.size();
              skipped_by_dst = count - n_accept;
              region_len = acc_total;   // the payload streamed through the ring (region_mb=)
            }
            // want = the destination will wait for ring messages (same rule as mode 0's region_open)
            const bool want = select_any ? n_accept > 0 : count > 0;
            if (want && region_addr == 0) {
              ios = select_any ? rocksdb::IOStatus::Corruption(
                                     "rdma push: " + std::to_string(n_accept) +
                                     " records accepted but no receive ring")
                               : rocksdb::IOStatus::IOError("destination declined the rdma push");
            } else if (want && (slot_bytes_wire != kRdmaBulkPieceBytes || ring_slots == 0 ||
                                ring_len_wire != static_cast<uint64_t>(ring_slots) * slot_bytes_wire)) {
              ios = rocksdb::IOStatus::Corruption(
                  "rdma push ring grant geometry: slots=" + std::to_string(ring_slots) +
                  " slot_bytes=" + std::to_string(slot_bytes_wire) + " len=" +
                  std::to_string(ring_len_wire) + " (expected slot_bytes=" +
                  std::to_string(kRdmaBulkPieceBytes) + " = this source's piece, len = slots x slot_bytes)");
            } else if (want && !peer.Connect(remote, &err)) {
              ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
            }
          }
        }
      } else if (mode_byte == kCacheWarmupRdmaPushGrantRegion) {
        // [warmup insert] grant mode 0: one receive region (region_addr, rkey), as before.
        if (!CacheReadN(fd, region_tuple, sizeof(region_tuple), deadline)) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma push region grant read");
        } else if (select_any) {
          // [sst access stats 2026-10-04] wire v5/v6: [n_accept u32][n_accept x u32] follow the tuple.
          // n_accept == 0 = nothing worth sending or a decline (region 0): no Connect, no done
          // message, the ack tells which (wire.h). n_accept > 0 with region 0 is a protocol error.
          uint32_t n_wire = 0;
          if (!CacheReadN(fd, &n_wire, sizeof(n_wire), deadline)) {
            ios = rocksdb::IOStatus::IOError("cache-warmup rdma push accept count read");
          } else if (n_wire > count) {
            ios = rocksdb::IOStatus::Corruption("rdma push accept list: " + std::to_string(n_wire) +
                                                " accepted of " + std::to_string(count) + " records");
          } else {
            accept.resize(n_wire);
            if (n_wire > 0 &&
                !CacheReadN(fd, accept.data(), accept.size() * kCacheWarmupRdmaPushAcceptIndexBytes,
                            deadline)) {
              ios = rocksdb::IOStatus::IOError("cache-warmup rdma push accept list read");
            } else {
              exchanged = true;
              grant_wait_secs =
                  std::chrono::duration<double>(std::chrono::steady_clock::now() - t_grant0).count();
              memcpy(&region_addr, region_tuple, sizeof(region_addr));
              memcpy(&region_rkey, region_tuple + sizeof(region_addr), sizeof(region_rkey));
              size_t bad = 0;
              if (!push_src_plan::DenseOffsetsForAccepted(
                      accept.data(), accept.size(), count,
                      [&](uint32_t i) { return items[i].len; }, &acc_off, &acc_total, &bad)) {
                ios = rocksdb::IOStatus::Corruption(
                    "rdma push accept list: index " + std::to_string(accept[bad]) + " at position " +
                    std::to_string(bad) + " is out of range or repeated");
                // Not exchanged: no done message and no ack read -- closing the socket ends the
                // destination's done-read at once instead of both sides waiting out the I/O timeout.
                exchanged = false;
              } else {
                n_accept = accept.size();
                skipped_by_dst = count - n_accept;
                region_len = acc_total;   // the region actually granted (region_mb= on the src line)
                if (n_accept > 0 && region_addr == 0) {
                  ios = rocksdb::IOStatus::Corruption("rdma push: " + std::to_string(n_accept) +
                                                      " records accepted but no receive region");
                } else if (n_accept > 0 && !peer.Connect(remote, &err)) {
                  ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
                } else if (n_accept > 0 && push_src == MIG_PS_STAGE) {
                  // The deferred stage plan: pieces over the ACCEPTED subsequence at its dense
                  // offsets (the pre-send plan is skipped under select=file, see above).
                  if (!push_src_plan::PlanStagePieces(
                          n_accept, [&](size_t k) { return acc_off[k]; },
                          [&](size_t k) { return items[accept[k]].len; }, kRdmaBulkPieceBytes,
                          &stage_plan, &bad)) {
                    ios = rocksdb::IOStatus::Corruption(
                        "stage plan (accepted): position " + std::to_string(bad) + " (len " +
                        std::to_string(bad < n_accept ? items[accept[bad]].len : 0) +
                        ") exceeds a 64 MiB staging slot or breaks the dense offsets");
                  }
                }
              }
            }
          }
        } else {
          exchanged = true;
          grant_wait_secs =
              std::chrono::duration<double>(std::chrono::steady_clock::now() - t_grant0).count();
          memcpy(&region_addr, region_tuple, sizeof(region_addr));
          memcpy(&region_rkey, region_tuple + sizeof(region_addr), sizeof(region_rkey));
          if (count > 0 && region_addr == 0) {
            // Declined (limits / region allocation / verbs setup); the failure ack follows.
            ios = rocksdb::IOStatus::IOError("destination declined the rdma push");
          } else if (count > 0 && !peer.Connect(remote, &err)) {
            ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
          }
        }
      } else if (mode_byte == kCacheWarmupRdmaPushGrantRuns) {
        // [push gather 2026-09-23] grant mode 2: [nruns u32][run_max u16][nruns x {count u16,
        // cls u32, addr u64}] over the records in the order sent. Sum of counts must be count.
        uint32_t nruns = 0;
        uint16_t run_max_wire = 0;
        if (!CacheReadN(fd, &nruns, sizeof(nruns), deadline) ||
            !CacheReadN(fd, &run_max_wire, sizeof(run_max_wire), deadline)) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma push run grant read");
        } else if (nruns > count) {
          ios = rocksdb::IOStatus::Corruption("rdma push run grant: " + std::to_string(nruns) +
                                              " runs for " + std::to_string(count) + " records");
        } else {
          std::string rbuf(static_cast<size_t>(nruns) * kCacheWarmupRdmaPushRunBytes, '\0');
          if (nruns > 0 && !CacheReadN(fd, &rbuf[0], rbuf.size(), deadline)) {
            ios = rocksdb::IOStatus::IOError("cache-warmup rdma push runs read");
          } else {
            grant_wait_secs =
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t_grant0).count();
            grant_runs.resize(nruns);
            uint64_t total = 0;
            bool ok = true;
            for (uint32_t i = 0; i < nruns && ok; i++) {
              const char* p = rbuf.data() + static_cast<size_t>(i) * kCacheWarmupRdmaPushRunBytes;
              GrantRun& r = grant_runs[i];
              memcpy(&r.count, p, 2);
              memcpy(&r.cls, p + 2, 4);
              memcpy(&r.addr, p + 6, 8);
              if (r.count == 0 || (r.addr != 0 && r.cls == 0)) ok = false;
              total += r.count;
              if (r.addr == 0) no_slot += r.count;
            }
            if (!ok || total != count) {
              ios = rocksdb::IOStatus::Corruption("rdma push run grant malformed (runs cover " +
                                                  std::to_string(total) + " of " +
                                                  std::to_string(count) + " records)");
            } else {
              exchanged = true;
              grant_mode = 2;
              runs = nruns;
              run_max = run_max_wire;
              region_rkey = remote.rkey;   // the destination's arena MR (REMOTE_WRITE)
              if (arena_free) {
                // [push src 2026-09-27] The destination runs zero-copy with an arena (slot runs) but
                // stage/pin send dense, class-less records and can only fill a receive region:
                // a configuration mismatch between the two CNs. Loud; the grant was consumed in
                // full, so the done message (status 1 below: no write loop runs with !ios.ok())
                // and the ack keep the protocol in step -- the destination frees its runs, admits
                // nothing and acks instead of hanging in its done-read.
                ios = rocksdb::IOStatus::IOError(
                    std::string("rdma push: destination granted arena slot runs (mode 2) but "
                                "MIG_CACHE_PUSH_SRC=") + MigCachePushSrcName() +
                    " needs its receive region (mode 0): run the destination with the same "
                    "MIG_CACHE_PUSH_SRC (no arena)");
                fprintf(stderr, "[warmup] src: ★PUSH_SRC_MISMATCH push_src=%s got grant mode 2 "
                                "(destination zero-copy into its arena); handoff aborted\n",
                        MigCachePushSrcName());
              } else if (count > 0 && !peer.Connect(remote, &err)) {
                ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
              }
            }
          }
        }
      } else {
        ios = rocksdb::IOStatus::Corruption("rdma push grant: unknown mode " +
                                            std::to_string(static_cast<unsigned>(mode_byte)));
      }
      // Mode 0 with region_addr == 0 means the destination will not wait for a done message
      // (declined, or count == 0 and nothing to receive); it has already sent (or is sending) the
      // ack. A mode-2 grant always waits for the done message.
      // [sst access stats 2026-10-04] select=file: open iff the destination accepted >= 1 record
      // (n_accept == 0 = it acks without a done message, wire.h).
      const bool region_open =
          exchanged && (grant_mode == 2 || (select_any ? n_accept > 0 : region_addr != 0));
      // [sst access stats 2026-10-04] The stage / pin write loops walk SEND POSITIONS: under
      // select=off position p is record p at its catalog offset (every record, as today); under
      // select=file position p is accepted record accept[p] at its dense offset acc_off[p]. The
      // three accessors keep the loops identical for both; under off they reduce to items[p] /
      // items[p].off / items.size().
      const size_t n_send = select_any ? accept.size() : items.size();
      auto send_item = [&](size_t p) -> const PushItem& {
        return items[select_any ? accept[p] : p];
      };
      auto send_off = [&](size_t p) -> uint64_t { return select_any ? acc_off[p] : items[p].off; };
      // [recv ring 2026-10-11] the ring's pieces over the send positions: PlanStagePieces with the
      // granted slot size (== kRdmaBulkPieceBytes, checked at the grant) -- whole records only, none
      // straddling a piece. stage under select=off planned exactly these before the send (same
      // function, same span); pin and every select mode plan here, once the accept list is known.
      if (ring && region_open && ios.ok() && (push_src == MIG_PS_PIN || select_any)) {
        size_t bad = 0;
        if (!push_src_plan::PlanStagePieces(
                n_send, send_off, [&](size_t p) { return send_item(p).len; }, kRdmaBulkPieceBytes,
                &stage_plan, &bad)) {
          ios = rocksdb::IOStatus::Corruption(
              "ring plan: position " + std::to_string(bad) + " (len " +
              std::to_string(bad < n_send ? send_item(bad).len : 0) +
              ") exceeds a 64 MiB ring slot or breaks the dense offsets");
        }
      }
      // [recv ring 2026-10-11] ONE credit off the socket: [status u8][piece u32], in piece order.
      // false = socket error / timeout, a credit out of order, or a status-1 credit (ring_dst_abort:
      // the destination refused the stream; no further credit follows, its ack does). The first
      // failure of the handoff stays in ios.
      auto take_credit = [&]() -> bool {
        char c[kCacheWarmupRdmaPushRingCreditBytes];
        if (!CacheReadN(fd, c, sizeof(c), deadline)) {
          if (ios.ok()) ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring credit read");
          return false;
        }
        const uint8_t cst = static_cast<uint8_t>(c[0]);
        uint32_t piece = 0;
        memcpy(&piece, c + 1, sizeof(piece));
        if (cst != 0) {
          ring_dst_abort = true;
          if (ios.ok()) {
            ios = rocksdb::IOStatus::IOError("destination refused the ring stream at piece " +
                                             std::to_string(piece) + " (credit status " +
                                             std::to_string(static_cast<unsigned>(cst)) + ")");
          }
          return false;
        }
        if (piece != ring_credits) {
          if (ios.ok()) {
            ios = rocksdb::IOStatus::Corruption("ring credit for piece " + std::to_string(piece) +
                                                ", expected " + std::to_string(ring_credits));
          }
          return false;
        }
        ring_credits++;
        return true;
      };
      // [push src 2026-09-27] false = the loop left with WRITEs still posted (timeout / poll error /
      // post failure): the staging slots and the pin spans may still be read by the NIC, so they
      // are released only by teardown (Close() destroys the QP first), not early below.
      bool write_drained = true;
      // --- write loop: sliding window of <= kRdmaPushWindow signaled WRITEs ---
      // The destination's QP is already RTS (it Connects before replying), so no ready byte is
      // needed in this direction. Completion order is irrelevant: every WRITE has its own target.
      if (region_open && ios.ok() && count > 0) {
        const auto t_w = std::chrono::steady_clock::now();
        size_t inflight = 0;
        bool stop = false;
        uint64_t wr_ids[kRdmaPushWindow];
        bool failed[kRdmaPushWindow];
        // Mode-0 completion handling (one WRITE = one block). false = leave the loop (poll error).
        auto poll_once = [&]() -> bool {
          const int n = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
          if (n < 0) {
            ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
            return false;
          }
          if (n == 0) {
            sched_yield();
            return true;
          }
          for (int k = 0; k < n; k++) {
            if (inflight > 0) inflight--;
            if (failed[k]) {
              // REM_ACCESS_ERR = the region rkey/QP access on the destination (CreateQp without
              // remote_write), RETRY_EXC_ERR = the destination QP went away or the link died.
              if (write_failed == 0) first_write_err = err;
              write_failed++;
              stop = true;
            } else if (wr_ids[k] < count) {
              written++;
              written_bytes += items[static_cast<size_t>(wr_ids[k])].len;
            }
          }
          return true;
        };
        if (ring) {
          // [recv ring 2026-10-11] grant mode 3, stage or pin. Piece k = the send positions
          // [stage_plan[k].first, .last) at their dense offsets minus the piece's own; it lands in
          // ring slot k % S, i.e. at region_addr + (k % S) * kRdmaBulkPieceBytes, and for k >= S
          // only after the credit of piece k - S (the destination has copied that piece out of the
          // slot). stage = memcpy into a free staging slot + ONE WRITE of the piece (at most
          // kPushStagePieces in flight, as in the stage loop below); pin = gather-WRITEs of up to
          // src_sge_cap consecutive positions straight from the pinned heap spans (window
          // kRdmaPushWindow). Once every WRITE of piece k has COMPLETED (pieces in order) its ready
          // message goes out; written / written_bytes count per completed WRITE exactly as in the
          // mode-0 loops, so the done message keeps its meaning. Deadlock-free: this side waits on
          // the socket for the credit of piece j only once piece j's ready is on the wire (else it
          // keeps polling the CQ, whose completion sends that ready), and while WRITEs are in flight
          // it spins between the socket and the CQ instead of blocking, so later readies are not
          // held back. credit_wait_secs = the wall time this side could not post because the next
          // piece's slot was still the destination's.
          const size_t npieces = stage_plan.size();
          const uint64_t S = ring_slots;   // >= 1 (checked at the grant)
          const bool pin = push_src == MIG_PS_PIN;
          char* const stage_base = g_push_stage.base;   // stage only
          int free_slots[kPushStagePieces];
          int nfree = 0;
          for (int k = kPushStagePieces - 1; k >= 0; k--) free_slots[nfree++] = k;
          std::vector<uint32_t> piece_left(npieces, 0);   // WRITEs of the piece posted, not completed
          std::vector<uint8_t> piece_posted(npieces, 0);  // 1 = every WRITE of the piece is posted
          std::vector<int> piece_stage(npieces, -1);      // stage: the staging slot the piece holds
          std::vector<uint32_t> wr_piece, wr_nseg;        // per WRITE (wr_id = index): piece, records,
          std::vector<uint64_t> wr_bytes;                 // bytes
          const size_t wr_hint =
              (pin ? n_send / static_cast<size_t>(src_sge_cap) : 0) + npieces + 16;
          wr_piece.reserve(wr_hint);
          wr_nseg.reserve(wr_hint);
          wr_bytes.reserve(wr_hint);
          const void* seg_addr[64];
          uint32_t seg_len[64];
          uint32_t seg_lkey[64];
          if (pin) run_max = static_cast<unsigned>(src_sge_cap);   // gather_max=, as under pin below
          size_t next_piece = 0;   // the piece being (pin) / next to be posted
          size_t pin_next = 0;     // pin: next send position of next_piece still to post
          const auto io_bound = std::chrono::seconds(MigCacheIoTimeoutSeconds());
          bool waiting = false;    // blocked on the next piece's slot since wait_t0
          std::chrono::steady_clock::time_point wait_t0{};
          auto end_wait = [&]() {
            if (!waiting) return;
            waiting = false;
            credit_wait_secs +=
                std::chrono::duration<double>(std::chrono::steady_clock::now() - wait_t0).count();
          };
          auto slot_addr = [&](size_t k) -> uint64_t {
            return region_addr + (static_cast<uint64_t>(k) % S) * kRdmaBulkPieceBytes;
          };
          // stage: piece k = copy into a free staging slot + ONE WRITE. false = post failure (ios).
          auto post_stage_piece = [&](size_t k) -> bool {
            const push_src_plan::StagePiece& pc = stage_plan[k];
            const int slot = free_slots[--nfree];
            char* const sb = stage_base + static_cast<size_t>(slot) * kRdmaBulkPieceBytes;
            const auto t_m0 = std::chrono::steady_clock::now();
            for (size_t i = pc.first; i < pc.last; i++) {
              const PushItem& si = send_item(i);
              memcpy(sb + (send_off(i) - pc.off), reinterpret_cast<const void*>(si.addr), si.len);
            }
            stage_secs += std::chrono::duration<double>(std::chrono::steady_clock::now() - t_m0).count();
            const uint64_t wr_id = wr_piece.size();
            if (!peer.PostWrite(wr_id, sb, local_lkey, slot_addr(k), region_rkey,
                                static_cast<uint32_t>(pc.span), &err)) {
              ios = rocksdb::IOStatus::IOError("rdma post write (ring piece " + std::to_string(k) +
                                               "): " + err);
              free_slots[nfree++] = slot;
              return false;
            }
            wr_piece.push_back(static_cast<uint32_t>(k));
            wr_nseg.push_back(static_cast<uint32_t>(pc.last - pc.first));
            wr_bytes.push_back(pc.bytes);
            piece_stage[k] = slot;
            piece_left[k] = 1;
            piece_posted[k] = 1;
            stage_pieces++;
            inflight++;
            return true;
          };
          // pin: the next gather-WRITE inside piece k (segments back to back from the piece's dense
          // in-slot offset). false = malformed or post failure (ios).
          auto post_pin_wr = [&](size_t k) -> bool {
            const push_src_plan::StagePiece& pc = stage_plan[k];
            if (pin_next < pc.first) pin_next = pc.first;
            const uint64_t off0 = send_off(pin_next);
            uint64_t bytes = 0;
            int nseg = 0;
            while (nseg < src_sge_cap && pin_next + static_cast<size_t>(nseg) < pc.last) {
              const size_t i = pin_next + static_cast<size_t>(nseg);
              const PushItem& it = send_item(i);
              const uint32_t si = pin_plan.item_span[select_any ? accept[i] : i];
              if (send_off(i) != off0 + bytes || si >= pin_lkeys.size()) {   // defensive: dense + placed
                ios = rocksdb::IOStatus::Corruption("ring pin gather: position " + std::to_string(i) +
                                                    " not dense or without a registered span");
                return false;
              }
              seg_addr[nseg] = reinterpret_cast<const void*>(it.addr);
              seg_len[nseg] = it.len;
              seg_lkey[nseg] = pin_lkeys[si];
              bytes += it.len;
              nseg++;
            }
            if (nseg == 0) {   // cannot happen (pin_next < pc.last); never post an empty WR
              ios = rocksdb::IOStatus::Corruption("ring pin gather: empty WRITE in piece " +
                                                  std::to_string(k));
              return false;
            }
            const uint64_t wr_id = wr_piece.size();
            if (!peer.PostWriteGatherV(wr_id, seg_addr, seg_len, seg_lkey, nseg,
                                       slot_addr(k) + (off0 - pc.off), region_rkey, &err)) {
              ios = rocksdb::IOStatus::IOError("rdma post write (ring pin gather, piece " +
                                               std::to_string(k) + "): " + err);
              return false;
            }
            wr_piece.push_back(static_cast<uint32_t>(k));
            wr_nseg.push_back(static_cast<uint32_t>(nseg));
            wr_bytes.push_back(bytes);
            gather_wrs++;
            inflight++;
            piece_left[k]++;
            pin_next += static_cast<size_t>(nseg);
            if (pin_next == pc.last) piece_posted[k] = 1;
            return true;
          };
          // Non-blocking CQ poll: completions handled, -1 = poll error (ios). A completion frees
          // its piece's staging slot once the piece has none outstanding; a failed one stops.
          auto ring_poll = [&]() -> int {
            const int n = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
            if (n < 0) {
              ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
              return -1;
            }
            for (int c = 0; c < n; c++) {
              if (inflight > 0) inflight--;
              const uint64_t w = wr_ids[c];
              if (w >= wr_piece.size()) continue;   // defensive: not a WRITE of this loop
              const size_t k = wr_piece[static_cast<size_t>(w)];
              if (piece_left[k] > 0) piece_left[k]--;
              if (piece_stage[k] >= 0 && piece_left[k] == 0) {
                free_slots[nfree++] = piece_stage[k];
                piece_stage[k] = -1;
              }
              if (failed[c]) {
                if (write_failed == 0) first_write_err = err;   // same error classes as mode 0
                write_failed++;
                stop = true;
              } else {
                written += wr_nseg[static_cast<size_t>(w)];
                written_bytes += wr_bytes[static_cast<size_t>(w)];
              }
            }
            return n;
          };
          // Ready messages, in piece order, for every piece whose WRITEs have all completed.
          auto send_readies = [&]() -> bool {
            while (ring_ready_sent < npieces && piece_posted[ring_ready_sent] &&
                   piece_left[ring_ready_sent] == 0) {
              const push_src_plan::StagePiece& pc = stage_plan[ring_ready_sent];
              const uint32_t piece = static_cast<uint32_t>(ring_ready_sent);
              const uint32_t bytes = static_cast<uint32_t>(pc.span);
              const uint32_t first = static_cast<uint32_t>(pc.first);
              const uint32_t last = static_cast<uint32_t>(pc.last);
              char m[1 + kCacheWarmupRdmaPushRingReadyBytes];
              m[0] = static_cast<char>(kCacheWarmupRdmaPushRingMsgReady);
              memcpy(m + 1, &piece, sizeof(piece));
              memcpy(m + 5, &bytes, sizeof(bytes));
              memcpy(m + 9, &first, sizeof(first));
              memcpy(m + 13, &last, sizeof(last));
              if (!CacheWriteN(fd, m, sizeof(m), deadline)) {
                ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring ready write");
                return false;
              }
              ring_ready_sent++;
            }
            return true;
          };
          while (true) {
            if (CacheTransferDeadlineExpired(deadline)) {
              timed_out = true;
              break;
            }
            // 1. post while the next piece's slot is free (credit of piece next_piece - S taken,
            //    i.e. next_piece < ring_credits + S) and this side has room (staging slot / window)
            while (!stop && next_piece < npieces && ring_credits + S > next_piece) {
              if (pin) {
                if (inflight >= static_cast<size_t>(kRdmaPushWindow)) break;
                if (!post_pin_wr(next_piece)) { stop = true; break; }
                if (piece_posted[next_piece]) next_piece++;
              } else {
                if (nfree == 0) break;
                if (!post_stage_piece(next_piece)) { stop = true; break; }
                next_piece++;
              }
            }
            // 2. completions
            int n = 0;
            if (inflight > 0) {
              n = ring_poll();
              if (n < 0) break;   // poll error: WRITEs may still be posted -> undrained (teardown)
            }
            // 3. readies (none after a failure: the done message then says status 1)
            if (!stop && !send_readies()) stop = true;
            if (stop) {   // drain what is posted, then leave
              if (inflight == 0) break;
              if (n == 0) sched_yield();
              continue;
            }
            if (ring_ready_sent == npieces) break;   // every piece landed + announced (none in flight)
            // 4. blocked on the ring: next_piece == ring_credits + S needs the credit of piece
            //    ring_credits (credits arrive in piece order, one per announced piece)
            if (!(next_piece < npieces && ring_credits + S <= next_piece)) {
              if (n == 0) sched_yield();
              continue;
            }
            if (!waiting) {
              waiting = true;
              wait_t0 = std::chrono::steady_clock::now();
            }
            if (ring_ready_sent > ring_credits) {
              // that piece's ready is on the wire, so the destination WILL answer: look at the
              // socket -- without blocking while WRITEs are in flight (their completions owe
              // readies), else sleeping in poll() up to 100 ms per turn
              pollfd pfd{fd, POLLIN, 0};
              const int ms = inflight > 0 ? 0 : CacheTransferRemainingMillis(deadline, 100);
              const int pr = poll(&pfd, 1, ms);
              if (pr > 0) {
                if (take_credit()) end_wait();   // the slot is free: post on the next turn
                else stop = true;
                continue;
              }
              if (pr < 0 && errno != EINTR) {
                ios = rocksdb::IOStatus::IOError(std::string("ring credit poll: ") + strerror(errno));
                stop = true;
                continue;
              }
            }
            // the inactivity bound of every cache-plane socket wait (MIG_CACHE_IO_TIMEOUT_S)
            if (std::chrono::steady_clock::now() - wait_t0 > io_bound) {
              ios = rocksdb::IOStatus::IOError(
                  "ring credit wait: no credit for piece " + std::to_string(ring_credits) + " within " +
                  std::to_string(MigCacheIoTimeoutSeconds()) + " s (MIG_CACHE_IO_TIMEOUT_S)");
              stop = true;
              continue;
            }
            if (n == 0) sched_yield();   // no completion this turn (and no credit yet)
          }
          end_wait();   // a wait the loop left by failure / deadline still counts
        } else if (grant_mode == 2) {
          // [push gather 2026-09-23] one gather-WRITE per run (ceil(count / max_sge) when the
          // destination's run_max exceeds this device's max_sge -- it never does, run_max is the
          // min of both). Side tables map a wr_id to its block count and bytes for the
          // completion accounting, since a completion no longer means "one block".
          const int sge_cap = src_sge_cap;   // == the QP's max_send_sge (<= 64)
          std::vector<uint32_t> wr_nseg;
          std::vector<uint64_t> wr_bytes;
          wr_nseg.reserve(grant_runs.size() + 16);
          wr_bytes.reserve(grant_runs.size() + 16);
          const void* local_segs[64];
          size_t cursor = 0;      // record index of run ri's first record
          size_t ri = 0;          // next run to (continue to) post
          uint32_t seg_off = 0;   // records of run ri already posted
          while (ri < grant_runs.size() || inflight > 0) {
            if (CacheTransferDeadlineExpired(deadline)) {
              timed_out = true;
              break;
            }
            while (!stop && ri < grant_runs.size() && inflight < static_cast<size_t>(kRdmaPushWindow)) {
              const GrantRun& run = grant_runs[ri];
              if (run.addr == 0) {   // skipped run (no slot / unsupported class): not written
                cursor += run.count;
                ri++;
                continue;
              }
              if (seg_off == 0) {
                // Defensive, O(count): every record of the run must be of the run's class and
                // its source slot must hold cls bytes (always true: UsableSize >= ClassBytes(len)).
                for (uint32_t k = 0; k < run.count; k++) {
                  const PushItem& it = items[cursor + k];
                  if (it.cls != run.cls || !g_cache_arena ||
                      g_cache_arena->UsableSize(reinterpret_cast<void*>(it.addr), it.len) < run.cls) {
                    ios = rocksdb::IOStatus::Corruption("rdma push run/record class mismatch at record " +
                                                        std::to_string(cursor + k));
                    stop = true;
                    break;
                  }
                }
                if (stop) break;
              }
              const uint32_t nseg = std::min<uint32_t>(static_cast<uint32_t>(sge_cap), run.count - seg_off);
              uint64_t bytes = 0;
              for (uint32_t k = 0; k < nseg; k++) {
                const PushItem& it = items[cursor + seg_off + k];
                local_segs[k] = reinterpret_cast<const void*>(it.addr);
                bytes += it.len;
              }
              const uint64_t wr_id = wr_nseg.size();
              wr_nseg.push_back(nseg);
              wr_bytes.push_back(bytes);
              if (!peer.PostWriteGather(wr_id, local_segs, run.cls, static_cast<int>(nseg), local_lkey,
                                        run.addr + static_cast<uint64_t>(seg_off) * run.cls,
                                        region_rkey, &err)) {
                ios = rocksdb::IOStatus::IOError("rdma post write (gather): " + err);
                stop = true;
                break;
              }
              gather_wrs++;
              inflight++;
              seg_off += nseg;
              if (seg_off == run.count) {
                cursor += run.count;
                ri++;
                seg_off = 0;
              }
            }
            if (inflight == 0) break;   // stop with nothing left to drain
            const int n = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
            if (n < 0) {
              ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
              break;
            }
            if (n == 0) {
              sched_yield();
              continue;
            }
            for (int k = 0; k < n; k++) {   // a gather WR completion = its nseg blocks
              if (inflight > 0) inflight--;
              if (failed[k]) {
                if (write_failed == 0) first_write_err = err;   // same error classes as mode 0
                write_failed++;
                stop = true;
              } else if (wr_ids[k] < wr_nseg.size()) {
                written += wr_nseg[static_cast<size_t>(wr_ids[k])];
                written_bytes += wr_bytes[static_cast<size_t>(wr_ids[k])];
              }
            }
          }
        } else if (push_src == MIG_PS_STAGE) {
          // [push src 2026-09-27] (A) stage, grant mode 0. Piece p = items [first, last) (dense
          // offsets, span <= 64 MiB, planned above): memcpy'd out of the leased heap blocks into a
          // free staging slot, then ONE WRITE of span bytes to region_addr + piece.off. At most
          // kPushStagePieces pieces in flight (one per slot), so the copy of the next piece
          // overlaps the NIC reading the previous ones; no free slot -> poll. wr_id = piece index.
          // Any completion (success or error) frees its slot; a successful one adds the piece's
          // blocks / bytes to written / written_bytes -- the same per-block meaning as mode 0,
          // which the destination checks (src_written == count).
          char* const stage_base = g_push_stage.base;
          int free_slots[kPushStagePieces];
          int nfree = 0;
          for (int k = kPushStagePieces - 1; k >= 0; k--) free_slots[nfree++] = k;
          std::vector<int> piece_slot(stage_plan.size(), -1);
          size_t next_piece = 0;
          while (next_piece < stage_plan.size() || inflight > 0) {
            if (CacheTransferDeadlineExpired(deadline)) {
              timed_out = true;
              break;
            }
            while (!stop && next_piece < stage_plan.size() && nfree > 0) {
              const push_src_plan::StagePiece& pc = stage_plan[next_piece];
              const int slot = free_slots[--nfree];
              char* const slot_base = stage_base + static_cast<size_t>(slot) * kRdmaBulkPieceBytes;
              const auto t_m0 = std::chrono::steady_clock::now();
              for (size_t i = pc.first; i < pc.last; i++) {
                const PushItem& si = send_item(i);   // [sst access stats 2026-10-04] send position i
                memcpy(slot_base + (send_off(i) - pc.off), reinterpret_cast<const void*>(si.addr),
                       si.len);
              }
              stage_secs += std::chrono::duration<double>(std::chrono::steady_clock::now() - t_m0).count();
              if (!peer.PostWrite(next_piece, slot_base, local_lkey, region_addr + pc.off, region_rkey,
                                  static_cast<uint32_t>(pc.span), &err)) {
                ios = rocksdb::IOStatus::IOError("rdma post write (stage piece " +
                                                 std::to_string(next_piece) + "): " + err);
                free_slots[nfree++] = slot;
                stop = true;
                break;
              }
              piece_slot[next_piece] = slot;
              stage_pieces++;
              inflight++;
              next_piece++;
            }
            if (inflight == 0) break;   // stop with nothing left to drain
            const int n = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
            if (n < 0) {
              ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
              break;
            }
            if (n == 0) {
              sched_yield();
              continue;
            }
            for (int k = 0; k < n; k++) {
              if (inflight > 0) inflight--;
              const size_t pi = static_cast<size_t>(wr_ids[k]);
              if (pi < piece_slot.size() && piece_slot[pi] >= 0) {
                free_slots[nfree++] = piece_slot[pi];
                piece_slot[pi] = -1;
              }
              if (failed[k]) {
                if (write_failed == 0) first_write_err = err;   // same error classes as mode 0
                write_failed++;
                stop = true;
              } else if (pi < stage_plan.size()) {
                written += stage_plan[pi].last - stage_plan[pi].first;
                written_bytes += stage_plan[pi].bytes;
              }
            }
          }
        } else if (push_src == MIG_PS_PIN) {
          // [push src 2026-09-27] (B) pin, grant mode 0. One gather-WRITE = up to src_sge_cap
          // consecutive items in offset order -- dense, so their segments land back-to-back at
          // region_addr + the first item's off -- each SGE carrying its heap span's lkey, the WR's
          // total kept below 2^31 B (RC message limit). Zero copy on this side. Completion
          // accounting per WR through side tables, as the mode-2 gather; gather_max reports the
          // SGE cap the WRs were cut by.
          constexpr uint64_t kMaxWrBytes = 1ull << 31;
          run_max = static_cast<unsigned>(src_sge_cap);
          std::vector<uint32_t> wr_nseg;
          std::vector<uint64_t> wr_bytes;
          wr_nseg.reserve(items.size() / static_cast<size_t>(src_sge_cap) + 16);
          wr_bytes.reserve(items.size() / static_cast<size_t>(src_sge_cap) + 16);
          const void* seg_addr[64];
          uint32_t seg_len[64];
          uint32_t seg_lkey[64];
          size_t next = 0;
          // [sst access stats 2026-10-04] positions = send positions (accepted subsequence under
          // select=file); the pin spans were built over every cataloged record, a superset.
          while (next < n_send || inflight > 0) {
            if (CacheTransferDeadlineExpired(deadline)) {
              timed_out = true;
              break;
            }
            while (!stop && next < n_send && inflight < static_cast<size_t>(kRdmaPushWindow)) {
              const uint64_t off0 = send_off(next);
              uint64_t bytes = 0;
              int nseg = 0;
              while (nseg < src_sge_cap && next + static_cast<size_t>(nseg) < n_send) {
                const size_t i = next + static_cast<size_t>(nseg);
                const PushItem& it = send_item(i);
                if (bytes + it.len >= kMaxWrBytes) break;
                const uint32_t si = pin_plan.item_span[select_any ? accept[i] : i];
                if (send_off(i) != off0 + bytes || si >= pin_lkeys.size()) {   // defensive: dense + placed
                  ios = rocksdb::IOStatus::Corruption("pin gather: record " + std::to_string(i) +
                                                      " not dense or without a registered span");
                  stop = true;
                  break;
                }
                seg_addr[nseg] = reinterpret_cast<const void*>(it.addr);
                seg_len[nseg] = it.len;
                seg_lkey[nseg] = pin_lkeys[si];
                bytes += it.len;
                nseg++;
              }
              if (stop) break;
              if (nseg == 0) {   // a single block of >= 2 GiB: cannot be one RDMA message
                ios = rocksdb::IOStatus::Corruption("pin gather: record " + std::to_string(next) +
                                                    " too large for one WRITE");
                stop = true;
                break;
              }
              const uint64_t wr_id = wr_nseg.size();
              wr_nseg.push_back(static_cast<uint32_t>(nseg));
              wr_bytes.push_back(bytes);
              if (!peer.PostWriteGatherV(wr_id, seg_addr, seg_len, seg_lkey, nseg, region_addr + off0,
                                         region_rkey, &err)) {
                ios = rocksdb::IOStatus::IOError("rdma post write (pin gather): " + err);
                stop = true;
                break;
              }
              gather_wrs++;
              inflight++;
              next += static_cast<size_t>(nseg);
            }
            if (inflight == 0) break;   // stop with nothing left to drain
            const int n = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
            if (n < 0) {
              ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
              break;
            }
            if (n == 0) {
              sched_yield();
              continue;
            }
            for (int k = 0; k < n; k++) {   // a gather WR completion = its nseg blocks
              if (inflight > 0) inflight--;
              if (failed[k]) {
                if (write_failed == 0) first_write_err = err;
                write_failed++;
                stop = true;
              } else if (wr_ids[k] < wr_nseg.size()) {
                written += wr_nseg[static_cast<size_t>(wr_ids[k])];
                written_bytes += wr_bytes[static_cast<size_t>(wr_ids[k])];
              }
            }
          }
        } else {
          // Mode 0: one WRITE per block into the dense receive region (offsets are not
          // class-aligned, so a gather cannot apply here).
          uint32_t next = 0;
          while (next < count || inflight > 0) {
            if (CacheTransferDeadlineExpired(deadline)) {
              timed_out = true;
              break;
            }
            while (!stop && next < count && inflight < static_cast<size_t>(kRdmaPushWindow)) {
              const uint32_t i = next++;
              const PushItem& it = items[i];
              const uint64_t target = region_addr + it.off;
              if (!peer.PostWrite(i, reinterpret_cast<const void*>(it.addr), local_lkey,
                                  target, region_rkey, it.len, &err)) {
                ios = rocksdb::IOStatus::IOError("rdma post write: " + err);
                stop = true;
                break;
              }
              inflight++;
            }
            if (inflight == 0) break;   // stop with nothing left to drain
            if (!poll_once()) break;
          }
        }
        post_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_w).count();
        write_secs = post_secs;   // the PushDone f64 + the dst detail's src(write_secs=) keep their meaning
        write_drained = inflight == 0;   // [push src 2026-09-27]
        if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma push deadline");
        if (write_failed > 0 && ios.ok()) {
          ios = rocksdb::IOStatus::IOError("rdma write completions failed: " +
                                           std::to_string(write_failed) + " (first: " +
                                           first_write_err + ")");
        }
      }
      // [push src 2026-09-27] stage: nothing posted reads the staging region any more -> hand it
      // to a concurrent handoff now instead of after this one's ack (undrained: teardown does it).
      if (write_drained) stage_hold.Release();
      // --- done message: status 0 only when EVERY block landed; otherwise the destination admits
      // nothing from the (partially written) grant. Sent even after a failure so the destination
      // does not sit in its done-read until the inactivity guard fires.
      auto t_done0 = std::chrono::steady_clock::now();
      if (region_open) {
        // Mode 2: every record of a granted run (count - no_slot) must have landed.
        // [sst access stats 2026-10-04] select=file: every ACCEPTED record (n_accept) must have.
        const uint64_t expect_written = select_any ? n_accept : count - no_slot;
        const uint8_t done_status =
            (ios.ok() && !timed_out && written == expect_written) ? 0 : 1;
        char done[kCacheWarmupRdmaPushDoneBytes];
        char* p = done;
        *p++ = static_cast<char>(done_status);
        memcpy(p, &written, 8); p += 8;
        memcpy(p, &written_bytes, 8); p += 8;
        memcpy(p, &write_secs, 8);
        t_done0 = std::chrono::steady_clock::now();
        if (ring) {
          // [recv ring 2026-10-11] the destination reads ring messages: [kind u8 = 0] + the same
          // 25 B + [credit_wait_secs f64] (wire.h)
          char rdone[1 + kCacheWarmupRdmaPushRingDoneBytes];
          static_assert(sizeof(rdone) == 1 + sizeof(done) + sizeof(double), "ring done = kind + done + f64");
          rdone[0] = static_cast<char>(kCacheWarmupRdmaPushRingMsgDone);
          memcpy(rdone + 1, done, sizeof(done));
          memcpy(rdone + 1 + sizeof(done), &credit_wait_secs, sizeof(credit_wait_secs));
          if (!CacheWriteN(fd, rdone, sizeof(rdone), deadline) && ios.ok()) {
            ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring done write");
          }
        } else if (!CacheWriteN(fd, done, sizeof(done), deadline) && ios.ok()) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma push done write");
        }
      }
      // [push src 2026-09-27] pin: deregister the heap spans now -- every WRITE has completed and
      // the done message is out, so the destination never waits for this (it overlaps the
      // destination's insert; done_wait_secs can only include it if it outlasts that insert). The
      // leases are still held (teardown releases them after Close()), i.e. they outlive the MRs.
      // An undrained loop leaves the spans to teardown's Close(), which destroys the QP first.
      if (push_src == MIG_PS_PIN && write_drained && !pin_lkeys.empty()) {
        const auto t_dereg0 = std::chrono::steady_clock::now();
        for (uint32_t lk : pin_lkeys) {
          std::string derr;
          if (!peer.UnregisterPinned(lk, &derr)) {
            fprintf(stderr, "[warmup] src: pin span dereg (lkey 0x%x) failed: %s (the span stays "
                            "pinned; the peer no longer tracks it)\n",
                    lk, derr.c_str());
          }
        }
        pin_lkeys.clear();
        dereg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_dereg0).count();
      }
      // [recv ring 2026-10-11] the credits still owed (one per announced piece; none once the
      // destination refused the stream) precede the ack on the wire. A broken credit stream (socket
      // error / timeout / out of order) leaves no ack to read: skip it, the socket closes.
      bool ring_stream_ok = true;
      if (ring && region_open) {
        while (!ring_dst_abort && ring_credits < ring_ready_sent) {
          if (!take_credit()) {
            ring_stream_ok = ring_dst_abort;   // a refusal is followed by the ack, anything else not
            break;
          }
        }
      }
      // --- the same 49 B ack as the pull ---
      if (exchanged && ring_stream_ok) {
        char ackbuf[kCacheWarmupRdmaAckBytes];
        if (!CacheReadN(fd, ackbuf, sizeof(ackbuf), deadline)) {
          if (ios.ok()) ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack read");
        } else {
          if (region_open) {
            // [recv ring 2026-10-11] ring: done -> the last credits -> the ack (same meaning: the
            // destination's work after the last byte landed)
            done_wait_secs =
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t_done0).count();
          }
          const char* p = ackbuf;
          status = static_cast<uint8_t>(*p);
          p += 1;
          memcpy(&received, p, 8); p += 8;
          memcpy(&admitted, p, 8); p += 8;
          memcpy(&duplicate, p, 8); p += 8;
          memcpy(&rejected, p, 8); p += 8;
          memcpy(&ack_bytes, p, 8); p += 8;
          memcpy(&dst_secs, p, 8);
          if (status != 0 && ios.ok()) {
            ios = rocksdb::IOStatus::IOError("destination reported push status=" +
                                             std::to_string(status));
          }
        }
      }
    }
  }
  teardown.Run();  // Close() the QP/MR, then Release() the leases
  // [push src 2026-09-27] (stage_hold, if still held after an undrained loop, is released at scope
  // exit, i.e. after this Close().) CPU of the whole function on this thread, poll spin included.
  const double src_cpu_secs = PushThreadCpuSecs() - cpu0;
  // kgstats wu_blk_tx_mb = bytes this node's NIC moved out of its cache (WRITE completions).
  g_wu_blk_tx_bytes.fetch_add(written_bytes, std::memory_order_relaxed);
  double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  // Same leading tokens as the pull line (sent=/payload=/(OK/OK) for the harness); sent = blocks
  // whose WRITE completed, pushed = their bytes; dst(...) = the destination's ack.
  // [push src 2026-09-27] rdma_memory=none for stage/pin (no arena, no ODP MR); push_src= ...
  // src_cpu_secs= appended before transport= for every source (zeros where not applicable).
  // [sst access stats 2026-10-04] select=file ONLY: " select=file accepted= skipped_by_dst=
  // sel_files= sel_files_open=" right before transport= (accepted = records the destination asked
  // for = sent on success; skipped_by_dst = catalog records it declined, split on its
  // [warmup:select] line). Under off the token is empty and the line is exactly today's.
  std::string sel_tok;
  if (select_file) {
    char b[192];
    snprintf(b, sizeof(b), " select=file accepted=%llu skipped_by_dst=%llu sel_files=%llu sel_files_open=%llu",
             (unsigned long long)n_accept, (unsigned long long)skipped_by_dst,
             (unsigned long long)sel_files, (unsigned long long)sel_files_open);
    sel_tok = b;
  } else if (select_block) {
    char b[128];
    snprintf(b, sizeof(b), " select=block accepted=%llu skipped_by_dst=%llu",
             (unsigned long long)n_accept, (unsigned long long)skipped_by_dst);
    sel_tok = b;
  } else if (select_age) {
    // age_shift_s: the stage/pin time the ages were shifted by before the send
    char b[160];
    snprintf(b, sizeof(b), " select=age accepted=%llu skipped_by_dst=%llu age_shift_s=%.3f",
             (unsigned long long)n_accept, (unsigned long long)skipped_by_dst, age_shift_s);
    sel_tok = b;
  }
  // [recv ring 2026-10-11] ring mode ONLY (empty otherwise, the line is exactly today's), right
  // before transport= like sel_tok: slots = the granted ring slots (0 = declined / never granted),
  // credit_wait_secs = the time this side could not post because the next piece's slot was still the
  // destination's, ring_pieces = pieces announced ready (each one landed), ring_credits = credits
  // received. grant_mode=3 is the ring grant; post_secs then spans the whole streaming loop.
  std::string ring_tok;
  if (ring) {
    char b[192];
    snprintf(b, sizeof(b), " ring=1 slots=%u credit_wait_secs=%.3f ring_pieces=%llu ring_credits=%llu",
             ring_slots, credit_wait_secs, (unsigned long long)ring_ready_sent,
             (unsigned long long)ring_credits);
    ring_tok = b;
  }
  fprintf(
      stderr,
      "[warmup] src: stable_prefixes=%zu cataloged=%llu "
      "candidates=%llu staged=%llu "
      "sent=%llu payload=%.1fMB pushed=%.1fMB "
      "dst(admitted=%llu duplicate=%llu rejected=%llu secs=%.2f status=%u received=%llu) "
      "skipped(disappeared=%llu replaced=%llu "
      "type_changed=%llu unsupported=%llu oversize=%llu) priority_changed=%llu "
      "rdma_memory=%s arena_skipped=%llu arena_skipped_mb=%.1f "
      "region_mb=%.1f write_secs=%.3f write_failed=%llu "
      "no_slot=%llu grant_mode=%u "
      "gather_wrs=%llu gather_max=%u runs=%llu "
      "catalog_secs=%.3f grant_wait_secs=%.3f post_secs=%.3f done_wait_secs=%.3f "
      "push_src=%s pieces=%llu stage_secs=%.3f pin_secs=%.3f pin_mb=%.1f pin_mrs=%llu "
      "maps_secs=%.3f dereg_secs=%.3f src_cpu_secs=%.3f%s%s "
      "transport=rdma_push in %.2fs (%s/%s)\n",
      cache_prefixes.size(), (unsigned long long)ws.cataloged_entries,
      (unsigned long long)ws.data_candidates,
      (unsigned long long)ws.entries_staged,
      (unsigned long long)written, ws.payload_bytes / 1048576.0,
      written_bytes / 1048576.0, (unsigned long long)admitted,
      (unsigned long long)duplicate, (unsigned long long)rejected, dst_secs, status,
      (unsigned long long)received,
      (unsigned long long)ws.skipped_disappeared,
      (unsigned long long)ws.skipped_replaced,
      (unsigned long long)ws.skipped_type_changed,
      (unsigned long long)ws.skipped_unsupported,
      (unsigned long long)ws.skipped_too_large,
      (unsigned long long)ws.priority_changed_after_catalog,
      memory_name, (unsigned long long)arena_skipped,
      arena_skipped_bytes / 1048576.0, region_len / 1048576.0, write_secs,
      (unsigned long long)write_failed, (unsigned long long)no_slot, grant_mode,
      (unsigned long long)gather_wrs, run_max, (unsigned long long)runs,
      catalog_secs, grant_wait_secs, post_secs, done_wait_secs,
      MigCachePushSrcName(), (unsigned long long)stage_pieces, stage_secs, pin_secs,
      pin_bytes / 1048576.0, (unsigned long long)pin_mrs, maps_secs, dereg_secs, src_cpu_secs,
      sel_tok.c_str(), ring_tok.c_str(), secs, s.ToString().c_str(), ios.ToString().c_str());
  (void)ack_bytes;
}

#endif  // HAVE_IBVERBS
#if defined(HAVE_IBVERBS) || defined(MIGAGENT_LIB)   // [migagent select 2026-10-25] the room plan (SelPlanRoom) needs it
// [sst access stats 2026-10-04] Charge the LRU takes for one warm-up data block of `len` payload
// bytes, transcribed from the engine as an UPPER bound so the room plan stays conservative (not a
// tunable: the driver cannot call malloc_usable_size on objects that do not exist yet).
//   CacheDumpedLoaderImpl::AdmitWarmupBlock charges Block::ApproximateMemoryUsage() =
//   malloc_usable_size(payload) + malloc_usable_size(Block object), and LRUHandle::CalcTotalCharge
//   adds malloc_usable_size(handle) under kFullChargeCacheMetadata (the cache built in main()).
//   glibc's usable size for a request n is its chunk minus 8, and malloc may hand out a whole free
//   chunk when the best fit would leave a remainder below its 32 B minimum, so usable <= n + 31.
//   Fixed objects: Block is 72 B in a release engine (80 B with the debug-only has_trailer) ->
//   <= 80 + 31 rounded to glibc's 16 B chunk steps = 104 B; the handle is sizeof(LRUHandle) - 1 +
//   the 16 B key = 111 B since [recency 2026-10-06] (LRUHandle 96 B: hits + insert_time_us +
//   last_ref_us; 88 B with the first two, 72 B before) -> <= 111 + 31 rounded up = 144 B ->
//   kWarmupEntryFixedChargeBytes = 104 + 144 = 248.
//   (Re-derive whenever LRUHandle changes: a bound below the real charge makes the room plan
//   overshoot, i.e. a HIGH insert evicts an unplanned entry or a LOW/BOTTOM insert is rejected.)
//   Payload: <= len + 31 from the heap. A request of >= 128 KiB may be served by mmap (glibc's
//   initial M_MMAP_THRESHOLD), which rounds len + its header up to a 4 KiB page -- covered by
//   rounding len + 31 up to the page there.
static constexpr uint64_t kWarmupEntryFixedChargeBytes = 248;
static uint64_t WarmupEntryCharge(uint32_t len) {
  const uint64_t n = len;
  const uint64_t payload = n >= (128u << 10) ? ((n + 31 + 4095) / 4096) * 4096 : n + 31;
  return payload + kWarmupEntryFixedChargeBytes;
}
#endif  // HAVE_IBVERBS || MIGAGENT_LIB
// [migagent 2026-10-20] SelWindowInfo / SelWindowedStats are used by the select=file paths of every build
// (SelStatsSnapshot, the table-cache stream, OP 22), not only by the RDMA push, but sat inside the
// HAVE_IBVERBS block above: a build without verbs (the library, any CN without libibverbs) did not compile.
// Nothing changes for a verbs build (the block is re-opened right after them).

// [2026-10-05, one popularity metric on both sides] A node's open readers re-expressed over the node's
// own window: HitWindow with no cutoff (the last cache turnover, else since the first insert) picks
// the start tick, and each reader's counters become its growth since that tick (push_src_plan::
// ReaderWindow) -- encoded in the same SstAccessStats shape so every consumer stays unchanged:
// fg_data_block_hits = observed hits in the window (a reader whose whole life lies inside the window
// has the lookup that opened it already excluded), fg_data_block_misses = misses in the window, and
// open_time_micros = now - window, so "age = now - open_time" IS the window. The source applies it to
// its catalog snapshot and the table stream, the destination to its resident readers before the
// table-cache install; the destination's own density uses the same window over the hit ticker.
struct SelWindowInfo {
  double window_s = 0.0;           // the window of the readers that were present at its start
  const char* from = "readers";    // turnover | history | readers (no usable history: lifetimes)
  size_t in_window = 0;            // readers measured over the window
  size_t since_open = 0;           // readers younger than the window (measured since their open)
};
// `cutoff_db_us` bounds the ticks the window START may be chosen from (growth is always measured
// from that tick to now): the source passes no cutoff; the destination passes the redirect stamp so
// a block hand-off landing concurrently (its bytes count as inserts) cannot make the window a few
// ticks short while the incoming readers were rated over the source's full turnover.
static std::vector<rocksdb::SstAccessStats> SelWindowedStats(
    const std::vector<rocksdb::SstAccessStats>& now, uint64_t now_us, uint64_t cutoff_db_us,
    SelWindowInfo* info) {
  push_src_plan::ReaderTick start_tick;
  bool have_start = false;
  {
    std::lock_guard<std::mutex> g(g_fg_hist_mu);
    size_t s = 0, e = 0;
    bool turnover = false;
    if (g_block_cache && !g_rd_hist.empty() &&
        push_src_plan::HitWindow(g_fg_hist, cutoff_db_us, g_block_cache->GetCapacity(), &s, &e,
                                 &turnover)) {
      const uint64_t want = g_fg_hist[s].db_us;
      // the reader ticks are pushed in lockstep with the hit samples but kept for less long: the
      // first retained tick at or after the window's start (= the start itself unless pruned).
      // None at or after it = the latest walks all failed: no usable reader history (lifetimes).
      auto it = std::lower_bound(g_rd_hist.begin(), g_rd_hist.end(), want,
                                 [](const push_src_plan::ReaderTick& t, uint64_t v) { return t.db_us < v; });
      if (it != g_rd_hist.end() && now_us > it->db_us) {
        start_tick = *it;
        have_start = true;
        // "cap": the reader history no longer reaches the window's start (older than
        // kRdHistMaxTicks); the rate is then over the retained span, shorter than the hit window
        info->from = it->db_us > want ? "cap" : (turnover ? "turnover" : "history");
        info->window_s = static_cast<double>(now_us - it->db_us) * 1e-6;
      }
    }
  }
  std::unordered_map<uint64_t, push_src_plan::ReaderSample> at_start;
  if (have_start) {
    at_start.reserve(start_tick.readers.size() * 2 + 1);
    for (const push_src_plan::ReaderSample& r : start_tick.readers) at_start.emplace(r.file_number, r);
  }
  std::vector<rocksdb::SstAccessStats> out;
  out.reserve(now.size());
  for (const rocksdb::SstAccessStats& a : now) {
    const push_src_plan::ReaderWindowStats w =
        push_src_plan::ReaderWindow(a, now_us, have_start ? &start_tick : nullptr,
                                    have_start ? &at_start : nullptr);
    rocksdb::SstAccessStats r = a;
    r.fg_data_block_hits = w.observed_hits;
    r.fg_data_block_misses = w.misses;
    r.open_time_micros = now_us > w.window_micros ? now_us - w.window_micros : now_us;
    out.push_back(r);
    if (w.since_open) info->since_open++; else info->in_window++;
  }
  return out;
}
#if defined(HAVE_IBVERBS) || defined(MIGAGENT_LIB)   // [migagent select 2026-10-25] see RdmaPutCatalogRecord

// [sst access stats 2026-10-04] One wire-v5 catalog file record (kCacheWarmupRdmaPushFileRecordBytes).
struct PushSelFile {
  char prefix[8];
  uint64_t hits = 0, misses = 0, age_micros = 0, resident_bytes = 0;
};
struct PushSelectResult {
  bool ok = false;               // false + err: the engine's stats were unavailable (caller declines)
  std::string err;
  std::vector<uint32_t> accept;  // record indices, emission order
  uint64_t accepted_bytes = 0, catalog_bytes = 0;
  uint64_t skipped_dup = 0, skipped_ineligible = 0, skipped_room = 0, invalid = 0;
  size_t files = 0, eligible = 0;
  double mu_dst = 0.0, own_hits_per_s = 0.0, lambda_max = 0.0, lambda_min_eligible = 0.0;
  size_t own_usage = 0;
  double decide_secs = 0.0;
  uint64_t accepted_high = 0, accepted_other = 0;   // accept list = HIGH pass, then the rest
  uint64_t promoted_dup = 0;                         // resident HIGH duplicates promoted in place
  size_t own_readers = 0;                            // own open readers outside the catalog
  double own_min_age_s = 0.0, src_min_age_s = 0.0;   // own: youngest reader here; src: shortest source window (rate quality)
  const char* mu_from = "readers";                   // "turnover" | "history" | "readers" (see 1.)
  double mu_window_s = 0.0;                          // W, the window behind own_hits_per_s
  double mu_lag_s = 0.0;                             // decision time - the window's end tick
  // [block hit count 2026-10-06] select=block only
  size_t records_valid = 0;                          // catalog records that passed the shape check
  uint64_t hits_total = 0;                           // sum of the records' hits
  double age_min_s = 0.0, age_max_s = 0.0;           // over records with a known age
  // [recency 2026-10-06] select=age only: the clock the plan converted the ages with, so the
  // admitted blocks carry exactly the recency the plan compared (not a clock read after the transfer)
  uint64_t now_us = 0;
};
// ---- shared by the file and the block selection ([block hit count 2026-10-06]) ------------------
// 1. This node's own hit density mu_dst = H / W / usage (PushSelectResult fields own_hits_per_s,
//    mu_from, mu_window_s, mu_lag_s, own_usage, mu_dst; own_readers / own_min_age_s describe the
//    "readers" stand-in's input). The window (push_src_plan::HitWindow over the hit-ticker history)
//    ends at the redirect = the batch-register this node served for the arriving files
//    (g_relink_register_db_us): the arriving files could not be read here before it, and a reader of
//    theirs that an EARLIER migration left shared here served this node's own hits before it, and
//    stays in. Without a stamp (cannot happen: the register precedes the catalog) the earliest open
//    of a catalog file's reader here. Fewer than two ticks before the cutoff (the first seconds of
//    the process): the sum over this node's readers OUTSIDE the catalog (is_catalog_reader) of
//    (hits - 1) / age stands in ("readers"), over today's usage.
static void SelOwnDensity(rocksdb::DB* db, const std::vector<rocksdb::SstAccessStats>& own,
                          const std::function<bool(const rocksdb::SstAccessStats&)>& is_catalog_reader,
                          PushSelectResult* r) {
  auto observed_hits = [](uint64_t hits) { return hits > 0 ? hits - 1 : 0; };
  const uint64_t now_us = rocksdb::SstAccessStatsNowMicros(db);
  double readers_sum = 0.0;   // the "readers" stand-in: sum of (hits - 1) / age outside the catalog
  uint64_t catalog_first_open_us = std::numeric_limits<uint64_t>::max();
  for (const rocksdb::SstAccessStats& a : own) {
    if (is_catalog_reader(a)) {
      catalog_first_open_us = std::min(catalog_first_open_us, a.open_time_micros);
      continue;
    }
    if (now_us <= a.open_time_micros) continue;   // age 0: no rate yet
    const double age_s = static_cast<double>(now_us - a.open_time_micros) * 1e-6;
    readers_sum += static_cast<double>(observed_hits(a.fg_data_block_hits)) / age_s;
    r->own_min_age_s = r->own_readers == 0 ? age_s : std::min(r->own_min_age_s, age_s);
    r->own_readers++;
  }
  const uint64_t register_us = g_relink_register_db_us.load(std::memory_order_relaxed);
  const uint64_t cutoff_us = register_us > 0 ? register_us : catalog_first_open_us;
  {
    std::lock_guard<std::mutex> g(g_fg_hist_mu);
    size_t start = 0, end = 0;
    bool turnover = false;
    const uint64_t capacity = g_block_cache->GetCapacity();
    if (push_src_plan::HitWindow(g_fg_hist, cutoff_us, capacity, &start, &end, &turnover)) {
      const FgHitSample& a = g_fg_hist[start];
      const FgHitSample& b = g_fg_hist[end];
      // (a ticker reset between the two ticks -- never done while select is on -- would wrap the
      // difference; fall through to the per-reader stand-in instead of a wild mu)
      if (b.cum_hits >= a.cum_hits && b.t_s > a.t_s) {
        r->mu_window_s = b.t_s - a.t_s;
        r->own_hits_per_s = static_cast<double>(b.cum_hits - a.cum_hits) / r->mu_window_s;
        r->mu_lag_s = now_us > b.db_us ? static_cast<double>(now_us - b.db_us) * 1e-6 : 0.0;
        r->mu_from = turnover ? "turnover" : "history";
        // The bytes those hits were spread over, as of E (not today's usage: post-redirect misses on
        // the moved range grow it and would deflate mu): a turned-over cache is full; before the first
        // turnover nothing was evicted, so usage = bytes inserted since the first insert (the window's
        // start tick is the last one before it). Derived, not read: GetUsage() takes every block-cache
        // shard mutex.
        const uint64_t inserted = b.cum_ins_bytes >= a.cum_ins_bytes ? b.cum_ins_bytes - a.cum_ins_bytes : 0;
        r->own_usage = turnover ? capacity : std::min<uint64_t>(capacity, inserted);
      }
    }
  }
  if (r->mu_window_s <= 0.0) {
    r->mu_from = "readers";
    r->own_hits_per_s = readers_sum;
    r->own_usage = g_block_cache->GetUsage();
  }
  r->mu_dst = r->own_hits_per_s / static_cast<double>(std::max<size_t>(r->own_usage, 1));
}

// 2. The per-shard room plan over `emit` = the record indices the selection wants, in the order the
//    destination ADMITS (WarmupInserter::RunPhased: every HIGH record first, then the rest), so the
//    plan and the inserts consume free space alike. Room from the LRU pool sums
//    (GetLRUCacheShardPoolStats): free_s = capacity - usage, evictable_s = lru_usage -
//    high_pri_pool_usage - warmup_pinned_usage, both floored at 0.
//      pass 1 -- the HIGH records of `emit`, in its order: charge from free_s; if it does not fit, the
//                free bytes are used first and only the remainder comes out of evictable_s (the
//                engine evicts for a HIGH insert only for the bytes it is short, and only unpinned
//                LOW/BOTTOM entries), else dropped (skipped_room);
//      pass 2 -- every other record of `emit`, in its order: free_s only (a BOTTOM/LOW insert evicts
//                nothing), else dropped (skipped_room).
//    The accept list (= emission order) is pass 1 then pass 2. Before charging, a record already
//    resident is dropped (skipped_dup) -- no-touch LookupForCacheWarmup, released at once; a HIGH one
//    resident below HIGH is promoted in place as select=off's duplicate path does (promoted_dup); a
//    shard whose usage exceeds its capacity is NOT probed, because LRUCacheShard::ReleaseForCacheWarmup
//    evicts the probed entry there. Records not in `emit` are the caller's skipped_ineligible.
static void SelPlanRoom(const std::string& recs, const std::vector<uint32_t>& emit,
                        const std::vector<rocksdb::LRUCacheShardPoolStats>& pools,
                        PushSelectResult* r) {
  std::vector<uint64_t> free_s(pools.size(), 0), evict_s(pools.size(), 0);
  std::vector<char> probe_ok(pools.size(), 0);
  for (size_t sh = 0; sh < pools.size(); sh++) {
    const rocksdb::LRUCacheShardPoolStats& ps = pools[sh];
    free_s[sh] = ps.capacity > ps.usage ? ps.capacity - ps.usage : 0;
    const size_t held = ps.high_pri_pool_usage + ps.warmup_pinned_usage;
    evict_s[sh] = ps.lru_usage > held ? ps.lru_usage - held : 0;
    probe_ok[sh] = ps.usage <= ps.capacity ? 1 : 0;   // the Release corner (see above)
  }
  const uint8_t kHigh = static_cast<uint8_t>(rocksdb::Cache::Priority::HIGH);
  for (int pass = 1; pass <= 2; pass++) {
    for (uint32_t i : emit) {
      const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, i);
      const bool high = rec.prio == kHigh;
      if (high != (pass == 1)) continue;   // pass 1 = HIGH records, pass 2 = the rest
      const rocksdb::Slice key(rec.key, 16);
      const size_t sh = g_block_cache->GetCacheWarmupShardIndex(key);
      if (sh >= pools.size()) {   // defensive: a shard the pool stats did not report
        r->skipped_room++;
        continue;
      }
      if (probe_ok[sh]) {
        rocksdb::Cache::Handle* h = nullptr;
        rocksdb::Cache::Priority eff = rocksdb::Cache::Priority::BOTTOM;
        const rocksdb::Status ls = g_block_cache->LookupForCacheWarmup(key, &h, &eff);
        if (ls.ok() && h != nullptr) {
          g_block_cache->ReleaseForCacheWarmup(h, eff);
          r->skipped_dup++;
          // Same as select=off's duplicate path (InsertForCacheWarmup -> PromoteWarmupDuplicate):
          // a HIGH source record already resident below HIGH here is promoted in place, metadata
          // only. A promoted entry is no longer evictable by HIGH inserts, so its charge leaves
          // evictable_s (the record's charge bound stands in for the resident's).
          if (high && eff != rocksdb::Cache::Priority::HIGH &&
              g_block_cache->PromoteForCacheWarmup(key, rocksdb::Cache::Priority::HIGH).ok()) {
            r->promoted_dup++;
            const uint64_t c = WarmupEntryCharge(rec.len);
            evict_s[sh] = evict_s[sh] > c ? evict_s[sh] - c : 0;
          }
          continue;
        }
      }
      const uint64_t charge = WarmupEntryCharge(rec.len);
      if (charge <= free_s[sh]) {
        free_s[sh] -= charge;
      } else if (high && charge - free_s[sh] <= evict_s[sh]) {
        // The engine fills the shard's free bytes first and evicts only the remainder
        // (InsertForCacheWarmup: required = usage + charge - capacity); whole entries are
        // evicted, so any overshoot is unknown -- plan as if no free byte remains.
        evict_s[sh] -= charge - free_s[sh];
        free_s[sh] = 0;
      } else {
        r->skipped_room++;
        continue;
      }
      r->accept.push_back(i);
      r->accepted_bytes += rec.len;
      if (high) r->accepted_high++; else r->accepted_other++;
    }
  }
}

// The DESTINATION's decision for one rdma_push catalog under MIG_CACHE_SELECT=file, taken BEFORE
// any region is acquired. Units: lambda / mu are block-cache hits per second per CHARGED cache byte
// (WarmupEntryCharge for the source's blocks, the cache's usage for this node's) -- the mean
// reference rate of one cached byte, the only quantity both nodes measure the same way.
//   Rate of one source file: k = the catalog's hits = the hits the source observed over ITS window
//   T (its last cache turnover; a reader younger than that window is measured since its open with
//   the lookup that opened it on demand excluded -- that lookup coincides with the start of the
//   reader's window and is not an observation of its rate; see SelWindowedStats / ReaderWindow).
//   The rate is the Jeffreys posterior mean (k + 0.5) / T of a Poisson rate: a file seen a few
//   times over a long window ranks below one seen as often in a short one, no count threshold. The
//   table-cache install (InstallExternalTableCacheEntries rate mode) ranks readers the same way,
//   residents included (SetResidentReaderRatesForWarmup with this node's windowed rates).
//   1. mu_dst = this node's own hit density H / W / usage, from the hit history (FgHitSample):
//      the window ends at E = the last tick at or before the redirect (the batch-register this node
//      served for the arriving files, g_relink_register_db_us), so no post-redirect hit enters it,
//      and starts at S = the latest tick with at least capacity bytes inserted between S and E --
//      the most recent full turnover of this cache, the horizon its own LRU remembers ("turnover")
//      -- or, if it never turned over, the last tick before its first data-block insert ("history":
//      the load phase runs in this process and an empty cache serves no hits, so this drops only
//      idle time). H = data-block hits in (S, E] (the BLOCK_CACHE_DATA_HIT ticker, process-wide:
//      no reader walk, no cache lock), W = E - S seconds, usage = the charged bytes those hits were
//      spread over: the capacity when the cache turned over (it is full), else the bytes inserted
//      since its first insert (no eviction before the first turnover; index/filter blocks are not in
//      that ticker, so usage is slightly under-estimated = mu slightly over-estimated = conservative).
//      Fewer than two ticks before E (the first seconds of the process): the sum over this node's
//      readers outside the catalog of (hits - 1) / age stands in ("readers").
//   2. per catalog file: lambda_f = ((hits_f + 0.5) / age_f) / charged_f, charged_f = the sum of
//      WarmupEntryCharge over the file's valid catalog records; age 0 (no open reader at the source
//      at the snapshot) or no records -> 0. eligible_f = lambda_f > mu_dst: the break-even of
//      swapping one destination byte for one source byte. No threshold anywhere.
//   3. file order: lambda_f descending (tie: prefix bytes ascending); inside a file, catalog order.
//   4. per-shard room from the LRU pool sums (GetLRUCacheShardPoolStats): free_s = capacity -
//      usage, evictable_s = lru_usage - high_pri_pool_usage - warmup_pinned_usage, both floored at
//      0. The room is planned in the order the destination ADMITS (WarmupInserter::RunPhased: every
//      HIGH record first, then the rest), so the plan and the inserts consume free space alike:
//        pass 1 -- HIGH records of the eligible files, in file order: charge from free_s; if it
//                  does not fit, the free bytes are used first and only the remainder comes out of
//                  evictable_s (the engine evicts for a HIGH insert only for the bytes it is short,
//                  and only unpinned LOW/BOTTOM entries), else dropped (skipped_room);
//        pass 2 -- every other record of the eligible files, in file order: free_s only (a
//                  BOTTOM/LOW insert evicts nothing), else dropped (skipped_room).
//      The accept list (= emission order) is pass 1 then pass 2. Before charging, a record already
//      resident is dropped (skipped_dup) -- no-touch LookupForCacheWarmup, released at once; a HIGH
//      one resident below HIGH is promoted in place as select=off's duplicate path does
//      (promoted_dup); a shard whose usage exceeds its capacity is NOT probed, because
//      LRUCacheShard::ReleaseForCacheWarmup evicts the probed entry there. A record of an INELIGIBLE file is dropped unprobed
//      (skipped_ineligible): a cold file's blocks are not sent at all -- never worse than
//      metadata-only on a hot destination; the free-space-only alternative would push this node's
//      own BOTTOM entries down, so it is not taken.
//   5. ONE "[warmup:select] mu_dst= ..." summary line + up to five "[warmup:select] file prefix=
//      <hex16> ..." lines for the top files by lambda.
static PushSelectResult SelectPushRecordsByFile(rocksdb::DB* db, const std::string& recs,
                                                uint32_t count, size_t max_entry_bytes,
                                                const std::vector<PushSelFile>& files) {
  const auto t0 = std::chrono::steady_clock::now();
  PushSelectResult r;
  r.files = files.size();
  std::vector<rocksdb::SstAccessStats> own;
  rocksdb::Status st = rocksdb::GetSstAccessStats(db, nullptr, &own);
  std::vector<rocksdb::LRUCacheShardPoolStats> pools;
  if (st.ok()) st = rocksdb::GetLRUCacheShardPoolStats(g_block_cache.get(), &pools);
  if (!st.ok()) {
    r.err = st.ToString();
    return r;
  }
  if (pools.empty()) {
    r.err = "GetLRUCacheShardPoolStats reported no shards";
    return r;
  }
  // 1. own density over the hit-history window that ends before the catalog's files arrived
  std::unordered_map<std::string, size_t> file_index;   // 8-byte prefix -> table index
  file_index.reserve(files.size() * 2 + 1);
  for (size_t f = 0; f < files.size(); f++) {
    file_index.emplace(std::string(files[f].prefix, sizeof(files[f].prefix)), f);
  }
  SelOwnDensity(db, own,
                [&](const rocksdb::SstAccessStats& a) {
                  return file_index.count(std::string(a.cache_key_prefix,
                                                      sizeof(a.cache_key_prefix))) != 0;
                },
                &r);
  // 2a. records per file (catalog order) and their charged bytes
  std::vector<std::vector<uint32_t>> recs_of(files.size());
  std::vector<uint32_t> high_of(files.size(), 0), other_of(files.size(), 0);
  std::vector<uint64_t> charged_of(files.size(), 0);
  for (uint32_t i = 0; i < count; i++) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, i);
    if (rec.len == 0 || rec.len > max_entry_bytes || rec.prio > 2) {
      r.invalid++;   // never accepted; the receiver counts it as invalid too
      continue;
    }
    r.catalog_bytes += rec.len;
    const auto f = file_index.find(std::string(rec.key, 8));
    if (f == file_index.end()) {
      r.skipped_ineligible++;   // not in the table = no rate = cold (cannot happen: the filter IS the table)
      continue;
    }
    recs_of[f->second].push_back(i);
    charged_of[f->second] += WarmupEntryCharge(rec.len);
    if (rec.prio == static_cast<uint8_t>(rocksdb::Cache::Priority::HIGH)) high_of[f->second]++;
    else other_of[f->second]++;
  }
  // 2b. per-file lambda + eligibility
  std::vector<double> lambda(files.size(), 0.0);
  std::vector<char> eligible(files.size(), 0);
  bool any_src_age = false;
  for (size_t f = 0; f < files.size(); f++) {
    const PushSelFile& pf = files[f];
    if (pf.age_micros > 0) {
      const double age_s = static_cast<double>(pf.age_micros) * 1e-6;
      r.src_min_age_s = any_src_age ? std::min(r.src_min_age_s, age_s) : age_s;
      any_src_age = true;
      if (charged_of[f] > 0) {
        lambda[f] = ((static_cast<double>(pf.hits) + 0.5) / age_s) /
                    static_cast<double>(charged_of[f]);
      }
    }
    eligible[f] = lambda[f] > r.mu_dst ? 1 : 0;
    if (eligible[f]) r.eligible++;
    r.lambda_max = std::max(r.lambda_max, lambda[f]);
  }
  // 3. file order
  std::vector<size_t> order(files.size());
  for (size_t f = 0; f < files.size(); f++) order[f] = f;
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    if (lambda[a] != lambda[b]) return lambda[a] > lambda[b];
    return memcmp(files[a].prefix, files[b].prefix, sizeof(files[a].prefix)) < 0;
  });
  if (r.eligible > 0) r.lambda_min_eligible = lambda[order[r.eligible - 1]];
  // 4. per-shard room, then the two passes in admission order (SelPlanRoom): the emission order is
  //    file order, catalog order inside a file; the records of ineligible files are not emitted.
  std::vector<uint32_t> emit;
  emit.reserve(count);
  for (size_t f : order) {
    if (!eligible[f]) {
      r.skipped_ineligible += recs_of[f].size();
      continue;
    }
    emit.insert(emit.end(), recs_of[f].begin(), recs_of[f].end());
  }
  SelPlanRoom(recs, emit, pools, &r);
  r.decide_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  r.ok = true;
  // 5. logs (one summary line; analysis reads the keys by name -- rates may print as 1.2e-06)
  fprintf(stderr,
          "[warmup:select] mu_dst=%.4g own_hits_per_s=%.1f mu_from=%s mu_window_s=%.1f mu_lag_s=%.1f "
          "own_usage_mb=%.1f own_readers=%zu "
          "own_min_age_s=%.3f src_min_age_s=%.3f files=%zu eligible=%zu ineligible=%zu accepted=%zu "
          "accepted_high=%llu accepted_other=%llu accepted_mb=%.1f catalog_mb=%.1f skipped_dup=%llu "
          "promoted_dup=%llu skipped_ineligible=%llu skipped_room=%llu lambda_max=%.4g "
          "lambda_min_eligible=%.4g decide_secs=%.3f\n",
          r.mu_dst, r.own_hits_per_s, r.mu_from, r.mu_window_s, r.mu_lag_s, r.own_usage / 1048576.0,
          r.own_readers, r.own_min_age_s,
          r.src_min_age_s, r.files, r.eligible, r.files - r.eligible, r.accept.size(),
          (unsigned long long)r.accepted_high, (unsigned long long)r.accepted_other,
          r.accepted_bytes / 1048576.0, r.catalog_bytes / 1048576.0,
          (unsigned long long)r.skipped_dup, (unsigned long long)r.promoted_dup,
          (unsigned long long)r.skipped_ineligible,
          (unsigned long long)r.skipped_room, r.lambda_max, r.lambda_min_eligible, r.decide_secs);
  for (size_t k = 0; k < order.size() && k < 5; k++) {
    const size_t f = order[k];
    const PushSelFile& pf = files[f];
    char hex[17];
    for (int b = 0; b < 8; b++) {
      snprintf(hex + 2 * b, 3, "%02x", static_cast<unsigned>(static_cast<uint8_t>(pf.prefix[b])));
    }
    const double age_s = static_cast<double>(pf.age_micros) * 1e-6;
    fprintf(stderr,
            "[warmup:select] file prefix=%s lambda=%.4g hits_per_s=%.1f misses_per_s=%.1f age_s=%.3f "
            "resident_mb=%.1f charged_mb=%.1f records=%zu high=%u bottom=%u eligible=%d\n",
            hex, lambda[f],
            age_s > 0 ? (static_cast<double>(pf.hits) + 0.5) / age_s : 0.0,
            age_s > 0 ? static_cast<double>(pf.misses) / age_s : 0.0, age_s,
            pf.resident_bytes / 1048576.0, charged_of[f] / 1048576.0, recs_of[f].size(), high_of[f],
            other_of[f], eligible[f] ? 1 : 0);
  }
  return r;
}

// [block hit count 2026-10-06] The DESTINATION's decision for one rdma_push catalog under
// MIG_CACHE_SELECT=block, taken BEFORE any region is acquired. Same units and the same room plan as
// the file selection; what differs is the unit of choice: each cataloged BLOCK carries its own
// lookup hits since it entered the source's block cache and its time there (wire v6 access table).
//   lambda_i = hits_i / age_i / charge_i  [hits/s per charged byte]; eligible_i = lambda_i > mu_dst.
//   No prior here, unlike the file rates' (k + 0.5) / T: a block enters the cache BY a miss, so the
//   stream of fresh inserts (thousands per second) is not a sample of a hit rate -- with 0.5 / age
//   every block younger than ~15 s would beat a hot destination's density and the selection would
//   ship the cold tail it exists to avoid. A block with no re-reference has no evidence and rates 0;
//   age 0 (unknown) rates 0.
//   Order: lambda descending (tie: catalog index), through the two admission passes (HIGH records
//   first, SelPlanRoom). Ineligible records are skipped_ineligible. The "readers" stand-in for
//   mu_dst (no history) excludes the readers of the catalog's files (their 8-byte prefixes).
//   Logs: ONE "[warmup:select] mode=block mu_dst= ..." summary line + up to five
//   "[warmup:select] block key=<hex32> ..." lines for the top records by lambda.
static PushSelectResult SelectPushRecordsByBlock(rocksdb::DB* db, const std::string& recs,
                                                 const std::string& atab, uint32_t count,
                                                 size_t max_entry_bytes) {
  const auto t0 = std::chrono::steady_clock::now();
  PushSelectResult r;
  std::vector<rocksdb::SstAccessStats> own;
  rocksdb::Status st = rocksdb::GetSstAccessStats(db, nullptr, &own);
  std::vector<rocksdb::LRUCacheShardPoolStats> pools;
  if (st.ok()) st = rocksdb::GetLRUCacheShardPoolStats(g_block_cache.get(), &pools);
  if (!st.ok()) {
    r.err = st.ToString();
    return r;
  }
  if (pools.empty()) {
    r.err = "GetLRUCacheShardPoolStats reported no shards";
    return r;
  }
  if (atab.size() != static_cast<size_t>(count) * kCacheWarmupRdmaPushAccessRecordBytes) {
    r.err = "access table size " + std::to_string(atab.size()) + " != " + std::to_string(count) +
            " records";
    return r;
  }
  // 1. own density; the catalog's files (every distinct 8-byte key prefix) are "catalog readers"
  std::unordered_set<uint64_t> prefixes;
  prefixes.reserve(static_cast<size_t>(count) / 64 + 16);
  for (uint32_t i = 0; i < count; i++) {
    uint64_t p = 0;
    memcpy(&p, RdmaGetCatalogRecord(recs, i).key, sizeof(p));
    prefixes.insert(p);
  }
  SelOwnDensity(db, own,
                [&](const rocksdb::SstAccessStats& a) {
                  uint64_t p = 0;
                  memcpy(&p, a.cache_key_prefix, sizeof(p));
                  return prefixes.count(p) != 0;
                },
                &r);
  r.files = prefixes.size();
  // 2. per record: lambda, eligibility
  struct Cand { uint32_t i; double lambda; };
  std::vector<Cand> cands;
  cands.reserve(count);
  bool any_age = false;
  for (uint32_t i = 0; i < count; i++) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, i);
    if (rec.len == 0 || rec.len > max_entry_bytes || rec.prio > 2) {
      r.invalid++;   // never accepted; the receiver counts it as invalid too
      continue;
    }
    r.records_valid++;
    r.catalog_bytes += rec.len;
    uint32_t hits = 0;
    uint64_t age_us = 0;
    const char* ap = atab.data() + static_cast<size_t>(i) * kCacheWarmupRdmaPushAccessRecordBytes;
    memcpy(&hits, ap, sizeof(hits));
    memcpy(&age_us, ap + sizeof(hits), sizeof(age_us));
    r.hits_total += hits;
    double lambda = 0.0;
    if (age_us > 0) {
      const double age_s = static_cast<double>(age_us) * 1e-6;
      r.age_min_s = any_age ? std::min(r.age_min_s, age_s) : age_s;
      r.age_max_s = any_age ? std::max(r.age_max_s, age_s) : age_s;
      any_age = true;
      lambda = (static_cast<double>(hits) / age_s) / static_cast<double>(WarmupEntryCharge(rec.len));
    }
    r.lambda_max = std::max(r.lambda_max, lambda);
    if (lambda > r.mu_dst) {
      cands.push_back(Cand{i, lambda});
    } else {
      r.skipped_ineligible++;
    }
  }
  r.eligible = cands.size();
  // 3. order: hottest first; a stable tie on the catalog index keeps the source's HIGH -> LOW ->
  //    BOTTOM order inside equal rates
  std::sort(cands.begin(), cands.end(), [](const Cand& a, const Cand& b) {
    if (a.lambda != b.lambda) return a.lambda > b.lambda;
    return a.i < b.i;
  });
  if (!cands.empty()) r.lambda_min_eligible = cands.back().lambda;
  std::vector<uint32_t> emit;
  emit.reserve(cands.size());
  for (const Cand& c : cands) emit.push_back(c.i);
  // 4. room, two passes
  SelPlanRoom(recs, emit, pools, &r);
  r.decide_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  r.ok = true;
  // 5. logs (one summary line; the tokens shared with the file line mean the same thing there)
  fprintf(stderr,
          "[warmup:select] mode=block mu_dst=%.4g own_hits_per_s=%.1f mu_from=%s mu_window_s=%.1f "
          "mu_lag_s=%.1f own_usage_mb=%.1f own_readers=%zu own_min_age_s=%.3f "
          "records=%u valid=%zu files=%zu hits_total=%llu age_min_s=%.3f age_max_s=%.1f "
          "eligible=%zu ineligible=%zu accepted=%zu accepted_high=%llu accepted_other=%llu "
          "accepted_mb=%.1f catalog_mb=%.1f skipped_dup=%llu promoted_dup=%llu "
          "skipped_ineligible=%llu skipped_room=%llu lambda_max=%.4g lambda_min_eligible=%.4g "
          "decide_secs=%.3f\n",
          r.mu_dst, r.own_hits_per_s, r.mu_from, r.mu_window_s, r.mu_lag_s, r.own_usage / 1048576.0,
          r.own_readers, r.own_min_age_s, count, r.records_valid, r.files,
          (unsigned long long)r.hits_total, r.age_min_s, r.age_max_s, r.eligible,
          r.records_valid - r.eligible, r.accept.size(), (unsigned long long)r.accepted_high,
          (unsigned long long)r.accepted_other, r.accepted_bytes / 1048576.0,
          r.catalog_bytes / 1048576.0, (unsigned long long)r.skipped_dup,
          (unsigned long long)r.promoted_dup, (unsigned long long)r.skipped_ineligible,
          (unsigned long long)r.skipped_room, r.lambda_max, r.lambda_min_eligible, r.decide_secs);
  for (size_t k = 0; k < cands.size() && k < 5; k++) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, cands[k].i);
    uint32_t hits = 0;
    uint64_t age_us = 0;
    const char* ap = atab.data() +
                     static_cast<size_t>(cands[k].i) * kCacheWarmupRdmaPushAccessRecordBytes;
    memcpy(&hits, ap, sizeof(hits));
    memcpy(&age_us, ap + sizeof(hits), sizeof(age_us));
    char hex[33];
    for (int b = 0; b < 16; b++) {
      snprintf(hex + 2 * b, 3, "%02x", static_cast<unsigned>(static_cast<uint8_t>(rec.key[b])));
    }
    fprintf(stderr,
            "[warmup:select] block key=%s lambda=%.4g hits=%u age_s=%.3f len=%u prio=%u\n",
            hex, cands[k].lambda, hits, static_cast<double>(age_us) * 1e-6, rec.len,
            static_cast<unsigned>(rec.prio));
  }
  return r;
}

// [recency 2026-10-06] The DESTINATION's decision for one rdma_push catalog under
// MIG_CACHE_SELECT=age, taken BEFORE any region is acquired. The question is the LRU's own:
// "would this block survive here?" -- answered by merging the catalog into this cache's LRU order.
//   Input: every linked entry of every shard in LRU order, oldest first (GetLRUCacheShardEntryRecency:
//   one walk under each shard's mutex, ~1-2 ms per 100k entries), with its last-reference time; each
//   catalog record's "seconds since last reference" at the source, converted to this clock.
//   Rule (= InsertForCacheWarmupByRecency, simulated here so the accept list and the region are
//   sized exactly): an incoming block of class p referenced at t is admitted if the shard has free
//   room, or if enough can be evicted, where the victims are -- in this cache's own eviction order,
//   oldest first -- every entry of a class below p, and the entries of class p referenced before t
//   (an entry referenced at or after t is passed over; the walk ends once it is past class p's
//   pool). So the destination's least recently referenced entries go first, and only for a block
//   referenced more recently than they were; a block that would not survive evicts nothing
//   (skipped_ineligible).
//   Order: HIGH records first, then the rest (the admission order), each pass most recently
//   referenced first -- and the engine admits each shard in that order (SetSequentialShards), so
//   the plan is what happens, not an estimate. Duplicates / HIGH promotion as the other modes,
//   probed before the LRU order is read. No parameter.
//   Logs: ONE "[warmup:select] mode=age ..." line with the source's and this node's per-pool
//   recency (bytes, oldest, newest) and the usual accept counters.
static PushSelectResult SelectPushRecordsByAge(const std::string& recs, const std::string& atab,
                                               uint32_t count, size_t max_entry_bytes,
                                               const uint64_t src_pools[9]) {
  const auto t0 = std::chrono::steady_clock::now();
  PushSelectResult r;
  if (atab.size() != static_cast<size_t>(count) * kCacheWarmupRdmaPushAccessRecordBytes) {
    r.err = "access table size " + std::to_string(atab.size()) + " != " + std::to_string(count) +
            " records";
    return r;
  }
  const uint64_t now_us = rocksdb::SystemClock::Default()->NowMicros();
  // 1. records: class, recency, charge; emission = HIGH first, each pass most recent first. The
  //    wire's LOW is this cache's BOTTOM (low_pri_pool_ratio 0 in main(); the engine normalizes it
  //    the same way).
  struct Cand { uint32_t i; uint8_t prio; uint64_t t; uint64_t charge; };
  std::vector<Cand> cands;
  cands.reserve(count);
  bool any_age = false;
  for (uint32_t i = 0; i < count; i++) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, i);
    if (rec.len == 0 || rec.len > max_entry_bytes || rec.prio > 2) {
      r.invalid++;
      continue;
    }
    r.records_valid++;
    r.catalog_bytes += rec.len;
    uint32_t hits = 0;
    uint64_t age_us = 0;
    const char* ap = atab.data() + static_cast<size_t>(i) * kCacheWarmupRdmaPushAccessRecordBytes;
    memcpy(&hits, ap, sizeof(hits));
    memcpy(&age_us, ap + sizeof(hits), sizeof(age_us));
    r.hits_total += hits;
    if (age_us == 0) {
      r.skipped_ineligible++;   // unknown recency: never worth a displacement
      continue;
    }
    const double age_s = static_cast<double>(age_us) * 1e-6;
    r.age_min_s = any_age ? std::min(r.age_min_s, age_s) : age_s;
    r.age_max_s = any_age ? std::max(r.age_max_s, age_s) : age_s;
    any_age = true;
    cands.push_back(Cand{i, static_cast<uint8_t>(rec.prio == 1 ? 2 : rec.prio),
                         now_us > age_us ? now_us - age_us : 1, WarmupEntryCharge(rec.len)});
  }
  std::sort(cands.begin(), cands.end(), [](const Cand& a, const Cand& b) {
    const bool ah = a.prio == 0, bh = b.prio == 0;
    if (ah != bh) return ah;                 // HIGH records first (the admission order)
    if (a.t != b.t) return a.t > b.t;        // most recently referenced first
    return a.i < b.i;
  });
  // 2. duplicates FIRST, before this node's LRU order is read: a resident is reported (never
  //    transferred), and a HIGH record's resident below HIGH is promoted now -- as select=off's
  //    duplicate path does (InsertForCacheWarmup -> PromoteWarmupDuplicate) -- so the snapshot
  //    below already shows every promotion (the entry at HIGH's newest position, the HIGH entry it
  //    displaced at BOTTOM's newest) and the plan never counts a victim the engine will not take.
  //    The probe is a warm-up lease: not a hit, no LRU move.
  std::vector<Cand> fresh;
  fresh.reserve(cands.size());
  for (const Cand& c : cands) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, c.i);
    const rocksdb::Slice key(rec.key, 16);
    rocksdb::Cache::Handle* h = nullptr;
    rocksdb::Cache::Priority eff = rocksdb::Cache::Priority::BOTTOM;
    const rocksdb::Status ls = g_block_cache->LookupForCacheWarmup(key, &h, &eff);
    if (ls.ok() && h != nullptr) {
      g_block_cache->ReleaseForCacheWarmup(h, eff);
      r.skipped_dup++;
      if (c.prio == 0 && eff != rocksdb::Cache::Priority::HIGH &&
          g_block_cache->PromoteForCacheWarmup(key, rocksdb::Cache::Priority::HIGH).ok()) {
        r.promoted_dup++;
      }
      continue;
    }
    fresh.push_back(c);
  }
  // 3. this node's LRU order (every linked entry, per shard, in eviction order) and pool stats
  std::vector<rocksdb::LRUCacheShardPoolStats> pools;
  rocksdb::Status st = rocksdb::GetLRUCacheShardPoolStats(g_block_cache.get(), &pools);
  std::vector<std::vector<rocksdb::LRUCacheEntryRecency>> shards;
  if (st.ok()) st = rocksdb::GetLRUCacheShardEntryRecency(g_block_cache.get(), &shards);
  if (!st.ok()) {
    r.err = st.ToString();
    return r;
  }
  if (pools.empty() || shards.size() != pools.size()) {
    r.err = "shard pool stats / entry recency mismatch";
    return r;
  }
  // this node's pools: bytes, oldest and newest last-reference age, over every shard
  uint64_t own_bytes[3] = {0, 0, 0}, own_oldest[3] = {0, 0, 0}, own_newest[3] = {0, 0, 0};
  bool own_any[3] = {false, false, false};
  size_t own_entries = 0;
  for (const auto& sh : shards) {
    for (const rocksdb::LRUCacheEntryRecency& e : sh) {
      const unsigned p = e.pool > 2 ? 2 : e.pool;
      own_bytes[p] += e.charge;
      own_entries++;
      if (e.last_ref_us > 0 && now_us > e.last_ref_us) {
        const uint64_t age = now_us - e.last_ref_us;
        own_oldest[p] = own_any[p] ? std::max(own_oldest[p], age) : age;
        own_newest[p] = own_any[p] ? std::min(own_newest[p], age) : age;
        own_any[p] = true;
      }
    }
  }
  // per shard: the three pools' index ranges in LRU order (contiguous: bottom, then low, then high)
  // and a cursor per pool = the oldest entry not yet examined. The records of a class are planned
  // most recent first, so an own-pool entry one record skipped (referenced at or after it) is
  // skipped by every later record of that class too: a cursor never has to go back, and the walk
  // below is exactly the engine's (InsertForCacheWarmupByRecency: oldest position first through
  // the pools at or below the record's; a lower pool any recency, the own pool only entries
  // referenced before the record, no stop inside a pool) when the engine admits each shard's
  // records in this order -- which WarmupInserter::SetSequentialShards makes it do.
  struct ShardSim {
    size_t begin[3] = {0, 0, 0}, end[3] = {0, 0, 0}, cur[3] = {0, 0, 0};   // index: 0 HIGH 1 LOW 2 BOTTOM
    int64_t free_bytes = 0;       // capacity - usage: negative when the shard is over capacity
                                  // (the engine then requires the deficit on top of the charge)
    uint64_t room_short[3] = {UINT64_MAX, UINT64_MAX, UINT64_MAX};   // per class: a rejected record's whole room (see below)
    bool segments_ok = true;      // the three segments cover the list (else: no victim planned here)
  };
  std::vector<ShardSim> sim(shards.size());
  size_t shards_unsegmented = 0;
  for (size_t s = 0; s < shards.size(); s++) {
    const auto& sh = shards[s];
    // the LRU walks bottom (oldest..newest), low, high; find each segment's bounds
    size_t i = 0;
    for (unsigned pool_order = 0; pool_order < 3; pool_order++) {
      const uint8_t pool = static_cast<uint8_t>(2 - pool_order);   // 2 BOTTOM, 1 LOW, 0 HIGH
      sim[s].begin[pool] = i;
      while (i < sh.size() && sh[i].pool == pool) i++;
      sim[s].end[pool] = i;
      sim[s].cur[pool] = sim[s].begin[pool];
    }
    if (i != sh.size()) {
      // not bottom..low..high as the engine documents its list: plan no victim on this shard
      // rather than one the engine would not take
      sim[s].segments_ok = false;
      shards_unsegmented++;
    }
    sim[s].free_bytes = static_cast<int64_t>(pools[s].capacity) - static_cast<int64_t>(pools[s].usage);
  }
  if (shards_unsegmented > 0) {
    fprintf(stderr, "[warmup:select] mode=age: %zu shard(s) not in bottom/low/high order; no victim planned there\n",
            shards_unsegmented);
  }
  // 4. the room plan over the records that are not resident, in the admission order
  uint64_t planned_evict_bytes = 0;
  for (const Cand& c : fresh) {
    const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, c.i);
    const rocksdb::Slice key(rec.key, 16);
    const size_t s = g_block_cache->GetCacheWarmupShardIndex(key);
    if (s >= sim.size()) {
      r.skipped_room++;
      continue;
    }
    ShardSim& S = sim[s];
    const std::vector<rocksdb::LRUCacheEntryRecency>& sh = shards[s];
    const bool high = c.prio == 0;
    if (!S.segments_ok) {
      r.skipped_room++;
      continue;
    }
    if (static_cast<int64_t>(c.charge) <= S.free_bytes) {
      S.free_bytes -= static_cast<int64_t>(c.charge);
      for (uint64_t& b : S.room_short) b = UINT64_MAX;   // the shard changed: no rejection bound holds
    } else {
      const uint64_t need = static_cast<uint64_t>(static_cast<int64_t>(c.charge) - S.free_bytes);
      // A record of this class was already rejected after the whole walk with `room_short` bytes
      // of room (free + every victim): a later record of the class sees at most that (its victims
      // are a subset, and nothing since could add room -- every accept resets the bound, and the
      // classes are planned one after the other, HIGH then BOTTOM, never interleaved), so one
      // that needs more is rejected without the walk: the cold-catalog case (every block older
      // than everything here) stays one walk per shard instead of one per record.
      if (c.charge > S.room_short[c.prio]) {
        r.skipped_ineligible++;
        continue;
      }
      // the engine's walk: classes below p (bottom, then low) in LRU order, any recency; then
      // class p, only entries referenced before t (unknown recency = never), through the pool
      uint64_t gathered = 0;
      size_t ncur[3] = {S.cur[0], S.cur[1], S.cur[2]};
      // pools strictly below p in LRU order: BOTTOM (2), then LOW (1); none for a BOTTOM block
      for (unsigned pool = 2; pool > static_cast<unsigned>(c.prio) && gathered < need; pool--) {
        while (gathered < need && ncur[pool] < S.end[pool]) {
          const rocksdb::LRUCacheEntryRecency& e = sh[ncur[pool]++];
          if (e.evictable) gathered += e.charge;
        }
      }
      {
        const unsigned pool = c.prio;
        while (gathered < need && ncur[pool] < S.end[pool]) {
          const rocksdb::LRUCacheEntryRecency& e = sh[ncur[pool]++];
          // referenced at or after the block: it stays, for this record and for every later one
          // of the class (older still) -- examined once
          if (e.evictable && e.last_ref_us != 0 && e.last_ref_us < c.t) gathered += e.charge;
        }
      }
      if (gathered < need) {
        r.skipped_ineligible++;   // would not survive here: nothing is evicted for it
        const int64_t room = S.free_bytes + static_cast<int64_t>(gathered);   // free + every victim
        S.room_short[c.prio] = room > 0 ? static_cast<uint64_t>(room) : 0;
        continue;
      }
      S.cur[0] = ncur[0]; S.cur[1] = ncur[1]; S.cur[2] = ncur[2];
      S.free_bytes = static_cast<int64_t>(gathered - need);
      for (uint64_t& b : S.room_short) b = UINT64_MAX;
      planned_evict_bytes += gathered;
    }
    r.accept.push_back(c.i);
    r.accepted_bytes += rec.len;
    if (high) r.accepted_high++; else r.accepted_other++;
  }
  r.eligible = r.accept.size();
  r.now_us = now_us;
  r.decide_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  r.ok = true;
  fprintf(stderr,
          "[warmup:select] mode=age records=%u valid=%zu hits_total=%llu age_min_s=%.3f age_max_s=%.1f "
          "src_high(mb=%.1f oldest_s=%.1f newest_s=%.3f) src_low(mb=%.1f oldest_s=%.1f newest_s=%.3f) "
          "src_bottom(mb=%.1f oldest_s=%.1f newest_s=%.3f) "
          "own_entries=%zu own_high(mb=%.1f oldest_s=%.1f newest_s=%.3f) "
          "own_low(mb=%.1f oldest_s=%.1f newest_s=%.3f) own_bottom(mb=%.1f oldest_s=%.1f newest_s=%.3f) "
          "accepted=%zu accepted_high=%llu accepted_other=%llu accepted_mb=%.1f catalog_mb=%.1f "
          "planned_evict_mb=%.1f skipped_dup=%llu promoted_dup=%llu skipped_ineligible=%llu "
          "skipped_room=%llu decide_secs=%.3f\n",
          count, r.records_valid, (unsigned long long)r.hits_total, r.age_min_s, r.age_max_s,
          src_pools[0] / 1048576.0, src_pools[1] * 1e-6, src_pools[2] * 1e-6,
          src_pools[3] / 1048576.0, src_pools[4] * 1e-6, src_pools[5] * 1e-6,
          src_pools[6] / 1048576.0, src_pools[7] * 1e-6, src_pools[8] * 1e-6,
          own_entries, own_bytes[0] / 1048576.0, own_oldest[0] * 1e-6, own_newest[0] * 1e-6,
          own_bytes[1] / 1048576.0, own_oldest[1] * 1e-6, own_newest[1] * 1e-6,
          own_bytes[2] / 1048576.0, own_oldest[2] * 1e-6, own_newest[2] * 1e-6,
          r.accept.size(), (unsigned long long)r.accepted_high, (unsigned long long)r.accepted_other,
          r.accepted_bytes / 1048576.0, r.catalog_bytes / 1048576.0, planned_evict_bytes / 1048576.0,
          (unsigned long long)r.skipped_dup, (unsigned long long)r.promoted_dup,
          (unsigned long long)r.skipped_ineligible, (unsigned long long)r.skipped_room, r.decide_secs);
  return r;
}

#endif  // HAVE_IBVERBS || MIGAGENT_LIB

#ifdef MIGAGENT_LIB
// ---- [migagent select 2026-10-25] MIG_CACHE_SELECT=file|block in the LIBRARY: the tcp select stream ----
// OLAP / CAB cache cells: the hotness arms must run inside mysqld too. The library has no
// RDMA plane, so the rdma_push select protocol (catalog + table -> accept list rides the grant -> WRITEs of
// the accepted records) is carried over the OP 20 socket instead (wire.h kCacheWarmupWireFlagTcpSelect):
//   source: CatalogWarmupDataBlocksForPull (the same no-touch leases, HIGH -> LOW -> BOTTOM, the same limits
//           as every transport) -> the version-5/6 header, records and file / access table exactly as
//           RelinkCacheHandoffRdmaPush builds them -> reads the accept list -> writes ONLY the accepted
//           payloads, in accept order -> releases the leases -> waits for the admission ack;
//   destination (TcpSelectWarmupReceive): the SAME selection functions as rdma_push
//           (SelectPushRecordsByFile / SelectPushRecordsByBlock, before anything is received), reads the
//           accepted payloads into one dense buffer and admits them through the same WarmupInserter
//           batch rules (RunPhased: HIGH first, then the rest) as the rdma_push region path.
// Differences from the KV server's arms, by construction of the host: (1) no kgstats thread in the library,
// so the destination's own density mu_dst comes from the per-reader stand-in ("readers": sum of
// (hits - 1) / age over its own open readers outside the catalog, over today's usage) instead of the
// hit-ticker history window; the [warmup:select] line says mu_from=readers. (2) Per-block hit counting is
// switched on at migagent_start, after the host opened its DB: blocks inserted before it carry age 0 and
// rate cold (the cells start mysqld well before the move, so the moved tenants' blocks are younger).
// Select off: neither function is reached; the tcp push and its bytes are unchanged.
static void RelinkCacheHandoffTcpSelect(std::string dhost, int dport, std::vector<std::string> cache_prefixes,
                                        SelStatsSnapshot sel_snap) {
  if (cache_prefixes.empty()) {
    fprintf(stderr, "[warmup] src: no stable relink block-cache prefixes; cache handoff skipped "
                    "(no storage fallback)\n");
    return;
  }
  const auto t0 = std::chrono::steady_clock::now();
  auto since = [](std::chrono::steady_clock::time_point a) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - a).count();
  };
  const CacheTransferDeadline deadline = NewCacheTransferDeadline();
  int fd = ConnectToShardForCacheWarmup(dhost, dport, deadline);
  if (fd < 0) { fprintf(stderr, "[warmup] src: connect to dst failed\n"); return; }
  ScopedFd scoped_fd(fd);
  const bool select_file = MigCacheSelectFile();
  uint8_t op = OP_MIG_CACHE_WARMUP;
  uint32_t magic = kCacheWarmupWireMagic;
  uint16_t version = select_file ? kCacheWarmupWireVersionSelect : kCacheWarmupWireVersionSelectBlock;
  uint16_t flags = kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagTcpSelect;
  uint64_t max_entry_bytes = MigCacheMaxEntryBytes();
  struct iovec preamble[5] = {
      {&op, sizeof(op)}, {&magic, sizeof(magic)}, {&version, sizeof(version)},
      {&flags, sizeof(flags)}, {&max_entry_bytes, sizeof(max_entry_bytes)}};
  uint8_t ack = CACHE_WARMUP_ACK_BAD_HEADER;
  if (!CacheWritevN(fd, preamble, 5, deadline) || !CacheReadN(fd, &ack, sizeof(ack), deadline) ||
      ack != CACHE_WARMUP_ACK_OK) {
    fprintf(stderr, "[warmup] src: destination rejected/failed versioned handshake (ack=%u, timeout=%ds, "
                    "select=%s transport=tcp: is the destination's MIG_CACHE_SELECT the same?)\n",
            static_cast<unsigned>(ack), MigCacheIoTimeoutSeconds(), MigCacheSelectName());
    return;
  }
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  std::unique_ptr<rocksdb::CacheWarmupPullCatalog> catalog;
  struct LeaseHold {   // the leases pin every cataloged payload until the accepted ones are written
    std::unique_ptr<rocksdb::CacheWarmupPullCatalog>& c;
    void Release() { if (c) c->Release(); }
    ~LeaseHold() { Release(); }
  } leases{catalog};
  const auto t_cat0 = std::chrono::steady_clock::now();
  {
    rocksdb::CacheDumpOptions cdo;
    cdo.clock = rocksdb::SystemClock::Default().get();
    std::unique_ptr<rocksdb::CacheDumper> dumper;
    s = rocksdb::NewDefaultCacheDumper(cdo, g_block_cache, nullptr, &dumper);
    if (s.ok()) s = dumper->SetDumpFilterPrefixes(cache_prefixes);
    if (s.ok()) {
      rocksdb::CacheWarmupOptions warmup_options;
      warmup_options.max_entry_bytes = max_entry_bytes;
      warmup_options.max_entries = MigBlockCacheMaxEntries();
      warmup_options.max_total_bytes = MigBlockCacheMaxTotalBytes();
      warmup_options.max_transfer_duration_micros = CacheTransferRemainingMicros(deadline);
      s = dumper->CatalogWarmupDataBlocksForPull(warmup_options, &catalog, &ws);
    }
  }
  if (s.ok() && !catalog) s = rocksdb::Status::Corruption("CatalogWarmupDataBlocksForPull returned no catalog");
  // records / tables, built exactly as RelinkCacheHandoffRdmaPush's stage|pin source does (dense offsets in
  // catalog order; the offset field is not used by this transport)
  std::vector<const rocksdb::CacheWarmupPulledBlock*> rec_block;
  std::string recs, atab, ftab;
  uint64_t payload_bytes = 0, sel_files = 0, sel_files_open = 0;
  if (s.ok()) {
    const std::vector<rocksdb::CacheWarmupPulledBlock>& blocks = catalog->blocks();
    if (blocks.size() > std::numeric_limits<uint32_t>::max()) {
      s = rocksdb::Status::InvalidArgument("catalog exceeds uint32 wire count");
    } else {
      rec_block.reserve(blocks.size());
      recs.reserve(blocks.size() * kCacheWarmupRdmaPushRecordBytes);
      if (!select_file) atab.reserve(blocks.size() * kCacheWarmupRdmaPushAccessRecordBytes);
      const uint64_t cat_now_us = select_file ? 0 : rocksdb::SystemClock::Default()->NowMicros();
      std::unordered_map<std::string, uint64_t> resident;   // file: prefix -> catalog bytes of the file
      for (const rocksdb::CacheWarmupPulledBlock& b : blocks) {
        if (b.key.size() != 16 || b.data == nullptr || b.size == 0 ||
            b.size > std::numeric_limits<uint32_t>::max()) {
          s = rocksdb::Status::Corruption("catalog entry violates the 16 B key / u32 len contract");
          break;
        }
        const uint32_t len = static_cast<uint32_t>(b.size);
        RdmaPutCatalogRecord(&recs, b.key, static_cast<uint8_t>(b.priority), len, payload_bytes);
        payload_bytes += len;
        rec_block.push_back(&b);
        if (select_file) {
          resident[b.key.substr(0, 8)] += len;
        } else {
          // block: hits since the insert, age = time in this cache (0 = inserted before counting was on)
          const uint32_t hits = b.hits;
          const uint64_t age_us =
              (b.insert_time_us > 0 && cat_now_us > b.insert_time_us) ? cat_now_us - b.insert_time_us : 0;
          atab.append(reinterpret_cast<const char*>(&hits), sizeof(hits));
          atab.append(reinterpret_cast<const char*>(&age_us), sizeof(age_us));
        }
      }
      if (s.ok() && select_file) {
        // wire v5 file table: one record per relinked file (the prefix filter, in filter order) plus any
        // catalog prefix the filter did not list, counters from the pre-drop snapshot (see the rdma_push source)
        if (!sel_snap.taken) {
          fprintf(stderr, "[warmup] src: ★SELECT no per-SST snapshot (%s): every file is shipped as cold, the "
                          "destination will accept nothing\n",
                  sel_snap.err.empty() ? "not taken" : sel_snap.err.c_str());
        }
        std::unordered_map<std::string, const rocksdb::SstAccessStats*> by_prefix;
        for (const rocksdb::SstAccessStats& a : sel_snap.files)
          by_prefix.emplace(std::string(a.cache_key_prefix, sizeof(a.cache_key_prefix)), &a);
        std::vector<std::string> table_order;
        std::unordered_set<std::string> listed;
        for (const std::string& pfx : cache_prefixes)
          if (pfx.size() == 8 && listed.insert(pfx).second) table_order.push_back(pfx);
        for (const rocksdb::CacheWarmupPulledBlock* b : rec_block) {
          std::string pfx = b->key.substr(0, 8);
          if (listed.insert(pfx).second) table_order.push_back(std::move(pfx));
        }
        for (const std::string& pfx : table_order) {
          uint64_t hits = 0, misses = 0, age = 0;
          const auto a = by_prefix.find(pfx);
          if (a != by_prefix.end()) {
            hits = a->second->fg_data_block_hits;
            misses = a->second->fg_data_block_misses;
            age = sel_snap.now_micros > a->second->open_time_micros
                      ? sel_snap.now_micros - a->second->open_time_micros : 0;
            if (age > 0) sel_files_open++;
          }
          const auto r = resident.find(pfx);
          const uint64_t res = r != resident.end() ? r->second : 0;
          ftab.append(pfx.data(), 8);
          ftab.append(reinterpret_cast<const char*>(&hits), sizeof(hits));
          ftab.append(reinterpret_cast<const char*>(&misses), sizeof(misses));
          ftab.append(reinterpret_cast<const char*>(&age), sizeof(age));
          ftab.append(reinterpret_cast<const char*>(&res), sizeof(res));
        }
        sel_files = table_order.size();
      }
    }
  }
  const double catalog_secs = since(t_cat0);
  if (!s.ok()) {
    // nothing sent after the handshake: the socket closes and the destination logs its failed catalog read
    fprintf(stderr, "[warmup] src: select=%s transport=tcp catalog failed (%s); cache handoff skipped\n",
            MigCacheSelectName(), s.ToString().c_str());
    return;
  }
  const uint32_t count = static_cast<uint32_t>(rec_block.size());
  std::string hdr;
  hdr.reserve(sizeof(count) + sizeof(payload_bytes) + 4 + ftab.size() + recs.size() + atab.size());
  hdr.append(reinterpret_cast<const char*>(&count), sizeof(count));
  hdr.append(reinterpret_cast<const char*>(&payload_bytes), sizeof(payload_bytes));
  if (select_file) {
    const uint32_t nfiles = static_cast<uint32_t>(sel_files);
    hdr.append(reinterpret_cast<const char*>(&nfiles), sizeof(nfiles));
    hdr.append(ftab);
  }
  hdr.append(recs);
  if (!select_file) hdr.append(atab);
  uint8_t dst_status = 1;
  uint32_t n_accept = 0;
  std::vector<uint32_t> accept;
  uint64_t sent = 0, sent_bytes = 0;
  uint64_t a_received = 0, a_admitted = 0, a_duplicate = 0, a_rejected = 0, a_bytes = 0;
  double a_secs = 0.0, grant_wait_secs = 0.0, send_secs = 0.0, ack_wait_secs = 0.0;
  std::string fail;
  const auto t_grant0 = std::chrono::steady_clock::now();
  if (!CacheWriteN(fd, hdr.data(), hdr.size(), deadline)) {
    fail = "catalog write";
  } else if (!CacheReadN(fd, &dst_status, sizeof(dst_status), deadline) ||
             !CacheReadN(fd, &n_accept, sizeof(n_accept), deadline)) {
    fail = "accept list header read";
  } else if (n_accept > count) {
    fail = "accept list longer than the catalog (" + std::to_string(n_accept) + " > " + std::to_string(count) + ")";
  } else {
    accept.resize(n_accept);
    if (n_accept > 0 && !CacheReadN(fd, accept.data(), static_cast<size_t>(n_accept) * sizeof(uint32_t), deadline)) {
      fail = "accept list read";
    } else {
      std::vector<bool> seen(count, false);
      for (uint32_t k = 0; k < n_accept && fail.empty(); k++) {
        if (accept[k] >= count || seen[accept[k]]) fail = "accept list entry out of range or repeated";
        else seen[accept[k]] = true;
      }
    }
  }
  grant_wait_secs = since(t_grant0);
  if (fail.empty() && n_accept > 0) {
    // the accepted payloads back to back, in accept order (len known to both sides from the record)
    const auto t_send0 = std::chrono::steady_clock::now();
    constexpr int kIovBatch = 512;
    struct iovec iov[kIovBatch];
    int n = 0;
    for (uint32_t k = 0; k < n_accept && fail.empty(); k++) {
      const rocksdb::CacheWarmupPulledBlock* b = rec_block[accept[k]];
      iov[n].iov_base = const_cast<void*>(b->data);
      iov[n].iov_len = b->size;
      n++;
      sent++;
      sent_bytes += b->size;
      if (n == kIovBatch || k + 1 == n_accept) {
        if (!CacheWritevN(fd, iov, n, deadline)) fail = "payload write";
        n = 0;
      }
    }
    send_secs = since(t_send0);
    if (fail.empty()) g_wu_blk_tx_bytes.fetch_add(sent_bytes, std::memory_order_relaxed);
  }
  leases.Release();   // every accepted payload is in the socket buffer (or the stream failed): unpin now
  if (fail.empty()) {
    const auto t_ack0 = std::chrono::steady_clock::now();
    char abuf[kCacheWarmupRdmaAckBytes];
    if (!CacheReadN(fd, abuf, sizeof(abuf), deadline)) {
      fail = "admission ack read";
    } else {
      const char* p = abuf;
      const uint8_t a_status = static_cast<uint8_t>(*p++);
      memcpy(&a_received, p, 8); p += 8;
      memcpy(&a_admitted, p, 8); p += 8;
      memcpy(&a_duplicate, p, 8); p += 8;
      memcpy(&a_rejected, p, 8); p += 8;
      memcpy(&a_bytes, p, 8); p += 8;
      memcpy(&a_secs, p, 8);
      if (dst_status == 0) dst_status = a_status;
    }
    ack_wait_secs = since(t_ack0);
  }
  if (!fail.empty()) ios = rocksdb::IOStatus::IOError("tcp select: " + fail);
  fprintf(stderr,
          "[warmup] src: select=%s transport=tcp stable_prefixes=%zu cataloged=%llu candidates=%llu staged=%llu "
          "catalog_mb=%.1f accepted=%u skipped_by_dst=%llu sent=%llu payload=%.1fMB sel_files=%llu "
          "sel_files_open=%llu dst(status=%u received=%llu admitted=%llu duplicate=%llu rejected=%llu "
          "bytes_mb=%.1f secs=%.3f) catalog_secs=%.3f grant_wait_secs=%.3f send_secs=%.3f ack_wait_secs=%.3f "
          "in %.2fs (%s/%s)\n",
          MigCacheSelectName(), cache_prefixes.size(), (unsigned long long)ws.cataloged_entries,
          (unsigned long long)ws.data_candidates, (unsigned long long)ws.entries_staged,
          payload_bytes / 1048576.0, n_accept, (unsigned long long)(count - n_accept), (unsigned long long)sent,
          sent_bytes / 1048576.0, (unsigned long long)sel_files, (unsigned long long)sel_files_open,
          static_cast<unsigned>(dst_status), (unsigned long long)a_received, (unsigned long long)a_admitted,
          (unsigned long long)a_duplicate, (unsigned long long)a_rejected, a_bytes / 1048576.0, a_secs,
          catalog_secs, grant_wait_secs, send_secs, ack_wait_secs, since(t0), s.ToString().c_str(),
          ios.ToString().c_str());
}

// Destination side of the library's tcp select stream: called from the OP 20 receiver with
// g_cache_handoff_dst_mu held, right after the OK ack (header version 5 / 6 + the TcpSelect flag, and this
// side is select=file|block). The mirror of RdmaPushWarmupReceive's region path with the socket as carrier.
static void TcpSelectWarmupReceive(int cfd, const CacheTransferDeadline& deadline, size_t max_entry_bytes,
                                   rocksdb::DB* db) {
  const auto t0 = std::chrono::steady_clock::now();
  auto since = [](std::chrono::steady_clock::time_point a) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - a).count();
  };
  const bool select_file = MigCacheSelectFile();
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  WarmupInserter inserter(deadline, nullptr, 0);
  uint64_t received = 0, received_bytes = 0, invalid = 0;
  double catalog_secs = 0.0, recv_secs = 0.0, admit_secs = 0.0;
  PushSelectResult sel;
  uint32_t count = 0;
  uint64_t payload_bytes = 0;
  auto send_accept = [&](uint8_t status, const std::vector<uint32_t>& acc) {
    std::string out;
    const uint32_t n = status == 0 ? static_cast<uint32_t>(acc.size()) : 0;
    out.push_back(static_cast<char>(status));
    out.append(reinterpret_cast<const char*>(&n), sizeof(n));
    if (n > 0) out.append(reinterpret_cast<const char*>(acc.data()), static_cast<size_t>(n) * sizeof(uint32_t));
    return CacheWriteN(cfd, out.data(), out.size(), deadline);
  };
  auto send_ack = [&](uint8_t status) {
    char buf[kCacheWarmupRdmaAckBytes];
    char* p = buf;
    *p++ = static_cast<char>(status);
    const uint64_t admitted = ws.entries_inserted, duplicate = ws.entries_duplicate,
                   rejected = ws.entries_rejected_no_space;
    memcpy(p, &received, 8); p += 8;
    memcpy(p, &admitted, 8); p += 8;
    memcpy(p, &duplicate, 8); p += 8;
    memcpy(p, &rejected, 8); p += 8;
    memcpy(p, &received_bytes, 8); p += 8;
    const double secs = since(t0);
    memcpy(p, &secs, 8);
    return CacheWriteN(cfd, buf, sizeof(buf), deadline);
  };
  auto log_result = [&]() {
    g_wu_blk_admitted.fetch_add(ws.entries_inserted, std::memory_order_relaxed);
    // same dst line as every transport (received=/admitted=/(OK/OK) for the harness), then the select detail
    fprintf(stderr,
            "[warmup] dst: received=%llu payload=%.1fMB admitted=%llu duplicate=%llu rejected_no_space=%llu "
            "invalid=%llu classes(admitted high=%llu low=%llu bottom=%llu)%s in %.2fs (%s/%s)\n",
            (unsigned long long)received, received_bytes / 1048576.0, (unsigned long long)ws.entries_inserted,
            (unsigned long long)ws.entries_duplicate, (unsigned long long)ws.entries_rejected_no_space,
            (unsigned long long)(ws.skipped_invalid + invalid), (unsigned long long)ws.high.entries_inserted,
            (unsigned long long)ws.low.entries_inserted, (unsigned long long)ws.bottom.entries_inserted,
            inserter.Report().Token().c_str(), since(t0), s.ToString().c_str(), ios.ToString().c_str());
    fprintf(stderr,
            "[warmup] dst: tcp select detail: mode=%s records=%u catalog_mb=%.1f accepted=%zu accepted_mb=%.1f "
            "catalog_secs=%.3f decide_secs=%.3f recv_secs=%.3f admit_secs=%.3f\n",
            MigCacheSelectName(), count, payload_bytes / 1048576.0, sel.accept.size(), sel.accepted_bytes / 1048576.0,
            catalog_secs, sel.decide_secs, recv_secs, admit_secs);
  };
  // --- catalog ---
  if (!CacheReadN(cfd, &count, sizeof(count), deadline) ||
      !CacheReadN(cfd, &payload_bytes, sizeof(payload_bytes), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup tcp select catalog header read");
    log_result();
    return;
  }
  if (count > MigBlockCacheMaxEntries() || payload_bytes > MigBlockCacheMaxTotalBytes()) {
    ios = rocksdb::IOStatus::Corruption("tcp select catalog exceeds destination limits");
    if (send_accept(1, {})) send_ack(1);
    log_result();
    return;
  }
  std::vector<PushSelFile> files;
  if (select_file) {
    uint32_t nfiles = 0;
    if (!CacheReadN(cfd, &nfiles, sizeof(nfiles), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup tcp select file table count read");
      log_result();
      return;
    }
    if (nfiles > MigBlockCacheMaxEntries()) {
      ios = rocksdb::IOStatus::Corruption("tcp select file table exceeds destination limits");
      if (send_accept(1, {})) send_ack(1);
      log_result();
      return;
    }
    std::string ftab(static_cast<size_t>(nfiles) * kCacheWarmupRdmaPushFileRecordBytes, '\0');
    if (nfiles > 0 && !CacheReadN(cfd, &ftab[0], ftab.size(), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup tcp select file table read");
      log_result();
      return;
    }
    files.resize(nfiles);
    for (uint32_t f = 0; f < nfiles; f++) {
      const char* p = ftab.data() + static_cast<size_t>(f) * kCacheWarmupRdmaPushFileRecordBytes;
      memcpy(files[f].prefix, p, 8);
      memcpy(&files[f].hits, p + 8, 8);
      memcpy(&files[f].misses, p + 16, 8);
      memcpy(&files[f].age_micros, p + 24, 8);
      memcpy(&files[f].resident_bytes, p + 32, 8);
    }
  }
  std::string recs(static_cast<size_t>(count) * kCacheWarmupRdmaPushRecordBytes, '\0');
  if (count > 0 && !CacheReadN(cfd, &recs[0], recs.size(), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup tcp select catalog read");
    log_result();
    return;
  }
  std::string atab;
  if (!select_file) {
    atab.assign(static_cast<size_t>(count) * kCacheWarmupRdmaPushAccessRecordBytes, '\0');
    if (count > 0 && !CacheReadN(cfd, &atab[0], atab.size(), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup tcp select access table read");
      log_result();
      return;
    }
  }
  catalog_secs = since(t0);
  if (count == 0) {
    if (send_accept(0, {})) send_ack(0);
    log_result();
    return;
  }
  // --- decide (before anything is received), exactly as the rdma_push destination ---
  sel = select_file ? SelectPushRecordsByFile(db, recs, count, max_entry_bytes, files)
                    : SelectPushRecordsByBlock(db, recs, atab, count, max_entry_bytes);
  if (!sel.ok) {
    fprintf(stderr, "[warmup:select] ★ stats unavailable, declining the hand-off: %s\n", sel.err.c_str());
    ios = rocksdb::IOStatus::IOError("select: " + sel.err);
    if (send_accept(1, {})) send_ack(1);
    log_result();
    return;
  }
  invalid += sel.invalid;
  g_wu_sel_skipped.fetch_add(sel.skipped_dup + sel.skipped_ineligible + sel.skipped_room, std::memory_order_relaxed);
  std::vector<uint64_t> acc_off;
  uint64_t acc_total = 0;
  size_t bad = 0;
  if (!push_src_plan::DenseOffsetsForAccepted(
          sel.accept.data(), sel.accept.size(), count,
          [&](uint32_t i) { return RdmaGetCatalogRecord(recs, i).len; }, &acc_off, &acc_total, &bad) ||
      acc_total > MigBlockCacheMaxTotalBytes()) {
    ios = rocksdb::IOStatus::Corruption("select: accept list position " + std::to_string(bad) +
                                        " out of range or repeated, or over the stream ceiling");
    if (send_accept(1, {})) send_ack(1);
    log_result();
    return;
  }
  if (!send_accept(0, sel.accept)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup tcp select accept list write");
    log_result();
    return;
  }
  if (sel.accept.empty()) {
    send_ack(0);
    log_result();
    return;
  }
  // --- the accepted payloads, dense, then the phased admission (copy mode: each worker copies its block into
  //     AllocateBlock(len, nullptr), as on the rdma_push region path) ---
  const auto t_recv0 = std::chrono::steady_clock::now();
  std::unique_ptr<char[]> region(new (std::nothrow) char[acc_total]);
  if (!region) {
    // keep the stream in step is impossible without the bytes' home: drop the connection (the source logs the
    // failed ack read), admit nothing
    ios = rocksdb::IOStatus::IOError("tcp select: cannot allocate " + std::to_string(acc_total) + " B");
    log_result();
    return;
  }
  if (!CacheReadN(cfd, region.get(), acc_total, deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup tcp select payload read");
    recv_secs = since(t_recv0);
    log_result();
    return;
  }
  recv_secs = since(t_recv0);
  received = sel.accept.size();
  received_bytes = acc_total;
  g_wu_sel_accepted.fetch_add(sel.accept.size(), std::memory_order_relaxed);
  g_wu_blk_rx_bytes.fetch_add(acc_total, std::memory_order_relaxed);
  const auto t_admit0 = std::chrono::steady_clock::now();
  for (size_t k = 0; k < sel.accept.size(); k++) {
    const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, sel.accept[k]);
    if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 || acc_off[k] > acc_total ||
        r.len > acc_total - acc_off[k]) {
      invalid++;
      continue;
    }
    WarmupItem item;
    memcpy(item.key, r.key, 16);
    item.prio = r.prio;
    item.len = r.len;
    item.data = region.get() + acc_off[k];
    inserter.Add(std::move(item));
  }
  inserter.RunPhased();
  AddWarmupStats(&ws, inserter.Sum());
  if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
  if (inserter.timed_out() && ios.ok()) ios = rocksdb::IOStatus::TimedOut("tcp select admit deadline");
  admit_secs = since(t_admit0);
  const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
  if (!send_ack(status) && ios.ok()) ios = rocksdb::IOStatus::IOError("cache-warmup tcp select ack write");
  log_result();
}
#endif  // MIGAGENT_LIB
#ifdef HAVE_IBVERBS

// ---- MIG_CACHE_TRANSPORT=rdma_push, destination side --------------------------------------------
// Called from the OP_MIG_CACHE_WARMUP receiver with g_cache_handoff_dst_mu held, right after the
// OK ack. Reads the catalog (offsets, not addresses), allocates + registers a receive region of
// max(off+len) bytes for REMOTE_WRITE, Connects, THEN replies with its endpoint + region so the
// source's first WRITE finds an RTS QP, waits for the source's done message and only then admits
// every record from the region through InsertWarmupDataBlock. The per-block CPU cost on this side
// is the insert alone (~7.5 us/block measured for the pull); posting the WRs moved to the source.
// [warmup insert 2026-09-23] MIG_WARMUP_ZERO_COPY=1 (default): instead of a region this side
// allocates arena slots (the block's final home; the arena MR is registered REMOTE_WRITE under
// rdma_push) and the source WRITEs each block into its slot; after a status-0 done message the
// slots go to the WarmupInserter as owned items (no copy).
// [push gather 2026-09-23] grant mode 2: the catalog arrives sorted by class, so this side forms
// RUNS of up to run_max consecutive same-class records, allocates each run as count CONSECUTIVE
// slots with ONE AllocateRun() (one class-mutex acquisition per run instead of per block) and
// grants {count, cls, addr} per run (14 B per ~30 blocks instead of 8 B per block); the source
// lands each run with one gather-WRITE. A run the arena cannot provide gets addr 0 (its records
// are no_slot on both sides). Any failure after the grant frees every run only AFTER Close() -- a
// late WRITE must hit a dead QP, never a slot the cache has meanwhile handed to a foreground
// block. ZERO_COPY=0 = the region path (grant mode 0), one WRITE per block, admitted through the
// inserter in copy mode.
// [sst access stats 2026-10-04] MIG_CACHE_SELECT=file (wire v5; this side is necessarily on the
// region path: stage|pin, no arena): after the catalog is parsed and BEFORE any region is acquired,
// SelectPushRecordsByFile decides which records to take; the region is sized to exactly their dense
// layout (push_src_plan::DenseOffsetsForAccepted, the function the source re-runs on the accept
// list), the grant carries the accept list, the done message is checked against n_accept, and only
// the accepted records are admitted from their dense offsets. n_accept == 0 => no region, the
// normal ack (status 0, received 0). `db` = this node's DB (its own per-SST counters); unused under
// select=off, where every byte and branch is today's.
static void RdmaPushWarmupReceive(int cfd, const CacheTransferDeadline& deadline,
                                  size_t max_entry_bytes, rocksdb::DB* db) {
  auto t0 = std::chrono::steady_clock::now();
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  uint64_t received = 0, received_bytes = 0, invalid = 0, region_len = 0;
  uint64_t src_written = 0, src_bytes = 0;
  uint64_t no_slot = 0, granted = 0;   // grant mode 2 accounting (records)
  double src_secs = 0.0, reg_secs = 0.0;
  // [push gather 2026-09-23] runs granted, the negotiated run length, and this side's split:
  // catalog receive + run formation, run allocation, grant send -> PushDone received.
  uint64_t runs = 0;
  unsigned run_max = 0;
  double alloc_secs = 0.0, catalog_secs = 0.0, grant_secs = 0.0;
  unsigned src_status = 1;
  bool timed_out = false, recv_persistent = false;   // [recv region] which region served this handoff
  // Zero-copy needs the arena registered on the device (rdma_push is arena-only at startup, but
  // check anyway); without it the region path (grant mode 0) serves the handoff.
  // [push src 2026-09-27] MIG_CACHE_PUSH_SRC=stage|pin run rdma_push WITHOUT an arena: this check
  // is what sends them down the region path (whatever MIG_WARMUP_ZERO_COPY says).
  const bool zero_copy = MigWarmupZeroCopy() && g_cache_arena && g_rdma_dev && g_rdma_dev->has_arena();
  WarmupInserter inserter(deadline, zero_copy ? g_cache_arena.get() : nullptr, zero_copy ? 1 : 0);
  std::string err;
  const rdma::RdmaEndpoint null_ep{};
  auto elapsed = [&]() {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  };
  // [sst access stats 2026-10-04] select=file state: the dispatcher admitted this stream at
  // version 5 only because this side is select=file, so the two agree on the v5 layout. `accept`
  // is empty until the selection ran (every decline / the count == 0 path reply n_accept = 0).
  const bool select_file = MigCacheSelectFile();
  const bool select_block = MigCacheSelectBlock();   // [block hit count 2026-10-06]
  const bool select_age = MigCacheSelectAge();       // [recency 2026-10-06]
  const bool select_any = select_file || select_block || select_age;
  uint64_t src_pools[9] = {0, 0, 0, 0, 0, 0, 0, 0, 0};   // v7 summary: {bytes, oldest, newest} x 3
  std::vector<PushSelFile> files;        // the catalog's file table (v5)
  std::string atab;                      // the catalog's access table (v6, count x 12 B)
  std::vector<uint32_t> accept;          // accepted record indices, emission order
  std::vector<uint64_t> acc_off;         // dense offset of accepted record k (= the source's)
  uint64_t sel_now_us = 0;               // [recency 2026-10-06] the age plan's clock (PushSelectResult::now_us)
  if (select_age) inserter.SetSequentialShards(true);
  // [recv ring 2026-10-11] ring mode (MIG_CACHE_RECV_RING_MB): the dispatcher admitted this stream
  // only with the RecvRing flag, so both sides agree on the ring protocol (wire.h). stage|pin never
  // take the zero-copy branch, so the ring always rides the region path below. ring_len /
  // ring_slots = the ring granted (set right before the grant); src_credit_wait = the source's
  // credit wait from its done message; ready_wait = this side's time blocked on the next ring
  // message; ring_pieces = pieces that landed and went through the inserter (each credited unless the
  // deadline passed during its insert). Unused, and nothing logged, with the ring off.
  const bool ring = MigCacheRecvRingOn() && !zero_copy;
  uint64_t ring_len = 0;
  uint32_t ring_slots = 0;
  uint64_t ring_pieces = 0;
  double src_credit_wait = 0.0, ready_wait = 0.0;
  // Grant mode 0 reply: [RdmaEndpoint][mode u8 = 0][region_addr u64][region_rkey u32]. Every
  // decline is this shape with addr 0 (wire.h).
  // [sst access stats 2026-10-04] select=file: + [n_accept u32][n_accept x u32] (wire v5); a
  // decline keeps addr 0 and carries n_accept 0.
  // [recv ring 2026-10-11] ring mode: mode u8 = 3 and the ring tuple [region_addr u64][region_rkey u32]
  // [region_len u64][slot_bytes u32][slots u32] instead (all zeros after addr 0), the accept list
  // as above.
  auto send_reply = [&](const rdma::RdmaEndpoint& ep, uint64_t addr, uint32_t rkey) {
    if (ring) {
      char rbuf[sizeof(rdma::RdmaEndpoint) + 1 + kCacheWarmupRdmaPushRingGrantBytes];
      const uint64_t len = addr == 0 ? 0 : ring_len;
      const uint32_t slot_bytes = addr == 0 ? 0 : kRdmaBulkPieceBytes;
      const uint32_t slots = addr == 0 ? 0 : ring_slots;
      size_t o = 0;
      memcpy(rbuf + o, &ep, sizeof(ep)); o += sizeof(ep);
      rbuf[o++] = static_cast<char>(kCacheWarmupRdmaPushGrantRing);
      memcpy(rbuf + o, &addr, sizeof(addr)); o += sizeof(addr);
      memcpy(rbuf + o, &rkey, sizeof(rkey)); o += sizeof(rkey);
      memcpy(rbuf + o, &len, sizeof(len)); o += sizeof(len);
      memcpy(rbuf + o, &slot_bytes, sizeof(slot_bytes)); o += sizeof(slot_bytes);
      memcpy(rbuf + o, &slots, sizeof(slots)); o += sizeof(slots);
      std::string rout(rbuf, o);
      if (select_any) {
        const uint32_t n = addr == 0 ? 0 : static_cast<uint32_t>(accept.size());
        rout.append(reinterpret_cast<const char*>(&n), sizeof(n));
        if (n > 0) {
          rout.append(reinterpret_cast<const char*>(accept.data()),
                      static_cast<size_t>(n) * kCacheWarmupRdmaPushAcceptIndexBytes);
        }
      }
      return CacheWriteN(cfd, rout.data(), rout.size(), deadline);
    }
    char buf[sizeof(rdma::RdmaEndpoint) + 1 + kCacheWarmupRdmaPushRegionBytes];
    memcpy(buf, &ep, sizeof(ep));
    buf[sizeof(ep)] = 0;
    memcpy(buf + sizeof(ep) + 1, &addr, sizeof(addr));
    memcpy(buf + sizeof(ep) + 1 + sizeof(addr), &rkey, sizeof(rkey));
    if (!select_any) return CacheWriteN(cfd, buf, sizeof(buf), deadline);
    std::string out(buf, sizeof(buf));
    // A decline (addr 0) carries n_accept 0 even after the selection chose records: the region,
    // the verbs setup or the Connect failed, so nothing will be received (wire.h).
    const uint32_t n = addr == 0 ? 0 : static_cast<uint32_t>(accept.size());
    out.append(reinterpret_cast<const char*>(&n), sizeof(n));
    if (n > 0) {
      out.append(reinterpret_cast<const char*>(accept.data()),
                 static_cast<size_t>(n) * kCacheWarmupRdmaPushAcceptIndexBytes);
    }
    return CacheWriteN(cfd, out.data(), out.size(), deadline);
  };
  // [push gather 2026-09-23] Grant mode 2 reply: [RdmaEndpoint][mode u8 = 2][nruns u32]
  // [run_max u16][nruns x {count u16, cls u32, addr u64}] (wire.h).
  struct GrantRun { uint16_t count; uint32_t cls; uint64_t addr; };
  auto send_run_reply = [&](const rdma::RdmaEndpoint& ep, const std::vector<GrantRun>& rv,
                            uint16_t rmax) {
    std::string buf;
    const uint32_t n = static_cast<uint32_t>(rv.size());
    buf.reserve(sizeof(ep) + 1 + sizeof(n) + sizeof(rmax) + kCacheWarmupRdmaPushRunBytes * rv.size());
    buf.append(reinterpret_cast<const char*>(&ep), sizeof(ep));
    buf.push_back(static_cast<char>(kCacheWarmupRdmaPushGrantRuns));
    buf.append(reinterpret_cast<const char*>(&n), sizeof(n));
    buf.append(reinterpret_cast<const char*>(&rmax), sizeof(rmax));
    for (const GrantRun& r : rv) {
      buf.append(reinterpret_cast<const char*>(&r.count), sizeof(r.count));
      buf.append(reinterpret_cast<const char*>(&r.cls), sizeof(r.cls));
      buf.append(reinterpret_cast<const char*>(&r.addr), sizeof(r.addr));
    }
    return CacheWriteN(cfd, buf.data(), buf.size(), deadline);
  };
  auto send_ack = [&](uint8_t status) {
    char buf[kCacheWarmupRdmaAckBytes];
    char* p = buf;
    *p++ = static_cast<char>(status);
    const uint64_t admitted = ws.entries_inserted, duplicate = ws.entries_duplicate,
                   rejected = ws.entries_rejected_no_space;
    memcpy(p, &received, 8); p += 8;
    memcpy(p, &admitted, 8); p += 8;
    memcpy(p, &duplicate, 8); p += 8;
    memcpy(p, &rejected, 8); p += 8;
    memcpy(p, &received_bytes, 8); p += 8;
    const double secs = elapsed();
    memcpy(p, &secs, 8);
    return CacheWriteN(cfd, buf, sizeof(buf), deadline);
  };
  auto log_result = [&]() {
    // Same format as the pull's dst line (received=/admitted=/(OK/OK) for the harness);
    // received = blocks the source reported written, payload = their bytes.
    g_wu_blk_admitted.fetch_add(ws.entries_inserted, std::memory_order_relaxed);
    fprintf(stderr,
            "[warmup] dst: received=%llu payload=%.1fMB admitted=%llu "
            "duplicate=%llu "
            "rejected_no_space=%llu invalid=%llu classes(admitted high=%llu "
            "low=%llu "
            "bottom=%llu)%s in %.2fs (%s/%s)\n",
            (unsigned long long)received, received_bytes / 1048576.0,
            (unsigned long long)ws.entries_inserted,
            (unsigned long long)ws.entries_duplicate,
            (unsigned long long)ws.entries_rejected_no_space,
            (unsigned long long)(ws.skipped_invalid + invalid),
            (unsigned long long)ws.high.entries_inserted,
            (unsigned long long)ws.low.entries_inserted,
            (unsigned long long)ws.bottom.entries_inserted,
            inserter.Report().Token().c_str(), elapsed(),
            s.ToString().c_str(), ios.ToString().c_str());
    // mode=push_gather: grant mode 2 (runs of arena slots, recv_region=arena, no region /
    // registration; was push_zc = per-record mode 1 until 2026-09-23); mode=push: grant mode 0
    // (receive region). granted/no_slot/runs/run_max/alloc_secs only count under push_gather.
    // [recv ring 2026-10-11] ring mode ONLY (empty otherwise, the line is exactly today's): ring=1
    // slots= (granted ring slots, 0 = declined before the grant) credit_wait_secs= (the SOURCE's
    // credit wait, from its done message, like src(write_secs=)) ready_wait_secs= (this side blocked
    // on the next ring message) ring_pieces= (pieces landed + inserted). region_mb stays the
    // payload's dense layout (it streamed through the ring), grant_secs = grant sent -> done received.
    std::string ring_tok;
    if (ring) {
      char b[192];
      snprintf(b, sizeof(b), " ring=1 slots=%u credit_wait_secs=%.3f ready_wait_secs=%.3f ring_pieces=%llu",
               ring_slots, src_credit_wait, ready_wait, (unsigned long long)ring_pieces);
      ring_tok = b;
    }
    fprintf(stderr,
            "[warmup] dst: rdma push detail: mode=%s region_mb=%.1f reg_secs=%.3f "
            "recv_region=%s src(status=%u written=%llu bytes_mb=%.1f write_secs=%.3f) "
            "granted=%llu no_slot=%llu timed_out=%d "
            "runs=%llu run_max=%u alloc_secs=%.3f catalog_secs=%.3f grant_secs=%.3f%s\n",
            zero_copy ? "push_gather" : "push", region_len / 1048576.0, reg_secs,
            zero_copy ? "arena" : recv_persistent ? "persistent" : "adhoc", src_status,
            (unsigned long long)src_written, src_bytes / 1048576.0, src_secs,
            (unsigned long long)granted, (unsigned long long)no_slot, timed_out ? 1 : 0,
            (unsigned long long)runs, run_max, alloc_secs, catalog_secs, grant_secs,
            ring_tok.c_str());
  };

  // --- catalog ---
  rdma::RdmaEndpoint src_ep{};
  uint32_t count = 0;
  uint16_t src_max_sge = 0;   // [push gather] the source device's gather width (wire v3)
  uint64_t payload_bytes = 0;
  if (!CacheReadN(cfd, &src_ep, sizeof(src_ep), deadline) ||
      !CacheReadN(cfd, &count, sizeof(count), deadline) ||
      !CacheReadN(cfd, &src_max_sge, sizeof(src_max_sge), deadline) ||
      !CacheReadN(cfd, &payload_bytes, sizeof(payload_bytes), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma push catalog header read");
    log_result();
    return;
  }
  if (count > MigBlockCacheMaxEntries() || payload_bytes > MigBlockCacheMaxTotalBytes()) {
    ios = rocksdb::IOStatus::Corruption("rdma push catalog exceeds destination limits");
    if (send_reply(null_ep, 0, 0)) send_ack(1);
    log_result();
    return;
  }
  if (select_file) {
    // [sst access stats 2026-10-04] wire v5: [nfiles u32][nfiles x 40 B] precede the records.
    // Bounded like the record count (a corrupt nfiles must not allocate arbitrarily).
    uint32_t nfiles = 0;
    if (!CacheReadN(cfd, &nfiles, sizeof(nfiles), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push file table count read");
      log_result();
      return;
    }
    if (nfiles > MigBlockCacheMaxEntries()) {
      ios = rocksdb::IOStatus::Corruption("rdma push file table exceeds destination limits");
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      log_result();
      return;
    }
    std::string ftab(static_cast<size_t>(nfiles) * kCacheWarmupRdmaPushFileRecordBytes, '\0');
    if (nfiles > 0 && !CacheReadN(cfd, &ftab[0], ftab.size(), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push file table read");
      log_result();
      return;
    }
    files.resize(nfiles);
    for (uint32_t f = 0; f < nfiles; f++) {
      const char* p = ftab.data() + static_cast<size_t>(f) * kCacheWarmupRdmaPushFileRecordBytes;
      memcpy(files[f].prefix, p, 8);
      memcpy(&files[f].hits, p + 8, 8);
      memcpy(&files[f].misses, p + 16, 8);
      memcpy(&files[f].age_micros, p + 24, 8);
      memcpy(&files[f].resident_bytes, p + 32, 8);
    }
  }
  if (select_age) {
    // [recency 2026-10-06] wire v7: [3 x {bytes u64, oldest_age_us u64, newest_age_us u64}]
    if (!CacheReadN(cfd, src_pools, sizeof(src_pools), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push pool summary read");
      log_result();
      return;
    }
  }
  std::string recs(static_cast<size_t>(count) * kCacheWarmupRdmaPushRecordBytes, '\0');
  if (count > 0 && !CacheReadN(cfd, &recs[0], recs.size(), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma push catalog read");
    log_result();
    return;
  }
  if (select_block || select_age) {
    // [block hit count 2026-10-06] wire v6 / v7: count x {hits u32, age_us u64} follow the records.
    atab.assign(static_cast<size_t>(count) * kCacheWarmupRdmaPushAccessRecordBytes, '\0');
    if (count > 0 && !CacheReadN(cfd, &atab[0], atab.size(), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push access table read");
      log_result();
      return;
    }
  }
  if (count == 0) {
    // Nothing to receive: region_addr 0 tells the source not to send a done message.
    if (send_reply(null_ep, 0, 0)) send_ack(0);
    log_result();
    return;
  }
  if (zero_copy) {
    // ---- [push gather 2026-09-23] grant mode 2: runs of consecutive same-class arena slots ----
    // run_max = min(knob, source max_sge, this device's max_sge), 1..64; a run is further capped
    // by the slots one chunk holds for its class (a fresh chunk must always fit a run).
    run_max = static_cast<unsigned>(std::max(
        1, std::min({MigWarmupGatherMax(), static_cast<int>(src_max_sge == 0 ? 1 : src_max_sge),
                     g_rdma_dev->max_sge(), 64})));
    std::vector<GrantRun> runs_v;
    runs_v.reserve(static_cast<size_t>(count) / run_max + 16);
    // Pass 1 (no allocation): walk the records in the order sent; a run grows while the class
    // repeats and count < cap, else a new run opens. An invalid record / class 0 (above the max
    // class, would be a malloc fallback and not RDMA-writable) is its own count-1 run with addr 0.
    {
      GrantRun open{0, 0, 0};
      for (uint32_t i = 0; i < count; i++) {
        const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, i);   // r.addr == off (unused here)
        const bool valid = !(r.len == 0 || r.len > max_entry_bytes || r.prio > 2);
        const uint32_t cls = valid ? static_cast<uint32_t>(g_cache_arena->ClassBytes(r.len)) : 0;
        if (!valid) invalid++;
        if (cls == 0) {
          if (open.count != 0) { runs_v.push_back(open); open = GrantRun{0, 0, 0}; }
          runs_v.push_back(GrantRun{1, 0, 0});
          continue;
        }
        const uint64_t per_chunk = rdma::PinnedArena::kChunkBytes / cls;   // >= 1 for any class
        const uint64_t cap = std::max<uint64_t>(1, std::min<uint64_t>(run_max, per_chunk));
        if (open.count != 0 && open.cls == cls && open.count < cap) {
          open.count++;
        } else {
          if (open.count != 0) runs_v.push_back(open);
          open = GrantRun{1, cls, 0};
        }
      }
      if (open.count != 0) runs_v.push_back(open);
    }
    runs = runs_v.size();
    catalog_secs = elapsed();   // catalog header + records received + runs formed
    // Runs are released ONLY after Close(): declared before the peer so scope order enforces it
    // on every exit path below; `released` is set once the slots' ownership moved to the items.
    struct RunsFree {
      std::vector<GrantRun>& v;
      bool released = false;
      ~RunsFree() {
        if (released) return;
        for (const GrantRun& r : v) {
          if (r.addr == 0) continue;
          for (uint32_t k = 0; k < r.count; k++) {
            g_cache_arena->Deallocate(reinterpret_cast<void*>(r.addr + static_cast<uint64_t>(k) * r.cls));
          }
        }
      }
    } runs_free{runs_v};
    // Pass 2: one AllocateRun() per run (one class-mutex acquisition per ~run_max blocks). 0 =
    // arena exhausted for that class -> the run is skipped (one attempt, no smaller retry).
    {
      const auto t_alloc0 = std::chrono::steady_clock::now();
      for (GrantRun& r : runs_v) {
        if (r.cls == 0) { no_slot += r.count; continue; }
        void* base = nullptr;
        const size_t n = g_cache_arena->AllocateRun(r.cls, r.count, &base);
        if (n == r.count && base != nullptr &&
            g_rdma_dev->ArenaContains(base, static_cast<size_t>(r.count) * r.cls)) {
          r.addr = reinterpret_cast<uint64_t>(base);
          granted += r.count;
        } else {
          for (size_t k = 0; k < n; k++) {   // contract says 0 or count; free any partial anyway
            g_cache_arena->Deallocate(static_cast<char*>(base) + k * r.cls);
          }
          r.addr = 0;
          no_slot += r.count;
        }
      }
      alloc_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_alloc0).count();
    }
    std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
    rdma::RdmaPeer& peer = *peer_holder;
    const std::string local_ip = LocalIpOfSocket(cfd);
    if (granted == 0) {
      ios = rocksdb::IOStatus::IOError("rdma push zero-copy: no arena slot for any record");
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      log_result();
      return;   // runs_free: nothing granted, nothing to free
    }
    if (!peer.Open(local_ip, &err) || !peer.CreateQp(kRdmaPushWindow, &err, /*remote_write=*/true)) {
      ios = rocksdb::IOStatus::IOError("rdma setup (local_ip=" + local_ip + "): " + err);
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      peer.Close();
      log_result();
      return;
    }
    if (!peer.Connect(src_ep, &err)) {   // RTS before the grant: the first WRITE must not be dropped
      ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      peer.Close();
      log_result();
      return;
    }
    // Local().rkey = the device's arena rkey (registered REMOTE_WRITE under rdma_push).
    const auto t_grant0 = std::chrono::steady_clock::now();
    if (!send_run_reply(peer.Local(), runs_v, static_cast<uint16_t>(run_max))) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push run grant write");
      peer.Close();
      log_result();
      return;
    }
    char done[kCacheWarmupRdmaPushDoneBytes];
    if (!CacheReadN(cfd, done, sizeof(done), deadline)) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma push done read");
      peer.Close();   // QP down before the runs are freed (scope order does the free)
      send_ack(1);
      log_result();
      return;
    }
    grant_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_grant0).count();
    {
      const char* p = done;
      src_status = static_cast<uint8_t>(*p);
      p += 1;
      memcpy(&src_written, p, 8); p += 8;
      memcpy(&src_bytes, p, 8); p += 8;
      memcpy(&src_secs, p, 8);
    }
    // Every WRITE the source posted has completed at its end (it polled them before sending done),
    // so the QP can go down now; the runs hold complete blocks iff status 0.
    peer.Close();
    if (src_status != 0 || src_written != count - no_slot) {
      ios = rocksdb::IOStatus::IOError("source reported push status=" + std::to_string(src_status) +
                                       " written=" + std::to_string(src_written) + "/" +
                                       std::to_string(count - no_slot));
      // partially written runs: admit nothing; runs_free returns them (after Close(), see above)
    } else {
      received = src_written;
      received_bytes = src_bytes;
      g_wu_blk_rx_bytes.fetch_add(src_bytes, std::memory_order_relaxed);
      // [push gather] slot k of a granted run = addr + k*cls, owned from here on by the item's
      // CacheAllocationPtr (arena deleter) -> the block cache after InsertWarmupDataBlockOwned.
      uint32_t cursor = 0;
      for (const GrantRun& r : runs_v) {
        if (r.addr != 0) {
          for (uint32_t k = 0; k < r.count; k++) {
            const RdmaCatalogRecord rec = RdmaGetCatalogRecord(recs, cursor + k);
            WarmupItem item;
            memcpy(item.key, rec.key, 16);
            item.prio = rec.prio;
            item.len = rec.len;
            item.buf = rocksdb::CacheAllocationPtr(
                reinterpret_cast<char*>(r.addr + static_cast<uint64_t>(k) * r.cls),
                rocksdb::CustomDeleter(g_cache_arena.get()));
            inserter.Add(std::move(item));
          }
        }
        cursor += r.count;
      }
      runs_free.released = true;   // every granted slot is now owned by an item
      inserter.RunPhased();
      AddWarmupStats(&ws, inserter.Sum());
      if (inserter.timed_out()) timed_out = true;
      if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
    }
    if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma push admit deadline");
    const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
    if (!send_ack(status) && ios.ok()) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack write");
    }
    log_result();
    return;
  }
  // Region geometry from the offsets (the source assigned them sequentially, 64 B aligned, so
  // max(off+len) == its region_len). Bounded by the same stream ceiling as the catalog plus the
  // alignment slack, so a corrupt offset cannot make this side allocate arbitrarily.
  // [push src 2026-09-27] MIG_CACHE_PUSH_SRC=stage|pin sources send DENSE, unaligned offsets
  // (off[i+1] = off[i] + len[i]); nothing on this side depends on the alignment, so this path
  // serves them unchanged.
  if (select_any) {
    // [sst access stats 2026-10-04] Decide first (D3), then size the region to exactly the accepted
    // records' dense layout. The record `off` fields are ignored under select=file|block.
    PushSelectResult sel =
        select_file  ? SelectPushRecordsByFile(db, recs, count, max_entry_bytes, files)
        : select_age ? SelectPushRecordsByAge(recs, atab, count, max_entry_bytes, src_pools)
                     : SelectPushRecordsByBlock(db, recs, atab, count, max_entry_bytes);
    if (!sel.ok) {
      // Loud decline instead of a guess: nothing is accepted, the source logs status 1.
      fprintf(stderr, "[warmup:select] ★ stats unavailable, declining the hand-off: %s\n",
              sel.err.c_str());
      ios = rocksdb::IOStatus::IOError("select: " + sel.err);
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      log_result();
      return;
    }
    invalid += sel.invalid;
    // Declined records count now; accepted ones only once they LANDED (status-0 done message with
    // written == n_accept, below), so no failure after the decision counts records that did not move.
    g_wu_sel_skipped.fetch_add(sel.skipped_dup + sel.skipped_ineligible + sel.skipped_room,
                               std::memory_order_relaxed);
    uint64_t acc_total = 0;
    size_t bad = 0;
    if (!push_src_plan::DenseOffsetsForAccepted(
            sel.accept.data(), sel.accept.size(), count,
            [&](uint32_t i) { return RdmaGetCatalogRecord(recs, i).len; }, &acc_off, &acc_total,
            &bad)) {
      // Cannot happen (the walk visits each record once); keep the protocol in step anyway.
      ios = rocksdb::IOStatus::Corruption("select: accept list position " + std::to_string(bad) +
                                          " out of range or repeated");
      if (send_reply(null_ep, 0, 0)) send_ack(1);
      log_result();
      return;
    }
    accept = std::move(sel.accept);
    sel_now_us = sel.now_us;
    region_len = acc_total;
    if (accept.empty()) {
      // Nothing worth sending: region 0, n_accept 0; the source reads the normal ack (status 0,
      // received 0) and sends no done message (wire.h).
      if (send_reply(null_ep, 0, 0)) send_ack(0);
      log_result();
      return;
    }
  } else {
    for (uint32_t i = 0; i < count; i++) {
      const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, i);   // r.addr == off here
      if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 ||
          r.addr > std::numeric_limits<uint64_t>::max() - r.len) {
        continue;  // counted as invalid at insert time
      }
      region_len = std::max<uint64_t>(region_len, r.addr + r.len);
    }
  }
  const uint64_t region_bound =
      static_cast<uint64_t>(MigBlockCacheMaxTotalBytes()) +
      static_cast<uint64_t>(count) * kCacheWarmupRdmaPushOffsetAlign;
  if (region_len == 0 || region_len > region_bound) {
    ios = rocksdb::IOStatus::Corruption("rdma push region exceeds destination limits");
    if (send_reply(null_ep, 0, 0)) send_ack(1);
    log_result();
    return;
  }

  // --- verbs: receive region (REMOTE_WRITE) + RC QP that accepts remote writes ---
  // [recv region] the persistent pre-registered region when it fits and is free (reg_secs stays
  // ~0), else the ad-hoc path: allocate + register per handoff (inside the timed window).
  // [recv ring 2026-10-11] ring mode: the region is the N MiB ring (= the persistent region main()
  // created), whatever region_len -- the payload streams through it piece by piece, so it no longer
  // has to fit (MIG_BLOCK_CACHE_MAX_TOTAL_MB above stays the catalog's sanity ceiling). Busy / absent
  // -> an ad-hoc ring of the same size, as for mode 0. Off: region_need == region_len (unchanged).
  const uint64_t region_need =
      ring ? (static_cast<uint64_t>(MigCacheRecvRingMb()) << 20) : region_len;
  uint32_t region_lkey = 0, region_rkey = 0;
  void* region = RdmaRecvRegionAcquire(region_need, &region_lkey, &region_rkey);
  recv_persistent = region != nullptr;
  if (!recv_persistent) region = AllocRdmaRegion(static_cast<size_t>(region_need));
  struct RegionFree {
    void* p;
    bool persistent;
    ~RegionFree() {
      if (persistent) RdmaRecvRegionRelease(p); else free(p);
    }
  } region_free{region, recv_persistent};   // declared BEFORE the peer: released/freed only after
                                           // Close() dropped the QP (and the ad-hoc MR)
  std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
  rdma::RdmaPeer& peer = *peer_holder;
  const std::string local_ip = LocalIpOfSocket(cfd);
  const auto t_reg = std::chrono::steady_clock::now();
  if (region == nullptr || !peer.Open(local_ip, &err) ||
      (!recv_persistent &&
       !peer.RegisterPinnedRemoteWrite(region, static_cast<size_t>(region_need), &region_lkey,
                                       &region_rkey, &err)) ||
      !peer.CreateQp(kRdmaPushWindow, &err, /*remote_write=*/true)) {
    ios = rocksdb::IOStatus::IOError("rdma setup (local_ip=" + local_ip + "): " +
                                     (region ? err : std::string("region alloc")));
    if (send_reply(null_ep, 0, 0)) send_ack(1);
    peer.Close();
    log_result();
    return;
  }
  reg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_reg).count();
  // Connect FIRST (INIT -> RTR -> RTS against the source's endpoint), reply second: the source
  // posts its first WRITE as soon as it has Connected, and a WRITE to a responder still in INIT
  // is silently dropped and recovered only by the requester's 67 ms ack-timeout retry.
  if (!peer.Connect(src_ep, &err)) {
    ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
    if (send_reply(null_ep, 0, 0)) send_ack(1);
    peer.Close();
    log_result();
    return;
  }
  if (ring) {   // [recv ring 2026-10-11] the tuple send_reply puts on the wire for this grant
    ring_len = region_need;
    ring_slots = static_cast<uint32_t>(region_need / kRdmaBulkPieceBytes);
  }
  if (!send_reply(peer.Local(), reinterpret_cast<uint64_t>(region), region_rkey)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma push endpoint write");
    peer.Close();
    log_result();
    return;
  }
  if (ring) {
    // [recv ring 2026-10-11] Stream the payload through the ring (wire.h). Per "piece ready" -- sent
    // by the source once every WRITE of that piece COMPLETED there, so its bytes are in the slot --
    // validate the piece against this side's own layout (the same send positions and dense offsets
    // the source cut it from), hand its records to the inserter as copy-mode items pointing into
    // slot piece % ring_slots, admit them (RunPiecePhased: HIGH, then LOW+BOTTOM, handoff-wide
    // budgets; it returns only once every copy out of the slot is done), then credit the slot
    // back. This side never writes into the ring and reads slot k % ring_slots only between piece
    // k's ready and its credit; the source refills the slot only after that credit. Unlike mode 0
    // a piece is admitted as soon as it has landed (each piece is complete on its own); the done
    // message still decides the ack: status 0 only when the source wrote every send position and
    // every one of them landed here. A malformed ready answers a status-1 credit (the source stops
    // at once), drains the stream to the done message and acks 1. A socket error or the deadline
    // ends the handoff with no further message. The QP is closed before the ring is released.
    const size_t n_send = select_any ? accept.size() : static_cast<size_t>(count);
    auto rec_of = [&](size_t p) -> uint32_t {
      return select_any ? accept[p] : static_cast<uint32_t>(p);
    };
    auto off_of = [&](size_t p) -> uint64_t {   // dense offset of send position p (the source's)
      return select_any ? acc_off[p] : RdmaGetCatalogRecord(recs, static_cast<uint32_t>(p)).addr;
    };
    auto parse_done = [&](const char* d) {   // the 33 B after the kind byte
      const char* p = d;
      src_status = static_cast<uint8_t>(*p);
      p += 1;
      memcpy(&src_written, p, 8); p += 8;
      memcpy(&src_bytes, p, 8); p += 8;
      memcpy(&src_secs, p, 8); p += 8;
      memcpy(&src_credit_wait, p, 8);
    };
    const auto t_ring0 = std::chrono::steady_clock::now();
    size_t next_pos = 0;          // send positions [0, next_pos) landed and went through the inserter
    bool done_seen = false, refused = false, in_step = false;
    std::string why;              // the refusal's reason
    while (true) {
      const auto t_r0 = std::chrono::steady_clock::now();
      uint8_t kind = 0xff;
      if (!CacheReadN(cfd, &kind, sizeof(kind), deadline)) {
        ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring message read");
        break;
      }
      if (kind == kCacheWarmupRdmaPushRingMsgDone) {
        char d[kCacheWarmupRdmaPushRingDoneBytes];
        if (!CacheReadN(cfd, d, sizeof(d), deadline)) {
          ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring done read");
          break;
        }
        ready_wait += std::chrono::duration<double>(std::chrono::steady_clock::now() - t_r0).count();
        parse_done(d);
        done_seen = true;
        break;
      }
      if (kind != kCacheWarmupRdmaPushRingMsgReady) {   // out of step: nothing more can be parsed
        why = "unknown ring message kind " + std::to_string(static_cast<unsigned>(kind));
        refused = true;
        break;
      }
      char rb[kCacheWarmupRdmaPushRingReadyBytes];
      if (!CacheReadN(cfd, rb, sizeof(rb), deadline)) {
        ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring ready read");
        break;
      }
      ready_wait += std::chrono::duration<double>(std::chrono::steady_clock::now() - t_r0).count();
      uint32_t piece = 0, bytes = 0, first = 0, last = 0;
      memcpy(&piece, rb, 4);
      memcpy(&bytes, rb + 4, 4);
      memcpy(&first, rb + 8, 4);
      memcpy(&last, rb + 12, 4);
      if (piece != ring_pieces || first != next_pos || last <= first || last > n_send || bytes == 0 ||
          bytes > kRdmaBulkPieceBytes) {
        why = "ready piece=" + std::to_string(piece) + " bytes=" + std::to_string(bytes) + " positions [" +
              std::to_string(first) + "," + std::to_string(last) + ") (expected piece " +
              std::to_string(ring_pieces) + " from position " + std::to_string(next_pos) + " of " +
              std::to_string(n_send) + ", 0 < bytes <= one slot)";
        refused = true;
        in_step = true;
        break;
      }
      // the piece must be exactly the source's dense layout of [first, last): every position at
      // base + the lengths before it, bytes = their sum (so every item lies inside the slot)
      const uint64_t base_off = off_of(first);
      uint64_t run = 0;
      bool dense = true;
      for (size_t p = first; p < last; p++) {
        if (off_of(p) != base_off + run) {
          dense = false;
          break;
        }
        run += RdmaGetCatalogRecord(recs, rec_of(p)).len;
      }
      if (!dense || run != bytes) {
        why = "ready piece=" + std::to_string(piece) + " positions [" + std::to_string(first) + "," +
              std::to_string(last) + ") are not this side's dense layout (bytes " + std::to_string(bytes) +
              ", layout " + (dense ? std::to_string(run) : std::string("not dense")) + ")";
        refused = true;
        in_step = true;
        break;
      }
      const char* const slot =
          static_cast<const char*>(region) + static_cast<size_t>(piece % ring_slots) * kRdmaBulkPieceBytes;
      for (size_t p = first; p < last; p++) {
        const uint32_t ri = rec_of(p);
        const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, ri);
        if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2) {
          invalid++;
          continue;
        }
        WarmupItem item;
        memcpy(item.key, r.key, 16);
        item.prio = r.prio;
        item.len = r.len;
        item.data = slot + (off_of(p) - base_off);
        if (select_age) {
          // [recency 2026-10-06] as in the mode-0 path below: the plan's clock, clamped to 1, and
          // the key's shard for the in-order admission
          uint64_t age_us = 0;
          memcpy(&age_us, atab.data() + static_cast<size_t>(ri) * kCacheWarmupRdmaPushAccessRecordBytes + 4,
                 sizeof(age_us));
          item.last_ref_us = sel_now_us > age_us ? sel_now_us - age_us : 1;
          item.shard = static_cast<uint32_t>(
              g_block_cache->GetCacheWarmupShardIndex(rocksdb::Slice(item.key, 16)));
        }
        inserter.Add(std::move(item));
      }
      inserter.RunPiecePhased();   // every copy out of the slot is done when this returns
      // landed (and admitted, or dropped by a budget): counted here, once per piece
      received += last - first;
      received_bytes += bytes;
      ring_pieces++;
      next_pos = last;
      g_wu_blk_rx_bytes.fetch_add(bytes, std::memory_order_relaxed);
      if (select_any) g_wu_sel_accepted.fetch_add(last - first, std::memory_order_relaxed);
      if (inserter.timed_out()) {   // past the transfer deadline: no message can go out any more
        timed_out = true;
        break;
      }
      char cr[kCacheWarmupRdmaPushRingCreditBytes];
      cr[0] = 0;
      memcpy(cr + 1, &piece, sizeof(piece));
      if (!CacheWriteN(cfd, cr, sizeof(cr), deadline)) {
        ios = rocksdb::IOStatus::IOError("cache-warmup rdma push ring credit write");
        break;
      }
    }
    if (refused) {
      ios = rocksdb::IOStatus::Corruption("rdma push ring: " + why);
      fprintf(stderr, "[warmup] dst: ★RING refused the stream: %s\n", why.c_str());
      // best effort: a status-1 credit stops the source at once (it sends its done, status 1, and
      // then reads the ack); in step, drain to that done message so the ack below is read in step
      char cr[kCacheWarmupRdmaPushRingCreditBytes];
      const uint32_t at = static_cast<uint32_t>(ring_pieces);
      cr[0] = 1;
      memcpy(cr + 1, &at, sizeof(at));
      if (CacheWriteN(cfd, cr, sizeof(cr), deadline) && in_step) {
        while (true) {
          uint8_t k2 = 0xff;
          if (!CacheReadN(cfd, &k2, sizeof(k2), deadline)) break;
          if (k2 == kCacheWarmupRdmaPushRingMsgReady) {
            char skip[kCacheWarmupRdmaPushRingReadyBytes];
            if (!CacheReadN(cfd, skip, sizeof(skip), deadline)) break;
            continue;   // a piece that landed after the refusal: not admitted, not credited
          }
          if (k2 == kCacheWarmupRdmaPushRingMsgDone) {
            char d[kCacheWarmupRdmaPushRingDoneBytes];
            if (CacheReadN(cfd, d, sizeof(d), deadline)) {
              parse_done(d);
              done_seen = true;
            }
          }
          break;
        }
      }
    }
    grant_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_ring0).count();
    peer.Close();   // QP down before region_free releases / frees the ring: a late WRITE hits a dead QP
    AddWarmupStats(&ws, inserter.Sum());   // once: the inserter accumulated every piece
    if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
    if (done_seen && ios.ok() && (src_status != 0 || src_written != n_send || next_pos != n_send)) {
      ios = rocksdb::IOStatus::IOError("source reported push status=" + std::to_string(src_status) +
                                       " written=" + std::to_string(src_written) + "/" +
                                       std::to_string(n_send) + " (ring: " + std::to_string(next_pos) +
                                       " positions landed here)");
    }
    if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma push admit deadline");
    const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
    if (!send_ack(status) && ios.ok()) {
      ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack write");
    }
    log_result();
    return;
  }
  // --- wait for the source's done message (the WRITEs land meanwhile; nothing to poll here) ---
  char done[kCacheWarmupRdmaPushDoneBytes];
  if (!CacheReadN(cfd, done, sizeof(done), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma push done read");
    peer.Close();   // QP + MR down before the region is freed: a late WRITE hits a dead MR
    send_ack(1);
    log_result();
    return;
  }
  {
    const char* p = done;
    src_status = static_cast<uint8_t>(*p);
    p += 1;
    memcpy(&src_written, p, 8); p += 8;
    memcpy(&src_bytes, p, 8); p += 8;
    memcpy(&src_secs, p, 8);
  }
  // [sst access stats 2026-10-04] select=file|block: the source wrote the ACCEPTED records (n_accept).
  const uint64_t expect_written = select_any ? accept.size() : count;
  if (src_status != 0 || src_written != expect_written) {
    // Partially written region: admit nothing (the bytes of an unwritten block are whatever the
    // allocator left there).
    ios = rocksdb::IOStatus::IOError("source reported push status=" + std::to_string(src_status) +
                                     " written=" + std::to_string(src_written) + "/" +
                                     std::to_string(expect_written));
  } else {
    received = src_written;
    received_bytes = src_bytes;
    if (select_any) {
      g_wu_sel_accepted.fetch_add(accept.size(), std::memory_order_relaxed);   // landed (see above)
    }
    g_wu_blk_rx_bytes.fetch_add(src_bytes, std::memory_order_relaxed);
    // [warmup insert] copy-mode items pointing into the region (it outlives the phased insert:
    // region_free runs at scope exit); each worker copies into AllocateBlock(len, nullptr) = the
    // malloc + memcpy of the old inline insert.
    if (select_any) {
      // [sst access stats 2026-10-04] only the accepted records, each from its dense offset (the
      // layout the source derived from the same accept list); acc_off[k] + len <= region_len by
      // construction, kept as a guard.
      for (size_t k = 0; k < accept.size(); k++) {
        const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, accept[k]);
        if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 ||
            acc_off[k] > region_len || r.len > region_len - acc_off[k]) {
          invalid++;
          continue;
        }
        WarmupItem item;
        memcpy(item.key, r.key, 16);
        item.prio = r.prio;
        item.len = r.len;
        item.data = static_cast<const char*>(region) + acc_off[k];
        if (select_age) {
          // [recency 2026-10-06] the block's recency on THIS node's clock, converted with the
          // clock the plan used (so the engine applies exactly the rule the plan simulated; a clock
          // read here, after the transfer, would make every block read newer by the transfer
          // time), clamped to 1 so it never reads as "unknown"; and its shard, for the in-order
          // admission (SetSequentialShards)
          uint64_t age_us = 0;
          memcpy(&age_us, atab.data() + static_cast<size_t>(accept[k]) *
                                            kCacheWarmupRdmaPushAccessRecordBytes + 4,
                 sizeof(age_us));
          item.last_ref_us = sel_now_us > age_us ? sel_now_us - age_us : 1;
          item.shard = static_cast<uint32_t>(
              g_block_cache->GetCacheWarmupShardIndex(rocksdb::Slice(item.key, 16)));
        }
        inserter.Add(std::move(item));
      }
    } else {
      for (uint32_t i = 0; i < count; i++) {
        const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, i);   // r.addr == off
        if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 ||
            r.addr > region_len || r.len > region_len - r.addr) {
          invalid++;
          continue;
        }
        WarmupItem item;
        memcpy(item.key, r.key, 16);
        item.prio = r.prio;
        item.len = r.len;
        item.data = static_cast<const char*>(region) + r.addr;
        inserter.Add(std::move(item));
      }
    }
    inserter.RunPhased();
    AddWarmupStats(&ws, inserter.Sum());
    if (inserter.timed_out()) timed_out = true;
    if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
  }
  peer.Close();   // the region's MR is dropped here; region_free frees the memory after
  if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma push admit deadline");
  const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
  if (!send_ack(status) && ios.ok()) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack write");
  }
  log_result();
}

// ---- MIG_CACHE_RDMA_MODE=bulk, destination side (transport rdma, flag RdmaPull|RdmaBulk) --------
// The catalog arrives exactly as in the selective pull and is used as the FILTER; what changes is
// the wire: instead of one READ per cataloged block, this side READs the source's whole arena
// [region_base, region_base+region_len) into a staging buffer with contiguous kRdmaBulkPieceBytes
// READs (kRdmaBulkWindow in flight -- ib_read_bw: 11.7 GB/s at 1 MiB, so 2.5 GB ~ 0.22 s), then
// admits every cataloged block from staging at addr - region_base. Bytes acked = region_len read.
// Bound: a region above MIG_BLOCK_CACHE_MAX_TOTAL_MB x 4 is refused (2 GB cache + 25 % slack =
// 2.5 GB; x4 leaves room for CACHE=8192 and refuses a misconfigured pair), as is a staging buffer
// that cannot be allocated/registered. The staging buffer is freed after Close() dropped its MR.
static void RdmaBulkWarmupReceive(int cfd, const CacheTransferDeadline& deadline,
                                  size_t max_entry_bytes) {
  auto t0 = std::chrono::steady_clock::now();
  rocksdb::Status s;
  rocksdb::IOStatus ios;
  rocksdb::CacheWarmupTransferStats ws;
  // [warmup insert] copy mode out of staging; the copies land in the arena (arena-resident like
  // the pull's) when there is one. zero_copy=0 by construction (the region is read as a whole).
  WarmupInserter inserter(deadline, g_cache_arena ? g_cache_arena.get() : nullptr, 0);
  uint64_t received = 0, bytes_read = 0, read_failed = 0, invalid = 0, out_of_region = 0;
  uint64_t region_base = 0, region_len = 0, pieces = 0, pieces_done = 0;
  double reg_secs = 0.0, read_secs = 0.0;
  bool timed_out = false, recv_persistent = false;   // [recv region] which staging served this handoff
  std::string err, first_read_err;
  const rdma::RdmaEndpoint null_ep{};
  auto elapsed = [&]() {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  };
  auto send_ack = [&](uint8_t status) {
    char buf[kCacheWarmupRdmaAckBytes];
    char* p = buf;
    *p++ = static_cast<char>(status);
    const uint64_t admitted = ws.entries_inserted, duplicate = ws.entries_duplicate,
                   rejected = ws.entries_rejected_no_space;
    memcpy(p, &received, 8); p += 8;
    memcpy(p, &admitted, 8); p += 8;
    memcpy(p, &duplicate, 8); p += 8;
    memcpy(p, &rejected, 8); p += 8;
    memcpy(p, &bytes_read, 8); p += 8;
    const double secs = elapsed();
    memcpy(p, &secs, 8);
    return CacheWriteN(cfd, buf, sizeof(buf), deadline);
  };
  auto log_result = [&]() {
    // received = cataloged blocks admitted from staging (in-region), payload = region bytes read.
    g_wu_blk_admitted.fetch_add(ws.entries_inserted, std::memory_order_relaxed);
    fprintf(stderr,
            "[warmup] dst: received=%llu payload=%.1fMB admitted=%llu "
            "duplicate=%llu "
            "rejected_no_space=%llu invalid=%llu classes(admitted high=%llu "
            "low=%llu "
            "bottom=%llu)%s in %.2fs (%s/%s)\n",
            (unsigned long long)received, bytes_read / 1048576.0,
            (unsigned long long)ws.entries_inserted,
            (unsigned long long)ws.entries_duplicate,
            (unsigned long long)ws.entries_rejected_no_space,
            (unsigned long long)(ws.skipped_invalid + invalid),
            (unsigned long long)ws.high.entries_inserted,
            (unsigned long long)ws.low.entries_inserted,
            (unsigned long long)ws.bottom.entries_inserted,
            inserter.Report().Token().c_str(), elapsed(),
            s.ToString().c_str(), ios.ToString().c_str());
    fprintf(stderr,
            "[warmup] dst: rdma pull detail: mode=bulk region_mb=%.1f pieces=%llu/%llu "
            "reg_secs=%.3f recv_region=%s read_secs=%.3f read_failed=%llu out_of_region=%llu "
            "timed_out=%d (%s)\n",
            region_len / 1048576.0, (unsigned long long)pieces_done, (unsigned long long)pieces,
            reg_secs, recv_persistent ? "persistent" : "adhoc", read_secs,
            (unsigned long long)read_failed, (unsigned long long)out_of_region, timed_out ? 1 : 0,
            bytes_read ? "" : "nothing read");
  };

  // --- catalog + region ---
  rdma::RdmaEndpoint src_ep{};
  uint32_t count = 0;
  uint64_t payload_bytes = 0;
  if (!CacheReadN(cfd, &src_ep, sizeof(src_ep), deadline) ||
      !CacheReadN(cfd, &region_base, sizeof(region_base), deadline) ||
      !CacheReadN(cfd, &region_len, sizeof(region_len), deadline) ||
      !CacheReadN(cfd, &count, sizeof(count), deadline) ||
      !CacheReadN(cfd, &payload_bytes, sizeof(payload_bytes), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma bulk catalog header read");
    log_result();
    return;
  }
  const uint64_t region_bound = static_cast<uint64_t>(MigBlockCacheMaxTotalBytes()) * 4;
  if (count > MigBlockCacheMaxEntries() || payload_bytes > MigBlockCacheMaxTotalBytes() ||
      region_base == 0 || region_len == 0 || region_len > region_bound ||
      region_base > std::numeric_limits<uint64_t>::max() - region_len) {
    ios = rocksdb::IOStatus::Corruption("rdma bulk catalog/region exceeds destination limits");
    if (CacheWriteN(cfd, &null_ep, sizeof(null_ep), deadline)) send_ack(1);
    log_result();
    return;
  }
  std::string recs(static_cast<size_t>(count) * kCacheWarmupRdmaRecordBytes, '\0');
  if (count > 0 && !CacheReadN(cfd, &recs[0], recs.size(), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma bulk catalog read");
    log_result();
    return;
  }

  // --- verbs: staging buffer (LOCAL_WRITE) + RC QP ---
  // [recv region] the persistent pre-registered region when it fits and is free (reg_secs stays
  // ~0), else the ad-hoc path: allocate + register per handoff (inside the timed window).
  uint32_t staging_lkey = 0, staging_rkey_unused = 0;
  void* staging = RdmaRecvRegionAcquire(region_len, &staging_lkey, &staging_rkey_unused);
  recv_persistent = staging != nullptr;
  if (!recv_persistent) staging = AllocRdmaRegion(static_cast<size_t>(region_len));
  struct StagingFree {
    void* p;
    bool persistent;
    ~StagingFree() {
      if (persistent) RdmaRecvRegionRelease(p); else free(p);
    }
  } staging_free{staging, recv_persistent};   // declared BEFORE the peer: released/freed only
                                             // after Close() dropped the QP (and the ad-hoc MR)
  std::unique_ptr<rdma::RdmaPeer> peer_holder = NewRdmaPeer();
  rdma::RdmaPeer& peer = *peer_holder;
  const std::string local_ip = LocalIpOfSocket(cfd);
  const auto t_reg = std::chrono::steady_clock::now();
  if (staging == nullptr || !peer.Open(local_ip, &err) ||
      (!recv_persistent &&
       !peer.RegisterPinned(staging, static_cast<size_t>(region_len), &staging_lkey, &err)) ||
      !peer.CreateQp(kRdmaBulkWindow, &err)) {
    ios = rocksdb::IOStatus::IOError("rdma setup (local_ip=" + local_ip + "): " +
                                     (staging ? err : std::string("staging alloc")));
    if (CacheWriteN(cfd, &null_ep, sizeof(null_ep), deadline)) send_ack(1);
    peer.Close();
    log_result();
    return;
  }
  reg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_reg).count();
  const rdma::RdmaEndpoint local = peer.Local();
  if (!CacheWriteN(cfd, &local, sizeof(local), deadline)) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma endpoint write");
    peer.Close();
    log_result();
    return;
  }
  // The source sends the ready byte only when count > 0 (its pull-side rule, unchanged); with an
  // empty catalog there is nothing to admit, so the region is not read either.
  if (count > 0) {
    if (!peer.Connect(src_ep, &err)) {
      ios = rocksdb::IOStatus::IOError("rdma connect: " + err);
      peer.Close();
      send_ack(1);
      log_result();
      return;
    }
    uint8_t ready = 0;
    if (!CacheReadN(cfd, &ready, sizeof(ready), deadline) || ready != 1) {
      ios = rocksdb::IOStatus::IOError("source rdma not ready (ready=" +
                                       std::to_string(static_cast<unsigned>(ready)) + ")");
      peer.Close();
      send_ack(1);
      log_result();
      return;
    }
  }

  // --- read the whole region: contiguous pieces, kRdmaBulkWindow in flight ---
  pieces = count > 0 ? (region_len + kRdmaBulkPieceBytes - 1) / kRdmaBulkPieceBytes : 0;
  {
    const auto t_read = std::chrono::steady_clock::now();
    uint64_t next = 0;
    size_t inflight = 0;
    bool stop = false;
    uint64_t wr_ids[kRdmaBulkWindow];
    bool failed[kRdmaBulkWindow];
    auto piece_len = [&](uint64_t i) {
      const uint64_t off = i * kRdmaBulkPieceBytes;
      return static_cast<uint32_t>(std::min<uint64_t>(kRdmaBulkPieceBytes, region_len - off));
    };
    while (next < pieces || inflight > 0) {
      if (CacheTransferDeadlineExpired(deadline)) {
        timed_out = true;
        break;
      }
      while (!stop && next < pieces && inflight < static_cast<size_t>(kRdmaBulkWindow)) {
        const uint64_t i = next++;
        const uint64_t off = i * kRdmaBulkPieceBytes;
        if (!peer.PostRead(i, static_cast<char*>(staging) + off, staging_lkey,
                           region_base + off, src_ep.rkey, piece_len(i), &err)) {
          ios = rocksdb::IOStatus::IOError("rdma post read: " + err);
          stop = true;
          break;
        }
        inflight++;
      }
      if (inflight == 0) break;
      const int n = peer.PollCompletions(kRdmaBulkWindow, wr_ids, failed, &err);
      if (n < 0) {
        ios = rocksdb::IOStatus::IOError("rdma poll: " + err);
        break;
      }
      if (n == 0) {
        sched_yield();   // a 64 MiB piece completes every ~6 ms at 10 GB/s
        continue;
      }
      for (int k = 0; k < n; k++) {
        if (inflight > 0) inflight--;
        if (failed[k]) {
          if (read_failed == 0) first_read_err = err;
          read_failed++;
          stop = true;
        } else if (wr_ids[k] < pieces) {
          pieces_done++;
          bytes_read += piece_len(wr_ids[k]);
        }
      }
    }
    read_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_read).count();
  }
  g_wu_blk_rx_bytes.fetch_add(bytes_read, std::memory_order_relaxed);

  // --- filter + admit from staging, only when the WHOLE region landed (a block may straddle two
  // pieces, so a partial region is not admitted piecewise) ---
  if (count > 0 && ios.ok() && !timed_out && read_failed == 0 && pieces_done == pieces) {
    // [warmup insert] filter here, admit through the inserter (copy mode: staging outlives the
    // phased insert, staging_free runs at scope exit).
    for (uint32_t i = 0; i < count; i++) {
      const RdmaCatalogRecord r = RdmaGetCatalogRecord(recs, i);
      if (r.len == 0 || r.len > max_entry_bytes || r.prio > 2 || r.addr == 0) {
        invalid++;
        continue;
      }
      if (r.addr < region_base || r.addr - region_base > region_len ||
          r.len > region_len - (r.addr - region_base)) {
        out_of_region++;   // cataloged but not inside the region that was read: skipped
        continue;
      }
      received++;
      WarmupItem item;
      memcpy(item.key, r.key, 16);
      item.prio = r.prio;
      item.len = r.len;
      item.data = static_cast<const char*>(staging) + (r.addr - region_base);
      inserter.Add(std::move(item));
    }
    inserter.RunPhased();
    AddWarmupStats(&ws, inserter.Sum());
    if (inserter.timed_out()) timed_out = true;
    if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
  }
  peer.Close();   // flushes anything still posted after a timeout, drops the staging MR
  if (timed_out && ios.ok()) ios = rocksdb::IOStatus::TimedOut("rdma bulk deadline");
  if (read_failed > 0 && ios.ok()) {
    ios = rocksdb::IOStatus::IOError("rdma read completions failed: " +
                                     std::to_string(read_failed) + " (first: " +
                                     first_read_err + ")");
  }
  const uint8_t status = (s.ok() && ios.ok()) ? 0 : 1;
  if (!send_ack(status) && ios.ok()) {
    ios = rocksdb::IOStatus::IOError("cache-warmup rdma ack write");
  }
  log_result();
}
#endif  // HAVE_IBVERBS

// ---- [memtable block 2026-09-24] relink memtable slice: pinned slot pool + bookkeeping ----------
// Process-lifetime pool of pinned slots, created in main() on BOTH CNs when the verbs device opens:
// the SOURCE stages the built block in one (the RDMA WRITE's local side), the DESTINATION lands it in
// one and hands that memory to the engine (DB::InstallExternalMemTable points the immutable memtable
// straight at it; no copy). Slot = data (pool_mb MiB) + offsets (pool_mb/4 MiB, 8 B aligned after the
// data), 2 MiB aligned, THP-backed, pre-touched; ONE MR (LOCAL_WRITE|REMOTE_WRITE) over the whole pool
// so one rkey covers data and offsets. A slot stays busy until the engine's release callback (dst: after
// the block's L0 flush and the last reader) or OP 24 / MIG_MEMTABLE_FLUSH_TIMEOUT_S (src). NOT the
// block-cache arena: its slots are cache-owned and recycled by eviction, the block must outlive a flush.
// [T6 2026-09-24] This section sits OUTSIDE the verbs block: under MIG_MEMTABLE_TRANSPORT=tcp the dst
// lands the streamed block in a pool slot when it has one, else in an ad-hoc AllocRdmaRegion buffer
// (release = free), so a CN built without verbs (slots always empty) still serves the tcp handoff.
// Only MemTablePoolCreate (the MR registration) needs verbs.
struct MemTableSlot { char* base = nullptr; bool busy = false; };
struct MemTablePool {
  std::mutex mu;
  std::vector<MemTableSlot> slots;   // empty == pool absent
  size_t slot_bytes = 0, data_bytes = 0;
  uint32_t lkey = 0, rkey = 0;
  double touch_secs = 0, reg_secs = 0;
};
static MemTablePool g_memtable_pool;
static inline uint64_t RoundUp8(uint64_t x) { return (x + 7) & ~7ull; }
static bool MemTableSlotFits(uint64_t data_size, uint64_t offsets_bytes) {
  return data_size <= g_memtable_pool.data_bytes &&
         RoundUp8(data_size) + offsets_bytes <= g_memtable_pool.slot_bytes;
}
static char* MemTablePoolAcquire() {
  std::lock_guard<std::mutex> g(g_memtable_pool.mu);
  for (auto& sl : g_memtable_pool.slots) {
    if (!sl.busy) { sl.busy = true; return sl.base; }
  }
  return nullptr;
}
static void MemTablePoolRelease(char* p) {
  if (p == nullptr) return;
  std::lock_guard<std::mutex> g(g_memtable_pool.mu);
  for (auto& sl : g_memtable_pool.slots) if (sl.base == p) sl.busy = false;
}
// [T6 2026-09-24] dst landing buffer: a pool slot (pool == true) or an ad-hoc AllocRdmaRegion buffer
// (tcp on a node without a pool / without verbs). Also the engine's release callback's body.
static void MemTableLandingRelease(char* p, bool pool) {
  if (p == nullptr) return;
  if (pool) MemTablePoolRelease(p); else free(p);
}
// SOURCE side: blocks shipped and installed at a dst whose flush ack (OP 24) is still outstanding.
// The staging slot is the block's second copy until then (the src's own memtable holds the entries
// anyway; this only bounds slot reuse). A reaper thread (started in main(), both builds) frees
// entries older than MIG_MEMTABLE_FLUSH_TIMEOUT_S with a loud warning. Under tcp the entry has no
// slot (slot == nullptr): it only exists so the OP 24 round trip is answered st=0 and logged.
// [T4 2026-09-24] The src registers the entry BEFORE it sends [done] (so an early OP 24 always finds
// it) and erases it on every later abort path via MemTablePendingErase.
struct MemTablePending {
  char* slot; uint64_t lo, hi, seq;
  std::chrono::steady_clock::time_point t_install;
};
static std::mutex g_memtable_pending_mu;
static std::vector<MemTablePending> g_memtable_pending;
// Erase the matching entry; true = it was still there (the caller owns the slot), false = OP 24 or
// the reaper already took it (and released the slot -- the caller must NOT release it again: the
// slot may already be another export's).
static bool MemTablePendingErase(char* slot, uint64_t lo, uint64_t hi, uint64_t seq,
                                 MemTablePending* out = nullptr) {
  std::lock_guard<std::mutex> g(g_memtable_pending_mu);
  for (auto it = g_memtable_pending.begin(); it != g_memtable_pending.end(); ++it) {
    if (it->lo == lo && it->hi == hi && it->seq == seq && (slot == nullptr || it->slot == slot)) {
      if (out) *out = *it;
      g_memtable_pending.erase(it);
      return true;
    }
  }
  return false;
}
static void MemTablePendingReap() {
  const auto now = std::chrono::steady_clock::now();
  const double limit = MigMemTableFlushTimeoutS();
  std::vector<MemTablePending> late;
  {
    std::lock_guard<std::mutex> g(g_memtable_pending_mu);
    for (auto it = g_memtable_pending.begin(); it != g_memtable_pending.end();) {
      if (std::chrono::duration<double>(now - it->t_install).count() > limit) {
        late.push_back(*it);
        it = g_memtable_pending.erase(it);
      } else {
        ++it;
      }
    }
  }
  for (const auto& e : late) {
    fprintf(stderr, "[memtable-block] src: WARN no flush ack for gsn=%llu [%llu,%llu) after %ds - "
                    "%s (dst flush pending or lost)\n",
            (unsigned long long)e.seq, (unsigned long long)e.lo, (unsigned long long)e.hi,
            MigMemTableFlushTimeoutS(),
            e.slot ? "releasing staging slot" : "dropping the pending entry (tcp: no staging slot)");
    MemTablePoolRelease(e.slot);
  }
}
static void MemTablePendingReaperStart() {   // main(), once, both builds
  std::thread([] {   // src-side reaper; touches only the pending registry, never the DB
    for (;;) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      MemTablePendingReap();
    }
  }).detach();
}
// DESTINATION side: installed blocks whose flush has not been seen yet. The tracer (registered in
// opt.listeners only on a relink-configured server, T2) fills l0/bytes from the FlushJobInfo whose
// seqno range covers the block's width-1 seqno; the release callback takes the record. With
// MIG_MEMTABLE_REQUEST_FLUSH=0 the block is flushed under the active memtable's reason, so the
// tracer keys on "any awaiting block" rather than on FlushReason::kExternalMemTable alone.
struct MemTableAwaiting { uint64_t seq, lo, hi, l0 = 0, bytes = 0; };
static std::mutex g_memtable_await_mu;
static std::vector<MemTableAwaiting> g_memtable_await;
static std::atomic<int> g_memtable_await_n{0};
// [T3 2026-09-24] Process-lifetime set of the block seqnos ({smallest}) this dst admitted (grows by
// one per migration). Claimed at OP 23 admission under the await mutex, dropped again only when that
// handoff fails before the install (so a retry at the same gsn works); a second header at a seqno
// already here is declined with MEMTABLE_BLOCK_DUP_SEQ.
static std::set<uint64_t> g_memtable_seq_seen;
static bool MemTableSeqClaim(uint64_t seq) {   // false = already admitted (dup)
  std::lock_guard<std::mutex> g(g_memtable_await_mu);
  return g_memtable_seq_seen.insert(seq).second;
}
static void MemTableSeqUnclaim(uint64_t seq) {
  std::lock_guard<std::mutex> g(g_memtable_await_mu);
  g_memtable_seq_seen.erase(seq);
}
// [block-seq 2026-09-25] highest block seqno this dst admitted (0 = never a relink block here).
static uint64_t MemTableSeqMaxClaimed() {
  std::lock_guard<std::mutex> g(g_memtable_await_mu);
  return g_memtable_seq_seen.empty() ? 0 : *g_memtable_seq_seen.rbegin();
}
static void MemTableAwaitAdd(uint64_t seq, uint64_t lo, uint64_t hi) {
  std::lock_guard<std::mutex> g(g_memtable_await_mu);
  g_memtable_await.push_back({seq, lo, hi, 0, 0});
  g_memtable_await_n.store((int)g_memtable_await.size(), std::memory_order_relaxed);
}
static void MemTableAwaitTake(uint64_t seq, uint64_t lo, uint64_t hi, uint64_t* l0, uint64_t* bytes) {
  *l0 = 0; *bytes = 0;
  std::lock_guard<std::mutex> g(g_memtable_await_mu);
  for (auto it = g_memtable_await.begin(); it != g_memtable_await.end(); ++it) {
    if (it->seq == seq && it->lo == lo && it->hi == hi) {
      *l0 = it->l0; *bytes = it->bytes;
      g_memtable_await.erase(it);
      break;
    }
  }
  g_memtable_await_n.store((int)g_memtable_await.size(), std::memory_order_relaxed);
}
// One enum compare + one relaxed load per flush on a node with no block in flight. [T2 2026-09-24]
// Registered ONLY when cfg keygroup_aligned_sst != 0 (the relink gate the isolation invariant keys
// on), so G0/G1/G2 baselines keep an empty listener list; without it the OP 24 l0 field and the P5
// bytes are 0.
struct MemTableBlockFlushTracer : public rocksdb::EventListener {
  void OnFlushCompleted(rocksdb::DB*, const rocksdb::FlushJobInfo& fi) override {
    if (fi.flush_reason != rocksdb::FlushReason::kExternalMemTable &&
        g_memtable_await_n.load(std::memory_order_relaxed) == 0) {
      return;
    }
    const auto& tp = fi.table_properties;
    std::lock_guard<std::mutex> g(g_memtable_await_mu);
    for (auto& a : g_memtable_await) {
      // Overwrite, not first-wins: a flush of pre-existing immutable memtables that was already in
      // progress at install time can cover the block's seqno too (the dst's latest write may sit in
      // an imm memtable), and the release callback only fires after the block's OWN flush -- so the
      // last covering flush seen before the release is the block's L0.
      if (a.seq >= fi.smallest_seqno && a.seq <= fi.largest_seqno) {
        a.l0 = fi.file_number;
        a.bytes = tp.data_size + tp.index_size + tp.filter_size;
      }
    }
  }
};
// CRC32C (Castagnoli), table-driven software version (the selftest's); only under MIG_MEMTABLE_VERIFY=1.
static uint32_t MemTableCrc32c(const char* p, size_t n) {
  static const std::vector<uint32_t> table = [] {
    std::vector<uint32_t> t(256);
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? (0x82F63B78U ^ (c >> 1)) : (c >> 1);
      t[i] = c;
    }
    return t;
  }();
  uint32_t c = 0xFFFFFFFFU;
  const uint8_t* u = reinterpret_cast<const uint8_t*>(p);
  for (size_t i = 0; i < n; ++i) c = table[(c ^ u[i]) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFU;
}
// Peer address of a connected socket (getpeername twin of LocalIpOfSocket): the dst learns the src
// host for OP 24 from the export conn itself (the src listens on INADDR_ANY, port = src_port).
static std::string PeerIpOfSocket(int fd) {
  sockaddr_in a{};
  socklen_t len = sizeof(a);
  if (getpeername(fd, reinterpret_cast<sockaddr*>(&a), &len) != 0 || a.sin_family != AF_INET) {
    return "";
  }
  char buf[INET_ADDRSTRLEN] = {0};
  if (inet_ntop(AF_INET, &a.sin_addr, buf, sizeof(buf)) == nullptr) return "";
  return buf;
}
// [T5/T6 2026-09-24] Bytes one entry adds to the block (engine memtable entry encoding, see
// rocksdb/external_memtable.h): varint32(klen+8) | key | fixed64 | varint32(vlen) | value.
static inline uint64_t MemTableEntryBytes(size_t klen, size_t vlen) {
  auto varint_len = [](uint64_t v) { uint64_t n = 1; while (v >= 128) { v >>= 7; n++; } return n; };
  return varint_len(klen + 8) + klen + 8 + varint_len(vlen) + vlen;
}
#ifdef HAVE_IBVERBS
// Slot geometry (data + data/4 for the offsets, 2 MiB rounded); main() uses it for the memlock budget.
static size_t MemTableSlotBytes(size_t data_mb) {
  const size_t data_bytes = data_mb << 20;
  return (data_bytes + data_bytes / 4 + kRdmaRegionAlign - 1) / kRdmaRegionAlign * kRdmaRegionAlign;
}
// main(): allocate + pre-touch + register the pool once, outside every timed export. false + err =
// pool absent (main logs it loudly; under transport rdma every relink export then aborts at the slice
// and a relink-configured server refuses to start, T1).
static bool MemTablePoolCreate(int slots, size_t data_mb, std::string* err) {
  const size_t data_bytes = data_mb << 20;
  const size_t slot_bytes = MemTableSlotBytes(data_mb);
  const size_t len = slot_bytes * static_cast<size_t>(slots);
  const auto t0 = std::chrono::steady_clock::now();
  void* p = AllocRdmaRegion(len);
  if (p == nullptr) { *err = "allocation of " + std::to_string(len >> 20) + " MiB failed"; return false; }
  memset(p, 0, len);   // fault + zero now, never under the NIC inside an export
  const auto t1 = std::chrono::steady_clock::now();
  uint32_t lk = 0, rk = 0;
  if (!g_rdma_dev->RegisterExtraRegion(p, len, /*remote_write=*/true, &lk, &rk, err)) {
    free(p);
    return false;
  }
  g_memtable_pool.slot_bytes = slot_bytes;
  g_memtable_pool.data_bytes = data_bytes;
  g_memtable_pool.lkey = lk;
  g_memtable_pool.rkey = rk;
  g_memtable_pool.touch_secs = std::chrono::duration<double>(t1 - t0).count();
  g_memtable_pool.reg_secs =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
  g_memtable_pool.slots.resize(static_cast<size_t>(slots));
  for (int i = 0; i < slots; i++) {
    g_memtable_pool.slots[i].base = static_cast<char*>(p) + slot_bytes * static_cast<size_t>(i);
  }
  return true;
}
#endif  // HAVE_IBVERBS

struct BlockCacheWarmupJob {
  std::string host;
  int port = 0;
  std::vector<std::string> block_prefixes;
  // [sst access stats 2026-10-04] the source's per-SST counters of the relinked files, taken before
  // the src drop (SelStatsSnapshot); shipped by the rdma_push source under MIG_CACHE_SELECT=file,
  // empty (taken == false) otherwise and unused by the other transports.
  SelStatsSnapshot sel_snap;
};

// One worker thread + bounded try-only queue. The bounded try-only queue is
// intentional: cache warmup is optional, and applying backpressure to the
// migration/control path would violate its design. There is one of these PER
// DESTINATION (see PerDestinationDispatchers below): a destination accepts one
// block stream at a time anyway (try-lock, BUSY otherwise), so serializing
// streams to the same destination is exactly right, while streams to different
// destinations must not queue behind each other. Measured 2026-09-22 with a
// single global worker and three sequential relinks (s0 -> s1, s2, s3): the s2
// and s3 streams started 20 s and 30 s after their own cutovers, behind the s1
// stream, and arrived 91% / 97% duplicate -- zero effect.
// [OMG design] Async Cache Transfer Engine (docs/DESIGN.md §5): the block-cache transfer runs here, off the migration path.
class BlockCacheWarmupDispatcher {
 public:
  explicit BlockCacheWarmupDispatcher(size_t max_pending)
      : max_pending_(max_pending),
        worker_(&BlockCacheWarmupDispatcher::Run, this) {}
  ~BlockCacheWarmupDispatcher() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
      jobs_.clear();
    }
    cv_.notify_one();
    if (worker_.joinable()) worker_.join();
  }

  bool TrySubmit(BlockCacheWarmupJob&& job) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_ || jobs_.size() >= max_pending_) return false;
      jobs_.push_back(std::move(job));
    }
    cv_.notify_one();
    return true;
  }

 private:
  void Run() {
    while (true) {
      BlockCacheWarmupJob job;
      {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [&] { return stop_ || !jobs_.empty(); });
        if (stop_ && jobs_.empty()) return;
        job = std::move(jobs_.front());
        jobs_.pop_front();
      }
      try {
        if (MigCacheTransportRdmaAny()) {
#ifdef HAVE_IBVERBS
          // [rdma push] the third transport routes to its own source worker; the pull worker
          // carries the bulk mode itself (flag + region, see RelinkCacheHandoffRdma).
          if (MigCacheTransportRdmaPush()) {
            RelinkCacheHandoffRdmaPush(std::move(job.host), job.port,
                                       std::move(job.block_prefixes), std::move(job.sel_snap));
          } else {
            RelinkCacheHandoffRdma(std::move(job.host), job.port,
                                   std::move(job.block_prefixes));
          }
#else
          // Unreachable: MIG_CACHE_TRANSPORT=rdma|rdma_push is fatal at startup without HAVE_IBVERBS.
          fprintf(stderr, "[warmup] src: MIG_CACHE_TRANSPORT=%s but not built "
                          "with HAVE_IBVERBS; cache handoff skipped\n", MigCacheTransportName());
#endif
        } else {
#ifdef MIGAGENT_LIB
          // [migagent select 2026-10-25] select=file|block in the library: the tcp select stream
          if (g_migagent_lib && MigCacheSelectOn())
            RelinkCacheHandoffTcpSelect(std::move(job.host), job.port, std::move(job.block_prefixes),
                                        std::move(job.sel_snap));
          else
#endif
          RelinkCacheHandoff(std::move(job.host), job.port,
                             std::move(job.block_prefixes));
        }
      } catch (const std::exception& e) {
        fprintf(stderr, "[warmup] src: background worker exception: %s\n",
                e.what());
      } catch (...) {
        fprintf(stderr, "[warmup] src: background worker unknown exception\n");
      }
    }
  }

  const size_t max_pending_;
  std::mutex mu_;
  std::condition_variable cv_;
  std::deque<BlockCacheWarmupJob> jobs_;
  bool stop_ = false;
  std::thread worker_;
};

// [per-destination warmup workers 2026-09-22] Routes each job to the dispatcher
// of its destination (host:port), creating one on first use. Streams to
// different destinations run concurrently on their own worker + TCP connection;
// streams to the same destination keep the bounded queue semantics. No new
// knob: the concurrency is the number of distinct destinations, which the
// migration plan already fixes.
template <class Dispatcher, class Job>
class PerDestinationDispatchers {
 public:
  explicit PerDestinationDispatchers(
      std::function<std::unique_ptr<Dispatcher>()> make)
      : make_(std::move(make)) {}
  bool TrySubmit(Job&& job) {
    Dispatcher* d = nullptr;
    {
      std::lock_guard<std::mutex> lock(mu_);
      std::unique_ptr<Dispatcher>& slot =
          by_dst_[job.host + ":" + std::to_string(job.port)];
      if (!slot) slot = make_();
      d = slot.get();
    }
    return d->TrySubmit(std::move(job));
  }

 private:
  std::function<std::unique_ptr<Dispatcher>()> make_;
  std::mutex mu_;
  std::map<std::string, std::unique_ptr<Dispatcher>> by_dst_;
};

static std::unique_ptr<
    PerDestinationDispatchers<BlockCacheWarmupDispatcher, BlockCacheWarmupJob>>
    g_block_cache_warmup_dispatcher;

// [sst access stats 2026-10-04] The source's foreground lookups on one table-stream entry's file, from
// the SelStatsSnapshot taken before the src drop (zeros = no open reader then). select=file only.
struct SelTableStat {
  uint64_t hits = 0, misses = 0, age_micros = 0;
};
// [sst access stats 2026-10-04] MIG_CACHE_SELECT=file: the stream speaks table version 4 and every entry
// carries the source's {fg hits, fg misses, age} of its file (sel_stats, parallel to entries), from
// which the destination ranks reader slots by lookup rate (wire.h; DBImpl::InstallExternalTableCacheEntries
// rate mode). select=off: version 2, the stream is byte-identical.
static void RelinkTableCacheHandoff(
    std::string dhost, int dport,
    std::vector<rocksdb::TableCacheWarmupSnapshotEntry> entries,
    rocksdb::TableCacheWarmupTransferStats stats,
    uint64_t snapshot_skipped_total_limit,
    std::vector<SelTableStat> sel_stats, bool sel_valid) {
  if (entries.empty()) return;
  const auto t0 = std::chrono::steady_clock::now();
  const CacheTransferDeadline deadline = NewCacheTransferDeadline();
  int fd = ConnectToShardForCacheWarmup(dhost, dport, deadline);
  if (fd < 0) {
    fprintf(stderr, "[warmup:table] src: connect to dst failed\n");
    return;
  }
  ScopedFd scoped_fd(fd);

  uint8_t op = OP_MIG_TABLE_CACHE_WARMUP;
  uint32_t magic = kTableCacheWarmupWireMagic;
  const bool select_file = MigCacheSelectOn();   // file OR block: both speak the rated table stream
  uint16_t version = select_file ? kTableCacheWarmupWireVersionSelect : kTableCacheWarmupWireVersion;
  // version 4 only: bit 0 = the per-entry source counters are valid (the pre-drop snapshot was taken);
  // without it the destination keeps its level policy for this stream.
  uint16_t flags = select_file && sel_valid ? kTableCacheWarmupFlagCountersValid : 0;
  uint64_t max_entry_bytes = MigCacheMaxEntryBytes();
  uint64_t max_total_bytes = MigTableCacheMaxTotalBytes();
  struct iovec preamble[6] = {
      {&op, sizeof(op)},
      {&magic, sizeof(magic)},
      {&version, sizeof(version)},
      {&flags, sizeof(flags)},
      {&max_entry_bytes, sizeof(max_entry_bytes)},
      {&max_total_bytes, sizeof(max_total_bytes)},
  };
  uint8_t ack = CACHE_WARMUP_ACK_BAD_HEADER;
  if (!CacheWritevN(fd, preamble, 6, deadline) ||
      !CacheReadN(fd, &ack, sizeof(ack), deadline) ||
      ack != CACHE_WARMUP_ACK_OK) {
    fprintf(stderr,
            "[warmup:table] src: destination rejected/failed versioned "
            "handshake (ack=%u, timeout=%ds)\n",
            static_cast<unsigned>(ack), MigCacheIoTimeoutSeconds());
    return;
  }

  uint64_t entries_sent = 0;
  uint64_t payload_bytes_sent = 0;
  uint64_t skipped_total_limit = snapshot_skipped_total_limit;
  size_t accounted_bytes_sent = 0;
  auto send_entry = [&](const rocksdb::TableCacheWarmupSnapshotEntry& entry, size_t index) {
    if (entry.external_file.empty() ||
        entry.external_file.size() > kTableWarmupMaxPathBytes ||
        (!entry.unique_id.empty() && entry.unique_id.size() != 16) ||
        entry.ranges.empty() ||
        entry.ranges.size() > kTableWarmupMaxRangesPerEntry) {
      ++skipped_total_limit;
      return rocksdb::Status::OK();
    }
    if (entries_sent >= kTableWarmupMaxEntries) {
      ++skipped_total_limit;
      return rocksdb::Status::OK();
    }
    const size_t entry_overhead =
        sizeof(rocksdb::ExternalTableCacheEntry) +
        entry.external_file.size() + entry.unique_id.size() +
        entry.ranges.size() * sizeof(rocksdb::ExternalTableCacheRange);
    if (accounted_bytes_sent > max_total_bytes ||
        entry_overhead > max_total_bytes - accounted_bytes_sent) {
      ++skipped_total_limit;
      return rocksdb::Status::OK();
    }
    size_t entry_bytes = 0;
    for (const auto& range : entry.ranges) {
      if (range.data == nullptr || range.data->empty() ||
          range.data->size() > std::numeric_limits<uint32_t>::max() ||
          range.offset > entry.file_size ||
          range.data->size() > entry.file_size - range.offset ||
          entry_bytes > max_entry_bytes ||
          range.data->size() > max_entry_bytes - entry_bytes) {
        return rocksdb::Status::InvalidArgument(
            "invalid/oversize table-cache warmup metadata range");
      }
      entry_bytes += range.data->size();
    }
    if (payload_bytes_sent > max_total_bytes ||
        entry_bytes > max_total_bytes - payload_bytes_sent ||
        entry_bytes > max_total_bytes - accounted_bytes_sent -
                          entry_overhead) {
      ++skipped_total_limit;
      return rocksdb::Status::OK();
    }

    uint8_t kind = 1;
    uint32_t path_len = static_cast<uint32_t>(entry.external_file.size());
    uint64_t file_size = entry.file_size;
    uint8_t unique_id_len = static_cast<uint8_t>(entry.unique_id.size());
    uint32_t range_count = static_cast<uint32_t>(entry.ranges.size());
    struct iovec header[7] = {
        {&kind, sizeof(kind)},
        {&path_len, sizeof(path_len)},
        {&file_size, sizeof(file_size)},
        {&unique_id_len, sizeof(unique_id_len)},
        {&range_count, sizeof(range_count)},
        {const_cast<char*>(entry.external_file.data()),
         entry.external_file.size()},
        {const_cast<char*>(entry.unique_id.data()), entry.unique_id.size()},
    };
    if (!select_file) {
      if (!CacheWritevN(fd, header, 7, deadline)) {
        return rocksdb::Status::IOError(
            "table-cache warmup entry header socket write");
      }
    } else {
      // version 4: [kind][path_len][file_size][uid_len][range_count][hits][misses][age][path][uid]
      SelTableStat st = index < sel_stats.size() ? sel_stats[index] : SelTableStat{};
      struct iovec header3[10] = {
          header[0], header[1], header[2], header[3], header[4],
          {&st.hits, sizeof(st.hits)},
          {&st.misses, sizeof(st.misses)},
          {&st.age_micros, sizeof(st.age_micros)},
          header[5], header[6],
      };
      if (!CacheWritevN(fd, header3, 10, deadline)) {
        return rocksdb::Status::IOError(
            "table-cache warmup entry header socket write");
      }
    }
    for (const auto& range : entry.ranges) {
      uint64_t range_offset = range.offset;
      uint32_t range_len = static_cast<uint32_t>(range.data->size());
      struct iovec range_iov[3] = {
          {&range_offset, sizeof(range_offset)},
          {&range_len, sizeof(range_len)},
          {const_cast<char*>(range.data->data()), range.data->size()},
      };
      if (!CacheWritevN(fd, range_iov, 3, deadline)) {
        return rocksdb::Status::IOError(
            "table-cache warmup range socket write");
      }
    }
    ++entries_sent;
    payload_bytes_sent += entry_bytes;
    g_wu_tbl_tx_bytes.fetch_add(entry_bytes, std::memory_order_relaxed);
    accounted_bytes_sent += entry_overhead + entry_bytes;
    return rocksdb::Status::OK();
  };

  rocksdb::Status s;
  for (size_t i = 0; i < entries.size(); ++i) {
    s = send_entry(entries[i], i);
    if (!s.ok()) break;
  }
  if (s.ok()) {
    uint8_t footer_kind = 0;
    struct iovec footer[4] = {
        {&footer_kind, sizeof(footer_kind)},
        {&entries_sent, sizeof(entries_sent)},
        {&payload_bytes_sent, sizeof(payload_bytes_sent)},
        {&skipped_total_limit, sizeof(skipped_total_limit)},
    };
    if (!CacheWritevN(fd, footer, 4, deadline)) {
      s = rocksdb::Status::IOError(
          "table-cache warmup footer socket write");
    }
  }
  const double secs = std::chrono::duration<double>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
  fprintf(stderr,
          "[warmup:table] src: requested=%llu resident=%llu copied=%llu "
          "sent=%llu payload=%.1fMB skipped(busy=%llu unavailable=%llu "
          "oversize=%llu total_limit=%llu) in %.2fs (%s)\n",
          (unsigned long long)stats.requested,
          (unsigned long long)stats.resident,
          (unsigned long long)stats.copied,
          (unsigned long long)entries_sent,
          payload_bytes_sent / 1048576.0,
          (unsigned long long)stats.skipped_busy,
          (unsigned long long)stats.skipped_unavailable,
          (unsigned long long)stats.skipped_too_large,
          (unsigned long long)skipped_total_limit, secs,
          s.ToString().c_str());
}

struct TableCacheWarmupJob {
  std::string host;
  int port = 0;
  std::vector<rocksdb::TableCacheWarmupSnapshotEntry> entries;
  rocksdb::TableCacheWarmupTransferStats stats;
  uint64_t skipped_total_limit = 0;
  size_t accounted_bytes = 0;
  // [sst access stats 2026-10-04] parallel to `entries` under MIG_CACHE_SELECT=file, empty otherwise;
  // sel_valid = the pre-drop snapshot was taken (else every entry is unknown, not cold)
  std::vector<SelTableStat> sel_stats;
  bool sel_valid = false;
};

// [OMG design] Async Cache Transfer Engine (docs/DESIGN.md §5): the SST-metadata (table-cache) transfer.
class TableCacheWarmupDispatcher {
 public:
  TableCacheWarmupDispatcher(size_t max_pending, size_t max_pending_bytes)
      : max_pending_(max_pending),
        max_pending_bytes_(max_pending_bytes),
        worker_(&TableCacheWarmupDispatcher::Run, this) {}
  ~TableCacheWarmupDispatcher() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
      jobs_.clear();
      pending_bytes_ = 0;
    }
    cv_.notify_one();
    if (worker_.joinable()) worker_.join();
  }

  bool TrySubmit(TableCacheWarmupJob&& job) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_ || jobs_.size() >= max_pending_ ||
          job.accounted_bytes > max_pending_bytes_ ||
          pending_bytes_ > max_pending_bytes_ - job.accounted_bytes) {
        return false;
      }
      pending_bytes_ += job.accounted_bytes;
      jobs_.push_back(std::move(job));
    }
    cv_.notify_one();
    return true;
  }

 private:
  void Run() {
    while (true) {
      TableCacheWarmupJob job;
      {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [&] { return stop_ || !jobs_.empty(); });
        if (stop_ && jobs_.empty()) return;
        job = std::move(jobs_.front());
        assert(pending_bytes_ >= job.accounted_bytes);
        pending_bytes_ -= job.accounted_bytes;
        jobs_.pop_front();
      }
      try {
        RelinkTableCacheHandoff(std::move(job.host), job.port,
                                std::move(job.entries), job.stats,
                                job.skipped_total_limit, std::move(job.sel_stats),
                                job.sel_valid);
      } catch (const std::exception& e) {
        fprintf(stderr,
                "[warmup:table] src: background worker exception: %s\n",
                e.what());
      } catch (...) {
        fprintf(stderr,
                "[warmup:table] src: background worker unknown exception\n");
      }
    }
  }

  const size_t max_pending_;
  const size_t max_pending_bytes_;
  std::mutex mu_;
  std::condition_variable cv_;
  std::deque<TableCacheWarmupJob> jobs_;
  size_t pending_bytes_ = 0;
  bool stop_ = false;
  std::thread worker_;
};

static std::unique_ptr<
    PerDestinationDispatchers<TableCacheWarmupDispatcher, TableCacheWarmupJob>>
    g_table_cache_warmup_dispatcher;

// ===== [copy rdma 2026-09-24] RDMA data plane for the copy-based baselines ======================
// MIG_COPY_TRANSPORT=rdma: the src stages each SST piece / KV batch in pinned memory and one-sided
// RDMA-WRITEs it into a pinned landing ring the dst registered once at startup; the export TCP conn
// stays the control plane (OP 25 session, per-piece/batch frames, 1 B credits; wire.h). The four TCP
// functions below (ExportIter, ShipSstDirect, ExportSstMerged, ExportSstAllOnce) take a trailing
// CopyRdmaSession* -- nullptr (= tcp, the default) runs today's statements unchanged -- and route to
// the bodies here. No tcp fallback: every failure is '[copy-rdma] src: ABORT ...' + export false.
struct CopyRdmaSession;   // both builds: the tcp functions only carry the pointer
// [copy rdma fix F3 2026-09-24] Deadline-aware control-plane I/O for a copy-rdma session (both builds:
// the dst OP 25 handshake exists on a no-verbs build too). The cache-handoff pattern (CacheReadN /
// CacheWriteN + CacheTransferDeadline) adapted to the export conn: that socket carries no
// SO_RCVTIMEO/SO_SNDTIMEO (the tcp OP 7/16 stream on the same fd must stay unbounded and
// byte-identical), so the bound is a poll() before every read/write instead of a socket option.
// One deadline per message = an inactivity bound of MIG_COPY_RDMA_IO_TIMEOUT_S on the OP 25
// handshake, the OP 26/27 headers, every piece/batch frame, every credit and every final [st].
// NOT applied to the op-byte read between messages (the src legitimately extracts for minutes
// there, e.g. G7's merge). On timeout *why says 'timeout' (every ABORT line built from it does
// too) and the caller tears down its socket + QP.
static CacheTransferDeadline NewCopyRdmaDeadline() {
  return std::chrono::steady_clock::now() + std::chrono::seconds(MigCopyRdmaIoTimeoutS());
}
static bool CopyRdmaIoWait(int fd, short events, const CacheTransferDeadline& deadline,
                           const char* what, std::string* why) {
  for (;;) {
    const int ms = CacheTransferRemainingMillis(deadline, 1000);
    if (ms <= 0) {
      *why = std::string(what) + " timeout (" + std::to_string(MigCopyRdmaIoTimeoutS()) +
             " s without progress, MIG_COPY_RDMA_IO_TIMEOUT_S)";
      errno = ETIMEDOUT;
      return false;
    }
    pollfd p{};
    p.fd = fd; p.events = events;
    const int r = ::poll(&p, 1, ms);
    if (r < 0 && errno == EINTR) continue;
    if (r < 0) { *why = std::string(what) + " poll: " + strerror(errno); return false; }
    if (r > 0) return true;
  }
}
static bool CopyRdmaReadN(int fd, void* buf, size_t n, const char* what, std::string* why) {
  const CacheTransferDeadline deadline = NewCopyRdmaDeadline();
  char* p = static_cast<char*>(buf);
  size_t got = 0;
  while (got < n) {
    if (!CopyRdmaIoWait(fd, POLLIN, deadline, what, why)) return false;
    const ssize_t r = ::read(fd, p + got, n - got);
    if (r < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (r < 0) { *why = std::string(what) + " read: " + strerror(errno); return false; }
    if (r == 0) { *why = std::string(what) + ": peer closed the conn"; return false; }
    got += static_cast<size_t>(r);
  }
  return true;
}
static bool CopyRdmaWriteN(int fd, const void* buf, size_t n, const char* what, std::string* why) {
  const CacheTransferDeadline deadline = NewCopyRdmaDeadline();
  const char* p = static_cast<const char*>(buf);
  size_t put = 0;
  while (put < n) {
    if (!CopyRdmaIoWait(fd, POLLOUT, deadline, what, why)) return false;
    const ssize_t r = ::write(fd, p + put, n - put);
    if (r < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (r < 0) { *why = std::string(what) + " write: " + strerror(errno); return false; }
    if (r == 0) { *why = std::string(what) + " write: 0 bytes (peer closed?)"; return false; }
    put += static_cast<size_t>(r);
  }
  return true;
}
#ifdef HAVE_IBVERBS
// One pinned region per CN (every CN is a source or a destination), created in main() under rdma,
// registered once with REMOTE_WRITE (RegisterExtraRegion, the memtable pool's template):
//   [sst ring: sst_slots x 64 MiB][kv ring: kv_slots x kv_slot_bytes]
//   [src SST staging: inflight x 64 MiB][src KV staging: 1 x kv_slot_bytes]
// The dst grants the two rings (never the staging part); the src WRITEs out of its own staging.
// busy = one inbound session per process at a time (a second OP 25 gets BUSY -> the src ABORTs).
// src_busy [fix F1 2026-09-24] = one OUTBOUND session per process at a time: the staging part is
// one set of buffers while HandleConn is thread-per-connection, so a second concurrent export would
// restage pieces the NIC is still reading (CopyRdmaSrcLease below).
struct CopyRdmaRing {
  void* base = nullptr;
  size_t len = 0;
  uint32_t lkey = 0, rkey = 0;
  char* sst_base = nullptr; uint16_t sst_slots = 0; uint32_t sst_slot_bytes = 0;
  char* kv_base = nullptr;  uint16_t kv_slots = 0;  uint32_t kv_slot_bytes = 0;
  char* stage_base = nullptr; int stage_slots = 0;   // src SST staging = WRITEs in flight
  char* kv_stage = nullptr;                          // src KV staging (one kv_slot_bytes slot)
  std::atomic<bool> busy{false};       // dst: the ring is granted to one conn
  std::atomic<bool> src_busy{false};   // src: the staging is leased to one export conn
  double touch_secs = 0, reg_secs = 0;
};
static CopyRdmaRing g_copy_ring;
static size_t CopyRdmaRingBytes(int sst_slots, int inflight, int kv_slots, size_t kv_slot_bytes) {
  const size_t raw = static_cast<size_t>(kCopyRdmaPieceBytes) * static_cast<size_t>(sst_slots + inflight) +
                     kv_slot_bytes * static_cast<size_t>(kv_slots + 1);
  return (raw + kRdmaRegionAlign - 1) / kRdmaRegionAlign * kRdmaRegionAlign;
}
// main(): allocate + pre-touch + register the ring once, outside every timed export.
static bool CopyRdmaRingCreate(int sst_slots, int inflight, int kv_slots, size_t kv_slot_bytes,
                               std::string* err) {
  const size_t len = CopyRdmaRingBytes(sst_slots, inflight, kv_slots, kv_slot_bytes);
  const auto t0 = std::chrono::steady_clock::now();
  void* p = AllocRdmaRegion(len);
  if (p == nullptr) { *err = "allocation of " + std::to_string(len >> 20) + " MiB failed"; return false; }
  memset(p, 0, len);   // fault + zero now, never under the NIC inside an export
  const auto t1 = std::chrono::steady_clock::now();
  uint32_t lk = 0, rk = 0;
  if (!g_rdma_dev->RegisterExtraRegion(p, len, /*remote_write=*/true, &lk, &rk, err)) {
    free(p);
    return false;
  }
  char* c = static_cast<char*>(p);
  g_copy_ring.base = p; g_copy_ring.len = len; g_copy_ring.lkey = lk; g_copy_ring.rkey = rk;
  g_copy_ring.sst_base = c;
  g_copy_ring.sst_slots = static_cast<uint16_t>(sst_slots);
  g_copy_ring.sst_slot_bytes = kCopyRdmaPieceBytes;
  c += static_cast<size_t>(kCopyRdmaPieceBytes) * static_cast<size_t>(sst_slots);
  g_copy_ring.kv_base = c;
  g_copy_ring.kv_slots = static_cast<uint16_t>(kv_slots);
  g_copy_ring.kv_slot_bytes = static_cast<uint32_t>(kv_slot_bytes);
  c += kv_slot_bytes * static_cast<size_t>(kv_slots);
  g_copy_ring.stage_base = c;
  g_copy_ring.stage_slots = inflight;
  c += static_cast<size_t>(kCopyRdmaPieceBytes) * static_cast<size_t>(inflight);
  g_copy_ring.kv_stage = c;
  g_copy_ring.touch_secs = std::chrono::duration<double>(t1 - t0).count();
  g_copy_ring.reg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
  return true;
}
// [copy rdma fix F1 2026-09-24] Source-side staging lease. Taken (CAS) in OP_MIG_EXPORT BEFORE
// CopyRdmaSessionOpen and released only after the session -- i.e. the QP -- is destroyed, on every
// success/failure path (explicit Release() after crs.reset(), RAII dtor as the safety net; the lease
// is declared before crs so C++ destroys it after crs). A second concurrent export gets
// '[copy-rdma] src: ABORT source staging busy' and its export fails (no queueing, no tcp fallback).
struct CopyRdmaSrcLease {
  bool held = false;
  bool Acquire() {
    bool expect = false;
    held = g_copy_ring.src_busy.compare_exchange_strong(expect, true);
    return held;
  }
  void Release() { if (held) { g_copy_ring.src_busy.store(false); held = false; } }
  ~CopyRdmaSrcLease() { Release(); }
};
// Source side of one export conn: the QP to the dst, the dst's ring grant, the credit state and the
// counters for the summary lines. Credits are implicit: *_pst_pending = pieces/batches the dst still
// owes a credit for; the ring is full when that reaches the slot count, and the src then blocks on
// a (bounded, fix F3) credit read -- only ever after every un-credited piece's frame is on the wire
// (deadlock-free).
struct CopyRdmaSession {
  std::unique_ptr<rdma::RdmaPeer> peer;
  bool verify = false;
  uint32_t rkey = 0;
  uint64_t sst_base = 0, kv_base = 0;
  uint16_t sst_slots = 0, kv_slots = 0;
  uint32_t sst_slot_bytes = 0, kv_slot_bytes = 0;
  uint16_t sst_next_slot = 0, kv_next_slot = 0;
  uint32_t sst_pst_pending = 0, kv_pst_pending = 0;
  uint64_t pieces = 0, batches = 0, bytes = 0, wire_us = 0, stage_us = 0, credit_us = 0, credit_waits = 0;
  ~CopyRdmaSession() { if (peer) peer->Close(); }   // QP down before the socket / staging go away
};
static void CopyRdmaAbort(const char* what, const std::string& why) {
  fprintf(stderr, "[copy-rdma] src: ABORT %s%s%s\n", what, why.empty() ? "" : ": ", why.c_str());
}
// One-row transport marker (items = 1 = rdma; the row is absent under tcp), bytes = the ring size.
static void CopyRdmaMarkTransport(const char* mech) {
  const uint64_t _pc = PhaseNowUs();
  PhaseAdd(mech, "src", "P0_copy_transport", 0, _pc, g_copy_ring.len, 1);
}
// OP 25 on the export conn: our endpoint -> the dst's grant (its QP already RTS) -> Connect.
// [fix F3] request write / reply read are bounded (MIG_COPY_RDMA_IO_TIMEOUT_S).
static std::unique_ptr<CopyRdmaSession> CopyRdmaSessionOpen(int dfd, uint16_t flags, std::string* why) {
  if (g_copy_ring.base == nullptr) { *why = "no copy ring on this (source) node"; return nullptr; }
  std::unique_ptr<CopyRdmaSession> s(new CopyRdmaSession());
  s->verify = (flags & kCopyRdmaFlagVerify) != 0;
  s->peer = NewRdmaPeer();
  std::string err;
  const std::string local_ip = LocalIpOfSocket(dfd);
  const int window = std::max(1, g_copy_ring.stage_slots);
  if (!s->peer->Open(local_ip, &err) ||
      !s->peer->CreateQp(window, &err, /*remote_write=*/false, /*max_send_sge=*/1)) {
    *why = "rdma setup (local_ip=" + local_ip + "): " + err;
    return nullptr;
  }
  {
    char req[1 + kCopyRdmaOpenReqBytes];
    const uint8_t op = OP_MIG_COPY_RDMA_OPEN;
    const uint16_t version = kCopyRdmaWireVersion;
    const rdma::RdmaEndpoint local = s->peer->Local();
    size_t o = 0;
    memcpy(req + o, &op, 1); o += 1;
    memcpy(req + o, &version, 2); o += 2;
    memcpy(req + o, &flags, 2); o += 2;
    memcpy(req + o, &local, sizeof(local)); o += sizeof(local);
    if (o != sizeof(req)) { *why = "OP 25 request: internal size mismatch"; return nullptr; }
    if (!CopyRdmaWriteN(dfd, req, o, "OP 25 request", why)) return nullptr;
  }
  char rep[kCopyRdmaOpenReplyBytes];
  if (!CopyRdmaReadN(dfd, rep, sizeof(rep), "OP 25 reply (dst closed? old binary?)", why)) return nullptr;
  uint8_t status = 0;
  rdma::RdmaEndpoint dst_ep{};
  {
    size_t o = 0;
    memcpy(&status, rep + o, 1); o += 1;
    memcpy(&dst_ep, rep + o, sizeof(dst_ep)); o += sizeof(dst_ep);
    memcpy(&s->rkey, rep + o, 4); o += 4;
    memcpy(&s->sst_slots, rep + o, 2); o += 2;
    memcpy(&s->sst_slot_bytes, rep + o, 4); o += 4;
    memcpy(&s->sst_base, rep + o, 8); o += 8;
    memcpy(&s->kv_slots, rep + o, 2); o += 2;
    memcpy(&s->kv_slot_bytes, rep + o, 4); o += 4;
    memcpy(&s->kv_base, rep + o, 8); o += 8;
  }
  if (status != COPY_RDMA_OK) {
    *why = "dst declined status=" + std::to_string(status) + " (" + CopyRdmaStatusName(status) + ")";
    return nullptr;
  }
  if (RdmaEndpointIsNull(dst_ep) || s->rkey == 0) { *why = "dst grant carries no QP/rkey"; return nullptr; }
  if ((flags & kCopyRdmaFlagSst) &&
      (s->sst_slots == 0 || s->sst_base == 0 || s->sst_slot_bytes != kCopyRdmaPieceBytes)) {
    *why = "dst grant: bad SST ring geometry"; return nullptr;
  }
  if ((flags & kCopyRdmaFlagKv) && (s->kv_slots == 0 || s->kv_base == 0 || s->kv_slot_bytes == 0)) {
    *why = "dst grant: bad KV ring geometry"; return nullptr;
  }
  if (!s->peer->Connect(dst_ep, &err)) { *why = "rdma connect: " + err; return nullptr; }
  return s;
}
// Frame for a landed piece/batch: [slot u16][len u32] (+[crc32c u32] under Verify). [fix F1] crc is
// the value computed from the staging copy BEFORE PostWrite and stored with the piece -- never
// recomputed here: by frame time the staging slot may already hold a later piece. [fix F3] bounded.
static bool CopyRdmaSendFrame(const CopyRdmaSession* rs, int dfd, uint16_t slot, uint32_t len,
                              uint32_t crc, std::string* why) {
  char fr[kCopyRdmaFrameVerifyBytes];
  memcpy(fr, &slot, 2); memcpy(fr + 2, &len, 4);
  size_t n = kCopyRdmaFrameBytes;
  if (rs->verify) {
    memcpy(fr + 6, &crc, 4);
    n = kCopyRdmaFrameVerifyBytes;
  }
  return CopyRdmaWriteN(dfd, fr, n, "frame write", why);
}
// One credit off the socket (a slot came free). pst != 0 = the dst failed on that piece/batch.
// [fix F3] bounded: a dst stuck in HDFS Append / Put for MIG_COPY_RDMA_IO_TIMEOUT_S = ABORT here.
static bool CopyRdmaTakeCredit(int dfd, uint32_t* pending, std::string* why) {
  uint8_t pst = 1;
  if (!CopyRdmaReadN(dfd, &pst, 1, "credit read", why)) return false;
  if (*pending > 0) (*pending)--;
  if (pst != 0) { *why = "dst reported pst=" + std::to_string(pst) + " (its append/put failed)"; return false; }
  return true;
}
// A posted WRITE without a completion for this long = QP/link gone. [fix F3] the same knob bounds
// the control plane, so one number bounds every wait of a session (default 120 s, unchanged).
static double CopyRdmaStuckSecs() { return static_cast<double>(MigCopyRdmaIoTimeoutS()); }
// The RDMA form of ShipSstDirect (OP 26): same P2_ship bracket, the file streamed as 64 MiB pieces.
// Per piece k: staging slot k % inflight (its earlier WRITE completed by construction), MemEnv ->
// pinned staging memcpy (P2_stage; under Verify the crc32c of the staged bytes is computed right
// here, before PostWrite, and travels with the piece -- fix F1), a ring credit when the ring is full
// (P2_credit_wait: taken only with 0 WRITEs in flight, so every un-credited piece's frame is already
// out), PostWrite; each completion (in piece order: one RC QP) sends that piece's frame.
// P2_rdma_write = the union of the intervals with >= 1 WRITE in flight = the measured wire time.
// Then the credits are drained and today's per-file [st] read (P3_install_ack). Every socket
// read/write is bounded (fix F3). Any failure -> '[copy-rdma] src: ABORT' + false.
static bool ShipSstDirectRdma(CopyRdmaSession* rs, rocksdb::Env* memenv, const std::string& mpath,
                              int dfd, int level, uint64_t gsn, const std::string& smallest,
                              const std::string& largest, const char* mech, uint64_t seq) {
  uint64_t flen = 0;
  if (!memenv->GetFileSize(mpath, &flen).ok()) { CopyRdmaAbort("GetFileSize", mpath); return false; }
  if (flen == 0) { CopyRdmaAbort("empty slice", mpath); return false; }
  const uint32_t piece = kCopyRdmaPieceBytes;
  const uint64_t npieces = (flen + piece - 1) / piece;
  const uint64_t inflight_max = static_cast<uint64_t>(std::max(1, g_copy_ring.stage_slots));
  const double stuck_s = CopyRdmaStuckSecs();
  std::string why, err;
  uint64_t _p = PhaseNowUs();
  {
    char h[21]; h[0] = OP_MIG_RECV_SST_RDMA;
    int32_t lv = level;
    memcpy(h + 1, &flen, 8); memcpy(h + 9, &lv, 4); memcpy(h + 13, &gsn, 8);
    uint16_t sl = (uint16_t)smallest.size(), ll = (uint16_t)largest.size();
    const uint32_t np = static_cast<uint32_t>(npieces);
    const char* hw = "OP 26 header write";
    if (!CopyRdmaWriteN(dfd, h, 21, hw, &why) || !CopyRdmaWriteN(dfd, &sl, 2, hw, &why) ||
        (sl && !CopyRdmaWriteN(dfd, smallest.data(), sl, hw, &why)) ||
        !CopyRdmaWriteN(dfd, &ll, 2, hw, &why) ||
        (ll && !CopyRdmaWriteN(dfd, largest.data(), ll, hw, &why)) ||
        !CopyRdmaWriteN(dfd, &piece, 4, hw, &why) || !CopyRdmaWriteN(dfd, &np, 4, hw, &why)) {
      CopyRdmaAbort("OP 26 header", why + " (" + mpath + ")"); return false;
    }
  }
  std::unique_ptr<rocksdb::SequentialFile> rf;
  rocksdb::EnvOptions eo;
  if (!memenv->NewSequentialFile(mpath, &rf, eo).ok()) { CopyRdmaAbort("NewSequentialFile", mpath); return false; }
  struct Pc { uint16_t slot; uint32_t len; uint32_t crc; };   // crc fixed at staging time (fix F1)
  std::vector<Pc> pcs(static_cast<size_t>(npieces));
  uint64_t next = 0, completed = 0, left = flen;
  uint64_t stage_us = 0, credit_us = 0, wire_us = 0, credit_waits = 0, wire_t0 = 0, wire_first = 0;
  bool ok = true;
  auto t_prog = std::chrono::steady_clock::now();   // last post / completion / credit (the stuck guard)
  uint64_t wr_ids[kRdmaPushWindow]; bool failed[kRdmaPushWindow];
  while (ok && completed < npieces) {
    while (ok && next < npieces && next - completed < inflight_max) {
      if (rs->sst_pst_pending >= rs->sst_slots) {      // ring full: need a credit
        if (next > completed) break;                    // the in-flight pieces' frames first (poll below)
        const uint64_t tc = PhaseNowUs();
        if (!CopyRdmaTakeCredit(dfd, &rs->sst_pst_pending, &why)) { ok = false; break; }
        credit_us += PhaseNowUs() - tc; credit_waits++;
        t_prog = std::chrono::steady_clock::now();
      }
      const uint64_t k = next;
      char* stg = g_copy_ring.stage_base +
                  static_cast<size_t>(k % inflight_max) * static_cast<size_t>(piece);
      const uint32_t want = static_cast<uint32_t>(std::min<uint64_t>(left, piece));
      const uint64_t ts = PhaseNowUs();
      rocksdb::Slice out;
      if (!rf->Read(want, &out, stg).ok() || out.size() != want) { why = "MemEnv read short"; ok = false; break; }
      if (out.data() != stg) memcpy(stg, out.data(), want);   // MemFile::Read copies into scratch; belt and braces
      // [fix F1] the Verify crc is taken from the staged bytes NOW, before the NIC reads them (it is
      // part of P2_stage: an opt-in software cost of ~50-100 ms per 64 MiB piece).
      const uint32_t crc = rs->verify ? MemTableCrc32c(stg, want) : 0;
      stage_us += PhaseNowUs() - ts;
      const uint16_t slot = rs->sst_next_slot;
      rs->sst_next_slot = static_cast<uint16_t>((rs->sst_next_slot + 1) % rs->sst_slots);
      pcs[static_cast<size_t>(k)] = {slot, want, crc};
      if (next == completed) { wire_t0 = PhaseNowUs(); if (wire_first == 0) wire_first = wire_t0; }
      if (!rs->peer->PostWrite(k, stg, g_copy_ring.lkey,
                               rs->sst_base + static_cast<uint64_t>(slot) * piece, rs->rkey, want, &err)) {
        why = "post write: " + err; ok = false; break;
      }
      rs->sst_pst_pending++;   // the dst owes one credit per landed piece (its frame goes at completion)
      left -= want; next++;
      t_prog = std::chrono::steady_clock::now();
    }
    if (!ok) break;
    if (next == completed) { why = "internal: nothing in flight"; ok = false; break; }
    const int nc = rs->peer->PollCompletions(static_cast<int>(inflight_max), wr_ids, failed, &err);
    if (nc < 0) { why = "poll: " + err; ok = false; break; }
    if (nc == 0) {
      if (std::chrono::duration<double>(std::chrono::steady_clock::now() - t_prog).count() > stuck_s) {
        why = "WRITE completion timeout (" + std::to_string(MigCopyRdmaIoTimeoutS()) +
              " s without a completion: dst QP / link gone?)";
        ok = false; break;
      }
      sched_yield(); continue;
    }
    t_prog = std::chrono::steady_clock::now();
    for (int i = 0; i < nc && ok; i++) {
      if (failed[i]) { why = "write completion: " + err; ok = false; break; }
      if (wr_ids[i] != completed) { why = "out-of-order completion wr_id=" + std::to_string(wr_ids[i]); ok = false; break; }
      const Pc& pc = pcs[static_cast<size_t>(completed)];
      if (!CopyRdmaSendFrame(rs, dfd, pc.slot, pc.len, pc.crc, &why)) { ok = false; break; }
      completed++;
      if (completed == next) wire_us += PhaseNowUs() - wire_t0;   // 1 -> 0 in flight
    }
  }
  if (!ok) {
    CopyRdmaAbort("sst piece stream", why + " (" + mpath + ": " + std::to_string(completed) + "/" +
                  std::to_string(npieces) + " pieces landed)");
    return false;
  }
  g_mig_export_bytes.fetch_add(flen, std::memory_order_relaxed);
  PhaseAdd(mech, "src", "P2_ship", seq, _p, flen, 1);
  PhaseAddDur(mech, "src", "P2_rdma_write", seq, wire_first ? wire_first : _p, wire_us, flen, npieces);
  PhaseAddDur(mech, "src", "P2_stage", seq, _p, stage_us, flen, npieces);
  PhaseAddDur(mech, "src", "P2_credit_wait", seq, _p, credit_us, flen, credit_waits);
  rs->pieces += npieces; rs->bytes += flen; rs->wire_us += wire_us; rs->stage_us += stage_us;
  rs->credit_us += credit_us; rs->credit_waits += credit_waits;
  _p = PhaseNowUs();
  while (ok && rs->sst_pst_pending > 0) ok = CopyRdmaTakeCredit(dfd, &rs->sst_pst_pending, &why);
  uint8_t st = 1;
  if (ok) {
    if (!CopyRdmaReadN(dfd, &st, 1, "install [st] read", &why)) ok = false;
    else if (st != 0) { ok = false; why = "install ack st=" + std::to_string(st) + " (dst write-once/register failed)"; }
  }
  PhaseAdd(mech, "src", "P3_install_ack", seq, _p, flen, 1);   // last frame -> credits drained -> [st]
  if (!ok) { CopyRdmaAbort("sst install", why + " (" + mpath + ")"); return false; }
  return true;
}
// The RDMA form of ExportIter's header (OP 27). [fix F3] bounded.
static bool CopyRdmaIterHeader(int dfd, uint64_t lo, uint64_t hi, uint32_t batch_kb) {
  char h[21]; h[0] = OP_MIG_RECV_KV_RDMA;
  memcpy(h + 1, &lo, 8); memcpy(h + 9, &hi, 8); memcpy(h + 17, &batch_kb, 4);
  std::string why;
  if (!CopyRdmaWriteN(dfd, h, 21, "OP 27 header write", &why)) { CopyRdmaAbort("OP 27 header", why); return false; }
  return true;
}
// The RDMA form of ExportIter's flush: payload -> pinned KV staging (P2_stage; the Verify crc32c is
// computed there, before PostWrite -- fix F1), a credit when the KV ring is full (P2_credit_wait),
// ONE WRITE into the next KV slot, poll until THAT completion (P2_rdma_write; window 1 on purpose:
// the tcp loop is lockstep and the decomposition classifies the P2_write rows by duration), then
// the frame. Runs inside the caller's P2_write bracket, so P2_write = credit wait + stage + WRITE +
// frame, as it is = blocking WriteN under tcp. Every socket read/write is bounded (fix F3).
static bool CopyRdmaIterFlush(CopyRdmaSession* rs, int dfd, const std::string& payload, uint64_t pseq) {
  const uint32_t plen = static_cast<uint32_t>(payload.size());
  const uint32_t maxb = std::min<uint32_t>(g_copy_ring.kv_slot_bytes, rs->kv_slot_bytes);
  std::string why, err;
  if (plen > maxb) {
    CopyRdmaAbort("iter batch", std::to_string(plen) + " B > kv slot " + std::to_string(maxb) +
                  " B (raise MIG_COPY_RDMA_KV_SLOT_KB on both CNs)");
    return false;
  }
  uint64_t t = PhaseNowUs();
  if (plen > 0) memcpy(g_copy_ring.kv_stage, payload.data(), plen);
  const uint32_t crc = (rs->verify && plen > 0) ? MemTableCrc32c(g_copy_ring.kv_stage, plen) : 0;   // fix F1
  const uint64_t stage_us = PhaseNowUs() - t;
  uint64_t credit_us = 0, credit_waits = 0;
  if (rs->kv_pst_pending >= rs->kv_slots) {   // ring full: every un-credited batch's frame is already out
    t = PhaseNowUs();
    if (!CopyRdmaTakeCredit(dfd, &rs->kv_pst_pending, &why)) { CopyRdmaAbort("iter credit", why); return false; }
    credit_us = PhaseNowUs() - t; credit_waits = 1;
  }
  const uint16_t slot = rs->kv_next_slot;
  rs->kv_next_slot = static_cast<uint16_t>((rs->kv_next_slot + 1) % rs->kv_slots);
  const uint64_t _w = PhaseNowUs();
  if (plen > 0) {
    if (!rs->peer->PostWrite(pseq, g_copy_ring.kv_stage, g_copy_ring.lkey,
                             rs->kv_base + static_cast<uint64_t>(slot) * rs->kv_slot_bytes, rs->rkey,
                             plen, &err)) {
      CopyRdmaAbort("iter post write", err); return false;
    }
    const auto t_post = std::chrono::steady_clock::now();
    const double stuck_s = CopyRdmaStuckSecs();
    uint64_t wr_id = 0; bool failed = false;
    for (;;) {
      const int nc = rs->peer->PollCompletions(1, &wr_id, &failed, &err);
      if (nc < 0) { CopyRdmaAbort("iter poll", err); return false; }
      if (nc == 1) {
        if (failed) { CopyRdmaAbort("iter write completion", err); return false; }
        break;
      }
      if (std::chrono::duration<double>(std::chrono::steady_clock::now() - t_post).count() > stuck_s) {
        CopyRdmaAbort("iter write", "WRITE completion timeout (" + std::to_string(MigCopyRdmaIoTimeoutS()) +
                      " s without a completion: dst QP / link gone?)");
        return false;
      }
      sched_yield();
    }
  }
  const uint64_t wire_us = PhaseNowUs() - _w;
  if (!CopyRdmaSendFrame(rs, dfd, slot, plen, crc, &why)) { CopyRdmaAbort("iter frame", why); return false; }
  rs->kv_pst_pending++;
  PhaseAddDur("iter", "src", "P2_rdma_write", pseq, _w, wire_us, plen, 1);
  PhaseAddDur("iter", "src", "P2_stage", pseq, _w, stage_us, plen, 1);
  if (credit_waits) PhaseAddDur("iter", "src", "P2_credit_wait", pseq, _w, credit_us, plen, credit_waits);
  rs->batches++; rs->bytes += plen; rs->wire_us += wire_us; rs->stage_us += stage_us;
  rs->credit_us += credit_us; rs->credit_waits += credit_waits;
  return true;
}
// End frame [0xFFFF][0] (no credit for it), then drain the outstanding credits (before today's final
// [st]). [fix F3] bounded.
static bool CopyRdmaIterEnd(CopyRdmaSession* rs, int dfd) {
  std::string why;
  char fr[kCopyRdmaFrameVerifyBytes];
  memset(fr, 0, sizeof(fr));
  const uint16_t end = kCopyRdmaEndSlot;
  memcpy(fr, &end, 2);
  if (!CopyRdmaWriteN(dfd, fr, rs->verify ? kCopyRdmaFrameVerifyBytes : kCopyRdmaFrameBytes,
                      "end frame write", &why)) {
    CopyRdmaAbort("iter end frame", why); return false;
  }
  while (rs->kv_pst_pending > 0)
    if (!CopyRdmaTakeCredit(dfd, &rs->kv_pst_pending, &why)) { CopyRdmaAbort("iter credit drain", why); return false; }
  return true;
}
// [fix F3] today's final [st] of the iter export, bounded (ExportIter's tcp ReadN stays as it is).
static bool CopyRdmaIterFinalAck(int dfd) {
  std::string why;
  uint8_t st = 1;
  if (!CopyRdmaReadN(dfd, &st, 1, "final [st] read", &why)) { CopyRdmaAbort("iter final ack", why); return false; }
  if (st != 0) { CopyRdmaAbort("iter final ack", "dst st=" + std::to_string(st) + " (its puts failed)"); return false; }
  return true;
}
// Source summary lines under rdma ([iter-cache] / the tcp '[sst_all_1w] shipped' / '[sst_merged]
// shipped' lines stay verbatim). The harness gate (run_group.sh, fix F5) reads pieces=/batches=/
// bytes= here and compares them with the dst's 'session closed' line.
static void CopyRdmaIterSummary(const CopyRdmaSession* rs) {
  fprintf(stderr, "[copy-rdma] src: iter batches=%llu bytes=%.1fMB wire_s=%.3f stage_s=%.3f "
                  "credit_wait_s=%.3f (waits=%llu) verify=%d transport=rdma\n",
          (unsigned long long)rs->batches, rs->bytes / 1048576.0, rs->wire_us / 1e6, rs->stage_us / 1e6,
          rs->credit_us / 1e6, (unsigned long long)rs->credit_waits, rs->verify ? 1 : 0);
}
// [review fix 2026-09-24] nfiles = slices actually SHIPPED (0-key slices are skipped on the src and never
// reach the dst, so the planned files.size() would trip the harness src/dst count gate); skipped_open =
// SSTs the src could not open (DATA LOSS) -- the gate requires it to be 0.
static void CopyRdmaSstAllSummary(const CopyRdmaSession* rs, size_t nfiles, uint64_t mem_keys,
                                  size_t skipped_open) {
  fprintf(stderr, "[sst_all_1w] shipped %zu file slice(s) + %s memtable slice (%llu keys), "
                  "write-once install transport=rdma pieces=%llu bytes=%.1fMB wire_s=%.3f stage_s=%.3f "
                  "credit_wait_s=%.3f (waits=%llu) verify=%d skipped_open=%zu\n",
          nfiles, mem_keys ? "1" : "0", (unsigned long long)mem_keys, (unsigned long long)rs->pieces,
          rs->bytes / 1048576.0, rs->wire_us / 1e6, rs->stage_us / 1e6, rs->credit_us / 1e6,
          (unsigned long long)rs->credit_waits, rs->verify ? 1 : 0, skipped_open);
}
// [fix F5 2026-09-24] G7 had no rdma summary, so the gate could not count it: chunks= is the file count.
static void CopyRdmaSstMergedSummary(const CopyRdmaSession* rs, uint64_t chunks) {
  fprintf(stderr, "[copy-rdma] src: sst_merged chunks=%llu pieces=%llu bytes=%.1fMB wire_s=%.3f stage_s=%.3f "
                  "credit_wait_s=%.3f (waits=%llu) verify=%d transport=rdma\n",
          (unsigned long long)chunks, (unsigned long long)rs->pieces, rs->bytes / 1048576.0,
          rs->wire_us / 1e6, rs->stage_us / 1e6, rs->credit_us / 1e6,
          (unsigned long long)rs->credit_waits, rs->verify ? 1 : 0);
}
// Destination side of one export conn (RAII in HandleConn): the QP the src WRITEs through + the
// counters for the ONE '[copy-rdma] dst:' summary per connection (a per-file line would be ~856
// lines per run). Close() runs BEFORE the ring is released (dtor order), so a late WRITE hits a dead
// QP, never a slot another session reuses. [fix F4] ok is cleared on EVERY abnormal exit (header /
// frame / credit / [st] I-O failure, geometry, crc, Append, Close, register, Put); files/pieces/
// batches/bytes count a file only once it is registered, a batch only once every Put returned ok.
struct CopyRdmaDstSession {
  std::unique_ptr<rdma::RdmaPeer> peer;
  bool verify = false;
  uint16_t flags = 0;   // the OP 25 flags: OP 26 needs Sst, OP 27 needs Kv (checked per message)
  bool ok = true;
  uint64_t files = 0, pieces = 0, batches = 0, bytes = 0, append_us = 0, put_us = 0, frame_wait_us = 0;
  ~CopyRdmaDstSession() {
    if (peer) peer->Close();
    g_copy_ring.busy.store(false);
    fprintf(stderr, "[copy-rdma] dst: session closed files=%llu pieces=%llu batches=%llu bytes=%.1fMB "
                    "append_s=%.3f put_s=%.3f frame_wait_s=%.3f verify=%d ok=%d\n",
            (unsigned long long)files, (unsigned long long)pieces, (unsigned long long)batches,
            bytes / 1048576.0, append_us / 1e6, put_us / 1e6, frame_wait_us / 1e6, verify ? 1 : 0,
            ok ? 1 : 0);
  }
};
#else   // !HAVE_IBVERBS: rs is always nullptr here (MIG_COPY_TRANSPORT=rdma is fatal at startup)
static bool ShipSstDirectRdma(CopyRdmaSession*, rocksdb::Env*, const std::string&, int, int, uint64_t,
                              const std::string&, const std::string&, const char*, uint64_t) { return false; }
static bool CopyRdmaIterHeader(int, uint64_t, uint64_t, uint32_t) { return false; }
static bool CopyRdmaIterFlush(CopyRdmaSession*, int, const std::string&, uint64_t) { return false; }
static bool CopyRdmaIterEnd(CopyRdmaSession*, int) { return false; }
static bool CopyRdmaIterFinalAck(int) { return false; }
static void CopyRdmaIterSummary(const CopyRdmaSession*) {}
static void CopyRdmaSstAllSummary(const CopyRdmaSession*, size_t, uint64_t, size_t) {}
static void CopyRdmaSstMergedSummary(const CopyRdmaSession*, uint64_t) {}
static void CopyRdmaMarkTransport(const char*) {}
#endif  // HAVE_IBVERBS

// src-side iter export (B1): range → bounded scan; hash → full DB scan + bucket filter (C3).
// [copy rdma 2026-09-24] rs != nullptr = MIG_COPY_TRANSPORT=rdma (OP 27: header / flush / end route
// to the CopyRdmaIter* bodies; the iterator loop and the batches are byte-identical either way).
static bool ExportIter(rocksdb::DB* db, int dfd, const MigGroup& g, uint32_t batch_kb,
                       CopyRdmaSession* rs = nullptr,
                       const rocksdb::Snapshot* shared_snap = nullptr) {   // [iter streams] owned by the caller when set
  uint64_t hdr_lo = g.is_range ? g.lo : 0, hdr_hi = g.is_range ? g.hi : 0;
  if (rs) {
    if (!CopyRdmaIterHeader(dfd, hdr_lo, hdr_hi, batch_kb)) return false;
  } else {
  { char h[17]; h[0] = OP_MIG_RECV_KV; memcpy(h + 1, &hdr_lo, 8); memcpy(h + 9, &hdr_hi, 8);
    if (!WriteN(dfd, h, 17)) return false; }
  }
  rocksdb::ReadOptions ro;
  ro.fill_cache = g_mig_iter_fill_cache != 0;   // [iter-cache] 1 = stock iterator (fills the source cache)
  if (g_mig_iter_readahead_mb > 0) ro.readahead_size = (size_t)g_mig_iter_readahead_mb << 20;   // [iter-readahead]
  uint64_t _p = PhaseNowUs();
  const rocksdb::Snapshot* snap = shared_snap ? shared_snap : MigSnapshot(db);
  ro.snapshot = snap;
  PhaseAdd("iter", "src", "P0_snapshot", 0, _p, 0, 0);
  if (rs) CopyRdmaMarkTransport("iter");   // [copy rdma 2026-09-24] marker row (items=1), rdma only
  // [iter-cache] this thread's block-cache hits / block reads, accumulated per payload (kEnableCount =
  // counters only, no timers on the export path; perf level is thread-local).
  rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableCount);
  rocksdb::get_perf_context()->Reset();
  rocksdb::get_perf_context()->EnablePerLevelPerfContext();   // block_cache_miss_count lives per level only
  uint64_t pc_hit = 0, pc_rd = 0, pc_rdb = 0, pc_miss = 0;
  auto pc_tick = [&]() {
    rocksdb::PerfContext* pc = rocksdb::get_perf_context();
    uint64_t miss = 0;
    if (pc->level_to_perf_context)
      for (auto& kv : *pc->level_to_perf_context) miss += kv.second.block_cache_miss_count;
    g_mig_bc_hit.fetch_add(pc->block_cache_hit_count - pc_hit, std::memory_order_relaxed);
    g_mig_bc_miss.fetch_add(miss - pc_miss, std::memory_order_relaxed);
    g_mig_blk_read.fetch_add(pc->block_read_count - pc_rd, std::memory_order_relaxed);
    g_mig_blk_read_bytes.fetch_add(pc->block_read_byte - pc_rdb, std::memory_order_relaxed);
    pc_hit = pc->block_cache_hit_count; pc_miss = miss; pc_rd = pc->block_read_count; pc_rdb = pc->block_read_byte;
  };
  std::string hik = g.is_range ? EncKey(g.hi) : std::string(), payload;
  size_t cap = (size_t)batch_kb * 1024;
  bool ok = true;
  uint64_t pseq = 0;                 // [migphase] payload index (P1/P2 pair per payload)
  auto flush = [&]() {
    pc_tick();   // [iter-cache] publish this payload's cache traffic before the (possibly blocking) write
    uint32_t plen = (uint32_t)payload.size();
    g_mig_export_bytes.fetch_add(plen, std::memory_order_relaxed);
    // [migphase] P2 = time BLOCKED inside WriteN. This is where dst backpressure lands:
    // the socket is the only coupling between src extract and dst install, so
    // P1_iterate vs P2_write is exactly the pipelining split the figure needs.
    uint64_t _w = PhaseNowUs();
    if (rs) { if (!CopyRdmaIterFlush(rs, dfd, payload, pseq)) ok = false; }   // [copy rdma 2026-09-24]
    else if (!WriteN(dfd, &plen, 4) || (plen && !WriteN(dfd, payload.data(), plen))) ok = false;
    PhaseAdd("iter", "src", "P2_write", pseq, _w, plen, 0);
    payload.clear();
  };
  _p = PhaseNowUs();
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro));
  if (g.is_range) it->Seek(EncKey(g.lo)); else it->SeekToFirst();   // hash = full scan
  PhaseAdd("iter", "src", "P1_seek", 0, _p, 0, 0);
  uint64_t _it0 = PhaseNowUs(), pkeys = 0;   // [migphase] P1 = iterator advance + materialize
  for (; ok && it->Valid(); it->Next()) {
    if (g.is_range) { if (it->key().compare(hik) >= 0) break; }      // range upper bound
#ifdef MIGAGENT_LIB
    if (g_migagent_lib) {
      // [migagent §4.5] whole-key record [klen u16][key][vlen u32][value]: MyRocks keys are [index_id u32][pk]
      // of any length, so the 8-byte DecKey record of the vanilla stream would truncate them. The 8-byte
      // bounds above still work byte-wise (EncKey(lo)/EncKey(hi) are zero-padded prefixes). Decoded by
      // MigagentApplyKvBatch at the peer agent; only agents ever talk this stream (OP 7 between two libs).
      if (it->key().size() > 0xffff) {
        fprintf(stderr, "[migagent] iter: ABORT key of %zu bytes exceeds the 65535-byte record limit\n",
                it->key().size());
        ok = false;
        break;
      }
      const uint16_t kl = (uint16_t)it->key().size();
      const uint32_t vl = (uint32_t)it->value().size();
      payload.append((const char*)&kl, 2);
      payload.append(it->key().data(), kl);
      payload.append((const char*)&vl, 4);
      payload.append(it->value().data(), vl);
    } else {
#endif
    uint64_t k = DecKey(it->key());
    if (!g.is_range && !g.Has(k)) continue;                          // hash: bucket filter
    uint32_t vl = (uint32_t)it->value().size();
    payload.append((const char*)&k, 8);
    payload.append((const char*)&vl, 4);
    payload.append(it->value().data(), vl);
#ifdef MIGAGENT_LIB
    }
#endif
    g_mig_export_keys.fetch_add(1, std::memory_order_relaxed);
    pkeys++;
    if (payload.size() >= cap) {
      PhaseAdd("iter", "src", "P1_iterate", pseq, _it0, payload.size(), pkeys);
      flush();
      pseq++; pkeys = 0; _it0 = PhaseNowUs();
    }
  }
  if (ok && !payload.empty()) {
    PhaseAdd("iter", "src", "P1_iterate", pseq, _it0, payload.size(), pkeys);
    flush();
  }
  uint32_t zero = 0;
  _p = PhaseNowUs();
  if (rs) { if (ok && !CopyRdmaIterEnd(rs, dfd)) ok = false; }   // [copy rdma 2026-09-24] end frame + credit drain
  else if (ok && !WriteN(dfd, &zero, 4)) ok = false;   // end-of-stream marker
  if (!shared_snap) db->ReleaseSnapshot(snap);
  pc_tick();
  rocksdb::get_perf_context()->DisablePerLevelPerfContext();
  rocksdb::get_perf_context()->ClearPerLevelPerfContext();
  rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
  fprintf(stderr, "[iter-cache] fill_cache=%d range=[%llu,%llu) iterator block-cache lookups: hits=%llu misses=%llu "
          "(= inserts when fill_cache=1; file reads=%llu / %.1f MB, prefetch-served blocks excluded) for %llu keys / %.1f MB exported\n",
          g_mig_iter_fill_cache, (unsigned long long)hdr_lo, (unsigned long long)hdr_hi, (unsigned long long)pc_hit,
          (unsigned long long)pc_miss, (unsigned long long)pc_rd, pc_rdb / 1048576.0,
          (unsigned long long)g_mig_export_keys.load(), g_mig_export_bytes.load() / 1048576.0);
  if (rs) CopyRdmaIterSummary(rs);   // [copy rdma 2026-09-24] transport token + session sums (rdma only)
  uint8_t st = 1;
  if (rs) { if (ok) ok = CopyRdmaIterFinalAck(dfd); }   // [copy rdma fix F3 2026-09-24] bounded [st]
  else if (ok) ok = ReadN(dfd, &st, 1) && st == 0;      // dst final ack
  // [migphase] the final ack is dst draining its last Puts — the tail of P3a seen from src.
  PhaseAdd("iter", "src", "P3_final_ack", 0, _p, 0, 0);
  return ok;
}

// [iter streams 2026-10-28] key iteration over N parallel streams (see g_mig_iter_streams). dfd0 is the data conn the
// export already opened; the other N-1 are opened here and closed before returning (dfd0 stays the caller's).
static bool ExportIterParallel(rocksdb::DB* db, int dfd0, const MigGroup& g, uint32_t batch_kb,
                               const std::string& dhost, int dpt, int n) {
  // byte-balanced cut points: approximate sizes (files + memtables) of 64 x n equal key slices, cut at every 1/n of the total
  const int slices = 64 * n;
  std::vector<uint64_t> cut(slices + 1);
  for (int i = 0; i <= slices; i++) cut[i] = g.lo + (uint64_t)((long double)(g.hi - g.lo) * i / slices);
  std::vector<std::string> ks(slices + 1);
  for (int i = 0; i <= slices; i++) ks[i] = EncKey(cut[i]);
  std::vector<rocksdb::Range> rg(slices);
  for (int i = 0; i < slices; i++) rg[i] = rocksdb::Range(ks[i], ks[i + 1]);
  std::vector<uint64_t> sz(slices, 0);
  rocksdb::SizeApproximationOptions so; so.include_memtables = true; so.include_files = true;
  rocksdb::Status ss = db->GetApproximateSizes(so, db->DefaultColumnFamily(), rg.data(), slices, sz.data());
  uint64_t tot = 0; for (uint64_t x : sz) tot += x;
  std::vector<uint64_t> bnd{g.lo};
  if (ss.ok() && tot > 0) {
    uint64_t acc = 0; int next = 1;
    for (int i = 0; i < slices && next < n; i++) {
      acc += sz[i];
      if ((long double)acc >= (long double)tot * next / n) { if (cut[i + 1] > bnd.back() && cut[i + 1] < g.hi) bnd.push_back(cut[i + 1]); next++; }
    }
  }
  if ((int)bnd.size() < 2) {   // no size information: equal key slices
    bnd.assign(1, g.lo);
    for (int k = 1; k < n; k++) { uint64_t c = g.lo + (uint64_t)((long double)(g.hi - g.lo) * k / n); if (c > bnd.back() && c < g.hi) bnd.push_back(c); }
  }
  bnd.push_back(g.hi);
  const int m = (int)bnd.size() - 1;
  std::vector<int> fds(m, -1); fds[0] = dfd0;
  for (int i = 1; i < m; i++) {
    fds[i] = ConnectToShard(dhost, dpt);
    if (fds[i] < 0) {
      fprintf(stderr, "[iter-streams] src: ABORT could not open data conn %d of %d to %s:%d\n", i, m, dhost.c_str(), dpt);
      for (int j = 1; j < i; j++) close(fds[j]);
      return false;
    }
  }
  const rocksdb::Snapshot* snap = MigSnapshot(db);   // ONE snapshot for every stream
  std::vector<char> oks(m, 0);
  std::vector<std::thread> th;
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < m; i++)
    th.emplace_back([&, i] {
      MigGroup gi = g; gi.lo = bnd[i]; gi.hi = bnd[i + 1];
      oks[i] = ExportIter(db, fds[i], gi, batch_kb, nullptr, snap) ? 1 : 0;
    });
  for (auto& t : th) t.join();
  db->ReleaseSnapshot(snap);
  for (int i = 1; i < m; i++) close(fds[i]);
  bool ok = true; std::string b, o;
  for (int i = 0; i < m; i++) { ok = ok && oks[i]; b += (i ? "," : "") + std::to_string(bnd[i]); o += oks[i] ? "1" : "0"; }
  b += "," + std::to_string(bnd[m]);
  fprintf(stderr, "[iter-streams] src: %d streams over [%llu,%llu) cut by %s (approx %.1f MB), bounds %s, ok %s, %.1f s\n", m,
          (unsigned long long)g.lo, (unsigned long long)g.hi, (ss.ok() && tot > 0) ? "bytes" : "keys", tot / 1048576.0, b.c_str(),
          o.c_str(), std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
  return ok;
}

// [sst fix 2026-08-13] Chunked replacement for rocksdb::WriteStringToFile().
// WriteStringToFile does ONE Append() of the whole buffer, and the HDFS env's Append is
//   hdfsWrite(fs, f, src, static_cast<tSize>(size))          // tSize == int32_t
// so any buffer >= 2 GiB is silently truncated by the cast. G2 materialises the ENTIRE key group
// as a single merged SST, so on 2026-08-12 the dst was handed 26,217,200,268 bytes: the cast
// wrapped to 447,396,492, hdfsWrite returned that short count, Append returned IOError, and
// WriteStringToFile's cleanup DeleteFile() then unlinked the file *while its output stream was
// still open*. That is why the only trace in the log was libhdfs complaining from the destructor —
//   FSDataOutputStream#close error: File does not exist: /kg/s1/migtmp_0.sst ... [Lease. Holder: …]
// — with no message at all about the real fault. The migration aborted after 2402 s of work.
// Keep every Append under INT32_MAX and Close explicitly, so a failure is reported at the call site
// and the file is only removed once it is closed. This is harness code on the destination side; the
// engine's env_hdfs is untouched, so the baseline-isolation invariant is unaffected.
static rocksdb::Status WriteBigStringToFile(rocksdb::Env* env, const rocksdb::Slice& data,
                                            const std::string& fname) {
  std::unique_ptr<rocksdb::WritableFile> f;
  rocksdb::EnvOptions eo;
  rocksdb::Status s = env->NewWritableFile(fname, &f, eo);
  if (!s.ok()) return s;
  const size_t kChunk = size_t(256) << 20;            // 256 MB « INT32_MAX
  for (size_t off = 0; s.ok() && off < data.size(); off += kChunk) {
    size_t n = std::min(kChunk, data.size() - off);
    s = f->Append(rocksdb::Slice(data.data() + off, n));
  }
  rocksdb::Status cs = f->Close();
  if (s.ok()) s = cs;
  f.reset();
  if (!s.ok()) {
    fprintf(stderr, "[mig] ★WriteBigStringToFile(%s, %llu bytes) FAILED: %s\n", fname.c_str(),
            (unsigned long long)data.size(), s.ToString().c_str()); fflush(stderr);
    env->DeleteFile(fname).PermitUncheckedError();
  }
  return s;
}

// src-side SST export (B2, D7=a): snapshot range-scan → build a CLEAN external SST via
// SstFileWriter (seqno=0 + external-file props → ingestable) → ship file → OP_MIG_INGEST.
//   range → scan [lo,hi).  hash → full DB scan + bucket filter (C4: one big keyspace-spanning SST).
// (D7=b "ship live SST whole" does NOT work: IngestExternalFile rejects live SSTs with
//  "Corruption: External file version not found" — only SstFileWriter output is ingestable.)
static bool ExportSst(rocksdb::DB* db, int dfd, const MigGroup& g) {
  rocksdb::Options sstopt; sstopt.env = db->GetEnv();   // write the SST to the DB's env (HDFS)
  rocksdb::SstFileWriter w(rocksdb::EnvOptions(), sstopt);   // default BytewiseComparator (== DB)
  std::string path = g_db_path + "/migexp_" +
      std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
  if (!w.Open(path).ok()) return false;
  rocksdb::ReadOptions ro;
  const rocksdb::Snapshot* snap = MigSnapshot(db);  // covers memtable+SSTs; no flush needed
  ro.snapshot = snap;
  std::string hik = g.is_range ? EncKey(g.hi) : std::string();
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro));
  uint64_t n = 0; bool ok = true;
  // [migphase] P1 = merged snapshot scan into ONE clean SST. This is the phase that also
  // performs the "free compaction" (one version per key, tombstones dropped) that relink
  // deliberately does NOT do — so its cost belongs to extract, not to transfer.
  uint64_t _p = PhaseNowUs();
  if (g.is_range) it->Seek(EncKey(g.lo)); else it->SeekToFirst();
  for (; ok && it->Valid(); it->Next()) {
    if (g.is_range) { if (it->key().compare(hik) >= 0) break; }
    if (!g.is_range && !g.Has(DecKey(it->key()))) continue;     // hash: bucket filter
    if (!w.Put(it->key(), it->value()).ok()) ok = false;        // keys already sorted (EncKey BE)
    else n++;
  }
  db->ReleaseSnapshot(snap);
  if (ok && n > 0) ok = w.Finish().ok(); else w.Finish();
  PhaseAdd("sst", "src", "P1_scan_build", 0, _p, w.FileSize(), n);
  g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
  if (n == 0) { char h[1]; h[0] = OP_MIG_INGEST; uint8_t st; return ok &&  // nothing to ship
                 WriteN(dfd, h, 1) && ReadN(dfd, &st, 1) && st == 0; }
  if (!ok) return false;
  std::string bytes;
  // [migphase] P1b = read the freshly written SST BACK off HDFS into memory. Pure overhead
  // of "build a file then ship it": the bytes cross the storage network a second time.
  _p = PhaseNowUs();
  if (!rocksdb::ReadFileToString(db->GetEnv(), path, &bytes).ok()) return false;
  PhaseAdd("sst", "src", "P1b_readback", 0, _p, bytes.size(), 0);
  char h[9]; h[0] = OP_MIG_RECV_SST; uint64_t flen = bytes.size(); memcpy(h + 1, &flen, 8);
  g_mig_export_bytes.fetch_add(flen, std::memory_order_relaxed);
  _p = PhaseNowUs();
  if (!WriteN(dfd, h, 9) || (flen && !WriteN(dfd, bytes.data(), bytes.size()))) return false;
  PhaseAdd("sst", "src", "P2_ship", 0, _p, flen, 1);
  _p = PhaseNowUs();
  uint8_t st; if (!ReadN(dfd, &st, 1) || st != 0) return false;
  PhaseAdd("sst", "src", "P3a_recv_ack", 0, _p, flen, 1);   // dst wrote the file to HDFS
  char hi[1]; hi[0] = OP_MIG_INGEST; uint8_t ist;
  _p = PhaseNowUs();
  bool iok = WriteN(dfd, hi, 1) && ReadN(dfd, &ist, 1) && ist == 0;
  PhaseAdd("sst", "src", "P3b_ingest", 0, _p, flen, 1);      // dst IngestExternalFile round trip
  return iok;
}

// src-side G6 "DUMB SST" export (XFER_SST_ALL): ship EACH overlapping SST's [lo,hi) portion as a
// SEPARATE file, OLDEST->NEWEST, and ingest each ONE AT A TIME at dst. No merge/dedup across SSTs
// (contrast ExportSst, which scans the merged snapshot view into ONE consolidated, deduped SST).
// Overlapping L0 SSTs carry duplicate keys; correctness comes from ingest ORDER (each later ingest
// gets a higher global seqno => newer version wins). Deliberately naive: N files, N round-trips, N
// ingests, duplicate bytes — the "send every sst file one by one" baseline.
static bool ExportSstAll(rocksdb::DB* db, int dfd, const MigGroup& g) {
  if (!g.is_range) return false;  // keyrange only (like the other keyrange arms)
  std::string lo_k = EncKey(g.lo), hi_k = EncKey(g.hi);
  // [sst_all fix 2026-08-12] Same race relink hit on 2026-06-25, never fixed here: sst_all takes SST
  // PATHS out of ColumnFamilyMetaData and opens them directly, so background compaction can delete a
  // selected file between the plan and the open. It then just logs "SKIP open" and ships nothing for
  // it -- silent data loss of the NEWER versions, since the files that survive are the oldest ones.
  // Measured in the 0812 smoke: 21 of 23 selected files vanished mid-loop (comptrace in_files shows
  // two compactions consuming exactly 433/434/442-448/456-461 during the export), so dst received
  // only the two load-phase files. The iterator-based mechanisms (iter, sst) are immune because an
  // iterator pins the superversion; this pin is sst_all's OWN cost, and an honest one to show -- a
  // per-file copier must hold the whole file set alive for the entire transfer, deferring space
  // reclamation for as long as the migration runs (minutes, here).
  uint64_t _p = PhaseNowUs();
  db->DisableFileDeletions();
  struct ReEnableDelAll {
    rocksdb::DB* d;
    // [multi-mig 2026-08-26] NoFullScan: the forced GetChildren scan of the legacy
    // EnableFileDeletions re-collects shared refcounted SSTs that legitimately remain
    // in the dir after a src-drop, double-firing RequestDelete (dangling-ref bug).
    ~ReEnableDelAll() { RootDB(d)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError(); }
  } reenable_del_all{db};
  PhaseAdd("sst_all", "src", "P0_pin_deletions", 0, _p, 0, 0);
  // [migphase] P0 = plan: O(all files in the shard) metadata snapshot + overlap filter +
  // sort by file_number (the sort IS correctness here: ingest order decides which version wins).
  _p = PhaseNowUs();
  uint64_t _nall = 0;
  rocksdb::ColumnFamilyMetaData meta; db->GetColumnFamilyMetaData(&meta);
  struct SF { uint64_t num; std::string path; };
  std::vector<SF> files;
  for (const auto& L : meta.levels)
    for (const auto& f : L.files) {
      _nall++;
      if (f.smallestkey < hi_k && f.largestkey >= lo_k)        // overlaps [lo,hi)
        files.push_back({f.file_number, g_db_path + f.name});
    }
  std::sort(files.begin(), files.end(),
            [](const SF& a, const SF& b) { return a.num < b.num; });  // oldest first (ingest order)
  // Convention: `items` = the phase's COST DRIVER (files scanned here, not files selected); the
  // selected count is recoverable as the number of P1_extract rows. Same convention as relink's
  // P1_classify, so the two planning phases are directly comparable.
  PhaseAdd("sst_all", "src", "P0_plan_meta", 0, _p, 0, _nall);
  fprintf(stderr, "[sst_all] %zu overlapping SST(s) in [%llu,%llu) (of %llu total files)\n",
          files.size(), (unsigned long long)g.lo, (unsigned long long)g.hi,
          (unsigned long long)_nall);
  rocksdb::Options sstopt; sstopt.env = db->GetEnv();
  uint64_t shipped = 0;
  size_t fidx = 0;
  for (const auto& sf : files) {
    fprintf(stderr, "[sst_all] -> file %zu/%zu open %s\n", ++fidx, files.size(), sf.path.c_str()); fflush(stderr);
    // [migphase] P1_open = the two HDFS file opens this mechanism pays PER SOURCE FILE
    // (read the source SST's footer+index, create the extract file). N files => N opens.
    uint64_t _o = PhaseNowUs();
    rocksdb::SstFileReader r(sstopt);
    // With the deletion pin above this must not happen; if it ever does, the migration is
    // INCOMPLETE (this file's keys never reach dst), so say so loudly instead of "SKIP".
    if (!r.Open(sf.path).ok()) { fprintf(stderr, "[sst_all] ★DATA LOSS: cannot open %s — its keys will NOT be migrated\n", sf.path.c_str()); PhaseAdd("sst_all", "src", "P1_open", fidx, _o, 0, 0); continue; }
    std::string xpath = g_db_path + "/migsstall_" +
        std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
    rocksdb::SstFileWriter w(rocksdb::EnvOptions(), sstopt);
    rocksdb::Status ws = w.Open(xpath);
    PhaseAdd("sst_all", "src", "P1_open", fidx, _o, 0, 2);
    if (!ws.ok()) { fprintf(stderr, "[sst_all] FAIL w.Open %s: %s\n", xpath.c_str(), ws.ToString().c_str()); return false; }
    rocksdb::ReadOptions rro; rro.fill_cache = false;
    std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
    uint64_t n = 0; bool ok = true;
    // [migphase] P1 = extract this ONE source SST's [lo,hi) slice into a fresh external SST.
    // Strictly serial with everything else: no overlap anywhere in this mechanism.
    uint64_t _q = PhaseNowUs();
    for (it->Seek(lo_k); ok && it->Valid() && it->key().compare(hi_k) < 0; it->Next()) {
      rocksdb::Status ps = w.Put(it->key(), it->value());
      if (!ps.ok()) { fprintf(stderr, "[sst_all] FAIL w.Put: %s\n", ps.ToString().c_str()); ok = false; } else n++;
    }
    if (!ok) { w.Finish(); return false; }
    if (n == 0) { w.Finish(); PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, 0, 0); continue; }
    rocksdb::Status fs = w.Finish();
    if (!fs.ok()) { fprintf(stderr, "[sst_all] FAIL w.Finish: %s\n", fs.ToString().c_str()); return false; }
    PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, w.FileSize(), n);
    g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
    std::string bytes;                                         // ship this ONE file, then ingest it
    _q = PhaseNowUs();
    if (!rocksdb::ReadFileToString(db->GetEnv(), xpath, &bytes).ok()) { fprintf(stderr, "[sst_all] FAIL ReadFileToString %s\n", xpath.c_str()); return false; }
    PhaseAdd("sst_all", "src", "P1b_readback", fidx, _q, bytes.size(), 0);
    char h[9]; h[0] = OP_MIG_RECV_SST; uint64_t flen = bytes.size(); memcpy(h + 1, &flen, 8);
    g_mig_export_bytes.fetch_add(flen, std::memory_order_relaxed);
    _q = PhaseNowUs();
    if (!WriteN(dfd, h, 9) || (flen && !WriteN(dfd, bytes.data(), bytes.size()))) { fprintf(stderr, "[sst_all] FAIL ship bytes\n"); return false; }
    PhaseAdd("sst_all", "src", "P2_ship", fidx, _q, flen, 1);
    _q = PhaseNowUs();
    uint8_t st = 0xff; if (!ReadN(dfd, &st, 1) || st != 0) { fprintf(stderr, "[sst_all] FAIL recv ack st=%d\n", st); return false; }
    PhaseAdd("sst_all", "src", "P3a_recv_ack", fidx, _q, flen, 1);   // dst wrote it to HDFS
    fprintf(stderr, "[sst_all] file %zu/%zu shipped %llu bytes (n=%llu), ingesting...\n", fidx, files.size(), (unsigned long long)flen, (unsigned long long)n); fflush(stderr);
    char hi[1]; hi[0] = OP_MIG_INGEST; uint8_t ist = 0xff;    // ingest THIS one now (one-by-one)
    _q = PhaseNowUs();
    if (!WriteN(dfd, hi, 1) || !ReadN(dfd, &ist, 1) || ist != 0) { fprintf(stderr, "[sst_all] FAIL ingest ack ist=%d (file %zu/%zu)\n", ist, fidx, files.size()); return false; }
    PhaseAdd("sst_all", "src", "P3b_ingest", fidx, _q, flen, 1);     // dst IngestExternalFile RTT
    shipped++;
  }
  if (shipped == 0) {                                          // nothing to ship -> empty ack
    char h[1]; h[0] = OP_MIG_INGEST; uint8_t st;
    return WriteN(dfd, h, 1) && ReadN(dfd, &st, 1) && st == 0;
  }
  fprintf(stderr, "[sst_all] shipped %llu file(s) one-by-one (no merge/dedup)\n",
          (unsigned long long)shipped);
  return true;
}

// ===== [write-once shipping 2026-08-19] XFER_SST_MERGED / XFER_SST_ALL_1W =====
// Shared shipper: stream ONE MemEnv-resident external SST to dst as OP_MIG_RECV_SST_DIRECT.
// The file bytes leave RAM straight into the socket in 64MB segments (never a second full-file
// copy — at buffer=unlimited the chunk itself can be 10s of GB). dst writes them ONCE into its
// DB dir and registers in place; the ack means "written + registered".
// [copy rdma 2026-09-24] rs != nullptr = MIG_COPY_TRANSPORT=rdma: the whole body is ShipSstDirectRdma.
static bool ShipSstDirect(rocksdb::Env* memenv, const std::string& mpath, int dfd, int level,
                          uint64_t gsn, const std::string& smallest, const std::string& largest,
                          const char* mech, uint64_t seq, CopyRdmaSession* rs = nullptr) {
  if (rs) return ShipSstDirectRdma(rs, memenv, mpath, dfd, level, gsn, smallest, largest, mech, seq);
  uint64_t flen = 0;
  if (!memenv->GetFileSize(mpath, &flen).ok()) return false;
  char h[21]; h[0] = OP_MIG_RECV_SST_DIRECT;
  int32_t lv = level;
  memcpy(h + 1, &flen, 8); memcpy(h + 9, &lv, 4); memcpy(h + 13, &gsn, 8);
  uint16_t sl = (uint16_t)smallest.size(), ll = (uint16_t)largest.size();
  uint64_t _p = PhaseNowUs();
  if (!WriteN(dfd, h, 21) || !WriteN(dfd, &sl, 2) ||
      (sl && !WriteN(dfd, smallest.data(), sl)) || !WriteN(dfd, &ll, 2) ||
      (ll && !WriteN(dfd, largest.data(), ll)))
    return false;
  std::unique_ptr<rocksdb::SequentialFile> rf;
  rocksdb::EnvOptions eo;
  if (!memenv->NewSequentialFile(mpath, &rf, eo).ok()) return false;
  std::string seg; seg.resize(size_t(64) << 20);
  uint64_t left = flen;
  bool ok = true;
  while (ok && left > 0) {
    size_t want = (size_t)std::min<uint64_t>(left, seg.size());
    rocksdb::Slice out;
    if (!rf->Read(want, &out, &seg[0]).ok() || out.size() == 0) { ok = false; break; }
    if (!WriteN(dfd, out.data(), out.size())) ok = false;
    left -= out.size();
  }
  g_mig_export_bytes.fetch_add(flen, std::memory_order_relaxed);
  PhaseAdd(mech, "src", "P2_ship", seq, _p, flen, 1);
  _p = PhaseNowUs();
  uint8_t st = 1;
  ok = ok && ReadN(dfd, &st, 1) && st == 0;   // ack = dst wrote once + registered
  PhaseAdd(mech, "src", "P3_install_ack", seq, _p, flen, 1);
  return ok;
}

// [sst_copy 2026-10-12] Byte-for-byte streamer of ONE file as OP_MIG_RECV_SST_DIRECT -- the identical wire
// ShipSstDirect emits (the dst handler is untouched: write-once + RegisterExternalFilesInPlace at `level`
// with `gsn`, bounds from the header so the dst never opens the file). Differences from ShipSstDirect, which
// stays byte-identical for sst_all/sst_merged: (a) `env` is explicit -- db->GetEnv() + the live HDFS path for a
// whole-file copy, a MemEnv for the memtable/extract slices (ShipSstDirect's env is a MemEnv by convention
// only; its loop is Env-generic); (b) the summed per-segment read time lands as P1_read (PhaseAddDur) inside
// the P2_ship bracket, so the figure can split "read the live file" from "wire" for a copy whose read and
// send alternate in one loop; (c) every failure prints a line (ShipSstDirect returns false silently on
// GetFileSize / NewSequentialFile). 64 MiB segments: HdfsReadableFile::Read loops to fill (tSize < 2 GiB).
// [sst_copy whole 2026-11-04] `op` = 16 (default: the dst writes + registers, st=0 = installed) or OP_MIG_RECV_SST_DEFER
// (33: the dst only writes and queues the file, st=0 = written; OP 34 registers the set). Same header, same bytes.
static bool ShipFileDirect(rocksdb::Env* env, const std::string& path, int fd, int level, uint64_t gsn,
                           const std::string& smallest, const std::string& largest, const char* mech,
                           uint64_t seq, uint64_t* out_flen, uint8_t op = OP_MIG_RECV_SST_DIRECT) {
  uint64_t flen = 0;
  rocksdb::Status s = env->GetFileSize(path, &flen);
  if (!s.ok() || flen == 0) {
    fprintf(stderr, "[%s] ABORT GetFileSize %s: %s (flen=%llu)\n", mech, path.c_str(),
            s.ToString().c_str(), (unsigned long long)flen);
    return false;
  }
  char h[21]; h[0] = (char)op;
  int32_t lv = level;
  memcpy(h + 1, &flen, 8); memcpy(h + 9, &lv, 4); memcpy(h + 13, &gsn, 8);
  uint16_t sl = (uint16_t)smallest.size(), ll = (uint16_t)largest.size();
  const uint64_t _p = PhaseNowUs();
  if (!WriteN(fd, h, 21) || !WriteN(fd, &sl, 2) || (sl && !WriteN(fd, smallest.data(), sl)) ||
      !WriteN(fd, &ll, 2) || (ll && !WriteN(fd, largest.data(), ll))) {
    fprintf(stderr, "[%s] ABORT OP %d header write for %s\n", mech, (int)op, path.c_str());
    return false;
  }
  std::unique_ptr<rocksdb::SequentialFile> rf;
  rocksdb::EnvOptions eo;
  s = env->NewSequentialFile(path, &rf, eo);
  if (!s.ok()) {
    fprintf(stderr, "[%s] ABORT NewSequentialFile %s: %s\n", mech, path.c_str(), s.ToString().c_str());
    return false;
  }
  std::string seg; seg.resize(size_t(64) << 20);
  uint64_t left = flen, read_us = 0, nseg = 0;
  bool ok = true; std::string why;
  while (ok && left > 0) {
    const size_t want = (size_t)std::min<uint64_t>(left, seg.size());
    rocksdb::Slice out;
    const uint64_t _r = PhaseNowUs();
    s = rf->Read(want, &out, &seg[0]);
    read_us += PhaseNowUs() - _r; nseg++;
    if (!s.ok() || out.size() == 0) { ok = false; why = "read: " + (s.ok() ? std::string("0 bytes") : s.ToString()); break; }
    if (!WriteN(fd, out.data(), out.size())) { ok = false; why = "socket write"; break; }
    left -= out.size();
  }
  g_mig_export_bytes.fetch_add(flen - left, std::memory_order_relaxed);
  PhaseAddDur(mech, "src", "P1_read", seq, _p, read_us, flen - left, nseg);
  PhaseAdd(mech, "src", "P2_ship", seq, _p, flen, 1);
  if (!ok) {
    fprintf(stderr, "[%s] ABORT stream %s after %llu/%llu bytes: %s\n", mech, path.c_str(),
            (unsigned long long)(flen - left), (unsigned long long)flen, why.c_str());
    return false;
  }
  const uint64_t _a = PhaseNowUs();
  uint8_t st = 1;
  ok = ReadN(fd, &st, 1) && st == 0;   // ack = dst wrote once + registered (OP 33: wrote once + queued)
  PhaseAdd(mech, "src", "P3_install_ack", seq, _a, flen, 1);
  if (!ok)
    fprintf(stderr, "[%s] ABORT install ack for %s (L%d gsn=%llu): st=%d -- see the dst's "
                    "'[sst_direct] register(' line\n", mech, path.c_str(), level, (unsigned long long)gsn, (int)st);
  if (out_flen) *out_flen = flen;
  return ok;
}

// src-side MERGED-CHUNK export (XFER_SST_MERGED, design 2026-08-19): ONE merged snapshot
// scan (dedup'd, newest version per key) cut into KEY-DISJOINT chunks of <= buffer_kb each.
// Chunks build in a MemEnv (RAM: no HDFS write, no readback) and install at dst with exactly one
// storage write + register. buffer_kb==0 => unlimited => single chunk = write-once XFER_SST.
// Disjoint chunks carry NO duplicate keys across chunks, so they ALL share gsn_base (fetched from
// dst right here — no coordinator involvement) and sit together at L1 (dst's [lo,hi) is empty).
// Peak memory = one chunk on each side.
static bool ExportSstMerged(rocksdb::DB* db, int dfd, const MigGroup& g, uint32_t buffer_kb,
                            CopyRdmaSession* rs = nullptr) {   // [copy rdma 2026-09-24] forwarded to ShipSstDirect
  if (!g.is_range) return false;  // keyrange only (like sst/sst_all)
  uint64_t gsn_base = 0;
  { char h[1]; h[0] = OP_MIG_GETSEQ;
    if (!WriteN(dfd, h, 1) || !ReadN(dfd, &gsn_base, 8)) return false; }
  if (rs) CopyRdmaMarkTransport("sst_merged");   // [copy rdma 2026-09-24] marker row (items=1), rdma only; the gate keys on it
  std::unique_ptr<rocksdb::Env> memenv(rocksdb::NewMemEnv(rocksdb::Env::Default()));
  rocksdb::Options sstopt; sstopt.env = memenv.get();
  rocksdb::ReadOptions ro;
  const rocksdb::Snapshot* snap = MigSnapshot(db);
  ro.snapshot = snap;
  std::string hik = EncKey(g.hi);
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro));
  it->Seek(EncKey(g.lo));
  const uint64_t cap = buffer_kb ? ((uint64_t)buffer_kb << 10) : UINT64_MAX;
  uint64_t chunk_i = 0;
  bool ok = true;
  while (ok && it->Valid() && it->key().compare(hik) < 0) {
    std::string mpath = "/migmerged_" + std::to_string((unsigned long long)chunk_i) + ".sst";
    rocksdb::SstFileWriter w(rocksdb::EnvOptions(), sstopt);
    if (!w.Open(mpath).ok()) { ok = false; break; }
    std::string smallest = it->key().ToString(), largest;
    uint64_t n = 0, acc = 0;
    uint64_t _p = PhaseNowUs();
    while (it->Valid() && it->key().compare(hik) < 0) {
      if (!w.Put(it->key(), it->value()).ok()) { ok = false; break; }
      largest = it->key().ToString();
      acc += it->key().size() + it->value().size();
      n++;
      it->Next();
      if (acc >= cap) break;   // chunk full -> ship it; iterator already on the next key
    }
    if (!ok || n == 0) { w.Finish(); break; }
    if (!w.Finish().ok()) { ok = false; break; }
    g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
    PhaseAdd("sst_merged", "src", "P1_build_mem", chunk_i, _p, acc, n);
    ok = ShipSstDirect(memenv.get(), mpath, dfd, /*level=*/1, gsn_base, smallest, largest,
                       "sst_merged", chunk_i, rs);
    memenv->DeleteFile(mpath).PermitUncheckedError();
    chunk_i++;
  }
  db->ReleaseSnapshot(snap);
  fprintf(stderr, "[sst_merged] shipped %llu key-disjoint chunk(s), buffer_kb=%u, ok=%d\n",
          (unsigned long long)chunk_i, buffer_kb, (int)ok);
  if (rs && ok) CopyRdmaSstMergedSummary(rs, chunk_i);   // [copy rdma fix F5 2026-09-24] countable summary
  return ok;
}

// src-side WRITE-ONCE per-file export (XFER_SST_ALL_1W): sst_all semantics — every overlapping
// live SST's [lo,hi) slice ships as its own file, NO merge/dedup (duplicate versions travel) —
// but with the redundant I/O removed: slices build in a MemEnv and install at dst with one write
// + register. Version order across overlapping slices is kept by INCREASING GSNs (oldest file
// lowest), mirroring ingest order in the legacy path; slices overlap each other so they register
// at L0 (the only level that allows overlap; relink's L0-share is the precedent).
static bool ExportSstAllOnce(rocksdb::DB* db, int dfd, const MigGroup& g,
                             CopyRdmaSession* rs = nullptr) {   // [copy rdma 2026-09-24] forwarded to ShipSstDirect
  if (!g.is_range) return false;
  std::string lo_k = EncKey(g.lo), hi_k = EncKey(g.hi);
  uint64_t gsn_base = 0;
  { char h[1]; h[0] = OP_MIG_GETSEQ;
    if (!WriteN(dfd, h, 1) || !ReadN(dfd, &gsn_base, 8)) return false; }
  uint64_t _p = PhaseNowUs();
  rocksdb::Status pin_status = db->DisableFileDeletions();
  if (!pin_status.ok()) {
    fprintf(stderr, "[sst_all_1w] ABORT pin file deletions: %s\n", pin_status.ToString().c_str());
    return false;
  }
  struct ReEnableDel1W {
    rocksdb::DB* d;
    // [multi-mig 2026-08-26] NoFullScan — see ReEnableDelAll.
    ~ReEnableDel1W() { RootDB(d)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError(); }
  } reenable_del_1w{db};
  PhaseAdd("sst_all", "src", "P0_pin_deletions", 0, _p, 0, 0);
  if (rs) CopyRdmaMarkTransport("sst_all");   // [copy rdma 2026-09-24] marker row (items=1), rdma only; both paths
  std::unique_ptr<rocksdb::Env> memenv(rocksdb::NewMemEnv(rocksdb::Env::Default()));
  rocksdb::Options memopt; memopt.env = memenv.get();
  rocksdb::Options srcopt; srcopt.env = db->GetEnv();
  // ★[memtable share 2026-08-19] a FILE-granularity mechanism ships zero memtable data — the
  // group's unflushed keys would silently NOT migrate (the wo_1 smoke shipped 0 files because the
  // whole 32MB dataset sat inside the 1GB write buffer; legacy sst_all has the same hole and is
  // kept as-is for reproduction). Same cure as relink §14: extract the group's memtable-tier keys
  // into one extra SST (in the MemEnv) and ship it with the HIGHEST gsn (= base, newest — it holds
  // the newest versions by construction). Extracted BEFORE the metadata scan so a concurrent flush
  // can only double-cover a key, never drop it.
  std::string mem_small, mem_large;
  uint64_t mem_keys = 0, mem_acc = 0;
  const std::string mem_path = "/migall1w_mem.sst";
  {
    rocksdb::ReadOptions mro; mro.read_tier = rocksdb::kMemtableTier; mro.fill_cache = false;
    const rocksdb::Snapshot* msnap = MigSnapshot(db); mro.snapshot = msnap;
    rocksdb::SstFileWriter mw(rocksdb::EnvOptions(), memopt);
    uint64_t _m = PhaseNowUs();
    rocksdb::Status ms = mw.Open(mem_path);
    if (ms.ok()) {
      std::unique_ptr<rocksdb::Iterator> mit(db->NewIterator(mro));
      for (mit->Seek(lo_k); mit->Valid() && mit->key().compare(hi_k) < 0; mit->Next()) {
        ms = mw.Put(mit->key(), mit->value());
        if (!ms.ok()) break;
        if (mem_keys == 0) mem_small = mit->key().ToString();
        mem_large = mit->key().ToString();
        mem_keys++; mem_acc += mit->key().size() + mit->value().size();
      }
      if (ms.ok()) ms = mit->status();
    }
    db->ReleaseSnapshot(msnap);
    // Finish rejects empty SSTs; the writer destructor abandons an empty builder.
    if (ms.ok() && mem_keys > 0) ms = mw.Finish();
    if (!ms.ok()) {
      fprintf(stderr, "[sst_all_1w] ABORT memtable extract: %s\n", ms.ToString().c_str());
      return false;
    }
    g_mig_export_keys.fetch_add(mem_keys, std::memory_order_relaxed);
    PhaseAdd("sst_all", "src", "P1_memtable_extract", 0, _m, mem_acc, mem_keys);
  }
  // Capture files AFTER the memtable tier. If a flush moves keys between the two
  // reads, the iterator above or this file list covers them (possibly both).
  // Capturing files first lets a completed flush disappear from both views.
  _p = PhaseNowUs();
  uint64_t _nall = 0;
  rocksdb::ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  struct SF {
    uint64_t num;
    std::string path;
  };
  std::vector<SF> files;
  for (const auto& L : meta.levels)
    for (const auto& f : L.files) {
      _nall++;
      if (f.smallestkey < hi_k && f.largestkey >= lo_k)
        files.push_back({f.file_number, g_db_path + f.name});
    }
  std::sort(files.begin(), files.end(),
            [](const SF& a, const SF& b) { return a.num < b.num; });  // oldest first (GSN order)
  PhaseAdd("sst_all", "src", "P0_plan_meta", 0, _p, 0, _nall);
  fprintf(stderr, "[sst_all_1w] %zu overlapping SST(s) in [%llu,%llu), gsn_base=%llu\n",
          files.size(), (unsigned long long)g.lo, (unsigned long long)g.hi,
          (unsigned long long)gsn_base);
  size_t shipped_files = 0;
  if (g_sst_pipeline_depth <= 0) {
    // depth=0: extract i -> ship i -> wait install ack i -> extract i+1.
    size_t fidx = 0;
    for (const auto& sf : files) {
      uint64_t _o = PhaseNowUs();
      rocksdb::SstFileReader r(srcopt);
      rocksdb::Status es = r.Open(sf.path);
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT open %s: %s\n", sf.path.c_str(), es.ToString().c_str());
        return false;
      }
      std::string mpath = "/migall1w_" + std::to_string((unsigned long long)fidx) + ".sst";
      rocksdb::SstFileWriter w(rocksdb::EnvOptions(), memopt);
      es = w.Open(mpath);
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT writer open %s: %s\n", mpath.c_str(),
                es.ToString().c_str());
        return false;
      }
      PhaseAdd("sst_all", "src", "P1_open", fidx, _o, 0, 1);
      rocksdb::ReadOptions rro;
      rro.fill_cache = false;
      std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
      std::string smallest, largest;
      uint64_t n = 0, acc = 0;
      uint64_t _q = PhaseNowUs();
      for (it->Seek(lo_k); it->Valid() && it->key().compare(hi_k) < 0; it->Next()) {
        es = w.Put(it->key(), it->value());
        if (!es.ok()) break;
        if (n == 0) smallest = it->key().ToString();
        largest = it->key().ToString();
        n++;
        acc += it->key().size() + it->value().size();
      }
      if (es.ok()) es = it->status();
      if (es.ok() && n > 0) es = w.Finish();
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT extract %s: %s\n", sf.path.c_str(),
                es.ToString().c_str());
        return false;
      }
      if (n == 0) {
        PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, 0, 0);
        fidx++;
        continue;
      }
      g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
      PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, acc, n);
      // oldest file lowest GSN, newest file = base-1 (base itself is reserved for the memtable
      // slice, which holds strictly newer versions): gsn = base - (N - idx)
      uint64_t off = (uint64_t)(files.size() - fidx);
      uint64_t gsn = gsn_base > off ? gsn_base - off : 0;
      if (!ShipSstDirect(memenv.get(), mpath, dfd, /*level=*/0, gsn, smallest, largest, "sst_all",
                         fidx, rs))
        return false;
      shipped_files++;
      memenv->DeleteFile(mpath).PermitUncheckedError();
      fidx++;
    }
  } else {
    // [sst_all pipeline 2026-09-18] depth=N>0: extract/ship pipeline. ONE producer thread runs the
    // exact extract steps above (own SstFileReader + SstFileWriter per file, same PhaseAdd rows and
    // fidx numbering, same error aborts / 0-key skips) and pushes finished MemEnv slices into a
    // bounded queue (capacity N); THIS thread (the export conn) pops them in file order and runs
    // ShipSstDirect (P2_ship + P3_install_ack, blocking on the dst ack) + DeleteFile. So file i+1's
    // extract (src HDFS read + SST build) overlaps file i's ship + dst write-once + register.
    // Thread ownership: producer = db reads via SstFileReader (its own handle), its writer, memenv;
    // consumer = memenv (thread-safe) + dfd only. ReEnableDel1W stays on this thread (deletions are
    // pinned until we return, exactly as in the serial path). GSN assignment is unchanged (oldest
    // lowest, computed from fidx), and ship order == file order, so version order at dst is the
    // same.
    const int depth = g_sst_pipeline_depth;
    {
      uint64_t _p0 = PhaseNowUs();
      PhaseAdd("sst_all", "src", "P0_pipeline_depth", 0, _p0, 0, (uint64_t)depth);
    }
  fprintf(stderr, "[sst_all_1w] pipelined export: depth=%d (extract file i+1..i+%d while dst installs file i)\n",
          depth, depth);
  struct Slice { size_t fidx; std::string mpath; uint64_t gsn; std::string smallest, largest; };
  std::mutex qmu; std::condition_variable qcv;
  std::deque<Slice> q;
  bool stop_flag = false;   // set by consumer on ship failure / by producer on extract failure
  bool done_flag = false;   // producer finished (normally or aborted)
  bool prod_err = false;    // reader, iterator, or writer failed (serial path: return false)
  rocksdb::Env* const menv = memenv.get();
  std::thread producer([&]() {
    size_t fidx = 0;
    for (const auto& sf : files) {
      { std::lock_guard<std::mutex> lk(qmu); if (stop_flag) break; }
      uint64_t _o = PhaseNowUs();
      rocksdb::SstFileReader r(srcopt);
      rocksdb::Status es = r.Open(sf.path);
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT open %s: %s\n", sf.path.c_str(), es.ToString().c_str());
        std::lock_guard<std::mutex> lk(qmu);
        prod_err = true;
        break;
      }
      std::string mpath = "/migall1w_" + std::to_string((unsigned long long)fidx) + ".sst";
      rocksdb::SstFileWriter w(rocksdb::EnvOptions(), memopt);
      es = w.Open(mpath);
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT writer open %s: %s\n", mpath.c_str(),
                es.ToString().c_str());
        std::lock_guard<std::mutex> lk(qmu);
        prod_err = true;
        break;
      }
      PhaseAdd("sst_all", "src", "P1_open", fidx, _o, 0, 1);
      rocksdb::ReadOptions rro; rro.fill_cache = false;
      std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
      std::string smallest, largest;
      uint64_t n = 0, acc = 0;
      uint64_t _q = PhaseNowUs();
      for (it->Seek(lo_k); it->Valid() && it->key().compare(hi_k) < 0; it->Next()) {
        es = w.Put(it->key(), it->value());
        if (!es.ok()) break;
        if (n == 0) smallest = it->key().ToString();
        largest = it->key().ToString();
        n++; acc += it->key().size() + it->value().size();
      }
      if (es.ok()) es = it->status();
      if (es.ok() && n > 0) es = w.Finish();
      if (!es.ok()) {
        fprintf(stderr, "[sst_all_1w] ABORT extract %s: %s\n", sf.path.c_str(),
                es.ToString().c_str());
        menv->DeleteFile(mpath).PermitUncheckedError();
        std::lock_guard<std::mutex> lk(qmu);
        prod_err = true;
        break;
      }
      if (n == 0) {
        PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, 0, 0);
        fidx++;
        continue;
      }
      g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
      PhaseAdd("sst_all", "src", "P1_extract", fidx, _q, acc, n);
      // oldest file lowest GSN, newest file = base-1 (base itself is reserved for the memtable
      // slice, which holds strictly newer versions): gsn = base - (N - idx)
      uint64_t off = (uint64_t)(files.size() - fidx);
      uint64_t gsn = gsn_base > off ? gsn_base - off : 0;
      {
        std::unique_lock<std::mutex> lk(qmu);
        qcv.wait(lk, [&] { return stop_flag || q.size() < (size_t)depth; });  // bounded: block while full
        if (stop_flag) { lk.unlock(); menv->DeleteFile(mpath).PermitUncheckedError(); break; }
        q.push_back(Slice{fidx, mpath, gsn, smallest, largest});
      }
      qcv.notify_all();
      fidx++;
    }
    { std::lock_guard<std::mutex> lk(qmu); done_flag = true; if (prod_err) stop_flag = true; }
    qcv.notify_all();
  });
  bool ship_ok = true;
  for (;;) {
    Slice s;
    {
      std::unique_lock<std::mutex> lk(qmu);
      qcv.wait(lk, [&] { return stop_flag || !q.empty() || done_flag; });
      if (stop_flag || q.empty()) break;   // aborted, or producer done and everything shipped
      s = std::move(q.front()); q.pop_front();
    }
    qcv.notify_all();   // a slot freed -> producer may extract the next file
    if (!ShipSstDirect(menv, s.mpath, dfd, /*level=*/0, s.gsn, s.smallest, s.largest,
                       "sst_all", s.fidx, rs)) {
      ship_ok = false;
      menv->DeleteFile(s.mpath).PermitUncheckedError();
      { std::lock_guard<std::mutex> lk(qmu); stop_flag = true; }
      qcv.notify_all();
      break;
    }
    shipped_files++;
    menv->DeleteFile(s.mpath).PermitUncheckedError();
  }
  producer.join();   // exits promptly: checks stop_flag per file and while blocked on a full queue
  for (const auto& s : q) menv->DeleteFile(s.mpath).PermitUncheckedError();  // abort path leftovers
  q.clear();
  if (!ship_ok || prod_err) return false;
  }
  // memtable slice ships LAST with gsn = base (highest: it carries the newest versions of any
  // key that also lives in the file slices below it).
  if (mem_keys > 0) {
    if (!ShipSstDirect(memenv.get(), mem_path, dfd, /*level=*/0, gsn_base, mem_small, mem_large,
                       "sst_all", files.size(), rs))
      return false;
    memenv->DeleteFile(mem_path).PermitUncheckedError();
  }
  if (rs) {   // [copy rdma 2026-09-24] the rdma variant carries transport=rdma + the session sums
    CopyRdmaSstAllSummary(rs, shipped_files, mem_keys, /*skipped_open=*/0);
  } else {
  fprintf(stderr, "[sst_all_1w] shipped %zu file slice(s) + %s memtable slice (%llu keys), "
                  "write-once install\n",
          files.size(), mem_keys ? "1" : "0", (unsigned long long)mem_keys);
  }
  return true;
}

// ===== [sst_copy 2026-10-12] XFER_SST_COPY (=6, transfer=sst_copy, harness G8): copy-and-register =====
// WHAT: the paper's SST-shipping baseline as a TRUE file copy. Every live SST overlapping [lo,hi) is streamed
// byte-for-byte (OP_MIG_RECV_SST_DIRECT, the wire ShipSstDirect emits) to the dst, which writes it ONCE into
// its own DB dir and RegisterExternalFilesInPlace()s it at the ORIGINAL level with a GSN -- the rename-mode
// relink baseline (mv-OMG) with its hdfsRename replaced by a byte copy. Re-encoded as [lo,hi) slices are only
//   (a) the memtable tier (sst_all_1w's block: kMemtableTier walk -> one MemEnv SST, shipped LAST at gsn_base),
//   (b) a straddling L0 set (any overlapping L0 not wholly inside [lo,hi): ALL overlapping L0 merged newest-first
//       into ONE MemEnv SST, R = 1 -- rename mode's copy-extract; the src keeps its L0), and
//   (c) a straddling L1+ file (aligned=0 cells: the boundary file at lo / hi of a level) -> its [lo,hi) slice
//       exactly as sst_all_1w extracts it, registered at the file's ORIGINAL level with that level's GSN.
// GSN layout = relink's (common/gsn_window.h): memtable slice = base; L0 item j (newest first, largest_seqno
// desc) = base-(1+j); every L1+ item of level l = base-(R+l). The window is self-provisioned from the dst with
// OP_MIG_GETSEQ_RELINK on the data conn (sst_all self-provisions OP 10 the same way): nothing shares a seqno
// with dst data, an empty dst works, SlotsNeeded = 1 + R + deepest_level, LayoutFits aborts BEFORE any byte ships.
// SHIP ORDER = bottom-up (deepest level first, L0 next, memtable last), one barrier per level: the dst's
// background compaction keeps running inside the window (InstallSuperVersionAndScheduleWork after every
// register; GSN inputs compact LOCALLY, compaction_service_job.cc) and a compaction out of level l writes its
// outputs at l+1 -- registering l+1 completely before the first level-l file guarantees no output can overlap a
// not-yet-registered copy (VersionBuilder's L1+ no-overlap check would fail that later register = st=1). The L0
// batch ships OLDEST-FIRST on one stream (GSN rising toward base): an L0->L1 compaction of already-registered
// files can then only move OLDER versions below, never bury a newer one under a later-registered older file.
// --mig_copy_streams=N (default 1 = everything on dfd, serial): N-1 extra data conns to dhost:dport, the items
// of one level batch handed to N threads (atomic index), barrier per batch. Safe because GSNs are precomputed,
// registration order inside an L1+ level is irrelevant (key-disjoint files sharing one GSN; the L0 batch is
// always serial oldest-first, see above), the dst OP 16 handler is per-connection with globally unique
// migdirect_<n> names (g_mig_seq), the engine serialises RegisterExternalFilesInPlace callers (db mutex +
// manifest writer queue), and no reader can observe a partial state (stopgo scope=all parks every client op;
// SETOWN(1) follows the export ack; the PREPARE pin retains every registered key).
// ISOLATION: reachable only through transfer byte 6. ShipSstDirect / ExportSstAllOnce / the dst OP 16 handler
// are untouched; g_sst_pipeline_depth is NOT read here. No rdma form (tcp). No Storage-CP in G8 cells.
// PRECONDITION shared with rename mode / the OP 23 block: workloads without user deletes (the slices use
// SstFileReader's user iterator, which hides tombstones); a whole-file byte copy carries tombstones as-is.

struct SstCopyItem {
  enum Kind : uint8_t { kWhole = 0, kSliceL1p = 1, kPrebuilt = 2 };   // kPrebuilt = L0 extract (menvs[0])
  Kind kind = kWhole;
  int level = 0;                     // ORIGINAL level; 0 for L0 items
  uint64_t num = 0, lseq = 0;        // file number / largest_seqno (L0 newest-first order key)
  uint64_t size = 0;                 // GetColumnFamilyMetaData size (whole) or the built slice's size
  std::string path;                  // kWhole/kSliceL1p: live path (external_path if set); kPrebuilt: MemEnv path
  std::string smallest, largest;     // user keys
  bool wholly_in = false;
  uint64_t gsn = 0, fidx = 0;        // assigned by the layout step, before any byte ships
};

#ifdef MIGAGENT_LIB
// [migagent 2026-10-21] Tombstone-carrying [lo,hi) merge of 1..N SSTs (library mode only). The user iterator the
// copy-extracts use hides deletions, so a key DELETED in a newer L0 file whose older version lives in a handed-off or
// copied L1+ file came back at the destination (CAB Q23 commits delete rows: the deleted originals reappeared on 54).
// Reads raw entries through SstFileReader::NewRawIterator (fork, 2026-10-21), keeps the NEWEST version (largest
// seqno) per user key over all inputs and yields a Put or a Delete per key. Merge / blob / entity entries abort
// (MyRocks' data CF writes none). Range tombstones are not in the iterator (MyRocks keeps DeleteRange out of its
// data CF). Vanilla (KV) builds never reach this: every caller is gated on g_migagent_lib.
struct MigRawEntry { uint64_t seq = 0; bool del = false; std::string value; };
static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "internal-key footer decoded as little-endian fixed64");
static bool MigagentMergeRaw(rocksdb::Env* env, const std::vector<std::string>& inputs, const std::string& lo_k,
                             const std::string& hi_k, std::map<std::string, MigRawEntry>* out, uint64_t* seen,
                             std::string* why) {
  rocksdb::Options sstopt; sstopt.env = env;   // live files on the DB's env; default BytewiseComparator == the DB's
  for (const auto& p : inputs) {
    rocksdb::SstFileReader r(sstopt);
    const rocksdb::Status os = r.Open(p);
    if (!os.ok()) { *why = "SstFileReader open " + p + ": " + os.ToString(); return false; }
    rocksdb::ReadOptions rro; rro.fill_cache = false;
    std::unique_ptr<rocksdb::Iterator> it = r.NewRawIterator(rro);
    if (!it) { *why = "no raw iterator for " + p; return false; }
    for (it->Seek(lo_k); it->Valid(); it->Next()) {
      const rocksdb::Slice ik = it->key();
      if (ik.size() < 8) { *why = "short internal key in " + p; return false; }
      const rocksdb::Slice uk(ik.data(), ik.size() - 8);
      if (uk.compare(hi_k) >= 0) break;
      uint64_t packed; memcpy(&packed, ik.data() + ik.size() - 8, 8);
      const uint64_t seq = packed >> 8; const unsigned type = packed & 0xff;
      bool del;
      switch (type) {
        case 0x1: del = false; break;                       // kTypeValue
        case 0x0: case 0x7: case 0x14: del = true; break;   // kTypeDeletion, kTypeSingleDeletion, kTypeDeletionWithTimestamp
        default: *why = "unsupported entry type " + std::to_string(type) + " in " + p + " (merge/blob/entity)"; return false;
      }
      (*seen)++;
      auto ins = out->try_emplace(uk.ToString());
      MigRawEntry& e = ins.first->second;
      if (ins.second || seq > e.seq) { e.seq = seq; e.del = del; e.value = del ? std::string() : it->value().ToString(); }
    }
    if (!it->status().ok()) { *why = "raw iterator over " + p + ": " + it->status().ToString(); return false; }
  }
  return true;
}
#endif
// The sst_all_1w memtable-tier block (ExportSstAllOnce) as a function, mech parameterised: [lo,hi) keys of the
// write buffer under MigSnapshot (kMemtableTier) -> ONE SstFileWriter file in memopt.env (a MemEnv). Row
// <mech>/src/P1_memtable_extract. *keys == 0 => no file written. ExportSstAllOnce itself is NOT touched.
static bool SstCopyExtractMemtable(rocksdb::DB* db, const rocksdb::Options& memopt, const std::string& lo_k,
                                   const std::string& hi_k, const std::string& mpath, const char* mech,
                                   std::string* small, std::string* large, uint64_t* keys) {
  rocksdb::ReadOptions mro; mro.read_tier = rocksdb::kMemtableTier; mro.fill_cache = false;
  const rocksdb::Snapshot* msnap = MigSnapshot(db); mro.snapshot = msnap;
  rocksdb::SstFileWriter mw(rocksdb::EnvOptions(), memopt);
  const uint64_t _m = PhaseNowUs();
  uint64_t n = 0, acc = 0;
  rocksdb::Status ms = mw.Open(mpath);
  if (ms.ok()) {
    std::unique_ptr<rocksdb::Iterator> mit(db->NewIterator(mro));
    for (mit->Seek(lo_k); mit->Valid() && mit->key().compare(hi_k) < 0; mit->Next()) {
      ms = mw.Put(mit->key(), mit->value());
      if (!ms.ok()) break;
      if (n == 0) *small = mit->key().ToString();
      *large = mit->key().ToString();
      n++; acc += mit->key().size() + mit->value().size();
    }
    if (ms.ok()) ms = mit->status();
  }
  db->ReleaseSnapshot(msnap);
  if (ms.ok() && n > 0) ms = mw.Finish();   // Finish rejects empty SSTs; the destructor abandons an empty builder
  if (!ms.ok()) { fprintf(stderr, "[%s] ABORT memtable extract: %s\n", mech, ms.ToString().c_str()); return false; }
  g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
  PhaseAdd(mech, "src", "P1_memtable_extract", 0, _m, acc, n);
  *keys = n;
  return true;
}

// The [lo,hi) slice of 1..N live SSTs as ONE SstFileWriter file in memopt.env (a MemEnv).
//   N == 1: sst_all_1w's per-file extract (SstFileReader user iterator -> Put in iterator order; no map).
//   N  > 1: rename mode's L0 copy-extract (inputs NEWEST FIRST; std::map emplace keeps the first = newest).
// Any open / iterator / writer error => false (the caller ABORTs: a86699d's `continue` past an unopenable file
// is exactly the silent loss this avoids). *keys == 0 => nothing written (bounds-only overlap), caller skips.
static bool SstCopyExtractSlice(rocksdb::DB* db, const rocksdb::Options& memopt,
                                const std::vector<std::string>& inputs_newest_first,
                                const std::string& lo_k, const std::string& hi_k, const std::string& mpath,
                                const char* mech, const char* phase, uint64_t seq,
                                std::string* small, std::string* large, uint64_t* keys, uint64_t* bytes) {
  rocksdb::Options srcopt; srcopt.env = db->GetEnv();   // live files (HDFS); default BytewiseComparator == the DB's
  rocksdb::SstFileWriter w(rocksdb::EnvOptions(), memopt);
  const uint64_t _q = PhaseNowUs();
  rocksdb::Status s = w.Open(mpath);
  if (!s.ok()) { fprintf(stderr, "[%s] ABORT writer open %s: %s\n", mech, mpath.c_str(), s.ToString().c_str()); return false; }
  uint64_t n = 0;
  auto put = [&](const rocksdb::Slice& k, const rocksdb::Slice& v) -> bool {
    s = w.Put(k, v);
    if (!s.ok()) return false;
    if (n == 0) *small = k.ToString();
    *large = k.ToString();
    n++;
    return true;
  };
#ifdef MIGAGENT_LIB
  if (g_migagent_lib) {   // [migagent 2026-10-21] tombstone-carrying merge, 1..N inputs (MigagentMergeRaw)
    std::map<std::string, MigRawEntry> raw; uint64_t seen = 0, dels = 0; std::string why;
    if (!MigagentMergeRaw(db->GetEnv(), inputs_newest_first, lo_k, hi_k, &raw, &seen, &why)) {
      fprintf(stderr, "[%s] ABORT raw extract: %s\n", mech, why.c_str()); return false;
    }
    for (const auto& kv : raw) {   // map order == bytewise == writer order
      s = kv.second.del ? w.Delete(kv.first) : w.Put(kv.first, kv.second.value);
      if (!s.ok()) break;
      if (n == 0) *small = kv.first;
      *large = kv.first;
      n++; if (kv.second.del) dels++;
    }
    if (dels) fprintf(stderr, "[%s] raw extract %s: %llu keys of which %llu deletions carried (%llu entries read)\n",
                      mech, mpath.c_str(), (unsigned long long)n, (unsigned long long)dels, (unsigned long long)seen);
  } else
#endif
  if (inputs_newest_first.size() == 1) {
    rocksdb::SstFileReader r(srcopt);
    s = r.Open(inputs_newest_first[0]);
    if (!s.ok()) { fprintf(stderr, "[%s] ABORT open %s: %s\n", mech, inputs_newest_first[0].c_str(), s.ToString().c_str()); return false; }
    rocksdb::ReadOptions rro; rro.fill_cache = false;
    std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
    for (it->Seek(lo_k); it->Valid() && it->key().compare(hi_k) < 0; it->Next())
      if (!put(it->key(), it->value())) break;
    if (s.ok()) s = it->status();
  } else {
    std::map<std::string, std::string> latest;   // user key -> value; emplace keeps the first = newest
    for (const auto& p : inputs_newest_first) {
      rocksdb::SstFileReader r(srcopt);
      s = r.Open(p);
      if (!s.ok()) { fprintf(stderr, "[%s] ABORT open %s: %s\n", mech, p.c_str(), s.ToString().c_str()); return false; }
      rocksdb::ReadOptions rro; rro.fill_cache = false;
      std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
      for (it->Seek(lo_k); it->Valid() && it->key().compare(hi_k) < 0; it->Next())
        latest.emplace(it->key().ToString(), it->value().ToString());
      if (!it->status().ok()) { fprintf(stderr, "[%s] ABORT iterator %s: %s\n", mech, p.c_str(), it->status().ToString().c_str()); return false; }
    }
    for (const auto& kv : latest) if (!put(kv.first, kv.second)) break;   // map order == bytewise == writer order
  }
  rocksdb::ExternalSstFileInfo info;
  if (s.ok() && n > 0) s = w.Finish(&info);
  if (!s.ok()) { fprintf(stderr, "[%s] ABORT extract -> %s: %s\n", mech, mpath.c_str(), s.ToString().c_str()); return false; }
  if (n > 0 && info.num_entries != 0 && info.num_entries != n) {
    fprintf(stderr, "[%s] ABORT extract -> %s: key count mismatch (written=%llu file_entries=%llu)\n", mech,
            mpath.c_str(), (unsigned long long)n, (unsigned long long)info.num_entries);
    memopt.env->DeleteFile(mpath).PermitUncheckedError();
    return false;
  }
  g_mig_export_keys.fetch_add(n, std::memory_order_relaxed);
  PhaseAdd(mech, "src", phase, seq, _q, n ? info.file_size : 0, n);
  *keys = n; *bytes = n ? info.file_size : 0;
  return true;
}

static bool ExportSstCopy(rocksdb::DB* db, int dfd, const MigGroup& g, const std::string& dhost, int dport,
                          uint64_t pre_base = 0, uint64_t pre_window_lo = 0) {   // [double-read copies] window reserved by the coordinator before the arm
  if (!g.is_range) { fprintf(stderr, "[sst_copy] ABORT: keyrange groups only\n"); return false; }
  const std::string lo_k = EncKey(g.lo), hi_k = EncKey(g.hi);
  const int streams = std::max(1, g_mig_copy_streams);
  // (1) GSN window from the dst: OP_MIG_GETSEQ_RELINK on the data conn (handler on any conn, never gated).
  //     [sst_copy L0 dump 2026-10-30] in L0 mode the window is reserved AFTER the plan (below step 7), sized to the unit
  //     count with OP_MIG_GETSEQ_RELINK_N, because every unit takes a slot of its own there.
  uint64_t _p = PhaseNowUs();
  uint64_t gsn_base = 0, gsn_window_lo = 0;
  auto reserve_window = [&](uint64_t want_slots) -> bool {   // want_slots == 0: the dst's own W (OP 28, unchanged)
    const uint64_t _r = PhaseNowUs();
    if (pre_base != 0) {   // [double-read copies 2026-10-30] XFER_SST_COPY_DR: the coordinator reserved the window BEFORE the arm
      gsn_base = pre_base; gsn_window_lo = pre_window_lo;
      if (!gsn_window::BaseWindowValid(gsn_base, gsn_window_lo)) {
        fprintf(stderr, "[sst_copy] ABORT coordinator window invalid (base=%llu window_lo=%llu)\n",
                (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);
        return false;
      }
      if (want_slots > 1 && gsn_window::SlotsAvailable(gsn_base, gsn_window_lo) < want_slots - 1) {
        fprintf(stderr, "[sst_copy] ABORT coordinator window too small for the L0 dump: %llu slot(s) at/below base, need %llu\n",
                (unsigned long long)gsn_window::SlotsAvailable(gsn_base, gsn_window_lo), (unsigned long long)(want_slots - 1));
        return false;
      }
      fprintf(stderr, "[sst_copy] GSN window from the coordinator (double-read copy): base=%llu window_lo=%llu\n",
              (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);
      PhaseAdd("sst_copy", "src", "P0_getseq", 0, _r, 0, 0);
      return true;
    }
    char h[9]; size_t hl = 1; uint64_t reply[2] = {0, 0};
    if (want_slots == 0) { h[0] = OP_MIG_GETSEQ_RELINK; }
    else { h[0] = OP_MIG_GETSEQ_RELINK_N; memcpy(h + 1, &want_slots, 8); hl = 9; }
    if (!WriteN(dfd, h, hl) || !ReadN(dfd, reply, sizeof(reply))) {
      fprintf(stderr, "[sst_copy] ABORT GETSEQ_RELINK%s transport\n", want_slots ? "_N" : ""); return false;
    }
    gsn_base = reply[0]; gsn_window_lo = reply[1];
    if (!gsn_window::BaseWindowValid(gsn_base, gsn_window_lo)) {
      fprintf(stderr, "[sst_copy] ABORT GETSEQ_RELINK%s: dst refused the window (base=%llu window_lo=%llu, wanted %llu "
                      "slots; see its '[relink] GETSEQ reserve: FAILED' line) -- nothing registered\n", want_slots ? "_N" : "",
              (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo, (unsigned long long)want_slots);
      return false;
    }
    PhaseAdd("sst_copy", "src", "P0_getseq", 0, _r, 0, want_slots);
    return true;
  };
  if (!g_mig_copy_l0 && !reserve_window(0)) return false;
  // (2) deletion pin (identical to ExportSstAllOnce; no PauseBackgroundWork: the src MANIFEST is never edited)
  _p = PhaseNowUs();
  rocksdb::Status pin_status = db->DisableFileDeletions();
  if (!pin_status.ok()) { fprintf(stderr, "[sst_copy] ABORT pin file deletions: %s\n", pin_status.ToString().c_str()); return false; }
  struct ReEnableDelCopy { rocksdb::DB* d; ~ReEnableDelCopy() { RootDB(d)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError(); } } reenable_del_copy{db};
  PhaseAdd("sst_copy", "src", "P0_pin_deletions", 0, _p, 0, 0);
#ifdef MIGAGENT_LIB
  if (g_migagent_lib && !g_migagent_memtable_block) {
    // [migagent 2026-10-21] flush-before-copy (MIGAGENT_MEMTABLE=flush, as relink does): the memtable-tier slice below
    // walks a user iterator and cannot carry deletions, so the memtable is flushed first -- the host fenced writes to
    // this range (on_pause), the slice then finds nothing and the flushed L0 file goes through the L0 route (whole
    // file, or the tombstone-carrying copy-extract if it straddles).
    const uint64_t _fp = PhaseNowUs();
    const auto _ft0 = std::chrono::steady_clock::now();
    rocksdb::FlushOptions fo; fo.wait = true; fo.allow_write_stall = true;
    const rocksdb::Status fs = db->Flush(fo, g_migagent_data_cf);
    if (!fs.ok()) { fprintf(stderr, "[sst_copy] ABORT flush-before-copy: %s\n", fs.ToString().c_str()); return false; }
    fprintf(stderr, "[sst_copy] src: flush-before-copy ok %.1fms grp=[%llu,%llu)\n",
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - _ft0).count(),
            (unsigned long long)g.lo, (unsigned long long)g.hi);
    PhaseAdd("sst_copy", "src", "P1_flush_before_copy", 0, _fp, 0, 0);
  }
#endif
  // (3) memtable-tier slice FIRST (before the file capture: a concurrent flush can only double-cover a key)
  std::vector<std::unique_ptr<rocksdb::Env>> menvs;          // [0] = memtable slice + L0 extract; [t] = stream t's slices
  menvs.emplace_back(rocksdb::NewMemEnv(rocksdb::Env::Default()));
  rocksdb::Options memopt; memopt.env = menvs[0].get();
  std::string mem_small, mem_large; uint64_t mem_keys = 0;
  const std::string mem_path = "/migcopy_mem.sst";
  if (!SstCopyExtractMemtable(db, memopt, lo_k, hi_k, mem_path, "sst_copy", &mem_small, &mem_large, &mem_keys)) return false;
  // (4) capture + classify (ExportRelink's overlaps / wholly_in tests; path = external_path if the src file is
  //     itself a relink reference, else g_db_path + name)
  _p = PhaseNowUs();
  rocksdb::ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  std::vector<SstCopyItem> l1p, l0;
  int l0_straddle = 0, l1p_straddle = 0, bc_overlap = 0; uint64_t _nall = 0;
  for (const auto& L : meta.levels) {
    for (const auto& f : L.files) {
      _nall++;
      const bool overlaps = (f.smallestkey < hi_k && f.largestkey >= lo_k);
      if (!overlaps) continue;
      if (f.being_compacted) bc_overlap++;
      SstCopyItem it;
      it.level = L.level; it.num = f.file_number; it.lseq = f.largest_seqno; it.size = f.size;
      it.path = f.external_path.empty() ? g_db_path + f.name : f.external_path;
      it.smallest = f.smallestkey; it.largest = f.largestkey;
      it.wholly_in = (f.smallestkey >= lo_k && f.largestkey < hi_k);
      if (L.level == 0) { if (!it.wholly_in) l0_straddle++; l0.push_back(std::move(it)); continue; }
      // [sst_copy whole 2026-11-04] --mig_copy_whole=1: a straddling L1+ file ships whole too (no slice extract)
      it.kind = (it.wholly_in || g_mig_copy_whole) ? SstCopyItem::kWhole : SstCopyItem::kSliceL1p;
      if (!it.wholly_in) l1p_straddle++;
      l1p.push_back(std::move(it));
    }
  }
  PhaseAdd("sst_copy", "src", "P0_plan_meta", 0, _p, 0, _nall);
  fprintf(stderr, "[sst_copy] identified l1p_whole=%zu l1p_straddle=%d (slice-extracted at their own level) "
                  "l0_overlap=%zu l0_straddle=%d bc_overlap=%d in [%llu,%llu); gsn_base=%llu window_lo=%llu "
                  "streams=%d\n",
          l1p.size() - (size_t)l1p_straddle, l1p_straddle, l0.size(), l0_straddle, bc_overlap,
          (unsigned long long)g.lo, (unsigned long long)g.hi, (unsigned long long)gsn_base,
          (unsigned long long)gsn_window_lo, streams);
  if (l1p_straddle && g_mig_copy_whole) {
    uint64_t sb = 0;
    for (const auto& it : l1p) if (!it.wholly_in) sb += it.size;
    fprintf(stderr, "[sst_copy] WHOLE (--mig_copy_whole=1): %d straddling L1+ file(s) ship whole (%.1f MB incl. keys "
                    "outside [lo,hi); the dst's OwnershipFilter drops those)\n", l1p_straddle, sb / 1048576.0);
  } else if (l1p_straddle)
    fprintf(stderr, "[sst_copy] WARN %d straddling L1+ file(s) (keygroup_aligned_sst=0 cell): each ships as its "
                    "[lo,hi) slice (sst_all_1w extract) at its original level; the rest are whole-file copies\n", l1p_straddle);
  // (5) L0 route: no straddle -> whole bucket-pure files at L0 (newest first); any straddle -> ONE copy-extract
  //     ([sst_copy whole 2026-11-04] --mig_copy_whole=1: every overlapping L0 file ships whole, straddling or not)
  std::vector<SstCopyItem> l0_items;
  uint64_t l0x_keys = 0, l0x_bytes = 0; int l0x_inputs = 0;
  if (!l0.empty()) {
    std::sort(l0.begin(), l0.end(), [](const SstCopyItem& a, const SstCopyItem& b) {
      return a.lseq != b.lseq ? a.lseq > b.lseq : a.num > b.num; });   // newest first ([relink L0 order 2026-10-10])
    if (l0_straddle == 0 || g_mig_copy_whole) {
      if (l0_straddle) {
        uint64_t lb = 0;
        for (const auto& x : l0) lb += x.size;
        fprintf(stderr, "[sst_copy] WHOLE (--mig_copy_whole=1): %zu overlapping L0 file(s) (straddling=%d) ship whole, "
                        "%.1f MB incl. keys outside [lo,hi); no copy-extract\n", l0.size(), l0_straddle, lb / 1048576.0);
      }
      l0_items = std::move(l0);
    } else {
      std::vector<std::string> inputs; inputs.reserve(l0.size());
      for (const auto& x : l0) inputs.push_back(x.path);
      l0x_inputs = (int)inputs.size();
      SstCopyItem x; x.kind = SstCopyItem::kPrebuilt; x.level = 0; x.path = "/migcopy_l0.sst";
      if (!SstCopyExtractSlice(db, memopt, inputs, lo_k, hi_k, x.path, "sst_copy", "P1_l0_extract", 0,
                               &x.smallest, &x.largest, &l0x_keys, &l0x_bytes)) return false;
      fprintf(stderr, "[sst_copy] L0 copy-extract: %d overlapping L0 (straddling=%d) -> %s keys=%llu bytes=%.1fMB "
                      "(src keeps its L0)\n", l0x_inputs, l0_straddle, x.path.c_str(),
              (unsigned long long)l0x_keys, l0x_bytes / 1048576.0);
      if (l0x_keys > 0) { x.size = l0x_bytes; l0_items.push_back(std::move(x)); }
    }
  }
  // (6) GSN layout (relink's), checked BEFORE any byte ships.  [sst_copy L0 dump 2026-10-30] in L0 mode the layout is
  //     one slot per unit in ship order, assigned after (7) builds that order, from a window reserved there to fit it.
  const uint64_t R = l0_items.size();
  uint64_t deepest = 0;
  for (const auto& it : l1p) deepest = std::max<uint64_t>(deepest, (uint64_t)it.level);
  auto gsn_at = [&](uint64_t off, uint64_t* out) -> bool {
    if (gsn_window::GsnAt(gsn_base, off, gsn_window_lo, out)) return true;
    fprintf(stderr, "[sst_copy] ABORT GsnAt(off=%llu) left the window (base=%llu lo=%llu)\n",
            (unsigned long long)off, (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);
    return false;
  };
  if (!g_mig_copy_l0) {
    uint64_t need = 0, have = 0;
    if (!gsn_window::LayoutFits(gsn_base, gsn_window_lo, R, deepest, &need, &have)) {
      fprintf(stderr, "[sst_copy] ABORT GSN window too small: need %llu slots, window has %llu (base=%llu "
                      "window_lo=%llu L0=%llu deepest_level=%llu L1+=%zu) -- nothing registered\n",
              (unsigned long long)need, (unsigned long long)have, (unsigned long long)gsn_base,
              (unsigned long long)gsn_window_lo, (unsigned long long)R, (unsigned long long)deepest, l1p.size());
      return false;
    }
    for (auto& it : l1p) if (!gsn_at(gsn_window::L1PlusOffset(R, (uint64_t)it.level), &it.gsn)) return false;
    for (size_t j = 0; j < l0_items.size(); ++j) if (!gsn_at(gsn_window::L0Offset((uint64_t)j), &l0_items[j].gsn)) return false;
  }
  uint64_t mem_gsn = gsn_base;   // [sst_copy L0 dump] re-set below once the late window is reserved
  // (7) ship order: level deepest..1 (whole files by number asc, then slices), then the L0 items, then memtable
  std::vector<std::vector<SstCopyItem*>> batches;
  for (uint64_t lv = deepest; lv >= 1; --lv) {
    std::vector<SstCopyItem*> b;
    for (auto& it : l1p) if ((uint64_t)it.level == lv) b.push_back(&it);
    std::sort(b.begin(), b.end(), [](const SstCopyItem* a, const SstCopyItem* c) {
      return a->kind != c->kind ? a->kind < c->kind : a->num < c->num; });
    if (!b.empty()) batches.push_back(std::move(b));
    if (lv == 1) break;
  }
  // [sst_copy review 2026-10-12] L0 batch OLDEST-FIRST (l0_items is newest-first, GSN base-1-j): every file added to
  // the dst's L0 must be newer than everything already registered there -- the stock-flush invariant sst_all_1w
  // keeps (oldest first, increasing GSN). Newest-first per-file registration is NOT safe: the dst's L0->L1
  // compaction keeps running inside the window, so after j=0..3 (newest) land and compact to L1, a later
  // OLDER file j=4 registered at L0 would shadow the newer version for every key both hold (Version::Get
  // returns the first L0 hit) -> stale GETs after the flip, with no Corruption and no gate catching it.
  { std::vector<SstCopyItem*> b; for (auto it = l0_items.rbegin(); it != l0_items.rend(); ++it) b.push_back(&*it); if (!b.empty()) batches.push_back(std::move(b)); }
  uint64_t fidx = 0;
  for (auto& b : batches) for (auto* it : b) it->fidx = fidx++;
  const uint64_t mem_fidx = fidx;
  // [sst_copy L0 dump 2026-10-30] one GSN per unit, increasing in ship order: unit f (0 = the first shipped = the deepest
  // source level) = base - (mem_fidx - f), the memtable slice = base. The window is reserved NOW, sized to mem_fidx + 2
  // (every unit + the memtable + the sentinel top), so SlotsAvailable = mem_fidx + 1 = exactly the slots used; a 0-key
  // straddling slice skipped at ship time just leaves its slot unused.
  if (g_mig_copy_l0) {
    if (!reserve_window(mem_fidx + 2)) return false;
    for (auto& b : batches) for (auto* it : b) if (!gsn_at(mem_fidx - it->fidx, &it->gsn)) return false;
    mem_gsn = gsn_base;
    fprintf(stderr, "[sst_copy] L0 DUMP (--mig_copy_l0=1): %llu unit(s) + the memtable slice all register at the dst's L0, "
                    "GSNs [%llu..%llu] (window_lo=%llu base=%llu); nothing at its original level\n",
            (unsigned long long)mem_fidx, (unsigned long long)(gsn_base - mem_fidx), (unsigned long long)gsn_base,
            (unsigned long long)gsn_window_lo, (unsigned long long)gsn_base);
  }
  // (8) data conns: dfd = stream 0; N-1 extra conns to the same dst (closed by RAII; dfd is closed by the caller)
  std::vector<int> fds{dfd};
  struct CloseExtra { std::vector<int>* v; ~CloseExtra() { for (size_t i = 1; i < v->size(); ++i) if ((*v)[i] >= 0) close((*v)[i]); } } close_extra{&fds};
  for (int t = 1; t < streams; ++t) {
    const int fd = ConnectToShard(dhost, dport);
    if (fd < 0) { fprintf(stderr, "[sst_copy] ABORT extra data conn %d/%d to %s:%d\n", t, streams, dhost.c_str(), dport); return false; }
    fds.push_back(fd);
    menvs.emplace_back(rocksdb::NewMemEnv(rocksdb::Env::Default()));
  }
  std::atomic<uint64_t> bytes_shipped{0};
  std::atomic<size_t> whole_l0{0}, whole_l1p{0}, slices_l1p{0};
  // [sst_copy L0 dump 2026-10-30] the level on the wire = the dst's register level: 0 for every unit in L0 mode
  auto wire_level = [&](const SstCopyItem& it) -> int { return g_mig_copy_l0 ? 0 : it.level; };
  // [sst_copy whole 2026-11-04] --mig_copy_whole=1: every unit goes out as OP 33 (the dst writes + queues it), OP 34 at the
  // end registers the set; otherwise OP 16 (the dst writes + registers each file on arrival), byte-identical to before.
  const uint8_t ship_op = g_mig_copy_whole ? (uint8_t)OP_MIG_RECV_SST_DEFER : (uint8_t)OP_MIG_RECV_SST_DIRECT;
  auto ship_item = [&](int fd, rocksdb::Env* menv, SstCopyItem& it) -> bool {
    uint64_t fl = 0;
    if (it.kind == SstCopyItem::kWhole) {
      if (!ShipFileDirect(db->GetEnv(), it.path, fd, wire_level(it), it.gsn, it.smallest, it.largest, "sst_copy", it.fidx, &fl, ship_op)) return false;
      bytes_shipped += fl; (it.level == 0 ? whole_l0 : whole_l1p)++;
      return true;
    }
    if (it.kind == SstCopyItem::kPrebuilt) {   // the L0 extract lives in menvs[0] ([sst_copy whole] or the memtable slice)
      if (!ShipFileDirect(menvs[0].get(), it.path, fd, wire_level(it), it.gsn, it.smallest, it.largest, "sst_copy", it.fidx, &fl, ship_op)) return false;
      bytes_shipped += fl; menvs[0]->DeleteFile(it.path).PermitUncheckedError();
      return true;
    }
    // kSliceL1p: build in THIS stream's MemEnv right before shipping (one slice resident per stream), then drop
    const std::string mpath = "/migcopy_slice_" + std::to_string((unsigned long long)it.fidx) + ".sst";
    rocksdb::Options mo; mo.env = menv;
    std::string sm, lg; uint64_t keys = 0, bytes = 0;
    if (!SstCopyExtractSlice(db, mo, {it.path}, lo_k, hi_k, mpath, "sst_copy", "P1_extract", it.fidx, &sm, &lg, &keys, &bytes)) return false;
    if (keys == 0) {
      fprintf(stderr, "[sst_copy] L%d straddling %s: 0 keys in [lo,hi) (bounds-only overlap), nothing shipped\n", it.level, it.path.c_str());
      return true;
    }
    const bool ok = ShipFileDirect(menv, mpath, fd, wire_level(it), it.gsn, sm, lg, "sst_copy", it.fidx, &fl, ship_op);
    menv->DeleteFile(mpath).PermitUncheckedError();
    if (ok) { bytes_shipped += fl; slices_l1p++; }
    return ok;
  };
  auto ship_batch = [&](std::vector<SstCopyItem*>& batch) -> bool {
    std::atomic<size_t> next{0}; std::atomic<bool> fail{false};
    auto worker = [&](int t) {
      for (;;) {
        const size_t i = next.fetch_add(1);
        if (i >= batch.size() || fail.load()) break;
        if (!ship_item(fds[t], menvs[t].get(), *batch[i])) { fail.store(true); break; }
      }
    };
    // [sst_copy review 2026-10-12] the L0 batch ships on ONE stream in order (see the batch build above): with N
    // workers pulling from the atomic index the oldest-first order would be lost. L1+ batches keep N streams.
    const bool serial = batch[0]->level == 0;
    const int nthr = serial ? 1 : std::min<int>(streams, (int)batch.size());
    std::vector<std::thread> th;
    for (int t = 1; t < nthr; ++t) {
      try { th.emplace_back(worker, t); }
      catch (const std::system_error& e) {   // pthread_create EAGAIN: fewer workers, never std::terminate
        fprintf(stderr, "[sst_copy] WARN worker thread %d not started (%s): continuing with %d stream(s)\n", t, e.what(), t);
        break;
      }
    }
    worker(0);
    for (auto& x : th) x.join();
    return !fail.load();
  };
  // [sst_copy pipeline 2026-10-16] --mig_copy_pipeline=1 (streams == 1, enforced at startup): the SAME units in the
  // SAME order with the SAME levels / GSNs, streamed back-to-back as OP 30 instead of OP 16 + a per-file ack wait.
  // A reader thread prepares each unit exactly as ship_item does (live path for a whole file, the L0 extract from
  // menvs[0], a straddling L1+ slice built in menvs[0] right before it is read, the memtable slice LAST) and reads
  // it in 64 MiB segments into a queue bounded at g_mig_copy_pipe_readahead segments; this thread writes the OP 30
  // header + segments to dfd as they come, so the source reads continuously and never waits for the dst between
  // files. The dst registers in arrival order and answers one status byte per file; they are read after the last
  // file (P3_install_ack = that tail wait, one row). Any failure aborts the export exactly like the serial loop.
  bool piped = false;
  // [sst_copy pipeline readers 2026-10-16] --mig_copy_pipe_readers=N > 1 (pipeline only): the SAME units in the
  // SAME order with the SAME levels / GSNs / records on the SAME one data conn, but N reader threads claim the
  // units strictly in order (common/ordered_unit_pipe.h) and read them from HDFS concurrently, each into ITS
  // unit's own queue bounded at g_mig_copy_pipe_readahead 64 MiB segments; the claim gate keeps at most N units
  // in flight (claimed, not fully consumed), so memory <= N x readahead x 64 MiB + at most ONE extracted slice
  // resident in menvs[0] (slot granted strictly in unit order -- a later slice holding it while the sender waits
  // for an earlier one would deadlock behind that unit's full queue). The sender walks the unit queues in order
  // and handles header / segments / end exactly like the N=1 loop below (same WriteN calls, same P1_read /
  // P2_ship rows, same counters), so the bytes on the wire are identical to N=1. Why: at W=16 pipe writers the
  // dst stopped being the bound (writers busy 3.04/16, receive-buffer wait 0 s; 2026-10-16 nutanix cell, 47 GB
  // move, 79.7 GB SST, ~700 files) while the src's ONE reader thread was busy 235 s of the 318 s stream
  // (~340 MB/s per HDFS read stream) and the sender ~91 % busy incl. waiting for it.
  if (g_mig_copy_pipeline && streams == 1 && g_mig_copy_pipe_readers > 1) {
    struct PipeRec {   // 1 header, 2 data segment, 3 end of file, 4 error, 6 skip (0-key slice: the sender moves
                       // to the next unit, nothing shipped; no 5=done -- the sender walks exactly units.size() queues)
      int type = 0, level = 0, kind = 0;
      uint64_t seq = 0, flen = 0, gsn = 0, read_us = 0, nseg = 0;
      std::string small, large, data, why;
    };
    struct Unit { SstCopyItem* it; bool mem; };
    std::vector<Unit> units;
    for (auto& b : batches) for (auto* it : b) units.push_back({it, false});
    if (mem_keys > 0) units.push_back({nullptr, true});
    OrderedUnitPipe<PipeRec> pipe(units.size(), (size_t)g_mig_copy_pipe_readers, (size_t)g_mig_copy_pipe_readahead);
    for (size_t ui = 0; ui < units.size(); ++ui)   // slice slot grant order = unit order (ascending, registered upfront)
      if (!units[ui].mem && units[ui].it->kind == SstCopyItem::kSliceL1p) pipe.AddSliceUnit(ui);
    auto push_err = [&](size_t ui, const std::string& why) {
      PipeRec e; e.type = 4; e.why = why; pipe.Push(ui, std::move(e), false);
      pipe.MarkFail();   // no NEW claims (the N=1 reader reads nothing past an error); claimed units finish
    };
    // One unit, EXACTLY like the N=1 reader below: same env/path choice per kind, same 64 MiB segments, same
    // read_us timing, same drop_after deletes, same log/error strings -- but pushed into THIS unit's queue.
    // false => error pushed or stopped: the caller thread stops claiming (it never touches the socket either way).
    auto read_unit = [&](size_t ui) -> bool {
      const Unit& u = units[ui];
      rocksdb::Env* env = nullptr; std::string path, sm, lg;
      int level = 0, kind = 3; uint64_t gsn = 0, seq = 0; bool drop_after = false, hold_slot = false;   // kind 3 = memtable slice
      auto done_slot = [&] { if (hold_slot) { pipe.ReleaseSliceSlot(); hold_slot = false; } };
      // [sst_copy pipeline readers 2026-10-16] an ERROR while holding the slot exits WITHOUT releasing it:
      // a release would let the next slice extract into menvs[0] while the sender is still draining toward
      // the error record (transiently TWO resident slices -- the failed unit's undeleted file plus a fresh,
      // doomed extract). Held, the later slice readers stay blocked in AcquireSliceSlot until the sender
      // reaches the error and Stop() wakes them to exit, so the "at most ONE resident slice" bound holds on
      // the abort path too. The push-fail (stopped) paths still release -- harmless, everything is exiting.
      if (u.mem) {
        env = menvs[0].get(); path = mem_path; sm = mem_small; lg = mem_large; gsn = mem_gsn; seq = mem_fidx; drop_after = true;
      } else {
        SstCopyItem& it = *u.it;
        level = it.level; gsn = it.gsn; seq = it.fidx; kind = (int)it.kind;
        if (it.kind == SstCopyItem::kWhole) {
          env = db->GetEnv(); path = it.path; sm = it.smallest; lg = it.largest;
        } else if (it.kind == SstCopyItem::kPrebuilt) {
          env = menvs[0].get(); path = it.path; sm = it.smallest; lg = it.largest; drop_after = true;
        } else {   // kSliceL1p: take the slot (one slice resident in menvs[0]), build, read, delete, release
          if (!pipe.AcquireSliceSlot(ui)) return false;
          hold_slot = true;
          path = "/migcopy_slice_" + std::to_string((unsigned long long)it.fidx) + ".sst";
          rocksdb::Options mo; mo.env = menvs[0].get();
          uint64_t keys = 0, bytes = 0;
          if (!SstCopyExtractSlice(db, mo, {it.path}, lo_k, hi_k, path, "sst_copy", "P1_extract", it.fidx, &sm, &lg, &keys, &bytes)) {
            push_err(ui, "slice extract of " + it.path); return false;   // slot stays held (comment above)
          }
          if (keys == 0) {   // same log line as N=1; a skip record so the sender moves on without a header
            fprintf(stderr, "[sst_copy] L%d straddling %s: 0 keys in [lo,hi) (bounds-only overlap), nothing shipped\n",
                    it.level, it.path.c_str());
            done_slot();
            PipeRec sk; sk.type = 6; sk.seq = seq;
            return pipe.Push(ui, std::move(sk), false);
          }
          env = menvs[0].get(); drop_after = true;
        }
      }
      uint64_t flen = 0;
      rocksdb::Status s = env->GetFileSize(path, &flen);
      if (!s.ok() || flen == 0) { push_err(ui, "GetFileSize " + path + ": " + s.ToString()); return false; }
      std::unique_ptr<rocksdb::SequentialFile> rf;
      rocksdb::EnvOptions eo;
      s = env->NewSequentialFile(path, &rf, eo);
      if (!s.ok()) { push_err(ui, "NewSequentialFile " + path + ": " + s.ToString()); return false; }
      {
        PipeRec h; h.type = 1; h.seq = seq; h.flen = flen; h.level = level; h.gsn = gsn; h.kind = kind; h.small = sm; h.large = lg;
        if (!pipe.Push(ui, std::move(h), false)) { done_slot(); return false; }
      }
      uint64_t left = flen, read_us = 0, nseg = 0;
      while (left > 0) {
        PipeRec d; d.type = 2;
        d.data.resize((size_t)std::min<uint64_t>(left, uint64_t(64) << 20));
        rocksdb::Slice out;
        const uint64_t _r = PhaseNowUs();
        s = rf->Read(d.data.size(), &out, &d.data[0]);
        read_us += PhaseNowUs() - _r; nseg++;
        if (!s.ok() || out.size() == 0) {
          push_err(ui, "read " + path + ": " + (s.ok() ? std::string("0 bytes") : s.ToString())); return false;
        }
        if (out.data() != d.data.data()) memmove(&d.data[0], out.data(), out.size());   // an Env may hand back its own buffer
        d.data.resize(out.size());
        left -= out.size();
        if (!pipe.Push(ui, std::move(d), true)) { done_slot(); return false; }
      }
      rf.reset();
      if (drop_after) env->DeleteFile(path).PermitUncheckedError();
      done_slot();   // slice read completely AND deleted: the next slice may build in menvs[0]
      PipeRec e; e.type = 3; e.seq = seq; e.flen = flen; e.read_us = read_us; e.nseg = nseg; e.level = level; e.kind = kind;
      return pipe.Push(ui, std::move(e), false);
    };
    std::vector<std::thread> readers;
    for (int t = 0; t < g_mig_copy_pipe_readers; ++t) {
      try {
        readers.emplace_back([&] { size_t ui; while (pipe.Claim(&ui)) if (!read_unit(ui)) break; });
      } catch (const std::system_error& e) {   // pthread_create EAGAIN: fewer readers, never std::terminate
        fprintf(stderr, "[sst_copy] WARN pipe reader thread %d not started (%s): continuing with %d reader(s)\n",
                t, e.what(), t);
        break;
      }
    }
    if (readers.empty()) {   // nothing claimed yet, nothing shipped: abort exactly like an early transport error
      fprintf(stderr, "[sst_copy] ABORT pipeline: no reader thread could be started -- ownership stays at src\n");
      return false;
    }
    bool sok = true; std::string swhy;
    uint64_t files_sent = 0, cur_t0 = 0;
    for (size_t ui = 0; sok && ui < units.size(); ++ui) {
      for (;;) {   // unit ui's records until its end (3), skip (6) or error (4)
        PipeRec r;
        if (!pipe.Pop(ui, &r)) { sok = false; swhy = "unit queue stopped"; break; }   // defensive: only this thread stops
        if (r.type == 6) { pipe.FinishUnit(); break; }
        if (r.type == 4) { sok = false; swhy = r.why; break; }
        if (r.type == 1) {
          cur_t0 = PhaseNowUs();
          char h[21]; h[0] = OP_MIG_RECV_SST_PIPE;
          int32_t lv = g_mig_copy_l0 ? 0 : r.level;   // [sst_copy L0 dump] register level on the wire
          memcpy(h + 1, &r.flen, 8); memcpy(h + 9, &lv, 4); memcpy(h + 13, &r.gsn, 8);
          uint16_t sl = (uint16_t)r.small.size(), ll = (uint16_t)r.large.size();
          if (!WriteN(dfd, h, 21) || !WriteN(dfd, &sl, 2) || (sl && !WriteN(dfd, r.small.data(), sl)) ||
              !WriteN(dfd, &ll, 2) || (ll && !WriteN(dfd, r.large.data(), ll))) {
            sok = false; swhy = "OP 30 header write (dst closed the conn?)"; break;
          }
        } else if (r.type == 2) {
          if (!WriteN(dfd, r.data.data(), r.data.size())) { sok = false; swhy = "socket write (dst closed the conn?)"; break; }
          g_mig_export_bytes.fetch_add(r.data.size(), std::memory_order_relaxed);
        } else if (r.type == 3) {
          PhaseAddDur("sst_copy", "src", "P1_read", r.seq, cur_t0, r.read_us, r.flen, r.nseg);
          PhaseAdd("sst_copy", "src", "P2_ship", r.seq, cur_t0, r.flen, 1);
          bytes_shipped += r.flen; files_sent++;
          if (r.kind == (int)SstCopyItem::kWhole) (r.level == 0 ? whole_l0 : whole_l1p)++;
          else if (r.kind == (int)SstCopyItem::kSliceL1p) slices_l1p++;
          pipe.FinishUnit();
          break;
        }
      }
    }
    pipe.Stop();   // finish or abort for ANY reason: wake every unit queue + the slice slot, then join all readers
    for (auto& t : readers) t.join();
    if (sok) {   // the per-file status bytes, in ship order (one row: the tail wait after the last file)
      const uint64_t _a = PhaseNowUs();
      uint64_t got = 0;
      for (; got < files_sent; ++got) {
        uint8_t st = 1;
        if (!ReadN(dfd, &st, 1)) { sok = false; swhy = "ack read after " + std::to_string(got) + " of " + std::to_string(files_sent) + " (dst closed the conn)"; break; }
        if (st != 0) { sok = false; swhy = "dst st=" + std::to_string((int)st) + " for file " + std::to_string(got); break; }
      }
      PhaseAdd("sst_copy", "src", "P3_install_ack", 0, _a, bytes_shipped.load(), got);
    }
    if (!sok) {
      fprintf(stderr, "[sst_copy] ABORT pipeline: %s -- ownership stays at src (see the dst's '[sst_direct] register(' / "
                      "'[sst_pipe]' lines)\n", swhy.c_str());
      return false;
    }
    piped = true;
  }
  if (g_mig_copy_pipeline && streams == 1 && g_mig_copy_pipe_readers == 1) {
    struct PipeRec {                                   // 1 header, 2 data segment, 3 end of file, 4 error, 5 done
      int type = 0, level = 0, kind = 0;
      uint64_t seq = 0, flen = 0, gsn = 0, read_us = 0, nseg = 0;
      std::string small, large, data, why;
    };
    std::mutex qmu; std::condition_variable qcv;
    std::deque<PipeRec> q; size_t q_data = 0; bool q_stop = false;
    const size_t cap_seg = (size_t)g_mig_copy_pipe_readahead;
    auto push = [&](PipeRec&& r) -> bool {
      std::unique_lock<std::mutex> lk(qmu);
      if (r.type == 2) qcv.wait(lk, [&] { return q_stop || q_data < cap_seg; });
      if (q_stop) return false;
      if (r.type == 2) q_data++;
      q.push_back(std::move(r));
      lk.unlock(); qcv.notify_all();
      return true;
    };
    auto push_err = [&](const std::string& why) { PipeRec e; e.type = 4; e.why = why; push(std::move(e)); };
    struct Unit { SstCopyItem* it; bool mem; };
    std::vector<Unit> units;
    for (auto& b : batches) for (auto* it : b) units.push_back({it, false});
    if (mem_keys > 0) units.push_back({nullptr, true});
    std::thread reader([&] {
      for (const auto& u : units) {
        rocksdb::Env* env = nullptr; std::string path, sm, lg;
        int level = 0, kind = 3; uint64_t gsn = 0, seq = 0; bool drop_after = false;   // kind 3 = memtable slice
        if (u.mem) {
          env = menvs[0].get(); path = mem_path; sm = mem_small; lg = mem_large; gsn = mem_gsn; seq = mem_fidx; drop_after = true;
        } else {
          SstCopyItem& it = *u.it;
          level = it.level; gsn = it.gsn; seq = it.fidx; kind = (int)it.kind;
          if (it.kind == SstCopyItem::kWhole) {
            env = db->GetEnv(); path = it.path; sm = it.smallest; lg = it.largest;
          } else if (it.kind == SstCopyItem::kPrebuilt) {
            env = menvs[0].get(); path = it.path; sm = it.smallest; lg = it.largest; drop_after = true;
          } else {   // kSliceL1p: built right before it is read (one slice resident at a time, as on stream 0)
            path = "/migcopy_slice_" + std::to_string((unsigned long long)it.fidx) + ".sst";
            rocksdb::Options mo; mo.env = menvs[0].get();
            uint64_t keys = 0, bytes = 0;
            if (!SstCopyExtractSlice(db, mo, {it.path}, lo_k, hi_k, path, "sst_copy", "P1_extract", it.fidx, &sm, &lg, &keys, &bytes)) {
              push_err("slice extract of " + it.path); return;
            }
            if (keys == 0) {
              fprintf(stderr, "[sst_copy] L%d straddling %s: 0 keys in [lo,hi) (bounds-only overlap), nothing shipped\n",
                      it.level, it.path.c_str());
              continue;
            }
            env = menvs[0].get(); drop_after = true;
          }
        }
        uint64_t flen = 0;
        rocksdb::Status s = env->GetFileSize(path, &flen);
        if (!s.ok() || flen == 0) { push_err("GetFileSize " + path + ": " + s.ToString()); return; }
        std::unique_ptr<rocksdb::SequentialFile> rf;
        rocksdb::EnvOptions eo;
        s = env->NewSequentialFile(path, &rf, eo);
        if (!s.ok()) { push_err("NewSequentialFile " + path + ": " + s.ToString()); return; }
        {
          PipeRec h; h.type = 1; h.seq = seq; h.flen = flen; h.level = level; h.gsn = gsn; h.kind = kind; h.small = sm; h.large = lg;
          if (!push(std::move(h))) return;
        }
        uint64_t left = flen, read_us = 0, nseg = 0;
        while (left > 0) {
          PipeRec d; d.type = 2;
          d.data.resize((size_t)std::min<uint64_t>(left, uint64_t(64) << 20));
          rocksdb::Slice out;
          const uint64_t _r = PhaseNowUs();
          s = rf->Read(d.data.size(), &out, &d.data[0]);
          read_us += PhaseNowUs() - _r; nseg++;
          if (!s.ok() || out.size() == 0) {
            push_err("read " + path + ": " + (s.ok() ? std::string("0 bytes") : s.ToString())); return;
          }
          if (out.data() != d.data.data()) memmove(&d.data[0], out.data(), out.size());   // an Env may hand back its own buffer
          d.data.resize(out.size());
          left -= out.size();
          if (!push(std::move(d))) return;
        }
        rf.reset();
        if (drop_after) env->DeleteFile(path).PermitUncheckedError();
        PipeRec e; e.type = 3; e.seq = seq; e.flen = flen; e.read_us = read_us; e.nseg = nseg; e.level = level; e.kind = kind;
        if (!push(std::move(e))) return;
      }
      PipeRec dn; dn.type = 5; push(std::move(dn));
    });
    bool sok = true; std::string swhy;
    uint64_t files_sent = 0, cur_t0 = 0;
    for (;;) {
      PipeRec r;
      {
        std::unique_lock<std::mutex> lk(qmu);
        qcv.wait(lk, [&] { return !q.empty(); });
        r = std::move(q.front()); q.pop_front();
        if (r.type == 2) q_data--;
      }
      qcv.notify_all();
      if (r.type == 5) break;
      if (r.type == 4) { sok = false; swhy = r.why; break; }
      if (r.type == 1) {
        cur_t0 = PhaseNowUs();
        char h[21]; h[0] = OP_MIG_RECV_SST_PIPE;
        int32_t lv = g_mig_copy_l0 ? 0 : r.level;   // [sst_copy L0 dump] register level on the wire
        memcpy(h + 1, &r.flen, 8); memcpy(h + 9, &lv, 4); memcpy(h + 13, &r.gsn, 8);
        uint16_t sl = (uint16_t)r.small.size(), ll = (uint16_t)r.large.size();
        if (!WriteN(dfd, h, 21) || !WriteN(dfd, &sl, 2) || (sl && !WriteN(dfd, r.small.data(), sl)) ||
            !WriteN(dfd, &ll, 2) || (ll && !WriteN(dfd, r.large.data(), ll))) {
          sok = false; swhy = "OP 30 header write (dst closed the conn?)"; break;
        }
      } else if (r.type == 2) {
        if (!WriteN(dfd, r.data.data(), r.data.size())) { sok = false; swhy = "socket write (dst closed the conn?)"; break; }
        g_mig_export_bytes.fetch_add(r.data.size(), std::memory_order_relaxed);
      } else if (r.type == 3) {
        PhaseAddDur("sst_copy", "src", "P1_read", r.seq, cur_t0, r.read_us, r.flen, r.nseg);
        PhaseAdd("sst_copy", "src", "P2_ship", r.seq, cur_t0, r.flen, 1);
        bytes_shipped += r.flen; files_sent++;
        if (r.kind == (int)SstCopyItem::kWhole) (r.level == 0 ? whole_l0 : whole_l1p)++;
        else if (r.kind == (int)SstCopyItem::kSliceL1p) slices_l1p++;
      }
    }
    { std::lock_guard<std::mutex> lk(qmu); q_stop = true; }   // unblocks a reader waiting for queue room
    qcv.notify_all();
    reader.join();
    if (sok) {   // the per-file status bytes, in ship order (one row: the tail wait after the last file)
      const uint64_t _a = PhaseNowUs();
      uint64_t got = 0;
      for (; got < files_sent; ++got) {
        uint8_t st = 1;
        if (!ReadN(dfd, &st, 1)) { sok = false; swhy = "ack read after " + std::to_string(got) + " of " + std::to_string(files_sent) + " (dst closed the conn)"; break; }
        if (st != 0) { sok = false; swhy = "dst st=" + std::to_string((int)st) + " for file " + std::to_string(got); break; }
      }
      PhaseAdd("sst_copy", "src", "P3_install_ack", 0, _a, bytes_shipped.load(), got);
    }
    if (!sok) {
      fprintf(stderr, "[sst_copy] ABORT pipeline: %s -- ownership stays at src (see the dst's '[sst_direct] register(' / "
                      "'[sst_pipe]' lines)\n", swhy.c_str());
      return false;
    }
    piped = true;
  }
  if (!piped && g_mig_copy_whole) {
    // [sst_copy whole 2026-11-04] ONE flat queue: every unit -- all levels, every overlapping L0 file, the memtable slice
    // -- pulled by N streams in ship order but with no level barrier and no serial L0 batch. Each goes out as OP 33 (the
    // dst writes it once and queues it unregistered), so nothing is visible at the dst until OP 34 registers the whole
    // set in ONE RegisterExternalFilesInPlace, GSN ascending: the arrival order cannot matter, which is what forced the
    // level barriers and the one-stream L0 batch above (an older file registered after a newer one was compacted down
    // would shadow it). The GSNs are the L0-dump ones assigned before (8), unchanged.
    std::vector<SstCopyItem*> flat;
    for (auto& b : batches) for (auto* it : b) flat.push_back(it);
    SstCopyItem memit;   // the memtable slice as one more unit (it lives in menvs[0], like the L0 extract it replaces)
    if (mem_keys > 0) {
      memit.kind = SstCopyItem::kPrebuilt; memit.level = 0; memit.path = mem_path; memit.gsn = mem_gsn;
      memit.fidx = mem_fidx; memit.smallest = mem_small; memit.largest = mem_large;
      flat.push_back(&memit);
    }
    std::atomic<size_t> next{0}; std::atomic<bool> fail{false};
    auto worker = [&](int t) {
      for (;;) {
        const size_t i = next.fetch_add(1);
        if (i >= flat.size() || fail.load()) break;
        if (!ship_item(fds[t], menvs[t].get(), *flat[i])) { fail.store(true); break; }
      }
    };
    const int nthr = std::max(1, std::min<int>(streams, (int)flat.size()));
    std::vector<std::thread> th;
    for (int t = 1; t < nthr; ++t) {
      try { th.emplace_back(worker, t); }
      catch (const std::system_error& e) {   // pthread_create EAGAIN: fewer workers, never std::terminate
        fprintf(stderr, "[sst_copy] WARN worker thread %d not started (%s): continuing with %d stream(s)\n", t, e.what(), t);
        break;
      }
    }
    worker(0);
    for (auto& x : th) x.join();
    if (fail.load()) {
      fprintf(stderr, "[sst_copy] ABORT whole-file copy (%zu units) -- nothing registered at the dst, ownership stays at src\n",
              flat.size());
      return false;
    }
    // OP 34 on stream 0 once every OP 33 is acked: the dst registers the queued set in one call
    const uint64_t _g = PhaseNowUs();
    char rh[9]; rh[0] = (char)OP_MIG_SST_REGISTER_DEFERRED;
    const uint64_t cnt = flat.size(); memcpy(rh + 1, &cnt, 8);
    uint8_t rst = 1;
    const bool rok = WriteN(dfd, rh, 9) && ReadN(dfd, &rst, 1) && rst == 0;
    PhaseAdd("sst_copy", "src", "P4_register_all", 0, _g, bytes_shipped.load(), cnt);
    if (!rok) {
      fprintf(stderr, "[sst_copy] ABORT batch register of %llu file(s) at the dst: st=%d -- see the dst's "
                      "'[sst_direct] register(' line\n", (unsigned long long)cnt, (int)rst);
      return false;
    }
    fprintf(stderr, "[sst_copy] WHOLE: %llu unit(s) on %d stream(s), one batch register at the dst %.1f ms\n",
            (unsigned long long)cnt, nthr, (PhaseNowUs() - _g) / 1e3);
  } else if (!piped) {
    for (auto& b : batches) {
      if (!ship_batch(b)) {
        fprintf(stderr, "[sst_copy] ABORT in the L%d batch (%zu items) -- ownership stays at src\n", b[0]->level, b.size());
        return false;
      }
    }
    // (9) memtable slice LAST (newest versions) at gsn_base, level 0, on stream 0
    if (mem_keys > 0) {
      uint64_t fl = 0;
      if (!ShipFileDirect(menvs[0].get(), mem_path, dfd, /*level=*/0, mem_gsn, mem_small, mem_large, "sst_copy", mem_fidx, &fl)) return false;
      bytes_shipped += fl;
      menvs[0]->DeleteFile(mem_path).PermitUncheckedError();
    }
  }
  const size_t xslices = slices_l1p.load() + (l0x_keys > 0 ? 1 : 0);
  const size_t files = whole_l0.load() + whole_l1p.load() + xslices + (mem_keys > 0 ? 1 : 0);
  fprintf(stderr, "[sst_copy] shipped %zu whole file(s) (L0=%zu L1+=%zu) + %zu extracted slice(s) + %s memtable "
                  "slice (%llu keys), write-once install files=%zu bytes=%.1fMB streams=%d gsn_base=%llu "
                  "window_lo=%llu deepest=L%llu l0_extract=%d%s\n",
          whole_l0.load() + whole_l1p.load(), whole_l0.load(), whole_l1p.load(), xslices, mem_keys ? "1" : "0",
          (unsigned long long)mem_keys, files, bytes_shipped.load() / 1048576.0, streams,
          (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo, (unsigned long long)deepest,
          l0x_keys > 0 ? 1 : 0,
          // [sst_copy pipeline 2026-10-16] appended only when pipelined (no token starts with "files=": the harness
          // gate sums those); [sst_copy pipeline readers 2026-10-16] " readers=N" only when N>1 (N=1 byte-identical)
          piped ? (" pipeline=1 readahead_segs=" + std::to_string(g_mig_copy_pipe_readahead) +
                   (g_mig_copy_pipe_readers > 1 ? " readers=" + std::to_string(g_mig_copy_pipe_readers)
                                                : std::string())).c_str()
                : (g_mig_copy_whole ? " whole=1 register=batch" : ""));   // [sst_copy whole 2026-11-04]
  return true;
}

// [relink §21] one file to batch-register at dst. smallest/largest = src-known USER-key bounds,
// size = file size; if bounds empty or size 0, the dst opens that file (fallback).
struct RelinkRegItem {
  std::string path; int level; uint64_t gsn;
  std::string smallest, largest; uint64_t size;
  // [relink fast-register] only sent when --relink_ship_meta=1 (OP_MIG_RELINK_REG_BATCH2).
  uint64_t num_entries = 0, num_deletions = 0, raw_key_size = 0, raw_value_size = 0;
  uint64_t oldest_ancester_time = 0, file_creation_time = 0;
  // Public RocksDB SST unique ID: empty (legacy/unavailable) or 16 raw bytes.
  std::string unique_id;
};
// src->dst: register ALL files in ONE RPC (OP_MIG_RELINK_REG_BATCH) -> dst does ONE
// RegisterExternalFilesInPlace (1 VersionEdit + 1 LogAndApply). Replaces N per-file RPCs.
// [rename fix 2026-10-10] `sent` (optional) = every request byte was written (the dst may be
// executing the register); `acked` (optional) = its status byte came back (st=1 => the dst
// guarantees nothing is registered: the engine renamed back). sent && !acked = the register state
// at the dst is UNKNOWN -- the rename-mode export reports that as st=2 (see ExportRelink).
static bool send_relink_reg_batch(int dfd, const std::vector<RelinkRegItem>& items,
                                  bool* sent = nullptr, bool* acked = nullptr) {
  const bool meta = (g_relink_ship_meta > 0);
  const bool rename_mode = (g_relink_rename > 0);   // [rename 2026-10-10] (not `rename`: that shadows ::rename)
  bool have_unique_ids = false;
  for (const auto& it : items) {
    if (!it.unique_id.empty()) {
      if (it.unique_id.size() != 16 ||
          std::all_of(it.unique_id.begin(), it.unique_id.end(),
                      [](char c) { return c == 0; })) {
        fprintf(stderr,
                "[relink] invalid stable unique_id for %s (size=%zu)\n",
                it.path.c_str(), it.unique_id.size());
        return false;
      }
      have_unique_ids = true;
    }
  }
  // Opcodes 12 and 19 remain byte-for-byte compatible. Use the versioned
  // opcode only when there is an identity to preserve.
  // [rename 2026-10-10] ... or a rename flag to carry: rename mode always speaks the versioned
  // envelope (21), unique ids or not, and then ALWAYS writes the per-record unique_id_len byte --
  // the dst reads that byte whenever the envelope is versioned (its BATCH3 record loop), so gating
  // it on have_unique_ids alone would desync the stream. inplace: versioned == have_unique_ids, as before.
  const bool versioned = have_unique_ids || rename_mode;
  uint8_t op = versioned
                   ? OP_MIG_RELINK_REG_BATCH3
                   : (meta ? OP_MIG_RELINK_REG_BATCH2
                           : OP_MIG_RELINK_REG_BATCH);
  if (rename_mode) {
    fprintf(stderr, "[relink] register wire v%u flags=rename%s (%zu files; dst renames them into its DB dir)\n",
            static_cast<unsigned>(kRelinkRegisterWireVersion), meta ? "+table_stats" : "", items.size());
  }
  if (have_unique_ids) {
    const size_t id_count = static_cast<size_t>(std::count_if(
        items.begin(), items.end(),
        [](const RelinkRegItem& item) { return !item.unique_id.empty(); }));
    fprintf(stderr,
            "[relink] register wire v%u: stable unique IDs for %zu/%zu "
            "files (table_stats=%d)\n",
            static_cast<unsigned>(kRelinkRegisterWireVersion), id_count,
            items.size(), meta ? 1 : 0);
  }
  uint32_t n = (uint32_t)items.size();
  if (!WriteN(dfd, &op, sizeof(op))) return false;
  if (versioned) {
    uint16_t version = kRelinkRegisterWireVersion;
    uint16_t flags = (meta ? kRelinkRegisterWireFlagTableStats : 0) |
                     (rename_mode ? kRelinkRegisterWireFlagRename : 0);   // [rename 2026-10-10]
    if (!WriteN(dfd, &version, sizeof(version)) ||
        !WriteN(dfd, &flags, sizeof(flags)) ||
        !WriteN(dfd, &n, sizeof(n))) {
      return false;
    }
  } else if (!WriteN(dfd, &n, sizeof(n))) {
    return false;
  }
  for (const auto& it : items) {
    uint16_t pl = (uint16_t)it.path.size(); int32_t lv = it.level;
    uint16_t sl = (uint16_t)it.smallest.size(), ll = (uint16_t)it.largest.size();
    uint64_t gsn = it.gsn, sz = it.size;
    if (!WriteN(dfd, &pl, 2) || (pl && !WriteN(dfd, it.path.data(), pl)) ||
        !WriteN(dfd, &lv, 4) || !WriteN(dfd, &gsn, 8) ||
        !WriteN(dfd, &sl, 2) || (sl && !WriteN(dfd, it.smallest.data(), sl)) ||
        !WriteN(dfd, &ll, 2) || (ll && !WriteN(dfd, it.largest.data(), ll)) ||
        !WriteN(dfd, &sz, 8)) return false;
    if (meta) {
      uint64_t st6[6] = {it.num_entries, it.num_deletions, it.raw_key_size,
                         it.raw_value_size, it.oldest_ancester_time, it.file_creation_time};
      if (!WriteN(dfd, st6, sizeof(st6))) return false;
    }
    if (versioned) {   // [rename 2026-10-10] was have_unique_ids; see the envelope note above
      uint8_t unique_id_len = static_cast<uint8_t>(it.unique_id.size());
      if (!WriteN(dfd, &unique_id_len, sizeof(unique_id_len)) ||
          (unique_id_len != 0 &&
           !WriteN(dfd, it.unique_id.data(), unique_id_len))) {
        return false;
      }
    }
  }
  if (sent != nullptr) *sent = true;   // [rename fix 2026-10-10] the whole request is out
  uint8_t st;
  if (!ReadN(dfd, &st, 1)) return false;   // no status byte: register state at the dst unknown
  if (acked != nullptr) *acked = true;
  return st == 0;
}

// [rename fix 2026-10-11] Is the coordinator still there? `fd` = the OP_MIG_EXPORT control conn
// (HandleConn's cfd). The coordinator sends nothing on it while the export runs (it is blocked in
// ReadN on the status byte), so a socket that became readable carries EOF or a reset -- the
// coordinator process exited, or its abort path closed its src conn after the stopgo watchdog
// tripped -- never a request. Rename mode calls this immediately before the batch-register RPC,
// the point of no return (the dst renames the files INTO its directory and commits; after its ack
// the src drops its MANIFEST entries): with the coordinator gone nobody would SETOWN(1) the dst,
// the dst's import pin dies with the coordinator's dfd, and the dst's next local compaction would
// reclaim the group's ONLY copy. poll(POLLIN[|POLLRDHUP]) then recv(MSG_PEEK|MSG_DONTWAIT): 0 =
// orderly EOF, an error other than EAGAIN/EINTR = reset, pending bytes = a peer that still talks
// (alive), no event = alive and waiting. A peer that vanished WITHOUT a FIN (host crash, link down)
// is not detectable here (no keepalive on the control conn) -- that residual is documented in
// POLLRDHUP is used only where it exists (Linux).
static bool CoordinatorGone(int fd) {
  if (fd < 0) return false;
  struct pollfd pfd{};
  pfd.fd = fd;
  pfd.events = POLLIN;
#ifdef POLLRDHUP
  pfd.events |= POLLRDHUP;
#endif
  const int pr = poll(&pfd, 1, 0);
  if (pr < 0) return errno != EINTR && errno != EAGAIN;   // EBADF/EINVAL: the conn is unusable
  if (pr == 0) return false;                               // nothing pending: alive, waiting for st
  if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) return true;
#ifdef POLLRDHUP
  if (pfd.revents & POLLRDHUP) return true;
#endif
  char b;
  const ssize_t r = recv(fd, &b, 1, MSG_PEEK | MSG_DONTWAIT);
  if (r == 0) return true;                                 // orderly EOF
  if (r < 0) return errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR;
  return false;                                            // bytes pending: a peer that still talks
}

// [stopgo settle 2026-09-18] Gi() (kgstats' GetIntProperty helper) is defined below HandleConn;
// forward-declared so OP_MIG_SETTLE reads the SAME four properties kgstats samples every 2 s.
// [rename 2026-10-10] moved above ExportRelink, which now uses it too (running jobs at the pause).
static uint64_t Gi(rocksdb::DB* db, const char* p);

// [release defer 2026-10-12] Deferred deletion unpin for the relink export (design step (7), release) -- the
// ReEnableDel block in ExportRelink says WHY. Contract: a successful export under --relink_defer_release=1
// leaves its DisableFileDeletions pin held and registers ONE token here (an id in g_relink_release_tokens,
// oldest first, plus the DB it pinned); a consumer pops ONE token and runs EnableFileDeletionsNoFullScan(false)
// -- the fork's variant that drains only the version-set-accounted obsolete list, no directory scan (see
// ReEnableDelAll). Consumers: the OP_MIG_SETOWN add=0 handler (why=setown: the coordinator's post-resume src
// drop, called after its reply byte; pops the OLDEST token), one detached watchdog per token (why=timeout,
// MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS after the arm; it pops ONLY ITS OWN id, so an orphaned token -- an
// export whose SETOWN(0) never came -- cannot be mistaken for a younger export's, and it finds nothing when
// SETOWN got there first), and RelinkDeferredReleaseShutdown (why=shutdown: drains everything, then closes
// the registry). With nothing to pop a consumer returns silently -- baselines and non-deferred runs never
// print a byte from here. Two locks: g_relink_release_mu guards the token state only (short sections: the
// arm's push, the pops), g_relink_release_purge_mu serializes the unpin itself (two consumers never run the
// Enable concurrently) and is taken FIRST by consumers -- the arm takes only the state lock, so a NEXT
// export's scope exit (inside ITS stop window) never waits behind an in-flight purge (0.16-0.34 s at 66 GB,
// unbounded if the CP/HDFS stalls). Lock order purge_mu -> release_mu; the engine mutex is taken inside the
// Enable call with release_mu already dropped. Two back-to-back deferred exports = two tokens, and RocksDB's
// pin counter nests the same way, so the first pop only lowers the counter to 1 (the fork logs "File
// Deletions Enable, but not really enabled" to the RocksDB LOG, no purge) and the second one actually purges
// -- acceptable: the files stay pinned exactly as long as the later export needs them. Closed registry:
// this process never closes its DB (main() accepts forever; run_group SIGKILLs the shards), so
// RelinkDeferredReleaseShutdown has no caller today; it exists so a DB-closing exit path, when one is added,
// drains the tokens synchronously BEFORE Close() and flips g_relink_release_closed, after which a late-waking
// watchdog touches nothing (never a freed DB). One DB per process (g_relink_release_db).
static std::mutex g_relink_release_mu;                 // token state (short sections only)
static std::mutex g_relink_release_purge_mu;           // the unpin itself; taken BEFORE g_relink_release_mu
static std::deque<uint64_t> g_relink_release_tokens;   // pending token ids, oldest first (one per deferred export)
static uint64_t g_relink_release_next_id = 0;
static rocksdb::DB* g_relink_release_db = nullptr;     // the (single) DB those tokens pin
static bool g_relink_release_closed = false;           // set by RelinkDeferredReleaseShutdown
// Pop ONE token under g_relink_release_mu (caller holds it): id == 0 = the oldest, else exactly that id (a
// watchdog's own). false = nothing popped: registry closed, another DB, empty, or that id already consumed.
static bool RelinkReleasePopLocked(rocksdb::DB* db, uint64_t id, int* left) {
  if (g_relink_release_closed || g_relink_release_db != db || g_relink_release_tokens.empty()) return false;
  if (id == 0) {
    g_relink_release_tokens.pop_front();
  } else {
    auto it = std::find(g_relink_release_tokens.begin(), g_relink_release_tokens.end(), id);
    if (it == g_relink_release_tokens.end()) return false;
    g_relink_release_tokens.erase(it);
  }
  *left = (int)g_relink_release_tokens.size();
  return true;
}
// One popped token -> one unpin, timed + logged + one migphase row. Caller holds g_relink_release_purge_mu
// (and NOT g_relink_release_mu: the state lock is dropped before the engine call).
static void RelinkReleaseUnpin(rocksdb::DB* db, const char* why, int left) {
  const uint64_t _p = PhaseNowUs();
  const auto t0 = std::chrono::steady_clock::now();
  ft_crash::Check("src_before_release");   // [ft] step 6 done, step 7 (the release of the dropped files) not started
  RootDB(db)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError();
  ft_crash::Check("src_after_release");    // [ft] the purge has issued the releases (step 7 done at the Storage-CP), nothing acknowledged
  const double ms =
      std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
  // [migphase] P7: release -- the obsolete-file purge the pin held back (one Storage-CP RequestDelete per
  // dropped file in-place, one hdfsDelete per renamed-away path under rename). items=0: the fork returns no
  // purge count. Flushed right here: the watchdog thread has no conn close to land the row for it.
  PhaseAdd("relink", "src", "P7_release", 0, _p, 0, 0);
  // Its own tag (NOT a second '[export TIMING]' line): '[export TIMING] total=' stays exactly one per export
  // for every per-line parser. deferred=1 = log gate token.
  fprintf(stderr, "[export RELEASE] release=%.1fms deferred=1 at=%s pending_left=%d\n", ms, why, left);
  PhaseFlush();
}
// The consumer: ONE token for `db` -- the oldest (id 0: SETOWN) or a specific id (a watchdog's own) -- else a
// silent no-op (nothing pending, that id already consumed, another DB, or registry closed).
// [relink catch-up 2026-10-30] --relink_src_drop_at_setown=0|1 (default 0 = byte-identical). Under the catch-up protocol the
// SOURCE keeps serving the group's reads until the flip, so the in-place export must not unregister the relinked files from
// the source MANIFEST inside the export (the 20:19 mqsg smoke: every group read at the source between the export's src drop
// and the flip came back empty -> ★EMPTY RESPONSES). With the knob the export parks the unregister list here and the
// coordinator's SETOWN(0) on this source performs it (before its reply byte, then the deferred release). Inplace only: rename
// mode must drop at the export (the dst renamed the files away). No SETOWN(0) (aborted migration) = the source keeps its files
// and its ownership, which is the correct abort state.
static int g_relink_src_drop_at_setown = 0;
// [ft 2026-11-04] --wal=1: the write-ahead log is ON (every client Put logged; --wal_sync=1 fsyncs the WAL per write
// group before the ack, the fail-stop model loses the page cache). --wal_dir=<abs> puts it under ROCKSDB_LOCAL_PREFIX
// (compute-node NVMe, env_local_route.h). Archived WALs are kept up to --wal_size_limit_mb (DB::GetUpdatesSince reads
// them for the live catch-up and the memtable-copy rebuild). Default 0 = disableWAL, byte-identical.
static int g_ft_wal = 0;
static int g_ft_wal_sync = 1;
static long long FtEpochMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}
#include "ft_server.inc"   // [ft 2026-11-04] failure-tolerance support (needs the symbols above)
static std::mutex g_relink_pdrop_mu;
static std::vector<std::pair<int, uint64_t>> g_relink_pdrop_files;
static rocksdb::DB* g_relink_pdrop_db = nullptr;
static void RelinkDeferredSrcDrop(rocksdb::DB* db, const char* why) {
  std::vector<std::pair<int, uint64_t>> files;
  {
    std::lock_guard<std::mutex> lk(g_relink_pdrop_mu);
    if (g_relink_pdrop_files.empty() || g_relink_pdrop_db != db) return;
    files.swap(g_relink_pdrop_files); g_relink_pdrop_db = nullptr;
  }
  const uint64_t _p = PhaseNowUs();
  const auto t0 = std::chrono::steady_clock::now();
  rocksdb::UnregisterInPlaceStats ustats;
  const rocksdb::Status us = db->UnregisterFilesInPlace(db->DefaultColumnFamily(), files, &ustats);
  PhaseAdd("relink", "src", "P5_src_drop", 0, _p, 0, files.size());
  fprintf(stderr, "[relink] src drop (deferred to %s): unregistered %llu of %zu relinked file(s) in %.1f ms (skipped_busy=%llu "
                  "skipped_gone=%llu) %s\n", why, (unsigned long long)ustats.dropped, files.size(),
          std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count(),
          (unsigned long long)ustats.skipped_busy, (unsigned long long)ustats.skipped_gone, us.ok() ? "ok" : us.ToString().c_str());
  ft_crash::Check("src_after_drop");   // [ft] step 6 durable in the source MANIFEST, step 7 not started
}
static void RelinkDeferredRelease(rocksdb::DB* db, const char* why, uint64_t id = 0) {
  std::lock_guard<std::mutex> pl(g_relink_release_purge_mu);
  int left = 0;
  {
    std::lock_guard<std::mutex> lk(g_relink_release_mu);
    if (!RelinkReleasePopLocked(db, id, &left)) return;
  }
  RelinkReleaseUnpin(db, why, left);
}
// The arm: ~ReEnableDel on the deferred SUCCESS path, i.e. inside a destructor (implicitly noexcept, so
// nothing may escape). Registers the token and starts its watchdog. A closed registry (a DB-closing exit
// already drained), a failed registration (no memory) or a failed thread creation (pthread_create EAGAIN:
// RLIMIT_NPROC / stack mmap) falls back to today's synchronous unpin on this thread -- never a token
// without a watchdog, never std::terminate.
static void RelinkDeferredReleaseArm(rocksdb::DB* db) {
  const int timeout_ms = g_relink_defer_release_timeout_ms;
  uint64_t id = 0;
  int pending = 0;
  bool armed = false;
  try {
    std::lock_guard<std::mutex> lk(g_relink_release_mu);
    if (!g_relink_release_closed) {
      g_relink_release_db = db;
      id = ++g_relink_release_next_id;
      g_relink_release_tokens.push_back(id);
      pending = (int)g_relink_release_tokens.size();
      armed = true;
    }
  } catch (const std::exception& e) {
    fprintf(stderr, "[export] release DEFERRED: token registration failed (%s) -> releasing now\n", e.what());
    armed = false;
  }
  if (!armed) {
    RootDB(db)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError();
    return;
  }
  fprintf(stderr, "[export] release DEFERRED: deletion pin kept past the export (token #%llu pending=%d; consumed "
                  "by SETOWN(0) or the %d ms watchdog)\n", (unsigned long long)id, pending, timeout_ms);
  try {
    std::thread([db, id, timeout_ms] {   // watchdog: pops only its own id; the closed check guards the DB
      std::this_thread::sleep_for(std::chrono::milliseconds(timeout_ms));
      RelinkDeferredRelease(db, "timeout", id);
    }).detach();
  } catch (const std::system_error& e) {
    fprintf(stderr, "[export] release DEFERRED: watchdog thread failed (%s) -> releasing token #%llu now\n",
            e.what(), (unsigned long long)id);
    RelinkDeferredRelease(db, "nothread", id);   // the state lock is free again here
  }
}
// Drain every pending token synchronously and close the registry. To be called BEFORE the DB is closed (no
// caller today, see above); a watchdog that wakes afterwards returns at the closed check.
[[maybe_unused]] static void RelinkDeferredReleaseShutdown(rocksdb::DB* db) {
  std::lock_guard<std::mutex> pl(g_relink_release_purge_mu);
  for (;;) {
    int left = 0;
    {
      std::lock_guard<std::mutex> lk(g_relink_release_mu);
      if (!RelinkReleasePopLocked(db, 0, &left)) {
        g_relink_release_closed = true;
        g_relink_release_db = nullptr;
        break;
      }
    }
    RelinkReleaseUnpin(db, "shutdown", left);
  }
}

// src-side RELINK export (G5, design §11+§12): FULLY 0-byte, no copy. L1+ aligned whole files are
// HANDED OFF (register at dst + unregister at src); overlapping L0 files are SHARED (register at dst,
// KEPT at src) because they straddle cells. dst registers each via RegisterExternalFileInPlace
// (in-place external_path + per-file GSN). key-range only. [rename 2026-10-10] under
// --relink_mode=rename (g_relink_rename) the same call runs the June baseline instead: src
// PauseBackgroundWork -> dst RENAMES every handed-off file into its own dir (no external_path, no
// NotifyLink: relinked_paths stays EMPTY) -> bucket-pure L0 handed off like L1+, a straddling L0 set
// copy-extracted into one SST -> src unregisters all of it. [gsn window 2026-09-28] gsn_base / gsn_window_lo
// come from the dst's OP_MIG_GETSEQ_RELINK reservation (a fresh window [window_lo, base+1] above the
// dst's sequence, read by the coordinator before the arm): block = gsn_base, L0 = gsn_base-1-j,
// L1+ = gsn_base-(R+level); new redirected writes get > gsn_base+1 (the sentinel). Every GSN must
// stay >= gsn_window_lo or the export aborts before anything is registered. OwnershipFilter cleans
// dormant keys.
// [rename fix 2026-10-10] Return value contract, rename mode: `false` is returned ONLY while the src
// can still guarantee that the dst registered nothing (before the batch RPC, or after the dst's own
// st=1 which means the engine renamed back) -- the coordinator maps st=1 to copy_abort, which
// releases the dst's PREPARE pin. Once the batch has been SENT the dst may hold the ONLY physical
// copy of every renamed file, so (a) a lost register ack sets *registered_at_dst (the OP_MIG_EXPORT
// handler answers st=2 = "register state unknown, keep the dst pin") and (b) a failure AFTER the
// dst's st=0 (the src drop) still returns true with a ★RENAME_INVALID marker: the coordinator
// proceeds to SETOWN(1), the dst owns every byte it holds, and the run_group gate invalidates the
// cell from the marker. inplace: unchanged (false on any failure; a shared file is never the only copy).
// [rename fix 2026-10-11] `coord_fd` = the coordinator's OP_MIG_EXPORT control conn (HandleConn's
// cfd, -1 = unknown): rename mode looks at it right before the batch RPC (CoordinatorGone) and
// returns false with nothing registered when the coordinator is gone (st=1 to a dead peer).
// [OMG design] Source side of an OMG migration (docs/DESIGN.md §2): step ② (memtable copy + SST list with levels),
// step ⑥ (UnregisterFilesInPlace) and step ⑦ (release via the obsolete-file purge); queues the async cache transfer.
static bool ExportRelink(rocksdb::DB *db, int dfd, const MigGroup &g,
                         uint64_t gsn_base, uint64_t gsn_window_lo,
                         const std::string& dhost,
                         int dport,
                         std::vector<std::string> *relinked_paths,
                         std::vector<std::string> *out_warm_prefixes,
                         SelStatsSnapshot *out_sel_snap,
                         bool *registered_at_dst = nullptr,
                         int coord_fd = -1) {
  if (!g.is_range) return false;  // relink = key-range only (G5)
  std::string lo_k = EncKey(g.lo), hi_k = EncKey(g.hi);
  fprintf(stderr, "[export] ENTER grp=[%llu,%llu) gsn_base=%llu window_lo=%llu\n",
          (unsigned long long)g.lo, (unsigned long long)g.hi,
          (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);  // [DBG-HANG]
  // [gsn window 2026-09-28] FAIL CLOSED on a pair that is not a window (1 <= window_lo <= base): the
  // coordinator never forwards one (it aborts on a failed/zero reservation), so this only catches a
  // mismatched binary. Checked before the block is built or anything reaches the dst.
  if (!gsn_window::BaseWindowValid(gsn_base, gsn_window_lo)) {
    fprintf(stderr, "[relink] ERROR GSN window invalid: base=%llu window_lo=%llu (need 1 <= window_lo "
                    "<= base) -- ABORTING relink before any installation (ownership stays at src)\n",
            (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo);
    PhaseFlush();
    return false;
  }
  // [relink fix 2026-06-25] Pin files for the export window. Compaction can mark a to-be-relinked
  // file obsolete and physically DELETE it mid-export, leaving the dst register's
  // SstFileReader.Open() on a vanished file -> hang -> coordinator timeout -> "EXPORT failed".
  // (Confirmed: file 000178.sst was deleted while being relinked; being_compacted_overlap=84.)
  // §12/§14 removed this guard assuming "no-rename => files stable", but COMPACTION deletes files.
  // DisableFileDeletions defers physical deletion until this scope ends; RAII re-enables on every
  // return path. Compaction keeps RUNNING (only deletion is deferred), so it's a short, cheap pin.
  uint64_t _p = PhaseNowUs();
  db->DisableFileDeletions();
  // [release defer 2026-10-12] Step (7) of the design's relink sequence -- release -- belongs OUTSIDE the stop
  // window, but this RAII unpin runs it INSIDE: the fork's EnableFileDeletionsNoFullScan drops the pin counter
  // and, at 0, runs FindObsoleteFiles(no_full_scan) + PurgeObsoleteFiles SYNCHRONOUSLY on this thread -- in-place
  // that is one Storage-CP RequestDelete per file the src drop just unregistered (~0.6 ms x 275 files = 0.16 s at
  // 66 GB; cal1011 G5 srv_s1.log: the '[storage-cp] RequestDelete ok' lines sit between '[export TIMING] total='
  // and '[stopgo] RESUMED', ph_export_rpc 0.746 s vs 0.586 s of timed segments), under rename one hdfsDelete per
  // path the dst already renamed away (~0.34 s) -- all before the export's st byte, i.e. before the coordinator
  // resumes the clients. --relink_defer_release=1 (MIG_RELINK_DEFER_RELEASE, g_relink_defer_release) moves it
  // out: on the SUCCESS path only (defer_release is set right before the final `return true`), ~ReEnableDel
  // keeps the pin and hands ONE release token to RelinkDeferredReleaseArm (registry above this function); the
  // coordinator's post-resume SETOWN(0) on this src consumes it (~5 s after the flip, after its reply byte),
  // and a detached watchdog consumes it after MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS if that SETOWN never comes
  // (coordinator gone). Every failure/abort path keeps today's synchronous unpin (defer_release stays false),
  // so an aborted export leaves the pin balanced exactly as before; gate off = the branch is dead and the log
  // bytes are unchanged. defer_release is declared BEFORE reenable_del so it outlives the destructor that
  // reads it (a local class cannot name an enclosing local directly, hence the pointer member).
  bool defer_release = false;
  struct ReEnableDel {
    rocksdb::DB* d;
    const bool* defer;
    // [multi-mig 2026-08-26] NoFullScan: this unpin was THE double-RequestDelete
    // trigger (0825_chsmk_2 — a later migration's exit scan re-collected the
    // previous migration's still-shared files). See ReEnableDelAll.
    ~ReEnableDel() {
      if (g_relink_defer_release && *defer) { RelinkDeferredReleaseArm(d); return; }   // [release defer 2026-10-12]
      RootDB(d)->EnableFileDeletionsNoFullScan(false).PermitUncheckedError();
    }
  } reenable_del{db, &defer_release};
  // [migphase] relink DOES take a deletion pin — short (ms), but it is not "no pin at all".
  PhaseAdd("relink", "src", "P0_pin_deletions", 0, _p, 0, 0);
  // [export TIMING, 2026-06-27] 4-segment instrumentation of the relink export to find where the
  // ~12s "0-byte" window goes (memtable-extract / GetCFMetaData+classify / batch-register RPC /
  // src-drop). relink-only path — baselines never call ExportRelink, so zero baseline impact.
  auto _et0 = std::chrono::steady_clock::now();
  auto _ems = [](std::chrono::steady_clock::time_point a,
                 std::chrono::steady_clock::time_point b) {
    return std::chrono::duration<double, std::milli>(b - a).count();
  };
  uint64_t _rp = PhaseNowUs();  // [migphase] rolling segment start
  // [memtable block 2026-09-24] The group's memtable slice WITHOUT a flush, as ONE block.
  // relink can't relink a memtable (files only) and a synchronous db->Flush() blocks on write-stall
  // (a hot src cell sits at L0=stop_trigger, so a new L0 queues behind the L0->L1 backlog, ~40 s).
  // So: a memtable-ONLY walk (read_tier=kMemtableTier: reads active + immutable memtables only, makes
  // NO new L0, stall-free) under MigSnapshot, encoded by ExternalMemTableBlockBuilder at ONE seqno
  // (width-1 window = the "external file" shape RocksDB's L0 order check exempts; user keys are
  // unique because the DBIter walk dedups), then -- MIG_MEMTABLE_TRANSPORT=rdma (default) -- copied
  // ONCE into a pinned staging slot and RDMA-WRITTEN into the dst's pinned landing slot, or -- tcp
  // [T6 2026-09-24] -- streamed over this export conn straight into the dst's landing slot; either
  // way installed there as an immutable memtable (OP 23, wire.h) BEFORE the batch register -- newest
  // data first, and if it fails nothing at the dst has changed. Replaces the migmemt_*.sst
  // SstFileWriter extract + batch item (0): no SST build, no HDFS write, no TableReader open at the
  // dst. Tombstones are NOT carried (DBIter hides them; same as the old SST path; the workloads have
  // no deletes). Extracted BEFORE GetColumnFamilyMetaData so a concurrent flush can only DOUBLE-cover
  // a key (this block + a new L0), never drop it. NO fallback: a decline (no verbs / no pool / busy /
  // oversize / dup seq / bad header) or any failure ABORTs the export here.
  // Seqno: gsn_base itself [block-seq 2026-09-25; was gsn_base + 1].
  // [gsn window 2026-09-28] gsn_base is no longer the dst's latest seqno (a number the dst had
  // already used) but base = window_lo + W - 2 inside a FRESH window [window_lo, top = base + 1]
  // that the dst burnt with W sentinel Deletes (OP_MIG_GETSEQ_RELINK) before the coordinator armed
  // the redirect. So for every key of the group: relinked SSTs (gsn_base-1-j and below, all
  // >= window_lo) < this block (gsn_base) < the sentinel (top) < every redirected write (applied at
  // the dst after the reservation => seqno >= top+1). Nothing in the window is destination data:
  // the block no longer shares a number with the dst's own latest write (two single-point L0 files
  // [base,base] in one bucket were an L0-order Corruption at the flush install), and a
  // never-written destination gets window_lo = 1 instead of a block at 1 tied with the first
  // redirected write and files clamped to GSN 0. Because gsn_base < top <= the dst's current
  // sequence, DB::InstallExternalMemTable still needs NO sequence bump and never enters the write
  // thread (the +1 layout's EnterUnbatched queued behind a write leader asleep in a write stall,
  // 0925_cs64g3500t_1: 22.2 s); any stall wait now happens in the reservation, before the arm.
  // Every reservation is a new window, so two relinks into one dst never reuse a block seqno (the
  // OP 10 idle-tombstone path, MemTableSeqMaxClaimed, is not needed on this path).
  uint64_t mem_keys = 0, mem_block_bytes = 0, mem_offsets_bytes = 0, mem_wrs = 0;
  double mem_build_secs = 0, mem_write_secs = 0;
  const bool mem_tcp = MigMemTableTransportTcp();   // [T6] fixed at startup; both migphase/TIMING keys follow it
  const char* const mem_p2_row = mem_tcp ? "P2_memtable_tcp" : "P2_memtable_rdma";
  // [gsn window 2026-09-28] no `?:1` special case: gsn_base >= window_lo >= 1 was checked at entry.
  const uint64_t block_seq = gsn_base;
  auto mem_abort = [&](const std::string& why) {
    fprintf(stderr, "[memtable-block] src: ABORT %s\n", why.c_str());
    PhaseFlush();
    return false;
  };
  auto _et1a = _et0;   // [export TIMING] after the block build (set below)
#ifdef MIGAGENT_LIB
  if (g_migagent_lib && !g_migagent_memtable_block) {
    // [migagent §4.4] flush-before-relink (default): the host paused its writes (on_pause) and the data CF is
    // flushed here, inside the stop-and-go hold, so the walk below finds nothing to ship and the relink moves
    // files only. MIGAGENT_MEMTABLE=block skips this and ships the typed memtable slice instead (below).
    const uint64_t _fp = PhaseNowUs();
    const auto _ft0 = std::chrono::steady_clock::now();
    rocksdb::FlushOptions fo;
    fo.wait = true;
    fo.allow_write_stall = true;
    const rocksdb::Status fs = db->Flush(fo, g_migagent_data_cf);
    if (!fs.ok()) return mem_abort("flush-before-relink: " + fs.ToString());
    fprintf(stderr, "[memtable-block] src: flush-before-relink ok %.1fms grp=[%llu,%llu)\n",
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - _ft0).count(),
            (unsigned long long)g.lo, (unsigned long long)g.hi);
    PhaseAdd("relink", "src", "P1_flush_before_relink", 0, _fp, 0, 0);
  }
#endif
  {
    rocksdb::ReadOptions mro; mro.read_tier = rocksdb::kMemtableTier; mro.fill_cache = false;
    if (g_ft_mode) g_ft_exp_wal_lo = g_ft_last_flushed_seq.load() + 1;   // [ft] before the snapshot: a superset of the unflushed data
    const rocksdb::Snapshot* msnap = MigSnapshot(db); mro.snapshot = msnap;
    if (g_ft_mode) g_ft_exp_seal_seq = msnap->GetSequenceNumber();
    // [T5 2026-09-24] rdma: this side's own pool slot is the staging copy, so it bounds the block.
    // The walk stops at the FIRST entry that would not fit (before Finish(), before the builder's
    // heap grows past the slot; reserve = min(cur-size-all-mem-tables, slot data bytes)) and aborts
    // with both sizes; an absent pool trips on the first entry (an EMPTY slice still ships nothing
    // and does not abort). tcp: no staging slot on this side, the engine's 4 GiB is the only cap.
    const uint64_t slot_cap = g_memtable_pool.slots.empty() ? 0 : g_memtable_pool.data_bytes;
    uint64_t reserve = 0;
    db->GetIntProperty("rocksdb.cur-size-all-mem-tables", &reserve);   // whole-DB upper bound
    if (!mem_tcp) {
      if (reserve > slot_cap) reserve = slot_cap;
    } else if (reserve > kMemTableBlockMaxDataBytes) {
      reserve = kMemTableBlockMaxDataBytes;
    }
    // [parallel memtable 2026-10-25, port of 3f7b96c onto unified-1024] standalone servers build the DBIter slice on
    // MIG_MEMTABLE_BUILD_THREADS workers (common/memtable_block_export.h: populated-extent partitions, one snapshot,
    // ordered concatenation); the library-mode typed path keeps the single builder, which reserves only when used.
    bool use_typed = false;
#ifdef MIGAGENT_LIB
    use_typed = g_migagent_lib && g_migagent_memtable_block;
#endif
    rocksdb::ExternalMemTableBlockBuilder b(static_cast<size_t>(use_typed ? reserve : 0));
    bool oversize = false;
    uint64_t over_need = 0;
    MemTableBlockBuildResult built;
    bool use_built = false;
#ifdef MIGAGENT_LIB
    if (g_migagent_lib && g_migagent_memtable_block) {
      // [migagent §4.4 block] the typed memtable slice (Value / Deletion / SingleDeletion, newest version per
      // key under the snapshot) through the engine's ExportMemTableRange (fork B.1) instead of the DBIter walk,
      // which hides tombstones. tcp has no staging slot, so max_data_bytes=0 (the engine's 4 GiB is the cap).
      uint64_t ndel = 0;
      const rocksdb::Status es = rocksdb::ExportMemTableRange(db, g_migagent_data_cf, lo_k, hi_k, msnap, block_seq,
                                                              mem_tcp ? 0 : slot_cap, &b, &ndel);
      if (es.IsIncomplete()) {
        oversize = true;
        over_need = b.data_size();
      } else if (!es.ok()) {
        db->ReleaseSnapshot(msnap);
        return mem_abort("ExportMemTableRange: " + es.ToString());
      }
      if (b.count() > 0)
        fprintf(stderr, "[memtable-block] src: typed block keys=%llu deletes=%llu bytes=%zu\n",
                (unsigned long long)b.count(), (unsigned long long)ndel, b.data_size());
    } else
#endif
    {
      // The RDMA slot / <4 GiB TCP cap applies to the aggregate, not to each worker; the reserve is divided.
      const uint64_t data_cap = mem_tcp ? kMemTableBlockMaxDataBytes : slot_cap;
      const rocksdb::Status bs = BuildMemTableBlockBalanced(db, mro, g.lo, g.hi, MigMemTableBuildThreads(), block_seq,
          data_cap, static_cast<size_t>(std::min<uint64_t>(reserve, data_cap)), &built);
      if (bs.IsIncomplete() && built.required_bytes > data_cap) {
        oversize = true; over_need = built.required_bytes;
      } else if (!bs.ok()) {
        db->ReleaseSnapshot(msnap);
        return mem_abort("memtable build: " + bs.ToString());
      }
      use_built = true;
    }
    db->ReleaseSnapshot(msnap);
    if (oversize && use_built) {
      if (!mem_tcp && slot_cap == 0)
        return mem_abort(std::string("no landing pool on this node (") +
                         (MigRdmaBuilt() ? "verbs device did not open at startup or the pool "
                                           "registration failed"
                                         : "built without HAVE_IBVERBS") +
                         "; MIG_MEMTABLE_TRANSPORT=rdma needs it, tcp does not)");
      return mem_abort("memtable block needs at least " + std::to_string(over_need) + " bytes > data cap " +
                       std::to_string(mem_tcp ? kMemTableBlockMaxDataBytes : slot_cap) +
                       (mem_tcp ? " bytes (engine limit: <4 GiB)" : " bytes (raise MIG_MEMTABLE_POOL_MB)"));
    }
    if (oversize) {
      if (slot_cap == 0)
        return mem_abort(std::string("no landing pool on this node (") +
                         (MigRdmaBuilt() ? "verbs device did not open at startup or the pool "
                                           "registration failed"
                                         : "built without HAVE_IBVERBS") +
                         "; MIG_MEMTABLE_TRANSPORT=rdma needs it, tcp does not)");   // [verify 2026-09-24] name the build
      return mem_abort("block " + std::to_string(over_need >> 20) + " MB (+" +
                       std::to_string((4 * (b.count() + 1)) >> 20) + " MB offsets) > slot " +
                       std::to_string(g_memtable_pool.data_bytes >> 20) +
                       " MB (raise MIG_MEMTABLE_POOL_MB; walk stopped after " +
                       std::to_string((unsigned long long)b.count()) + " keys, before Finish)");
    }
    auto log_build_detail = [&](double slot_copy_secs) {   // [parallel memtable] = 3f7b96c's line (DBIter path only)
      if (!use_built) return;
      fprintf(stderr, "[memtable-block] src: build_detail workers=%zu scan_build=%.6fs merge=%.6fs "
                      "slot_copy=%.6fs worker_keys_min=%llu worker_keys_max=%llu "
                      "partitions=%zu partition=%.6fs partition_probes=%llu "
                      "estimated_keys=%llu max_partition_keys=%llu\n",
              built.stats.workers, built.stats.scan_build_secs, built.stats.merge_secs, slot_copy_secs,
              (unsigned long long)built.stats.min_worker_keys,
              (unsigned long long)built.stats.max_worker_keys,
              built.stats.partitions, built.stats.partition_secs,
              (unsigned long long)built.stats.partition_probes,
              (unsigned long long)built.stats.estimated_keys,
              (unsigned long long)built.stats.max_partition_keys);
    };
    const bool have_entries = use_built ? !built.offsets.empty() : b.count() > 0;   // Finish() resets the builder
    if (!have_entries) {
      log_build_detail(0);
      fprintf(stderr, "[memtable-block] src: empty memtable slice for [%llu,%llu) - nothing to ship\n",
              (unsigned long long)g.lo, (unsigned long long)g.hi);
      _et1a = std::chrono::steady_clock::now();
      PhaseAdd("relink", "src", "P1_memtable_block", 0, _rp, 0, 0);
      _rp = PhaseNowUs();
      PhaseAdd("relink", "src", mem_p2_row, 0, _rp, 0, 0);
      _rp = PhaseNowUs();
    } else {
      std::string data; std::vector<uint32_t> off;
      if (use_built) {   // the helper's merged block (raw entries + offsets), moved, no copy
        data = std::move(built.data); off = std::move(built.offsets);
        mem_keys = off.size(); mem_block_bytes = data.size(); mem_offsets_bytes = 4 * mem_keys;
      } else {
        rocksdb::SequenceNumber s_min = 0, s_max = 0; uint64_t n = 0;
        rocksdb::Status fs = b.Finish(&data, &off, &s_min, &s_max, &n);
        if (!fs.ok()) return mem_abort("builder: " + fs.ToString());
        mem_keys = n; mem_block_bytes = data.size(); mem_offsets_bytes = 4 * n;
      }
      if (g_ft_mode) { g_ft_exp_mem_keys = mem_keys; g_ft_exp_mem_bytes = mem_block_bytes; }   // [ft]
      const bool verify = MigMemTableVerify();
      // [T4 2026-09-24] One guard for both transports: on every abort path erase the pending entry
      // (if it was registered and OP 24 / the reaper has not taken it yet) and release the staging
      // slot -- but ONLY if the entry was still ours (a taken entry means the slot was released
      // already and may be another export's by now). keep = the dst acked the install. Under tcp
      // slot == nullptr (no staging on this side); MemTablePoolRelease(nullptr) is a no-op.
      struct SrcGuard {
        char* slot; uint64_t lo, hi, seq; bool registered = false; bool keep = false;
        ~SrcGuard() {
          if (keep) return;
          if (registered && !MemTablePendingErase(slot, lo, hi, seq)) return;
          MemTablePoolRelease(slot);
        }
      };
      auto register_pending = [&](SrcGuard& gd) {   // BEFORE [done]: an early OP 24 always finds it
        {
          std::lock_guard<std::mutex> pg(g_memtable_pending_mu);
          g_memtable_pending.push_back({gd.slot, g.lo, g.hi, block_seq,
                                        std::chrono::steady_clock::now()});
        }
        gd.registered = true;
      };
      if (!mem_tcp) {
#ifndef HAVE_IBVERBS
      return mem_abort("built without HAVE_IBVERBS (MIG_MEMTABLE_TRANSPORT=rdma; " +
                       std::to_string((unsigned long long)mem_keys) +
                       " keys in the slice; MIG_MEMTABLE_TRANSPORT=tcp works on this build)");
#else
      if (g_memtable_pool.slots.empty())
        return mem_abort("no landing pool on this node (verbs device did not open at startup)");
      if (!MemTableSlotFits(mem_block_bytes, mem_offsets_bytes))
        return mem_abort("block " + std::to_string(mem_block_bytes >> 20) + " MB (+" +
                         std::to_string(mem_offsets_bytes >> 20) + " MB offsets) > slot " +
                         std::to_string(g_memtable_pool.data_bytes >> 20) +
                         " MB (raise MIG_MEMTABLE_POOL_MB)");
      char* slot = MemTablePoolAcquire();
      if (slot == nullptr) return mem_abort("staging pool busy (every slot pending a flush ack)");
      SrcGuard slot_guard{slot, g.lo, g.hi, block_seq};
      // ONE copy into the pinned slot (recorded in P1's bytes; a later cut may build in place).
      const auto slot_copy_start = std::chrono::steady_clock::now();
      memcpy(slot, data.data(), data.size());
      memcpy(slot + RoundUp8(data.size()), off.data(), mem_offsets_bytes);
      const double slot_copy_secs =
          std::chrono::duration<double>(std::chrono::steady_clock::now() - slot_copy_start).count();
      std::string().swap(data);
      std::vector<uint32_t>().swap(off);
      log_build_detail(slot_copy_secs);
      _et1a = std::chrono::steady_clock::now();
      mem_build_secs = std::chrono::duration<double>(_et1a - _et0).count();
      PhaseAdd("relink", "src", "P1_memtable_block", 0, _rp, mem_block_bytes, mem_keys);
      _rp = PhaseNowUs();
      // ---- OP 23: header (+ our endpoint) -> dst grant -> Connect -> WRITEs -> done -> install ack.
      // The peer is declared AFTER slot_guard so its QP dies before the slot is released on an abort.
      std::string err;
      std::unique_ptr<rdma::RdmaPeer> ph = NewRdmaPeer();
      rdma::RdmaPeer& peer = *ph;
      const std::string local_ip = LocalIpOfSocket(dfd);
      if (!peer.Open(local_ip, &err) ||
          !peer.CreateQp(kRdmaPushWindow, &err, /*remote_write=*/false, /*max_send_sge=*/1)) {
        return mem_abort("rdma setup (local_ip=" + local_ip + "): " + err);
      }
      const uint32_t crc = verify ? MemTableCrc32c(slot, mem_block_bytes) : 0;
      {
        char hdr[1 + kMemTableBlockHdrBytes + kMemTableBlockEndpointBytes];
        size_t o = 0;
        const uint8_t op = OP_MIG_MEMTABLE_BLOCK;
        const uint16_t version = kMemTableBlockWireVersion;
        const uint16_t flags =
            kMemTableBlockWireFlagRdma | (verify ? kMemTableBlockWireFlagVerify : 0);
        const uint16_t src_port = static_cast<uint16_t>(g_my_port);
        const uint64_t u64s[7] = {g.lo, g.hi, block_seq, block_seq, mem_keys, mem_block_bytes,
                                  mem_offsets_bytes};
        const rdma::RdmaEndpoint local = peer.Local();
        memcpy(hdr + o, &op, 1); o += 1;
        memcpy(hdr + o, &version, 2); o += 2;
        memcpy(hdr + o, &flags, 2); o += 2;
        memcpy(hdr + o, &src_port, 2); o += 2;
        memcpy(hdr + o, u64s, sizeof(u64s)); o += sizeof(u64s);
        memcpy(hdr + o, &crc, 4); o += 4;
        memcpy(hdr + o, &local, sizeof(local)); o += sizeof(local);
        if (o != sizeof(hdr) || !WriteN(dfd, hdr, o)) return mem_abort("OP 23 header write");
      }
      char rep[kMemTableBlockReplyBytes];
      if (!ReadN(dfd, rep, sizeof(rep))) return mem_abort("OP 23 reply read (dst closed?)");
      uint8_t status = 0; rdma::RdmaEndpoint dst_ep{};
      uint64_t data_addr = 0, offsets_addr = 0; uint32_t data_rkey = 0;
      {
        size_t o = 0;
        memcpy(&status, rep + o, 1); o += 1;
        memcpy(&dst_ep, rep + o, sizeof(dst_ep)); o += sizeof(dst_ep);
        memcpy(&data_addr, rep + o, 8); o += 8;
        memcpy(&data_rkey, rep + o, 4); o += 4;
        memcpy(&offsets_addr, rep + o, 8); o += 8;
      }
      if (status != MEMTABLE_BLOCK_OK)
        return mem_abort("dst declined status=" + std::to_string(status) + " (" +
                         MemTableBlockStatusName(status) + ")");
      if (RdmaEndpointIsNull(dst_ep) || data_addr == 0 || offsets_addr == 0)
        return mem_abort("dst grant carries no QP/slot");
      if (!peer.Connect(dst_ep, &err)) return mem_abort("rdma connect: " + err);
      // WRITE loop: data in 64 MiB pieces to data_addr, then the offsets to offsets_addr; <=
      // kRdmaPushWindow signaled WRs in flight, completions polled (the rdma_push loop's shape; the
      // dst QP is already RTS, no ready byte). Local = the pool MR (lkey), remote = the dst's pool
      // (one rkey covers data and offsets).
      struct Piece { const char* local; uint64_t remote; uint32_t len; };
      std::vector<Piece> pieces;
      for (uint64_t po = 0; po < mem_block_bytes; po += kRdmaBulkPieceBytes)
        pieces.push_back({slot + po, data_addr + po,
                          static_cast<uint32_t>(std::min<uint64_t>(kRdmaBulkPieceBytes,
                                                                   mem_block_bytes - po))});
      const char* off_base = slot + RoundUp8(mem_block_bytes);
      for (uint64_t po = 0; po < mem_offsets_bytes; po += kRdmaBulkPieceBytes)
        pieces.push_back({off_base + po, offsets_addr + po,
                          static_cast<uint32_t>(std::min<uint64_t>(kRdmaBulkPieceBytes,
                                                                   mem_offsets_bytes - po))});
      const auto t_w = std::chrono::steady_clock::now();
      size_t next = 0, inflight = 0, completed = 0;
      bool stop = false;
      std::string first_err;
      uint64_t wr_ids[kRdmaPushWindow];
      bool failed[kRdmaPushWindow];
      while (next < pieces.size() || inflight > 0) {
        if (std::chrono::duration<double>(std::chrono::steady_clock::now() - t_w).count() > 120.0) {
          if (first_err.empty()) first_err = "120 s wall guard";
          stop = true;
          break;
        }
        while (!stop && next < pieces.size() && inflight < static_cast<size_t>(kRdmaPushWindow)) {
          const Piece& pc = pieces[next];
          if (!peer.PostWrite(next, pc.local, g_memtable_pool.lkey, pc.remote, data_rkey, pc.len,
                              &err)) {
            first_err = "post write: " + err;
            stop = true;
            break;
          }
          next++; inflight++;
        }
        if (inflight == 0) break;
        const int nc = peer.PollCompletions(kRdmaPushWindow, wr_ids, failed, &err);
        if (nc < 0) { first_err = "poll: " + err; stop = true; break; }
        if (nc == 0) { sched_yield(); continue; }
        for (int k = 0; k < nc; k++) {
          if (inflight > 0) inflight--;
          if (failed[k]) {
            // REM_ACCESS_ERR = the dst pool rkey / QP access, RETRY_EXC_ERR = dst QP gone / link died.
            if (first_err.empty()) first_err = "write completion: " + err;
            stop = true;
          } else {
            completed++;
          }
        }
      }
      mem_write_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_w).count();
      mem_wrs = pieces.size();
      const bool all_ok = !stop && completed == pieces.size();
      register_pending(slot_guard);   // [T4] before [done]; erased by the guard on every abort below
      {
        char dn[kMemTableBlockDoneBytes];
        const uint8_t done = all_ok ? 0 : 1;
        memcpy(dn, &done, 1);
        memcpy(dn + 1, &mem_write_secs, 8);
        if (!WriteN(dfd, dn, sizeof(dn))) return mem_abort("OP 23 done write");
      }
      char ack[kMemTableBlockAckBytes];   // read even after done=1 so the conn stays parseable
      if (!ReadN(dfd, ack, sizeof(ack))) return mem_abort("OP 23 install ack read (dst closed?)");
      peer.Close();   // QP gone before the slot can be reused or freed
      if (!all_ok)
        return mem_abort("rdma write failed after " + std::to_string(completed) + "/" +
                         std::to_string(pieces.size()) + " pieces: " + first_err);
      uint8_t ist = 0; uint64_t memtable_id = 0; double install_secs = 0;
      memcpy(&ist, ack, 1); memcpy(&memtable_id, ack + 1, 8); memcpy(&install_secs, ack + 9, 8);
      if (ist != 0) return mem_abort("dst install failed (st=" + std::to_string(ist) + ")");
      slot_guard.keep = true;   // now the block's second copy until OP 24 / the flush timeout
      g_mig_export_keys.fetch_add(mem_keys, std::memory_order_relaxed);
      g_mig_export_bytes.fetch_add(mem_block_bytes, std::memory_order_relaxed);
      fprintf(stderr, "[memtable-block] src: keys=%llu bytes=%.1fMB build=%.3fs write=%.3fs "
                      "(wrs=%llu verify=%d dst_install=%.3fs id=%llu seq=%llu transport=rdma)\n",
              (unsigned long long)mem_keys, mem_block_bytes / 1048576.0, mem_build_secs,
              mem_write_secs, (unsigned long long)mem_wrs, verify ? 1 : 0, install_secs,
              (unsigned long long)memtable_id, (unsigned long long)block_seq);
      PhaseAdd("relink", "src", mem_p2_row, 0, _rp, mem_block_bytes + mem_offsets_bytes, mem_wrs);
      _rp = PhaseNowUs();
#endif
      } else {
      // ---- [T6 2026-09-24] tcp: SAME header (flags Tcp, no endpoint) -> [status u8] -> the data in
      // 64 MiB write()s then the offsets, all on THIS conn -> [done] -> install ack. No staging slot
      // on this side (the stream reads the builder's buffers), so the src needs neither a pool nor
      // verbs; the dst lands the bytes in its pool slot or an ad-hoc buffer. The pending entry (slot
      // nullptr) exists only so the OP 24 round trip is answered and logged like the rdma one.
      log_build_detail(0);
      _et1a = std::chrono::steady_clock::now();
      mem_build_secs = std::chrono::duration<double>(_et1a - _et0).count();
      PhaseAdd("relink", "src", "P1_memtable_block", 0, _rp, mem_block_bytes, mem_keys);
      _rp = PhaseNowUs();
      SrcGuard tcp_guard{nullptr, g.lo, g.hi, block_seq};
      const uint32_t crc = verify ? MemTableCrc32c(data.data(), mem_block_bytes) : 0;
      {
        char hdr[1 + kMemTableBlockHdrBytes];
        size_t o = 0;
        const uint8_t op = OP_MIG_MEMTABLE_BLOCK;
        const uint16_t version = kMemTableBlockWireVersion;
        const uint16_t flags =
            kMemTableBlockWireFlagTcp | (verify ? kMemTableBlockWireFlagVerify : 0);
        const uint16_t src_port = static_cast<uint16_t>(g_my_port);
        const uint64_t u64s[7] = {g.lo, g.hi, block_seq, block_seq, mem_keys, mem_block_bytes,
                                  mem_offsets_bytes};
        memcpy(hdr + o, &op, 1); o += 1;
        memcpy(hdr + o, &version, 2); o += 2;
        memcpy(hdr + o, &flags, 2); o += 2;
        memcpy(hdr + o, &src_port, 2); o += 2;
        memcpy(hdr + o, u64s, sizeof(u64s)); o += sizeof(u64s);
        memcpy(hdr + o, &crc, 4); o += 4;
        if (o != sizeof(hdr) || !WriteN(dfd, hdr, o)) return mem_abort("OP 23 header write");
      }
      uint8_t status = 0;
      if (!ReadN(dfd, &status, kMemTableBlockTcpReplyBytes))
        return mem_abort("OP 23 reply read (dst closed?)");
      if (status != MEMTABLE_BLOCK_OK)
        return mem_abort("dst declined status=" + std::to_string(status) + " (" +
                         MemTableBlockStatusName(status) + ")");
      // Stream: data in kRdmaBulkPieceBytes (64 MiB) write()s, then the offsets in one. A short
      // write means the conn died -> abort here (the dst reads exactly data_size + offsets_bytes
      // before the done message, so nothing else is parseable).
      const auto t_w = std::chrono::steady_clock::now();
      size_t pieces = 0;
      for (uint64_t po = 0; po < mem_block_bytes; po += kRdmaBulkPieceBytes) {
        const size_t len =
            static_cast<size_t>(std::min<uint64_t>(kRdmaBulkPieceBytes, mem_block_bytes - po));
        if (!WriteN(dfd, data.data() + po, len))
          return mem_abort("tcp data write failed at " + std::to_string(po >> 20) + " MB of " +
                           std::to_string(mem_block_bytes >> 20) + " MB");
        pieces++;
      }
      if (!WriteN(dfd, off.data(), mem_offsets_bytes)) return mem_abort("tcp offsets write failed");
      pieces++;
      mem_write_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_w).count();
      mem_wrs = pieces;
      std::string().swap(data);
      std::vector<uint32_t>().swap(off);
      register_pending(tcp_guard);   // [T4] before [done]
      {
        char dn[kMemTableBlockDoneBytes];
        const uint8_t done = 0;   // every write() completed (a failed one aborted above)
        memcpy(dn, &done, 1);
        memcpy(dn + 1, &mem_write_secs, 8);
        if (!WriteN(dfd, dn, sizeof(dn))) return mem_abort("OP 23 done write");
      }
      char ack[kMemTableBlockAckBytes];
      if (!ReadN(dfd, ack, sizeof(ack))) return mem_abort("OP 23 install ack read (dst closed?)");
      uint8_t ist = 0; uint64_t memtable_id = 0; double install_secs = 0;
      memcpy(&ist, ack, 1); memcpy(&memtable_id, ack + 1, 8); memcpy(&install_secs, ack + 9, 8);
      if (ist != 0) return mem_abort("dst install failed (st=" + std::to_string(ist) + ")");
      tcp_guard.keep = true;   // the pending entry stays until OP 24 / the flush timeout
      g_mig_export_keys.fetch_add(mem_keys, std::memory_order_relaxed);
      g_mig_export_bytes.fetch_add(mem_block_bytes, std::memory_order_relaxed);
      fprintf(stderr, "[memtable-block] src: keys=%llu bytes=%.1fMB build=%.3fs write=%.3fs "
                      "(wrs=%llu verify=%d dst_install=%.3fs id=%llu seq=%llu transport=tcp)\n",
              (unsigned long long)mem_keys, mem_block_bytes / 1048576.0, mem_build_secs,
              mem_write_secs, (unsigned long long)mem_wrs, verify ? 1 : 0, install_secs,
              (unsigned long long)memtable_id, (unsigned long long)block_seq);
      PhaseAdd("relink", "src", mem_p2_row, 0, _rp, mem_block_bytes + mem_offsets_bytes, mem_wrs);
      _rp = PhaseNowUs();
      }
    }
  }
  // [no-rename relink] (inplace, the default) dst references the relinked SSTs IN PLACE via
  // external_path (no rename, no physical move), so the src file set is stable for the duration of
  // this call. With nothing mutating or moving files, the old race guards (PauseBackgroundWork /
  // the Unpin restore guard) are unnecessary and were removed — compaction keeps running; only the
  // deletion pin above remains.
  // [rename 2026-10-10] (--relink_mode=rename) the dst RENAMES the handed-off files into its own
  // directory, so no in-flight src compaction/flush may hold one of them as an input or produce
  // one after the classify snapshot: the src quiesces background work HERE (PauseBackgroundWork =
  // wait until every running compaction/flush has finished, then suppress new scheduling;
  // db_impl_compaction_flush.cc) and holds it until after the src drop. The wait is the measured
  // baseline cost (migphase relink/src/P0_wait_compaction, items = running jobs at entry; [export
  // TIMING] wait_compaction=). It sits after the memtable block (extracted before the pause; stopgo
  // scope=all parks every write, so a flush between block and pause only double-covers a key) and
  // before GetColumnFamilyMetaData (so the snapshot is final). ResumeBg is declared in THIS scope,
  // after reenable_del: it runs on every return path, AFTER the src drop and BEFORE the deletion
  // pin is released (reverse declaration order).
  auto _et1 = std::chrono::steady_clock::now();  // [export TIMING] after the memtable block (P1 + P2)
  auto _et1w = _et1;                             // [export TIMING] after the rename-mode bg quiesce (== _et1 when inplace)
  struct ResumeBg {
    rocksdb::DB* d; bool on;
    ~ResumeBg() { if (on) d->ContinueBackgroundWork().PermitUncheckedError(); }
  } resume_bg{db, false};
  uint64_t rename_nrun = 0;      // running compactions + flushes when the pause was requested
  double rename_wait_s = 0.0;    // the PauseBackgroundWork wait
  if (g_relink_rename) {
    const uint64_t _w = PhaseNowUs();
    rename_nrun = Gi(db, "rocksdb.num-running-compactions") + Gi(db, "rocksdb.num-running-flushes");
    fprintf(stderr, "[relink] rename: waiting for %llu running compactions/flushes (PauseBackgroundWork)\n",
            (unsigned long long)rename_nrun);
    const rocksdb::Status ps = db->PauseBackgroundWork();
    if (!ps.ok()) {   // never returns non-OK today (db_impl_compaction_flush.cc); fail closed anyway
      fprintf(stderr, "[relink] ★RENAME_INVALID PauseBackgroundWork failed: %s -- ABORTING relink before any "
                      "registration (ownership stays at src)\n", ps.ToString().c_str());
      PhaseFlush();
      return false;
    }
    resume_bg.on = true;
    _et1w = std::chrono::steady_clock::now();
    rename_wait_s = std::chrono::duration<double>(_et1w - _et1).count();
    PhaseAdd("relink", "src", "P0_wait_compaction", 0, _w, 0, rename_nrun);
    _rp = PhaseNowUs();   // P1_classify must not include the wait
    fprintf(stderr, "[relink] rename: bg quiesced after %.1f s (jobs at entry=%llu)\n", rename_wait_s,
            (unsigned long long)rename_nrun);
  }
  fprintf(stderr, "[export] GetCFMetaData begin\n");  // [DBG-HANG]
  rocksdb::ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  fprintf(stderr, "[export] GetCFMetaData done levels=%zu\n", meta.levels.size());  // [DBG-HANG]

  // [src-memory 2026-09-21] Capture resident table properties once for the
  // registration-stat optimization. raw_key_size / raw_value_size are the only
  // two of its six fields absent from GetColumnFamilyMetaData. This path is
  // intentionally separate from block-cache warmup, whose prefixes come from
  // MANIFEST unique IDs below. GetPropertiesOfResidentTables directly
  // enumerates the table cache without recording hits or reading shared
  // storage.
  //
  // ★ This used to call GetPropertiesOfAllTables, justified by "max_open_files
  // is unset => infinite table cache => every live file is preloaded". That
  // premise died on 2026-09-20 when a finite max_open_files became mandatory:
  // with eviction live, a non-resident file fell through
  // Version::GetTableProperties to an actual NewRandomAccessFile +
  // ReadTableProperties, i.e. a synchronous HDFS read per file INSIDE the
  // cutover -- and GetPropertiesOfAllTables aborts the whole collection on the
  // first file it cannot read, so one such file dropped the stats for all of
  // them.
  //
  // A file the source does not have open simply ships no stats (the six fields
  // stay 0). The destination then reads that file's properties itself, lazily,
  // on first use -- which is exactly the "residency is the selection" rule: the
  // source hands over what it has in memory, nothing more. See
  // the design notes.
  std::unordered_map<uint64_t, std::shared_ptr<const rocksdb::TableProperties>>
      resident_props;
  std::unordered_map<uint64_t, std::pair<uint64_t, uint64_t>> raw_by_num;
  const bool need_resident_props = g_relink_ship_meta > 0;
  if (need_resident_props) {
    rocksdb::Status rps = RootDB(db)->GetPropertiesOfResidentTables(
        db->DefaultColumnFamily(), &resident_props);
    if (!rps.ok()) {
      fprintf(stderr,
              "[relink] src: resident table-properties snapshot unavailable; "
              "continuing without optional raw-size stats (%s)\n",
              rps.ToString().c_str());
      resident_props.clear();
    }
    if (g_relink_ship_meta > 0) {
      for (const auto &kv : resident_props) {
        if (!kv.second) continue;
        raw_by_num[kv.first] = {kv.second->raw_key_size,
                                kv.second->raw_value_size};
      }
      fprintf(stderr,
              "[relink] ship-meta: raw sizes for %zu resident files "
              "(table cache only; no HDFS reads)\n",
              raw_by_num.size());
    }
  }
  // [§21] capture src-known user-key bounds + size per file so the dst can skip the per-file HDFS open.
  struct RegSrc { std::string path; int level; uint64_t num; std::string smallest, largest; uint64_t size;
                  uint64_t nent = 0, ndel = 0, rks = 0, rvs = 0, oat = 0, fct = 0;
                  std::string unique_id;
                  // [relink L0 order 2026-10-10] largest_seqno from GetColumnFamilyMetaData: the L0
                  // newest-first order key (file number is only the tie-break, see the sort below).
                  uint64_t lseq = 0;
                  // [rename 2026-10-10] num_entries / num_deletions as GetColumnFamilyMetaData reports
                  // them, independent of --relink_ship_meta (nent/ndel above are the SHIPPED stats and
                  // stay 0 under ship_meta=0): the copy-extract's per-input key-count check reads these.
                  uint64_t nent_cf = 0, ndel_cf = 0; };
  // [relink fast-register] copy the four stats GetColumnFamilyMetaData already gave us plus the
  // raw_* pair looked up above. With --relink_ship_meta=0 every field stays 0 and the wire is
  // the old opcode-12 payload.
  auto fill_stats = [&](RegSrc& r, const rocksdb::SstFileMetaData& f) {
    r.unique_id = f.unique_id;
    if (g_relink_ship_meta <= 0) return;
    r.nent = f.num_entries; r.ndel = f.num_deletions;
    r.oat = f.oldest_ancester_time; r.fct = f.file_creation_time;
    auto rit = raw_by_num.find(f.file_number);
    if (rit != raw_by_num.end()) { r.rks = rit->second.first; r.rvs = rit->second.second; }
    else r.nent = 0;  // no raw sizes => do not claim supplied stats; dst reads this one file
  };
  std::vector<RegSrc> relink;   // L1+ whole files (handoff)
  std::vector<RegSrc> l0;       // overlapping L0 (inplace: share; rename: handoff or copy-extract); .lseq/.num = order
  int straddle = 0;
  int l0_straddle = 0;   // [rename 2026-10-10] overlapping L0 files NOT wholly inside [lo,hi) (counted in rename mode only)
  int bc_overlap = 0;  // overlapping files being_compacted (in-flight compaction; diagnostic)
  uint64_t _nall = 0;  // [migphase] ALL files scanned (classify is O(all files), not O(moved files))
  for (const auto& L : meta.levels) {
    for (const auto& f : L.files) {
      _nall++;
      std::string fpath = f.external_path.empty()
                              ? g_db_path + f.name
                              : f.external_path;
      bool overlaps = (f.smallestkey < hi_k && f.largestkey >= lo_k);
      if (overlaps && f.being_compacted) bc_overlap++;
      bool wholly_in = (f.smallestkey >= lo_k && f.largestkey < hi_k);
      if (L.level == 0) {  // [§12] L0 straddles cells -> SHARE (relink by ref + keep at src)
        if (overlaps) {
          RegSrc r{fpath, 0, f.file_number, f.smallestkey, f.largestkey,
                   f.size, 0, 0, 0, 0, 0, 0, {}};
          fill_stats(r, f);
          r.lseq = f.largest_seqno;                                   // [relink L0 order 2026-10-10]
          r.nent_cf = f.num_entries; r.ndel_cf = f.num_deletions;     // [rename 2026-10-10]
          // [rename 2026-10-10] rename mode cannot share: a wholly-in (bucket-pure) L0 is handed off
          // like L1+ (renamed + dropped at src); if ANY overlapping L0 straddles, the whole overlapping
          // L0 set is copy-extracted instead (below) and the src keeps its files.
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
          if ((g_relink_rename || g_migagent_lib) && !wholly_in) l0_straddle++;   // [migagent review 2026-10-20] lib mode: in-place too
#else
          if (g_relink_rename && !wholly_in) l0_straddle++;
#endif
          l0.push_back(std::move(r));
        }
        continue;
      }
      if (wholly_in) {
        RegSrc r{fpath, L.level, f.file_number, f.smallestkey, f.largestkey,
                 f.size, 0, 0, 0, 0, 0, 0, {}};
        fill_stats(r, f);
        relink.push_back(std::move(r));
      }
      else if (overlaps) straddle++;  // aligned_sst => should be 0; warn (would lose data)
    }
  }
  fprintf(stderr, "[relink] export identified L1+=%zu l0=%zu straddle=%d being_compacted_overlap=%d\n",
          relink.size(), l0.size(), straddle, bc_overlap);
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
  if (g_relink_rename || g_migagent_lib)   // which L0 route this export takes (decided by the classify)
    fprintf(stderr, "[relink] %s: L0 %s (overlapping=%zu straddling=%d)\n", g_relink_rename ? "rename" : "inplace(lib)",
#else
  if (g_relink_rename)   // [rename 2026-10-10] which L0 route the baseline takes (decided by the classify)
    fprintf(stderr, "[relink] rename: L0 %s (overlapping=%zu straddling=%d)\n",
#endif
            l0.empty() ? "nothing to move"
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
                       : (l0_straddle ? "copy-extract (src keeps its L0)"
                                      : (g_relink_rename ? "handoff (renamed like L1+)" : "shared by reference")),
#else
                       : (l0_straddle ? "copy-extract (src keeps its L0)" : "handoff (renamed like L1+)"),
#endif
            l0.size(), l0_straddle);
  auto _et2 = std::chrono::steady_clock::now();  // [export TIMING] after GetCFMetaData + classify
  // [migphase] P1: metadata-only "extract" — GetColumnFamilyMetaData (O(all files), db_mutex) +
  // [lo,hi) classify. bytes=0 because relink reads no key bytes; items = ALL files scanned.
  ft_crash::Check("src_after_memtable");   // [ft] step 2 half done: the memtable copy is at the destination, no files yet
  PhaseAdd("relink", "src", "P1_classify", 0, _rp, 0, _nall);
  _rp = PhaseNowUs();
  if (straddle) {  // [relink fix] aligned config => 0 straddle. If any, ABORT (silent skip=data loss).
    fprintf(stderr, "[relink] ERROR %d straddling L1+ file(s) in [%llu,%llu) — ABORTING relink "
            "(would lose data). Ensure keygroup_aligned_sst=1 and migrate_kg [lo,hi) are multiples "
            "of key_space/keygroup_align_groups (and align_groups is a multiple of num_shards).\n",
            straddle, (unsigned long long)g.lo, (unsigned long long)g.hi);
    PhaseFlush();
    return false;  // inplace: nothing to restore (compaction was never paused); rename: ResumeBg + ReEnableDel unwind
  }

  // [rename 2026-10-10] L0 under the rename baseline (inplace never enters this block; l0 stays the
  // SHARED set). No straddle: every overlapping L0 is bucket-pure -> handoff (renamed at the dst,
  // GSN L0Offset newest-first exactly like the shared layout, and dropped from the src MANIFEST
  // with the L1+ files). Any straddle: the June a86699d copy-extract -- read ALL overlapping L0
  // newest-first, keep the newest version of every user key in [lo,hi), write ONE SstFileWriter
  // file into this DB's dir (the dst renames it away like any other item) and register it as the
  // single L0 item at gsn_window::L0Offset(0) (R = 1 for LayoutFits); the src KEEPS its straddling
  // L0 files (its OwnershipFilter reclaims the range after SETOWN(0)). Fixes over a86699d: any
  // SstFileReader Open / iterator status error ABORTS the export (a86699d `continue`d past an
  // unopenable file and registered the merged SST as complete = silent loss); inputs are ordered by
  // largest_seqno desc, not file number ([relink L0 order 2026-10-10]); per-input keys-in-range are
  // counted and checked against the file's own num_entries where that is decidable, and the merged
  // count against the keys written. Precondition (unchanged from June and from the OP 23 block): the
  // workloads have no user deletes -- SstFileReader's user iterator hides tombstones, so a key
  // deleted in a newer L0 but present in an older one would be resurrected at the dst.
  bool l0_handoff = false;        // rename: L0 items are renamed + dropped at src
  bool l0_extracted = false;      // rename: L0 items replaced by ONE copy-extracted SST, src keeps its L0
  int l0_extract_inputs = 0;      // rename: overlapping L0 files merged into the extract
  uint64_t l0_extract_bytes = 0, l0_extract_keys = 0;
  auto _et2x = _et2;              // [export TIMING] after the copy-extract (== _et2 when none)
  // [rename fix 2026-10-10] The copy-extracted SST is written into THIS DB's directory under a name
  // ParseFileName never matches, so no obsolete-file scan ever reclaims it; only the dst's rename
  // takes it away. Every export failure after it was written (LayoutFits, the batch RPC, a dst
  // register failure -> the engine renamed it back) would otherwise leave one orphan per aborted
  // straddling-L0 export (June had the same leak). Scope-exit delete unless the dst owns it (keep =
  // true right after the batch RPC succeeded); an ENOENT after a lost ack (the dst did rename it)
  // is harmless. `p` stays empty when no extract was written.
  struct DropExtract {
    rocksdb::Env* e; std::string p; bool keep = false;
    ~DropExtract() { if (!keep && !p.empty()) e->DeleteFile(p).PermitUncheckedError(); }
  } drop_extract{db->GetEnv(), {}};
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
  // [migagent review 2026-10-20] In library mode the SAME copy-extract runs for in-place relink: the KV server hides
  // a shared L0 file's foreign keys at read time (DefaultOwner) and drops them at compaction, a host like MyRocks
  // serves every key it holds, so a straddling L0 must never be shared whole. The extract is registered at the dst
  // by reference like any other in-place item (its path is in this DB's dir; the src never lists it in its MANIFEST).
  if ((g_relink_rename || g_migagent_lib) && !l0.empty()) {
#else
  if (g_relink_rename && !l0.empty()) {
#endif
    if (l0_straddle == 0) {
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
      if (g_relink_rename) l0_handoff = true;   // in-place (lib): bucket-pure L0 stays SHARED by reference
#else
      l0_handoff = true;
#endif
    } else {
      const uint64_t _x = PhaseNowUs();
      auto x_abort = [&](const std::string& why) {
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
        fprintf(stderr, "[relink] ★%s L0 copy-extract: %s -- ABORTING relink before any "
                        "registration (ownership stays at src)\n", g_relink_rename ? "RENAME_INVALID" : "INPLACE_INVALID",
                why.c_str());
#else
        fprintf(stderr, "[relink] ★RENAME_INVALID L0 copy-extract: %s -- ABORTING relink before any "
                        "registration (ownership stays at src)\n", why.c_str());
#endif
        PhaseFlush();
        return false;
      };
      // newest first: largest_seqno desc, file number desc as the tie-break ([relink L0 order 2026-10-10])
      std::sort(l0.begin(), l0.end(), [](const RegSrc& a, const RegSrc& b) {
        return a.lseq != b.lseq ? a.lseq > b.lseq : a.num > b.num; });
      std::map<std::string, std::string> latest;  // user key (BE) -> value; emplace keeps the first = newest
#ifdef MIGAGENT_LIB
      std::map<std::string, MigRawEntry> raw;     // [migagent 2026-10-21] lib: newest version per key, deletions kept
      const bool lib_raw = g_migagent_lib;
#endif
      rocksdb::Options sstopt; sstopt.env = db->GetEnv();   // read + write on the DB's env (HDFS); default
                                                            // BytewiseComparator == the DB's (ExportSst does the same)
      uint64_t seen_total = 0;
      for (const auto& f0 : l0) {
#ifdef MIGAGENT_LIB
        if (lib_raw) {   // raw merge (deletions kept); the same per-input accounting as the vanilla branch below
          uint64_t seen = 0; std::string why;
          if (!MigagentMergeRaw(db->GetEnv(), {f0.path}, lo_k, hi_k, &raw, &seen, &why)) return x_abort(why);
          const bool f_in = (f0.smallest >= lo_k && f0.largest < hi_k);
          if (f_in && f0.nent_cf > 0 && seen == 0)
            return x_abort("wholly-in " + f0.path + " has num_entries=" + std::to_string(f0.nent_cf) +
                           " but yielded 0 entries in its own range");
          if (f_in && seen > f0.nent_cf)
            return x_abort("wholly-in " + f0.path + " yielded " + std::to_string(seen) + " entries > num_entries=" +
                           std::to_string(f0.nent_cf));
          seen_total += seen;
          l0_extract_inputs++;
          continue;
        }
#endif
        rocksdb::SstFileReader r(sstopt);
        const rocksdb::Status os = r.Open(f0.path);
        if (!os.ok()) return x_abort("SstFileReader open " + f0.path + ": " + os.ToString());
        rocksdb::ReadOptions rro; rro.fill_cache = false;
        std::unique_ptr<rocksdb::Iterator> it(r.NewIterator(rro));
        uint64_t seen = 0;
        for (it->Seek(lo_k); it->Valid() && it->key().compare(hi_k) < 0; it->Next()) {
          latest.emplace(it->key().ToString(), it->value().ToString());
          seen++;
        }
        if (!it->status().ok()) return x_abort("iterator over " + f0.path + ": " + it->status().ToString());
        // per-input count vs the file's own num_entries: decidable only for a file wholly inside
        // [lo,hi) that holds at least one LIVE entry (num_entries > num_deletions; [rename fix
        // 2026-10-11] an all-tombstone file, num_entries == num_deletions, legitimately yields 0 keys
        // to the user iterator, which hides tombstones). 0 keys from such a file = the reader saw
        // nothing of a file the MANIFEST says is there (comparator / open-path / truncation
        // problem); more keys than entries is impossible. Fewer is legal (several versions of one
        // user key under a snapshot, or deletions) and only noted.
        const bool f_in = (f0.smallest >= lo_k && f0.largest < hi_k);
        if (f_in && f0.nent_cf > f0.ndel_cf) {
          if (seen == 0)
            return x_abort("wholly-in " + f0.path + " has num_entries=" + std::to_string(f0.nent_cf) +
                           " but yielded 0 keys in its own range");
          if (seen > f0.nent_cf)
            return x_abort("wholly-in " + f0.path + " yielded " + std::to_string(seen) + " keys > num_entries=" +
                           std::to_string(f0.nent_cf));
          if (seen < f0.nent_cf)
            fprintf(stderr, "[relink] rename: note %s yielded %llu of num_entries=%llu (multi-version/deletions)\n",
                    f0.path.c_str(), (unsigned long long)seen, (unsigned long long)f0.nent_cf);
        }
        seen_total += seen;
        l0_extract_inputs++;
      }
      // (latest.size() <= seen_total holds by construction -- exactly one emplace per key seen -- so
      // [rename fix 2026-10-11] the former `latest.size() > seen_total` abort, which could never fire,
      // is gone; seen_total stays for the diagnostic line below.)
#ifdef MIGAGENT_LIB
      if (lib_raw)   // the key set (deletions with an empty value) for the range / emptiness / count checks below
        for (const auto& kv : raw) latest.emplace(kv.first, kv.second.value);
#endif
      l0.clear();   // the inputs stay at the src; from here l0 = the extract item (or nothing)
      if (latest.empty()) {
        fprintf(stderr, "[relink] rename: copy-extract read 0 keys in [%llu,%llu) from %d overlapping L0 "
                        "(bounds-only overlap); no L0 item\n",
                (unsigned long long)g.lo, (unsigned long long)g.hi, l0_extract_inputs);
      } else {
        const std::string xpath = g_db_path + "/migrelink_l0_" +
            std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
        rocksdb::SstFileWriter w(rocksdb::EnvOptions(), sstopt);
        rocksdb::Status ws = w.Open(xpath);
        if (!ws.ok()) return x_abort("SstFileWriter open " + xpath + ": " + ws.ToString());
        uint64_t written = 0;
#ifdef MIGAGENT_LIB
        uint64_t x_dels = 0;
        if (lib_raw) {
          for (const auto& kv : raw) {   // map order == bytewise key order, as SstFileWriter requires
            ws = kv.second.del ? w.Delete(kv.first) : w.Put(kv.first, kv.second.value);
            if (!ws.ok()) break;
            written++; if (kv.second.del) x_dels++;
          }
        } else
#endif
        for (const auto& kv : latest) {   // map order == bytewise key order, as SstFileWriter requires
          ws = w.Put(kv.first, kv.second);
          if (!ws.ok()) break;
          written++;
        }
        rocksdb::ExternalSstFileInfo xinfo;
        if (ws.ok()) ws = w.Finish(&xinfo);
        // ws.ok() here implies written == latest.size() (the loop breaks on the first failed Put), so
        // the one decidable mismatch is the file's own entry count against the keys written
        // ([rename fix 2026-10-11]: the implied `written != latest.size()` test is gone).
        if (!ws.ok() || (xinfo.num_entries != 0 && xinfo.num_entries != written)) {
          db->GetEnv()->DeleteFile(xpath).PermitUncheckedError();   // best effort: no orphan in the src dir
          return x_abort("SstFileWriter " + xpath + ": " + (ws.ok() ? "key count mismatch" : ws.ToString()) +
                         " (written=" + std::to_string(written) + " merged=" + std::to_string(latest.size()) +
                         " file_entries=" + std::to_string(xinfo.num_entries) + ")");
        }
        drop_extract.p = xpath;   // [rename fix 2026-10-10] from here the file exists: ours until the dst renames it
        RegSrc x{xpath, 0, 0, latest.begin()->first, latest.rbegin()->first, xinfo.file_size,
                 0, 0, 0, 0, 0, 0, {}};   // stats 0 => the dst reads the properties block of this one file
        l0.push_back(std::move(x));
        l0_extract_bytes = xinfo.file_size; l0_extract_keys = written;
        g_mig_export_keys.fetch_add(written, std::memory_order_relaxed);
        g_mig_export_bytes.fetch_add(xinfo.file_size, std::memory_order_relaxed);
#ifdef MIGAGENT_LIB  // [unified 2026-10-24] library-mode variant; the #else branch is the pre-merge code verbatim
        fprintf(stderr, "[relink] %s: L0 copy-extract %d files -> %s keys=%llu (of %llu read) bytes=%.1fMB "
                        "(src keeps its L0)\n", g_relink_rename ? "rename" : "inplace(lib)",
#else
        fprintf(stderr, "[relink] rename: L0 copy-extract %d files -> %s keys=%llu (of %llu read) bytes=%.1fMB "
                        "(src keeps its L0)\n",
#endif
                l0_extract_inputs, xpath.c_str(), (unsigned long long)written,
                (unsigned long long)seen_total, xinfo.file_size / 1048576.0);
#ifdef MIGAGENT_LIB
        if (lib_raw)
          fprintf(stderr, "[relink] inplace(lib)/rename: raw copy-extract carried %llu deletions of %llu keys\n",
                  (unsigned long long)x_dels, (unsigned long long)written);
#endif
      }
      l0_extracted = true;
      // [migphase] P1_l0_extract: the baseline's only real data movement -- bytes = the SST written, items = keys
      PhaseAdd("relink", "src", "P1_l0_extract", 0, _x, l0_extract_bytes, l0_extract_keys);
      _rp = PhaseNowUs();
      _et2x = std::chrono::steady_clock::now();
    }
  }

  // Derive stable block-cache prefixes from MANIFEST unique IDs, independently
  // of table-cache residency. This preserves hot data blocks even when their
  // TableReader was evicted, and performs no HDFS reads.
  if (out_warm_prefixes != nullptr && MigWarmupOn()) {
    out_warm_prefixes->clear();
    std::vector<uint64_t> warm_file_numbers;
    warm_file_numbers.reserve(relink.size() + l0.size());
    for (const auto &rf : relink)
      warm_file_numbers.push_back(rf.num);
    for (const auto &f0 : l0)
      warm_file_numbers.push_back(f0.num);
    std::unordered_map<uint64_t, std::string> prefix_by_file;
    rocksdb::Status prefix_status = RootDB(db)->GetBlockCacheKeyPrefixes(
        db->DefaultColumnFamily(), warm_file_numbers, &prefix_by_file);
    if (!prefix_status.ok()) {
      fprintf(stderr,
              "[warmup] src: stable cache-prefix snapshot unavailable; "
              "continuing without block-cache state (%s)\n",
              prefix_status.ToString().c_str());
    } else {
      out_warm_prefixes->reserve(prefix_by_file.size());
      for (uint64_t file_number : warm_file_numbers) {
        auto it = prefix_by_file.find(file_number);
        if (it != prefix_by_file.end()) {
          out_warm_prefixes->push_back(it->second);
        }
      }
    }
    fprintf(stderr,
            "[warmup] src: captured %zu/%zu stable block-cache prefixes "
            "from MANIFEST metadata (table-cache independent, no HDFS reads)\n",
            out_warm_prefixes->size(), warm_file_numbers.size());
  }

  // [sst access stats 2026-10-04] MIG_CACHE_SELECT=file: snapshot the relinked files' per-SST counters
  // NOW, while their TableReaders are still in this node's table cache -- the drop below makes them
  // obsolete and PurgeObsoleteFiles evicts the readers (see SelStatsSnapshot). Taken for the block AND
  // the table hand-off (either may run alone), filtered by the relinked file numbers (relink + L0).
  if (out_sel_snap != nullptr && MigCacheSelectOn() && (MigWarmupOn() || MigTableWarmupOn())) {
    std::unordered_set<uint64_t> mine;
    for (const auto &rf : relink) mine.insert(rf.num);
    for (const auto &f0 : l0) mine.insert(f0.num);
    std::vector<rocksdb::SstAccessStats> all;
    const rocksdb::Status sst = rocksdb::GetSstAccessStats(db, nullptr, &all);
    out_sel_snap->now_micros = rocksdb::SstAccessStatsNowMicros(db);
    SelWindowInfo win;
    if (!sst.ok()) {
      out_sel_snap->err = sst.ToString();
    } else {
      out_sel_snap->taken = true;
      std::vector<rocksdb::SstAccessStats> own;
      for (const rocksdb::SstAccessStats &a : all) {
        if (mine.count(a.file_number) != 0) own.push_back(a);
      }
      // [2026-10-05] over this node's own window (the same kind of window the destination uses)
      out_sel_snap->files = SelWindowedStats(own, out_sel_snap->now_micros,
                                             std::numeric_limits<uint64_t>::max(), &win);
    }
    fprintf(stderr,
            "[warmup] src: select snapshot before the src drop: %zu/%zu relinked files with an "
            "open reader (%s) window_s=%.1f window_from=%s in_window=%zu since_open=%zu\n",
            out_sel_snap->files.size(), mine.size(),
            out_sel_snap->taken ? "ok" : out_sel_snap->err.c_str(), win.window_s, win.from,
            win.in_window, win.since_open);
  }

  // [§14] GSN layout (newest->oldest): [memtable block 2026-09-24/25] the memtable slice = the OP 23
  // block installed at dst as an immutable memtable at seqno gsn_base (no file, no batch item, no
  // sequence bump -- see block_seq above); L0 = gsn_base-1-j; L1+ handoff below. Redirected live
  // writes (armed after the reservation, real seqno > top = gsn_base+1) stay newest. [§21] ALL files
  // go in ONE batch RPC -> dst RegisterExternalFilesInPlace (1 VersionEdit + 1 LogAndApply);
  // src-known user-key bounds + size let the dst skip the per-file HDFS open. If this RPC fails
  // AFTER the block was installed, the dst holds a block at gsn_base it does not own: ownership
  // stays at src (coordinator abort), no read is ever routed to dst, and [own-before-add
  // 2026-10-10] the coordinator's PREPARE pin keeps those keys until its control connection closes
  // on abort; only then does the dst's OwnershipFilter reclaim them at the next compaction of that
  // L0 -- the same exposure the old memtable SST had.
  // [gsn window 2026-09-28] The whole layout lives in the dst's reserved window
  // [gsn_window_lo, gsn_base+1]: the formulas are unchanged, and with gsn_base = window_lo + W - 2
  // they stay inside iff R + deepest_level <= W - 2 (common/gsn_window.h LayoutFits; W sizes R for
  // the worst L0 the stop trigger allows, one slot per L1+ level). The old
  // `gsn_base > off ? gsn_base - off : 0` clamp is gone: a GSN below window_lo would either collide
  // with destination data or (at 0) lose the file order, so the export FAILS CLOSED here, before
  // any file is registered (the batch below is the first thing the dst sees of the files). The
  // memtable block may already be installed at this point -- it has to be extracted before
  // GetColumnFamilyMetaData (see the block comment above), so R is only known now -- which is the
  // existing post-block abort path described just above (block at gsn_base, not owned by the dst).
  const uint64_t R = l0.size();
  {
    uint64_t deepest = 0;   // deepest handed-off L1+ level; 0 = no L1+ file moves
    for (const auto& rf : relink) deepest = std::max<uint64_t>(deepest, (uint64_t)rf.level);
    uint64_t need = 0, have = 0;
    if (!gsn_window::LayoutFits(gsn_base, gsn_window_lo, R, deepest, &need, &have)) {
      fprintf(stderr, "[relink] ERROR GSN window too small: need %llu slots, window has %llu "
                      "(base=%llu window_lo=%llu L0=%llu deepest_level=%llu L1+=%zu) -- ABORTING relink "
                      "before any registration (ownership stays at src)\n",
              (unsigned long long)need, (unsigned long long)have, (unsigned long long)gsn_base,
              (unsigned long long)gsn_window_lo, (unsigned long long)R, (unsigned long long)deepest,
              relink.size());
      PhaseFlush();
      return false;
    }
  }
  std::vector<RelinkRegItem> batch;
  batch.reserve(relink.size() + l0.size());
  // (1) L1+ whole files (handoff): GSN = gsn_base - (1 + R + level-1).
  for (const auto& rf : relink) {
    // +1 = the memtable block on top; L1->R+1, L2->R+2
    uint64_t gsn = 0;
    if (!gsn_window::GsnAt(gsn_base, gsn_window::L1PlusOffset(R, (uint64_t)rf.level), gsn_window_lo,
                           &gsn)) {   // unreachable after LayoutFits; kept fail-closed
      fprintf(stderr, "[relink] ERROR GSN window too small at L%d (base=%llu window_lo=%llu R=%llu) -- "
                      "ABORTING relink before any registration\n",
              rf.level, (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo,
              (unsigned long long)R);
      PhaseFlush();
      return false;
    }
    batch.push_back({rf.path, rf.level, gsn, rf.smallest, rf.largest, rf.size,
                     rf.nent, rf.ndel, rf.rks, rf.rvs, rf.oat, rf.fct,
                     rf.unique_id});
    // [rename 2026-10-10] rename mode shares nothing: no path list, so the coordinator's NotifyLink is a no-op
    if (relinked_paths && !g_relink_rename) relinked_paths->push_back(rf.path);  // CP NotifyLink (shared-file refcount++)
    g_mig_relink_files.fetch_add(1, std::memory_order_relaxed);
  }
  // (2) [§12] overlapping L0 (share): FLUSH-ORDER GSN (newest => highest, in [gsn_base-R, gsn_base-1]).
  //     NOT unregistered at src (shared); OwnershipFilter+refcount reclaim. [rename 2026-10-10] in rename
  //     mode these are the handed-off L0 (renamed + dropped at src) or the single copy-extracted SST.
  // [relink L0 order 2026-10-10] RENAME MODE: newest first by largest_seqno (file number desc only as
  // the tie-break), not by file number. This fork has intra-L0 compaction (compaction_picker_level.cc):
  // its output takes a file number ABOVE a concurrently started flush that holds NEWER data, so
  // ordering by number gives the older merged file the higher GSN and lets a stale value shadow a
  // newer one at the dst. Stock RocksDB orders L0 by seqno for the same reason, and the rename
  // copy-extract's newest-per-key merge above uses the same order. A file registered in place
  // carries smallest_seqno = largest_seqno = its GSN (db_impl.cc RegisterExternalFilesInPlace), which
  // lies in a window below every later write of that DB, so chained relinks keep the order too.
  // [rename fix 2026-10-10] INPLACE keeps the file-number order it always had (`a.num > b.num`).
  // ★ KNOWN LATENT HAZARD ON THE DEFAULT PATH -- DECISION PENDING (2026-10-11): with
  // intra-L0 compaction an L0 compaction OUTPUT can get a HIGHER file number than a concurrent flush
  // that holds NEWER data, so ordering by number gives the OLDER merged file the HIGHER GSN at the
  // destination and a stale value can shadow a newer one there. The seqno order used in rename mode
  // is the right one for in-place too, but the task rule is that the default path stays
  // byte-identical (migration_breakdown / GSN layout of an in-place cell = the deployed engine's), so
  // the in-place fix lands only with an explicit sign-off (the isolation invariant +
  // the design notes entry), not as a side effect of the rename baseline.
  if (g_relink_rename)
    std::sort(l0.begin(), l0.end(), [](const RegSrc& a, const RegSrc& b) {
      return a.lseq != b.lseq ? a.lseq > b.lseq : a.num > b.num; });  // newest first (seqno)
  else
    std::sort(l0.begin(), l0.end(), [](auto& a, auto& b) { return a.num > b.num; });  // newest first (number)
  for (size_t j = 0; j < l0.size(); ++j) {
    uint64_t gsn = 0;   // gsn_base-1 = newest
    if (!gsn_window::GsnAt(gsn_base, gsn_window::L0Offset((uint64_t)j), gsn_window_lo,
                           &gsn)) {   // unreachable after LayoutFits; kept fail-closed
      fprintf(stderr, "[relink] ERROR GSN window too small at L0 #%zu (base=%llu window_lo=%llu R=%llu) "
                      "-- ABORTING relink before any registration\n",
              j, (unsigned long long)gsn_base, (unsigned long long)gsn_window_lo, (unsigned long long)R);
      PhaseFlush();
      return false;
    }
    batch.push_back({l0[j].path, 0, gsn, l0[j].smallest, l0[j].largest, l0[j].size,
                     l0[j].nent, l0[j].ndel, l0[j].rks, l0[j].rvs,
                     l0[j].oat, l0[j].fct, l0[j].unique_id});
    if (relinked_paths && !g_relink_rename) relinked_paths->push_back(l0[j].path);  // CP NotifyLink (refcount++); [rename] none
    g_mig_relink_files.fetch_add(1, std::memory_order_relaxed);
  }

  // Table-cache warmup is a separate, best-effort data plane. Capture only
  // source identities here, while the Version still contains the handed-off
  // L1+ files. After registration, a bounded zero-copy snapshot retains each
  // immutable metadata bundle before unregister/eviction; the worker only
  // serializes those retained bytes and never opens an SST. The memtable block
  // (OP 23) is not a file at all and is deliberately excluded.
  std::vector<rocksdb::TableCacheWarmupRequest> table_warmup_requests;
  // [rename 2026-10-10] never in rename mode: the stream is matched at the dst by fd.external_path,
  // which renamed files do not have (run_group + the startup check keep the policy at none|meta anyway).
  if (MigTableWarmupOn() && !g_relink_rename) {
    table_warmup_requests.reserve(relink.size() + l0.size());
    for (const auto& rf : relink) {
      table_warmup_requests.push_back({rf.num, rf.path});
    }
    for (const auto& f0 : l0) {
      table_warmup_requests.push_back({f0.num, f0.path});
    }
  }
  // [migphase] bytes *relocated* by reference (never copied) — the denominator that makes the
  // 0-byte claim quantitative: P2 wire bytes ~ O(N * path len), this is what those paths stand for.
  uint64_t _rel_bytes = mem_block_bytes;   // [memtable block 2026-09-24] the OP 23 block's data_size
  for (const auto& rf : relink) _rel_bytes += rf.size;
  for (const auto& f0 : l0) _rel_bytes += f0.size;
  _rp = PhaseNowUs();
  // [§21] ONE batch RPC for all N files (1 LogAndApply at dst; 0 per-file HDFS opens via src bounds).
  // [rename fix 2026-10-10] rename mode: once the request is fully SENT the dst may have moved every
  // file into its own directory, so a failure WITHOUT the dst's status byte (sent && !acked) is not
  // "nothing registered" -- it is reported through *registered_at_dst (-> st=2, dst pin kept). An
  // acked st=1 is lossless (the engine renamed back) and stays the plain `return false` (-> st=1).
  // inplace: the out-params are ignored, so the st byte is unchanged.
  // [rename fix 2026-10-11] POINT OF NO RETURN, rename mode: once the batch below is on the wire the
  // dst renames the files into its own directory and commits, and after its ack the src drops them
  // from its MANIFEST. The coordinator's stopgo watchdog (SO_RCVTIMEO on its control conns, default
  // 3600 s) kept running through the unbounded P0_wait_compaction above; when it trips the
  // coordinator aborts (pin_hold_abort closes its src conn = THIS export's coord_fd) and nobody will
  // ever SETOWN(1) the dst, whose import pin dies with the coordinator -> its local compaction would
  // reclaim the group's only copy. So look at the coordinator socket NOW: EOF/reset = abort here
  // with NOTHING registered (st=1 to a dead peer; the memtable block installed above is pinned data
  // the dst reclaims when the pin dies, the src still holds every byte). Residual: a trip in the
  // milliseconds between this check and the dst's commit is not caught (cell INVALID with the dst
  // holding the only copy until the coordinator exits). inplace: never checked (a shared file is
  // never the only copy; the default path stays byte-identical).
  if (g_relink_rename && !batch.empty() && CoordinatorGone(coord_fd)) {
    fprintf(stderr, "[relink] ★RENAME_INVALID coordinator control connection is gone (EOF/reset on the "
                    "OP_MIG_EXPORT conn: its stopgo watchdog tripped during the compaction wait?) -- ABORTING "
                    "relink before any registration (%zu files stay at the src, ownership stays at src)\n",
            batch.size());
    PhaseFlush();
    return false;
  }
  if (!batch.empty()) {
    fprintf(stderr, "[relink] export: batch-register %zu files in 1 RPC\n", batch.size());
    bool reg_sent = false, reg_acked = false;
    const bool reg_ok = send_relink_reg_batch(dfd, batch, &reg_sent, &reg_acked);
    if (!reg_ok) {
      if (g_relink_rename && reg_sent && !reg_acked) {
        if (registered_at_dst != nullptr) *registered_at_dst = true;
        fprintf(stderr, "[relink] ★RENAME_INVALID batch-register RPC lost its reply after the request was "
                        "sent: the dst may hold the only copy of %zu renamed files -- export FAILED with "
                        "st=2 (register state unknown; the coordinator must keep the dst pin)\n", batch.size());
      }
      PhaseFlush();
      return false;
    }
    drop_extract.keep = true;   // [rename fix 2026-10-10] the dst renamed the extract away; it is the dst's now
  }

  // Registration has succeeded, so every external path is now meaningful at
  // the destination. Before dropping the source Version, take a cheap
  // payload-zero-copy snapshot: it only acquires bounded no-touch cache refs
  // long enough to retain immutable shared bundle ownership. The worker then
  // owns those references, so transport can continue after source unregister
  // without extending migration completion.
  if (!table_warmup_requests.empty()) {
    std::vector<rocksdb::TableCacheWarmupSnapshotEntry> snapshot_entries;
    rocksdb::TableCacheWarmupTransferStats snapshot_stats;
    rocksdb::Status snapshot_status = RootDB(db)->SnapshotTableCacheWarmupEntries(
        db->DefaultColumnFamily(), table_warmup_requests,
        MigCacheMaxEntryBytes(), &snapshot_entries, &snapshot_stats);
    if (!snapshot_status.ok()) {
      fprintf(stderr,
              "[warmup:table] src: zero-copy snapshot failed; optional "
              "handoff dropped (%s)\n",
              snapshot_status.ToString().c_str());
    } else if (!snapshot_entries.empty()) {
      // Bound retained snapshot memory before enqueueing. Filtering in the
      // worker would be too late: every queued job would still pin all source
      // bundles while waiting for its socket turn.
      const size_t max_entry_bytes = MigCacheMaxEntryBytes();
      const size_t max_total_bytes = MigTableCacheMaxTotalBytes();
      size_t accounted_bytes = 0;
      uint64_t skipped_total_limit = 0;
      std::vector<rocksdb::TableCacheWarmupSnapshotEntry> bounded_entries;
      bounded_entries.reserve(std::min<size_t>(
          snapshot_entries.size(), static_cast<size_t>(kTableWarmupMaxEntries)));
      for (auto& entry : snapshot_entries) {
        bool valid = !entry.external_file.empty() &&
                     entry.external_file.size() <= kTableWarmupMaxPathBytes &&
                     (entry.unique_id.empty() || entry.unique_id.size() == 16) &&
                     !entry.ranges.empty() &&
                     entry.ranges.size() <= kTableWarmupMaxRangesPerEntry;
        size_t entry_bytes = 0;
        if (valid) {
          for (const auto& range : entry.ranges) {
            if (range.data == nullptr || range.data->empty() ||
                range.data->size() > std::numeric_limits<uint32_t>::max() ||
                range.offset > entry.file_size ||
                range.data->size() > entry.file_size - range.offset ||
                entry_bytes > max_entry_bytes ||
                range.data->size() > max_entry_bytes - entry_bytes) {
              valid = false;
              break;
            }
            entry_bytes += range.data->size();
          }
        }
        size_t entry_overhead = 0;
        if (valid &&
            (entry.external_file.size() >
                 std::numeric_limits<size_t>::max() - sizeof(entry) ||
             entry.unique_id.size() >
                 std::numeric_limits<size_t>::max() - sizeof(entry) -
                     entry.external_file.size() ||
             entry.ranges.size() >
                 (std::numeric_limits<size_t>::max() - sizeof(entry) -
                  entry.external_file.size() - entry.unique_id.size()) /
                     sizeof(rocksdb::TableCacheWarmupSnapshotRange))) {
          valid = false;
        }
        if (valid) {
          entry_overhead = sizeof(entry) + entry.external_file.size() +
                           entry.unique_id.size() +
                           entry.ranges.size() *
                               sizeof(rocksdb::TableCacheWarmupSnapshotRange);
        }
        if (!valid || bounded_entries.size() >= kTableWarmupMaxEntries ||
            entry_overhead > max_total_bytes ||
            entry_bytes > max_total_bytes - entry_overhead ||
            accounted_bytes > max_total_bytes - entry_overhead - entry_bytes) {
          ++skipped_total_limit;
          continue;
        }
        accounted_bytes += entry_overhead + entry_bytes;
        bounded_entries.push_back(std::move(entry));
      }
      snapshot_entries.clear();

      if (bounded_entries.empty()) {
        fprintf(stderr,
                "[warmup:table] src: all resident bundles exceeded the "
                "bounded snapshot limits; optional handoff dropped\n");
      } else {
        TableCacheWarmupJob job{dhost, dport, std::move(bounded_entries),
                                snapshot_stats, skipped_total_limit,
                                accounted_bytes, {}, false};
        // [sst access stats 2026-10-04] select=file: each entry's file -> the source's counters, read
        // NOW (still before the src drop below): the table snapshot holds exactly the readers open at
        // this moment, including ones a lookup opened during the batch-register RPC, which the block
        // catalog's earlier SelStatsSnapshot could not have seen (it would report them as cold,
        // rate 0, the opposite of a just-demanded reader). Falls back to that snapshot if the read
        // fails. Path -> file number via the requests (the engine rejected any mismatch).
        if (MigCacheSelectOn()) {
          std::vector<rocksdb::SstAccessStats> fresh;
          uint64_t fresh_now = 0;
          const bool fresh_ok = rocksdb::GetSstAccessStats(db, nullptr, &fresh).ok();
          if (fresh_ok) {
            fresh_now = rocksdb::SstAccessStatsNowMicros(db);
            SelWindowInfo win;   // [2026-10-05] the same window as the block catalog's
            fresh = SelWindowedStats(fresh, fresh_now, std::numeric_limits<uint64_t>::max(), &win);
          }
          const std::vector<rocksdb::SstAccessStats> &src_stats =
              fresh_ok ? fresh : (out_sel_snap != nullptr ? out_sel_snap->files : fresh);
          const uint64_t src_now =
              fresh_ok ? fresh_now : (out_sel_snap != nullptr ? out_sel_snap->now_micros : 0);
          job.sel_valid = fresh_ok || (out_sel_snap != nullptr && out_sel_snap->taken);
          if (job.sel_valid) {
            std::unordered_map<std::string, uint64_t> number_of_path;
            for (const auto &req : table_warmup_requests) number_of_path[req.external_file] = req.file_number;
            std::unordered_map<uint64_t, const rocksdb::SstAccessStats *> stats_of_number;
            for (const auto &a : src_stats) stats_of_number[a.file_number] = &a;
            job.sel_stats.resize(job.entries.size());
            for (size_t k = 0; k < job.entries.size(); ++k) {
              auto n = number_of_path.find(job.entries[k].external_file);
              if (n == number_of_path.end()) continue;
              auto a = stats_of_number.find(n->second);
              if (a == stats_of_number.end()) continue;   // no open reader now: cold
              SelTableStat &st = job.sel_stats[k];
              st.hits = a->second->fg_data_block_hits;
              st.misses = a->second->fg_data_block_misses;
              st.age_micros = src_now > a->second->open_time_micros
                                  ? src_now - a->second->open_time_micros : 0;
            }
          }
        }
        if (g_table_cache_warmup_dispatcher == nullptr ||
            !g_table_cache_warmup_dispatcher->TrySubmit(std::move(job))) {
          fprintf(stderr,
                  "[warmup:table] src: bounded queue full; optional "
                  "table-cache handoff dropped (migration remains complete)\n");
        }
      }
    } else {
      fprintf(stderr,
              "[warmup:table] src: no resident metadata bundles to snapshot; "
              "handoff skipped\n");
    }
  }
  auto _et3 = std::chrono::steady_clock::now();  // [export TIMING] after batch-register RPC (dst install)
  // [migphase] P3b: the whole "transfer+install" of relink = ONE RPC whose payload is N paths, and
  // the dst-side VersionEdit/LogAndApply it triggers. bytes = bytes made visible at dst by reference.
  PhaseAdd("relink", "src", "P3b_register_rpc", 0, _rp, _rel_bytes, batch.size());
  _rp = PhaseNowUs();

  // (3) src drop: unregister the relinked L1+ files from src's MANIFEST. No-rename: the physical
  // SST stays put on HDFS and is now shared (dst references it via external_path); the shared-file
  // refcount (NotifyCreate=1 on flush, NotifyLink++ on relink by the coordinator) keeps it alive
  // until both owners RequestDelete it. Dropping the src MANIFEST ref alone never deletes the file.
  // [§21] batch the src-drop: N L1+ files in ONE LogAndApply + ONE Version install (was N
  // per-file UnregisterFileInPlace = N fsyncs + N O(all-files) Version rebuilds — the bulk
  // of the post-batch-register window). L0 stay shared (not dropped).
  // [rename 2026-10-10] rename mode: the handed-off L0 leave the src too (the dst renamed them), the
  // copy-extracted SST was never in the src MANIFEST, and a straddling L0 set stays. The engine's
  // skip counters come back through the new out-param: skipped_busy MUST be 0 here (PauseBackgroundWork
  // has been held since before the classify snapshot, so no file is being_compacted) -- a busy skip or
  // a failed LogAndApply leaves the src MANIFEST naming paths the dst already renamed away (the next
  // src compaction/reopen fails on FileNotFound). Both are ★RENAME_INVALID, but [rename fix 2026-10-10]
  // the export still ACKS st=0: the dst has acked the register, so it holds the ONLY physical copy of
  // every renamed file, and a failed export here would make the coordinator copy_abort -> close dfd ->
  // ~ImportGuard -> Retained()==false, after which the dst's absorption compactions (local, through
  // the OwnershipFilter) drop the whole handed-off set -- data nowhere. Returning true lets the
  // coordinator SETOWN(1) the dst (it then owns every byte it holds); the src's dangling MANIFEST
  // entries are an INVALID-cell cleanup, not a loss, and run_group's rename gate withholds DONE from
  // the marker. inplace: as before, a skip only leaves a shared reference and the Status is not consulted.
  std::vector<std::pair<int, uint64_t>> to_unreg;
  to_unreg.reserve(relink.size() + (l0_handoff ? l0.size() : 0));
  for (const auto& rf : relink) to_unreg.emplace_back(rf.level, rf.num);
  if (l0_handoff) for (const auto& f0 : l0) to_unreg.emplace_back(0, f0.num);
  rocksdb::UnregisterInPlaceStats ustats;
  rocksdb::Status us;
  if (g_relink_src_drop_at_setown && !g_relink_rename) {   // [relink catch-up 2026-10-30] see g_relink_src_drop_at_setown
    { std::lock_guard<std::mutex> lk(g_relink_pdrop_mu); g_relink_pdrop_files = to_unreg; g_relink_pdrop_db = db; }
    fprintf(stderr, "[relink] src drop DEFERRED to SETOWN(0): %zu relinked file(s) stay in the source MANIFEST until the flip "
                    "(catch-up protocol: the source serves the group's reads until then)\n", to_unreg.size());
  } else {
    us = db->UnregisterFilesInPlace(db->DefaultColumnFamily(), to_unreg, &ustats);
  }
  // [rename fix 2026-10-11] skipped_gone > 0 is an invariant failure as well: under
  // PauseBackgroundWork nothing can remove a file from this Version between the classify snapshot
  // and this drop, so an entry the engine no longer finds means the pause did not hold (the engine's
  // own 'skipped_already_gone' stderr line is not in run_group's gate regex; this marker is).
  if (g_relink_rename && (!us.ok() || ustats.skipped_busy > 0 || ustats.skipped_gone > 0)) {
    fprintf(stderr, "[relink] ★RENAME_INVALID src unregister %s (dropped=%llu skipped_busy=%llu skipped_gone=%llu "
                    "of %zu): %s -- the dst acked the register and holds the only copy, so the export still "
                    "acks st=0 (dst SETOWN(1) proceeds; cell INVALID, src MANIFEST needs cleanup)\n",
            !us.ok() ? us.ToString().c_str()
            : ustats.skipped_busy > 0 ? "skipped being_compacted files"
                                      : "skipped already-gone files",
            (unsigned long long)ustats.dropped, (unsigned long long)ustats.skipped_busy,
            (unsigned long long)ustats.skipped_gone, to_unreg.size(),
            (us.ok() && ustats.skipped_busy == 0)
                ? "the pause invariant did not hold (a file left the src Version during the export)"
                : "the src MANIFEST still names paths the dst renamed away");
    PhaseFlush();   // no return: see the contract in the ExportRelink header comment
  }
  auto _et4 = std::chrono::steady_clock::now();  // [export TIMING] after src-drop (src install)
  // [migphase] P5: src-side commit — drop the handed-off L1+ refs (1 LogAndApply). L0 stay shared.
  PhaseAdd("relink", "src", "P5_src_drop", 0, _rp, 0, to_unreg.size());
  // [rename 2026-10-10] mode= L0_handoff= L0_extract_files= appended so srv_s<src>.log alone identifies
  // the cell (L0_shared counts the L0 ITEMS of the batch: shared files under inplace, renamed files or
  // the one extract under rename; L0_extract_files = overlapping L0 files merged into that extract).
  fprintf(stderr, "[relink] memtable_keys=%llu block=%.1fMB(+%.1fMB offsets) wrs=%llu build=%.3fs "
                  "write=%.3fs transport=%s L1+_handoff=%zu L0_shared=%zu (files 0-byte, no copy; "
                  "memtable slice = one block, no flush) mode=%s L0_handoff=%zu L0_extract_files=%d\n",
          (unsigned long long)mem_keys, mem_block_bytes / 1048576.0, mem_offsets_bytes / 1048576.0,
          (unsigned long long)mem_wrs, mem_build_secs, mem_write_secs, mem_tcp ? "tcp" : "rdma",
          relink.size(), l0.size(), g_relink_rename ? "rename" : "inplace",
          l0_handoff ? l0.size() : (size_t)0, l0_extracted ? l0_extract_inputs : 0);
  // [export TIMING] 5-segment breakdown of the relink export window (ms). Pairs with migration_breakdown
  // copying_export. [memtable block 2026-09-24] memtable_block = memtable-tier walk + block build (+ copy
  // into the staging slot under rdma) (was memtable_extract = the §14 SST); memtable_rdma = OP 23 (grant +
  // Connect + RDMA WRITEs + done + the dst's install ack) -- or memtable_tcp= [T6] (status + stream +
  // done + install ack) when MIG_MEMTABLE_TRANSPORT=tcp; getcfmeta_classify = GetColumnFamilyMetaData (O(all
  // files), under db_mutex) + [lo,hi) classify; register_rpc = batch RPC + dst RegisterExternalFiles
  // (1 LogAndApply + InstallSuperVersion O(all files)); src_drop = UnregisterFilesInPlace (1 LogAndApply +
  // InstallSuperVersion O(all files)). Both installs also wait in the manifest_writers_ FIFO behind
  // in-flight compactions (being_compacted_overlap above).
  // [rename 2026-10-10] wait_compaction= (the PauseBackgroundWork wait, between the block and
  // GetCFMetaData), l0_extract= (the copy-extract, between classify and the register RPC) and mode=
  // are appended at the END (no tool parses this line); getcfmeta_classify / register_rpc exclude
  // them, so the in-place numbers are the same as before (both new segments are 0.0 there).
  fprintf(stderr,
          "[export TIMING] total=%.1fms | memtable_block=%.1f memtable_%s=%.1f getcfmeta_classify=%.1f "
          "register_rpc=%.1f src_drop=%.1f  (files: L1+=%zu L0=%zu mem_keys=%llu) "
          "wait_compaction=%.1f l0_extract=%.1f mode=%s\n",
          _ems(_et0, _et4), _ems(_et0, _et1a), mem_tcp ? "tcp" : "rdma", _ems(_et1a, _et1),
          _ems(_et1w, _et2), _ems(_et2x, _et3), _ems(_et3, _et4), relink.size(), l0.size(),
          (unsigned long long)mem_keys, _ems(_et1, _et1w), _ems(_et2, _et2x),
          g_relink_rename ? "rename" : "inplace");
  // [release defer 2026-10-12] SUCCESS: from here ~ReEnableDel hands the unpin to the registry instead of
  // running it (gate on), so the purge above leaves the export RPC -- and the stop window. Last statement on
  // purpose: every earlier return keeps the synchronous unpin.
  defer_release = true;
  return true;
}

// [stopgo settle 2026-09-18] Gi() (kgstats' GetIntProperty helper): its forward declaration moved
// above ExportRelink ([rename 2026-10-10]); OP_MIG_SETTLE below still reads the SAME four properties.
// [copy rdma fix F2 2026-09-24] One OP 7 / OP 27 batch (N x {key u64, vlen u32, value}) -> db->Put,
// shared by the tcp receiver (OP 7) and the rdma receiver (OP 27). Stops at the FIRST rejected Put
// or malformed record (false, *err says which); a record counts (g_mig_recv_keys, *nkeys) only after
// its Put returned ok; the decoder must finish at exactly off == plen (trailing bytes = malformed).
// tcp-path note: before this helper OP 7 ignored the Put Status and tolerated trailing bytes. This
// is the ONE intentional tcp-path behaviour change of the 2026-09-24 fix pass: a rejected Put is a
// failed migration (st=1), never a silently counted key. The wire bytes are unchanged.
static bool MigApplyKvBatch(rocksdb::DB* db, const rocksdb::WriteOptions& wo, const char* p,
                            uint32_t plen, uint64_t* nkeys, std::string* err) {
#ifdef MIGAGENT_LIB
  if (g_migagent_lib) return MigagentApplyKvBatch(db, wo, p, plen, nkeys, err);   // [migagent §4.5] whole-key records
#endif
  size_t off = 0;
  while (off + 12 <= plen) {
    uint64_t k; uint32_t vl;
    memcpy(&k, p + off, 8); off += 8;
    memcpy(&vl, p + off, 4); off += 4;
    if (off + vl > plen) {
      *err = "malformed batch: value runs past the payload at off=" + std::to_string(off);
      return false;
    }
    rocksdb::Status s;
    if (g_import_dirty_guard && g_ownership.HasImports()) {   // [double-read copies 2026-10-30] see g_import_dirty_guard
      const int st = ImpDirtyStripe(k);
      std::lock_guard<std::mutex> lk(g_imp_dirty_mu[st]);
      if (g_imp_dirty[st].count(k)) { g_imp_dirty_skipped.fetch_add(1, std::memory_order_relaxed); off += vl; (*nkeys)++; continue; }
      s = db->Put(wo, EncKey(k), rocksdb::Slice(p + off, vl));
    } else {
      s = db->Put(wo, EncKey(k), rocksdb::Slice(p + off, vl));
    }
    if (!s.ok()) { *err = "Put(key=" + std::to_string(k) + ") rejected: " + s.ToString(); return false; }
    off += vl;
    g_mig_recv_keys.fetch_add(1, std::memory_order_relaxed);
    (*nkeys)++;
  }
  if (off != plen) { *err = "malformed batch: " + std::to_string(plen - off) + " trailing byte(s)"; return false; }
  return true;
}
// [sst_copy whole 2026-11-04] dst side of OP_MIG_RECV_SST_DEFER (33) / OP_MIG_SST_REGISTER_DEFERRED (34): the files the N
// copy streams wrote once and left unregistered, registered all at once by OP 34. One export at a time per dst (one
// migration per cell), so one process-wide list; OP 34 takes it whole (and a failed batch deletes its files).
static std::mutex g_sst_defer_mu;
static std::vector<rocksdb::ExternalFileForRegister> g_sst_defer;

// [sst_copy pipeline 2026-10-16] dst side of OP_MIG_RECV_SST_PIPE (30), one per connection. The conn thread receives
// each file into memory (bounded by --mig_copy_pipe_buf_mb, P2_buf_wait = time waiting for room) and queues it;
// --mig_copy_pipe_writers threads write queued files ONCE to the DB dir (P3a_write_once, OP 16's write); ONE
// registrar registers them strictly in ARRIVAL order (P3b_register: OP 16's single-file RegisterExternalFilesInPlace,
// same level / GSN / bounds) and writes the file's status byte. A failed write or register answers st=1 for that
// file, registers nothing after it and shuts the conn down, so the src's next send or ack read fails and it aborts.
// Finish(): wait until every queued file is registered (or the pipe failed), then stop and join; HandleConn calls it
// before any other op on the conn and when the conn ends.
struct SstPipeDst {
  struct Item {
    uint64_t seq = 0, gsn = 0, flen = 0;
    int level = 0, state = 0;   // 0 queued, 1 being written, 2 written, 3 write failed
    std::string buf, path, smallest, largest;
  };
  rocksdb::DB* db; int cfd; uint64_t cap;
  std::mutex mu; std::condition_variable cv;
  std::deque<std::unique_ptr<Item>> items;   // arrival order; front = the next file to register
  uint64_t mem = 0;                          // bytes received (or reserved for receiving) and not yet written
  bool stop = false, failed = false;
  uint64_t n_written = 0, n_registered = 0;
  std::vector<std::thread> writers;
  std::thread registrar;
  SstPipeDst(rocksdb::DB* d, int fd, int nwriters, uint64_t cap_bytes) : db(d), cfd(fd), cap(cap_bytes) {
    for (int i = 0; i < nwriters; ++i) writers.emplace_back([this] { WriterLoop(); });
    registrar = std::thread([this] { RegistrarLoop(); });
  }
  ~SstPipeDst() { Finish(); }
  Item* Unclaimed() {
    for (auto& p : items) if (p->state == 0) return p.get();
    return nullptr;
  }
  bool Reserve(uint64_t flen) {   // room for flen more bytes in memory; false = the pipe has failed
    std::unique_lock<std::mutex> lk(mu);
    cv.wait(lk, [&] { return failed || mem == 0 || mem + flen <= cap; });
    if (failed) return false;
    mem += flen;
    return true;
  }
  void Unreserve(uint64_t flen) { { std::lock_guard<std::mutex> lk(mu); mem -= flen; } cv.notify_all(); }
  void Push(std::unique_ptr<Item> it) { { std::lock_guard<std::mutex> lk(mu); items.push_back(std::move(it)); } cv.notify_all(); }
  void WriterLoop() {
    for (;;) {
      Item* it = nullptr;
      {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return failed || stop || Unclaimed() != nullptr; });
        it = failed ? nullptr : Unclaimed();
        if (it == nullptr) return;   // the pipe failed, or Finish() with nothing left to write
        it->state = 1;
      }
      const uint64_t _p = PhaseNowUs();
      const bool ok = WriteBigStringToFile(db->GetEnv(), rocksdb::Slice(it->buf), it->path).ok();   // ★ the one storage write
      PhaseAdd("sst_direct", "dst", "P3a_write_once", it->seq, _p, it->flen, 1);
      {
        std::lock_guard<std::mutex> lk(mu);
        mem -= it->flen; std::string().swap(it->buf);
        it->state = ok ? 2 : 3; n_written++;
      }
      cv.notify_all();
    }
  }
  void RegistrarLoop() {
    for (;;) {
      Item* it = nullptr;
      {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return failed || (!items.empty() && items.front()->state >= 2) || (stop && items.empty()); });
        if (failed || items.empty()) return;
        it = items.front().get();
      }
      bool ok = it->state == 2;
      const uint64_t _p = PhaseNowUs();
      if (ok) {
        rocksdb::ExternalFileForRegister fr;
        fr.external_file = it->path;
        fr.level = it->level;
        fr.global_seqno = (rocksdb::SequenceNumber)it->gsn;
        fr.smallest_user = it->smallest;
        fr.largest_user = it->largest;
        fr.file_size = it->flen;
        std::vector<rocksdb::ExternalFileForRegister> frs; frs.push_back(std::move(fr));
        rocksdb::Status rs = RootDB(db)->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), frs);
        if (!rs.ok()) {
          fprintf(stderr, "[sst_direct] register(%s, L%d, gsn=%llu) failed: %s\n", it->path.c_str(), it->level,
                  (unsigned long long)it->gsn, rs.ToString().c_str());
          ok = false;
        } else {
          g_mig_ingest_files.fetch_add(1, std::memory_order_relaxed);
        }
      } else {
        fprintf(stderr, "[sst_pipe] dst: write-once of %s (file %llu) failed -> st=1, nothing after it registers\n",
                it->path.c_str(), (unsigned long long)it->seq);
      }
      PhaseAdd("sst_direct", "dst", "P3b_register", it->seq, _p, it->flen, 1);
      const uint8_t st = ok ? 0 : 1;
      const bool wok = WriteN(cfd, &st, 1);
      {
        std::lock_guard<std::mutex> lk(mu);
        items.pop_front();
        if (ok && wok) n_registered++; else failed = true;
      }
      cv.notify_all();
      if (!ok || !wok) { shutdown(cfd, SHUT_RDWR); return; }   // wakes the conn thread's ReadN; the src's next I/O fails
    }
  }
  void Finish() {
    {
      std::unique_lock<std::mutex> lk(mu);
      cv.wait(lk, [&] { return failed || items.empty(); });   // everything queued is registered (or the pipe failed)
      stop = true;
    }
    cv.notify_all();
    for (auto& t : writers) if (t.joinable()) t.join();
    if (registrar.joinable()) registrar.join();
  }
};

// [OMG design] Request and migration-op dispatch of one LSM-KVS instance. Destination-side handlers of the Integration
// Module: OP_MIG_GETSEQ_RELINK (version window), OP_MIG_RELINK_REG_BATCH3 (steps ③④), OP_MIG_MEMTABLE_BLOCK (memtable copy).
static void HandleConn(int cfd, rocksdb::DB* db) {
  rocksdb::WriteOptions wo;
  wo.disableWAL = !g_ft_wal;  // [ft] --wal=1 logs every Put; default: WAL on HDFS = per-Put HDFS append = brutally slow
  wo.sync = g_ft_wal && g_ft_wal_sync;   // [ft] fsync per write group before the ack
                         // (db_bench uses --disable_wal=true too). No durability
                         // needed for this experiment.
  rocksdb::ReadOptions ro;
  std::string val, payload;
  std::vector<std::string> recv_ssts;  // dst: SSTs received on THIS conn, ingested on OP_MIG_INGEST
  // [migphase] dst-side per-connection counters. `recv_seq` indexes the unit (payload # for iter,
  // file # for sst/sst_all) so the offline bucketing can rebuild the arrival timeline; the dst can't
  // tell XFER_SST from XFER_SST_ALL on the wire, so both report mech="sst" and are disambiguated by
  // the run's group directory (one group per run dir).
  uint64_t recv_seq = 0, recv_sst_bytes = 0;
  bool privileged = false;    // [stopgo] this conn sent OP_PAUSE -> its ops bypass the gate
  bool paused_by_me = false;  // [stopgo] auto-resume if this conn dies while holding the pause
  bool lifted_by_me = false;  // [lift-at-arm] this conn sent OP_STOPGO_LIFT: restore the triggers if it dies first
  ImportGuard incoming(g_ownership);  // coordinator conn spans copy + catch-up; disconnect aborts
  // [sst_copy pipeline 2026-10-16] dst: the OP 30 session of THIS conn (created by the first OP 30, finished before
  // any other op and at conn end; see SstPipeDst)
  std::unique_ptr<SstPipeDst> sst_pipe;
  auto sst_pipe_finish = [&]() {
    if (!sst_pipe) return;
    sst_pipe->Finish();
    fprintf(stderr, "[sst_pipe] dst: session closed received=%llu written=%llu registered=%llu failed=%d\n",
            (unsigned long long)recv_seq, (unsigned long long)sst_pipe->n_written,
            (unsigned long long)sst_pipe->n_registered, sst_pipe->failed ? 1 : 0);
    sst_pipe.reset();
  };
#ifdef HAVE_IBVERBS
  // [copy rdma 2026-09-24] dst: the OP 25 grant of this conn (QP + ring). RAII: closed + released on
  // every break/return of the loop, incl. the unknown-op break and the conn-end path.
  std::unique_ptr<CopyRdmaDstSession> copy_rdma;
#endif
  // [wallstats] per-connection accumulators (flushed every 64 PUTs and at connection end)
  uint64_t ws_n = 0, ws_r = 0, ws_p = 0, ws_a = 0;
  auto ws_flush = [&]() {
    if (!ws_n) return;
    g_ws.n.fetch_add(ws_n, std::memory_order_relaxed); g_ws.read_ns.fetch_add(ws_r, std::memory_order_relaxed);
    g_ws.put_ns.fetch_add(ws_p, std::memory_order_relaxed); g_ws.ack_ns.fetch_add(ws_a, std::memory_order_relaxed);
    ws_n = ws_r = ws_p = ws_a = 0;
  };
  auto ws_ns = [](std::chrono::steady_clock::time_point a, std::chrono::steady_clock::time_point b) {
    return (uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count();
  };
  while (true) {
    uint8_t op;
    if (!ReadN(cfd, &op, 1)) break;
    // [dbl-read 2026-10-30] OP_FLAG_DBL = this request is one side of a client double read (relink-window pair, GET repair hop,
    // stale-route redirect): PerfContext-sample it unconditionally so both sides' storage I/O land in gpsamples/spsamples (dbl=1).
    const bool dbl_req = (op & OP_FLAG_DBL) != 0;
    const bool dbl_hop = dbl_req && (op & OP_FLAG_HOP) != 0;   // [dbl-read v2] second read of the pair
    op &= (uint8_t)~(OP_FLAG_DBL | OP_FLAG_HOP);
#ifdef MIGAGENT_LIB
    if (g_migagent_lib && !MigagentOpServed(op)) {
      // [migagent §4.3] not served in library mode: the usual failure shape (one st=1 byte, then this conn
      // closes), logged once per op code, never a crash. PUT/GET/SCAN belong to the host (MyRocks).
      MigagentRefuse("op", op);
      uint8_t st = 1;
      WriteN(cfd, &st, 1);
      break;
    }
#endif
    if (sst_pipe && op != OP_MIG_RECV_SST_PIPE) sst_pipe_finish();   // [sst_copy pipeline] drain before any other op
    // [stopgo] foreground admission. Scope guard: `break` on any socket error inside a branch
    // still releases the in-flight count (a leaked count would wedge a later OP_PAUSE drain).
    struct FgGuard { bool held = false; ~FgGuard() { if (held) PauseRelease(); } } fgg;
    if (g_stopgo_enabled && !privileged &&
        (op == OP_PUT || (g_stopgo_gate_reads && (op == OP_SCAN || op == OP_GET)))) {
      PauseAdmit();  // parks here while paused; the op's args stay unread in the socket
      fgg.held = true;   // (scope=write: reads skip the gate entirely -> never counted/parked)
    }
    if (op == OP_PUT) {
      // [wallstats] ws0 = op byte seen (the blocking wait for it is the client+network gap and is
      // deliberately NOT timed here; the client measures that side as rtt - server parts)
      std::chrono::steady_clock::time_point ws0, ws1, ws2, ws3;
      if (g_ws_on) ws0 = std::chrono::steady_clock::now();
      uint64_t key; uint32_t vlen;
      if (!ReadN(cfd, &key, 8) || !ReadN(cfd, &vlen, 4)) break;
      val.resize(vlen);
      if (vlen && !ReadN(cfd, &val[0], vlen)) break;
      std::shared_lock<std::shared_mutex> ft_sl(g_ft_put_rw, std::defer_lock);   // [ft] held through the write: the fence's barrier
      if (g_ft_mode && !FtAdmitPut(key, ft_sl)) {   // [ft] fenced -> waited; not the owner -> "moved", the client re-routes
        ft_sl.unlock();
        uint8_t mst = OP_PUT_MOVED;
        if (!WriteN(cfd, &mst, 1)) break;
        continue;
      }
      if (g_ws_on) ws1 = std::chrono::steady_clock::now();
      const bool pp = g_pp_f && g_pp_every > 0 &&
          (g_pp_seq.fetch_add(1, std::memory_order_relaxed) % g_pp_every) == 0;
      if (!pp) {
        const rocksdb::Status put_status = DstPutGuarded(db, wo, key, val);   // [double-read copies] dirty record when an import is pinned
        if (g_ws_on) ws2 = std::chrono::steady_clock::now();
        uint8_t st = put_status.ok() ? 0 : 1;
        if (st) NotePutFail(put_status);  // [put status 2026-10-16]
        bool ok = WriteN(cfd, &st, 1);
        if (g_ws_on) {
          ws3 = std::chrono::steady_clock::now();
          ws_n++; ws_r += ws_ns(ws0, ws1); ws_p += ws_ns(ws1, ws2); ws_a += ws_ns(ws2, ws3);
          if ((ws_n & 63) == 0) ws_flush();
        }
        if (!ok) break;
      } else {
        // [perfprobe] sampled request: PerfContext decomposes db->Put internals
        // (write-group wait / memtable insert / leader pre+post / flush-sched /
        // mutex); wall & ack timed separately. Thread-local perf level, so only
        // this request on this thread pays the timing cost.
        rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTime);
        rocksdb::get_perf_context()->Reset();
        auto t0 = std::chrono::steady_clock::now();
        const rocksdb::Status put_status = DstPutGuarded(db, wo, key, val);   // [double-read copies] dirty record when an import is pinned
        auto t1 = std::chrono::steady_clock::now();
        uint8_t st = put_status.ok() ? 0 : 1;
        if (st) NotePutFail(put_status);  // [put status 2026-10-16]
        bool ok = WriteN(cfd, &st, 1);
        auto t2 = std::chrono::steady_clock::now();
        rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
        const rocksdb::PerfContext* pc = rocksdb::get_perf_context();
        double now_s = std::chrono::duration<double>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        uint64_t wall_ns = (uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
        uint64_t ack_ns  = (uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();
        if (g_ws_on) {  // [wallstats] sampled PUTs count in the full population too (t0/t1/t2 reused)
          ws_n++; ws_r += ws_ns(ws0, ws1); ws_p += wall_ns; ws_a += ack_ns;
          if ((ws_n & 63) == 0) ws_flush();
        }
        {
          std::lock_guard<std::mutex> lk(g_pp_mu);
          fprintf(g_pp_f,
                  "%.6f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                  now_s, (unsigned long long)wall_ns, (unsigned long long)ack_ns,
                  (unsigned long long)pc->write_thread_wait_nanos,
                  (unsigned long long)pc->write_memtable_time,
                  (unsigned long long)pc->write_pre_and_post_process_time,
                  (unsigned long long)pc->write_scheduling_flushes_compactions_time,
                  (unsigned long long)pc->db_mutex_lock_nanos,
                  (unsigned long long)pc->db_condition_wait_nanos,
                  (unsigned long long)pc->write_delay_time,
                  (unsigned long long)pc->write_wal_time);
          fflush(g_pp_f);
        }
        if (!ok) break;
      }
    } else if (op == OP_GET) {
      // [YCSB-C] Single-key read. Mirrors the SCAN path's read-time ownership filter: during a
      // migration this shard may still physically hold keys it no longer owns (relink leaves the
      // source's files in place and reclaims them lazily at compaction), so a key that Owned()
      // rejects must read as absent rather than serving stale data.
      uint64_t key;
      if (!ReadN(cfd, &key, 8)) break;
      uint8_t st = 1;                      // 1 = not found
      uint32_t vlen = 0;
      val.clear();
      if (g_echo_get) {
        // [echo-ablation] canned reply — same wire format, no engine call
        st = 0; vlen = g_echo_get;
        struct iovec eiv[3] = {{&st,1},{&vlen,4},{(void*)g_echo_val.data(),vlen}};
        if (!WritevN(cfd, eiv, vlen ? 3 : 2)) break;
        continue;
      }
      // [integrate 2026-10-09] Decide ownership BEFORE the read, as the cache line (ac36ea7) did.
      // The 09-25 fix sampled it after the read to close a PREPARE race, but that race needs a GET
      // for an importing key to reach the destination before MOVED, and neither keyrange nor
      // hash routing sends one there. Checking after the read only widened the live-relink
      // window in which a source GET issued before the flip finishes its read after the source
      // drop and returns not-found (the client then repairs it with a second round trip).
      // SCAN keeps its post-iterator gate sample: hash SCAN fans out to every shard.
      const bool owned = !g_ownership.NeedsReadFilter() || Owned(key);
      const bool gp = g_gp_f && ((dbl_req && g_dbl_rows) || (g_gp_every > 0 &&
          (g_gp_seq.fetch_add(1, std::memory_order_relaxed) % g_gp_every) == 0));   // [dbl-read] flagged rows only with DBL_ROWS=1
      if (!gp) {
        // [dbl-read v2] a flagged request (one side of a double read) reads with count-level PerfContext so the storage
        // bytes it cost go into the kgstats dbl_* counters; everything else is the untouched hot path.
        if (dbl_req) { rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableCount); rocksdb::get_perf_context()->Reset(); }
        if (owned && db->Get(ro, EncKey(key), &val).ok()) {
          st = 0;
          vlen = (uint32_t)val.size();
        }
        if (dbl_req) {
          DblNoteGet(dbl_hop, st == 0, rocksdb::get_perf_context()->block_read_byte);
          rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
        }
        struct iovec riv[3] = {{&st,1},{&vlen,4},{(void*)val.data(),vlen}};
        if (!WritevN(cfd, riv, vlen ? 3 : 2)) break;
      } else {
        // [getprobe] sampled request: PerfContext decomposes db->Get internals (memtable probe /
        // SST path, with block read / checksum / decompress split out / snapshot acquire / engine
        // mutex+cond waits); engine wall & response write timed separately, non-overlapping.
        // Thread-local perf level: only this request on this thread pays the timing cost.
        rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTime);
        rocksdb::get_perf_context()->Reset();
        auto t0 = std::chrono::steady_clock::now();
        if (owned && db->Get(ro, EncKey(key), &val).ok()) {
          st = 0;
          vlen = (uint32_t)val.size();
        }
        auto t1 = std::chrono::steady_clock::now();
        struct iovec piv[3] = {{&st,1},{&vlen,4},{(void*)val.data(),vlen}};
        bool ok = WritevN(cfd, piv, vlen ? 3 : 2);
        auto t2 = std::chrono::steady_clock::now();
        rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
        const rocksdb::PerfContext* pc = rocksdb::get_perf_context();
        if (dbl_req) DblNoteGet(dbl_hop, st == 0, pc->block_read_byte);   // [dbl-read v2]
        double now_s = std::chrono::duration<double>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        uint64_t wall_ns = (uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
        uint64_t resp_ns = (uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1).count();
        {
          std::lock_guard<std::mutex> lk(g_gp_mu);
          // [getprobe key 2026-10-03] last column = the GET's user key, so a destination that serves its own
          // range AND a relinked one can split per-GET block-cache hits / block reads by range.
          fprintf(g_gp_f,
                  "%.6f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%u,%u\n",
                  now_s, (unsigned long long)wall_ns, (unsigned long long)resp_ns,
                  (unsigned long long)pc->get_snapshot_time,
                  (unsigned long long)pc->get_from_memtable_time,
                  (unsigned long long)pc->get_from_output_files_time,
                  (unsigned long long)pc->block_read_time,
                  (unsigned long long)pc->block_checksum_time,
                  (unsigned long long)pc->block_decompress_time,
                  (unsigned long long)pc->db_mutex_lock_nanos,
                  (unsigned long long)pc->db_condition_wait_nanos,
                  (unsigned long long)pc->block_cache_hit_count,
                  (unsigned long long)pc->block_read_count,
                  (unsigned long long)pc->user_key_comparison_count,
                  (unsigned long long)key,
                  (unsigned long long)pc->block_read_byte, (unsigned)(st == 0), (unsigned)dbl_req);   // [dbl-read] storage bytes, found, flag
          fflush(g_gp_f);
        }
        if (!ok) break;
      }
    } else if (op == OP_SCAN) {
      uint64_t lo, hi; uint32_t limit;
      if (!ReadN(cfd, &lo, 8) || !ReadN(cfd, &hi, 8) || !ReadN(cfd, &limit, 4)) break;
      payload.clear();
      std::string lok = EncKey(lo);
      std::string hik = EncKey(hi);
      // [BucketLSM Phase2 — G5 only] Bound the iterator to [lo,hi) so the engine's
      // bucket-aware L0 skip can prune child iterators on disjoint buckets. GATED on
      // bucketing: baselines keep the original unbounded ReadOptions, so their SCAN
      // code path is bit-identical (C1–C4). lok/hik outlive the bound Slices in this
      // scope; ro_scan is a per-connection copy (the shared `ro` is left untouched).
      rocksdb::ReadOptions ro_scan = ro;
      rocksdb::Slice lo_bound(lok), up_bound(hik);
      if (g_l0_bucket_count > 1) {
        ro_scan.iterate_lower_bound = &lo_bound;
        ro_scan.iterate_upper_bound = &up_bound;
      }
      // [scanprobe] 1/N sampled request: PerfContext(kEnableTime) on this thread for this op only.
      const bool sp = g_sp_f && ((dbl_req && g_dbl_rows) || (g_sp_every > 0 &&
          (g_sp_seq.fetch_add(1, std::memory_order_relaxed) % g_sp_every) == 0));   // [dbl-read] flagged rows only with DBL_ROWS=1
      if (sp) { rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTime); rocksdb::get_perf_context()->Reset(); }
      else if (dbl_req) { rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableCount); rocksdb::get_perf_context()->Reset(); }   // [dbl-read v2]
      auto sp_t0 = std::chrono::steady_clock::now();
      std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro_scan));
      // The iterator must capture its view before sampling the import/read gate.
      const bool filt = g_ownership.NeedsReadFilter();
      uint32_t n = 0, sp_keys = 0;
      for (it->Seek(lok); it->Valid() && it->key().compare(hik) < 0; it->Next()) {
        uint64_t k = DecKey(it->key());
        if (filt && !Owned(k)) continue;                  // drop keys this shard no longer owns
        uint32_t vl = (uint32_t)it->value().size();
        payload.append((const char*)&k, 8);
        payload.append((const char*)&vl, 4);
        payload.append(it->value().data(), vl);
        sp_keys++;
        if (limit && ++n >= limit) break;
      }
      uint32_t plen = (uint32_t)payload.size();
      auto sp_t1 = std::chrono::steady_clock::now();
      struct iovec siv[2] = {{&plen,4},{(void*)payload.data(),plen}};
      bool sp_wok = WritevN(cfd, siv, plen ? 2 : 1);
      if (dbl_req) {   // [dbl-read v2] storage bytes this side of a double scan read, and what it returned
        DblNoteScan(dbl_hop, plen, rocksdb::get_perf_context()->block_read_byte);
        if (!sp) rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
      }
      if (sp) {
        auto sp_t2 = std::chrono::steady_clock::now();
        rocksdb::SetPerfLevel(rocksdb::PerfLevel::kDisable);
        const rocksdb::PerfContext* pc = rocksdb::get_perf_context();
        double now_s = std::chrono::duration<double>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        std::lock_guard<std::mutex> lk(g_sp_mu);
        // [scanprobe key 2026-10-03] last column = the SCAN's lower bound (its range = the key's range).
        fprintf(g_sp_f, "%.6f,%llu,%llu,%u,%u,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%u\n", now_s,
                (unsigned long long)std::chrono::duration_cast<std::chrono::nanoseconds>(sp_t1 - sp_t0).count(),
                (unsigned long long)std::chrono::duration_cast<std::chrono::nanoseconds>(sp_t2 - sp_t1).count(),
                sp_keys, plen,
                (unsigned long long)pc->block_read_time, (unsigned long long)pc->block_checksum_time,
                (unsigned long long)pc->block_decompress_time, (unsigned long long)pc->db_mutex_lock_nanos,
                (unsigned long long)pc->db_condition_wait_nanos, (unsigned long long)pc->block_cache_hit_count,
                (unsigned long long)pc->block_read_count, (unsigned long long)pc->block_read_byte,
                (unsigned long long)pc->internal_key_skipped_count, (unsigned long long)lo,
                (unsigned long long)hi, (unsigned)dbl_req);   // [dbl-read] range upper bound + flag
        fflush(g_sp_f);
      }
      if (!sp_wok) break;

    // ---- migration CONTROL (from userclient) ----
    } else if (op == OP_MIG_FLUSH) {
      uint64_t lo, hi;
      if (!ReadN(cfd, &lo, 8) || !ReadN(cfd, &hi, 8)) break;
      rocksdb::FlushOptions fo; fo.wait = true;
      uint8_t st = db->Flush(fo).ok() ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_EXPORT) {
      if (g_ft_mode) { g_ft_exp_mem_keys = 0; g_ft_exp_mem_bytes = 0; g_ft_exp_seal_seq = 0; g_ft_exp_wal_lo = 0; }   // [ft]
      ft_crash::Check("src_export_begin");   // [ft] step 1 done, nothing transferred
      if (g_live_lift_barrier) StallRestore();   // [live lift-barrier] the arm barrier is over (the coordinator asks for the export): stock triggers back
      // src: open socket to dst, snapshot-copy g, then ack userclient.
      MigGroup g; uint8_t transfer; uint16_t dhl, dpt; uint32_t batch_kb;
      if (!ReadGroup(cfd, &g) || !ReadN(cfd, &transfer, 1) || !ReadN(cfd, &dhl, 2)) break;
      if (g_ft_mode && g.is_range) FtAbsorbRange(db, g.lo, g.hi, "before export", true);   // [ft 2026-11-05] no external file leaves twice
      std::string dhost(dhl, '\0');
      if (dhl && !ReadN(cfd, &dhost[0], dhl)) break;
      if (!ReadN(cfd, &dpt, 2) || !ReadN(cfd, &batch_kb, 4)) break;
      uint64_t gsn_base = 0, gsn_window_lo = 0;
      // relink: the coordinator's GSN base + [gsn window 2026-09-28] the reserved window's lowest seqno
      // (OP_MIG_GETSEQ_RELINK reply, forwarded as-is); ExportRelink fails closed below window_lo.
      if ((transfer == XFER_RELINK || transfer == XFER_SST_COPY_DR) &&   // [double-read copies] DR sst_copy carries the window too
          (!ReadN(cfd, &gsn_base, 8) || !ReadN(cfd, &gsn_window_lo, 8))) break;
#ifdef MIGAGENT_LIB
      // [migagent §4.3] served transfers: iter (0), relink (2), sst_copy (6), key-range groups only; anything
      // else answers st=1 below without touching the peer (dfd stays -1 -> ok=false).
      int dfd = -1;
      if (g_migagent_lib && !MigagentXferServed(transfer, g.is_range)) MigagentRefuse("EXPORT transfer", transfer);
      else {
        // [migagent fence 2026-10-21] the host fences writes to g BEFORE any export work (flush / iteration /
        // file listing): every commit it accepted is in the memtable the export reads, later ones are refused.
        if (g_migagent_lib) MigagentOnExportFence(g);
        dfd = ConnectToShard(dhost, dpt);
      }
#else
      int dfd = ConnectToShard(dhost, dpt);
#endif
      bool ok = dfd >= 0;
      // [copy rdma 2026-09-24] rdma data plane for iter / sst_all_1w / sst_merged; nullptr = tcp =
      // today's statements. Opened here (OP 25 on the export conn) so the whole export runs on one
      // session; a decline is loud and the export never starts (st=1 -> the coordinator aborts).
      CopyRdmaSession* rsp = nullptr;
#ifdef HAVE_IBVERBS
      // [copy rdma fix F1 2026-09-24] the source staging lease is taken BEFORE CopyRdmaSessionOpen and
      // released right after crs.reset() (QP gone) below; declared before crs so that, on any early
      // exit, C++ destroys crs (QP) first and the lease last.
      CopyRdmaSrcLease copy_lease;
      std::unique_ptr<CopyRdmaSession> crs;
      if (ok && MigCopyTransportRdma()) {
        if (transfer == XFER_ITER || transfer == XFER_SST_ALL_1W || transfer == XFER_SST_MERGED) {
          const uint16_t cflags = static_cast<uint16_t>(
              (transfer == XFER_ITER ? kCopyRdmaFlagKv : kCopyRdmaFlagSst) |
              (MigCopyRdmaVerify() ? kCopyRdmaFlagVerify : 0));
          std::string why;
          if (!copy_lease.Acquire()) {
            fprintf(stderr, "[copy-rdma] src: ABORT source staging busy (transfer=%d): another export on "
                            "this CN holds the pinned staging (one rdma export per CN at a time)\n",
                    (int)transfer);
            close(dfd); dfd = -1; ok = false;
          } else if ((crs = CopyRdmaSessionOpen(dfd, cflags, &why))) {
            rsp = crs.get();
          } else {
            fprintf(stderr, "[copy-rdma] src: ABORT open (transfer=%d): %s\n", (int)transfer, why.c_str());
            close(dfd); dfd = -1; ok = false;
          }
        } else {
          fprintf(stderr, "[copy-rdma] src: transfer=%d has no rdma form (XFER_SST G2/G4, "
                          "sst_all_legacy, relink): tcp\n", (int)transfer);
        }
      }
#endif
      std::vector<std::string> relinked_paths;  // [relink] paths the CP will NotifyLink (refcount++)
      // [cache-handoff] Stable block-cache prefixes captured before the L1+
      // Version drop.
      std::vector<std::string> warm_prefixes;
      SelStatsSnapshot sel_snap;   // [sst access stats 2026-10-04] taken before the src drop
      // [rename fix 2026-10-10] relink, rename mode only: set by ExportRelink when the batch-register
      // request went out but no status byte came back -- the dst may hold the only copy of the renamed
      // files. Answered as st=2 below so the coordinator keeps the dst's PREPARE pin instead of
      // copy_abort'ing (st=1 = nothing registered at the dst, pin may be released). Never set in-place.
      bool registered_at_dst = false;
      // [iter streams 2026-10-28] N>1 key iteration of a key-range group over tcp; anything else keeps the single stream
      bool iter_par = transfer == XFER_ITER && g_mig_iter_streams > 1 && g.is_range && rsp == nullptr;
#ifdef MIGAGENT_LIB
      if (g_migagent_lib) iter_par = false;
#endif
      if (ok && g.is_range && transfer != XFER_RELINK && transfer <= XFER_SST_COPY_DR)   // [copy src reclaim] a copy export of a key range
        CopyGroupRecord(g.lo, g.hi);
      if (ok) {
        ok = (transfer == XFER_RELINK)
                 ? ExportRelink(db, dfd, g, gsn_base, gsn_window_lo, dhost,
                                static_cast<int>(dpt), &relinked_paths,
                                &warm_prefixes, &sel_snap, &registered_at_dst,
                                cfd)   // [rename fix 2026-10-11] coordinator liveness before the register
             : (transfer == XFER_SST) ? ExportSst(db, dfd, g)
             : (transfer == XFER_SST_ALL)
                 ? ExportSstAll(db, dfd, g) // legacy dumb sst (copy install)
             : (transfer == XFER_SST_MERGED)
                 ? ExportSstMerged(db, dfd, g,
                                   batch_kb, rsp) // batch_kb slot carries buffer_kb
             : (transfer == XFER_SST_ALL_1W) ? ExportSstAllOnce(db, dfd, g, rsp)
             : (transfer == XFER_SST_COPY || transfer == XFER_SST_COPY_DR)   // [sst_copy 2026-10-12] tcp only; [double-read copies] DR = window from the coordinator
                 ? ExportSstCopy(db, dfd, g, dhost, static_cast<int>(dpt),
                                 transfer == XFER_SST_COPY_DR ? gsn_base : 0, transfer == XFER_SST_COPY_DR ? gsn_window_lo : 0)
             : (transfer == XFER_ITER)
                 ? (iter_par ? ExportIterParallel(db, dfd, g, batch_kb, dhost, static_cast<int>(dpt), g_mig_iter_streams)
                             : ExportIter(db, dfd, g, batch_kb, rsp))
                 : false; // unknown byte: FAIL loudly, never silently iter
        if (transfer > XFER_SST_COPY_DR)   // [sst_copy 2026-10-12] was XFER_SST_ALL_1W; [double-read copies] 7 = XFER_SST_COPY_DR
          fprintf(stderr, "[mig] EXPORT: unknown transfer byte %d (old binary?)\n", (int)transfer);
#ifdef HAVE_IBVERBS
        crs.reset();           // [copy rdma 2026-09-24] QP down before the socket closes
        copy_lease.Release();  // [fix F1] the staging is free only once the QP is gone
#endif
        close(dfd);
      }
      // [rename fix 2026-10-10] st: 0 = done; 1 = failed, nothing registered at the dst (src still owns
      // everything: the coordinator may release the dst pin); 2 = failed AFTER the rename-mode register
      // request was sent with no reply (register state unknown: the coordinator must keep the dst pin
      // and mark the run INVALID, exactly like its EXPORT transport-loss case). 2 is never written
      // in-place (registered_at_dst stays false), so the default wire is unchanged.
      uint8_t st = ok ? 0 : (registered_at_dst ? 2 : 1);
      if (!WriteN(cfd, &st, 1)) break;
      // [relink] RELINK ONLY: after st, append the relinked-file paths so the coordinator (CP) can
      // best-effort NotifyLink each (shared-file refcount++). ITER/SST never write these extra bytes
      // => baseline wire is bit-identical. Format: [count(4B)] then count×([plen(2B)][path]).
      if (transfer == XFER_RELINK && ok) {
        uint32_t cnt = (uint32_t)relinked_paths.size();
        if (!WriteN(cfd, &cnt, 4)) break;
        bool wok = true;
        for (const auto& p : relinked_paths) {
          uint16_t pl = (uint16_t)p.size();
          if (!WriteN(cfd, &pl, 2) || (pl && !WriteN(cfd, p.data(), pl))) { wok = false; break; }
        }
        if (!wok) break;
        if (g_ft_mode) {   // [ft] the memtable copy's facts for the commit record: keys, bytes, seal seq, wal_lo
          const uint64_t x[4] = {g_ft_exp_mem_keys.load(), g_ft_exp_mem_bytes.load(), g_ft_exp_seal_seq.load(), g_ft_exp_wal_lo.load()};
          if (!WriteN(cfd, x, sizeof x)) break;
        }
      }
      // [cache-handoff] MIG_WARMUP=1 + relink: ship the moved files' hot blocks from
      // this cache to the dst in a bounded worker — runs across the cutover/resume boundary,
      // never extends the stop window. (src stops serving g at cutover, so its cache
      // view of g is frozen except for eviction — shipping promptly minimizes loss.)
      if (transfer == XFER_RELINK && ok && MigWarmupOn()) {
        BlockCacheWarmupJob job{dhost, static_cast<int>(dpt),
                                std::move(warm_prefixes), std::move(sel_snap)};
        if (g_block_cache_warmup_dispatcher == nullptr ||
            !g_block_cache_warmup_dispatcher->TrySubmit(std::move(job))) {
          fprintf(stderr,
                  "[warmup] src: bounded queue full; optional cache handoff "
                  "dropped (migration remains complete)\n");
        }
      }
      PhaseFlush();  // [migphase] src: the export is done — persist this connection's events now
    } else if (op == OP_MIG_GETSEQ) {
      // dst: report latest seqno (coordinator preallocates relink GSN from this).
      // [gsn window 2026-09-28] relink now reserves its window with OP_MIG_GETSEQ_RELINK (below);
      // this handler is unchanged byte-for-byte (SST shipping baselines, and any older coordinator).
      uint64_t _p = PhaseNowUs();
      uint64_t seq = db->GetLatestSequenceNumber();
      // [block-seq 2026-09-25] a relink block takes seqno == base, so a base must never repeat one:
      // if this dst has not written since its last admitted block (write-idle between two relinks),
      // advance its sequence by one tombstone on a key outside every group (EncKey(UINT64_MAX) is
      // beyond any key space; the tombstone hides nothing). Only reachable after a relink block was
      // admitted here, so the baselines' GETSEQ (SST shipping) is byte-identical.
      const uint64_t last_block = MemTableSeqMaxClaimed();
      if (last_block != 0 && seq <= last_block) {
        rocksdb::Status ds = db->Delete(wo, EncKey(UINT64_MAX));
        fprintf(stderr, "[relink] GETSEQ: dst idle since block seq %llu -> advanced by a tombstone (%s)\n",
                (unsigned long long)last_block, ds.ToString().c_str());
        seq = db->GetLatestSequenceNumber();
      }
      // [migphase] P0 Arm (relink flavour): arming a SEQUENCE NUMBER, not a buffer. This one RTT is
      // the whole reason relink has no catch-up and no barrier — the marker to draw at t=0.
      PhaseAdd("relink", "dst", "P0_getseq", 0, _p, 0, 0);
      if (!WriteN(cfd, &seq, 8)) break;
    } else if (op == OP_MIG_GETSEQ_RELINK || op == OP_MIG_GETSEQ_RELINK_N) {
      // [gsn window 2026-09-28] dst: RESERVE a fresh window of W seqnos above the current sequence
      // for the coordinator's relink (wire.h OP 28, common/gsn_window.h). WHY: the old base (= this
      // dst's latest seqno, OP 10) was a number the dst had already used -- the block shared it with
      // the dst's own latest write (two single-point L0 files [base,base] in one bucket = Corruption
      // at the flush install), and on a never-written dst base 0 put the block at 1 (a tie with the
      // first redirected write) and clamped every relinked file to GSN 0. Here the window is burnt
      // by ONE WriteBatch of W sentinel Deletes, so nothing in it can be destination data.
      // W from db->GetOptions() = the DB's EFFECTIVE options (after RocksDB's sanitization, e.g. a
      // stop trigger raised to the slowdown trigger), not this server's --flags:
      //   W = (level0_stop_writes_trigger + max_write_buffer_number) * max(1, l0_bucket_count)
      //       + (num_levels - 1) + 2.
      // l0_bucket_count is the BucketManager's ceiling too (it splits only while nb < nmax), so the
      // per-bucket stop bound holds for any dynamic bucket layout.
      // Write path: the server never enables enable_pipelined_write / unordered_write /
      // two_write_queues / seq_per_batch (none is set anywhere in this file; RocksDB defaults are
      // off), so one batch takes count CONSECUTIVE seqnos even when foreground writers join the same
      // write group, and RocksDB stamps the batch's first seqno into its rep header (fixed64 at
      // offset 0; rep = sequence u64 | count u32 | records) while inserting it into the memtable.
      // `wo` = this conn's usual WriteOptions (disableWAL, no_slowdown=false): in a write stall this
      // WAITS -- design decision 2026-09-28: a stalled node takes no more load until it recovers. The
      // wait precedes the redirect arm, so it is reported separately (wait_ms + P0_reserve), never as
      // migration downtime.
      uint64_t _p = PhaseNowUs();
      const rocksdb::Options dopt = db->GetOptions();
      // [lift-stall x gsn 2026-10-23] While --stopgo_lift_stall has raised this DB's L0 stop trigger to 1e6 for the pause
      // drain, GetOptions() reports the lifted value and W came out 64,000,136 > kMaxWindowSlots: the dst refused the
      // window and the move aborted (nx1k260 lock-OMG, 6 in-flight GETs after 200 ms lifted the dst). Size W from the
      // pre-lift trigger instead: the gate is closed, so only the writers already in flight pass (about 1 MB against a
      // 2 GiB memtable) -- the lift adds no flush and no L0 file -- and OP_RESUME restores the trigger. Lift off: unchanged.
      int l0_stop_w = dopt.level0_stop_writes_trigger;
      bool l0_stop_from_lift = false;
      if (g_stopgo_lift_stall) {
        std::lock_guard<std::mutex> lk(g_lift_mu);
        auto it = g_lift_saved.find("level0_stop_writes_trigger");
        if (g_lift_db == db && it != g_lift_saved.end()) { l0_stop_w = std::stoi(it->second); l0_stop_from_lift = true; }
      }
      uint64_t w = gsn_window::WindowSlots(l0_stop_w,
                                                 dopt.max_write_buffer_number,
                                                 dopt.l0_bucket_count, dopt.num_levels);
      // [sst_copy L0 dump 2026-10-30] OP_MIG_GETSEQ_RELINK_N: the source asks for an explicit slot count (one per shipped
      // unit + the memtable + the sentinel top). Same sentinel batch, same reply, same 2..kMaxWindowSlots check.
      uint64_t want = 0;
      if (op == OP_MIG_GETSEQ_RELINK_N) {
        if (!ReadN(cfd, &want, 8)) break;
        w = want;
        fprintf(stderr, "[relink] GETSEQ reserve: explicit W=%llu requested (OP_MIG_GETSEQ_RELINK_N: sst_copy L0 dump, one slot "
                        "per shipped unit) instead of the option-derived W\n", (unsigned long long)want);
      }
      if (l0_stop_from_lift)
        fprintf(stderr, "[relink] GETSEQ reserve: stall triggers are lifted (l0_stop now %d) -> W from the pre-lift "
                        "l0_stop=%d\n", dopt.level0_stop_writes_trigger, l0_stop_w);
      uint64_t reply[2] = {0, 0};   // [base][window_lo]; 0/0 = failed (the coordinator must not arm)
      gsn_window::Window win;
      double wait_ms = 0;
      std::string why;
      if (!gsn_window::WindowSlotsOk(w)) {
        why = "W=" + std::to_string((unsigned long long)w) + " outside [2," +
              std::to_string((unsigned long long)gsn_window::kMaxWindowSlots) + "]";
      } else {
        rocksdb::WriteBatch rb;
        const std::string sentinel = EncKey(UINT64_MAX);   // beyond every key space; hides nothing
        for (uint64_t i = 0; i < w && why.empty(); ++i) {
          rocksdb::Status bs = rb.Delete(sentinel);
          if (!bs.ok()) why = "batch build: " + bs.ToString();
        }
        if (why.empty()) {
          const auto tw0 = std::chrono::steady_clock::now();
          rocksdb::Status ws = db->Write(wo, &rb);
          wait_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - tw0)
                        .count();
          const std::string& rep = rb.Data();
          uint64_t first = 0;
          if (rep.size() >= 12) memcpy(&first, rep.data(), 8);   // same-arch little-endian, like the wire
          const uint64_t latest = db->GetLatestSequenceNumber();
          if (!ws.ok()) {
            why = "write: " + ws.ToString();
          } else if (!gsn_window::ReservationSane(first, rb.Count(), w, latest)) {
            why = "reservation check failed (first=" + std::to_string((unsigned long long)first) +
                  " count=" + std::to_string((unsigned long long)rb.Count()) +
                  " latest=" + std::to_string((unsigned long long)latest) + ")";
          } else if (!gsn_window::WindowFromFirst(first, w, &win)) {
            why = "window arithmetic failed (first=" + std::to_string((unsigned long long)first) + ")";
          } else {
            reply[0] = win.base;
            reply[1] = win.lo;
          }
        }
      }
      if (why.empty()) {
        fprintf(stderr, "[relink] GETSEQ reserve: W=%llu (l0_stop=%d wbn=%d buckets=%llu levels=%d) "
                        "window=[%llu,%llu] base=%llu wait_ms=%.3f\n",
                (unsigned long long)w, dopt.level0_stop_writes_trigger, dopt.max_write_buffer_number,
                (unsigned long long)dopt.l0_bucket_count, dopt.num_levels,
                (unsigned long long)win.lo, (unsigned long long)win.top,
                (unsigned long long)win.base, wait_ms);
      } else {
        fprintf(stderr, "[relink] GETSEQ reserve: FAILED %s (W=%llu l0_stop=%d wbn=%d buckets=%llu "
                        "levels=%d wait_ms=%.3f) -> reply 0/0, the coordinator must not arm\n",
                why.c_str(), (unsigned long long)w, dopt.level0_stop_writes_trigger,
                dopt.max_write_buffer_number, (unsigned long long)dopt.l0_bucket_count,
                dopt.num_levels, wait_ms);
      }
      // [migphase] P0 Arm (relink flavour, gsn window): the reservation incl. any write-stall wait
      // (items = W). It happens BEFORE the arm, so it is not part of the migration's downtime.
      PhaseAdd("relink", "dst", "P0_reserve", 0, _p, 0, w);
      if (!WriteN(cfd, reply, sizeof(reply))) break;
    } else if (op == OP_MIG_SETTLE) {
      // [stopgo settle 2026-09-18] dst: read-only compaction-debt probe polled by the coordinator
      // (on its privileged control conn) between the install and OP_RESUME. Never gated (not a
      // foreground op — see the admission test at the loop head), never touches the DB state.
      // Same four properties kgstats samples, so the poll and the 2 s CSV agree by construction.
      // resp: [st(1B)][pending_comp_bytes(8B)][running_comp(4B)][running_flush(4B)][l0_files(4B)]
      uint8_t st = 0;
      uint64_t pending = Gi(db, "rocksdb.estimate-pending-compaction-bytes");
      uint32_t rcomp = (uint32_t)Gi(db, "rocksdb.num-running-compactions");
      uint32_t rflush = (uint32_t)Gi(db, "rocksdb.num-running-flushes");
      uint32_t l0f = (uint32_t)Gi(db, "rocksdb.num-files-at-level0");
      char rb[21]; size_t o = 0;
      memcpy(rb + o, &st, 1); o += 1;
      memcpy(rb + o, &pending, 8); o += 8;
      memcpy(rb + o, &rcomp, 4); o += 4;
      memcpy(rb + o, &rflush, 4); o += 4;
      memcpy(rb + o, &l0f, 4); o += 4;
      if (!WriteN(cfd, rb, o)) break;
    } else if (op == OP_MIG_MEMTABLE_BLOCK) {
      // [memtable block 2026-09-24] dst: land the src's memtable slice in a landing buffer -- by the
      // src's RDMA WRITE (flags Rdma: a pool slot, QP granted in the 61 B reply) or streamed over
      // THIS conn (flags Tcp [T6]: a pool slot when one fits and is free, else an ad-hoc 2 MiB-aligned
      // buffer released with free(); works on a CN without verbs; 1 B reply) -- and install it as an
      // immutable memtable (wire.h). Not gated (OP_MIG_*), not under the OP 20 try-lock (a different
      // plane; the pool's busy flags serialize concurrent blocks). The src aborts its export on any
      // non-zero status here, so every decline is loud on both sides.
      char hdr[kMemTableBlockHdrBytes];
      if (!ReadN(cfd, hdr, sizeof(hdr))) break;
      uint16_t version = 0, flags = 0, src_port = 0;
      uint64_t u64s[7] = {0, 0, 0, 0, 0, 0, 0};   // lo, hi, smallest, largest, count, data_size, offsets_bytes
      uint32_t crc = 0;
      {
        size_t o = 0;
        memcpy(&version, hdr + o, 2); o += 2;
        memcpy(&flags, hdr + o, 2); o += 2;
        memcpy(&src_port, hdr + o, 2); o += 2;
        memcpy(u64s, hdr + o, sizeof(u64s)); o += sizeof(u64s);
        memcpy(&crc, hdr + o, 4); o += 4;
      }
      const uint64_t lo = u64s[0], hi = u64s[1], smallest = u64s[2], largest = u64s[3],
                     count = u64s[4], data_size = u64s[5], offsets_bytes = u64s[6];
      const bool verify = (flags & kMemTableBlockWireFlagVerify) != 0;
      const bool t_rdma = (flags & kMemTableBlockWireFlagRdma) != 0;
      const bool t_tcp = (flags & kMemTableBlockWireFlagTcp) != 0;
      const char* const t_name = t_rdma && !t_tcp ? "rdma" : (t_tcp && !t_rdma ? "tcp" : "?");
      const bool hdr_ok =
          version == kMemTableBlockWireVersion && (t_rdma != t_tcp) &&
          (flags & ~(kMemTableBlockWireFlagRdma | kMemTableBlockWireFlagTcp |
                     kMemTableBlockWireFlagVerify)) == 0 &&
          count > 0 && data_size > 0 && data_size <= kMemTableBlockMaxDataBytes &&
          offsets_bytes == 4 * count && smallest == largest && smallest >= 1 && src_port != 0;
      // The src endpoint rides the header ONLY under Rdma. A flags word with both/neither transport
      // bit came from no version of this src: read nothing more, answer the 1 B reply, break.
      char src_ep_raw[kMemTableBlockEndpointBytes];
      memset(src_ep_raw, 0, sizeof(src_ep_raw));
      const bool rdma_wire = t_rdma && !t_tcp;
      if (rdma_wire && !ReadN(cfd, src_ep_raw, sizeof(src_ep_raw))) break;
      const size_t rep_len = rdma_wire ? kMemTableBlockReplyBytes : kMemTableBlockTcpReplyBytes;
      uint8_t status = hdr_ok ? MEMTABLE_BLOCK_OK : MEMTABLE_BLOCK_BAD_HEADER;
      // [T3 2026-09-24] one block per seqno per process lifetime; claimed here, unclaimed only on a
      // failure before the install (below), so a retry at the same gsn is admitted.
      bool seq_claimed = false;
      if (status == MEMTABLE_BLOCK_OK) {
        if (MemTableSeqClaim(smallest)) seq_claimed = true; else status = MEMTABLE_BLOCK_DUP_SEQ;
      }
      uint64_t _p = PhaseNowUs();
      char* land = nullptr;       // data at land, offsets at land + RoundUp8(data_size)
      bool land_pool = false;     // true = pool slot (MemTablePoolRelease), false = ad-hoc (free)
      std::string err;
      char rep[kMemTableBlockReplyBytes];
      memset(rep, 0, sizeof(rep));
#ifdef HAVE_IBVERBS
      std::unique_ptr<rdma::RdmaPeer> ph;
#endif
      if (status == MEMTABLE_BLOCK_OK && rdma_wire) {
#ifdef HAVE_IBVERBS
        if (g_memtable_pool.slots.empty()) {
          status = MEMTABLE_BLOCK_NO_POOL;
        } else if (!MemTableSlotFits(data_size, offsets_bytes)) {
          status = MEMTABLE_BLOCK_OVERSIZE;
        } else if ((land = MemTablePoolAcquire()) == nullptr) {
          status = MEMTABLE_BLOCK_BUSY;
        } else {
          land_pool = true;
          rdma::RdmaEndpoint src_ep{};
          memcpy(&src_ep, src_ep_raw, sizeof(src_ep));
          ph = NewRdmaPeer();
          // RTS BEFORE the grant: the src's first WRITE must not find a QP still in INIT.
          if (RdmaEndpointIsNull(src_ep) || !ph->Open(LocalIpOfSocket(cfd), &err) ||
              !ph->CreateQp(kRdmaPushWindow, &err, /*remote_write=*/true) ||
              !ph->Connect(src_ep, &err)) {
            status = MEMTABLE_BLOCK_RDMA_SETUP;
            ph->Close(); ph.reset();
            MemTablePoolRelease(land); land = nullptr; land_pool = false;
          } else {
            const rdma::RdmaEndpoint local = ph->Local();
            const uint64_t data_addr = reinterpret_cast<uint64_t>(land);
            const uint64_t offsets_addr = data_addr + RoundUp8(data_size);
            const uint32_t data_rkey = g_memtable_pool.rkey;
            size_t o = 1;
            memcpy(rep + o, &local, sizeof(local)); o += sizeof(local);
            memcpy(rep + o, &data_addr, 8); o += 8;
            memcpy(rep + o, &data_rkey, 4); o += 4;
            memcpy(rep + o, &offsets_addr, 8); o += 8;
          }
        }
#else
        status = MEMTABLE_BLOCK_NO_POOL;
#endif
      } else if (status == MEMTABLE_BLOCK_OK) {
        // [T6] tcp landing: the pre-touched pool slot when it fits and is free (comparable to the
        // rdma arm: no page faults inside the timed stream), else an ad-hoc buffer -- the pool is a
        // nicety here, never a reason to decline (a CN without verbs has none).
        if (!g_memtable_pool.slots.empty() && MemTableSlotFits(data_size, offsets_bytes) &&
            (land = MemTablePoolAcquire()) != nullptr) {
          land_pool = true;
        } else {
          const size_t need = static_cast<size_t>(RoundUp8(data_size) + offsets_bytes);
          land = static_cast<char*>(AllocRdmaRegion(need));
          if (land == nullptr) {
            status = MEMTABLE_BLOCK_NO_POOL;
            err = "ad-hoc landing buffer (" + std::to_string(need >> 20) + " MiB): allocation failed";
          }
        }
      }
      rep[0] = static_cast<char>(status);
      if (!WriteN(cfd, rep, rep_len) || status != MEMTABLE_BLOCK_OK) {
        fprintf(stderr, "[memtable-block] dst: declined status=%u (%s) transport=%s version=%u flags=%u "
                        "[%llu,%llu) seq=%llu/%llu keys=%llu bytes=%.1fMB offsets=%.1fMB verify=%d "
                        "crc=0x%08x src_port=%u rdma_built=%d%s\n",
                static_cast<unsigned>(status), MemTableBlockStatusName(status), t_name,
                static_cast<unsigned>(version), static_cast<unsigned>(flags),
                (unsigned long long)lo, (unsigned long long)hi, (unsigned long long)smallest,
                (unsigned long long)largest, (unsigned long long)count, data_size / 1048576.0,
                offsets_bytes / 1048576.0, verify ? 1 : 0, crc, static_cast<unsigned>(src_port),
                MigRdmaBuilt(), err.empty() ? "" : (" err=" + err).c_str());
#ifdef HAVE_IBVERBS
        if (ph) ph->Close();
#endif
        MemTableLandingRelease(land, land_pool);
        if (seq_claimed) MemTableSeqUnclaim(smallest);
        break;   // the src aborts its export and closes the conn
      }
      // ---- transfer: rdma = the src Connects and WRITEs (nothing to read here); tcp = the bytes
      // arrive on this conn, straight into the landing buffer (data in 64 MiB reads, then offsets).
      size_t recv_pieces = 1;
      if (!rdma_wire) {
        bool xfer_ok = true;
        recv_pieces = 0;
        for (uint64_t po = 0; xfer_ok && po < data_size; po += kRdmaBulkPieceBytes) {
          const size_t len =
              static_cast<size_t>(std::min<uint64_t>(kRdmaBulkPieceBytes, data_size - po));
          xfer_ok = ReadN(cfd, land + po, len);
          recv_pieces++;
        }
        if (xfer_ok) xfer_ok = ReadN(cfd, land + RoundUp8(data_size), static_cast<size_t>(offsets_bytes));
        recv_pieces++;
        if (!xfer_ok) {
          MemTableLandingRelease(land, land_pool);
          MemTableSeqUnclaim(smallest);
          fprintf(stderr, "[memtable-block] dst: conn closed during the tcp stream (seq=%llu after "
                          "%zu of the pieces)\n", (unsigned long long)smallest, recv_pieces);
          break;
        }
      }
      // Both transports: the src sends [done u8][write_secs f64].
      char dn[kMemTableBlockDoneBytes];
      const bool done_read = ReadN(cfd, dn, sizeof(dn));
#ifdef HAVE_IBVERBS
      if (ph) { ph->Close(); ph.reset(); }   // QP gone before the slot can be reused (a late WRITE hits a dead QP)
#endif
      if (!done_read) {
        MemTableLandingRelease(land, land_pool);
        MemTableSeqUnclaim(smallest);
        fprintf(stderr, "[memtable-block] dst: conn closed before the done message (seq=%llu transport=%s)\n",
                (unsigned long long)smallest, t_name);
        break;
      }
      uint8_t done = 0; double write_secs = 0;
      memcpy(&done, dn, 1); memcpy(&write_secs, dn + 1, 8);
      PhaseAdd("relink", "dst", "P2_memtable_recv", 0, _p, data_size + offsets_bytes, recv_pieces);
      _p = PhaseNowUs();
      uint8_t st = 0;
      std::string why;
      if (done != 0) { st = 1; why = "source reported failed WRITEs"; }
      const uint32_t* offs = reinterpret_cast<const uint32_t*>(land + RoundUp8(data_size));
      if (st == 0) {   // cheap shape check before the engine's own (ValidateBlockCheap re-validates)
        if (offs[0] != 0) { st = 1; why = "offsets[0] != 0"; }
        for (uint64_t i = 1; st == 0 && i < count; i++) {
          if (offs[i] <= offs[i - 1]) { st = 1; why = "offsets not increasing at " + std::to_string(i); }
        }
        if (st == 0 && offs[count - 1] >= data_size) { st = 1; why = "last offset >= data_size"; }
      }
      if (st == 0 && verify) {
        const uint32_t got = MemTableCrc32c(land, static_cast<size_t>(data_size));
        if (got != crc) {
          char cb[64];
          snprintf(cb, sizeof(cb), "crc32c mismatch wire=0x%08x local=0x%08x", crc, got);
          st = 1; why = cb;
        }
      }
      double install_secs = 0;
      if (st == 0) {
        const std::string src_ip = PeerIpOfSocket(cfd);
        const uint64_t t_install_us = PhaseNowUs();
        const auto t_install = std::chrono::steady_clock::now();
        MemTableAwaitAdd(smallest, lo, hi);   // before the install: a fast flush must find it
        rocksdb::ExternalMemTableBlock blk;
        blk.data = land;
        blk.data_size = static_cast<size_t>(data_size);
        blk.offsets = offs;
        blk.count = count;
        blk.smallest_seqno = smallest;
        blk.largest_seqno = largest;
        blk.request_flush = MigMemTableRequestFlush();
        // Runs from ~MemTable (a flush thread's JobContext::Clean or a foreground reader's
        // SuperVersion cleanup; no DB mutex): free the landing buffer, record the row, and hand the
        // OP 24 send to a detached thread -- never a TCP connect on the engine's thread. Captures by
        // value only (std::function must be copyable).
        blk.release = [land, land_pool, lo, hi, smallest, src_ip, src_port, t_install_us, t_install]() {
          uint64_t l0 = 0, bytes = 0;
          MemTableAwaitTake(smallest, lo, hi, &l0, &bytes);
          const double after =
              std::chrono::duration<double>(std::chrono::steady_clock::now() - t_install).count();
          PhaseAdd("relink", "dst", "P5_memtable_flushed", 0, t_install_us, bytes, 1);
          fprintf(stderr, "[memtable-block] dst: flushed gsn=%llu l0=#%llu after %.3fs "
                          "(l0_bytes=%.1fMB [%llu,%llu) landing=%s)\n",
                  (unsigned long long)smallest, (unsigned long long)l0, after, bytes / 1048576.0,
                  (unsigned long long)lo, (unsigned long long)hi, land_pool ? "pool" : "adhoc");
          MemTableLandingRelease(land, land_pool);
          if (g_ft_mode) FtMemCopyPending(lo, hi, smallest, false);   // [ft]
          std::thread([lo, hi, smallest, l0, after, src_ip, src_port] {
            FtMemCopyFlushedMarker(lo, hi, smallest);   // [ft] durable "flushed" on shared storage (no-op unless ft_mode)
            const int fd = src_ip.empty() ? -1 : ConnectToShard(src_ip, static_cast<int>(src_port));
            bool ok = fd >= 0;
            if (ok) {
              char m[1 + kMemTableFlushedBytes];
              const uint8_t op24 = OP_MIG_MEMTABLE_FLUSHED;
              const uint64_t u[4] = {lo, hi, smallest, l0};
              memcpy(m, &op24, 1);
              memcpy(m + 1, u, sizeof(u));
              memcpy(m + 1 + sizeof(u), &after, 8);
              uint8_t st24 = 1;
              ok = WriteN(fd, m, sizeof(m)) && ReadN(fd, &st24, 1) && st24 == 0;
              close(fd);
            }
            if (!ok) {
              fprintf(stderr, "[memtable-block] dst: OP 24 to %s:%u for gsn=%llu failed "
                              "(the src frees its slot by MIG_MEMTABLE_FLUSH_TIMEOUT_S)\n",
                      src_ip.c_str(), static_cast<unsigned>(src_port), (unsigned long long)smallest);
            }
            PhaseFlush();   // the P5 row lands now, not at the next conn close
          }).detach();
        };
        const auto t_i = std::chrono::steady_clock::now();
        rocksdb::Status is = RootDB(db)->InstallExternalMemTable(db->DefaultColumnFamily(), std::move(blk));
        install_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_i).count();
        PhaseAdd("relink", "dst", "P3a_install_memtable", 0, _p, data_size, count);
        if (!is.ok()) {
          st = 1; why = "install: " + is.ToString();
          uint64_t d0 = 0, d1 = 0;
          MemTableAwaitTake(smallest, lo, hi, &d0, &d1);   // release() is never called on failure
        }
      }
      if (st != 0) {
        MemTableLandingRelease(land, land_pool);
        MemTableSeqUnclaim(smallest);   // [T3] a retry at this gsn may be admitted
        fprintf(stderr, "[memtable-block] dst: install failed: %s (keys=%llu bytes=%.1fMB seq=%llu "
                        "done=%u src_write=%.3fs transport=%s)\n",
                why.c_str(), (unsigned long long)count, data_size / 1048576.0,
                (unsigned long long)smallest, static_cast<unsigned>(done), write_secs, t_name);
      } else {
        if (g_ft_mode) FtMemCopyPending(lo, hi, smallest, true);   // [ft] pending until the release callback
        fprintf(stderr, "[memtable-block] dst: installed id=%llu keys=%llu bytes=%.1fMB in %.3fs "
                        "(src_write=%.3fs request_flush=%d verify=%d seq=%llu [%llu,%llu) src_port=%u "
                        "transport=%s landing=%s)\n",
                0ull, (unsigned long long)count, data_size / 1048576.0, install_secs, write_secs,
                MigMemTableRequestFlush() ? 1 : 0, verify ? 1 : 0, (unsigned long long)smallest,
                (unsigned long long)lo, (unsigned long long)hi, static_cast<unsigned>(src_port),
                t_name, land_pool ? "pool" : "adhoc");
      }
      {
        char ack[kMemTableBlockAckBytes];
        const uint64_t memtable_id = 0;   // not exposed by DB::InstallExternalMemTable (Status only)
        memcpy(ack, &st, 1);
        memcpy(ack + 1, &memtable_id, 8);
        memcpy(ack + 9, &install_secs, 8);
        if (!WriteN(cfd, ack, sizeof(ack))) break;
      }
    } else if (op == OP_MIG_MEMTABLE_FLUSHED) {
      // [memtable block 2026-09-24] src: the dst flushed the block (its release callback fired) -> free
      // the staging slot (rdma) / drop the pending entry (tcp). Always answered; st=1 = unknown block
      // (already reaped by the flush timeout, or never registered) -- logged with the seq (T4).
      char m[kMemTableFlushedBytes];
      if (!ReadN(cfd, m, sizeof(m))) break;
      uint64_t u[4] = {0, 0, 0, 0};   // lo, hi, smallest, l0_file_number
      double flush_secs = 0;
      memcpy(u, m, sizeof(u));
      memcpy(&flush_secs, m + sizeof(u), 8);
      uint8_t st = 1;
      MemTablePending found{nullptr, 0, 0, 0, {}};
      if (MemTablePendingErase(nullptr, u[0], u[1], u[2], &found)) {
        MemTablePoolRelease(found.slot);   // no-op under tcp (nullptr)
        const double after =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - found.t_install).count();
        fprintf(stderr, "[memtable-block] src: dst flushed gsn=%llu l0=#%llu after %.3fs "
                        "(dst flush %.3fs, [%llu,%llu); %s)\n",
                (unsigned long long)u[2], (unsigned long long)u[3], after, flush_secs,
                (unsigned long long)u[0], (unsigned long long)u[1],
                found.slot ? "staging slot released" : "tcp: no staging slot");
        st = 0;
      }
      if (st != 0) {
        fprintf(stderr, "[memtable-block] src: OP 24 for unknown block gsn=%llu [%llu,%llu) l0=#%llu "
                        "dst_flush=%.3fs (already reaped, or never registered here)\n",
                (unsigned long long)u[2], (unsigned long long)u[0], (unsigned long long)u[1],
                (unsigned long long)u[3], flush_secs);
      }
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_RELINK_REG) {
      // dst: register one existing/external SST at (level, gsn) with NO copy -- legacy single-file,
      // IN PLACE (external_path + GSN). [rename 2026-10-10] unaffected by --relink_mode: the rename
      // flag rides the versioned batch opcode (21) only; the harness never sends 11.
      uint16_t pl; int32_t level; uint64_t gsn;
      if (!ReadN(cfd, &pl, 2)) break;
      std::string path(pl, '\0');
      if ((pl && !ReadN(cfd, &path[0], pl)) || !ReadN(cfd, &level, 4) || !ReadN(cfd, &gsn, 8)) break;
      rocksdb::Status rs = db->RegisterExternalFileInPlace(
          db->DefaultColumnFamily(), path, (int)level, (rocksdb::SequenceNumber)gsn);
      if (!rs.ok()) fprintf(stderr, "[relink] RegisterExternalFileInPlace(%s,L%d,gsn=%llu) failed: %s\n",
                            path.c_str(), (int)level, (unsigned long long)gsn, rs.ToString().c_str());
      else g_mig_relink_files.fetch_add(1, std::memory_order_relaxed);
      uint8_t st = rs.ok() ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_RELINK_REG_BATCH ||
               op == OP_MIG_RELINK_REG_BATCH2 ||
               op == OP_MIG_RELINK_REG_BATCH3) {
      // [§21] dst: register N files in ONE RegisterExternalFilesInPlace (1 VersionEdit + 1
      // LogAndApply). Per file may carry src-known user-key bounds + size -> skip HDFS open.
      // [relink fast-register 2026-09-19] BATCH2 additionally carries the six table stats, which
      // remove the dst's SECOND per-file read (the eager LoadTableHandlers open inside LogAndApply
      // and MaybeInitializeFileMetaData). BATCH3 additionally carries each
      // physical SST's stable 16-byte ID under a versioned/flagged envelope;
      // opcodes 12 and 19 are parsed exactly as before.
      const bool versioned = (op == OP_MIG_RELINK_REG_BATCH3);
      bool have_meta = (op == OP_MIG_RELINK_REG_BATCH2);
      bool rename_into_db = false;   // [rename 2026-10-10] flags&2 of the versioned envelope
      uint32_t n;
      if (versioned) {
        uint16_t version = 0, flags = 0;
        if (!ReadN(cfd, &version, sizeof(version)) ||
            !ReadN(cfd, &flags, sizeof(flags)) ||
            !ReadN(cfd, &n, sizeof(n))) {
          break;
        }
        // [rename 2026-10-10] flags&2 = rename baseline; accepted only when THIS dst also runs
        // --relink_mode=rename (a CP-armed in-place dst that renamed would transfer refcount keys
        // under its own shard id and leak them -- mode skew is refused loudly, like binary skew).
        const bool rename_flag = (flags & kRelinkRegisterWireFlagRename) != 0;
        if (version != kRelinkRegisterWireVersion ||
            (flags & ~(kRelinkRegisterWireFlagTableStats | kRelinkRegisterWireFlagRename)) != 0 ||
            (rename_flag && !g_relink_rename)) {
          // [rename fix 2026-10-10] ★RENAME_INVALID prefix when the src asked for the rename baseline
          // (the API-contract marker for every rename-mode integrity failure); the in-place line is unchanged.
          fprintf(stderr,
                  "[relink] %sunsupported batch-register envelope "
                  "version=%u flags=%u%s\n",
                  rename_flag ? "★RENAME_INVALID " : "",
                  static_cast<unsigned>(version),
                  static_cast<unsigned>(flags),
                  (rename_flag && !g_relink_rename) ? " (rename flag, but this dst runs relink_mode=inplace)" : "");
          uint8_t st = 1;
          WriteN(cfd, &st, sizeof(st));
          break;
        }
        have_meta = (flags & kRelinkRegisterWireFlagTableStats) != 0;
        rename_into_db = rename_flag;
      } else if (!ReadN(cfd, &n, sizeof(n))) {
        break;
      }
      // [rename fix 2026-10-10] The reverse skew: a rename-mode dst must not register an IN-PLACE envelope
      // (opcode 12/19, or a 21 without the rename bit) by external_path. In a rename cell every CN runs
      // WITHOUT Storage-CP (run_group.sh launches them so), so such a shared reference is unprotected and
      // the src's next compaction can delete a file this dst still reads (the 0807_2 failure mode).
      // Unreachable through run_group (both CNs get the same MIG_RELINK_MODE); reachable from
      // smoke_relink.sh / manual launches with mixed environments. Refused before any record is read, like
      // the version check above: st=1 -> the src's export fails -> coordinator ABORT_EXPORT, nothing
      // registered. Never fires in-place (g_relink_rename == 0).
      if (g_relink_rename && !rename_into_db) {
        fprintf(stderr, "[relink] ★RENAME_INVALID unsupported batch-register envelope op=%u (in-place envelope, "
                        "but this dst runs relink_mode=rename)\n", static_cast<unsigned>(op));
        uint8_t st = 1;
        WriteN(cfd, &st, sizeof(st));
        break;
      }
      // [sst access stats 2026-10-04] select=file: stamp the redirect (see g_relink_register_db_us)
      if (MigCacheSelectOn()) {
        g_relink_register_db_us.store(rocksdb::SstAccessStatsNowMicros(db), std::memory_order_relaxed);
      }
      uint64_t _p = PhaseNowUs();
      std::vector<rocksdb::ExternalFileForRegister> files;
      files.reserve(n);
      bool ok_read = true;
      for (uint32_t i = 0; i < n; i++) {
        uint16_t pl, sl, ll; int32_t lvl; uint64_t gsn, sz;
        if (!ReadN(cfd, &pl, 2)) { ok_read = false; break; }
        std::string path(pl, '\0');
        if ((pl && !ReadN(cfd, &path[0], pl)) || !ReadN(cfd, &lvl, 4) ||
            !ReadN(cfd, &gsn, 8) || !ReadN(cfd, &sl, 2)) { ok_read = false; break; }
        std::string smallest(sl, '\0');
        if ((sl && !ReadN(cfd, &smallest[0], sl)) || !ReadN(cfd, &ll, 2)) { ok_read = false; break; }
        std::string largest(ll, '\0');
        if ((ll && !ReadN(cfd, &largest[0], ll)) || !ReadN(cfd, &sz, 8)) { ok_read = false; break; }
        uint64_t st6[6] = {0, 0, 0, 0, 0, 0};
        if (have_meta && !ReadN(cfd, st6, sizeof(st6))) { ok_read = false; break; }
        std::string unique_id;
        if (versioned) {
          uint8_t unique_id_len = 0;
          if (!ReadN(cfd, &unique_id_len, sizeof(unique_id_len)) ||
              (unique_id_len != 0 && unique_id_len != 16)) {
            ok_read = false;
            break;
          }
          unique_id.resize(unique_id_len);
          if (unique_id_len != 0 &&
              (!ReadN(cfd, &unique_id[0], unique_id_len) ||
               std::all_of(unique_id.begin(), unique_id.end(),
                           [](char c) { return c == 0; }))) {
            ok_read = false;
            break;
          }
        }
        rocksdb::ExternalFileForRegister fr;
        fr.external_file = std::move(path);
        fr.level = (int)lvl;
        fr.global_seqno = (rocksdb::SequenceNumber)gsn;
        fr.smallest_user = std::move(smallest);
        fr.largest_user = std::move(largest);
        fr.file_size = sz;
        fr.unique_id = std::move(unique_id);
        fr.rename_into_db = rename_into_db;   // [rename 2026-10-10] batch API only; false = in-place as before
        // num_entries == 0 (opcode 12, or a file the src had no stats for) => the engine reads
        // the properties block itself, exactly as before.
        fr.num_entries = st6[0];
        fr.num_deletions = st6[1];
        fr.raw_key_size = st6[2];
        fr.raw_value_size = st6[3];
        fr.oldest_ancester_time = st6[4];
        fr.file_creation_time = st6[5];
        files.push_back(std::move(fr));
      }
      if (!ok_read) {
        if (versioned) {
          uint8_t st = 1;
          WriteN(cfd, &st, sizeof(st));
        }
        break;
      }
      // [migphase] P2 for relink: the ENTIRE wire transfer = N path/bounds records. bytes here is
      // the true on-wire cost of a 0-byte migration (kilobytes), against P3b's GB of relocation.
      uint64_t _wire = versioned ? 8 : 4;  // envelope/count after opcode
      for (const auto& f : files) {
        _wire += 26 + f.external_file.size() + f.smallest_user.size() +
                 f.largest_user.size();
        if (have_meta) _wire += 6 * sizeof(uint64_t);
        if (versioned) _wire += 1 + f.unique_id.size();
      }
      PhaseAdd("relink", "dst", "P2_recv", 0, _p, _wire, files.size());
      _p = PhaseNowUs();
      rocksdb::RegisterInPlaceStats rstats;   // [bulk rename 2026-10-10] stays 0/0/0 unless the batch renamed
      rocksdb::Status rs = RootDB(db)->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), files, &rstats);
      FtDstAutoCompaction(db, true, rs.ok() ? "registered" : "register failed");   // [ft 2026-11-06] the gate opened at PREPARE
      if (rs.ok()) ft_crash::Check("dst_after_register");   // [ft] steps 3+4 done, the export not yet acknowledged
      if (rs.ok() && g_ft_mode && !files.empty()) {   // [ft 2026-11-05] rewrite the registered range in the background (FtAbsorbRange)
        uint64_t alo = ~0ull, ahi = 0;
        for (const auto& f : files) {
          if (f.smallest_user.size() == 8) alo = std::min(alo, DecKey(rocksdb::Slice(f.smallest_user)));
          if (f.largest_user.size() == 8) ahi = std::max(ahi, DecKey(rocksdb::Slice(f.largest_user)) + 1);
        }
        if (alo < ahi) std::thread([db, alo, ahi] { FtAbsorbRange(db, alo, ahi, "after register", false); }).detach();
      }
      uint64_t _reg_bytes = 0;
      for (const auto& f : files) _reg_bytes += f.file_size;
      // [migphase] P3b: install = 1 VersionEdit + 1 LogAndApply + InstallSuperVersion. No P3a for
      // the files — there is no data landing step for them; bytes = the data made visible purely by
      // metadata. NOTE [memtable block 2026-09-24]: the memtable slice is no longer a file in this
      // batch (it arrived earlier on this conn as the OP 23 block: P2_memtable_recv +
      // P3a_install_memtable); the src row relink/P3b_register_rpc adds the block's data_size to
      // the file sizes, so src bytes = dst bytes + block bytes by construction.
      PhaseAdd("relink", "dst", "P3b_register", 0, _p, _reg_bytes, files.size());
      // [bulk rename 2026-10-10] The rename pass INSIDE P3b_register as its own OVERLAPPING row (like the dst
      // P3a rows under copy-rdma: informational, never a partition member): dur = the engine's wall clock over
      // the parallel hdfsRenames (RELINK_RENAME_THREADS, engine default 32), items = files renamed, bytes = 0
      // (a metadata move). t0 = the register call's start -- the pass sits after the batch validation inside
      // it and only the duration is consumed (make_decomp_fig.py carves it out of 'register' and prints
      // "N files renamed in X ms"). No row for in-place batches, so their migphase CSVs are unchanged.
      if (rename_into_db && rs.ok())
        PhaseAddDur("relink", "dst", "P3b_rename", 0, _p, rstats.rename_micros, 0, rstats.renamed);
      if (!rs.ok()) {
        // [rename fix 2026-10-10] ★RENAME_INVALID prefix under rename (the API-contract marker for any
        // rename-mode integrity failure); the in-place line is unchanged. A rename-back that failed is
        // the one engine failure invisible on stderr (ROCKS_LOG_ERROR -> the RocksDB LOG only, which no
        // gate reads): the count comes back through RegisterInPlaceStats and is printed here so
        // run_group's 'RenameFile.*fail' alternative and smoke_relink.sh's grep actually see it.
        fprintf(stderr, "[relink] %sRegisterExternalFilesInPlace(%zu files) failed: %s\n",
                rename_into_db ? "★RENAME_INVALID " : "", files.size(), rs.ToString().c_str());
        if (rstats.rename_back_failed > 0)
          fprintf(stderr, "[relink] ★RENAME_INVALID RenameFile rename-back failed for %llu of %zu files: each "
                          "sits at %s/<num>.sst untracked by any MANIFEST while the src MANIFEST still names "
                          "its old path (paths in this DB's LOG)\n",
                  (unsigned long long)rstats.rename_back_failed, files.size(), g_db_path.c_str());
      } else {
        g_mig_relink_files.fetch_add(files.size(), std::memory_order_relaxed);
        // [rename 2026-10-10] the gate token of a rename-mode dst: every file now lives under this DB's
        // dir as <number>.sst with an empty external_path (the engine renamed back on any failure above).
        // [bulk rename 2026-10-10] + the pass's count / wall clock / fan-out, so srv_s<dst>.log alone says
        // how long the file moves took against the source's compaction wait.
        if (rename_into_db)
          fprintf(stderr, "[relink] dst: rename-registered %zu files into %s (%llu renamed in %.1f ms on %llu threads)\n",
                  files.size(), g_db_path.c_str(), (unsigned long long)rstats.renamed,
                  rstats.rename_micros / 1e3, (unsigned long long)rstats.rename_threads);
      }
      uint8_t st = rs.ok() ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_CACHE_DUMP) {
      // Legacy opcode 17 keeps its original general-dump decoding. New
      // priority-aware warmup uses OP_MIG_CACHE_WARMUP exclusively.
      const CacheTransferDeadline deadline = NewCacheTransferDeadline();
      if (!SetCacheSocketTimeouts(cfd)) break;
      std::unique_lock<std::mutex> restore_guard(g_cache_handoff_dst_mu,
                                                 std::try_to_lock);
      if (!restore_guard.owns_lock()) {
        fprintf(stderr,
                "[warmup] dst: legacy cache dump rejected: restore busy\n");
        break;
      }
      rocksdb::CacheDumpOptions cdo;
      cdo.clock = rocksdb::SystemClock::Default().get();
      constexpr size_t kRecordOverhead = 1024;
      const size_t local_max_entry_bytes = MigCacheMaxEntryBytes();
      const size_t max_packet_bytes =
          local_max_entry_bytes >
                  std::numeric_limits<size_t>::max() - kRecordOverhead
              ? std::numeric_limits<size_t>::max()
              : local_max_entry_bytes + kRecordOverhead;
      std::unique_ptr<rocksdb::CacheDumpReader> rd(
          new SocketCacheDumpReader(cfd, max_packet_bytes, deadline));
      std::unique_ptr<rocksdb::CacheDumpedLoader> loader;
      rocksdb::Status s = rocksdb::NewDefaultCacheDumpedLoaderToPrimary(
          cdo, g_bbt_opts, g_block_cache, std::move(rd), &loader);
      rocksdb::IOStatus ios;
      if (s.ok()) ios = loader->RestoreCacheEntriesToPrimaryCache();
      fprintf(stderr, "[warmup] dst: legacy opcode-17 restore (%s/%s)\n",
              s.ToString().c_str(), ios.ToString().c_str());
      break;
    } else if (op == OP_MIG_CACHE_WARMUP) {
      // Versioned, priority-aware data-block stream. Parse and validate the
      // fixed preamble before accepting expensive decode/admission work.
      const CacheTransferDeadline deadline = NewCacheTransferDeadline();
      if (!SetCacheSocketTimeouts(cfd)) break;
      uint32_t magic = 0;
      uint16_t version = 0, flags = 0;
      uint64_t sender_max_entry_bytes = 0;
      const bool header_read =
          CacheReadN(cfd, &magic, sizeof(magic), deadline) &&
          CacheReadN(cfd, &version, sizeof(version), deadline) &&
          CacheReadN(cfd, &flags, sizeof(flags), deadline) &&
          CacheReadN(cfd, &sender_max_entry_bytes,
                     sizeof(sender_max_entry_bytes), deadline);
      // [rdma pull 2026-09-23] The flag is decoded BEFORE the BUSY try-lock decision: a pull
      // needs this side to be MIG_CACHE_TRANSPORT=rdma AND built with verbs, otherwise
      // BAD_HEADER, so a mismatched pair runs cold with the log line below and never crashes.
      // The plain push (flags == Priority) is accepted whatever this side's transport is.
      // [rdma push / bulk 2026-09-23] Two more flag shapes, same rule (mismatch = BAD_HEADER =
      // cold, never a crash): Priority|RdmaPush needs this side to be transport rdma_push;
      // Priority|RdmaPull|RdmaBulk needs transport rdma AND MIG_CACHE_RDMA_MODE=bulk (a bulk
      // source ships a region the selective receiver would misread as the count field).
      const bool rdma_pull = (flags & kCacheWarmupWireFlagRdmaPull) != 0;
      const bool rdma_push = (flags & kCacheWarmupWireFlagRdmaPush) != 0;
      const bool rdma_bulk = (flags & kCacheWarmupWireFlagRdmaBulk) != 0;
      // [recv ring 2026-10-11] MIG_CACHE_RECV_RING_MB: a ring-mode destination takes the rdma_push
      // shape ONLY with the RecvRing flag, a non-ring one never takes the flag -- a mismatched pair
      // answers BAD_HEADER = explicit cold handoff, both ways (wire.h). Off: today's expression.
      const bool recv_ring = (flags & kCacheWarmupWireFlagRecvRing) != 0;
      const bool flags_ok =
          flags == kCacheWarmupWireFlagPriority ||
          flags == (kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPull) ||
          flags == (kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPull |
                    kCacheWarmupWireFlagRdmaBulk) ||
          (!MigCacheRecvRingOn() &&
           flags == (kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPush)) ||
          (MigCacheRecvRingOn() &&
           flags == (kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagRdmaPush |
                     kCacheWarmupWireFlagRecvRing));
      const bool transport_ok =
          rdma_push ? (MigRdmaBuilt() == 1 && MigCacheTransportRdmaPush())
          : rdma_bulk ? (MigRdmaBuilt() == 1 && MigCacheTransportRdma() && MigCacheRdmaModeBulk())
          : (!rdma_pull || (MigRdmaBuilt() == 1 && MigCacheTransportRdma()));
      // [sst access stats 2026-10-04] MIG_CACHE_SELECT=file speaks version 5 on the rdma_push shape
      // only (file table + accept list, wire.h); a select=off destination keeps requiring 3 for
      // every shape, so a mismatched pair answers BAD_HEADER = explicit cold hand-off (the 2->3
      // rule). The tcp push, the pull and bulk stay at 3 whatever this side's select is.
      const uint16_t expected_version =
          (rdma_push && MigCacheSelectFile())  ? kCacheWarmupWireVersionSelect
          : (rdma_push && MigCacheSelectBlock()) ? kCacheWarmupWireVersionSelectBlock
          : (rdma_push && MigCacheSelectAge())   ? kCacheWarmupWireVersionSelectAge
                                                 : kCacheWarmupWireVersion;
#ifdef MIGAGENT_LIB
      // [migagent select 2026-10-25] the library's tcp select stream: Priority|TcpSelect at version 5 (file) /
      // 6 (block), taken only when this side is the library AND runs the same select mode (else BAD_HEADER =
      // cold, as for every other mismatch).
      const bool tcp_select = g_migagent_lib &&
                              flags == (kCacheWarmupWireFlagPriority | kCacheWarmupWireFlagTcpSelect);
      const bool tcp_select_ok =
          tcp_select && (MigCacheSelectFile() || MigCacheSelectBlock()) && !MigCacheTransportRdmaAny() &&
          version == (MigCacheSelectFile() ? kCacheWarmupWireVersionSelect : kCacheWarmupWireVersionSelectBlock);
#endif
      const bool header_ok =
          header_read && magic == kCacheWarmupWireMagic &&
#ifdef MIGAGENT_LIB
          (tcp_select ? tcp_select_ok : (version == expected_version && flags_ok && transport_ok)) &&
#else
          version == expected_version &&
          flags_ok && transport_ok &&
#endif
          MigWarmupOn() &&
          sender_max_entry_bytes > 0 &&
          sender_max_entry_bytes <= MigCacheMaxEntryBytes();
      std::unique_lock<std::mutex> restore_guard(g_cache_handoff_dst_mu,
                                                 std::try_to_lock);
#ifdef MIGAGENT_LIB
      // [migagent 2026-10-22] Library mode moves one host's tenants back to back (CAB: three userclient
      // runs seconds apart) and the source's single per-destination worker starts the next tenant's
      // stream as soon as it has written the previous one (it waits for no completion). The previous
      // stream's inserter drain still holds this lock for a moment, so the next handshake found it BUSY
      // and the whole stream was dropped (cell r5: tenant 13's blocks never arrived). Wait for the slot
      // instead, bounded below the source's ack inactivity guard (MIG_CACHE_IO_TIMEOUT_S) so a stream
      // that is still being admitted when the bound lapses is reported BUSY exactly as before. The KV
      // server keeps the plain try-lock (one move at a time there).
      if (g_migagent_lib && header_ok && !restore_guard.owns_lock()) {
        const int slot_wait_s = std::max(1, MigCacheIoTimeoutSeconds() - 3);
        const auto wait_until = std::chrono::steady_clock::now() + std::chrono::seconds(slot_wait_s);
        while (!restore_guard.try_lock() && std::chrono::steady_clock::now() < wait_until)
          std::this_thread::sleep_for(std::chrono::milliseconds(5));
      }
#endif
      uint8_t ack = !header_ok                  ? CACHE_WARMUP_ACK_BAD_HEADER
                    : !restore_guard.owns_lock() ? CACHE_WARMUP_ACK_BUSY
                                                 : CACHE_WARMUP_ACK_OK;
      if (!CacheWriteN(cfd, &ack, sizeof(ack), deadline) ||
          ack != CACHE_WARMUP_ACK_OK) {
        if (header_read) {
          // [recv ring 2026-10-11] the ring tokens only when either side speaks it (else "": the
          // line is exactly today's)
          char ring_note[64] = "";
          if (recv_ring || MigCacheRecvRingOn()) {
            snprintf(ring_note, sizeof(ring_note), " recv_ring=%u local_recv_ring_mb=%zu",
                     recv_ring ? 1u : 0u, MigCacheRecvRingMb());
          }
          fprintf(stderr,
                  "[warmup] dst: versioned stream rejected (ack=%u magic=%08x "
                  "version=%u flags=%u sender_max=%llu local_max=%zu "
                  "rdma_pull=%u local_transport=%s rdma_built=%d "
                  "rdma_push=%u rdma_bulk=%u local_rdma_mode=%s%s)\n",
                  static_cast<unsigned>(ack), magic,
                  static_cast<unsigned>(version), static_cast<unsigned>(flags),
                  (unsigned long long)sender_max_entry_bytes,
                  MigCacheMaxEntryBytes(), rdma_pull ? 1u : 0u,
                  MigCacheTransportName(), MigRdmaBuilt(),
                  rdma_push ? 1u : 0u, rdma_bulk ? 1u : 0u,
                  MigCacheTransportRdmaAny() ? MigCacheRdmaModeName() : "n/a", ring_note);
        }
        break;
      }
#ifdef MIGAGENT_LIB
      if (tcp_select) {   // [migagent select 2026-10-25] the lock above is held for its duration
        TcpSelectWarmupReceive(cfd, deadline, static_cast<size_t>(sender_max_entry_bytes), db);
        break;
      }
#endif
      if (rdma_pull || rdma_push) {
#ifdef HAVE_IBVERBS
        // One-sided handoffs; the try-lock above is held for their duration.
        if (rdma_push) {
          RdmaPushWarmupReceive(cfd, deadline,
                                static_cast<size_t>(sender_max_entry_bytes), db);
        } else if (rdma_bulk) {
          RdmaBulkWarmupReceive(cfd, deadline,
                                static_cast<size_t>(sender_max_entry_bytes));
        } else {
          // Destination-driven one-sided pull, unchanged.
          RdmaPullWarmupReceive(cfd, deadline,
                                static_cast<size_t>(sender_max_entry_bytes));
        }
#else
        // Unreachable: transport_ok is false without HAVE_IBVERBS.
        fprintf(stderr, "[warmup] dst: rdma pull/push requested but not built with "
                        "HAVE_IBVERBS\n");
#endif
        break;
      }

      // Install hot blocks for the relinked physical files into this primary
      // cache. A busy destination never waits here; it rejected the handshake
      // above, bounding concurrent decode/allocation pressure.
      auto _t0 = std::chrono::steady_clock::now();
      rocksdb::CacheDumpOptions cdo;
      cdo.clock = rocksdb::SystemClock::Default().get();
      constexpr size_t kWarmupRecordOverhead = 1024;
      const size_t max_entry_bytes =
          static_cast<size_t>(sender_max_entry_bytes);
      const size_t max_packet_bytes =
          max_entry_bytes >
                  std::numeric_limits<size_t>::max() - kWarmupRecordOverhead
              ? std::numeric_limits<size_t>::max()
              : max_entry_bytes + kWarmupRecordOverhead;
      std::unique_ptr<rocksdb::CacheDumpReader> rd(
          new SocketCacheDumpReader(cfd, max_packet_bytes, deadline));
      std::unique_ptr<rocksdb::CacheDumpedLoader> loader;
      rocksdb::Status s = rocksdb::NewDefaultCacheDumpedLoaderToPrimary(
          cdo, g_bbt_opts, g_block_cache, std::move(rd), &loader);
      rocksdb::IOStatus ios;
      rocksdb::CacheWarmupTransferStats ws;
      // [warmup insert 2026-09-23] streaming mode: the loader's reader thread (this connection
      // thread) copies each unit into AllocateBlock(len, arena|nullptr) and hands it to the
      // sink; threads_high workers admit it (Owned) while the next frames are being read. The
      // loader's ws then carries only the reader-side gate counts (skipped_invalid/too_large);
      // the workers' sum is added below -- no double count (see the engine header).
      WarmupInserter inserter(deadline, g_cache_arena ? g_cache_arena.get() : nullptr, 0);
      if (s.ok()) {
        inserter.StartStreaming();
        loader->SetWarmupUnitSink(inserter.Sink(), g_cache_arena ? g_cache_arena.get() : nullptr);
        rocksdb::CacheWarmupOptions warmup_options;
        warmup_options.max_entry_bytes = max_entry_bytes;
        warmup_options.max_entries = MigBlockCacheMaxEntries();
        warmup_options.max_total_bytes = MigBlockCacheMaxTotalBytes();
        warmup_options.max_transfer_duration_micros =
            CacheTransferRemainingMicros(deadline);
        ios = loader->RestoreWarmupCacheEntriesToPrimaryCache(warmup_options,
                                                              &ws);
      }
      inserter.CloseAndJoin();
      AddWarmupStats(&ws, inserter.Sum());
      if (s.ok() && !inserter.loader_status().ok()) s = inserter.loader_status();
      if (ios.ok() && inserter.timed_out()) ios = rocksdb::IOStatus::TimedOut("warmup insert deadline");
      g_wu_blk_admitted.fetch_add(ws.entries_inserted, std::memory_order_relaxed);
      double _secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - _t0).count();
      fprintf(stderr,
              "[warmup] dst: received=%llu payload=%.1fMB admitted=%llu "
              "duplicate=%llu "
              "rejected_no_space=%llu invalid=%llu classes(admitted high=%llu "
              "low=%llu "
              "bottom=%llu)%s in %.2fs (%s/%s)\n",
              (unsigned long long)ws.entries_received,
              ws.payload_bytes / 1048576.0,
              (unsigned long long)ws.entries_inserted,
              (unsigned long long)ws.entries_duplicate,
              (unsigned long long)ws.entries_rejected_no_space,
              (unsigned long long)ws.skipped_invalid,
              (unsigned long long)ws.high.entries_inserted,
              (unsigned long long)ws.low.entries_inserted,
              (unsigned long long)ws.bottom.entries_inserted,
              inserter.Report().Token().c_str(), _secs,
              s.ToString().c_str(), ios.ToString().c_str());
      // no response; the src closes its side and this connection ends
      break;
    } else if (op == OP_MIG_TABLE_CACHE_WARMUP) {
      // TableReader metadata has its own connection, lock, limits, and
      // admission API. It is intentionally independent of the block-cache
      // stream, so either class can finish, fail, or be rejected on its own.
      const CacheTransferDeadline deadline = NewCacheTransferDeadline();
      if (!SetCacheSocketTimeouts(cfd)) break;
      uint32_t magic = 0;
      uint16_t version = 0, flags = 0;
      uint64_t sender_max_entry_bytes = 0, sender_max_total_bytes = 0;
      const bool header_read =
          CacheReadN(cfd, &magic, sizeof(magic), deadline) &&
          CacheReadN(cfd, &version, sizeof(version), deadline) &&
          CacheReadN(cfd, &flags, sizeof(flags), deadline) &&
          CacheReadN(cfd, &sender_max_entry_bytes,
                     sizeof(sender_max_entry_bytes), deadline) &&
          CacheReadN(cfd, &sender_max_total_bytes,
                     sizeof(sender_max_total_bytes), deadline);
      // [sst access stats 2026-10-04] select=file speaks table version 4 (per-entry source counters);
      // a mismatched pair answers BAD_HEADER = explicit cold hand-off, as for the block stream.
      const bool select_file = MigCacheSelectOn();   // file OR block (see the sender)
      const bool header_ok =
          header_read && magic == kTableCacheWarmupWireMagic &&
          version == (select_file ? kTableCacheWarmupWireVersionSelect
                                  : kTableCacheWarmupWireVersion) &&
          (flags == 0 || (select_file && flags == kTableCacheWarmupFlagCountersValid)) &&
          MigTableWarmupOn() &&
          sender_max_entry_bytes > 0 && sender_max_total_bytes > 0 &&
          sender_max_entry_bytes <= MigCacheMaxEntryBytes() &&
          sender_max_total_bytes <= MigTableCacheMaxTotalBytes();
      std::unique_lock<std::mutex> restore_guard(
          g_table_cache_handoff_dst_mu, std::try_to_lock);
      const uint8_t ack =
          !header_ok                     ? CACHE_WARMUP_ACK_BAD_HEADER
          : !restore_guard.owns_lock()   ? CACHE_WARMUP_ACK_BUSY
                                          : CACHE_WARMUP_ACK_OK;
      if (!CacheWriteN(cfd, &ack, sizeof(ack), deadline) ||
          ack != CACHE_WARMUP_ACK_OK) {
        if (header_read) {
          fprintf(stderr,
                  "[warmup:table] dst: stream rejected (ack=%u magic=%08x "
                  "version=%u flags=%u sender_max_entry=%llu "
                  "sender_max_total=%llu local_max_entry=%zu "
                  "local_max_total=%zu)\n",
                  static_cast<unsigned>(ack), magic,
                  static_cast<unsigned>(version),
                  static_cast<unsigned>(flags),
                  (unsigned long long)sender_max_entry_bytes,
                  (unsigned long long)sender_max_total_bytes,
                  MigCacheMaxEntryBytes(), MigTableCacheMaxTotalBytes());
        }
        break;
      }

      const size_t max_entry_bytes =
          static_cast<size_t>(sender_max_entry_bytes);
      const size_t max_total_bytes =
          static_cast<size_t>(sender_max_total_bytes);
      std::vector<rocksdb::ExternalTableCacheEntry> entries;
      uint64_t entries_received = 0, payload_bytes_received = 0;
      uint64_t source_entries_sent = 0, source_payload_bytes = 0;
      uint64_t source_skipped_total_limit = 0;
      size_t accounted_bytes = 0;
      const char* decode_error = nullptr;
      bool saw_footer = false;

      while (decode_error == nullptr) {
        uint8_t kind = 0xff;
        if (!CacheReadN(cfd, &kind, sizeof(kind), deadline)) {
          decode_error = "record-kind read/timeout";
          break;
        }
        if (kind == 0) {
          if (!CacheReadN(cfd, &source_entries_sent,
                          sizeof(source_entries_sent), deadline) ||
              !CacheReadN(cfd, &source_payload_bytes,
                          sizeof(source_payload_bytes), deadline) ||
              !CacheReadN(cfd, &source_skipped_total_limit,
                          sizeof(source_skipped_total_limit), deadline)) {
            decode_error = "footer read/timeout";
          } else if (source_entries_sent != entries_received ||
                     source_payload_bytes != payload_bytes_received) {
            decode_error = "footer count mismatch";
          } else {
            saw_footer = true;
          }
          break;
        }
        if (kind != 1) {
          decode_error = "unknown record kind";
          break;
        }
        if (entries_received >= kTableWarmupMaxEntries) {
          decode_error = "too many entries";
          break;
        }

        uint32_t path_len = 0, range_count = 0;
        uint64_t file_size = 0;
        uint8_t unique_id_len = 0;
        if (!CacheReadN(cfd, &path_len, sizeof(path_len), deadline) ||
            !CacheReadN(cfd, &file_size, sizeof(file_size), deadline) ||
            !CacheReadN(cfd, &unique_id_len, sizeof(unique_id_len), deadline) ||
            !CacheReadN(cfd, &range_count, sizeof(range_count), deadline)) {
          decode_error = "entry header read/timeout";
          break;
        }
        // [sst access stats 2026-10-04] version 4: the source's {hits, misses, age} of this file.
        SelTableStat src_stat;
        if (select_file &&
            (!CacheReadN(cfd, &src_stat.hits, sizeof(src_stat.hits), deadline) ||
             !CacheReadN(cfd, &src_stat.misses, sizeof(src_stat.misses), deadline) ||
             !CacheReadN(cfd, &src_stat.age_micros, sizeof(src_stat.age_micros), deadline))) {
          decode_error = "entry source-counter read/timeout";
          break;
        }
        if (path_len == 0 || path_len > kTableWarmupMaxPathBytes ||
            (unique_id_len != 0 && unique_id_len != 16) ||
            range_count == 0 ||
            range_count > kTableWarmupMaxRangesPerEntry) {
          decode_error = "entry identity/range-count limit";
          break;
        }

        // Bound allocation overhead as well as wire payload. A maliciously
        // fragmented stream therefore cannot turn a small payload allowance
        // into an unbounded vector/string footprint.
        const size_t entry_fixed =
            sizeof(rocksdb::ExternalTableCacheEntry) + path_len +
            unique_id_len;
        if (entry_fixed > max_total_bytes - accounted_bytes) {
          decode_error = "aggregate allocation limit";
          break;
        }
        accounted_bytes += entry_fixed;
        const size_t range_overhead =
            static_cast<size_t>(range_count) *
            sizeof(rocksdb::ExternalTableCacheRange);
        if (range_overhead > max_total_bytes - accounted_bytes) {
          decode_error = "aggregate range allocation limit";
          break;
        }
        accounted_bytes += range_overhead;

        rocksdb::ExternalTableCacheEntry entry;
        entry.external_file.resize(path_len);
        entry.file_size = file_size;
        if (select_file && (flags & kTableCacheWarmupFlagCountersValid) != 0) {
          // Lookups per second per reader slot (every block lookup needs the reader): the Jeffreys
          // posterior mean (k + 0.5) / T of a Poisson rate, k = the lookups the source observed over
          // its window T (hits already exclude the lookup that opened a reader inside the window:
          // SelWindowedStats). Age 0 = no open reader at the source = 0. Setting a rate on every
          // entry puts the engine's install in rate mode (this process counts its own lookups under
          // select=file); without the flag the stream keeps the level policy. The residents are
          // rated over THIS node's window right before the install (SetResidentReaderRatesForWarmup).
          const double observed = static_cast<double>(src_stat.hits + src_stat.misses);
          entry.source_lookups_per_sec =
              src_stat.age_micros > 0
                  ? (observed + 0.5) / (static_cast<double>(src_stat.age_micros) * 1e-6)
                  : 0.0;
        }
        if (!CacheReadN(cfd, &entry.external_file[0], path_len, deadline)) {
          decode_error = "entry path read/timeout";
          break;
        }
        entry.unique_id.resize(unique_id_len);
        if (unique_id_len != 0 &&
            !CacheReadN(cfd, &entry.unique_id[0], unique_id_len, deadline)) {
          decode_error = "entry unique-id read/timeout";
          break;
        }
        entry.ranges.reserve(range_count);
        size_t entry_payload_bytes = 0;
        for (uint32_t i = 0; i < range_count; ++i) {
          uint64_t offset = 0;
          uint32_t range_len = 0;
          if (!CacheReadN(cfd, &offset, sizeof(offset), deadline) ||
              !CacheReadN(cfd, &range_len, sizeof(range_len), deadline)) {
            decode_error = "range header read/timeout";
            break;
          }
          if (range_len == 0 || offset > file_size ||
              static_cast<uint64_t>(range_len) > file_size - offset ||
              range_len > max_entry_bytes - entry_payload_bytes ||
              range_len > max_total_bytes - accounted_bytes ||
              range_len > max_total_bytes - payload_bytes_received) {
            decode_error = "invalid/oversize metadata range";
            break;
          }
          rocksdb::ExternalTableCacheRange range;
          range.offset = offset;
          range.data.resize(range_len);
          if (!CacheReadN(cfd, &range.data[0], range_len, deadline)) {
            decode_error = "range payload read/timeout";
            break;
          }
          entry_payload_bytes += range_len;
          payload_bytes_received += range_len;
          g_wu_tbl_rx_bytes.fetch_add(range_len, std::memory_order_relaxed);
          accounted_bytes += range_len;
          entry.ranges.push_back(std::move(range));
        }
        if (decode_error != nullptr) break;
        entries.push_back(std::move(entry));
        ++entries_received;
      }

      if (!saw_footer || decode_error != nullptr ||
          CacheTransferDeadlineExpired(deadline)) {
        fprintf(stderr,
                "[warmup:table] dst: discarded incomplete/invalid stream "
                "after received=%llu payload=%.1fMB (%s)\n",
                (unsigned long long)entries_received,
                payload_bytes_received / 1048576.0,
                decode_error != nullptr
                    ? decode_error
                    : (saw_footer ? "overall transfer deadline"
                                  : "missing footer"));
        break;
      }

      const auto _t0 = std::chrono::steady_clock::now();
      // [2026-10-05] select=file: rate this node's resident readers over its own window (the same
      // window the source rated the incoming ones over) and hand them to the install, which would
      // otherwise rank residents by their lifetime average. Entries with no window keep the
      // engine's lifetime estimate (they are left out of the list).
      SelWindowInfo resident_win;
      size_t resident_rated = 0;
      if (select_file && (flags & kTableCacheWarmupFlagCountersValid) != 0) {
        std::vector<rocksdb::SstAccessStats> own;
        if (rocksdb::GetSstAccessStats(db, nullptr, &own).ok()) {
          const uint64_t now_us = rocksdb::SstAccessStatsNowMicros(db);
          std::vector<rocksdb::SstReaderRate> rates;
          rates.reserve(own.size());
          const uint64_t reg_us = g_relink_register_db_us.load(std::memory_order_relaxed);
          for (const rocksdb::SstAccessStats& a : SelWindowedStats(
                   own, now_us, reg_us > 0 ? reg_us : std::numeric_limits<uint64_t>::max(),
                   &resident_win)) {
            if (now_us <= a.open_time_micros) continue;   // window 0: let the engine estimate
            const double window_s = static_cast<double>(now_us - a.open_time_micros) * 1e-6;
            rates.push_back({a.file_number,
                             (static_cast<double>(a.fg_data_block_hits + a.fg_data_block_misses) + 0.5) /
                                 window_s});
          }
          resident_rated = rates.size();
          rocksdb::SetResidentReaderRatesForWarmup(db, std::move(rates));
        }
      }
      rocksdb::TableCacheWarmupTransferStats stats;
      rocksdb::Status s = RootDB(db)->InstallExternalTableCacheEntries(
          db->DefaultColumnFamily(), std::move(entries), max_entry_bytes,
          &stats);
      g_wu_tbl_installed.fetch_add(stats.installed, std::memory_order_relaxed);
      const double secs = std::chrono::duration<double>(
                              std::chrono::steady_clock::now() - _t0)
                              .count();
      fprintf(stderr,
              "[warmup:table] dst: received=%llu payload=%.1fMB "
              "selected=%llu installed=%llu duplicate=%llu "
              "evicted_existing=%llu rejected(not_current=%llu "
              "lower_level=%llu) failed=%llu source_total_limit=%llu "
              "in %.2fs (%s)\n",
              (unsigned long long)entries_received,
              payload_bytes_received / 1048576.0,
              (unsigned long long)stats.selected,
              (unsigned long long)stats.installed,
              (unsigned long long)stats.duplicate,
              (unsigned long long)stats.evicted_existing,
              (unsigned long long)stats.skipped_not_current,
              (unsigned long long)stats.skipped_lower_level,
              (unsigned long long)stats.failed,
              (unsigned long long)source_skipped_total_limit, secs,
              s.ToString().c_str());
      if (select_file) {
        // [sst access stats 2026-10-04] the rate-mode decision (a separate line keeps the one above
        // byte-identical under select=off).
        fprintf(stderr,
                "[warmup:table:select] dst: rate_mode=%llu counters_valid=%d "
                "resident_mean_lookups_per_s=%.3f installed=%llu evicted_existing=%llu "
                "lower_rank=%llu resident_rated=%zu resident_rates_provided=%llu "
                "resident_window_s=%.1f resident_window_from=%s\n",
                (unsigned long long)stats.rate_mode,
                (flags & kTableCacheWarmupFlagCountersValid) != 0 ? 1 : 0,
                stats.resident_mean_lookups_per_sec, (unsigned long long)stats.installed,
                (unsigned long long)stats.evicted_existing,
                (unsigned long long)stats.skipped_lower_level, resident_rated,
                (unsigned long long)stats.resident_rates_provided, resident_win.window_s,
                resident_win.from);
      }
      break;
    } else if (op == OP_MIG_PREPARE) {
      MigGroup g;
      if (!ReadGroup(cfd, &g)) break;
      const uint64_t p0 = PhaseNowUs();
      uint8_t st = 1;
      if (g_ft_mode && g.is_range) {   // [ft] the pin must outlive the Migration Module's connection: keyed by the range, ended by SETOWN(1) / UNDO
        // [ft 2026-11-05] Stale files of an earlier ownership era may still sit inside the range at L1+ (a compaction that was in
        // flight when this shard dropped the range kept the keys it had already passed; full cell 1105_fts_4 migration 5:
        // "L2 has overlapping ranges" at the register). The range is not owned here, so drop them before the files arrive.
        if (FtPurgeRangeRemnants(db, g.lo, g.hi, 120.0)) {   // [ft 2026-11-05] L1+ / L0 / memtable remnants of an earlier ownership era (v3: one loop)
          { std::lock_guard<std::mutex> lk(g_ft_imports_mu);
            if (!g_ft_restored_imports.count({g.lo, g.hi})) g_ft_restored_imports[{g.lo, g.hi}] = g_ownership.BeginImport(g); }
          FtDstAutoCompaction(db, false, "prepare");   // [ft 2026-11-06] no trivial move of the memtable copy's L0 files before the register
          st = 0;
        } else {
          st = 1;   // remnants held by running compactions past the limit: the Migration Module aborts and retries later
        }
      } else {
        st = incoming.Begin(g) ? 0 : 1;
      }
      if (st == 0 && g_import_dirty_guard) ImpDirtyReset();   // [double-read copies] fresh sets per import
      PhaseAdd("ctrl", "dst", "P0_prepare_import", 0, p0, 0, st == 0 ? 1 : 0);
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_FENCE) {   // [ft] live cutover: park / release the group's PUTs
      uint8_t on; MigGroup g;
      if (!ReadN(cfd, &on, 1) || !ReadGroup(cfd, &g)) break;
      uint8_t st = g_ft_mode ? 0 : 1;
      if (st == 0) {
        {
          std::lock_guard<std::mutex> lk(g_ft_fence_mu);
          g_ft_fence_lo.store(g.lo); g_ft_fence_hi.store(g.hi); g_ft_fenced.store(on != 0, std::memory_order_release);
          if (!on) g_ft_fence_cv.notify_all();
        }
        if (on) { std::unique_lock<std::shared_mutex> barrier(g_ft_put_rw); }   // [ft] every PUT admitted before the fence has written
      }
      fprintf(stderr, "[ft] fence %s [%llu,%llu) epoch_ms=%lld\n", on ? "ON" : "OFF", (unsigned long long)g.lo,
              (unsigned long long)g.hi, FtEpochMs());
      // [ft 2026-11-05] FENCE off = the migration is over at this source (committed: after SETOWN(0); aborted: the MM sends it
      // in both modes). Release the export's deferred deletion pin now; while it is held no obsolete file -- and no archived
      // WAL segment -- is purged, so the catch-up slices and a memtable-copy rebuild can always read back to seal_seq
      // (the pin's watchdog MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS is the backstop; the default 30 s let the archive be
      // trimmed under a 20-min catch-up in live cell 1105_ftl_1).
      if (!on && st == 0) RelinkDeferredRelease(db, "fence-off");
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_WAL_SLICE || op == OP_MIG_WAL_REBUILD) {   // [ft] source: ship WAL versions of the group
      MigGroup g; uint64_t seq_lo, seq_hi, gsn = 0; uint16_t dhl, dport;
      if (!ReadGroup(cfd, &g) || !ReadN(cfd, &seq_lo, 8) || !ReadN(cfd, &seq_hi, 8)) break;
      if (op == OP_MIG_WAL_REBUILD && !ReadN(cfd, &gsn, 8)) break;
      if (!ReadN(cfd, &dhl, 2)) break;
      std::string dhost(dhl, '\0');
      if (dhl && !ReadN(cfd, &dhost[0], dhl)) break;
      if (!ReadN(cfd, &dport, 2)) break;
      uint64_t keys = 0, bytes = 0, last_seq = 0; uint8_t st = 1;
      if (g_ft_mode)
        st = FtWalShip(db, g, seq_lo, seq_hi, op == OP_MIG_WAL_REBUILD, gsn, dhost, (int)dport, &keys, &bytes, &last_seq) ? 0 : 1;
      char rep[25];
      memcpy(rep, &st, 1); memcpy(rep + 1, &keys, 8); memcpy(rep + 9, &bytes, 8); memcpy(rep + 17, &last_seq, 8);
      if (!WriteN(cfd, rep, sizeof rep)) break;
    } else if (op == OP_MIG_UNDO) {   // [ft] destination: roll an uncommitted migration back
      MigGroup g; uint32_t n;
      if (!ReadGroup(cfd, &g) || !ReadN(cfd, &n, 4)) break;
      FtDstAutoCompaction(db, true, "undo");   // [ft 2026-11-06]
      std::vector<std::string> paths(n); bool rok = true;
      for (uint32_t i = 0; i < n && rok; i++) {
        uint16_t pl;
        if (!ReadN(cfd, &pl, 2)) { rok = false; break; }
        paths[i].resize(pl);
        if (pl && !ReadN(cfd, &paths[i][0], pl)) rok = false;
      }
      if (!rok) break;
      uint32_t dropped = 0, released = 0; uint8_t st = g_ft_mode ? 0 : 1;
      if (st == 0) {
        const auto t0 = std::chrono::steady_clock::now();
        std::vector<rocksdb::LiveFileMetaData> live;
        db->GetLiveFilesMetaData(&live);
        std::unordered_set<std::string> want(paths.begin(), paths.end());
        std::vector<std::pair<int, uint64_t>> lf;
        for (const auto& m : live) {
          const std::string p = m.external_path.empty() ? m.directory + "/" + m.relative_filename : m.external_path;
          if (want.count(p)) lf.push_back({m.level, m.file_number});
        }
        if (!lf.empty()) {   // (1) MANIFEST first: never release a reference the MANIFEST still names
          rocksdb::UnregisterInPlaceStats us;
          rocksdb::Status s = RootDB(db)->UnregisterFilesInPlace(db->DefaultColumnFamily(), lf, &us);
          dropped = (uint32_t)us.dropped;
          if (!s.ok()) { st = 1; fprintf(stderr, "[ft] undo: UnregisterFilesInPlace failed: %s\n", s.ToString().c_str()); }
        }
        if (st == 0) {   // (2) Storage-CP: release what this shard prepared but never published (unknown paths are ignored)
          rocksdb::Status rs = rocksdb::StorageCpReleaseReferences(db->GetEnv(), paths);
          if (rs.ok()) released = n; else fprintf(stderr, "[ft] undo: release: %s\n", rs.ToString().c_str());
        }
        {   // (3) the restart re-pin of this range, if any
          std::lock_guard<std::mutex> lk(g_ft_imports_mu);
          auto it = g_ft_restored_imports.find({g.lo, g.hi});
          if (it != g_ft_restored_imports.end()) { g_ownership.EndImport(it->second); g_ft_restored_imports.erase(it); }
        }
        if (st == 0 && g.is_range) FtDropRange(db, g.lo, g.hi, 60.0);   // (4) [ft 2026-11-05] nothing of the range may stay in this LSM (see FtDropRange)
        fprintf(stderr, "[ft] undo [%llu,%llu): listed=%u in_manifest=%zu dropped=%u released=%u ms=%.1f epoch_ms=%lld\n",
                (unsigned long long)g.lo, (unsigned long long)g.hi, n, lf.size(), dropped, released,
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count(), FtEpochMs());
      }
      char rep[9];
      memcpy(rep, &st, 1); memcpy(rep + 1, &dropped, 4); memcpy(rep + 5, &released, 4);
      if (!WriteN(cfd, rep, sizeof rep)) break;
    } else if (op == OP_MIG_MEMTABLE_PENDING) {   // [ft] destination: the group's memtable copy -- 0 flushed, 1 pending, 2 lost
      MigGroup g; uint64_t gsn;
      if (!ReadGroup(cfd, &g) || !ReadN(cfd, &gsn, 8)) break;
      uint8_t rep[2] = {static_cast<uint8_t>(g_ft_mode ? 0 : 1), 0};
      if (g_ft_mode) rep[1] = FtMemCopyState(g.lo, g.hi, gsn);
      if (!WriteN(cfd, rep, 2)) break;
    } else if (op == OP_FT_OWNER) {   // [ft] audit: does this shard own the key now
      uint64_t key;
      if (!ReadN(cfd, &key, 8)) break;
      uint8_t rep[2] = {0, static_cast<uint8_t>(Owned(key) ? 1 : 0)};
      if (!WriteN(cfd, rep, 2)) break;
    } else if (op == OP_FT_LIST) {   // [ft] the live files overlapping the group
      MigGroup g;
      if (!ReadGroup(cfd, &g)) break;
      std::vector<std::string> paths;
      FtListFiles(db, g, &paths);
      uint8_t st = 0; uint32_t n = (uint32_t)paths.size();
      if (!WriteN(cfd, &st, 1) || !WriteN(cfd, &n, 4)) break;
      bool wok = true;
      for (const auto& p : paths) {
        uint16_t pl = (uint16_t)p.size();
        if (!WriteN(cfd, &pl, 2) || (pl && !WriteN(cfd, p.data(), pl))) { wok = false; break; }
      }
      if (!wok) break;
    } else if (op == OP_MIG_SETOWN) {
      // ownership view: add=1 gain / add=0 drop g. updates Owned() (read-time + compaction filter).
      uint8_t add; MigGroup g;
      if (!ReadN(cfd, &add, 1) || !ReadGroup(cfd, &g)) break;
      uint64_t _p = PhaseNowUs();
      OwnDelta(g, add != 0);
      if (add && g_ft_mode && g.is_range) {   // [ft] owned now: the import pin of this range has done its job
        { std::lock_guard<std::mutex> lk(g_ft_imports_mu);
          auto it = g_ft_restored_imports.find({g.lo, g.hi});
          if (it != g_ft_restored_imports.end()) { g_ownership.EndImport(it->second); g_ft_restored_imports.erase(it); } }
        FtDstAutoCompaction(db, true, "owned");   // [ft 2026-11-06] safety
      }
      if (add && g_live_dst_lift) StallRestore();   // [live dst lift] the landing is over (flip): stock stall triggers back
      if (!add && g_live_lift_barrier) StallRestore();   // [live lift-barrier] the cutover barrier + flip are over on this source
      uint8_t st = 0;
      // [BucketLSM/relink — G5] When this shard is bucketed (l0_bucket_count>1), do NOT DeleteRange:
      // a range tombstone in a bucketed memtable hard-fails BucketFlush (builder.cc range-del guard) and
      // wedges the DB; and relink (§12) SHARES src L0 + relies on the OwnershipFilter to reclaim dropped
      // keys at compaction. The read-time Owned()/compaction filter already hides un-owned keys, so the
      // physical DeleteRange is unnecessary here. Baselines (bucket_count<=1) keep the prompt reclaim.
#ifdef MIGAGENT_LIB
      if (g_migagent_lib) {
        // [migagent §4.5/§6] never a DeleteRange in the host's data CF (a range tombstone would fail a
        // bucketed flush and would also hit rows of other index ids); the host's compaction filter asks
        // migagent_key_decision instead. Tell the host which range changed hands (prefix-8 bounds).
        MigagentOnOwnership(g, add != 0);
      } else
#endif
      if (!add && g.is_range && g_l0_bucket_count <= 1) {  // src drops a key-range → prompt reclaim (HASH: filter handles)
        rocksdb::WriteOptions dwo; dwo.disableWAL = true;
        st = db->DeleteRange(dwo, db->DefaultColumnFamily(), EncKey(g.lo), EncKey(g.hi)).ok() ? 0 : 1;
      }
      // [copy src reclaim 2026-11-02] see g_copy_src_reclaim: bucketed source, the group was exported from here by a COPY ->
      // drop the whole files inside [lo, hi) now (files straddling an edge stay; their un-owned keys remain filter-hidden).
      if (g_copy_src_reclaim && !add && g.is_range && g_l0_bucket_count > 1 && CopyGroupTake(g.lo, g.hi)) {
        uint64_t _r0 = PhaseNowUs();
        std::string klo = EncKey(g.lo), khi = EncKey(g.hi);
        rocksdb::Slice slo(klo), shi(khi);
        rocksdb::Status rs = rocksdb::DeleteFilesInRange(db, db->DefaultColumnFamily(), &slo, &shi, /*include_end=*/false);
        uint64_t nf = 0; db->GetIntProperty(rocksdb::DB::Properties::kNumFilesAtLevelPrefix + std::string("0"), &nf);
        uint64_t pcb = 0; db->GetIntProperty(rocksdb::DB::Properties::kEstimatePendingCompactionBytes, &pcb);
        fprintf(stderr, "[copy-reclaim] src drop of [%llu,%llu): DeleteFilesInRange %s in %.1f ms; L0 files now %llu, pending compaction now %.1f GiB\n",
                (unsigned long long)g.lo, (unsigned long long)g.hi, rs.ok() ? "ok" : rs.ToString().c_str(),
                (PhaseNowUs() - _r0) / 1000.0, (unsigned long long)nf, pcb / 1073741824.0);
        PhaseAdd("ctrl", "src", "P5_copy_reclaim", 0, _r0, 0, rs.ok() ? 1 : 0);
        if (!rs.ok()) st = 1;
      }
      // [migphase] P5 Commit, ownership half. add=1 => dst gains (items=1); add=0 => src drops
      // (items=0), which for baselines also pays the DeleteRange range-tombstone write.
      if (!add) RelinkDeferredSrcDrop(db, "setown");   // [relink catch-up 2026-10-30] the parked in-place src drop, if any
      PhaseAdd("ctrl", add ? "dst" : "src", "P5_setown", 0, _p, 0, add ? 1 : 0);
      if (!WriteN(cfd, &st, 1)) break;
      // [release defer 2026-10-12] add=0 on a src = the coordinator's post-resume src drop (~5 s after the
      // flip, ph_setown_src_drop): consume the deferred relink export's release token HERE, AFTER the reply
      // byte, so the SETOWN RTT the coordinator times is unchanged (a failed reply breaks above and the token's
      // watchdog covers it). A no-op -- no line, no row -- unless a token is pending: baselines, dst SETOWN(1)
      // and gate-off runs never arm one. Reply semantics / DeleteRange above untouched.
      if (!add && g.is_range) FtScheduleReclaim(db, g.lo, g.hi, "setown");   // [ft reclaim 2026-11-06] FT_MODE only; BEFORE the deferred release, which can block for minutes on files a compaction holds (1106_fts_1 s0: the hook never ran)
      if (!add) RelinkDeferredRelease(db, "setown");

    // ---- migration DATA (from src server) ----
    } else if (op == OP_MIG_RECV_KV) {
      LiveLandingLift(db);   // [live dst lift]
      // dst: receive KV stream, apply as normal Put (re-PUT). copyfirst → correct.
      uint64_t lo, hi;
      if (!ReadN(cfd, &lo, 8) || !ReadN(cfd, &hi, 8)) break;
      bool ok = true;
      while (ok) {
        uint32_t plen;
        uint64_t _p = PhaseNowUs();
        if (!ReadN(cfd, &plen, 4)) { ok = false; break; }
        if (plen == 0) break;                       // end-of-stream
        payload.resize(plen);
        if (!ReadN(cfd, &payload[0], plen)) { ok = false; break; }
        g_mig_recv_bytes.fetch_add(plen, std::memory_order_relaxed);
        // [migphase] P2 Transfer, dst half. This blocks on the socket, so it also absorbs any src
        // stall: P2_recv >> P2_write at src means the reader, not the network, set the pace.
        PhaseAdd("iter", "dst", "P2_recv", recv_seq, _p, plen, 0);
        _p = PhaseNowUs();
        uint64_t nk = 0;
        std::string perr;   // [copy rdma fix F2 2026-09-24] shared Status-checked decode+Put (MigApplyKvBatch)
        if (!MigApplyKvBatch(db, wo, payload.data(), plen, &nk, &perr)) {
          fprintf(stderr, "[iter] dst: batch %llu rejected: %s\n", (unsigned long long)recv_seq, perr.c_str());
          ok = false;
        }
        // [migphase] P3a Install, data half — the re-PUT. This is iter's structural cost: the moved
        // data re-enters the dst LSM at the TOP and must be re-compacted all the way down.
        PhaseAdd("iter", "dst", "P3a_put", recv_seq, _p, plen, nk);
        recv_seq++;
      }
      if (g_import_dirty_guard)   // [double-read copies] one line per stream: how many copied versions lost to newer client writes
        fprintf(stderr, "[iter] dst: import dirty guard: %llu copied key(s) skipped (already written here since the import began), "
                        "%llu dirty key(s) recorded so far\n", (unsigned long long)g_imp_dirty_skipped.load(),
                (unsigned long long)g_imp_dirty_recorded.load());
      uint8_t st = ok ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
      // [copy rdma fix F2 2026-09-24, integrator] a rejected batch ends THIS conn: the src's
      // [plen][payload] stream is still in flight and must never be parsed as opcode bytes (a
      // payload byte equal to OP_PUT / OP_PAUSE / OP_MIG_SETOWN would execute here). Before the
      // Put-Status fix ok=false meant a dead socket, so this line changes nothing on the old paths.
      if (!ok) break;
    } else if (op == OP_MIG_RECV_SST) {
      // dst: receive one external SST → temp file (accumulate per-connection).
      uint64_t flen;
      if (!ReadN(cfd, &flen, 8)) break;
      std::string path = g_db_path + "/migtmp_" +
          std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
      std::string buf; buf.resize(flen);
      uint64_t _p = PhaseNowUs();
      bool ok = !(flen && !ReadN(cfd, &buf[0], flen));
      PhaseAdd("sst", "dst", "P2_recv", recv_seq, _p, flen, 1);  // [migphase] P2 Transfer, dst half
      _p = PhaseNowUs();
      if (ok)  // write to the DB's env (HDFS or local) so IngestExternalFile can find it
        ok = WriteBigStringToFile(db->GetEnv(), rocksdb::Slice(buf), path).ok();
      // [migphase] P3a Install, data half: the received SST is written to HDFS *once more* as a temp
      // file — a full extra copy of the payload before ingest even starts.
      PhaseAdd("sst", "dst", "P3a_write", recv_seq, _p, flen, 1);
      if (ok) { recv_ssts.push_back(path); recv_sst_bytes += flen; }
      recv_seq++;
      uint8_t st = ok ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_RECV_SST_DIRECT) {
      LiveLandingLift(db);   // [live dst lift]
      // [write-once shipping] dst: receive one external SST chunk, write it ONCE into the DB dir,
      // and RegisterExternalFilesInPlace it (bounds+size from the header => no re-open). This is
      // the entire install — no temp file, no ingest copy; the seqno is the MANIFEST GSN.
      uint64_t flen, gsn; int32_t level; uint16_t sl, ll;
      if (!ReadN(cfd, &flen, 8) || !ReadN(cfd, &level, 4) || !ReadN(cfd, &gsn, 8) ||
          !ReadN(cfd, &sl, 2)) break;
      std::string smallest(sl, '\0');
      if ((sl && !ReadN(cfd, &smallest[0], sl)) || !ReadN(cfd, &ll, 2)) break;
      std::string largest(ll, '\0');
      if (ll && !ReadN(cfd, &largest[0], ll)) break;
      std::string buf; buf.resize(flen);
      uint64_t _p = PhaseNowUs();
      bool ok = !(flen && !ReadN(cfd, &buf[0], flen));
      g_mig_recv_bytes.fetch_add(flen, std::memory_order_relaxed);
      PhaseAdd("sst_direct", "dst", "P2_recv", recv_seq, _p, flen, 1);
      std::string path = g_db_path + "/migdirect_" +
          std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
      _p = PhaseNowUs();
      if (ok)  // ★ THE one storage write of this mechanism
        ok = WriteBigStringToFile(db->GetEnv(), rocksdb::Slice(buf), path).ok();
      PhaseAdd("sst_direct", "dst", "P3a_write_once", recv_seq, _p, flen, 1);
      _p = PhaseNowUs();
      if (ok) {
        rocksdb::ExternalFileForRegister fr;
        fr.external_file = path;
        fr.level = (int)level;
        fr.global_seqno = (rocksdb::SequenceNumber)gsn;
        fr.smallest_user = std::move(smallest);
        fr.largest_user = std::move(largest);
        fr.file_size = flen;
        std::vector<rocksdb::ExternalFileForRegister> frs; frs.push_back(std::move(fr));
        rocksdb::Status rs = RootDB(db)->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), frs);
        if (!rs.ok()) {
          fprintf(stderr, "[sst_direct] register(%s, L%d, gsn=%llu) failed: %s\n", path.c_str(),
                  (int)level, (unsigned long long)gsn, rs.ToString().c_str());
          ok = false;
        } else {
          g_mig_ingest_files.fetch_add(1, std::memory_order_relaxed);
        }
      }
      PhaseAdd("sst_direct", "dst", "P3b_register", recv_seq, _p, flen, 1);
      recv_seq++;
      uint8_t st = ok ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_RECV_SST_DEFER) {
      LiveLandingLift(db);   // [live dst lift] (as 16)
      // [sst_copy whole 2026-11-04] OP 16's request and its one storage write, WITHOUT the register: the file is queued
      // in g_sst_defer and becomes visible only when OP 34 registers the whole set (see wire.h).
      uint64_t flen, gsn; int32_t level; uint16_t sl, ll;
      if (!ReadN(cfd, &flen, 8) || !ReadN(cfd, &level, 4) || !ReadN(cfd, &gsn, 8) || !ReadN(cfd, &sl, 2)) break;
      std::string smallest(sl, '\0');
      if ((sl && !ReadN(cfd, &smallest[0], sl)) || !ReadN(cfd, &ll, 2)) break;
      std::string largest(ll, '\0');
      if (ll && !ReadN(cfd, &largest[0], ll)) break;
      std::string buf; buf.resize(flen);
      uint64_t _p = PhaseNowUs();
      bool ok = !(flen && !ReadN(cfd, &buf[0], flen));
      g_mig_recv_bytes.fetch_add(flen, std::memory_order_relaxed);
      PhaseAdd("sst_direct", "dst", "P2_recv", recv_seq, _p, flen, 1);
      std::string path = g_db_path + "/migdirect_" +
          std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
      _p = PhaseNowUs();
      if (ok)  // ★ THE one storage write of this mechanism (as 16)
        ok = WriteBigStringToFile(db->GetEnv(), rocksdb::Slice(buf), path).ok();
      PhaseAdd("sst_direct", "dst", "P3a_write_once", recv_seq, _p, flen, 1);
      std::string().swap(buf);
      if (ok) {
        rocksdb::ExternalFileForRegister fr;
        fr.external_file = path;
        fr.level = (int)level;
        fr.global_seqno = (rocksdb::SequenceNumber)gsn;
        fr.smallest_user = std::move(smallest);
        fr.largest_user = std::move(largest);
        fr.file_size = flen;
        std::lock_guard<std::mutex> lk(g_sst_defer_mu);
        g_sst_defer.push_back(std::move(fr));
      } else {
        fprintf(stderr, "[sst_direct] register(%s, L%d, gsn=%llu) failed: write-once (deferred) failed\n", path.c_str(),
                (int)level, (unsigned long long)gsn);
      }
      recv_seq++;
      uint8_t st = ok ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_SST_REGISTER_DEFERRED) {
      LiveLandingLift(db);   // [live dst lift] (the moment the copied data lands)
      // [sst_copy whole 2026-11-04] register every OP 33 file in ONE RegisterExternalFilesInPlace (one VersionEdit, one
      // MANIFEST write; the engine allocates file numbers in list order), GSN ascending = oldest first, as the per-file
      // OP 16 order registered them. All or nothing: on a count mismatch or a failure no file is registered and every
      // queued file is deleted.
      uint64_t want = 0;
      if (!ReadN(cfd, &want, 8)) break;
      std::vector<rocksdb::ExternalFileForRegister> frs;
      { std::lock_guard<std::mutex> lk(g_sst_defer_mu); frs.swap(g_sst_defer); }
      std::sort(frs.begin(), frs.end(), [](const rocksdb::ExternalFileForRegister& a,
                                           const rocksdb::ExternalFileForRegister& b) {
        return a.global_seqno < b.global_seqno; });
      uint64_t rbytes = 0;
      for (const auto& f : frs) rbytes += f.file_size;
      const uint64_t _p = PhaseNowUs();
      bool ok = (uint64_t)frs.size() == want;
      if (!ok)
        fprintf(stderr, "[sst_direct] register(batch) failed: %zu deferred file(s) queued, the src shipped %llu\n",
                frs.size(), (unsigned long long)want);
      for (size_t i = 1; ok && i < frs.size(); ++i)
        if (frs[i].global_seqno == frs[i - 1].global_seqno) {
          fprintf(stderr, "[sst_direct] register(batch) failed: two deferred files share gsn=%llu\n",
                  (unsigned long long)frs[i].global_seqno);
          ok = false;
        }
      if (ok) {
        rocksdb::Status rs = RootDB(db)->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), frs);
        if (!rs.ok()) {
          fprintf(stderr, "[sst_direct] register(batch of %zu deferred file(s)) failed: %s\n", frs.size(),
                  rs.ToString().c_str());
          ok = false;
        } else {
          g_mig_ingest_files.fetch_add(frs.size(), std::memory_order_relaxed);
        }
      }
      if (!ok)
        for (const auto& f : frs) db->GetEnv()->DeleteFile(f.external_file).PermitUncheckedError();
      PhaseAdd("sst_direct", "dst", "P3b_register", 0, _p, rbytes, frs.size());
      fprintf(stderr, "[sst_defer] dst: %s %zu deferred file(s) (%.1f MB) in one register call, %.1f ms\n",
              ok ? "registered" : "DROPPED", frs.size(), rbytes / 1048576.0, (PhaseNowUs() - _p) / 1e3);
      uint8_t st = ok ? 0 : 1;
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_MIG_RECV_SST_PIPE) {
      LiveLandingLift(db);   // [live dst lift]
      // [sst_copy pipeline 2026-10-16] OP 16's request, pipelined (see SstPipeDst / wire.h): receive the file and
      // queue it; the pipe's writers write it once and its registrar registers it in arrival order + answers st.
      uint64_t flen, gsn; int32_t level; uint16_t sl, ll;
      if (!ReadN(cfd, &flen, 8) || !ReadN(cfd, &level, 4) || !ReadN(cfd, &gsn, 8) || !ReadN(cfd, &sl, 2)) break;
      std::string smallest(sl, '\0');
      if ((sl && !ReadN(cfd, &smallest[0], sl)) || !ReadN(cfd, &ll, 2)) break;
      std::string largest(ll, '\0');
      if (ll && !ReadN(cfd, &largest[0], ll)) break;
      if (!sst_pipe) {
        sst_pipe.reset(new SstPipeDst(db, cfd, g_mig_copy_pipe_writers, (uint64_t)g_mig_copy_pipe_buf_mb << 20));
        fprintf(stderr, "[sst_pipe] dst: session open writers=%d buf_mb=%d\n", g_mig_copy_pipe_writers, g_mig_copy_pipe_buf_mb);
      }
      const uint64_t _w = PhaseNowUs();
      if (!sst_pipe->Reserve(flen)) break;   // the pipe failed: its registrar already shut the conn down
      PhaseAdd("sst_direct", "dst", "P2_buf_wait", recv_seq, _w, flen, 1);
      std::unique_ptr<SstPipeDst::Item> it(new SstPipeDst::Item());
      it->buf.resize(flen);
      const uint64_t _p = PhaseNowUs();
      if (flen && !ReadN(cfd, &it->buf[0], flen)) { sst_pipe->Unreserve(flen); break; }   // truncated: never queued
      g_mig_recv_bytes.fetch_add(flen, std::memory_order_relaxed);
      PhaseAdd("sst_direct", "dst", "P2_recv", recv_seq, _p, flen, 1);
      it->seq = recv_seq++; it->flen = flen; it->level = (int)level; it->gsn = gsn;
      it->smallest = std::move(smallest); it->largest = std::move(largest);
      it->path = g_db_path + "/migdirect_" + std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
      sst_pipe->Push(std::move(it));
    } else if (op == OP_MIG_COPY_RDMA_OPEN) {
      // [copy rdma 2026-09-24] dst: grant this conn the pinned landing ring + a QP (moved to RTS
      // BEFORE the reply) for the src's one-sided WRITEs (wire.h). Not gated (OP_MIG_*). Every
      // non-zero status is answered and then the conn is dropped: the src ABORTs (no tcp fallback).
      // [fix F3] request read / reply write are bounded (MIG_COPY_RDMA_IO_TIMEOUT_S); [fix F4] a
      // reply that fails on a granted session marks it failed (its 'session closed' line says ok=0).
      char req[kCopyRdmaOpenReqBytes];
      std::string io_why;
      if (!CopyRdmaReadN(cfd, req, sizeof(req), "OP 25 request read", &io_why)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s\n", io_why.c_str());
        break;
      }
      uint16_t version = 0, flags = 0;
      char src_ep_raw[kCopyRdmaEndpointBytes];
      memcpy(&version, req, 2); memcpy(&flags, req + 2, 2); memcpy(src_ep_raw, req + 4, sizeof(src_ep_raw));
      const bool hdr_ok = version == kCopyRdmaWireVersion &&
                          (flags & ~(kCopyRdmaFlagSst | kCopyRdmaFlagKv | kCopyRdmaFlagVerify)) == 0 &&
                          (flags & (kCopyRdmaFlagSst | kCopyRdmaFlagKv)) != 0;
      uint8_t status = hdr_ok ? COPY_RDMA_OK : COPY_RDMA_BAD_HEADER;
      char rep[kCopyRdmaOpenReplyBytes];
      memset(rep, 0, sizeof(rep));
      std::string err;
#ifdef HAVE_IBVERBS
      const uint64_t _p = PhaseNowUs();
      std::unique_ptr<CopyRdmaDstSession> holder;
      if (status == COPY_RDMA_OK) {
        bool expect = false;
        if (!MigCopyTransportRdma() || g_copy_ring.base == nullptr) {
          status = COPY_RDMA_NO_RING;
        } else if (copy_rdma || !g_copy_ring.busy.compare_exchange_strong(expect, true)) {
          status = COPY_RDMA_BUSY;   // one session per process (and per conn) at a time
        } else {
          holder.reset(new CopyRdmaDstSession());   // dtor: QP Close, then busy = false
          holder->verify = (flags & kCopyRdmaFlagVerify) != 0;
          holder->flags = flags;
          rdma::RdmaEndpoint src_ep{};
          memcpy(&src_ep, src_ep_raw, sizeof(src_ep));
          holder->peer = NewRdmaPeer();
          // RTS BEFORE the grant: the src's first WRITE must not find a QP still in INIT.
          if (RdmaEndpointIsNull(src_ep) || !holder->peer->Open(LocalIpOfSocket(cfd), &err) ||
              !holder->peer->CreateQp(kRdmaPushWindow, &err, /*remote_write=*/true) ||
              !holder->peer->Connect(src_ep, &err)) {
            status = COPY_RDMA_RDMA_SETUP;
            holder->ok = false;
            holder.reset();
          } else {
            const rdma::RdmaEndpoint local = holder->peer->Local();
            const uint32_t rk = g_copy_ring.rkey;
            const uint64_t sst_base = reinterpret_cast<uint64_t>(g_copy_ring.sst_base);
            const uint64_t kv_base = reinterpret_cast<uint64_t>(g_copy_ring.kv_base);
            size_t o = 1;
            memcpy(rep + o, &local, sizeof(local)); o += sizeof(local);
            memcpy(rep + o, &rk, 4); o += 4;
            memcpy(rep + o, &g_copy_ring.sst_slots, 2); o += 2;
            memcpy(rep + o, &g_copy_ring.sst_slot_bytes, 4); o += 4;
            memcpy(rep + o, &sst_base, 8); o += 8;
            memcpy(rep + o, &g_copy_ring.kv_slots, 2); o += 2;
            memcpy(rep + o, &g_copy_ring.kv_slot_bytes, 4); o += 4;
            memcpy(rep + o, &kv_base, 8); o += 8;
          }
        }
      }
#else
      if (status == COPY_RDMA_OK) status = COPY_RDMA_NO_RING;   // rdma_built=0 says why
#endif
      rep[0] = static_cast<char>(status);
      if (!CopyRdmaWriteN(cfd, rep, sizeof(rep), "OP 25 reply write", &io_why)) {
#ifdef HAVE_IBVERBS
        if (holder) holder->ok = false;   // granted but never told: the dtor's line says ok=0
#endif
        fprintf(stderr, "[copy-rdma] dst: ABORT %s (status=%u %s)\n", io_why.c_str(),
                static_cast<unsigned>(status), CopyRdmaStatusName(status));
        break;
      }
      if (status != COPY_RDMA_OK) {
        fprintf(stderr, "[copy-rdma] dst: declined status=%u (%s) version=%u flags=%u copy_transport=%s "
                        "rdma_built=%d%s\n",
                static_cast<unsigned>(status), CopyRdmaStatusName(status), static_cast<unsigned>(version),
                static_cast<unsigned>(flags), MigCopyTransportName(), MigRdmaBuilt(),
                err.empty() ? "" : (" err=" + err).c_str());
        break;   // the src aborts its export and closes the conn
      }
#ifdef HAVE_IBVERBS
      PhaseAdd("copy", "dst", "P0_copy_rdma_open", 0, _p, g_copy_ring.len,
               static_cast<uint64_t>(g_copy_ring.sst_slots) + g_copy_ring.kv_slots);
      fprintf(stderr, "[copy-rdma] dst: session open flags=%u (sst=%d kv=%d verify=%d) ring sst=%ux%uMB "
                      "kv=%ux%uKB src=%s\n",
              static_cast<unsigned>(flags), (flags & kCopyRdmaFlagSst) ? 1 : 0,
              (flags & kCopyRdmaFlagKv) ? 1 : 0, (flags & kCopyRdmaFlagVerify) ? 1 : 0,
              static_cast<unsigned>(g_copy_ring.sst_slots), g_copy_ring.sst_slot_bytes >> 20,
              static_cast<unsigned>(g_copy_ring.kv_slots), g_copy_ring.kv_slot_bytes >> 10,
              PeerIpOfSocket(cfd).c_str());
      copy_rdma = std::move(holder);
#endif
#ifdef HAVE_IBVERBS
    } else if (op == OP_MIG_RECV_SST_RDMA) {
      // [copy rdma 2026-09-24] dst: the RDMA form of OP 16. The pieces land in SST ring slots by the
      // src's WRITEs; per piece: frame -> (crc) -> Append(slot) to the HDFS file -> 1 B credit; Close
      // after the last; then OP 16's register block and the per-file [st]. Under rdma dst P2_recv =
      // time blocked on the frame (not wire time) and P3a_write_once = the sum of the Appends + Close
      // per file (overlaps the wire). Any failure: Close + DeleteFile (never delete an open HDFS
      // file, the 2026-08-13 lesson), a best-effort pst=1 + st=1, the session marked failed, break
      // (the conn closes; the src ABORTs on that credit / [st] / the closed socket).
      // [fix F3] every read/write is bounded. [fix F4] a register failure deletes the (closed) file,
      // installs nothing, answers st=1 and fails the session; files/pieces/bytes count only after
      // registration; every header/frame/credit exit marks the session failed. OP 26 requires the
      // session's Sst flag.
      if (!copy_rdma) { fprintf(stderr, "[copy-rdma] dst: ABORT OP 26 without an OP 25 session on this conn\n"); break; }
      if (!(copy_rdma->flags & kCopyRdmaFlagSst)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT OP 26 on a session opened without the SST flag (flags=%u)\n",
                static_cast<unsigned>(copy_rdma->flags));
        copy_rdma->ok = false;
        break;
      }
      std::string io_why;
      const char* hr = "OP 26 header read";
      uint64_t flen = 0, gsn = 0; int32_t level = 0; uint16_t sl = 0, ll = 0; uint32_t piece_bytes = 0, npieces = 0;
      bool hdr_ok = CopyRdmaReadN(cfd, &flen, 8, hr, &io_why) && CopyRdmaReadN(cfd, &level, 4, hr, &io_why) &&
                    CopyRdmaReadN(cfd, &gsn, 8, hr, &io_why) && CopyRdmaReadN(cfd, &sl, 2, hr, &io_why);
      std::string smallest(hdr_ok ? sl : 0, '\0');
      if (hdr_ok) hdr_ok = (!sl || CopyRdmaReadN(cfd, &smallest[0], sl, hr, &io_why)) &&
                           CopyRdmaReadN(cfd, &ll, 2, hr, &io_why);
      std::string largest(hdr_ok ? ll : 0, '\0');
      if (hdr_ok) hdr_ok = (!ll || CopyRdmaReadN(cfd, &largest[0], ll, hr, &io_why)) &&
                           CopyRdmaReadN(cfd, &piece_bytes, 4, hr, &io_why) &&
                           CopyRdmaReadN(cfd, &npieces, 4, hr, &io_why);
      if (!hdr_ok) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s\n", io_why.c_str());
        copy_rdma->ok = false;
        break;
      }
      if (flen == 0 || piece_bytes != g_copy_ring.sst_slot_bytes || npieces == 0 ||
          static_cast<uint64_t>(npieces) != (flen + piece_bytes - 1) / piece_bytes) {
        fprintf(stderr, "[copy-rdma] dst: ABORT bad OP 26 geometry flen=%llu piece=%u npieces=%u (ring slot %u)\n",
                (unsigned long long)flen, piece_bytes, npieces, g_copy_ring.sst_slot_bytes);
        copy_rdma->ok = false;
        break;
      }
      std::string path = g_db_path + "/migdirect_" +
          std::to_string((unsigned long long)g_mig_seq.fetch_add(1)) + ".sst";
      std::unique_ptr<rocksdb::WritableFile> f;
      rocksdb::EnvOptions feo;
      rocksdb::Status fs = db->GetEnv()->NewWritableFile(path, &f, feo);
      bool ok = fs.ok();
      std::string fail;
      if (!ok) fail = "NewWritableFile: " + fs.ToString();
      const size_t frame_n = copy_rdma->verify ? kCopyRdmaFrameVerifyBytes : kCopyRdmaFrameBytes;
      const uint64_t _w = PhaseNowUs();
      uint64_t write_us = 0, _p = 0;
      uint32_t k = 0;
      for (; ok && k < npieces; k++) {
        char fr[kCopyRdmaFrameVerifyBytes];
        _p = PhaseNowUs();
        if (!CopyRdmaReadN(cfd, fr, frame_n, "piece frame read", &io_why)) { fail = io_why; ok = false; break; }
        uint16_t slot = 0; uint32_t len = 0, crc = 0;
        memcpy(&slot, fr, 2); memcpy(&len, fr + 2, 4);
        if (copy_rdma->verify) memcpy(&crc, fr + 6, 4);
        copy_rdma->frame_wait_us += PhaseNowUs() - _p;
        PhaseAdd("sst_direct", "dst", "P2_recv", recv_seq, _p, len, 1);   // per piece: blocked on the frame
        const uint64_t expect = (k + 1 < npieces) ? piece_bytes : flen - static_cast<uint64_t>(k) * piece_bytes;
        if (slot >= g_copy_ring.sst_slots || len != expect) {
          fail = "bad frame slot=" + std::to_string(slot) + " len=" + std::to_string(len) +
                 " (expected " + std::to_string(expect) + ")";
          ok = false; break;
        }
        const char* sp = g_copy_ring.sst_base + static_cast<size_t>(slot) * g_copy_ring.sst_slot_bytes;
        if (copy_rdma->verify && MemTableCrc32c(sp, len) != crc) {
          fail = "crc mismatch on piece " + std::to_string(k); ok = false; break;
        }
        _p = PhaseNowUs();
        fs = f->Append(rocksdb::Slice(sp, len));   // 64 MiB << INT32_MAX (the WriteBigStringToFile rule)
        write_us += PhaseNowUs() - _p;
        if (!fs.ok()) { fail = "Append: " + fs.ToString(); ok = false; break; }
        g_mig_recv_bytes.fetch_add(len, std::memory_order_relaxed);
        uint8_t pst = 0;
        if (!CopyRdmaWriteN(cfd, &pst, 1, "credit write", &io_why)) { fail = io_why; ok = false; break; }
      }
      if (f) {
        _p = PhaseNowUs();
        rocksdb::Status cs = f->Close();
        write_us += PhaseNowUs() - _p;
        f.reset();
        if (ok && !cs.ok()) { fail = "Close: " + cs.ToString(); ok = false; }
        if (!ok) db->GetEnv()->DeleteFile(path).PermitUncheckedError();   // closed first, then removed
      }
      if (!ok) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s (file %s, piece %u/%u)\n", fail.c_str(), path.c_str(),
                k, npieces);
        copy_rdma->ok = false;
        uint8_t pst = 1, st = 1;   // best effort: whichever byte the src is waiting for, it reads a failure
        if (CopyRdmaWriteN(cfd, &pst, 1, "failure credit write", &io_why))
          CopyRdmaWriteN(cfd, &st, 1, "failure [st] write", &io_why);
        break;
      }
      PhaseAddDur("sst_direct", "dst", "P3a_write_once", recv_seq, _w, write_us, flen, npieces);
      _p = PhaseNowUs();
      {
        rocksdb::ExternalFileForRegister fr;
        fr.external_file = path;
        fr.level = (int)level;
        fr.global_seqno = (rocksdb::SequenceNumber)gsn;
        fr.smallest_user = std::move(smallest);
        fr.largest_user = std::move(largest);
        fr.file_size = flen;
        std::vector<rocksdb::ExternalFileForRegister> frs; frs.push_back(std::move(fr));
        rocksdb::Status rs = RootDB(db)->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), frs);
        if (!rs.ok()) {
          fprintf(stderr, "[sst_direct] register(%s, L%d, gsn=%llu) failed: %s\n", path.c_str(),
                  (int)level, (unsigned long long)gsn, rs.ToString().c_str());
          ok = false;
        } else {
          g_mig_ingest_files.fetch_add(1, std::memory_order_relaxed);
          copy_rdma->files++; copy_rdma->pieces += npieces; copy_rdma->bytes += flen;   // installed = registered
          copy_rdma->append_us += write_us;
        }
      }
      PhaseAdd("sst_direct", "dst", "P3b_register", recv_seq, _p, flen, 1);
      recv_seq++;
      if (!ok) {   // [fix F4] the closed, unregistered file is removed; st=1; the session is over
        db->GetEnv()->DeleteFile(path).PermitUncheckedError();
        fprintf(stderr, "[copy-rdma] dst: ABORT register failed (file %s deleted, not installed)\n", path.c_str());
        copy_rdma->ok = false;
        uint8_t st = 1;
        CopyRdmaWriteN(cfd, &st, 1, "install [st] write", &io_why);   // best effort
        break;
      }
      uint8_t st = 0;
      if (!CopyRdmaWriteN(cfd, &st, 1, "install [st] write", &io_why)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s (file %s registered)\n", io_why.c_str(), path.c_str());
        copy_rdma->ok = false;
        break;
      }
    } else if (op == OP_MIG_RECV_KV_RDMA) {
      // [copy rdma 2026-09-24] dst: the RDMA form of OP 7. The batches land in KV ring slots by the
      // src's WRITEs; per batch: frame -> (crc) -> the shared Status-checked decode+Put loop
      // (MigApplyKvBatch, fix F2) over the slot -> 1 B credit; the end frame (slot 0xFFFF, plen 0)
      // gets no credit; then today's final [st]. Under rdma dst P2_recv = time blocked on the frame.
      // [fix F2] the first rejected Put / malformed record stops the stream: a failure credit
      // (pst=1) + a failing final [st] go out, the session is marked failed and the conn is dropped;
      // batches/bytes (session + g_mig_recv_bytes) count a batch only once every Put returned ok.
      // [fix F3] every read/write is bounded. OP 27 requires the session's Kv flag.
      if (!copy_rdma) { fprintf(stderr, "[copy-rdma] dst: ABORT OP 27 without an OP 25 session on this conn\n"); break; }
      if (!(copy_rdma->flags & kCopyRdmaFlagKv)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT OP 27 on a session opened without the KV flag (flags=%u)\n",
                static_cast<unsigned>(copy_rdma->flags));
        copy_rdma->ok = false;
        break;
      }
      std::string io_why;
      const char* hr = "OP 27 header read";
      uint64_t lo = 0, hi = 0; uint32_t batch_kb = 0;
      if (!CopyRdmaReadN(cfd, &lo, 8, hr, &io_why) || !CopyRdmaReadN(cfd, &hi, 8, hr, &io_why) ||
          !CopyRdmaReadN(cfd, &batch_kb, 4, hr, &io_why)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s\n", io_why.c_str());
        copy_rdma->ok = false;
        break;
      }
      const size_t frame_n = copy_rdma->verify ? kCopyRdmaFrameVerifyBytes : kCopyRdmaFrameBytes;
      bool ok = true;
      std::string fail;
      while (ok) {
        char fr[kCopyRdmaFrameVerifyBytes];
        uint64_t _p = PhaseNowUs();
        if (!CopyRdmaReadN(cfd, fr, frame_n, "batch frame read", &io_why)) { fail = io_why; ok = false; break; }
        uint16_t slot = 0; uint32_t plen = 0, crc = 0;
        memcpy(&slot, fr, 2); memcpy(&plen, fr + 2, 4);
        if (copy_rdma->verify) memcpy(&crc, fr + 6, 4);
        copy_rdma->frame_wait_us += PhaseNowUs() - _p;
        if (slot == kCopyRdmaEndSlot && plen == 0) break;   // end-of-stream
        if (slot >= g_copy_ring.kv_slots || plen > g_copy_ring.kv_slot_bytes) {
          fail = "bad frame slot=" + std::to_string(slot) + " plen=" + std::to_string(plen);
          ok = false; break;
        }
        const char* sp = g_copy_ring.kv_base + static_cast<size_t>(slot) * g_copy_ring.kv_slot_bytes;
        if (copy_rdma->verify && MemTableCrc32c(sp, plen) != crc) {
          fail = "crc mismatch on batch " + std::to_string(recv_seq); ok = false; break;
        }
        PhaseAdd("iter", "dst", "P2_recv", recv_seq, _p, plen, 0);   // blocked on the frame, not wire time
        _p = PhaseNowUs();
        uint64_t nk = 0;
        std::string perr;
        const bool applied = MigApplyKvBatch(db, wo, sp, plen, &nk, &perr);
        const uint64_t put_us = PhaseNowUs() - _p;
        PhaseAdd("iter", "dst", "P3a_put", recv_seq, _p, plen, nk);
        if (!applied) { fail = "batch " + std::to_string(recv_seq) + " " + perr; ok = false; break; }
        g_mig_recv_bytes.fetch_add(plen, std::memory_order_relaxed);   // after every Put of the batch returned ok
        copy_rdma->batches++; copy_rdma->bytes += plen; copy_rdma->put_us += put_us;
        recv_seq++;
        uint8_t pst = 0;
        if (!CopyRdmaWriteN(cfd, &pst, 1, "credit write", &io_why)) { fail = io_why; ok = false; break; }
      }
      if (!ok) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s (batch %llu)\n", fail.c_str(), (unsigned long long)recv_seq);
        copy_rdma->ok = false;
        uint8_t pst = 1, st = 1;   // best effort: the failure credit, then the failing final status
        if (CopyRdmaWriteN(cfd, &pst, 1, "failure credit write", &io_why))
          CopyRdmaWriteN(cfd, &st, 1, "failure [st] write", &io_why);
        break;
      }
      uint8_t st = 0;
      if (!CopyRdmaWriteN(cfd, &st, 1, "final [st] write", &io_why)) {
        fprintf(stderr, "[copy-rdma] dst: ABORT %s (after the end frame)\n", io_why.c_str());
        copy_rdma->ok = false;
        break;
      }
#endif
    } else if (op == OP_MIG_INGEST) {
      // dst: ingest all SSTs received on THIS connection (overwrite; copyfirst → correct).
      rocksdb::IngestExternalFileOptions io;
      io.move_files = false;   // HDFS has no hard-link → copy the external SST into the DB
      io.snapshot_consistency = true; io.allow_global_seqno = true;
      // HDFS has no random-write, and its env's NewRandomRWFile returns "No such file" (NOT
      // NotSupported), so the default write_global_seqno=true makes IngestExternalFile RETURN that
      // error whenever it must byte-patch a NON-zero global seqno — exactly G6's case (overlapping
      // one-by-one SSTs each need a distinct, increasing seqno; newer wins). Store the global seqno in
      // the MANIFEST (read-time apply) instead = HDFS-safe. G2's single merged SST ingests into the
      // empty migrated range -> seqno 0 -> never patched -> unaffected (baseline bit-identical).
      io.write_global_seqno = false;
      fprintf(stderr, "[mig] INGEST start nfiles=%zu f0=%s\n", recv_ssts.size(),
              recv_ssts.empty() ? "-" : recv_ssts[0].c_str()); fflush(stderr);
      uint64_t _p = PhaseNowUs();
      rocksdb::Status ist = recv_ssts.empty() ? rocksdb::Status::OK()
                                              : db->IngestExternalFile(recv_ssts, io);
      // [migphase] P3b Install, metadata half: move_files=false on HDFS => IngestExternalFile COPIES
      // the temp SST again (3rd write of the same bytes) before the VersionEdit. G6 pays this per
      // file, serially, one round trip at a time — the staircase.
      PhaseAdd("sst", "dst", "P3b_ingest", recv_seq, _p, recv_sst_bytes, recv_ssts.size());
      recv_sst_bytes = 0;
      fprintf(stderr, "[mig] INGEST done ok=%d %s\n", (int)ist.ok(),
              ist.ok() ? "" : ist.ToString().c_str()); fflush(stderr);
      uint8_t st = ist.ok() ? 0 : 1;
      if (!ist.ok()) fprintf(stderr, "[mig] INGEST failed: %s (nfiles=%zu, f0=%s)\n",
                             ist.ToString().c_str(), recv_ssts.size(),
                             recv_ssts.empty() ? "-" : recv_ssts[0].c_str());
      g_mig_ingest_files.fetch_add(recv_ssts.size(), std::memory_order_relaxed);
      recv_ssts.clear();
      if (!WriteN(cfd, &st, 1)) break;

    // ---- [stopgo §26] service pause (coordinator control conn) ----
    } else if (op == OP_PAUSE) {
      // Quiesce foreground serving: set the flag, then ack only after every in-flight foreground
      // op finished. Ops arriving after the flag park in PauseAdmit and PEND until OP_RESUME.
      uint8_t st = 1;
      if (g_stopgo_enabled) {
        g_paused.store(true, std::memory_order_seq_cst);
        privileged = true; paused_by_me = true;
#ifdef MIGAGENT_LIB
        t_migagent_pause_owner = true;
#endif
        auto d0 = std::chrono::steady_clock::now();
        bool lift_checked = !g_stopgo_lift_stall;   // [lift-stall] default off: the loop below is unchanged
        double ft_last_note_s = 0.0;
        while (g_fg_inflight.load(std::memory_order_seq_cst) > 0) {
          if (!lift_checked && std::chrono::steady_clock::now() - d0 >= std::chrono::milliseconds(kLiftGraceMs)) {
            lift_checked = true;
            StallLift(db, g_fg_inflight.load(std::memory_order_seq_cst), "after 200 ms");
          }
          const double waited_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - d0).count();
          if (waited_s > 60.0) {
            // [ft 2026-11-05] Under FT_MODE the pause must not be acknowledged while admitted PUTs are still in flight: the export
            // seals the memtable right after the ack, and a PUT that completes later is acked by a shard that no longer owns the
            // key (fts_11 point 5: 142 write-stalled PUTs, watchdog acked at 60 s, seal 0.18 s later). Keep waiting (the stall
            // lift above lets them finish); give up only after 900 s and mark the run.
            if (g_ft_mode && waited_s < 900.0) {
              if (waited_s - ft_last_note_s >= 60.0) {
                fprintf(stderr, "[stopgo] [ft] pause drain still waiting after %.0f s: %ld in-flight fg op(s) (write stall?)\n",
                        waited_s, g_fg_inflight.load(std::memory_order_seq_cst));
                fflush(stderr);
                ft_last_note_s = waited_s;
              }
            } else {
              fprintf(stderr, "[stopgo] ★WATCHDOG pause drain stuck %.0fs with %ld in-flight fg op(s) "
                              "(write-stalled Put?) — acking anyway; they finish inside the window\n",
                      waited_s, g_fg_inflight.load(std::memory_order_seq_cst));
              break;
            }
          }
          std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        st = 0;
#ifdef MIGAGENT_LIB
        if (g_migagent_lib) MigagentOnPause();   // [migagent] host hook: the agent serves no foreground ops, the host does
#endif
        // parked count at the ack boundary: >0 means ops already in the sockets got parked. Under
        // an active write-stall some of those can be PRE-ARM stragglers (spec §10 residual) — this
        // line is what makes that residual observable/falsifiable per run.
        fprintf(stderr, "[stopgo] PAUSED (%s drained in %.1fms; %ld op(s) parked at the boundary)\n",
                g_stopgo_gate_reads ? "foreground" : "PUTs (scope=write: GET/SCAN keep serving)",
                std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - d0).count(),
                g_fg_parked.load(std::memory_order_seq_cst));
        fflush(stderr);
      } else {
        fprintf(stderr, "[stopgo] OP_PAUSE refused: server not started with --stopgo=1\n");
      }
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_RESUME) {
      uint8_t st = 1;
      if (g_stopgo_enabled) { PauseResume("OP_RESUME"); paused_by_me = false; st = 0; }
      if (!WriteN(cfd, &st, 1)) break;
    } else if (op == OP_STOPGO_LIFT) {   // [lift-at-arm 2026-10-23] see wire.h; the gate stays open
      uint8_t st = 1;
      if (g_stopgo_lift_stall || g_live_lift_barrier) {   // [live lift-barrier] live coordinators send it before each barrier
        StallLift(db, g_fg_inflight.load(std::memory_order_seq_cst), g_stopgo_lift_stall ? "at the arm (OP 31)" : "at a live barrier (OP 31)");
        lifted_by_me = true; st = 0;
      } else {
        fprintf(stderr, "[stopgo] OP_STOPGO_LIFT refused: server not started with --stopgo_lift_stall=1 / --live_lift_barrier=1\n"); fflush(stderr);
      }
      if (!WriteN(cfd, &st, 1)) break;

    } else {
      break;
    }
  }
  // [stopgo] safety net: if the pause-owning conn dies (coordinator crash/SIGKILL) the server must
  // not stay frozen forever — resume on its disconnect. Normal flow sends OP_RESUME first, so this
  // only fires on abnormal exits.
  if (paused_by_me && g_paused.load(std::memory_order_seq_cst)) {
    // [ft 2026-11-05] Under --ft_mode the pause outlives the Migration Module's connection: the migration may already be
    // COMMITTED (smoke 1105_ftss_6: the source auto-resumed, accepted 3,749 PUTs to X before the redo's SETOWN(0) and lost
    // them). Only the MM's recovery resumes -- redo and abort both send OP_RESUME -- after it has switched ownership.
    if (g_ft_mode) fprintf(stderr, "[ft] pause owner disconnected: holding the pause until the Migration Module recovers epoch_ms=%lld\n", FtEpochMs());
    else PauseResume("★pause owner disconnected — auto-resume");
  }
  // [lift-at-arm] same net for a lift whose owner died before OP_PAUSE/OP_RESUME (no-op if already restored)
  if (lifted_by_me) StallRestore();
  sst_pipe_finish();   // [sst_copy pipeline] every received file is registered (or the pipe failed) before the conn closes
  PhaseFlush();  // [migphase] dst: connection over — persist whatever this conn recorded
  ws_flush();    // [wallstats] publish the <64 PUTs still held locally
  close(cfd);
}

// [kg-instrument] periodic per-shard stats -> CSV. Cumulative metrics as per-interval
// deltas; gauges instantaneous. Process == shard, so every per-DB metric is per-shard.
static uint64_t Gi(rocksdb::DB* db, const char* p) { uint64_t v = 0; db->GetIntProperty(p, &v); return v; }
static uint64_t Mu(const std::map<std::string, std::string>& m, const char* k) {
  auto it = m.find(k); return it == m.end() ? 0 : strtoull(it->second.c_str(), nullptr, 10);
}
// ───────────────────────────────────────────────────────────────────────────
// [comptrace] Per-compaction / per-flush event tracer for the DST-compaction
// diagnosis: why a relink migration's post-cutover compaction at dst is slow even
// though the dst node (54) sits mostly idle. Gated by trace_compaction=1
// (default 0): pure-observational — it NEVER changes SST bytes or compaction
// decisions — but kept option-gated per the isolation invariant so baselines stay
// byte-identical when off. Writes one CSV line per FLUSH-completed and one per
// COMPACTION-completed event (plus a light COMPACTION-begin marker).
//
//   The single most diagnostic column is `par` = cpu_micros / elapsed_micros: the
//   average number of CPU-busy threads INSIDE one compaction job. A coarse
//   overlapping-L0 -> L1 job that subcompaction cannot split runs single-threaded
//   => par ~= 1.0 even with max_subcompactions=8 and 31 idle cores. Read it next to
//   kgstats `running_comp` (how many jobs run concurrently): par~=1 AND
//   running_comp~=1 during the post-migration burst == ONE un-parallelizable
//   multi-GB job == "node 54 has free CPU but compaction is slow". A healthy
//   bucket-parallel dst instead shows many comp rows overlapping in epoch_ms,
//   each small, base_lvl=0 -> out_lvl=1, with running_comp climbing toward
//   max_bg_jobs. n_in_base = #L0 inputs folded into the job; a huge n_in_base with
//   in_MB ~ GB and out_lvl=1 is the overlapping-L0 coarse job.
class CompactionTracer : public rocksdb::EventListener {
 public:
  CompactionTracer(int shard, const std::string& path) : shard_(shard) {
    o_.open(path, std::ios::out);
    // [provenance] in_files/out_files = ':'-joined SST file NUMBERS (capped at kMaxFileCol).
    // These are what make the post-cutover "who paid for whose bytes" split derivable offline:
    // a file number that this shard never produced (never appears as a flush out_files nor as a
    // compaction out_files) but shows up as a compaction INPUT was handed to it by the migration.
    // Summing in_MB over such jobs = the rewrite debt the destination inherited.
    o_ << "epoch_ms,shard,ev,job,thread,reason,base_lvl,out_lvl,"
          "n_in,n_in_base,n_in_outlvl,n_out,in_MB,out_MB,in_recs,"
          "elapsed_ms,cpu_ms,par,manual,ok,in_files,out_files\n";
    o_.flush();
  }
  void OnFlushCompleted(rocksdb::DB*, const rocksdb::FlushJobInfo& fi) override {
    const auto& tp = fi.table_properties;
    std::lock_guard<std::mutex> g(m_);
    o_ << EpochMs() << "," << shard_ << ",flush," << fi.job_id << ","
       << fi.thread_id << "," << (int)fi.flush_reason << ",-1,0,"
       << "0,0,0,1,0," << (tp.data_size >> 20) << "," << tp.num_entries
       << ",0,0,0,"
       << (fi.triggered_writes_stop ? 2 : (fi.triggered_writes_slowdown ? 1 : 0))
       << ",1,," << fi.file_number << "\n";   // flush: no inputs, one locally-born output
    o_.flush();
  }
  void OnCompactionBegin(rocksdb::DB*,
                         const rocksdb::CompactionJobInfo& ci) override {
    std::lock_guard<std::mutex> g(m_);
    o_ << EpochMs() << "," << shard_ << ",comp_begin," << ci.job_id << ","
       << ci.thread_id << "," << (int)ci.compaction_reason << ","
       << ci.base_input_level << "," << ci.output_level << ","
       << ci.input_files.size() << ",0,0,0,0,0,0,0,0,0,0,"
       << (ci.status.ok() ? 1 : 0) << "," << Join(ci.input_file_infos) << ",\n";
    o_.flush();
  }
  void OnCompactionCompleted(rocksdb::DB*,
                             const rocksdb::CompactionJobInfo& ci) override {
    const auto& s = ci.stats;
    double par = s.elapsed_micros
                     ? (double)s.cpu_micros / (double)s.elapsed_micros
                     : 0.0;
    size_t n_base = s.num_input_files >= s.num_input_files_at_output_level
                        ? s.num_input_files - s.num_input_files_at_output_level
                        : 0;
    std::lock_guard<std::mutex> g(m_);
    o_ << EpochMs() << "," << shard_ << ",comp," << ci.job_id << ","
       << ci.thread_id << "," << (int)ci.compaction_reason << ","
       << ci.base_input_level << "," << ci.output_level << ","
       << s.num_input_files << "," << n_base << ","
       << s.num_input_files_at_output_level << "," << s.num_output_files << ","
       << (s.total_input_bytes >> 20) << "," << (s.total_output_bytes >> 20)
       << "," << s.num_input_records << "," << (s.elapsed_micros / 1000) << ","
       << (s.cpu_micros / 1000) << "," << par << ","
       << (s.is_manual_compaction ? 1 : 0) << "," << (ci.status.ok() ? 1 : 0)
       << "," << Join(ci.input_file_infos) << "," << Join(ci.output_file_infos)
       << "\n";
    o_.flush();
  }

 private:
  // ':'-joined file numbers, capped so a 100-input L0->L1 job can't blow up the CSV row.
  static std::string Join(const std::vector<rocksdb::CompactionFileInfo>& v) {
    static const size_t kMaxFileCol = 64;
    std::string s;
    for (size_t i = 0; i < v.size() && i < kMaxFileCol; i++) {
      if (i) s += ':';
      s += std::to_string((unsigned long long)v[i].file_number);
    }
    if (v.size() > kMaxFileCol) s += ":+";   // truncated marker — never silently cap
    return s;
  }
  static long long EpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
  }
  int shard_;
  std::ofstream o_;
  std::mutex m_;
};

static void StatsDumper(rocksdb::DB* db, std::shared_ptr<rocksdb::Statistics> st,
                        int port, double iv, std::string csv) {
  std::ofstream o(csv);
  o << "ts,port,stall_mem_us,stall_l0_us,stall_pcb_us,stall_overlap_us,stall_total_us,"
       "ios_mem_slow,ios_mem_stop,ios_l0_slow,ios_l0_stop,ios_pcb_slow,ios_pcb_stop,"
       "l0_files,pending_comp_bytes,running_comp,running_flush,immut_memt,"
       "compact_rd_mb,compact_wr_mb,flush_wr_mb,sst_read_cnt,sst_read_sum_us,sst_read_p99_us,"
       "mig_export_keys,mig_export_mb,mig_recv_keys,mig_recv_mb,mig_ingest_files,mig_relink_files,"
       // [vs-decomp] appended columns (never reorder existing ones — index-based parsers):
       // block-cache layer (miss ~= 1 HDFS read for GET; sst_read_cnt was 0 in C runs),
       // byte wall (bytes_read_mb/s vs the ~4.3GB/s node wall), server-side GET service
       // time (client lat - get = queue/net), and process CPU (CPU-wall regime at small VS).
       "bc_hit,bc_miss,bc_data_hit,bc_data_miss,bytes_read_mb,"
       "get_cnt,get_sum_us,get_p99_us,cpu_user_s,cpu_sys_s,"
       // [vs-decomp/E] iterator-side twins of the GET columns (appended 2026-08-20):
       // BYTES_READ/DB_GET cover Get() ONLY, so a SCAN run leaves them ~0. DB_SEEK is a
       // plain StopWatch (recorded at kExceptDetailedTimers); ITER_BYTES_READ accrues on
       // Seek+Next. byte wall for E = iter_bytes_mb/s; server scan service ~= seek time
       // (client scan lat - seek = Next loop + queue/net, split via next_cnt).
       "seek_cnt,seek_sum_us,seek_p99_us,next_cnt,iter_bytes_mb,"
       // [hdfs-io-stats] ACTUAL bytes this process moved over HDFS (env_hdfs counters) —
       // valid under any op mix, unlike miss-count reconstructions (readahead/WAL/compaction).
       "hdfs_rd_mb,hdfs_wr_mb,"
       // [wallstats] full-population PUT wall split (per-interval deltas; all 0 unless --wall_stats=1)
       "ws_n,ws_read_ns,ws_put_ns,ws_ack_ns,"
       // [warmup-progress 2026-09-22] appended: table-cache MISSES that opened a file (NO_FILE_OPENS
       // delta -- RocksDB has no table-cache hit ticker, so opens/interval IS the miss series; after
       // a cutover the dst's cold table cache shows up here), resident TableReader memory, and the
       // async warmup streams' cumulative progress (MB; src: tx, dst: rx) + final admitted/installed
       // counts. The interval where wu_*_rx_mb rises = "during transfer".
       "file_opens,tbl_readers_mb,wu_blk_tx_mb,wu_blk_rx_mb,wu_tbl_tx_mb,wu_tbl_rx_mb,"
       "wu_blk_admitted,wu_tbl_installed,"
       // [iter-cache 2026-09-22] appended: the key-iteration exporter's OWN block-cache traffic per
       // interval (perf-context deltas). foreground hits = bc_hit - mig_bc_hit, foreground misses ~=
       // bc_miss - mig_blk_read (one block read per miss); mig_blk_read_mb/interval = R, the bytes the
       // iterator pushed through the source cache. All 0 outside a key-iteration export.
       "mig_bc_hit,mig_blk_read,mig_blk_read_mb,"
       // [iter-cache 2026-09-22 b] mig_blk_read counts FILE reads only (readahead-served blocks are not
       // BlockFetcher reads -- the 0922 pilot showed 372 reads for 968,750 iterated blocks). mig_bc_miss =
       // the iterator's cache-lookup MISSES (per-level perf context) = its inserts when fill_cache=1, so
       // foreground misses = bc_miss - mig_bc_miss exactly. bc_data_add / bc_data_bytes_insert_mb = the
       // process-global data-block INSERT tickers (foreground misses + iterator) = the LRU pressure R.
       "mig_bc_miss,bc_data_add,bc_data_bytes_insert_mb,"
       // [rdma arena 2026-09-23] appended (cumulative, 0 when arena=0): slot bytes the block cache
       // currently holds in the pinned arena (MB; the LRU is charged the same number) and the
       // count of allocations the arena could not serve (request above the largest size class or
       // region exhausted -> plain malloc; those blocks are outside the rkey and the rdma catalog
       // skips them = arena_skipped in the [warmup] src line).
       "arena_slot_mb,arena_fallback,"
       // [sst access stats 2026-10-04] appended (cumulative, 0 unless MIG_CACHE_SELECT=file): catalog
       // records this DESTINATION accepted that landed (status-0 done) / declined before the bytes
       // moved ([warmup:select] line).
       "wu_sel_accepted,wu_sel_skipped,"
       // [dbl-read v2 2026-10-30] appended (cumulative): see g_dbl_* -- first / hop sides of the client's double reads
       "dbl_get_first_n,dbl_get_first_found,dbl_get_first_found_b,dbl_get_first_miss_b,"
       "dbl_get_hop_n,dbl_get_hop_found,dbl_get_hop_found_b,dbl_get_hop_miss_b,"
       "dbl_scan_first_n,dbl_scan_first_b,dbl_scan_first_payload,dbl_scan_hop_n,dbl_scan_hop_b,dbl_scan_hop_payload\n";
  uint64_t pb[8] = {0}, pst = 0, pcrd = 0, pcwr = 0, pfwr = 0, psrn = 0, psrs = 0;
  uint64_t pwsn = 0, pwsr = 0, pwsp = 0, pwsa = 0;  // [wallstats]
  uint64_t pbch = 0, pbcm = 0, pbcdh = 0, pbcdm = 0, pbrd = 0, pgn = 0, pgs = 0;
  uint64_t pskn = 0, psks = 0, pnxt = 0, pitb = 0;  // [vs-decomp/E]
  uint64_t phrd = 0, phwr = 0;                      // [hdfs-io-stats]
  double pcu = 0, pcs = 0;
  uint64_t pfo = 0;                                 // [warmup-progress] NO_FILE_OPENS
  uint64_t pmbh = 0, pmbr = 0, pmbrb = 0;           // [iter-cache]
  uint64_t pmbm = 0, pbda = 0, pbdbi = 0;           // [iter-cache b]
  std::map<std::string, uint64_t> pc;
  // [2026-10-05] "rocksdb.estimate-table-readers-mem" (the tbl_readers_mb column) is not a counter:
  // the engine answers it by Lookup+Release of EVERY resident file's reader in the TABLE cache
  // (Version::GetMemoryUsageByTableReaders -> TableCache::GetMemoryUsageByTableReader -> FindTable),
  // i.e. two shard-mutex acquisitions per file and, worse, every reader moved to the LRU head in
  // version order -- read every tick it reset the table cache's recency order every 2 s, which under
  // a finite max_open_files decides who gets evicted (the 2026-10-05 tbl cells ran with that in both
  // arms). It is now refreshed every kTrmEveryTicks ticks (60 s at the 2 s interval) and the last
  // reading is repeated in between (the column stays populated; analysis never differentiates it).
  constexpr uint64_t kTrmEveryTicks = 30;
  uint64_t tick = 0, trm = 0;
  auto t0 = std::chrono::steady_clock::now();
  while (true) {
    std::this_thread::sleep_for(std::chrono::duration<double>(iv));
    double ts = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    uint64_t b[8]; kg_stall_read(b);
    uint64_t mem = b[1]-pb[1], l0 = b[2]-pb[2], pcb = b[4]-pb[4],
             ov = (b[3]-pb[3])+(b[5]-pb[5])+(b[6]-pb[6])+(b[7]-pb[7]);
    for (int i = 0; i < 8; i++) pb[i] = b[i];
    uint64_t stv = st->getTickerCount(rocksdb::STALL_MICROS), st_d = stv - pst; pst = stv;
    std::map<std::string, std::string> m; db->GetMapProperty("rocksdb.cfstats", &m);
    auto cd = [&](const char* k) { uint64_t v = Mu(m, k), d = v - pc[k]; pc[k] = v; return d; };
    uint64_t crd = st->getTickerCount(rocksdb::COMPACT_READ_BYTES),
             cwr = st->getTickerCount(rocksdb::COMPACT_WRITE_BYTES),
             fwr = st->getTickerCount(rocksdb::FLUSH_WRITE_BYTES);
    rocksdb::HistogramData h; st->histogramData(rocksdb::SST_READ_MICROS, &h);
    // [vs-decomp]
    uint64_t bch = st->getTickerCount(rocksdb::BLOCK_CACHE_HIT),
             bcm = st->getTickerCount(rocksdb::BLOCK_CACHE_MISS),
             bcdh = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT),
             bcdm = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_MISS),
             brd = st->getTickerCount(rocksdb::BYTES_READ);
    rocksdb::HistogramData hg; st->histogramData(rocksdb::DB_GET, &hg);
    // [vs-decomp/E]
    rocksdb::HistogramData hsk; st->histogramData(rocksdb::DB_SEEK, &hsk);
    uint64_t nxt = st->getTickerCount(rocksdb::NUMBER_DB_NEXT),
             itb = st->getTickerCount(rocksdb::ITER_BYTES_READ);
    struct rusage ru; getrusage(RUSAGE_SELF, &ru);
    double cu = ru.ru_utime.tv_sec + ru.ru_utime.tv_usec * 1e-6,
           cs = ru.ru_stime.tv_sec + ru.ru_stime.tv_usec * 1e-6;
    uint64_t hrd = 0, hwr = 0; rocksdb::GetHdfsIoBytes(&hrd, &hwr);
    // [warmup-progress]
    uint64_t fo = st->getTickerCount(rocksdb::NO_FILE_OPENS);
    if (tick++ % kTrmEveryTicks == 0) trm = Gi(db, "rocksdb.estimate-table-readers-mem");   // see above
    uint64_t wsn = g_ws.n.load(std::memory_order_relaxed), wsr = g_ws.read_ns.load(std::memory_order_relaxed),
             wsp = g_ws.put_ns.load(std::memory_order_relaxed), wsa = g_ws.ack_ns.load(std::memory_order_relaxed);
    uint64_t l0f = 0; { std::string v; if (db->GetProperty("rocksdb.num-files-at-level0", &v)) l0f = strtoull(v.c_str(), nullptr, 10); }
    uint64_t mbh = g_mig_bc_hit.load(std::memory_order_relaxed), mbr = g_mig_blk_read.load(std::memory_order_relaxed),
             mbrb = g_mig_blk_read_bytes.load(std::memory_order_relaxed);   // [iter-cache]
    uint64_t mbm = g_mig_bc_miss.load(std::memory_order_relaxed),
             bda = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_ADD),
             bdbi = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_BYTES_INSERT);   // [iter-cache b]
    // [sst access stats 2026-10-04] select=file: extend the hit history (FgHitSample): two ticker
    // reads (per-core sums; the statistics object's own aggregate lock is never taken by the GET
    // path) -- the data-block hit ticker (H) and the insert ticker plus the bytes the block-cache
    // hand-off landed here (InsertForCacheWarmup never bumps the ticker, and an earlier hand-off's
    // blocks did displace this cache's contents) -- plus [2026-10-05] one table-cache walk for the
    // per-reader counters (each shard mutex briefly, LRU untouched; g_rd_hist), then the clocks
    // AFTER them: the engine clock (HitWindow's cutoff rule: a hit served at or after db_us is not
    // in the sample) and the steady clock (the property reads above can wait on the DB mutex for
    // 100s of ms; `ts` from before them would shorten W while H ran on).
    if (MigCacheSelectOn()) {
      FgHitSample smp;
      smp.cum_hits = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT);
      smp.cum_ins_bytes = st->getTickerCount(rocksdb::BLOCK_CACHE_DATA_BYTES_INSERT) +
                          g_wu_blk_rx_bytes.load(std::memory_order_relaxed);
      // [2026-10-05] and every open reader's counters (one table-cache walk; see g_rd_hist). Read
      // before the clocks for the same reason as the tickers.
      // [block hit count 2026-10-06] select=block never walks the table cache: its block selection
      // needs no reader history, and its table stream uses lifetime reader rates (g_rd_hist empty).
      push_src_plan::ReaderTick rt;
      std::vector<rocksdb::SstAccessStats> readers;
      const bool walked = MigCacheSelectFile() && rocksdb::GetSstAccessStats(db, nullptr, &readers).ok();
      if (walked) {
        rt.readers.reserve(readers.size());
        for (const rocksdb::SstAccessStats& a : readers) {
          rt.readers.push_back({a.file_number, a.open_time_micros, a.fg_data_block_hits,
                                a.fg_data_block_misses});
        }
      }
      smp.db_us = rocksdb::SstAccessStatsNowMicros(db);
      smp.t_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
      rt.db_us = smp.db_us;
      std::lock_guard<std::mutex> g(g_fg_hist_mu);
      g_fg_hist.push_back(smp);
      if (g_fg_hist.size() > kFgHistMaxSamples) g_fg_hist.pop_front();
      if (walked) {
        g_rd_hist.push_back(std::move(rt));
        if (g_rd_hist.size() > kRdHistMaxTicks) g_rd_hist.pop_front();
      }
    }
    // [rdma arena] one Stats() per interval (a handful of relaxed atomic loads, no lock)
    const rdma::ArenaStats ast = g_cache_arena ? g_cache_arena->Stats() : rdma::ArenaStats{};
    o << ts << "," << port << ","
      << mem << "," << l0 << "," << pcb << "," << ov << "," << st_d << ","
      << cd("io_stalls.memtable_slowdown") << "," << cd("io_stalls.memtable_compaction") << ","
      << cd("io_stalls.level0_slowdown") << "," << cd("io_stalls.level0_numfiles") << ","
      << cd("io_stalls.slowdown_for_pending_compaction_bytes") << "," << cd("io_stalls.stop_for_pending_compaction_bytes") << ","
      << l0f << "," << Gi(db, "rocksdb.estimate-pending-compaction-bytes") << ","
      << Gi(db, "rocksdb.num-running-compactions") << "," << Gi(db, "rocksdb.num-running-flushes") << "," << Gi(db, "rocksdb.num-immutable-mem-table") << ","
      << (crd-pcrd)/1048576 << "," << (cwr-pcwr)/1048576 << "," << (fwr-pfwr)/1048576 << ","
      << (h.count-psrn) << "," << (h.sum-psrs) << "," << h.percentile99 << ","
      << g_mig_export_keys.load() << "," << (g_mig_export_bytes.load()>>20) << ","
      << g_mig_recv_keys.load() << "," << (g_mig_recv_bytes.load()>>20) << ","
      << g_mig_ingest_files.load() << "," << g_mig_relink_files.load() << ","
      << (bch-pbch) << "," << (bcm-pbcm) << "," << (bcdh-pbcdh) << "," << (bcdm-pbcdm) << ","
      << (brd-pbrd)/1048576 << ","
      << (hg.count-pgn) << "," << (hg.sum-pgs) << "," << hg.percentile99 << ","
      << (cu-pcu) << "," << (cs-pcs) << ","
      << (hsk.count-pskn) << "," << (hsk.sum-psks) << "," << hsk.percentile99 << ","
      << (nxt-pnxt) << "," << (itb-pitb)/1048576 << ","
      << (hrd-phrd)/1048576 << "," << (hwr-phwr)/1048576 << ","
      << (wsn-pwsn) << "," << (wsr-pwsr) << "," << (wsp-pwsp) << "," << (wsa-pwsa) << ","
      << (fo-pfo) << "," << (trm>>20) << ","
      << g_wu_blk_tx_bytes.load(std::memory_order_relaxed)/1048576.0 << ","
      << g_wu_blk_rx_bytes.load(std::memory_order_relaxed)/1048576.0 << ","
      << g_wu_tbl_tx_bytes.load(std::memory_order_relaxed)/1048576.0 << ","
      << g_wu_tbl_rx_bytes.load(std::memory_order_relaxed)/1048576.0 << ","
      << g_wu_blk_admitted.load(std::memory_order_relaxed) << ","
      << g_wu_tbl_installed.load(std::memory_order_relaxed) << ","
      << (mbh-pmbh) << "," << (mbr-pmbr) << "," << (mbrb-pmbrb)/1048576.0 << ","
      << (mbm-pmbm) << "," << (bda-pbda) << "," << (bdbi-pbdbi)/1048576.0 << ","
      << ast.slot_bytes_in_use/1048576.0 << "," << ast.fallback_allocs << ","   // [rdma arena]
      << g_wu_sel_accepted.load(std::memory_order_relaxed) << ","                // [sst access stats 2026-10-04]
      << g_wu_sel_skipped.load(std::memory_order_relaxed) << ","
      << g_dbl_get_first_n.load(std::memory_order_relaxed) << "," << g_dbl_get_first_found.load(std::memory_order_relaxed) << ","
      << g_dbl_get_first_found_b.load(std::memory_order_relaxed) << "," << g_dbl_get_first_miss_b.load(std::memory_order_relaxed) << ","
      << g_dbl_get_hop_n.load(std::memory_order_relaxed) << "," << g_dbl_get_hop_found.load(std::memory_order_relaxed) << ","
      << g_dbl_get_hop_found_b.load(std::memory_order_relaxed) << "," << g_dbl_get_hop_miss_b.load(std::memory_order_relaxed) << ","
      << g_dbl_scan_first_n.load(std::memory_order_relaxed) << "," << g_dbl_scan_first_b.load(std::memory_order_relaxed) << ","
      << g_dbl_scan_first_payload.load(std::memory_order_relaxed) << "," << g_dbl_scan_hop_n.load(std::memory_order_relaxed) << ","
      << g_dbl_scan_hop_b.load(std::memory_order_relaxed) << "," << g_dbl_scan_hop_payload.load(std::memory_order_relaxed) << "\n";
    o.flush();
    pcrd = crd; pcwr = cwr; pfwr = fwr; psrn = h.count; psrs = h.sum;
    pbch = bch; pbcm = bcm; pbcdh = bcdh; pbcdm = bcdm; pbrd = brd;
    pgn = hg.count; pgs = hg.sum; pcu = cu; pcs = cs;
    pskn = hsk.count; psks = hsk.sum; pnxt = nxt; pitb = itb;
    phrd = hrd; phwr = hwr;
    pwsn = wsn; pwsr = wsr; pwsp = wsp; pwsa = wsa;
    pfo = fo;
    pmbh = mbh; pmbr = mbr; pmbrb = mbrb;   // [iter-cache]
    pmbm = mbm; pbda = bda; pbdbi = bdbi;   // [iter-cache b]
  }
}

// [BucketLSM Phase 7 — D3.1 serverclient-side] Dynamic L0-bucket split/merge.
// Self-telemetry: each tick scans GetColumnFamilyMetaData, attributes newly-
// appeared L0 files to their bucket (flushed-bytes window W => BT_i = N*F_W/sum,
// paper Eq.1) + records their key midpoints. SPLIT the hottest (BT>split_th)
// bucket that has NO live L0 (boundary = median of its windowed flushed midpoints,
// else geometric mid), MERGE the coldest (BT<=merge_th) into a same-align-group
// neighbor. Never crosses an align-group boundary (migration unit). One change per
// tick + per-bucket cooldown. Engine SetBucketBoundaries re-verifies no live L0
// straddles. Spawned only when l0_bucket_count>1 (G5) => inert on baselines.
static void BucketManager(rocksdb::DB* db, uint64_t ks, uint64_t nmax,
                          uint64_t align_groups, double interval_s,
                          int window_ticks, double split_th, double merge_th,
                          int cooldown_ticks) {
  auto uniform_seed = [&](uint64_t i) {  // ceil(i*ks/nmax) — matches engine BucketOf
    return (uint64_t)(((unsigned __int128)i * ks + (nmax - 1)) / nmax);
  };
  std::set<uint64_t> group_pts;  // align-group split values: a merge must NOT remove these
  for (uint64_t g = 1; g < align_groups; g++)
    group_pts.insert((uint64_t)(((unsigned __int128)g * ks + align_groups - 1) / align_groups));
  std::vector<uint64_t> cur;  // live boundaries mirror (seed = uniform == engine open-time)
  for (uint64_t i = 1; i < nmax; i++) cur.push_back(uniform_seed(i));
  std::map<uint64_t, int> cooldown;          // bucket-lo-key -> ticks remaining
  std::deque<std::map<uint64_t, uint64_t>> win;  // ring: per-tick {lo -> flushed bytes}
  std::map<uint64_t, std::deque<uint64_t>> mids;  // lo -> recent flushed-file midpoints
  std::set<uint64_t> seen;
  auto bkt = [&](uint64_t v) {
    return (size_t)(std::upper_bound(cur.begin(), cur.end(), v) - cur.begin());
  };
  auto blo = [&](size_t b) -> uint64_t { return b == 0 ? 0 : cur[b - 1]; };
  auto bhi = [&](size_t b) -> uint64_t { return b >= cur.size() ? ks : cur[b]; };
  for (;;) {
    std::this_thread::sleep_for(std::chrono::duration<double>(interval_s));
    rocksdb::ColumnFamilyMetaData meta;
    db->GetColumnFamilyMetaData(&meta);
    size_t nb = cur.size() + 1;
    std::vector<int> live(nb, 0);
    std::map<uint64_t, uint64_t> tick;
    for (const auto& L : meta.levels) {
      if (L.level != 0) continue;
      for (const auto& f : L.files) {
        uint64_t lo_v = DecKey(rocksdb::Slice(f.smallestkey));
        uint64_t hi_v = DecKey(rocksdb::Slice(f.largestkey));
        size_t b = bkt(lo_v);
        if (b < nb) live[b]++;
        if (!seen.count(f.file_number)) {  // newly flushed since last scan
          seen.insert(f.file_number);
          uint64_t lo = blo(b);
          tick[lo] += f.size;
          auto& d = mids[lo];
          d.push_back(lo_v / 2 + hi_v / 2);
          if (d.size() > 128) d.pop_front();
        }
      }
    }
    win.push_back(std::move(tick));
    while ((int)win.size() > window_ticks) win.pop_front();
    for (auto& c : cooldown) if (c.second > 0) c.second--;
    std::map<uint64_t, uint64_t> fw;
    uint64_t total = 0;
    for (auto& t : win) for (auto& kv : t) { fw[kv.first] += kv.second; total += kv.second; }
    if (total == 0) continue;
    // BT_i = N * F_W(i) / sum.  Find hottest split & coldest merge eligible buckets.
    int split_b = -1, merge_b = -1;
    double hot = split_th, cold = merge_th;
    for (size_t b = 0; b < nb; b++) {
      uint64_t lo = blo(b);
      double bt = (double)nb * (fw.count(lo) ? fw[lo] : 0) / (double)total;
      bool cd = !cooldown.count(lo) || cooldown[lo] <= 0;
      if (live[b] != 0 || !cd) continue;  // D3.4: only no-live-L0 buckets
      if (bt > hot && nb < nmax) { hot = bt; split_b = (int)b; }
      if (bt <= cold && nb > align_groups) { cold = bt; merge_b = (int)b; }
    }
    std::vector<uint64_t> nxt = cur;
    bool changed = false;
    if (split_b >= 0) {  // SPLIT preferred
      size_t b = split_b;
      uint64_t lo = blo(b), hi = bhi(b), nbnd;
      auto it = mids.find(lo);
      if (it != mids.end() && !it->second.empty()) {
        std::vector<uint64_t> m(it->second.begin(), it->second.end());
        std::sort(m.begin(), m.end());
        nbnd = m[m.size() / 2];
      } else nbnd = lo / 2 + hi / 2;
      if (nbnd > lo && nbnd < hi && !std::binary_search(cur.begin(), cur.end(), nbnd)) {
        nxt.insert(std::upper_bound(nxt.begin(), nxt.end(), nbnd), nbnd);
        changed = true;
        cooldown[lo] = cooldown_ticks;
        cooldown[nbnd] = cooldown_ticks;
      }
    } else if (merge_b >= 0) {  // MERGE coldest into same-group neighbor
      size_t b = merge_b;
      // removable boundary on each side (not an align-group split point):
      int rm = -1;
      if (b > 0 && !group_pts.count(cur[b - 1])) rm = (int)(b - 1);
      else if (b < cur.size() && !group_pts.count(cur[b])) rm = (int)b;
      if (rm >= 0) {
        uint64_t lo = blo(b);
        nxt.erase(nxt.begin() + rm);
        changed = true;
        cooldown[lo] = cooldown_ticks;
      }
    }
    if (changed) {
      auto st = RootDB(db)->SetBucketBoundaries(db->DefaultColumnFamily(), nxt);
      if (st.ok()) {
        cur = nxt;
        std::cerr << "[bucketmgr] " << (split_b >= 0 ? "split" : "merge")
                  << " -> " << (cur.size() + 1) << " buckets\n";
      } else if (!st.IsBusy()) {
        std::cerr << "[bucketmgr] SetBucketBoundaries: " << st.ToString() << "\n";
      }
    }
  }
}

// [relink] Key-Group Aligned SST partitioner now lives IN CaaS-LSM as a registered Customizable
// (rocksdb::NewKeyGroupAlignedPartitionerFactory), so it serializes by name to the remote CSA
// and is applied during remote compaction. Installed only when keygroup_aligned_sst=1 (isolation).

#ifndef MIGAGENT_LIB
int main(int argc, char** argv) {
  std::cerr << "[ft] t3 main epoch_ms=" << FtEpochMs() << " pid=" << getpid() << "\n";   // [ft] restart timeline
  // Every connection is best-effort and may disappear between writes. Ignore
  // SIGPIPE process-wide so a failed warmup (or client) socket becomes a normal
  // write error instead of terminating the shard server.
  std::signal(SIGPIPE, SIG_IGN);
  Config cfg; cfg.Init(argc, argv);  // CLI + --config=FILE (server reads its keys)
  std::string db_path = cfg.Str("db_path", "/tmp/kg_shard");
  g_db_path = db_path;                                 // migration: dst temp SST dir
  // migration ownership identity (plan §2.3): must match userclient router (key→shard).
  g_my_index = cfg.I32("shard_index", 0);
  g_n = cfg.I32("num_shards", 1);
  g_ks = cfg.U64("key_space", 1);
  g_is_hash = (cfg.Str("mode", "keyrange") == "hash");
  int port = cfg.I32("port", 50051);
  g_my_port = port;  // [memtable block 2026-09-24]
  size_t cache_mb = cfg.U64("cache_mb", 0);            // 0 = block cache DISABLED
  size_t write_buffer_mb = cfg.U64("write_buffer_mb", 64);
  g_ft_wal = cfg.I32("wal", 0) != 0;                                   // [ft]
  g_ft_wal_sync = cfg.I32("wal_sync", 1) != 0;
  g_ft_mode = cfg.I32("ft_mode", 0) != 0;                              // [ft]
  g_ft_reclaim = cfg.I32("ft_reclaim", 1);                             // [ft reclaim 2026-11-06] 0 = no source-side reclaim pass
  g_ft_log_root = cfg.Str("ft_log_root", "");
  if (g_ft_mode) std::cerr << "[ft] ft_mode ON: log_root=" << (g_ft_log_root.empty() ? "<none>" : g_ft_log_root) << "\n";
  const std::string ft_wal_dir = cfg.Str("wal_dir", "");
  const std::string ft_db_log_dir = cfg.Str("db_log_dir", "");   // [ft 2026-11-05] engine LOG (info_log) directory; under ROCKSDB_LOCAL_PREFIX = local disk
  const uint64_t ft_wal_size_limit_mb = cfg.U64("wal_size_limit_mb", 8192);
  int max_write_buffer_number = cfg.I32("max_write_buffer_number", 2);
  int max_bg_jobs = cfg.I32("max_bg_jobs", 16);
  int max_subcompactions = cfg.I32("max_subcompactions", 8);
  // [table-cache policy 2026-09-20] max_open_files is MANDATORY and must be FINITE in this
  // project. RocksDB's default (-1) creates the table cache with
  // TableCache::kInfiniteCapacity, which means: nothing is ever evicted, so every opened
  // SST's index block stays pinned in TableReader heap OUTSIDE the block cache budget and
  // grows without bound with the file count; and VersionBuilder::LoadTableHandlers takes its
  // always_load branch, eagerly opening every relinked file inside the cutover. Both regimes
  // existing at once made every cache measurement ambiguous, so -1 is refused outright: the
  // benchmark does not start. The engine refuses it too, on the relink registration entry
  // point (DBImpl::RegisterExternalFilesInPlace).
  int max_open_files = cfg.I32("max_open_files", -1);
  if (max_open_files < 0) {
    std::cerr << "[fatal] max_open_files must be set to a FINITE value "
                 "(--max_open_files=N or experiment.conf). -1 (RocksDB's default) gives the "
                 "table cache infinite capacity: no eviction, unbounded per-file index memory "
                 "outside the block cache budget, and eager preload of every relinked file in "
                 "the cutover. This project excludes that regime.\n";
    return 1;
  }
  // [perfprobe] frontend decomposition sampling (0 = off, byte-identical hot path)
  g_pp_every = cfg.I32("perf_sample", 0);
  std::string perf_csv = cfg.Str("perf_csv", "");
  if (g_pp_every > 0 && !perf_csv.empty()) {
    g_pp_f = fopen(perf_csv.c_str(), "w");
    if (g_pp_f) {
      fprintf(g_pp_f,
              "ts,wall_put_ns,ack_ns,wt_wait_ns,memtable_ns,pre_post_ns,"
              "sched_flush_ns,db_mutex_ns,db_cond_ns,delay_ns,wal_ns\n");
      fflush(g_pp_f);
      fprintf(stderr, "[perfprobe] sampling 1/%d puts -> %s\n", g_pp_every, perf_csv.c_str());
    }
  }
  // [wallstats] full-population PUT wall split (0 = off, byte-identical hot path)
  g_ws_on = cfg.I32("wall_stats", 0);
  if (g_ws_on) fprintf(stderr, "[wallstats] ON: per-PUT read/put/ack wall -> kgstats ws_* columns\n");
  // [getprobe] read-path decomposition sampling (0 = off, byte-identical hot path)
  g_gp_every = cfg.I32("gperf_sample", 0);
  std::string gperf_csv = cfg.Str("gperf_csv", "");
  if (g_gp_every > 0 && !gperf_csv.empty()) {
    g_gp_f = fopen(gperf_csv.c_str(), "w");
    if (g_gp_f) {
      fprintf(g_gp_f,
              "ts,wall_get_ns,resp_ns,snap_ns,memtable_ns,sst_ns,"
              "blk_read_ns,blk_cksum_ns,blk_decomp_ns,db_mutex_ns,db_cond_ns,"
              "bc_hit_cnt,blk_read_cnt,ukey_cmp_cnt,key,blk_read_bytes,found,dbl\n");
      fflush(g_gp_f);
      fprintf(stderr, "[getprobe] sampling 1/%d gets -> %s\n", g_gp_every, gperf_csv.c_str());
    }
  }
  // [scanprobe] SCAN twin of getprobe (0 = off, byte-identical hot path)
  g_sp_every = cfg.I32("sperf_sample", 0);
  std::string sperf_csv = cfg.Str("sperf_csv", "");
  if (g_sp_every > 0 && !sperf_csv.empty()) {
    g_sp_f = fopen(sperf_csv.c_str(), "w");
    if (g_sp_f) {
      fprintf(g_sp_f, "ts,wall_scan_ns,resp_ns,n_keys,bytes,blk_read_ns,blk_cksum_ns,blk_decomp_ns,"
                      "db_mutex_ns,db_cond_ns,bc_hit_cnt,blk_read_cnt,blk_read_bytes,ikey_skipped,lo_key,hi_key,dbl\n");
      fflush(g_sp_f);
      fprintf(stderr, "[scanprobe] sampling 1/%d scans -> %s\n", g_sp_every, sperf_csv.c_str());
    }
  }
  // [iter-cache] key-iteration export fill_cache (1 = stock iterator: victim reads fill the source cache)
  g_mig_iter_fill_cache = cfg.I32("mig_iter_fill_cache", 1);
  g_mig_iter_readahead_mb = cfg.I32("mig_iter_readahead_mb", 0);   // [iter-readahead] 0 = stock (256 KiB auto)
  if (g_mig_iter_readahead_mb > 0)
    fprintf(stderr, "[iter-readahead] ExportIter readahead_size=%d MiB (stock auto-readahead caps at 256 KiB)\n", g_mig_iter_readahead_mb);
  if (!g_mig_iter_fill_cache)
    fprintf(stderr, "[iter-cache] mig_iter_fill_cache=0: ExportIter reads the victim with fill_cache=false (no block-cache inserts)\n");
  // [echo-ablation] diagnostic: serve canned N-byte GETs, engine untouched (0 = off)
  g_echo_get = (uint32_t)cfg.U64("echo_get", 0);
  if (g_echo_get) {
    g_echo_val.assign(g_echo_get, 'x');
    fprintf(stderr, "[echo-ablation] OP_GET serves canned %u-byte value (DB::Get bypassed)\n", g_echo_get);
  }
  int l0_slowdown = cfg.I32("l0_slowdown", 32), l0_stop = cfg.I32("l0_stop", 32);
  // [sst_all pipeline 2026-09-18] XFER_SST_ALL_1W extract/ship pipeline depth. Default 0 = the
  // original serial per-file loop (ExportSstAllOnce off path byte-identical, startup line unchanged).
  g_sst_pipeline_depth = cfg.I32("sst_pipeline_depth", 0);
  // [sst_copy 2026-10-12] --mig_copy_streams=N (1..64), default 1 = the whole export on the single data conn.
  // Read ONLY by ExportSstCopy; a bad value kills the process at startup, not mid-export.
  g_mig_copy_streams = cfg.I32("mig_copy_streams", 1);
  g_mig_iter_streams = cfg.I32("mig_iter_streams", 1);   // [iter streams 2026-10-28]
  if (g_mig_iter_streams < 1 || g_mig_iter_streams > 64) {
    std::cerr << "[fatal] mig_iter_streams=" << g_mig_iter_streams << " outside 1..64\n";
    return 1;
  }
  if (g_mig_iter_streams > 1)
    fprintf(stderr, "[iter-streams] key-iteration export: %d parallel streams on one snapshot (key-range groups, tcp)\n",
            g_mig_iter_streams);
  if (g_mig_copy_streams < 1 || g_mig_copy_streams > 64) {
    std::cerr << "[fatal] mig_copy_streams=" << g_mig_copy_streams << " outside 1..64\n";
    return 1;
  }
  // [sst_copy pipeline 2026-10-16] see g_mig_copy_pipeline. Bad values kill the process at startup.
  g_mig_copy_pipeline = cfg.I32("mig_copy_pipeline", 0);
  g_mig_copy_pipe_writers = cfg.I32("mig_copy_pipe_writers", 1);
  g_mig_copy_pipe_buf_mb = cfg.I32("mig_copy_pipe_buf_mb", 4096);
  g_mig_copy_pipe_readahead = cfg.I32("mig_copy_pipe_readahead", 4);
  if (g_mig_copy_pipeline < 0 || g_mig_copy_pipeline > 1 || g_mig_copy_pipe_writers < 1 || g_mig_copy_pipe_writers > 64 ||
      g_mig_copy_pipe_buf_mb < 64 || g_mig_copy_pipe_buf_mb > 262144 || g_mig_copy_pipe_readahead < 1 ||
      g_mig_copy_pipe_readahead > 64) {
    std::cerr << "[fatal] mig_copy_pipeline=" << g_mig_copy_pipeline << " (0|1) mig_copy_pipe_writers="
              << g_mig_copy_pipe_writers << " (1..64) mig_copy_pipe_buf_mb=" << g_mig_copy_pipe_buf_mb
              << " (64..262144) mig_copy_pipe_readahead=" << g_mig_copy_pipe_readahead << " (1..64)\n";
    return 1;
  }
  if (g_mig_copy_pipeline && g_mig_copy_streams > 1) {
    std::cerr << "[fatal] mig_copy_pipeline=1 is the single-stream pipelined copy; it cannot be combined with "
                 "mig_copy_streams=" << g_mig_copy_streams << "\n";
    return 1;
  }
  // [sst_copy pipeline readers 2026-10-16] see g_mig_copy_pipe_readers. Bad values kill the process at startup.
  g_mig_copy_pipe_readers = cfg.I32("mig_copy_pipe_readers", 1);
  if (g_mig_copy_pipe_readers < 1 || g_mig_copy_pipe_readers > 16) {
    std::cerr << "[fatal] mig_copy_pipe_readers=" << g_mig_copy_pipe_readers << " outside 1..16\n";
    return 1;
  }
  if (g_mig_copy_pipe_readers > 1 && !g_mig_copy_pipeline) {
    std::cerr << "[fatal] mig_copy_pipe_readers=" << g_mig_copy_pipe_readers
              << " feeds the single pipelined stream; it needs mig_copy_pipeline=1\n";
    return 1;
  }
  // [sst_copy L0 dump 2026-10-30] see g_mig_copy_l0. A bad value kills the process at startup.
  g_mig_copy_l0 = cfg.I32("mig_copy_l0", 0);
  if (g_mig_copy_l0 < 0 || g_mig_copy_l0 > 1) {
    std::cerr << "[fatal] mig_copy_l0=" << g_mig_copy_l0 << " (0|1)\n";
    return 1;
  }
  if (g_mig_copy_l0)
    fprintf(stderr, "[sst_copy-l0] SST shipping (sst_copy) registers EVERY shipped file at the destination's L0, one GSN per "
                    "file in ship order; nothing lands at its original level\n");
  // [sst_copy whole 2026-11-04] see g_mig_copy_whole. A bad value, or whole without the L0 dump, kills the process at startup.
  g_mig_copy_whole = cfg.I32("mig_copy_whole", 0);
  if (g_mig_copy_whole < 0 || g_mig_copy_whole > 1) {
    std::cerr << "[fatal] mig_copy_whole=" << g_mig_copy_whole << " (0|1)\n";
    return 1;
  }
  if (g_mig_copy_whole && !g_mig_copy_l0) {
    std::cerr << "[fatal] mig_copy_whole=1 needs mig_copy_l0=1 (a whole straddling file may only land at the dst's L0)\n";
    return 1;
  }
  if (g_mig_copy_whole && g_mig_copy_pipeline) {
    std::cerr << "[fatal] mig_copy_whole=1 ships on N parallel streams (OP 33 + one OP 34); it cannot run with "
                 "mig_copy_pipeline=1 (one stream, per-file register in order)\n";
    return 1;
  }
  if (g_mig_copy_whole)
    fprintf(stderr, "[sst_copy-whole] SST shipping copies EVERY overlapping file whole (no L0 copy-extract, no straddling "
                    "slices) on N parallel streams with no level order, the dst only writes them (OP 33) and registers the "
                    "whole set in one call at the end (OP 34); keys outside the range ride along and the destination's "
                    "OwnershipFilter drops them\n");
  // [copy src reclaim 2026-11-02] see g_copy_src_reclaim. A bad value kills the process at startup.
  g_copy_src_reclaim = cfg.I32("copy_src_reclaim", 0);
  if (g_copy_src_reclaim < 0 || g_copy_src_reclaim > 1) {
    std::cerr << "[fatal] copy_src_reclaim=" << g_copy_src_reclaim << " (0|1)\n";
    return 1;
  }
  if (g_copy_src_reclaim)
    fprintf(stderr, "[copy-reclaim] ON (--copy_src_reclaim=1): after a copy transfer the source deletes the whole SST files inside the "
                    "dropped range (DeleteFilesInRange at SETOWN add=0); relink exports are never touched\n");
  // [live lift-barrier 2026-11-02] see g_live_lift_barrier.
  g_live_lift_barrier = cfg.I32("live_lift_barrier", 0);
  if (g_live_lift_barrier < 0 || g_live_lift_barrier > 1) { std::cerr << "[fatal] live_lift_barrier=" << g_live_lift_barrier << " (0|1)\n"; return 1; }
  if (g_live_lift_barrier)
    fprintf(stderr, "[live-lift-barrier] ON (--live_lift_barrier=1): OP 31 lifts this source's stall triggers before a live barrier; restored at the export request / SETOWN(0)\n");
  // [live dst lift 2026-11-02] see g_live_dst_lift.
  g_live_dst_lift = cfg.I32("live_dst_lift", 0);
  if (g_live_dst_lift < 0 || g_live_dst_lift > 1) { std::cerr << "[fatal] live_dst_lift=" << g_live_dst_lift << " (0|1)\n"; return 1; }
  if (g_live_dst_lift)
    fprintf(stderr, "[live-dst-lift] ON (--live_dst_lift=1): the write-stall triggers are lifted while copied data lands and restored at the flip\n");
  // [relink catch-up 2026-10-30] see g_relink_src_drop_at_setown.
  g_relink_src_drop_at_setown = cfg.I32("relink_src_drop_at_setown", 0);
  if (g_relink_src_drop_at_setown < 0 || g_relink_src_drop_at_setown > 1) { std::cerr << "[fatal] relink_src_drop_at_setown=" << g_relink_src_drop_at_setown << " (0|1)\n"; return 1; }
  if (g_relink_src_drop_at_setown)
    fprintf(stderr, "[relink-src-drop] the in-place relink export keeps the relinked files in the source MANIFEST; SETOWN(0) drops them\n");
  // [double-read copies 2026-10-30] see g_import_dirty_guard.
  g_import_dirty_guard = cfg.I32("import_dirty_guard", 0);
  if (g_import_dirty_guard < 0 || g_import_dirty_guard > 1) { std::cerr << "[fatal] import_dirty_guard=" << g_import_dirty_guard << " (0|1)\n"; return 1; }
  if (g_import_dirty_guard)
    fprintf(stderr, "[import-dirty-guard] client PUTs to an importing key are recorded; copied (key-iteration) versions of a recorded "
                    "key are skipped at the destination\n");
  // [cache policy 2026-09-20] The arm selector is now the authority for whether the per-file
  // table stats ride along in the register RPC; --relink_ship_meta survives only as an explicit
  // override for one-off debugging. Forcing the parse here (rather than at first relink) means an
  // unknown MIG_CACHE_POLICY kills the process at startup, not mid-run.
  g_relink_ship_meta = cfg.I32("relink_ship_meta", MigShipMetaOn() ? 1 : 0);
  // [rename 2026-10-10] --relink_mode=inplace|rename, default from env MIG_RELINK_MODE (run_group forwards
  // it only for rename cells), else inplace. Parsed here so an unknown value, or rename combined with a
  // cache policy whose table-cache stream is keyed by external_path (meta_table|full), kills the process
  // at startup rather than mid-run. The banner below prints relink_mode= as the A/B gate token.
  {
    const char* rm_env = getenv("MIG_RELINK_MODE");
    const std::string rm = cfg.Str("relink_mode", (rm_env != nullptr && *rm_env) ? rm_env : "inplace");
    if (rm == "rename") g_relink_rename = 1;
    else if (rm == "inplace") g_relink_rename = 0;
    else {
      std::cerr << "[fatal] unknown relink_mode=" << rm << " (inplace|rename; --relink_mode or MIG_RELINK_MODE)\n";
      return 1;
    }
    if (g_relink_rename && MigCachePolicyGet() > MIG_CP_META) {
      std::cerr << "[fatal] relink_mode=rename requires MIG_CACHE_POLICY=none|meta (got " << MigCachePolicyName()
                << "): renamed files have no external_path, which keys the table-cache handoff stream\n";
      return 1;
    }
  }
  // [release defer 2026-10-12] --relink_defer_release=0|1, default from env MIG_RELINK_DEFER_RELEASE (run_group
  // forwards it only when set), else 0. Parsed here (anything but 0|1 is fatal) so a typo kills the process at
  // startup, not at the first export; the watchdog MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS (env only, 1..3600000 ms,
  // default 30000) is forced the same way. The banner below prints relink_defer_release= when armed.
  {
    const char* dr_env = getenv("MIG_RELINK_DEFER_RELEASE");
    const std::string dr = cfg.Str("relink_defer_release", (dr_env != nullptr && *dr_env) ? dr_env : "0");
    if (dr == "1") g_relink_defer_release = 1;
    else if (dr == "0") g_relink_defer_release = 0;
    else {
      std::cerr << "[fatal] unknown relink_defer_release=" << dr
                << " (0|1; --relink_defer_release or MIG_RELINK_DEFER_RELEASE)\n";
      return 1;
    }
    g_relink_defer_release_timeout_ms = MigWarmupIntKnob("MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS", 30000, 1, 3600000);
  }
  // [rdma arena 2026-09-23] The arena is created BEFORE the block cache (it is the cache's
  // allocator) and before the banner (the banner is the A/B gate: arena=1 must be provable from
  // srv_s*.log). Region = cache capacity + slack; every 2 MiB is pre-touched inside Create(), so RSS
  // is committed here and the pinned registration below is the fast THP-backed variant
  // (0.030-0.048 s for 3.3 GB, vs 0.6 s with 4 KiB pages). cache_mb=0 has no block cache and
  // therefore nothing to allocate: arena=0 with a note, never fatal, so a cache-less baseline is
  // unaffected by the knob's rdma-derived default.
  // [push src 2026-09-27] Parse MIG_CACHE_PUSH_SRC before the arena default depends on it (unknown
  // value / non-arena value without rdma_push = fatal here). stage copies a whole block into one
  // 64 MiB staging slot, so a block cap above that could never be staged: refuse it at startup.
  const MigCachePushSrc push_src = MigCachePushSrcGet();
  if (push_src == MIG_PS_STAGE && MigCacheMaxEntryBytes() > kRdmaBulkPieceBytes) {
    std::cerr << "[fatal] MIG_CACHE_PUSH_SRC=stage: MIG_CACHE_MAX_ENTRY_MB=" << (MigCacheMaxEntryBytes() >> 20)
              << " exceeds one staging slot (" << (kRdmaBulkPieceBytes >> 20) << " MiB)\n";
    return 1;
  }
  // [recv ring 2026-10-11] Parse MIG_CACHE_RECV_RING_MB here (a bad value, or a transport / push_src
  // the ring cannot serve, is fatal inside the parse). A record must fit one ring slot (pin included,
  // stage is checked above), and the ring IS the persistent recv region, so disabling that is a
  // contradiction. Unset: nothing happens here.
  if (MigCacheRecvRingOn()) {
    if (MigCacheMaxEntryBytes() > kRdmaBulkPieceBytes) {
      std::cerr << "[fatal] MIG_CACHE_RECV_RING_MB=" << MigCacheRecvRingMb() << ": MIG_CACHE_MAX_ENTRY_MB="
                << (MigCacheMaxEntryBytes() >> 20) << " exceeds one ring slot (" << (kRdmaBulkPieceBytes >> 20)
                << " MiB): a record never straddles two pieces\n";
      return 1;
    }
#ifdef HAVE_IBVERBS   // (without verbs the parse above already refused: rdma_push needs HAVE_IBVERBS)
    if (!MigCacheRecvRegionOn()) {
      std::cerr << "[fatal] MIG_CACHE_RECV_RING_MB=" << MigCacheRecvRingMb()
                << " with MIG_CACHE_RECV_REGION=0: the ring is the persistent recv region (unset one of them)\n";
      return 1;
    }
#endif
  }
  const bool arena_requested = MigCacheArenaOn();
  if (arena_requested && cache_mb == 0) {
    std::cerr << "[cache-policy] NOTE: MIG_CACHE_ARENA=1 but --cache_mb=0 (no block cache): "
                 "arena=0\n";
  }
  size_t arena_region_bytes = 0;
  if (arena_requested && cache_mb > 0) {
    arena_region_bytes =
        ((cache_mb * static_cast<size_t>(100 + MigCacheArenaSlackPct())) / 100) << 20;
    std::string aerr;
    g_cache_arena = rdma::PinnedArena::Create(arena_region_bytes, MigCacheArenaHuge(), &aerr);
    if (!g_cache_arena) {
      std::cerr << "[fatal] MIG_CACHE_ARENA=1: PinnedArena::Create(" << (arena_region_bytes >> 20)
                << " MiB, huge=" << (MigCacheArenaHuge() ? 1 : 0) << ") failed: " << aerr << "\n";
      return 1;
    }
  }
#ifdef HAVE_IBVERBS
  // Process-wide verbs device when the block handoff is rdma. Opened here (fatal if it fails: a
  // shard that cannot serve the pull must not silently run the cell cold under the rdma label) on
  // the fabric IP, and the arena is registered pinned on it once, so every per-handoff peer ships
  // that rkey. odp keeps the device without an arena MR: the peer then registers the implicit-ODP
  // MR per handoff as before and Local().rkey is that MR's (the arena rkey would only cover the
  // region, but an odp catalog may carry any heap address).
  std::string rdma_dev_desc;
  uint32_t arena_rkey = 0;
  // [rdma push] rdma_push shares everything here with rdma: the WRITEs read their payload out of
  // the same arena MR (lkey) that the pull exposes for READ (rkey).
  if (MigCacheTransportRdmaAny()) {
    const std::string fabric_ip = FirstFabricIp();
    if (fabric_ip.empty()) {
      std::cerr << "[fatal] MIG_CACHE_TRANSPORT=" << MigCacheTransportName()
                << ": no OMG_FABRIC_PREFIX interface address on this "
                   "host (needed to pick the verbs device at startup)\n";
      return 1;
    }
    std::string derr;
    g_rdma_dev = rdma::RdmaDevice::Open(fabric_ip, &derr);
    if (!g_rdma_dev) {
      std::cerr << "[fatal] MIG_CACHE_TRANSPORT=" << MigCacheTransportName()
                << ": RdmaDevice::Open(" << fabric_ip
                << ") failed: " << derr << "\n";
      return 1;
    }
    rdma_dev_desc = g_rdma_dev->Describe();
    // [push src 2026-09-27] stage/pin: no arena, so "rdma_push needs MIG_CACHE_RDMA_MEMORY=arena"
    // and "arena memory needs the arena" below do not apply and nothing is RegisterArena'd (the
    // default MIG_CACHE_RDMA_MEMORY=arena is simply not consulted). An EXPLICIT odp is refused:
    // stage/pin read the heap through their own staging / per-handoff MRs, never an ODP MR.
    if (MigCachePushSrcArenaFree() && !MigCacheRdmaMemoryArena()) {
      std::cerr << "[fatal] MIG_CACHE_PUSH_SRC=" << MigCachePushSrcName()
                << " with MIG_CACHE_RDMA_MEMORY=odp: stage/pin never read through an ODP MR "
                   "(unset MIG_CACHE_RDMA_MEMORY)\n";
      return 1;
    }
    // [rdma push] the WRITE gather has no prefetch path; over an implicit-ODP heap every block
    // would first-touch-fault in the NIC (~110 us/page) and a 140k-block catalog would outlast the
    // destination's done-read guard. The measured arm is arena-only; refuse the fallback here.
    if (MigCacheTransportRdmaPush() && !MigCacheRdmaMemoryArena()) {
      std::cerr << "[fatal] MIG_CACHE_TRANSPORT=rdma_push needs MIG_CACHE_RDMA_MEMORY=arena "
                   "(the WRITEs gather from the pinned arena; no ODP prefetch path exists)\n";
      return 1;
    }
    if (MigCacheRdmaMemoryArena() && !MigCachePushSrcArenaFree()) {
      if (!g_cache_arena) {
        std::cerr << "[fatal] MIG_CACHE_RDMA_MEMORY=arena needs the arena (MIG_CACHE_ARENA=1 and "
                     "--cache_mb>0); use MIG_CACHE_RDMA_MEMORY=odp for the implicit-ODP fallback\n";
        return 1;
      }
      // [warmup insert] rdma_push: the arena is also the zero-copy landing zone for the peer's
      // WRITEs (REMOTE_WRITE); the pull/bulk arms keep it remotely read-only.
      if (!g_rdma_dev->RegisterArena(g_cache_arena->base(), g_cache_arena->size(), &derr,
                                     /*remote_write=*/MigCacheTransportRdmaPush())) {
        std::cerr << "[fatal] MIG_CACHE_RDMA_MEMORY=arena: RegisterArena("
                  << (g_cache_arena->size() >> 20) << " MiB) failed: " << derr
                  << " (memlock limit? RegisterArena raises RLIMIT_MEMLOCK up to the hard limit "
                     "first; node 54's soft limit was 7.8 GiB on 2026-09-23)\n";
        return 1;
      }
      arena_rkey = g_rdma_dev->arena_rkey();
    }
    // [recv region] destination side of rdma_push / bulk: allocate + pre-touch + register ONCE
    // here, outside every timed handoff (see RdmaRecvRegion). Sized like the arena.
    // [memtable block 2026-09-24] U3: with zero-copy gather (MIG_WARMUP_ZERO_COPY=1, the default)
    // the push lands in arena slots (mode-2 grant) and never touches this region, so pinning it is
    // dead weight -- and node 54's 7.8 GiB hard memlock must also hold the memtable pool below.
    // Created only when a transport can actually use it: rdma_push with MIG_WARMUP_ZERO_COPY=0
    // (mode-0 region grant) or bulk (always stages here).
    // [push src 2026-09-27] ... or rdma_push WITHOUT an arena (MIG_CACHE_PUSH_SRC=stage|pin: grant
    // mode 0 is the only grant there, whatever MIG_WARMUP_ZERO_COPY says). This region is a plain
    // receive buffer, not the block cache (blocks are copied out of it into ordinary cache memory).
    // Sized from the arena when one exists (unchanged), else min(cache_mb, MIG_BLOCK_CACHE_MAX_TOTAL_MB):
    // stage/pin offsets are dense (region = catalog payload), a source's payload is bounded by its
    // own cache, and this side rejects any catalog above the stream ceiling -- so a bigger region is
    // never touched (a big-cache destination, the mixgraph cell's 32 GiB s0, would otherwise
    // pre-touch + pin 32+ GiB at startup). A catalog that does not fit takes the per-handoff
    // (ad-hoc) region, which is correct, only slower. cache_mb == 0: no region, a note.
    const bool recv_wanted =
        MigCacheRecvRegionOn() &&
        ((MigCacheTransportRdmaPush() && (!g_cache_arena || !MigWarmupZeroCopy())) ||
         MigCacheRdmaModeBulk());
    // [recv ring 2026-10-11] MIG_CACHE_RECV_RING_MB=N: the region IS the N MiB ring, whatever the cache
    // size or MIG_BLOCK_CACHE_MAX_TOTAL_MB (the payload streams through it; stage|pin never have an
    // arena, so the arena branch below cannot apply). cache_mb == 0 keeps today's no-region note.
    const size_t recv_len =
        !recv_wanted ? 0
        : (MigCacheRecvRingOn() && cache_mb > 0) ? (MigCacheRecvRingMb() << 20)
        : g_cache_arena ? g_cache_arena->size()
                        : std::min<size_t>(static_cast<size_t>(cache_mb) << 20,
                                           static_cast<size_t>(MigBlockCacheMaxTotalBytes()));
    if (recv_wanted && recv_len == 0) {
      std::cerr << "[cache-policy] NOTE: MIG_CACHE_PUSH_SRC=" << MigCachePushSrcName()
                << " but --cache_mb=0 (no block cache): no recv region\n";
    } else if (recv_wanted) {
      const size_t len = recv_len;
      const auto t0 = std::chrono::steady_clock::now();
      void* p = AllocRdmaRegion(len);
      if (p != nullptr) memset(p, 0, len);   // fault + zero now, never under the NIC in a handoff
      const auto t1 = std::chrono::steady_clock::now();
      uint32_t lk = 0, rk = 0;
      if (p == nullptr || !g_rdma_dev->RegisterRecvRegion(p, len, &lk, &rk, &derr)) {
        std::cerr << "[fatal] recv region (" << (len >> 20) << " MiB): "
                  << (p ? "RegisterRecvRegion: " + derr : std::string("allocation failed"))
                  << " (arena + recv region must fit the hard RLIMIT_MEMLOCK; "
                     "MIG_CACHE_RECV_REGION=0 keeps the ad-hoc per-handoff path)\n";
        return 1;
      }
      g_rdma_recv.base = p;
      g_rdma_recv.len = len;
      g_rdma_recv.lkey = lk;
      g_rdma_recv.rkey = rk;
      g_rdma_recv.touch_secs = std::chrono::duration<double>(t1 - t0).count();
      g_rdma_recv.reg_secs =
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
    }
    // [push src 2026-09-27] (A) stage: the source's staging region (PushStageRegion), allocated +
    // pre-touched + registered ONCE here, outside every timed handoff, on every CN of the arm (each
    // may be a source). Local access only (the peer never writes into it). Fatal on failure: the
    // stage arm must not run without it. Pinned before the memtable pool so its budget counts it.
    if (push_src == MIG_PS_STAGE) {
      const size_t len = static_cast<size_t>(kPushStagePieces) * kRdmaBulkPieceBytes;
      const auto t0 = std::chrono::steady_clock::now();
      void* p = AllocRdmaRegion(len);
      if (p != nullptr) memset(p, 0, len);   // fault + zero now, never inside a handoff's memcpy
      const auto t1 = std::chrono::steady_clock::now();
      uint32_t lk = 0, rk = 0;
      if (p == nullptr ||
          !g_rdma_dev->RegisterExtraRegion(p, len, /*remote_write=*/false, &lk, &rk, &derr)) {
        std::cerr << "[fatal] MIG_CACHE_PUSH_SRC=stage: staging region (" << (len >> 20) << " MiB): "
                  << (p ? "RegisterExtraRegion: " + derr : std::string("allocation failed"))
                  << " (recv region + staging region + memtable pool must fit the hard "
                     "RLIMIT_MEMLOCK)\n";
        return 1;
      }
      g_push_stage.base = static_cast<char*>(p);
      g_push_stage.len = len;
      g_push_stage.lkey = lk;
      g_push_stage.touch_secs = std::chrono::duration<double>(t1 - t0).count();
      g_push_stage.reg_secs =
          std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
    }
  }
  // [memtable block 2026-09-24] The landing/staging pool needs the verbs device even under
  // MIG_CACHE_TRANSPORT=tcp (the block-cache transport is a separate plane -- opening the device
  // here registers no arena MR and builds no OP 20 peer, so every OP 20 path is untouched, U4).
  // No verbs device = non-fatal: the node runs without a pool; under MIG_MEMTABLE_TRANSPORT=rdma
  // every relink export that reaches its memtable slice then ABORTS loudly (U1), under tcp the dst
  // lands in ad-hoc buffers. [T1 2026-09-24] A pool that could not be REGISTERED is a different
  // thing (the device is there, the memlock budget is not): loud, and fatal when this server is
  // configured for relink (keygroup_aligned_sst != 0) under transport rdma, since every relink
  // would abort later anyway. Slot-count default = memlock budget: 2, or 1 when a persistent recv
  // region is pinned together with the arena, then shrunk so arena + recv region + pool <= hard
  // RLIMIT_MEMLOCK - 256 MiB; an explicit MIG_MEMTABLE_POOL_SLOTS always wins (and fails loudly if
  // it does not fit).
  // [push src 2026-09-27] + the stage source's staging region (256 MiB, push_stage= on the budget line):
  // node 54 (hard 7.8 GiB) then holds recv 2.5 GiB + staging 0.25 GiB + the pool. The pin source's
  // per-handoff heap spans are NOT budgeted here (their size is only known per handoff): they get
  // what remains of the hard limit, and a span that does not fit fails its handoff loudly.
  // [push src 2026-09-27] The 1-slot default exists because the arena AND a recv region together
  // crowd node 54's 7.8 GiB (2.5 + 2.5 GiB before the pool). stage/pin have no arena but DO pin the
  // recv region on every CN (mode 0 is their only grant), so 'recv pinned -> 1' alone would give
  // them 1 slot -- also on the source s0 (node 53, unlimited, budget block skipped) -- while 'none'
  // and the zero-copy push arm run 2. That is a relink resource the A/B does not vary on purpose,
  // and with 1 slot relink k+1 ABORTs ('staging pool busy') whenever relink k's OP 24 is not back
  // within the ~5 s plan gap (acks of 0.7-6.4 s were measured). Without an arena, recv 2.5 GiB +
  // staging 0.25 GiB + 2 x 1.25 GiB slots fit node 54 (fit=3, pin: fit=4), so the default stays 2 and
  // the budget arithmetic below still shrinks it where they do not. Arena arms: unchanged (bulk and
  // push zero_copy=0 always have the arena, the only way recv was pinned before this knob).
  // Price: a pin SOURCE on node 54 then has ~2.8 GiB (not ~4 GiB) of the hard limit left for its
  // per-handoff heap spans; the YCSB-C cell's only source is s0 on 53. MIG_MEMTABLE_POOL_SLOTS=1
  // hands that slot's 1.25 GiB back to a pin source on 54.
  {
    std::string pool_note;
    bool pool_reg_failed = false;
    if (!g_rdma_dev) {
      const std::string fabric_ip = FirstFabricIp();
      std::string oerr;
      if (fabric_ip.empty()) {
        pool_note = "no OMG_FABRIC_PREFIX interface address on this host";
      } else if (!(g_rdma_dev = rdma::RdmaDevice::Open(fabric_ip, &oerr))) {
        pool_note = "RdmaDevice::Open(" + fabric_ip + "): " + oerr;
      } else {
        rdma_dev_desc = g_rdma_dev->Describe();
      }
    }
    if (g_rdma_dev) {
      const size_t pool_mb = MigMemTablePoolMb(write_buffer_mb);
      const int slots_knob = MigMemTablePoolSlotsKnob();   // 0 = unset
      const bool recv_pinned = g_rdma_recv.base != nullptr;
      int slots = slots_knob > 0 ? slots_knob : ((recv_pinned && g_cache_arena) ? 1 : 2);
      {
        struct rlimit rl{};
        if (getrlimit(RLIMIT_MEMLOCK, &rl) == 0 && rl.rlim_max != RLIM_INFINITY) {
          const uint64_t hard = static_cast<uint64_t>(rl.rlim_max);
          const uint64_t arena = g_rdma_dev->has_arena() && g_cache_arena ? g_cache_arena->size() : 0;
          const uint64_t recv = static_cast<uint64_t>(g_rdma_recv.len);
          const uint64_t stage = static_cast<uint64_t>(g_push_stage.len);   // [push src 2026-09-27]
          const uint64_t reserve = 256ull << 20;
          const uint64_t slot_bytes = MemTableSlotBytes(pool_mb);
          const uint64_t pinned = arena + recv + stage + reserve;
          const uint64_t avail = hard > pinned ? hard - pinned : 0;
          const int fit = static_cast<int>(std::min<uint64_t>(avail / slot_bytes, 16));
          const int before = slots;
          // Only the DEFAULT shrinks; an explicit knob is honored and, if it does not fit, the
          // registration below fails loudly. Below one slot: keep 1, the registration says why.
          if (slots_knob == 0) slots = fit >= 1 ? std::min(slots, fit) : 1;
          fprintf(stderr, "[memtable-block] pool budget: hard=%lluMiB arena=%lluMiB recv=%lluMiB "
                          "push_stage=%lluMiB reserve=256MiB slot=%lluMiB fit=%d %s=%d -> slots=%d\n",
                  (unsigned long long)(hard >> 20), (unsigned long long)(arena >> 20),
                  (unsigned long long)(recv >> 20), (unsigned long long)(stage >> 20),
                  (unsigned long long)(slot_bytes >> 20), fit,
                  slots_knob == 0 ? "default" : "explicit", before, slots);
        }
      }
      std::string perr;
      if (!MemTablePoolCreate(slots, pool_mb, &perr)) {
        pool_note = perr;
        pool_reg_failed = true;
      }
    }
    if (!pool_note.empty()) {
      const bool relink_cfg = cfg.I32("keygroup_aligned_sst", 0) != 0;
      std::cerr << "[memtable-block] pool ABSENT" << (pool_reg_failed ? " (registration failed)" : "")
                << ": " << pool_note
                << (MigMemTableTransportTcp()
                        ? " (MIG_MEMTABLE_TRANSPORT=tcp: the dst lands blocks in ad-hoc buffers)"
                        : " (every relink export on this node will ABORT at its memtable slice)")
                << "\n";
      if (pool_reg_failed && relink_cfg && !MigMemTableTransportTcp()) {
        std::cerr << "[fatal] memtable landing pool registration failed on a relink-configured "
                     "server (keygroup_aligned_sst=1, MIG_MEMTABLE_TRANSPORT=rdma): every relink "
                     "would abort at its memtable slice -- fix the memlock budget "
                     "(MIG_MEMTABLE_POOL_SLOTS / MIG_MEMTABLE_POOL_MB / arena / recv region) first\n";
        return 1;
      }
    }
  }
  // [copy rdma 2026-09-24] Pinned landing ring for the copy-based baselines (SST pieces + KV batches;
  // the src staging lives in the same region, so every CN under MIG_COPY_TRANSPORT=rdma gets one --
  // the harness forwards the knob to both CN launch lines). Created only under rdma. Budget = the
  // memtable pool's rule: hard RLIMIT_MEMLOCK - (arena + recv region + pool + 256 MiB reserve); the
  // DEFAULT geometry shrinks (sst 8 -> 4 -> 2 with inflight following, then kv 64 -> 32 -> 16 -> 8);
  // an explicit knob never shrinks and fails loudly at the registration.
  if (MigCopyTransportRdma()) {
    if (!g_rdma_dev) {
      const std::string fabric_ip = FirstFabricIp();
      std::cerr << "[fatal] MIG_COPY_TRANSPORT=rdma: no verbs device on this host ("
                << (fabric_ip.empty() ? std::string("no OMG_FABRIC_PREFIX interface address")
                                      : "RdmaDevice::Open(" + fabric_ip + ") failed, see the pool line above")
                << ")\n";
      return 1;
    }
    auto knob_set = [](const char* n) { const char* e = getenv(n); return e != nullptr && *e != '\0'; };
    const bool sst_expl = knob_set("MIG_COPY_RDMA_SST_SLOTS");
    const bool inf_expl = knob_set("MIG_COPY_RDMA_SST_INFLIGHT");
    const bool kv_expl = knob_set("MIG_COPY_RDMA_KV_SLOTS");
    int sst_slots = MigCopyRdmaSstSlots(), inflight = MigCopyRdmaSstInflight(), kv_slots = MigCopyRdmaKvSlots();
    const size_t kv_slot = static_cast<size_t>(MigCopyRdmaKvSlotKb()) << 10;
    if (inflight > sst_slots || inflight > kRdmaPushWindow) {
      std::cerr << "[fatal] MIG_COPY_RDMA_SST_INFLIGHT=" << inflight
                << " must be <= MIG_COPY_RDMA_SST_SLOTS (" << sst_slots << ") and <= " << kRdmaPushWindow << "\n";
      return 1;
    }
    const int b_sst = sst_slots, b_inf = inflight, b_kv = kv_slots;
    struct rlimit rl{};
    const bool finite = getrlimit(RLIMIT_MEMLOCK, &rl) == 0 && rl.rlim_max != RLIM_INFINITY;
    uint64_t hard = 0, arena = 0, recv = 0, pool = 0, avail = 0;
    const uint64_t stage = static_cast<uint64_t>(g_push_stage.len);   // [push src 2026-09-27] staging region
    if (finite) {
      hard = static_cast<uint64_t>(rl.rlim_max);
      arena = g_rdma_dev->has_arena() && g_cache_arena ? g_cache_arena->size() : 0;
      recv = static_cast<uint64_t>(g_rdma_recv.len);
      pool = static_cast<uint64_t>(g_memtable_pool.slot_bytes) * g_memtable_pool.slots.size();
      const uint64_t pinned = arena + recv + pool + stage + (256ull << 20);
      avail = hard > pinned ? hard - pinned : 0;
      auto fits = [&]() { return CopyRdmaRingBytes(sst_slots, inflight, kv_slots, kv_slot) <= avail; };
      if (!sst_expl) {
        const int floor_sst = inf_expl ? std::max(2, inflight) : 2;
        while (!fits() && sst_slots / 2 >= floor_sst) {
          sst_slots /= 2;
          if (!inf_expl) inflight = std::min(inflight, sst_slots);
        }
      }
      if (!kv_expl) while (!fits() && kv_slots / 2 >= 8) kv_slots /= 2;
    }
    const size_t ring = CopyRdmaRingBytes(sst_slots, inflight, kv_slots, kv_slot);
    const std::string hard_s = finite ? std::to_string(hard >> 20) + "MiB" : std::string("unlimited");
    fprintf(stderr, "[copy-rdma] ring budget: hard=%s arena=%lluMiB recv=%lluMiB pool=%lluMiB push_stage=%lluMiB "
                    "reserve=256MiB "
                    "ring=%zuMiB (sst %dx64MB + kv %dx%zuKB + stage %dx64MB + 1) fit=%d "
                    "requested sst=%d%s inflight=%d%s kv=%d%s -> sst_slots=%d inflight=%d kv_slots=%d\n",
            hard_s.c_str(), (unsigned long long)(arena >> 20), (unsigned long long)(recv >> 20),
            (unsigned long long)(pool >> 20), (unsigned long long)(stage >> 20), ring >> 20, sst_slots, kv_slots, kv_slot >> 10, inflight,
            finite ? (ring <= avail ? 1 : 0) : 1, b_sst, sst_expl ? "(explicit)" : "", b_inf,
            inf_expl ? "(explicit)" : "", b_kv, kv_expl ? "(explicit)" : "", sst_slots, inflight, kv_slots);
    std::string rerr;
    if (!CopyRdmaRingCreate(sst_slots, inflight, kv_slots, kv_slot, &rerr)) {
      std::cerr << "[fatal] copy ring (" << (ring >> 20) << " MiB): " << rerr
                << " (arena + recv region + memtable pool + ring must fit the hard RLIMIT_MEMLOCK; shrink "
                   "MIG_COPY_RDMA_SST_SLOTS / MIG_COPY_RDMA_KV_SLOTS / MIG_MEMTABLE_POOL_SLOTS)\n";
      return 1;
    }
  }
#endif
  // [memtable block 2026-09-24] src-side pending-entry reaper (both builds: tcp pending entries
  // have no slot but still expire; touches only the registry, never the DB).
  MemTablePendingReaperStart();
  // [warmup insert] background idle-core sampler so no handoff pays the 100 ms sample inline.
  if (MigWarmupOn()) StartIdleCoreSampler();
  std::cerr << "[cache-policy] MIG_CACHE_POLICY=" << MigCachePolicyName()
            << "  (ship_meta=" << (g_relink_ship_meta > 0 ? 1 : 0)
            << " block_cache_handoff=" << (MigWarmupOn() ? 1 : 0)
            << " block_transport=" << MigCacheTransportName()  // [rdma pull] forces the parse at startup
            << " rdma_built=" << MigRdmaBuilt()
            << " table_cache_handoff=" << (MigTableWarmupOn() ? 1 : 0)
            << " max_entry_mb=" << (MigCacheMaxEntryBytes() >> 20)
            << " block_max_total_mb="
            << (MigBlockCacheMaxTotalBytes() >> 20)
            << " block_max_entries=" << MigBlockCacheMaxEntries()
            << " table_max_total_mb="
            << (MigTableCacheMaxTotalBytes() >> 20)
            << " io_timeout_s=" << MigCacheIoTimeoutSeconds()
            << " total_timeout_s=" << MigCacheTotalTimeoutSeconds()
            << " max_pending=" << MigCacheMaxPendingJobs()
            << " level_ordered_table_cache="
            << (MigTableWarmupOn() ? 1 : 0) << ")"
            // [rdma arena] A/B gate tokens: "arena=1" (allocator in place) and, for rdma, the
            // device + the rkey the catalog will ship (0x0 = odp fallback, no arena MR).
            << " arena=" << (g_cache_arena ? 1 : 0);
  if (g_cache_arena) {
    std::cerr << " region_mb=" << (g_cache_arena->size() >> 20)
              << " huge=" << (MigCacheArenaHuge() ? 1 : 0)
              << " slack_pct=" << MigCacheArenaSlackPct();
  }
  // [push src 2026-09-27] gate token, every transport: the parsed MIG_CACHE_PUSH_SRC (arena|stage|pin).
  std::cerr << " push_src=" << MigCachePushSrcName();
  // [sst access stats 2026-10-04] gate token + forces the MIG_CACHE_SELECT parse (an invalid
  // combination is fatal here, before any migration runs).
  std::cerr << " select=" << MigCacheSelectName();
  // [rename 2026-10-10] A/B gate token (run_group's rename gate greps 'relink_mode=rename' on both CNs);
  // placed after the '(ship_meta=...)' group so run/ycsb_c_hotspot_cache_ab.sh's banner grep is untouched.
  std::cerr << " relink_mode=" << (g_relink_rename ? "rename" : "inplace");
  // [release defer 2026-10-12] A/B gate token, printed ONLY when armed (the default banner stays byte-identical,
  // like sst_pipeline_depth / recv_ring): the deferred unpin + its watchdog as parsed, so srv_s<src>.log alone
  // proves which release path the cell ran (the per-export proof is '[export RELEASE] release=').
  if (g_relink_defer_release)
    std::cerr << " relink_defer_release=1 relink_defer_release_timeout_ms=" << g_relink_defer_release_timeout_ms;
  // [sst access stats 2026-10-04] The engine's per-SST foreground hit/miss counters are off by default
  // (exact per-file counters would make every reader thread of a hot SST bounce one cache line); only
  // a select=file node needs them -- as SOURCE for its relinked files' rates and as DESTINATION for
  // its own -- so they are switched on here, before the DB opens, and select=off runs exactly as before.
  rocksdb::SetSstAccessStatsCounting(MigCacheSelectOn());
  // [block hit count 2026-10-06] select=block: the engine's per-ENTRY block-cache hit counters (one
  // increment under the shard mutex a hit already holds, one clock read per insert), off otherwise.
  rocksdb::SetBlockCacheHitCounting(MigCacheSelectBlock() || MigCacheSelectAge());
  // [warmup insert 2026-09-23] gate token for the destination insertion policy (forces the parse
  // of the six MIG_WARMUP_* knobs at startup; high_budget_ms is appended only when set).
  if (MigWarmupOn()) {
    std::cerr << " warmup_insert=threads_high:" << MigWarmupThreadsName(MigWarmupInsertThreads())
              << ",bottom:" << MigWarmupThreadsName(MigWarmupBottomThreads())
              << ",reserve:" << MigWarmupReserveCores()
              << ",bottom_budget_ms:" << MigWarmupBottomBudgetMs()
              << ",zero_copy:" << (MigWarmupZeroCopy() ? 1 : 0)
              << ",gather_max:" << MigWarmupGatherMax()          // [push gather 2026-09-23]
              << ",max_threads:" << MigWarmupMaxThreads();
    if (MigWarmupHighBudgetMs() > 0) std::cerr << ",high_budget_ms:" << MigWarmupHighBudgetMs();
  }
#ifdef HAVE_IBVERBS
  if (MigCacheTransportRdmaAny()) {
    char rk[32];
    snprintf(rk, sizeof(rk), "0x%x", static_cast<unsigned>(arena_rkey));
    // [push src 2026-09-27] rdma_memory=none for stage/pin (no arena MR, no ODP MR), as on their src line.
    std::cerr << " rdma_memory=" << (MigCachePushSrcArenaFree() ? "none" : MigCacheRdmaMemoryName())
              << " rdma_dev=" << rdma_dev_desc
              << " arena_rkey=" << rk
              // [rdma bulk] gate token (forces the parse: bulk under tcp/rdma_push/odp is fatal
              // here rather than at the first handoff)
              << " rdma_mode=" << MigCacheRdmaModeName();
    if (g_rdma_recv.base != nullptr) {
      char rr[96];
      snprintf(rr, sizeof(rr), " recv_region_mb=%zu recv_touch=%.3fs recv_reg=%.3fs",
               g_rdma_recv.len >> 20, g_rdma_recv.touch_secs, g_rdma_recv.reg_secs);
      std::cerr << rr;
      // [recv ring 2026-10-11] gate token, ring mode only: the region above is the N MiB ring
      if (MigCacheRecvRingOn()) {
        std::cerr << " recv_ring=1 recv_ring_slots=" << (g_rdma_recv.len / kRdmaBulkPieceBytes);
      }
    }
    if (g_push_stage.base != nullptr) {   // [push src 2026-09-27] stage: the staging region
      char sr[96];
      snprintf(sr, sizeof(sr), " stage_mb=%zu stage_touch=%.3fs stage_reg=%.3fs",
               g_push_stage.len >> 20, g_push_stage.touch_secs, g_push_stage.reg_secs);
      std::cerr << sr;
    }
  }
  // [memtable block 2026-09-24] transport-independent gate token: the relink memtable slice's
  // transport + landing pool (forces the parse of the six MIG_MEMTABLE_* knobs at startup).
  // memtable_handoff=rdma|tcp pool=<slots>x<MB>MB ... | memtable_handoff=tcp pool=absent (tcp still
  // works: ad-hoc landing) | memtable_handoff=absent (rdma and no pool: every relink aborts).
  if (!g_memtable_pool.slots.empty()) {
    char pt[112];
    snprintf(pt, sizeof(pt), " memtable_handoff=%s pool=%zux%zuMB verify=%d request_flush=%d",
             MigMemTableTransportName(), g_memtable_pool.slots.size(),
             g_memtable_pool.data_bytes >> 20, MigMemTableVerify() ? 1 : 0,
             MigMemTableRequestFlush() ? 1 : 0);
    std::cerr << pt;
    snprintf(pt, sizeof(pt), " flush_timeout_s=%d pool_touch=%.3fs pool_reg=%.3fs",
             MigMemTableFlushTimeoutS(), g_memtable_pool.touch_secs, g_memtable_pool.reg_secs);
    std::cerr << pt;
  } else if (MigMemTableTransportTcp()) {
    std::cerr << " memtable_handoff=" << MigMemTableTransportName() << " pool=absent verify="
              << (MigMemTableVerify() ? 1 : 0)
              << " request_flush=" << (MigMemTableRequestFlush() ? 1 : 0)
              << " flush_timeout_s=" << MigMemTableFlushTimeoutS();
  } else {
    std::cerr << " memtable_handoff=absent";
  }
#else
  if (MigMemTableTransportTcp()) {   // [T6] tcp needs no verbs: the dst lands in ad-hoc buffers
    std::cerr << " memtable_handoff=" << MigMemTableTransportName() << " pool=absent verify="
              << (MigMemTableVerify() ? 1 : 0)
              << " request_flush=" << (MigMemTableRequestFlush() ? 1 : 0)
              << " flush_timeout_s=" << MigMemTableFlushTimeoutS();
  } else {
    std::cerr << " memtable_handoff=absent";   // rdma_built=0 says why
  }
#endif
  std::cerr << " memtable_build_threads=" << MigMemTableBuildThreads();
  // [copy rdma 2026-09-24] gate token for the copy-based baselines' data path (forces the parse:
  // rdma on a build without verbs is fatal HERE, at startup, in both builds).
  std::cerr << " copy_transport=" << MigCopyTransportName();
#ifdef HAVE_IBVERBS
  if (MigCopyTransportRdma()) {
    char ct[192];
    snprintf(ct, sizeof(ct), " copy_ring=sst:%ux%uMB,kv:%ux%uKB inflight=%d verify=%d ring_touch=%.3fs ring_reg=%.3fs",
             static_cast<unsigned>(g_copy_ring.sst_slots), g_copy_ring.sst_slot_bytes >> 20,
             static_cast<unsigned>(g_copy_ring.kv_slots), g_copy_ring.kv_slot_bytes >> 10,
             g_copy_ring.stage_slots, MigCopyRdmaVerify() ? 1 : 0, g_copy_ring.touch_secs, g_copy_ring.reg_secs);
    std::cerr << ct;
  }
#endif
  std::cerr << "\n";
  // [stopgo §26] service-pause gate (OP_PAUSE/OP_RESUME). Default 0: the foreground path pays one
  // plain bool test per op and the opcodes answer st=1 (refused) — live/baseline bit-identical.
  g_stopgo_enabled = cfg.I32("stopgo", 0) != 0;
  // [stopgo scope §26.5] all (default) = PUT/SCAN/GET pend; write = PUT only, reads keep serving.
  // Only consulted when the gate is armed, so live/baseline runs stay bit-identical.
  { std::string sc = cfg.Str("stopgo_scope", "all");
    if (sc != "all" && sc != "write") { std::cerr << "unknown --stopgo_scope=" << sc << " (all|write)\n"; return 1; }
    g_stopgo_gate_reads = (sc == "all"); }
  g_stopgo_lift_stall = g_stopgo_enabled && cfg.I32("stopgo_lift_stall", 0) != 0;   // [lift-stall 2026-10-22]
  if (g_stopgo_lift_stall) std::cerr << "[stopgo] lift-stall ON: OP_PAUSE lifts the write-stall triggers for writers still in-flight after " << kLiftGraceMs << " ms\n";
  if (g_stopgo_enabled)
    std::cerr << "[stopgo] pause gate ARMED (--stopgo=1, scope=" << (g_stopgo_gate_reads ? "all: PUT/SCAN/GET pend" : "write: PUT pends, GET/SCAN served") << ")\n";
  // [rename fix 2026-10-11] --relink_mode=rename needs the stop-and-go gate with scope=all on THIS
  // server (run/run_group.sh and relink/smoke_relink.sh enforce it from the outside; a manual launch
  // could not): the src physically loses the renamed files inside the export and the dst is
  // read-gated until SETOWN(1), so a GET/SCAN served inside the window reads a hole. Fatal at
  // startup, never mid-run; sits here because the stopgo flags are parsed only now. inplace never enters.
  if (g_relink_rename && (!g_stopgo_enabled || !g_stopgo_gate_reads)) {
    std::cerr << "[fatal] relink_mode=rename requires --stopgo=1 --stopgo_scope=all (got stopgo="
              << (g_stopgo_enabled ? 1 : 0) << " scope=" << (g_stopgo_gate_reads ? "all" : "write")
              << "): reads to the moved range must pend for the whole window\n";
    return 1;
  }

  rocksdb::Options opt;
  opt.create_if_missing = true;
  opt.write_buffer_size = write_buffer_mb << 20;
  opt.max_write_buffer_number = max_write_buffer_number;
  opt.max_background_jobs = max_bg_jobs;
  opt.max_subcompactions = max_subcompactions;
  if (!ft_db_log_dir.empty()) { opt.db_log_dir = ft_db_log_dir; std::cerr << "[ft] engine LOG dir=" << ft_db_log_dir << "\n"; }   // [ft 2026-11-05]
  if (g_ft_wal) {   // [ft 2026-11-04]
    if (!ft_wal_dir.empty()) opt.wal_dir = ft_wal_dir;
    opt.WAL_ttl_seconds = 0;
    opt.WAL_size_limit_MB = ft_wal_size_limit_mb;   // obsolete WALs are archived, trimmed by size every 10 min
    std::cerr << "[ft] WAL ON: wal_dir=" << (opt.wal_dir.empty() ? db_path : opt.wal_dir) << " sync=" << g_ft_wal_sync
              << " archive_limit_mb=" << ft_wal_size_limit_mb << " local_prefix="
              << (std::getenv("ROCKSDB_LOCAL_PREFIX") ? std::getenv("ROCKSDB_LOCAL_PREFIX") : "<unset>") << "\n";
  }
  // [table-cache policy] Validated above: always finite, never -1. This is the table cache
  // CAPACITY IN FILES (db_impl.cc: capacity = max_open_files - 10), i.e. how many SSTs may have
  // an open TableReader — and therefore how much per-file index memory the node holds, since
  // cache_index_and_filter_blocks=false keeps index blocks in TableReader heap. It is NOT
  // max_file_opening_threads, which is only the parallelism of opening.
  opt.max_open_files = max_open_files;
  // small level base + file size => LSM fills many levels (→L3) with less data,
  // so a moderate working-set still exercises deep compaction / multi-level reads.
  opt.max_bytes_for_level_base = cfg.U64("max_bytes_for_level_base_mb", 16) << 20;
  opt.target_file_size_base = cfg.U64("target_file_size_mb", 8) << 20;
  opt.level0_slowdown_writes_trigger = l0_slowdown;
  opt.level0_stop_writes_trigger = l0_stop;
  // [io] Compaction-input readahead (compaction_readahead_mb, default 2MB; 0 = off).
  // env_hdfs has no OS readahead: every block read is one synchronous hdfsPread, so
  // block-by-block (~4KB) compaction reads queue behind the 128 scan threads' preads
  // on the shared DataNodes (0807_1 measured: comp read 2.6-4MB/s vs 640MB/s idle
  // link, mean pread 21-40ms = pure queueing). >0 routes compaction input through
  // FilePrefetchBuffer (block_prefetcher kCompaction branch) = one big pread per 2MB.
  // Applied to ALL groups equally (engine-level, not a relink feature).
  opt.compaction_readahead_size = cfg.U64("compaction_readahead_mb", 2) << 20;
  std::cerr << "[io] compaction_readahead=" << (opt.compaction_readahead_size >> 20)
            << "MB\n";
  // [BucketLSM / relink — G5 ONLY] L0 bucketing gate. run_group sets l0_bucket_count on relink shards
  // only; baselines leave it 0 => vanilla RocksDB (bit-identical). key_space reuses g_ks (same mapping
  // as the L1+ KeyGroupAligned partitioner).
  opt.l0_bucket_count = cfg.U64("l0_bucket_count", 0);
  opt.l0_bucket_key_space = opt.l0_bucket_count > 1 ? g_ks : 0;
  g_l0_bucket_count = opt.l0_bucket_count;  // [BucketLSM] visible to OP_MIG_SETOWN (skip DeleteRange)
  // [BucketLSM C2 — G5 ONLY] Parallel BucketFlush worker count (>1 => ON; cap =
  // min(non-empty buckets, this)). Only meaningful with l0_bucket_count>1;
  // baselines leave it 0 => serial single-file flush (bit-identical).
  opt.parallel_split_flush =
      opt.l0_bucket_count > 1
          ? static_cast<uint32_t>(cfg.U64("parallel_split_flush", 0))
          : 0;
  if (opt.l0_bucket_count > 1)
    std::cerr << "[bucketlsm] L0 bucketing ON (key_space=" << g_ks
              << " buckets=" << (unsigned long long)opt.l0_bucket_count
              << " parallel_flush=" << opt.parallel_split_flush
              << " max_subcompactions=" << max_subcompactions << ")\n";
  // [kg-instrument] enable Statistics (else tickers/histograms read 0).
  opt.statistics = rocksdb::CreateDBStatistics();
  opt.statistics->set_stats_level(rocksdb::StatsLevel::kExceptDetailedTimers);
  // [1031 ib72vol] --pending_stop_gb=N: the pending-compaction-bytes STOP limit in GiB (0 = RocksDB's 256 GB default). The
  // motivation sweep needs the source to stall from compaction lag BEFORE the move and the stall to grow stepwise with the
  // moved volume, hence a limit of 60 GB or lower; the harness passes PCB_STOP_GB to every shard.
  if (uint64_t pgb = cfg.U64("pending_stop_gb", 0)) {
    opt.hard_pending_compaction_bytes_limit = pgb << 30;
    std::cerr << "[stall] pending-compaction stop limit = " << pgb << " GiB (--pending_stop_gb)\n";
  }
  // pending-compaction-bytes stall -> stop-only (slowdown==stop, no slowdown window)
  opt.soft_pending_compaction_bytes_limit = opt.hard_pending_compaction_bytes_limit;
  rocksdb::BlockBasedTableOptions bbt;
  if (cache_mb == 0) {
    bbt.no_block_cache = true;
  } else if (g_cache_arena) {
    // [rdma arena] Same cache as NewLRUCache(cache_mb << 20) below -- every field is set to the
    // value that overload's defaults imply (cache.h: num_shard_bits=-1, strict=false,
    // high_pri_pool_ratio=0.5, low_pri_pool_ratio=0.0, use_adaptive_mutex=kDefaultToAdaptiveMutex,
    // metadata_charge_policy=kDefaultCacheMetadataChargePolicy, secondary_cache=nullptr; the
    // size_t overload forwards to exactly these) so the ONLY difference between arena=1 and
    // arena=0 is the memory_allocator, which is what the G0 A/B measures. Data-block payloads go
    // through it (BlockContents::allocation = AllocateBlock(size, allocator)); the LRU charges
    // UsableSize() = the slot size, so capacity accounting sees the real footprint.
    rocksdb::LRUCacheOptions lo;
    lo.capacity = cache_mb << 20;
    lo.num_shard_bits = -1;
    lo.strict_capacity_limit = false;
    lo.high_pri_pool_ratio = 0.5;
    lo.low_pri_pool_ratio = 0.0;
    lo.use_adaptive_mutex = rocksdb::kDefaultToAdaptiveMutex;
    lo.metadata_charge_policy = rocksdb::kDefaultCacheMetadataChargePolicy;
    lo.secondary_cache = nullptr;
    lo.memory_allocator = g_cache_arena;
    bbt.block_cache = rocksdb::NewLRUCache(lo);
    if (!bbt.block_cache) {
      std::cerr << "[fatal] NewLRUCache(LRUCacheOptions{arena}) returned null\n";
      return 1;
    }
  } else {
    bbt.block_cache = rocksdb::NewLRUCache(cache_mb << 20);
  }
  // Opt-in only for meta_table/full. Each TableReader open executes and records
  // one complete metadata-read plan, retaining those exact byte ranges so the
  // later async stream is HDFS-free and independent of block-cache state.
  // Baseline arms retain no ranges or recording overhead. Use the exact same
  // per-entry cap as both warmup wire handshakes: a reader retained by the
  // source is therefore always eligible for the configured transport bound,
  // with no hidden larger capture budget.
  bbt.cache_warmup_metadata_transfer = MigTableWarmupOn();
  bbt.cache_warmup_metadata_max_bytes = MigCacheMaxEntryBytes();
  opt.table_factory.reset(rocksdb::NewBlockBasedTableFactory(bbt));
  g_block_cache = bbt.block_cache;  // [cache-handoff] dump/load handles
  g_bbt_opts = bbt;
  // migration: ownership compaction filter (D9·D11·D12) drops keys not owned by this shard.
  static OwnershipFilter g_ownership_filter;
  opt.compaction_filter = &g_ownership_filter;
  // [ownership 2026-11-05] the same filter for REMOTE compactions: the CSA receives this instance's retained ranges with every
  // request (default even split of the key space + SETOWN deltas + import pins; see RetainedRangesText) and drops the rest.
  // Keyrange mode only; hash cells and migagent hosts send nothing (stock remote behaviour).
  if (!g_is_hash) {
    rocksdb::SetOwnershipRetainedRangesProvider([] {
#ifdef MIGAGENT_LIB
      if (g_migagent_lib) return std::string();
#endif
      const uint64_t n = (uint64_t)g_n, i = (uint64_t)g_my_index;
      const uint64_t lo = (i * g_ks + n - 1) / n;                       // first key k with floor(k*n/ks) == i
      const uint64_t hi = (i + 1 >= n) ? ~0ull : ((i + 1) * g_ks + n - 1) / n;   // keys >= ks fall to the last shard
      return g_ownership.RetainedRangesText(lo, hi);
    });
  }
  if (g_ft_mode) opt.listeners.emplace_back(std::make_shared<FtFlushSeqTracer>());   // [ft] wal_lo of an export
  // [relink] Key-Group Aligned SST (D1) — RELINK MODE ONLY (option-gated). When ON, cut
  // L1+ compaction output at key-group boundaries so groups are whole-file relinkable.
  // Baselines (keygroup_aligned_sst=0, default) never set this => normal SST cutting,
  // identical to the verified baseline behavior (isolation invariant).
  if (cfg.I32("keygroup_aligned_sst", 0)) {
    uint64_t ngroups = cfg.U64("keygroup_align_groups", 16);
    auto kgfac = rocksdb::NewKeyGroupAlignedPartitionerFactory(g_ks, ngroups);
    // [relink §26 — non-uniform groups] Optional explicit boundary list "b1,b2,..." (decimal key
    // values, strictly increasing). Cuts L1+ SSTs ONLY at these points — e.g. only inside the hot
    // range — so tiny hot sets stay 4-way relinkable without paying a fine uniform grid's file tax
    // over the whole keyspace. "" (default) = legacy uniform grid, bit-identical. MIG_PLAN edges
    // must be a subset of these points (relink straddle-abort enforces it at export time).
    std::string kgb = cfg.Str("keygroup_align_boundaries", "");
    if (!kgb.empty()) {
      // store '_'-separated (accept ',' or '_' from the flag): the value must survive the
      // NESTED serialized options block to the CSA, where a comma could confuse the parser.
      std::replace(kgb.begin(), kgb.end(), ',', '_');
      static_cast<rocksdb::KeyGroupAlignedPartitionerFactory*>(kgfac.get())
          ->boundaries_encoded_ = kgb;
    }
    opt.sst_partitioner_factory = kgfac;
    std::cerr << "[relink] Key-Group Aligned SST ON (key_space=" << g_ks
              << " groups=" << ngroups
              << (kgb.empty() ? std::string("")
                              : std::string(" boundaries=") + kgb)
              << ", L1+ cut at group boundaries, L0 excluded; "
                 "registered Customizable so remote CSA applies it)\n";
  }
  // [relink] remote compaction offload (ProCP@53:8020 -> CSA@87/88). Option-gated: off => local
  // compaction in-process. On => set Options::compaction_service. Verify real offload via CP log /
  // CSA CPU (else silent kUseLocal fallback). The aligned-SST partitioner travels in the serialized
  // CF options and is applied on the CSA (db_impl_secondary preserves it).
  if (cfg.I32("remote_compaction", 0)) {
    opt.compaction_service = rocksdb::NewMyTestCompactionService(db_path, opt, opt.statistics);
    std::cerr << "[relink] remote compaction ON (compaction_service=MyTestCompactionService)\n";
  }
  // [comptrace] per-compaction/flush event trace (default OFF => baselines untouched).
  // Enable on ALL groups equally for an apples-to-apples G5-vs-G0 dst-compaction
  // comparison; one CSV per shard. The `par`=cpu/elapsed column proves whether the
  // post-migration dst compaction is a single un-splittable coarse job (par~=1, all
  // other cores idle) or healthy bucket-parallel work (many overlapping comp rows).
  if (cfg.I32("trace_compaction", 0)) {
    std::string tcsv = cfg.Str("trace_csv",
                               "/tmp/comptrace_s" + std::to_string(g_my_index) + ".csv");
    opt.listeners.emplace_back(std::make_shared<CompactionTracer>(g_my_index, tcsv));
    std::cerr << "[comptrace] compaction tracing ON -> " << tcsv << "\n";
  }
  // [memtable block 2026-09-24] flush tracer for the OP 23 blocks' L0 file number / bytes (the
  // dst's 'flushed gsn=.. l0=#..' line, P5_memtable_flushed bytes, OP 24). [T2] Registered ONLY
  // when keygroup_aligned_sst != 0 -- the relink gate the isolation invariant already keys on -- so
  // G0/G1/G2 baselines keep an empty listener list (both builds; the pool is irrelevant: tcp lands
  // without one). There it costs one enum compare + one relaxed load per flush when no block is
  // awaiting its flush (see MemTableBlockFlushTracer). Without it the OP 24 l0 / P5 bytes are 0.
  if (cfg.I32("keygroup_aligned_sst", 0) != 0) {
    opt.listeners.emplace_back(std::make_shared<MemTableBlockFlushTracer>());
  }
  // [migphase] per-phase migration trace (default ON: it only records inside a migration, so on the
  // steady-state path it is exactly one `if (!g_trace_phase) return;`; trace_phase=0 restores the
  // pre-instrumentation code path bit-for-bit for the isolation regression). Every row carries an
  // absolute epoch_ms so src and dst rows from different NODES land on one timeline; run_group also
  // records a per-node `date +%s%3N` probe so the residual clock skew is bounded, not assumed away.
  g_trace_phase = cfg.I32("trace_phase", 1) != 0;
  if (g_trace_phase) {
    g_phase_csv = cfg.Str("phase_csv",
                          "/tmp/migphase_s" + std::to_string(g_my_index) + ".csv");
    g_phase_t0 = std::chrono::steady_clock::now();
    g_phase_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::system_clock::now().time_since_epoch()).count();
    std::ofstream ph(g_phase_csv, std::ios::out);  // truncate + header
    ph << "epoch_ms,shard,role,mech,phase,seq,t0_us,dur_us,bytes,items\n";
    ph.flush();
    std::cerr << "[migphase] phase tracing ON -> " << g_phase_csv << "\n";
  }

  rocksdb::DB* db = nullptr;
  const auto ft_open_t0 = std::chrono::steady_clock::now();
  std::cerr << "[ft] t4a db_open_begin epoch_ms=" << FtEpochMs() << " db=" << db_path << "\n";   // [ft] restart timeline
  rocksdb::Status s = rocksdb::DB::Open(opt, db_path, &db);
  if (!s.ok()) { std::cerr << "DB::Open failed: " << s.ToString() << "\n"; return 1; }
  std::cerr << "[ft] t4 db_open epoch_ms=" << FtEpochMs() << " ms="
            << std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - ft_open_t0).count()
            << " (WAL replay is inside; its span = the engine LOG's Recovering-log lines)\n";
  if (g_ft_mode && !g_ft_log_root.empty()) FtRestoreFromLog(db);   // [ft] t6: ownership map + in-flight pins from the log
  // [per-destination warmup workers 2026-09-22] one dispatcher (worker + bounded
  // queue) per destination, created on first use.
  if (MigWarmupOn()) {
    const size_t max_pending = MigCacheMaxPendingJobs();
    g_block_cache_warmup_dispatcher.reset(
        new PerDestinationDispatchers<BlockCacheWarmupDispatcher,
                                      BlockCacheWarmupJob>([max_pending] {
          return std::make_unique<BlockCacheWarmupDispatcher>(max_pending);
        }));
  }
  if (MigTableWarmupOn()) {
    const size_t max_pending = MigCacheMaxPendingJobs();
    const size_t max_pending_bytes = MigTableCacheMaxTotalBytes();
    g_table_cache_warmup_dispatcher.reset(
        new PerDestinationDispatchers<TableCacheWarmupDispatcher,
                                      TableCacheWarmupJob>(
            [max_pending, max_pending_bytes] {
              return std::make_unique<TableCacheWarmupDispatcher>(
                  max_pending, max_pending_bytes);
            }));
  }

  // [kg-instrument] per-shard stats dumper thread (CSV, one line per interval)
  {
    double iv = cfg.Dbl("stats_interval_s", 2.0);
    std::string csv = cfg.Str("stats_csv", "/tmp/kgstats_" + std::to_string(port) + ".csv");
    std::thread(StatsDumper, db, opt.statistics, port, iv, csv).detach();
    std::cout << "  stats -> " << csv << " every " << iv << "s\n";
  }

  // [BucketLSM Phase 7] dynamic bucket split/merge daemon — G5 (l0_bucket_count>1) only.
  if (g_l0_bucket_count > 1) {
    uint64_t agroups = cfg.U64("keygroup_align_groups", 8);
    double bmi = cfg.Dbl("bucket_manager_interval_s", 2.0);
    int wt = std::max(1, (int)(cfg.Dbl("bucket_window_s", 60.0) / bmi));
    double sth = cfg.Dbl("bucket_split_threshold", 2.0);
    double mth = cfg.Dbl("bucket_merge_threshold", 0.5);
    int cd = std::max(1, (int)(cfg.Dbl("bucket_cooldown_s", 10.0) / bmi));
    std::thread(BucketManager, db, g_ks, g_l0_bucket_count, agroups, bmi, wt, sth, mth,
                cd).detach();
    std::cerr << "[bucketmgr] dynamic split/merge ON (N=" << g_l0_bucket_count
              << " groups=" << agroups << " win=" << wt << "ticks split>" << sth
              << " merge<=" << mth << ")\n";
  }

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  int one = 1; setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(port);
  if (bind(lfd, (sockaddr*)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
  listen(lfd, 1024);
  std::cout << "serverclient (raw-TCP) :" << port << "  db=" << db_path
            << "  block_cache=" << (cache_mb ? std::to_string(cache_mb) + "MB" : "DISABLED")
            << "  write_buffer=" << write_buffer_mb << "MBx" << max_write_buffer_number
            << "  max_bg_jobs=" << max_bg_jobs << "  max_subcompactions=" << max_subcompactions
            << "  l0=" << l0_slowdown << "/" << l0_stop
            // [sst_all pipeline 2026-09-18] appended only when armed (default line unchanged)
            << (g_sst_pipeline_depth > 0
                    ? "  sst_pipeline_depth=" + std::to_string(g_sst_pipeline_depth)
                    : std::string())
            // [sst_copy 2026-10-12] appended only when armed (default line unchanged)
            << (g_mig_copy_streams > 1
                    ? "  mig_copy_streams=" + std::to_string(g_mig_copy_streams)
                    : std::string())
            // [sst_copy pipeline 2026-10-16] appended only when any pipeline knob differs from its default;
            // [sst_copy pipeline readers 2026-10-16] " pipe_readers=N" only when N != 1 (N=1 line byte-identical)
            << ((g_mig_copy_pipeline || g_mig_copy_pipe_writers != 1 || g_mig_copy_pipe_buf_mb != 4096 ||
                 g_mig_copy_pipe_readahead != 4 || g_mig_copy_pipe_readers != 1)
                    ? "  mig_copy_pipeline=" + std::to_string(g_mig_copy_pipeline) + " pipe_writers=" +
                          std::to_string(g_mig_copy_pipe_writers) + " pipe_buf_mb=" +
                          std::to_string(g_mig_copy_pipe_buf_mb) + " pipe_readahead=" +
                          std::to_string(g_mig_copy_pipe_readahead) +
                          (g_mig_copy_pipe_readers != 1
                               ? " pipe_readers=" + std::to_string(g_mig_copy_pipe_readers)
                               : std::string())
                    : std::string())
            // [copy rdma 2026-09-24] appended only when armed (the tcp listen line stays byte-identical)
            << (MigCopyTransportRdma() ? "  copy_transport=rdma" : std::string())
            // [relink fast-register 2026-09-19] appended only when armed, so a run's srv log proves
            // which register path it used (and the off-path banner stays byte-identical).
            << (g_relink_ship_meta > 0 ? "  relink_ship_meta=1" : std::string())
            << (std::getenv("RELINK_PRELOAD_THREADS")
                    ? std::string("  relink_preload_threads=") + std::getenv("RELINK_PRELOAD_THREADS")
                    : std::string())
            << (std::getenv("RELINK_DEFER_PRELOAD")
                    ? std::string("  relink_defer_preload=") + std::getenv("RELINK_DEFER_PRELOAD")
                    : std::string())
            << std::endl;

  while (true) {
    int cfd = accept(lfd, nullptr, nullptr);
    if (cfd < 0) continue;
    int nd = 1; setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    std::thread(HandleConn, cfd, db).detach();
  }
}
#endif  // !MIGAGENT_LIB

#ifdef MIGAGENT_LIB
// ═══════════════════════════════════════════════════════════════════════════════════════════════════════════
// [migagent 2026-10-20] libmigagent.so -- the C ABI of migagent/migagent.h over the shared code above.
//
// Initialisation order in migagent_start() == main()'s order for everything the served handlers read
//. "--" marks a main() step the library does NOT perform.
//   1. SIGPIPE -> SIG_IGN           main: std::signal unconditionally; here only while it is still SIG_DFL (the host owns signals)
//   2. g_db_path = db_dir           main: --db_path (dst temp SST dir for sst_copy)
//   3. g_my_index = shard_id, g_n = 1, g_ks = 1, g_is_hash = false
//                                   main: --shard_index/--num_shards/--key_space/--mode. DefaultOwner() returns g_my_index
//                                   in library mode (one agent = one shard, no global key->shard map).
//   4. g_my_port = listen_port      main: --port (OP 23 src_port)
//   5. probes stay off              main: --perf_sample/--wall_stats/--gperf_sample/--sperf_sample/--echo_get (defaults 0)
//   6. g_mig_iter_fill_cache, g_mig_iter_readahead_mb
//                                   main: --mig_iter_*; here env MIGAGENT_ITER_FILL_CACHE (1) / MIGAGENT_ITER_READAHEAD_MB (0)
//   7. g_sst_pipeline_depth = 0     (XFER_SST_ALL_1W is refused in library mode anyway)
//   8. g_mig_copy_streams / g_mig_copy_pipeline / g_mig_copy_pipe_writers / g_mig_copy_pipe_buf_mb /
//      g_mig_copy_pipe_readahead / g_mig_copy_pipe_readers
//                                   main: --mig_copy_*; here env MIGAGENT_COPY_STREAMS, MIGAGENT_COPY_PIPELINE,
//                                   MIGAGENT_COPY_PIPE_WRITERS, MIGAGENT_COPY_PIPE_BUF_MB, MIGAGENT_COPY_PIPE_READAHEAD,
//                                   MIGAGENT_COPY_PIPE_READERS with main()'s range checks (EINVAL instead of exit(1))
//   9. g_relink_ship_meta = MigShipMetaOn() ? 1 : 0     main: --relink_ship_meta override; here env MIGAGENT_RELINK_SHIP_META
//  10. g_relink_rename from MIG_RELINK_MODE (inplace|rename)  main: --relink_mode; rename with MIG_CACHE_POLICY above meta -> EINVAL
//  11. g_relink_defer_release / g_relink_defer_release_timeout_ms from MIG_RELINK_DEFER_RELEASE(_TIMEOUT_MS)
//  --  arena / verbs device / memtable pool / copy ring: the library is built without HAVE_IBVERBS (§4.7).
//      MIG_MEMTABLE_TRANSPORT is set to tcp when unset and must be tcp; MIG_CACHE_TRANSPORT / MIG_COPY_TRANSPORT must
//      be tcp; MIG_CACHE_POLICY must be none|meta (the block/table-cache handoff needs the engine's cache handle,
//      which the host owns). Every knob parser that calls exit(1) in main() throws MigagentFatal here -> EINVAL.
//  12. MemTablePendingReaperStart()  once per process
//  --  StartIdleCoreSampler (warmup only)
//  13. the banner's forced env parses (every Mig*Name()/Mig*On() main() prints) -> one "[migagent] knobs ..." line
//  14. rocksdb::SetSstAccessStatsCounting(MigCacheSelectOn()), rocksdb::SetBlockCacheHitCounting(block||age)  as main()
//  15. g_stopgo_enabled = true, g_stopgo_gate_reads = true   main: --stopgo=1 --stopgo_scope=all (rename needs both; the
//                                   agent serves no PUT/GET/SCAN, so the gate only drives the on_pause/on_resume hooks)
//  --  rocksdb::Options / DB::Open / OwnershipFilter / partitioner / listeners / L0 buckets: the host's. g_l0_bucket_count = 0.
//  16. g_trace_phase only when MIGAGENT_PHASE_CSV is set   main: --trace_phase default ON -> /tmp/migphase_s<i>.csv
//                                   (node 53's /tmp is on a full root fs; the host decides where the agent writes)
//  --  warmup dispatchers (policy none|meta never creates them), StatsDumper, BucketManager, CompactionTracer
//  17. g_migagent_data_cf = data_cf (must be "default"); g_migagent_memtable_block from MIGAGENT_MEMTABLE=flush|block
//  18. g_migagent_lib = true; listener bind(listen_addr:listen_port) + accept thread -> HandleConn per connection
//                                   main: INADDR_ANY + detached threads; here tracked so migagent_stop can shut them down
// ═══════════════════════════════════════════════════════════════════════════════════════════════════════════
#undef fprintf
#undef exit
#include <cstdarg>

namespace {

struct MigagentLogSink {
  std::mutex mu;
  FILE* file = nullptr;                              // log_path (owned), or nullptr
  void (*cb)(void*, int, const char*) = nullptr;     // host logger, or nullptr
  void* user = nullptr;
};
MigagentLogSink g_migagent_sink;

int MigagentLevelOf(const char* line) {
  static const char* const kError[] = {"ABORT", "ERROR", "[fatal]", "failed", "FAILED", "\xe2\x98\x85" /* ★ */,
                                       "Corruption", "refused"};
  static const char* const kWarn[] = {"WARN", "declined", "timeout", "stuck", "DEFERRED"};
  for (const char* t : kError) if (strstr(line, t) != nullptr) return 2;
  for (const char* t : kWarn) if (strstr(line, t) != nullptr) return 1;
  return 0;
}

// One line (trailing newline stripped) to the host logger, else the log file, else stderr.
void MigagentLogLine(std::string line) {
  while (!line.empty() && (line.back() == '\n' || line.back() == '\r')) line.pop_back();
  if (line.empty()) return;
  const int level = MigagentLevelOf(line.c_str());
  std::lock_guard<std::mutex> lk(g_migagent_sink.mu);
  if (g_migagent_sink.cb != nullptr) {
    g_migagent_sink.cb(g_migagent_sink.user, level, line.c_str());
  } else if (g_migagent_sink.file != nullptr) {
    char ts[32];
    const time_t now = time(nullptr);
    struct tm tmv;
    localtime_r(&now, &tmv);
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tmv);
    ::fprintf(g_migagent_sink.file, "%s %s\n", ts, line.c_str());
    fflush(g_migagent_sink.file);
  } else {
    ::fprintf(stderr, "%s\n", line.c_str());
    fflush(stderr);
  }
}

}  // namespace

// Every `fprintf(stderr, ...)` of the shared code lands here (the macro at the top of the file); other FILE*s
// (the probe CSVs) pass through. Multi-line messages are split so each line gets its own level.
static int MigagentFprintf(FILE* f, const char* fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  if (f != stderr) {
    const int n = vfprintf(f, fmt, ap);
    va_end(ap);
    return n;
  }
  va_list ap2;
  va_copy(ap2, ap);
  char buf[4096];
  const int n = vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  std::string s;
  if (n < 0) { va_end(ap2); return n; }
  if ((size_t)n < sizeof(buf)) {
    s.assign(buf, (size_t)n);
  } else {
    s.resize((size_t)n + 1);
    vsnprintf(&s[0], s.size(), fmt, ap2);
    s.resize((size_t)n);
  }
  va_end(ap2);
  size_t start = 0;
  for (;;) {
    const size_t nl = s.find('\n', start);
    if (nl == std::string::npos) {
      if (start < s.size()) MigagentLogLine(s.substr(start));
      break;
    }
    MigagentLogLine(s.substr(start, nl - start));
    start = nl + 1;
  }
  return n;
}

// main()'s knob parsers call exit(1) on an unknown value; inside a host that would kill mysqld. The macro at
// the top routes them here; migagent_start forces every parse under a try/catch and returns EINVAL, and a
// connection thread that still trips one drops its connection (MigagentConnMain) instead of terminating.
[[noreturn]] static void MigagentFatalExit(int code) { throw MigagentFatal{code}; }

struct migagent_handle {
  migagent_options o{};                    // copy; the string fields point into the std::strings below
  std::string db_dir, listen_addr, log_path;
  rocksdb::DB* db = nullptr;
  int lfd = -1;
  std::thread acceptor;
  std::atomic<bool> stopping{false};
  std::mutex mu;
  std::condition_variable cv;
  std::set<int> fds;                       // live connection sockets
  int threads = 0;                         // live HandleConn threads
};

static std::mutex g_migagent_start_mu;                         // serializes start/stop
static std::atomic<migagent_handle*> g_migagent_handle{nullptr};   // set before the listener, cleared by stop

// [migagent cache 2026-10-21] set by MigagentInitCacheHandoff once the host's block cache is borrowed (policy meta_table|
// full); OP 20/22 are served only then. Cleared in migagent_stop after the warmup workers are joined.
static std::atomic<bool> g_migagent_cache_wired{false};
static bool MigagentOpServed(uint8_t op) {
  switch (op) {
    case OP_MIG_FLUSH:               // 3   src: flush before a copy
    case OP_MIG_EXPORT:              // 4   src: iter / relink / sst_copy (MigagentXferServed)
    case OP_MIG_SETOWN:              // 5   both: ownership delta (+ on_ownership hook)
    case OP_MIG_RECV_KV:             // 7   peer dst: iter stream (whole-key records in library mode)
    case OP_MIG_RELINK_REG_BATCH:    // 12  peer dst: legacy relink register
    case OP_PAUSE:                   // 14  both: stop-and-go hold (+ on_pause hook)
    case OP_RESUME:                  // 15  both (+ on_resume hook)
    case OP_MIG_RECV_SST_DIRECT:     // 16  peer dst: sst_copy file (write-once)
    case OP_MIG_SETTLE:              // 18  dst: settle after the copy
    case OP_MIG_RELINK_REG_BATCH2:   // 19  peer dst
    case OP_MIG_RELINK_REG_BATCH3:   // 21  peer dst: relink register (in-place / rename)
    case OP_MIG_MEMTABLE_BLOCK:      // 23  peer dst: the relink memtable slice (tcp landing)
    case OP_MIG_MEMTABLE_FLUSHED:    // 24  peer src: the block's flush ack
    case OP_MIG_GETSEQ_RELINK:       // 28  dst: GSN window reservation
    case OP_MIG_GETSEQ_RELINK_N:     // 32  dst: the same with an explicit slot count (sst_copy L0 dump)
    case OP_MIG_PREPARE:             // 29  dst: import pin
    case OP_MIG_RECV_SST_PIPE:       // 30  peer dst: sst_copy pipelined stream
      return true;
    case OP_MIG_CACHE_WARMUP:        // 20  peer dst: block-cache stream (MIG_CACHE_POLICY=full, tcp)
    case OP_MIG_TABLE_CACHE_WARMUP:  // 22  peer dst: TableReader metadata stream (meta_table|full)
      return g_migagent_cache_wired.load();   // [migagent cache 2026-10-21] only with the host's cache borrowed
    default:                         // PUT/GET/SCAN (the host's), STAT, legacy SST/INGEST, GETSEQ, cache handoff, RDMA
      return false;
  }
}

static bool MigagentXferServed(uint8_t transfer, bool is_range) {
  return is_range && (transfer == XFER_ITER || transfer == XFER_RELINK || transfer == XFER_SST_COPY);
}

static void MigagentRefuse(const char* what, int code) {
  static std::mutex mu;
  static std::set<std::pair<std::string, int>> seen;
  bool first;
  {
    std::lock_guard<std::mutex> lk(mu);
    first = seen.emplace(what, code).second;
  }
  if (first)
    MigagentFprintf(stderr, "[migagent] refused %s %d (not served in library mode; logged once per code)\n", what,
                    code);
}

static void MigagentOnPause() {
  migagent_handle* h = g_migagent_handle.load();
  if (h != nullptr && h->o.on_pause != nullptr) h->o.on_pause(h->o.user, nullptr, 0, nullptr, 0);   // OP_PAUSE carries no range
}
static void MigagentOnResume(const char*) {
  migagent_handle* h = g_migagent_handle.load();
  if (h != nullptr && h->o.on_resume != nullptr) h->o.on_resume(h->o.user);
}
// [migagent fence 2026-10-21] OP_MIG_EXPORT start on the source: on_pause WITH the range (OP_PAUSE passes none). The
// host's hook blocks until its in-flight commits are done, so this returns only once the range is fenced.
static void MigagentOnExportFence(const MigGroup& g) {
  migagent_handle* h = g_migagent_handle.load();
  if (h == nullptr || h->o.on_pause == nullptr || !g.is_range) return;   // hash groups: not served in library mode
  const std::string lo = EncKey(g.lo), hi = EncKey(g.hi);   // the same prefix-8 bounds as MigagentOnOwnership
  const auto t0 = std::chrono::steady_clock::now();
  h->o.on_pause(h->o.user, lo.data(), lo.size(), hi.data(), hi.size());
  MigagentFprintf(stderr, "[migagent] EXPORT [%llu,%llu): host write fence raised in %.1f ms\n",
                  (unsigned long long)g.lo, (unsigned long long)g.hi,
                  std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count());
}
static void MigagentOnOwnership(const MigGroup& g, bool owned) {
  migagent_handle* h = g_migagent_handle.load();
  if (h == nullptr || h->o.on_ownership == nullptr) return;
  if (g.is_range) {
    const std::string lo = EncKey(g.lo), hi = EncKey(g.hi);   // prefix-8 bounds, as the coordinator numbered them
    h->o.on_ownership(h->o.user, lo.data(), lo.size(), hi.data(), hi.size(), owned ? 1 : 0);
  } else {
    h->o.on_ownership(h->o.user, nullptr, 0, nullptr, 0, owned ? 1 : 0);
  }
}

// OP 7 payload in library mode: N x [klen u16][key][vlen u32][value] (ExportIter's library branch).
static bool MigagentApplyKvBatch(rocksdb::DB* db, const rocksdb::WriteOptions& wo, const char* p,
                                 uint32_t plen, uint64_t* nkeys, std::string* err) {
  size_t off = 0;
  while (off + 6 <= plen) {
    uint16_t kl;
    uint32_t vl;
    memcpy(&kl, p + off, 2); off += 2;
    if (off + kl + 4 > plen) {
      *err = "malformed batch: key runs past the payload at off=" + std::to_string(off);
      return false;
    }
    const rocksdb::Slice key(p + off, kl); off += kl;
    memcpy(&vl, p + off, 4); off += 4;
    if (off + vl > plen) {
      *err = "malformed batch: value runs past the payload at off=" + std::to_string(off);
      return false;
    }
    const rocksdb::Status s = db->Put(wo, g_migagent_data_cf, key, rocksdb::Slice(p + off, vl));
    if (!s.ok()) { *err = "Put(key=" + key.ToString(true) + ") rejected: " + s.ToString(); return false; }
    off += vl;
    g_mig_recv_keys.fetch_add(1, std::memory_order_relaxed);
    (*nkeys)++;
  }
  if (off != plen) { *err = "malformed batch: " + std::to_string(plen - off) + " trailing byte(s)"; return false; }
  return true;
}

// §4.5: the first 8 key bytes as a big-endian value, zero-padded on the right for shorter keys (== DecKey for
// keys of >= 8 bytes). MyRocks keys [index_id u32][pk] therefore map to index_id << 32 | first 4 pk bytes.
static uint64_t MigagentPrefix8(const char* key, size_t len) {
  uint64_t k = 0;
  for (size_t i = 0; i < 8; i++) k = (k << 8) | (i < len ? (uint8_t)key[i] : 0);
  return k;
}

static bool MigagentEnvInt(const char* name, int def, int* out, std::string* why) {
  const char* e = getenv(name);
  if (e == nullptr || *e == '\0') { *out = def; return true; }
  char* end = nullptr;
  errno = 0;
  const long v = strtol(e, &end, 10);
  if (errno != 0 || end == e || *end != '\0' || v < INT32_MIN || v > INT32_MAX) {
    *why = std::string(name) + "=" + e + " is not an integer";
    return false;
  }
  *out = (int)v;
  return true;
}

// Steps 6-11 of the order above: main()'s knob block with its exact range checks, env instead of --flags.
static int MigagentInitKnobs(std::string* why) {
  if (!MigagentEnvInt("MIGAGENT_ITER_FILL_CACHE", 1, &g_mig_iter_fill_cache, why)) return EINVAL;
  if (!MigagentEnvInt("MIGAGENT_ITER_READAHEAD_MB", 0, &g_mig_iter_readahead_mb, why)) return EINVAL;
  g_sst_pipeline_depth = 0;
  if (!MigagentEnvInt("MIGAGENT_COPY_STREAMS", 1, &g_mig_copy_streams, why)) return EINVAL;
  if (g_mig_copy_streams < 1 || g_mig_copy_streams > 64) {
    *why = "MIGAGENT_COPY_STREAMS=" + std::to_string(g_mig_copy_streams) + " outside 1..64";
    return EINVAL;
  }
  if (!MigagentEnvInt("MIGAGENT_COPY_PIPELINE", 0, &g_mig_copy_pipeline, why)) return EINVAL;
  if (!MigagentEnvInt("MIGAGENT_COPY_PIPE_WRITERS", 1, &g_mig_copy_pipe_writers, why)) return EINVAL;
  if (!MigagentEnvInt("MIGAGENT_COPY_PIPE_BUF_MB", 4096, &g_mig_copy_pipe_buf_mb, why)) return EINVAL;
  if (!MigagentEnvInt("MIGAGENT_COPY_PIPE_READAHEAD", 4, &g_mig_copy_pipe_readahead, why)) return EINVAL;
  if (g_mig_copy_pipeline < 0 || g_mig_copy_pipeline > 1 || g_mig_copy_pipe_writers < 1 || g_mig_copy_pipe_writers > 64 ||
      g_mig_copy_pipe_buf_mb < 64 || g_mig_copy_pipe_buf_mb > 262144 || g_mig_copy_pipe_readahead < 1 ||
      g_mig_copy_pipe_readahead > 64) {
    *why = "MIGAGENT_COPY_PIPELINE=" + std::to_string(g_mig_copy_pipeline) + " (0|1) MIGAGENT_COPY_PIPE_WRITERS=" +
           std::to_string(g_mig_copy_pipe_writers) + " (1..64) MIGAGENT_COPY_PIPE_BUF_MB=" +
           std::to_string(g_mig_copy_pipe_buf_mb) + " (64..262144) MIGAGENT_COPY_PIPE_READAHEAD=" +
           std::to_string(g_mig_copy_pipe_readahead) + " (1..64)";
    return EINVAL;
  }
  if (g_mig_copy_pipeline && g_mig_copy_streams > 1) {
    *why = "MIGAGENT_COPY_PIPELINE=1 cannot be combined with MIGAGENT_COPY_STREAMS=" + std::to_string(g_mig_copy_streams);
    return EINVAL;
  }
  if (!MigagentEnvInt("MIGAGENT_COPY_PIPE_READERS", 1, &g_mig_copy_pipe_readers, why)) return EINVAL;
  if (g_mig_copy_pipe_readers < 1 || g_mig_copy_pipe_readers > 16) {
    *why = "MIGAGENT_COPY_PIPE_READERS=" + std::to_string(g_mig_copy_pipe_readers) + " outside 1..16";
    return EINVAL;
  }
  if (g_mig_copy_pipe_readers > 1 && !g_mig_copy_pipeline) {
    *why = "MIGAGENT_COPY_PIPE_READERS=" + std::to_string(g_mig_copy_pipe_readers) + " needs MIGAGENT_COPY_PIPELINE=1";
    return EINVAL;
  }
  int ship_meta = MigShipMetaOn() ? 1 : 0;   // MIG_CACHE_POLICY parse (may throw MigagentFatal; caught by the caller)
  if (!MigagentEnvInt("MIGAGENT_RELINK_SHIP_META", ship_meta, &ship_meta, why)) return EINVAL;
  g_relink_ship_meta = ship_meta;
  {
    const char* rm_env = getenv("MIG_RELINK_MODE");
    const std::string rm = (rm_env != nullptr && *rm_env) ? rm_env : "inplace";
    if (rm == "rename") g_relink_rename = 1;
    else if (rm == "inplace") g_relink_rename = 0;
    else { *why = "unknown MIG_RELINK_MODE=" + rm + " (inplace|rename)"; return EINVAL; }
    if (g_relink_rename && MigCachePolicyGet() > MIG_CP_META) {
      *why = std::string("MIG_RELINK_MODE=rename requires MIG_CACHE_POLICY=none|meta (got ") + MigCachePolicyName() + ")";
      return EINVAL;
    }
  }
  {
    const char* dr_env = getenv("MIG_RELINK_DEFER_RELEASE");
    const std::string dr = (dr_env != nullptr && *dr_env) ? dr_env : "0";
    if (dr == "1") g_relink_defer_release = 1;
    else if (dr == "0") g_relink_defer_release = 0;
    else { *why = "unknown MIG_RELINK_DEFER_RELEASE=" + dr + " (0|1)"; return EINVAL; }
    g_relink_defer_release_timeout_ms = MigWarmupIntKnob("MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS", 30000, 1, 3600000);
  }
  return 0;
}

// Transports and the banner's forced parses (steps "--"/13): every value main() prints is parsed here so an
// unknown MIG_* value fails migagent_start, never a connection thread.
static int MigagentInitTransports(std::string* why, std::string* banner) {
  if (!MigMemTableTransportTcp()) {   // unset = tcp in library mode (MigMemTableTransportTcp), no setenv
    *why = "MIG_MEMTABLE_TRANSPORT=rdma: the library is built without HAVE_IBVERBS (no verbs device, no landing pool)";
    return EINVAL;
  }
  if (MigCacheTransportRdmaAny()) {
#ifdef HAVE_IBVERBS
    // [migagent rdma 2026-10-26] rdma_push+stage port: the library serves the KV paper's block-cache
    // arm, rdma_push with the stage source (the source memcpy's the leased blocks into a registered 256 MiB staging
    // region and WRITEs 64 MiB pieces into the destination's receive region / ring). Not ported: the pull (rdma, bulk),
    // the arena source (it would have to become the host's cache allocator -- the block cache's memory layout stays
    // the host's, design decision 2026-09-27) and the pin source. Device + regions: MigagentInitRdma, after the cache.
    if (!MigCacheTransportRdmaPush()) {
      *why = std::string("MIG_CACHE_TRANSPORT=") + MigCacheTransportName() +
             ": the library serves only rdma_push (with MIG_CACHE_PUSH_SRC=stage)";
      return EINVAL;
    }
    if (MigCachePushSrcGet() != MIG_PS_STAGE) {
      *why = std::string("MIG_CACHE_TRANSPORT=rdma_push in the library needs MIG_CACHE_PUSH_SRC=stage (got ") +
             MigCachePushSrcName() + ": arena would replace the host's cache allocator, pin is not ported)";
      return EINVAL;
    }
#else
    *why = std::string("MIG_CACHE_TRANSPORT=") + MigCacheTransportName() +
           ": this library is built without HAVE_IBVERBS (MIGAGENT_RDMA=1 ./build.sh migagent builds the RDMA one)";
    return EINVAL;
#endif
  }
  if (MigCopyTransportRdma()) {
    *why = "MIG_COPY_TRANSPORT=rdma: the library has no RDMA plane";
    return EINVAL;
  }
  // [migagent cache 2026-10-21] meta_table|full are no longer refused here: MigagentInitCacheHandoff() (called right
  // after this) borrows the HOST's block cache and table factory from the data CF and refuses a host cache the handoff
  // cannot use. The block stream is tcp in the library; [migagent select 2026-10-25] MIG_CACHE_SELECT=file|block ride
  // its tcp select stream (RelinkCacheHandoffTcpSelect), age is refused by the parse (forced by the banner's select=
  // token below).
  std::string b = std::string("[migagent] knobs MIG_CACHE_POLICY=") + MigCachePolicyName() +
                  " (ship_meta=" + std::to_string(g_relink_ship_meta > 0 ? 1 : 0) +
                  " block_cache_handoff=" + std::to_string(MigWarmupOn() ? 1 : 0) +
                  " table_cache_handoff=" + std::to_string(MigTableWarmupOn() ? 1 : 0) +
                  " block_transport=" + MigCacheTransportName() + " rdma_built=" + std::to_string(MigRdmaBuilt()) +
                  " max_entry_mb=" + std::to_string(MigCacheMaxEntryBytes() >> 20) +
                  " io_timeout_s=" + std::to_string(MigCacheIoTimeoutSeconds()) +
                  " total_timeout_s=" + std::to_string(MigCacheTotalTimeoutSeconds()) +
                  " max_pending=" + std::to_string(MigCacheMaxPendingJobs()) + ")" +
                  " push_src=" + MigCachePushSrcName() + " select=" + MigCacheSelectName() +
                  " relink_mode=" + (g_relink_rename ? "rename" : "inplace");
  if (g_relink_defer_release)
    b += " relink_defer_release=1 relink_defer_release_timeout_ms=" + std::to_string(g_relink_defer_release_timeout_ms);
  b += std::string(" memtable_handoff=") + MigMemTableTransportName() + " pool=absent verify=" +
       std::to_string(MigMemTableVerify() ? 1 : 0) + " request_flush=" + std::to_string(MigMemTableRequestFlush() ? 1 : 0) +
       " flush_timeout_s=" + std::to_string(MigMemTableFlushTimeoutS()) + " copy_transport=" + MigCopyTransportName() +
       " memtable_step=" + (g_migagent_memtable_block ? "block" : "flush");
  *banner = b;
  return 0;
}

// [migagent cache 2026-10-21] MIG_CACHE_POLICY=meta_table|full in library mode (the block cache ships too, as in
// serverclient). main() builds the block cache and the BlockBasedTableOptions itself and keeps them in g_block_cache /
// g_bbt_opts; inside a host the engine's cache and table factory belong to the host (MyRocks: rocksdb_block_cache_size,
// one LRUCache shared by its CFs). So the agent borrows them from the data CF's live table factory:
//   * g_block_cache = the host's block cache (the source's CacheDumper reads the moved files' blocks from it, the
//     destination's loader inserts the received blocks into it), g_bbt_opts = a copy of the host's table options (the
//     loader parses blocks with them);
//   * the fork's warmup APIs (LookupForCacheWarmup, shard pool stats, ...) are LRUCache-only -> any other cache
//     (HyperClockCache: MyRocks' rocksdb_use_hyper_clock_cache=ON) is refused with EINVAL;
//   * meta_table|full: main() sets cache_warmup_metadata_transfer/_max_bytes BEFORE DB::Open so every TableReader
//     records its metadata reads. The host opened its DB already, so the flag is switched on in the LIVE factory here:
//     readers opened from now on record (MyRocks opens data files lazily, max_open_files is finite -- the agent refuses
//     -1 -- so the moved tenants' readers open after this point); readers opened earlier simply ship nothing;
//   * the per-destination warmup dispatchers and the idle-core sampler, as main() creates them after DB::Open.
// Baseline arms (none|meta) touch nothing here. The workers are joined in migagent_stop before the host closes its DB.
// (g_migagent_cache_wired is declared above MigagentOpServed, which reads it.)
static int MigagentInitCacheHandoff(rocksdb::DB* db, rocksdb::ColumnFamilyHandle* cf, std::string* note,
                                    std::string* why) {
  if (!MigWarmupOn() && !MigTableWarmupOn()) return 0;
  const rocksdb::Options host = db->GetOptions(cf);   // shares the live table factory (shared_ptr)
  rocksdb::TableFactory* tf = host.table_factory.get();
  rocksdb::BlockBasedTableOptions* bbt = tf != nullptr ? tf->GetOptions<rocksdb::BlockBasedTableOptions>() : nullptr;
  if (bbt == nullptr) {
    *why = std::string("MIG_CACHE_POLICY=") + MigCachePolicyName() + ": the host's data CF has no BlockBasedTable factory";
    return EINVAL;
  }
  if (bbt->no_block_cache || !bbt->block_cache) {
    *why = std::string("MIG_CACHE_POLICY=") + MigCachePolicyName() + ": the host's data CF has no block cache";
    return EINVAL;
  }
  const std::string cache_name = bbt->block_cache->Name();
  if (cache_name != "LRUCache") {
    *why = std::string("MIG_CACHE_POLICY=") + MigCachePolicyName() + ": the host's block cache is " + cache_name +
           "; the warmup APIs need LRUCache (MyRocks: rocksdb_use_hyper_clock_cache=OFF)";
    return EINVAL;
  }
  if (MigTableWarmupOn()) {
    bbt->cache_warmup_metadata_transfer = true;
    bbt->cache_warmup_metadata_max_bytes = MigCacheMaxEntryBytes();
  }
  g_block_cache = bbt->block_cache;
  g_bbt_opts = *bbt;
  if (MigWarmupOn() && !g_block_cache_warmup_dispatcher) {
    const size_t max_pending = MigCacheMaxPendingJobs();
    g_block_cache_warmup_dispatcher.reset(
        new PerDestinationDispatchers<BlockCacheWarmupDispatcher, BlockCacheWarmupJob>([max_pending] {
          return std::make_unique<BlockCacheWarmupDispatcher>(max_pending);
        }));
  }
  if (MigTableWarmupOn() && !g_table_cache_warmup_dispatcher) {
    const size_t max_pending = MigCacheMaxPendingJobs();
    const size_t max_pending_bytes = MigTableCacheMaxTotalBytes();
    g_table_cache_warmup_dispatcher.reset(
        new PerDestinationDispatchers<TableCacheWarmupDispatcher, TableCacheWarmupJob>([max_pending, max_pending_bytes] {
          return std::make_unique<TableCacheWarmupDispatcher>(max_pending, max_pending_bytes);
        }));
  }
  {
    static bool sampler_started = false;   // under g_migagent_start_mu; the sampler thread is process-lifetime, as in main()
    if (MigWarmupOn() && !sampler_started) { StartIdleCoreSampler(); sampler_started = true; }
  }
  g_migagent_cache_wired.store(true);
  *note = "[migagent] cache handoff wired to the host's " + cache_name + " (capacity " +
          std::to_string(g_block_cache->GetCapacity() >> 20) + " MiB, block_cache_handoff=" +
          std::to_string(MigWarmupOn() ? 1 : 0) + " table_cache_handoff=" + std::to_string(MigTableWarmupOn() ? 1 : 0) +
          " metadata_transfer=" + std::to_string(bbt->cache_warmup_metadata_transfer ? 1 : 0) + " transport=" +
          MigCacheTransportName() + ")";
  return 0;
}

// [migagent rdma 2026-10-26] MIG_CACHE_TRANSPORT=rdma_push (+ MIG_CACHE_PUSH_SRC=stage, MigagentInitTransports) in the
// host: what main() builds before serving, in the same order and with the same knobs, minus everything the library
// does not serve (arena, memtable pool, copy ring):
//   1. the process-wide verbs device on the agent's fabric address (listen_addr; 0.0.0.0 -> FirstFabricIp(), the
//      first OMG_FABRIC_PREFIX address);
//   2. the stage source's staging region, kPushStagePieces x 64 MiB, allocated + pre-touched + registered local-only
//      (every agent is a potential source);
//   3. the destination's receive region: the MIG_CACHE_RECV_RING_MB ring when set (the KV paper arm: 256), else
//      min(host cache capacity, MIG_BLOCK_CACHE_MAX_TOTAL_MB); MIG_CACHE_RECV_REGION=0 keeps the ad-hoc per-handoff
//      region. Pre-touched + registered LOCAL_WRITE|REMOTE_WRITE.
// Process lifetime, like main()'s: built by the first migagent_start that needs them and kept across stop/start (the
// host closes nothing of it; the pages die with the process). Needs the borrowed host cache (capacity), so it runs
// after MigagentInitCacheHandoff. A policy without a block stream (none|meta|meta_table) builds nothing.
// Memlock: staging 256 MiB + ring 256 MiB = 512 MiB per node (lab 54's hard limit is 7.8 GiB; the RegisterExtra/Recv
// calls raise the soft limit to the hard one first).
static int MigagentInitRdma(const std::string& listen_addr, std::string* note, std::string* why) {
#ifndef HAVE_IBVERBS
  (void)listen_addr; (void)note; (void)why;
  return 0;
#else
  if (!MigCacheTransportRdmaPush()) return 0;
  if (!MigWarmupOn()) {
    *note = std::string("[migagent] rdma_push: MIG_CACHE_POLICY=") + MigCachePolicyName() +
            " has no block stream -> no verbs device, staging or receive region";
    return 0;
  }
  // forced parses (an invalid value throws MigagentFatal -> migagent_start's catch -> EINVAL), as main() does them
  const bool ring = MigCacheRecvRingOn();
  (void)MigWarmupGatherMax();
  if (ring && MigCacheMaxEntryBytes() > kRdmaBulkPieceBytes) {
    *why = "MIG_CACHE_RECV_RING_MB=" + std::to_string(MigCacheRecvRingMb()) + ": MIG_CACHE_MAX_ENTRY_MB=" +
           std::to_string(MigCacheMaxEntryBytes() >> 20) + " exceeds one ring slot (64 MiB)";
    return EINVAL;
  }
  if (ring && !MigCacheRecvRegionOn()) {
    *why = "MIG_CACHE_RECV_RING_MB with MIG_CACHE_RECV_REGION=0: the ring is the persistent recv region";
    return EINVAL;
  }
  std::string derr;
  if (!g_rdma_dev) {
    const std::string ip = (listen_addr.empty() || listen_addr == "0.0.0.0") ? FirstFabricIp() : listen_addr;
    if (ip.empty()) {
      *why = "rdma_push: listen_addr is 0.0.0.0 and this host has no OMG_FABRIC_PREFIX address (verbs device choice)";
      return EINVAL;
    }
    g_rdma_dev = rdma::RdmaDevice::Open(ip, &derr);
    if (!g_rdma_dev) {
      *why = "rdma_push: RdmaDevice::Open(" + ip + "): " + derr;
      return EIO;
    }
  }
  if (g_push_stage.base == nullptr) {
    const size_t len = static_cast<size_t>(kPushStagePieces) * kRdmaBulkPieceBytes;
    const auto t0 = std::chrono::steady_clock::now();
    void* p = AllocRdmaRegion(len);
    if (p != nullptr) memset(p, 0, len);   // fault + zero now, never inside a handoff's memcpy
    const auto t1 = std::chrono::steady_clock::now();
    uint32_t lk = 0, rk = 0;
    if (p == nullptr || !g_rdma_dev->RegisterExtraRegion(p, len, /*remote_write=*/false, &lk, &rk, &derr)) {
      if (p != nullptr) free(p);
      *why = "rdma_push stage: staging region (" + std::to_string(len >> 20) + " MiB): " +
             (p ? "RegisterExtraRegion: " + derr : std::string("allocation failed"));
      return EIO;
    }
    g_push_stage.base = static_cast<char*>(p);
    g_push_stage.len = len;
    g_push_stage.lkey = lk;
    g_push_stage.touch_secs = std::chrono::duration<double>(t1 - t0).count();
    g_push_stage.reg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
  }
  if (MigCacheRecvRegionOn() && g_rdma_recv.base == nullptr) {
    const size_t cap = g_block_cache ? g_block_cache->GetCapacity() : 0;
    const size_t len = ring ? (MigCacheRecvRingMb() << 20)
                            : std::min<size_t>(cap, static_cast<size_t>(MigBlockCacheMaxTotalBytes()));
    if (len > 0) {
      const auto t0 = std::chrono::steady_clock::now();
      void* p = AllocRdmaRegion(len);
      if (p != nullptr) memset(p, 0, len);
      const auto t1 = std::chrono::steady_clock::now();
      uint32_t lk = 0, rk = 0;
      if (p == nullptr || !g_rdma_dev->RegisterRecvRegion(p, len, &lk, &rk, &derr)) {
        if (p != nullptr) free(p);
        *why = "rdma_push receive region (" + std::to_string(len >> 20) + " MiB): " +
               (p ? "RegisterRecvRegion: " + derr : std::string("allocation failed")) +
               " (staging + receive region must fit the hard RLIMIT_MEMLOCK)";
        return EIO;
      }
      std::lock_guard<std::mutex> g(g_rdma_recv.mu);
      g_rdma_recv.base = p;
      g_rdma_recv.len = len;
      g_rdma_recv.lkey = lk;
      g_rdma_recv.rkey = rk;
      g_rdma_recv.touch_secs = std::chrono::duration<double>(t1 - t0).count();
      g_rdma_recv.reg_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t1).count();
    }
  }
  struct rlimit rl {};
  std::string hard = "?";
  if (getrlimit(RLIMIT_MEMLOCK, &rl) == 0)
    hard = rl.rlim_max == RLIM_INFINITY ? std::string("unlimited") : std::to_string(rl.rlim_max >> 20) + "MiB";
  char b[512];
  snprintf(b, sizeof(b),
           "[migagent] rdma_push wired: device %s push_src=stage stage_mb=%zu (touch %.3fs reg %.3fs) recv_%s_mb=%zu "
           "(touch %.3fs reg %.3fs) gather_max=%d zero_copy=%d pinned_mb=%zu memlock_hard=%s",
           g_rdma_dev->Describe().c_str(), g_push_stage.len >> 20, g_push_stage.touch_secs, g_push_stage.reg_secs,
           ring ? "ring" : "region", g_rdma_recv.len >> 20, g_rdma_recv.touch_secs, g_rdma_recv.reg_secs,
           MigWarmupGatherMax(), (MigWarmupZeroCopy() && g_cache_arena) ? 1 : 0, g_rdma_dev->pinned_bytes() >> 20,
           hard.c_str());
  *note = b;
  return 0;
#endif
}

static int MigagentListen(const std::string& addr, int port, int* out_fd, std::string* why) {
  const int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) { const int e = errno; *why = std::string("socket: ") + strerror(e); return e ? e : EIO; }
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in sa{};
  sa.sin_family = AF_INET;
  sa.sin_port = htons((uint16_t)port);
  if (addr.empty() || addr == "0.0.0.0") {
    sa.sin_addr.s_addr = INADDR_ANY;
  } else if (inet_pton(AF_INET, addr.c_str(), &sa.sin_addr) != 1) {
    close(lfd);
    *why = "listen_addr '" + addr + "' is not an IPv4 dotted quad";
    return EINVAL;
  }
  if (bind(lfd, (sockaddr*)&sa, sizeof(sa)) < 0) {
    const int e = errno;
    *why = "bind " + addr + ":" + std::to_string(port) + ": " + strerror(e);
    close(lfd);
    return e ? e : EIO;
  }
  if (listen(lfd, 1024) < 0) {
    const int e = errno;
    *why = std::string("listen: ") + strerror(e);
    close(lfd);
    return e ? e : EIO;
  }
  *out_fd = lfd;
  return 0;
}

static void MigagentAutoResumeAfterException() {   // [migagent review 2026-10-20] never leave the host paused
  if (t_migagent_pause_owner && g_paused.load(std::memory_order_seq_cst))
    PauseResume("★connection thread exception -- auto-resume");
  t_migagent_pause_owner = false;
}

// cfd stays open and in h->fds until after the erase below; HandleConn works on tfd = dup(cfd), so a shutdown(cfd)
// from migagent_stop still wakes it and a client accepted on a reused fd number can never be hit by that shutdown.
static void MigagentConnMain(migagent_handle* h, int cfd, int tfd) {
  try {
    HandleConn(tfd, h->db);   // closes tfd on every return path
  } catch (const MigagentFatal& f) {
    MigagentFprintf(stderr, "[migagent] connection thread: fatal knob parse (exit code %d) -- connection dropped, "
                            "the agent keeps running\n", f.code);
    close(tfd);
    MigagentAutoResumeAfterException();
  } catch (const std::exception& e) {
    MigagentFprintf(stderr, "[migagent] connection thread: %s -- connection dropped, the agent keeps running\n",
                    e.what());
    close(tfd);
    MigagentAutoResumeAfterException();
  }
  std::lock_guard<std::mutex> lk(h->mu);
  h->fds.erase(cfd);
  close(cfd);
  if (--h->threads == 0) h->cv.notify_all();
}

static void MigagentAcceptLoop(migagent_handle* h) {
  while (!h->stopping.load()) {
    const int cfd = accept(h->lfd, nullptr, nullptr);
    if (cfd < 0) {
      if (h->stopping.load() || errno == EBADF || errno == EINVAL) break;
      if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));   // fd exhaustion: do not spin a host core
      continue;
    }
    int nd = 1;
    setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    const int tfd = dup(cfd);
    if (tfd < 0) { close(cfd); continue; }
    {
      std::lock_guard<std::mutex> lk(h->mu);
      h->fds.insert(cfd);
      h->threads++;
    }
    try {
      std::thread(MigagentConnMain, h, cfd, tfd).detach();
    } catch (const std::system_error& e) {   // pthread_create EAGAIN: drop this connection, never std::terminate
      MigagentFprintf(stderr, "[migagent] accept: connection thread failed (%s) -- connection dropped\n", e.what());
      close(tfd);
      close(cfd);
      std::lock_guard<std::mutex> lk(h->mu);
      h->fds.erase(cfd);
      h->threads--;
    }
  }
}

extern "C" {

#ifndef MIGAGENT_GIT_SHA
#define MIGAGENT_GIT_SHA "unknown"
#endif
const char* migagent_version(void) { return "migagent 1.0 (" MIGAGENT_GIT_SHA ")"; }

int migagent_start(const migagent_options* o, migagent_handle** out) {
  if (out != nullptr) *out = nullptr;
  if (o == nullptr || out == nullptr) return EINVAL;
  if (o->abi_version != MIGAGENT_ABI_VERSION) {
    if (o->log != nullptr) o->log(o->user, 2, "[migagent] abi_version mismatch");
    return EPROTO;
  }
  if (o->db == nullptr || o->data_cf == nullptr || o->db_dir == nullptr || *o->db_dir == '\0' || o->listen_port <= 0 ||
      o->listen_port > 65535 || o->shard_id < 0) {
    if (o->log != nullptr) o->log(o->user, 2, "[migagent] invalid options (db, data_cf, db_dir, listen_port, shard_id)");
    return EINVAL;
  }
  std::lock_guard<std::mutex> start_lk(g_migagent_start_mu);
  if (g_migagent_handle.load() != nullptr) {
    MigagentFprintf(stderr, "[migagent] start refused: an agent is already running in this process\n");
    return EBUSY;
  }
  // The log sink first, so every later line lands where the host wants it.
  {
    std::lock_guard<std::mutex> lk(g_migagent_sink.mu);
    if (g_migagent_sink.file != nullptr) { fclose(g_migagent_sink.file); g_migagent_sink.file = nullptr; }
    g_migagent_sink.cb = o->log;
    g_migagent_sink.user = o->user;
    if (o->log == nullptr && o->log_path != nullptr && *o->log_path != '\0') {
      g_migagent_sink.file = fopen(o->log_path, "a");
      if (g_migagent_sink.file == nullptr) {
        const int e = errno;
        ::fprintf(stderr, "[migagent] cannot open log_path %s: %s\n", o->log_path, strerror(e));
        return e ? e : EIO;
      }
    }
  }
  std::unique_ptr<migagent_handle> h(new migagent_handle);
  h->o = *o;
  h->db_dir = o->db_dir;
  h->listen_addr = o->listen_addr != nullptr ? o->listen_addr : "0.0.0.0";
  h->log_path = o->log_path != nullptr ? o->log_path : "";
  h->o.db_dir = h->db_dir.c_str();
  h->o.listen_addr = h->listen_addr.c_str();
  h->o.log_path = h->log_path.c_str();
  h->db = static_cast<rocksdb::DB*>(o->db);
  rocksdb::ColumnFamilyHandle* cf = static_cast<rocksdb::ColumnFamilyHandle*>(o->data_cf);
  if (cf->GetName() != rocksdb::kDefaultColumnFamilyName) {
    MigagentFprintf(stderr, "[migagent] start refused: data_cf is '%s', only the default column family is served "
                            "(the engine installs blocks into the default CF only)\n", cf->GetName().c_str());
    return EINVAL;
  }
  // 1. SIGPIPE (only while nobody else installed a handler)
  {
    struct sigaction cur {};
    if (sigaction(SIGPIPE, nullptr, &cur) == 0 && cur.sa_handler == SIG_DFL) std::signal(SIGPIPE, SIG_IGN);
  }
  // 2-4. identity
  g_db_path = h->db_dir;
  g_my_index = o->shard_id;
  g_n = 1;
  g_ks = 1;
  g_is_hash = false;
  g_my_port = o->listen_port;
  // 5. probes stay off (defaults). 6-11. knobs, 12. reaper, 13. banner parses, 14. engine counters.
  std::string why, banner;
  const char* mm = getenv("MIGAGENT_MEMTABLE");
  if (mm == nullptr || *mm == '\0' || strcmp(mm, "flush") == 0) g_migagent_memtable_block = false;
  else if (strcmp(mm, "block") == 0) g_migagent_memtable_block = true;
  else {
    MigagentFprintf(stderr, "[migagent] start refused: unknown MIGAGENT_MEMTABLE=%s (flush|block)\n", mm);
    return EINVAL;
  }
  try {
    std::string cache_note;
    int rc = MigagentInitKnobs(&why);
    if (rc == 0) rc = MigagentInitTransports(&why, &banner);
    if (rc == 0) rc = MigagentInitCacheHandoff(h->db, cf, &cache_note, &why);   // [migagent cache 2026-10-21]
    if (rc == 0 && !cache_note.empty()) banner += "\n" + cache_note;
    std::string rdma_note;
    if (rc == 0) rc = MigagentInitRdma(h->listen_addr, &rdma_note, &why);       // [migagent rdma 2026-10-26]
    if (rc == 0 && !rdma_note.empty()) banner += "\n" + rdma_note;
    if (rc != 0) {
      MigagentFprintf(stderr, "[migagent] start refused: %s\n", why.c_str());
      return rc;
    }
  } catch (const MigagentFatal& f) {
    MigagentFprintf(stderr, "[migagent] start refused: a MIG_* knob failed to parse (see the [fatal] line above; "
                            "exit code %d)\n", f.code);
    return EINVAL;
  }
  {
    static bool reaper_started = false;   // under g_migagent_start_mu
    if (!reaper_started) { MemTablePendingReaperStart(); reaper_started = true; }
  }
  MigagentFprintf(stderr, "%s\n", banner.c_str());
  rocksdb::SetSstAccessStatsCounting(MigCacheSelectOn());
  rocksdb::SetBlockCacheHitCounting(MigCacheSelectBlock() || MigCacheSelectAge());
  {   // [migagent review 2026-10-20] the served protocol assumes the host's write path (OP 28 reserves W consecutive
      // seqnos in ONE batch) and the register path refuses max_open_files=-1: refuse what cannot work, warn on the rest.
    const rocksdb::DBOptions dbo = h->db->GetDBOptions();
    if (dbo.enable_pipelined_write || dbo.unordered_write) {
      MigagentFprintf(stderr, "[migagent] start refused: host DB has enable_pipelined_write=%d unordered_write=%d "
                              "(OP 28's GSN reservation needs ordered, non-pipelined batches)\n",
                      (int)dbo.enable_pipelined_write, (int)dbo.unordered_write);
      return EINVAL;
    }
    if (dbo.max_open_files == -1) {
      MigagentFprintf(stderr, "[migagent] start refused: host DB has max_open_files=-1 "
                              "(RegisterExternalFilesInPlace refuses it; set a finite value)\n");
      return EINVAL;
    }
    if (dbo.two_write_queues)
      MigagentFprintf(stderr, "[migagent] WARN host DB has two_write_queues=1: OP 28 relies on its reservation sanity check\n");
  }
  // 15. stop-and-go always armed (rename needs it; the hooks ride on it)
  g_stopgo_enabled = true;
  g_stopgo_gate_reads = true;
  g_l0_bucket_count = 0;
  // 16. phase trace only on request
  {
    const char* pcsv = getenv("MIGAGENT_PHASE_CSV");
    g_trace_phase = pcsv != nullptr && *pcsv != '\0';
    if (g_trace_phase) {
      g_phase_csv = pcsv;
      g_phase_t0 = std::chrono::steady_clock::now();
      g_phase_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::system_clock::now().time_since_epoch()).count();
      std::ofstream ph(g_phase_csv, std::ios::out);   // truncate + header, as main()
      ph << "epoch_ms,shard,role,mech,phase,seq,t0_us,dur_us,bytes,items\n";
      ph.flush();
      MigagentFprintf(stderr, "[migphase] phase tracing ON -> %s\n", g_phase_csv.c_str());
    }
  }
  // 17-18. the CF, the mode flag, the listener
  g_migagent_data_cf = cf;
  int rc = MigagentListen(h->listen_addr, o->listen_port, &h->lfd, &why);
  if (rc != 0) {
    MigagentFprintf(stderr, "[migagent] start refused: %s\n", why.c_str());
    return rc;
  }
  g_migagent_lib = true;
  g_migagent_handle.store(h.get());
  try {
    h->acceptor = std::thread(MigagentAcceptLoop, h.get());
  } catch (const std::system_error& e) {
    g_migagent_handle.store(nullptr);
    close(h->lfd);
    MigagentFprintf(stderr, "[migagent] start refused: accept thread: %s\n", e.what());
    return EAGAIN;
  }
  MigagentFprintf(stderr, "[migagent] started %s shard=%d listen=%s:%d db_dir=%s memtable=%s relink_mode=%s\n",
                  migagent_version(), o->shard_id, h->listen_addr.c_str(), o->listen_port, h->db_dir.c_str(),
                  g_migagent_memtable_block ? "block" : "flush", g_relink_rename ? "rename" : "inplace");
  *out = h.release();
  return 0;
}

void migagent_stop(migagent_handle* h) {
  if (h == nullptr) return;
  std::lock_guard<std::mutex> start_lk(g_migagent_start_mu);
  h->stopping.store(true);
  if (h->lfd >= 0) shutdown(h->lfd, SHUT_RDWR);   // wakes accept() (EINVAL) on Linux
  if (h->acceptor.joinable()) h->acceptor.join();
  if (h->lfd >= 0) { close(h->lfd); h->lfd = -1; }
  {
    std::lock_guard<std::mutex> lk(h->mu);
    for (int fd : h->fds) shutdown(fd, SHUT_RDWR);   // every HandleConn's next ReadN fails -> the thread returns
  }
  {   // [migagent review 2026-10-20] wait for every connection thread (the host closes the DB right after this);
      // outbound sockets time out (MIGAGENT_IO_TIMEOUT_S), accepted ones are shut again every 30 s, progress is logged.
    std::unique_lock<std::mutex> lk(h->mu);
    for (int waited = 0; !h->cv.wait_for(lk, std::chrono::seconds(30), [&] { return h->threads == 0; }); waited += 30) {
      for (int fd : h->fds) shutdown(fd, SHUT_RDWR);
      MigagentFprintf(stderr, "[migagent] stop: waiting for %d connection thread(s) (%d s)\n", h->threads, waited + 30);
    }
  }
  RelinkDeferredReleaseShutdown(h->db);   // drain pending deferred-release tokens before the host closes the DB
  if (g_migagent_cache_wired.exchange(false)) {   // [migagent cache 2026-10-21] the workers stream from the host's cache:
    g_block_cache_warmup_dispatcher.reset();       // join them (each finishes or times out its current job) and drop
    g_table_cache_warmup_dispatcher.reset();       // the borrowed handle before the host closes its DB and cache
    g_block_cache.reset();
  }
  // A pause still held by a vanished coordinator was already auto-resumed by its own HandleConn (paused_by_me).
  if (g_migagent_handle.load() == h) g_migagent_handle.store(nullptr);
  MigagentFprintf(stderr, "[migagent] stopped\n");
  delete h;   // the process-wide state (ownership deltas, knobs) stays; a later migagent_start re-initialises it
}

int migagent_key_decision(migagent_handle* h, const char* key, size_t len) {
  if (h == nullptr || key == nullptr) return 0;
  if (!g_ownership.NeedsReadFilter()) return 0;   // nothing has moved yet: no atomic shared_ptr traffic at all
  // == OwnershipFilter::Filter with DefaultOwner() == g_my_index (library mode): drop what is neither owned
  // nor pinned by an incoming PREPARE.
  return g_ownership.Retained(MigagentPrefix8(key, len), /*default_owned=*/true) ? 0 : 1;
}

}  // extern "C"
#endif  // MIGAGENT_LIB
