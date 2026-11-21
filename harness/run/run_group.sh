#!/usr/bin/env bash
# run_group.sh — 6-group disaggregated resharding experiment orchestrator.
#
# Groups (order = relink -> keyrange -> hash, + no-reshard control):
#   G5 relink(keyrange,relink,aligned)  G1(keyrange,iter)  G2(keyrange,sst)
#   G3(hash,iter)  G4(hash,sst)  G0(keyrange, no migration = control)
#   G1NF = G1 with the export iterator's fill_cache=false (source block-cache pollution control, 2026-09-22)
#   G8(keyrange,sst_copy) = copy-and-register SST shipping (byte copy of the live SSTs, 2026-10-12); G8A = same on aligned SSTs (A/B only)
#
# Topology: shards s0,s1@53 s2,s3@54 ; driver(userclient) here ; HDFS@87/88 ;
#           remote compaction ProCP@53:8020 -> CSA@87/88:8010.
#   [2026-09-17] the CN/CP hosts are now ROLE SLOTS (see "hosts / paths"): s0,s1@$CN_A s2,s3@$CN_B,
#   ProCP@$CP_HOST:8020 (=$CP_ADDR). Defaults reproduce the 53/54 topology above; override via env.
# Per-run reset: kill shards + clear HDFS db dirs + restart CP + restart CSA(87,88).
# Detached-friendly: RUN this script ON node 53 (= the CP host, $CP_HOST) so it survives the driver's
# network drops:
#   ssh 53 'cd .../run; setsid nohup bash run_group.sh >/tmp/run_master.log 2>&1 & echo $!'
# The node running it reaches every other node over the data network with the ssh config in SSH_CONFIG.
# Each group's userclient RUN is itself detached-on-53 + polled (marker /tmp/G.done), so even a
# self-ssh hiccup can't abort it. Results -> $OUT_ROOT/migration_mechanism_{MMDD}_{WL}_{N}/G{x}/ on 53;
# fetch to the Mac afterward. Override knobs via env.
set -u

# ---- site configuration ----
# Every host address, path and account comes from cluster.env in the harness checkout (cluster.env.example documents
# each variable). The same file must sit in the checkout on every node: the ops/ launchers source it there too.
_RG_HARNESS=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
OMG_CLUSTER_ENV=${OMG_CLUSTER_ENV:-$_RG_HARNESS/cluster.env}
if [ -f "$OMG_CLUSTER_ENV" ]; then
  . "$OMG_CLUSTER_ENV"
else
  echo "[run_group] ★$OMG_CLUSTER_ENV not found: copy cluster.env.example to cluster.env and edit it" >&2; exit 1
fi
for _v in OMG_SUBNET OMG_CN_A OMG_CN_B OMG_DRIVER OMG_NN OMG_NODE_ROOT OMG_HARNESS_DIR OMG_ENGINE_SRC OMG_ENGINE_BUILD \
          OMG_JAVA_HOME OMG_HADOOP_HOME OMG_HDFS_USER; do
  [ -n "${!_v:-}" ] || { echo "[run_group] ★$_v is not set in $OMG_CLUSTER_ENV" >&2; exit 1; }
done
OMG_NN_PORT=${OMG_NN_PORT:-9000}
OMG_LOCAL_DIR=${OMG_LOCAL_DIR:-$OMG_NODE_ROOT/local}
OMG_SUBNET_RE=${OMG_SUBNET//./[.]}   # the data-network prefix as an awk regex (picks the NIC to sample)

# ---- knobs (env-overridable) ----
KS=${KS:-10000000}            # key_space (10M*1KB ~= 9.5GiB working set). pilot: KS=1000000
VS=${VS:-1024}
SEED=${SEED:-}                 # [seed 2026-10-20] userclient --seed for LOAD and RUN (threads draw seed+tid). Unset = the
                              #   client default 0xC0FFEE and the command line is byte-identical to before.
RUN_S=${RUN_S:-1200}          # RUN seconds. AT_S=120 trigger => ~1080s post-migration window so the
                              #   one-time migration cost amortizes + the post-burst recovery is observable.
                              #   (was 600 — too short; G5's steady-state win arrived after the window closed.)
AT_S=${AT_S:-120}             # migration trigger (s into RUN)
ALIGN_GROUPS=${ALIGN_GROUPS:-8}     # key_space/8 boundaries (=1.25M,2.5M,..) -> shard & hot-half aligned
ALIGN_BOUNDARIES=${ALIGN_BOUNDARIES:-}  # [relink §26] optional NON-UNIFORM L1+ cut points "b1,b2,..."
                                    # (decimal keys, increasing). Set => overrides the uniform grid on
                                    # G5 (aligned=1) shards only; MIG_PLAN edges must be a subset.
                                    # Empty (default) = legacy uniform ALIGN_GROUPS grid.
L0_BUCKETS=${L0_BUCKETS:-112}       # [BucketLSM] global L0 sub-bucket count = 1 per PHYSICAL core.
                                    # node = 28 cores/socket x 2 sockets = 56 physical (112 logical w/ HT); 2 shards/node
                                    # => 28 physical/shard. 4 shards x 28 = 112 (each shard owns its key-range quarter = 28).
                                    # (224 = 1/logical-cpu was excessive: concurrent compaction is capped at max_bg_jobs=16,
                                    # so >16/shard adds no compaction parallelism, only L0-file count -> hurts SCAN.)
                                    # 112 = 8*14 so sub-buckets nest in align_groups. BucketManager split/merges within each
                                    # shard's groups at runtime. Set per shard by run_group (G5, or all keyrange if BUCKET_ALL=1).
PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}  # [BucketLSM C2/G5 ONLY] parallel BucketFlush WORKER COUNT (>1 => ON, cap=
                                    # min(non-empty buckets, this); raise toward ~56=bucket/shard for max flush
                                    # parallelism). 0/1 => serial. G5(aligned=1) only, baselines unaffected.
                                    # Set PARALLEL_FLUSH=1 to A/B the serial baseline.
PUT_T=${PUT_T:-32}; SCAN_T=${SCAN_T:-64}
# [2026-08-09] PUT in-flight window per put thread. Offered write concurrency = PUT_T*PUT_PIPE.
# Raising concurrency by threads alone pays a block+wake per op, which is the very overhead that
# keeps these nodes below saturation; pipelining amortizes it over PUT_PIPE ops. 1 = old behavior.
PUT_PIPE=${PUT_PIPE:-1}
# [put pools 2026-11-01] 1 = PUT_T split into one pool per shard (worker = tid % NUM_SHARDS); every pool draws the whole
# write stream at the full PUT rate and sends only the records its shard owns, so a write stop on one shard parks only
# that shard's pool (shared pool: every worker ended up holding one PUT at the stopped shard and the other shard's
# offered writes collapsed too -- IBM072 ixp32/ixp64). 0 (default) = shared pool, client argv/RUN_CONFIG byte-identical.
PUT_POOL_PER_SHARD=${PUT_POOL_PER_SHARD:-0}
# [barrier watchdog 2026-11-01] seconds the live arm barrier / cutover barrier wait for source-side PUT acks before giving
# up (client --mig_barrier_watchdog_s). Empty (default) = the client's built-in 30 s / 60 s, argv/RUN_CONFIG byte-identical.
# Set it (e.g. 900) on cells whose SOURCE sits in a pending-compaction write stop at its limit: a PUT inside such a stop can
# wait > 60 s and the 60-s cutover watchdog aborted an otherwise healthy migration (IBM072 iyp16, per-shard pools).
MIG_BARRIER_WATCHDOG_S=${MIG_BARRIER_WATCHDOG_S:-}
# [2026-08-09] Override experiment.conf's scan_max (#keys per SCAN). At VS=128B a 128-key scan
# returns 16KB; at VS=512KB the same scan returns 64MB and the scan traffic buries everything
# else, so a large-value run needs a much smaller bbox. 0 = leave experiment.conf alone.
SCAN_MAX=${SCAN_MAX:-0}
# [2026-08-09] Override experiment.conf's region layout: "center:demand:supply:spread,..."
# (center/spread normalized to key_space; demand=SCAN weight, supply=PUT weight). Lets a run
# choose WHICH kind of key group sits in the migrated range without editing the tracked conf.
REGIONS=${REGIONS:-}
# [YCSB-C] scan | get. 'get' makes the read pool issue single-key OP_GET instead of range scans.
# A scan pays ~4 HDFS reads just seeking the levels regardless of records returned, which dilutes
# the block-cache effect; one GET is one lookup so a cache hit shows 1:1. Read counters/CSVs are
# shared, so in a get run the scan_* columns mean read_*.
READ_OP=${READ_OP:-scan}
TPR=${TPR:-0}; TSR=${TSR:-0}   # [open-loop] target put/scan rate ops/s TOTAL (0 = closed-loop = current default).
                               # Set >0 to inject a FIXED sub-saturation load -> p99 latency becomes the metric,
                               # so migration relieving the hot shard can drop BOTH put-p99 & scan-p99 (no zero-sum).
# [3-pool 2026-08-18] Dedicated GET pool that COEXISTS with PUT_T/SCAN_T, so a run offers
# put:get:scan simultaneously (nutanix 57:41:2, mixgraph ~14:83:3, YCSB-B 5:95). Thread counts are
# the ratio LEVER — tune until userclient's "ACHIEVED op mix" line lands near the target (exact
# enforcement deliberately not built, by design). TGR = open-loop offered GET rate.
# GET_T=0 => pool off => the 2-pool harness byte-identical. read_op=get is unchanged (ycsb_c.sh).
GET_T=${GET_T:-0}; TGR=${TGR:-0}
SCAN_PIPE=${SCAN_PIPE:-1}     # [2026-09-01] per-thread in-flight SCAN window (1 = old synchronous)
GET_PIPE=${GET_PIPE:-1}       # [2026-09-01] per-thread in-flight GET window (1 = old synchronous
                              # behavior). The GET pool was the load generator's remaining syscall
                              # cost once PUT was batched; >1 sends requests in one writev and parses
                              # ~60 responses out of one 64KB read at VS=1KB.
# Workload passthrough (CLI beats experiment.conf's `workload = regions`; empty = leave conf alone).
WORKLOAD=${WORKLOAD:-}          # regions | ycsb | mixgraph | trace
YCSB_DIST=${YCSB_DIST:-}        # zipfian | uniform | hotspot
# [trace-replay 2026-10-17] WORKLOAD=trace: open-loop replay of an RTRACE v1 file built by the converter, in trace order
# (IBM COS 053 first, Twitter memcache c50 later). TRACE_FILE=file path on the driver node (required), TRACE_RATE=total KV ops/s
# (>0 = split over the three pools by record share -- exclusive with TPR/TGR/TSR, single driver only, needs VS=0),
# SCAN_SPLIT=keys per sub-scan (0=off; the server returns a scan as one u32-length message, so the client sends IBM's
# 4,861 x 1 MiB scans in pieces -- not trace-only, works with any workload). All three at defaults = preset command lines byte-identical.
TRACE_FILE=${TRACE_FILE:-}
TRACE_RATE=${TRACE_RATE:-0}
SCAN_SPLIT=${SCAN_SPLIT:-0}
# [trace-order 2026-10-20] TRACE_ORDER=1: order-preserving replay (one dispatcher paces at TRACE_RATE in file order, and
# worker[stream % TRACE_WORKERS] runs its ops one at a time -> no overtaking within a stream (session)). Accepts RTRACE v1/v2.
# TRACE_WORKERS default = PUT_T+GET_T+SCAN_T. Both at defaults (0/empty) = command line byte-identical (the old pool replay).
TRACE_ORDER=${TRACE_ORDER:-0}
TRACE_WORKERS=${TRACE_WORKERS:-}
case "$TRACE_RATE" in *[!0-9]*|'') echo "invalid TRACE_RATE=$TRACE_RATE (integer ops/s)" >&2; exit 1 ;; esac
case "$SCAN_SPLIT" in *[!0-9]*|'') echo "invalid SCAN_SPLIT=$SCAN_SPLIT (integer keys)" >&2; exit 1 ;; esac
case "$TRACE_ORDER" in 0|1) ;; *) echo "invalid TRACE_ORDER=$TRACE_ORDER (0|1)" >&2; exit 1 ;; esac
case "$TRACE_WORKERS" in '') ;; *[!0-9]*|0) echo "invalid TRACE_WORKERS=$TRACE_WORKERS (positive integer)" >&2; exit 1 ;; esac
ZIPF_THETA=${ZIPF_THETA:-}      # e.g. 0.9 (nutanix / YCSB-B)
SHARD_AFFINITY=${SHARD_AFFINITY:-}  # [2026-08-25] 1 = pin each read thread to one shard (tid%N) and
                                # draw only that shard's keys. Default empty/0 = every thread talks to
                                # every shard. Needed for any multi-node CEILING measurement: a read
                                # thread blocks on its reply, so with the shared pool a saturated shard
                                # holds threads that would otherwise be driving the idle one (0824_cpu:
                                # busy shard 101% of its cores, partner 84%). See client_main.cc.
KEY_CLUSTERS=${KEY_CLUSTERS:-}  # [2026-08-24] spread the zipf ranks over N contiguous hot clusters
                                # (default/empty = 1 = rank IS the key, the original behaviour).
                                # Needed for ANY 2-node comparison: with rank=key, key-range sharding
                                # puts 95.6% of a theta=0.99 load on shard 0 and the 2nd node idles.
                                # KEY_CLUSTERS=8 -> 54.6/45.4 across 2 shards. See ycsb.h::PlaceRank.
HOT_SET=${HOT_SET:-}; HOT_OP=${HOT_OP:-}  # hotspot dist: hotspot(0.5,1.0) = uniform over the active half
KR_A=${KR_A:-}; KR_B=${KR_B:-}  # mixgraph two-term-power skew override (conf: kr_a=1 kr_b=25; b>1 = hot at TOP of keyspace)
# [Prefix_dist 2026-09-22] KR_NUM>1 => the paper's key-range ("prefix") model (FAST'20 §7.2, db_bench
# Prefix_dist port in userclient/workload/distributions.h): KR_NUM equal ranges, two-term-exp hotness
# (PFX_A..D, default = paper fit 14.18/-2.917/0.0164/-0.08082 => range#1 ~79% of accesses), ranges shuffled
# to random positions, in-range key power law (KEY_DIST_A/B, default 0.002312/0.3467). Empty/1 = legacy
# single-band TwoTermPowerHotspot (KR_A/KR_B) — byte-identical to every run before this date. The hot
# range's position is printed in run.log ('[mixgraph] rank1 ...'); plan MIG_LO/HI from
# `build/userclient --workload=mixgraph --keyrange_num=$KR_NUM --key_space=$KS --dump_keyranges=1`.
KR_NUM=${KR_NUM:-}; PFX_A=${PFX_A:-}; PFX_B=${PFX_B:-}; PFX_C=${PFX_C:-}; PFX_D=${PFX_D:-}
KEY_DIST_A=${KEY_DIST_A:-}; KEY_DIST_B=${KEY_DIST_B:-}
CSA_TASKS=${CSA_TASKS:-$(( 4 * L0_BUCKETS / 2 ))}  # per-CSA concurrent compaction cap = all-shard buckets / 2 CSAs (default 5 is way too few)
PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}           # ProCP queue depth before shedding compaction to LOCAL CN (procp default=5).
                                                   # 5 made the post-migration burst (~85 tasks) fall back to CN entirely
                                                   # (Distributed=0/Fallback=85) -> CN CPU choked foreground. 1024 >> burst so
                                                   # the burst offloads to the idle CSAs (disaggregation). max_reschedule stays
                                                   # the real "CSA saturated" valve. (env -> start_cp.sh -> procp_server)
MAX_BG=${MAX_BG:-$L0_BUCKETS}                       # per-shard bg compaction pool = bucket count (CLI-overrides experiment.conf max_bg_jobs)
MAX_SUBC=${MAX_SUBC:-0}                             # [put_offload] max_subcompactions CLI override (0 = leave experiment.conf's value, default 8).
                                                    # Raise together with MAX_BG when forcing max offload: more concurrent remote tasks
                                                    # AND more intra-task parallelism on the CSA side. CLI wins over conf (config.h).
WB_MB=${WB_MB:-0}                                   # [put_frontier] write_buffer_mb CLI override (0 = leave experiment.conf's, 1024).
                                                    # The memtable-only arm sizes this so the memtable NEVER fills in-window:
                                                    # no fill -> flush=0 -> L0=0 -> compaction & every stall trigger structurally
                                                    # absent (receipt: kgstats flush_wr_mb/l0_files/stall_total_us all 0).
MAX_WBN=${MAX_WBN:-0}                               # [put_frontier] max_write_buffer_number CLI override (0 = conf/code default 2)
PERF_SAMPLE=${PERF_SAMPLE:-0} # [perfprobe] N>0 => serverclient samples 1/N OP_PUTs under PerfContext and logs raw
GET_PERF_SAMPLE=${GET_PERF_SAMPLE:-0} # [getprobe] N>0 => same for 1/N OP_GETs (read-path decomposition)
SCAN_PERF_SAMPLE=${SCAN_PERF_SAMPLE:-0} # [scanprobe 2026-09-22] N>0 => 1/N OP_SCANs under PerfContext -> spsamples_s*.csv
                                      # (foreground per-scan block-cache hits / block reads + engine wall; GET twin = gpsamples)
MIG_ITER_FILL_CACHE=${MIG_ITER_FILL_CACHE:-1} # [iter-cache 2026-09-22] 0 => key-iteration export (G1/G3) reads the victim with
                                      # fill_cache=false: same reads, NO source block-cache inserts (attribution control for the
                                      # cache-pollution cell). 1 = stock RocksDB iterator (pollutes). Server also logs
                                      # '[iter-cache] ... hits= reads= (MB)' = the iterator's own cache traffic; kgstats mig_* cols.
DST_L0_STOP=${DST_L0_STOP:-}          # [dst-bulk 2026-09-22] non-empty => the MIGRATION DESTINATION shard ($MIG_DST) ONLY runs with
DST_L0_SLOW=${DST_L0_SLOW:-}
LIVE_LIFT_BARRIER=${LIVE_LIFT_BARRIER:-0} # [1102] 1 => client --live_lift_barrier=1 + server --live_lift_barrier=1: before the live arm / cutover barriers the
                                      # coordinator lifts the SOURCE's stall triggers (OP 31) so parked PUTs land at once; restored at the export / SETOWN(0)
LIVE_DST_LIFT=${LIVE_DST_LIFT:-0}         # [1102] 1 => serverclient --live_dst_lift=1 on every shard: the live copy DESTINATION lifts its write-stall
                                      # triggers while copied data lands and restores them at the flip (copy fast, pay the stall after)
COPY_SRC_RECLAIM=${COPY_SRC_RECLAIM:-0}   # [1102] 1 => serverclient --copy_src_reclaim=1 on every shard: after a COPY transfer the source deletes
                                      # the whole SST files inside the dropped range at SETOWN(0) (DeleteFilesInRange; relink exports untouched)
PCB_STOP_GB=${PCB_STOP_GB:-}          # [1031] --pending_stop_gb=N on EVERY shard: pending-compaction STOP limit in GiB (empty = RocksDB 256 GB)          # --l0_stop=$DST_L0_STOP --l0_slowdown=${DST_L0_SLOW:-$DST_L0_STOP} (bulk-ingest mode: no L0
                                      # write stop while it re-ingests the victim). 0922 _3: at 450 MB/s the dst hit the per-bucket
                                      # L0 stop (12 files) after ~20 s and the export went stop-and-go (30 GB in 579 s, slower than
                                      # the 114 MB/s pilot). Source shard + every other shard keep experiment.conf's 8/12. Single
                                      # MIG_DST only (MIG_PLAN with several destinations is not covered).
MIG_ITER_READAHEAD_MB=${MIG_ITER_READAHEAD_MB:-0} # [iter-readahead 2026-09-22] N>0 => key-iteration export iterator uses a fixed
                                      # readahead_size of N MiB (stock auto-readahead caps at 256 KiB = one ~2 ms HDFS read per
                                      # 256 KiB => 125 MB/s ceiling in the 0922 pilot). Export path only; 0 = byte-identical.
CDF_MIG_WINDOWS=${CDF_MIG_WINDOWS:-0}  # [mig tail windows 2026-10-11] W>0 => client per-op GET/SCAN/PUT latency CDFs for
                                       # [mig_at-W, mig_at) / [mig_at, flip] (+ ops parked by a stop window) / (flip, flip+W],
                                       # keyed by issue time -> {get,scan,put}_cdf_mig_{before,during,after}.csv + '[mig-tail]' lines
                                       # in run.log. 0 (default) = off, userclient argv unchanged.
LAT_BIN_MS=${LAT_BIN_MS:-0}           # [lat-bins 2026-10-27] B>0 => client counts EVERY completed GET/PUT/SCAN into per-B-ms histograms
                                      # by issue time x op x serving shard x key class (1 = key in LAT_BIN_RANGE) -> latency_bins.csv
                                      # (no sampling; percentiles per bin exact up to 2^(1/16) buckets). 0 (default) = off, argv unchanged.
RELINK_WINDOW_WAIT_MS=${RELINK_WINDOW_WAIT_MS:-0}  # [relink window wait 2026-10-27] W>0 => a live-relink GET that misses at both repair hops keeps
                                      # retrying (2 ms) for up to W ms instead of completing empty; 0 (default) = off, argv unchanged.
LIVE_ARM_BARRIER=${LIVE_ARM_BARRIER:-0}  # [live arm barrier 2026-10-28] 1 => (MIG_MODE=live) the coordinator waits, right after the arm,
                                      # until every PUT routed before it is acknowledged, then sends the export: no pre-arm PUT can
                                      # apply at the source after the export / memtable-extract snapshot (= lost at the dst).
                                      # 0 (default) = off, argv unchanged. Ignored under stopgo (its quiesce already covers it).
LIVE_SRC_DROP_DELAY_S=${LIVE_SRC_DROP_DELAY_S:-0}  # [live src drop delay 2026-10-28] D>0 => (MIG_MODE=live, iter/sst) the source drops the
                                      # moved range D s after the flip, not at once, so GETs/SCANs routed to it before the flip are not
                                      # refused by its ownership check (spurious post-flip empties). 0 (default) = off, argv unchanged.
LIVE_COPY_REDIRECT=${LIVE_COPY_REDIRECT:-0}  # [live copy redirect 2026-10-28] 1 => (MIG_MODE=live, iter/sst) a GET the source refuses after
SCAN_REDIRECT=${SCAN_REDIRECT:-0}  # [scan redirect 2026-10-30] 1 => a SCAN answered with 0 rows by the shard that no longer owns the range (in flight
                                  # across the flip; copies and relink) is re-read once at the current owner. run.log: "SCAN redirect: attempts= recovered="
                                  # and "relink SCAN double-read: ops= extra_sub_requests=" (the latter is counted regardless of this knob).
                                      # the flip (stale route) is read once more at the current owner, like a MOVED retry. 0 = off.
RELINK_CATCHUP=${RELINK_CATCHUP:-0}  # [relink catch-up 2026-10-30] 1 => (MIG_MODE=live, transfer=relink) userclient --relink_catchup=1: OMG runs under the copy
                                      # baselines' protocol -- group reads+writes stay at the source during the relink and the writes enter MigBuffer, then
                                      # catch-up -> FORBIDDEN barrier -> final drain -> dst SETOWN -> flip (no arm-time redirect, no in-window double read).
                                      # Why: a 1:1 live comparison needs one protocol for all three mechanisms. 0 (default) = argv/RUN_CONFIG byte-identical.
COPY_DOUBLE_READ=${COPY_DOUBLE_READ:-0}  # [double-read copies 2026-10-30] 1 => (MIG_MODE=live, transfer iter|sst_copy) userclient --copy_double_read=1 +
                                      # every server --import_dirty_guard=1: the copy baselines under relink's ownership-first protocol (dst owns the
                                      # group from the arm, group writes go to it, GETs double-read dst-then-source on a miss, SCANs merge both sides,
                                      # no catch-up / barrier). Write-heavy workloads are compared this way. 0 (default) = byte-identical.
LAT_BIN_RANGE=${LAT_BIN_RANGE:-}      # [lat-bins] lo:hi of key class 1; empty = MIG_LO:MIG_HI (also in a no-migration group)
PHASE_WINDOWS=${PHASE_WINDOWS:-}      # [src-phase 2026-09-22] a:b (run-relative s) => client bins per-shard GET/SCAN CDFs into
                                      # P1=[0,a) P2=[a,b) P3=[b,end) regardless of migration (so G0 bins like the G1 run);
                                      # empty => migration-derived (P2 = [AT_S, flip]). Output: per_shard_phase.csv + {get,scan}_cdf_s<i>_P<k>.csv
WALL_STATS=${WALL_STATS:-1}   # [wallstats 2026-09-07] 1 => serverclient times EVERY PUT (read/put/ack, cheap clocks)
                              # -> kgstats ws_* columns. Full-population mean of `put` vs the 1/N PerfContext
                              # sample mean = the sampling error; 0 = off (byte-identical hot path).
                              # [2026-10-18] default ON: the server-side throughput figures need every run's
                              # PUT engine time (mixgraph / IBM cells without it had to be re-run). It is a
                              # measurement on every group alike (a few steady_clock reads per PUT), not an engine
                              # feature, so the isolation invariant is untouched; WALL_STATS=0 restores the old path.
PUT_RTT=${PUT_RTT:-0}         # [put_rtt 2026-09-07] 1 => userclient records per-PUT send->ack rtt and the
                              # prev-ack->send client gap -> put_rtt_timeseries.csv. Meant for PUT_PIPE=1 cells:
                              # 256/put_rate = cli + rtt, rtt - server(read+put+ack) = network. 0 = off.
                              # rows to /tmp/${RTAG}_${G}_pcsamples_s<i>.csv (frontend decomposition: write-group wait vs
                              # memtable insert vs leader pre/post vs flush-sched vs mutex). 0 = off (default).
TRACE=${TRACE:-0}             # [comptrace] 1 => per-compaction/flush event trace -> /tmp/comptrace_s<i>.csv on each shard.
                              # Default 0 (off) => baselines byte-identical. Enable for a G5-vs-G0 dst-compaction probe;
                              # the `par`=cpu/elapsed column shows if dst runs ONE single-threaded coarse L0->L1 job.
                              # in_files/out_files columns also give per-job provenance (migrated-in vs locally-born).
PHASE=${PHASE:-1}             # [migphase] 1 => per-phase migration trace -> /tmp/${RTAG}_${G}_migphase_s<i>.csv on each shard.
                              # Records ONLY inside a migration (the steady-state cost is one bool test), and gives the
                              # P0..P5 decomposition every mechanism is drawn with. 0 restores the pre-instrumentation path.
REMOTE=${REMOTE:-1}           # remote compaction (CP->CSA). 0 = local (87/88 just HDFS)
BUCKET_ALL=${BUCKET_ALL:-0}   # [BucketLSM] 0 = engine ON only on G5(aligned) — isolation default. 1 = L0-bucketing
                              # (l0_bucket_count + parallel_split_flush) ON for ALL keyrange groups so the ENGINE is
                              # held constant and ONLY the migration method (transfer) varies. aligned-SST stays G5-only.
GRPS=${GRPS:-"G5 G1 G2 G3 G4 G0"}   # NOTE: not 'GROUPS' — that's a bash builtin (user GID array)!
DATE=${DATE:-$(date +%m%d)}   # MMDD
# [2026-08-10] Workload tag in the run directory: migration_mechanism_{MMDD}_{WL}_{N}. Without it
# a folder name says nothing about which workload produced it, and these runs are only comparable
# within a workload -- a YCSB-E number next to a YCSB-C number is meaningless. Presets set it
# (run/ycsb_e.sh -> WL=e). Empty keeps the old {MMDD}_{N} form.
WL=${WL:-}
# resharding scenario (keyrange): move s0's hot upper-half [KS/8*2, KS/4) -> s2
# ★ dst=s2 is on NODE 54 (s0,s1=node53 ; s2,s3=node54). Moving 0->1 stayed *inside* node53
#   (which also runs CP+CN) so node-level load never shifted -> can't show resharding's win.
#   0->2 actually offloads the hot keygroup from node53 to the idle node54. relink dst on 54 is
#   fine: SSTs live on storage nodes 87/88; the StorageCP refcount proxy is centralized on 53.
MIG_SRC=${MIG_SRC:-0}; MIG_DST=${MIG_DST:-2}
# [multi-mig 2026-08-25] ROUTER_KS: routing key space for BOTH the client router and the servers'
# key_space (DefaultOwner / aligned-SST / L0 buckets all use it). 0 = KS (legacy). Set N*KS so every
# real key [0,KS) defaults to shard 0 = the scale-out before-state (one shard owns all, rest empty).
# MIG_PLAN: "lo:hi:dst[,lo:hi:dst...]" = N sequential relinks from MIG_SRC (overrides MIG_LO/HI/DST).
ROUTER_KS=${ROUTER_KS:-0}
MIG_PLAN=${MIG_PLAN:-}
# [par-mig 2026-11-13] MIG_PLAN_PARALLEL=1: the MIG_PLAN entries run CONCURRENTLY inside ONE stop-and-go window
# (userclient --migrate_plan_parallel=1: one pause / arm / flip for the union of the ranges; per entry its own destination
# import pin, GSN window, OP_MIG_EXPORT session and SETOWN). Needs MIG_MODE=stopgo STOPGO_SCOPE=all, a key-range group of
# G1 (iter) | G8 (sst_copy) | G5 in place (relink), sorted contiguous entries with ONE destination = MIG_DST, and
# MIG_LO:MIG_HI = their union (probes, lat-bins and the run record then describe the whole move). Readout: run.log
# '[par-mig] job i/N ... time=' lines, migration_parallel.csv (one row per job) and par_j<i>_time_s in
# migration_breakdown.csv. The servers are unchanged; for G5 give every job a memtable landing slot
# (MIG_MEMTABLE_POOL_SLOTS >= entries on both CNs) and a cache-handoff queue slot (MIG_CACHE_MAX_PENDING >= entries).
# Default 0 = the sequential plan, byte-identical.
MIG_PLAN_PARALLEL=${MIG_PLAN_PARALLEL:-0}
case "$MIG_PLAN_PARALLEL" in
  0) ;;
  1) [ -n "$MIG_PLAN" ] || { echo "MIG_PLAN_PARALLEL=1 needs MIG_PLAN=lo:hi:dst[,lo:hi:dst...]" >&2; exit 1; } ;;
  *) echo "unknown MIG_PLAN_PARALLEL=$MIG_PLAN_PARALLEL (0|1)" >&2; exit 1 ;;
esac
# [scale-in 2026-10-22] INIT_OWN="lo:hi:shard[,...]" (key-range groups only): the run STARTS with each [lo,hi) owned by
# `shard` instead of its even-split owner -- the after-state of an earlier move (scale-in = the scale-out's moved range
# loaded on its destination, then moved back with MIG_SRC/MIG_DST swapped). userclient --init_own: LOAD sends SETOWN
# add=1/add=0 before the first PUT and routes the range to `shard`; LOAD and RUN fold it into the router. Servers are
# unchanged (the SETOWN deltas are the ones a finished migration leaves). Empty = flag not passed = byte-identical.
INIT_OWN=${INIT_OWN:-}
MIG_LO=${MIG_LO:-$(( KS/4/2 ))}; MIG_HI=${MIG_HI:-$(( KS/4 ))}   # default [1.25M,2.5M)=g1=s0 upper half (r1).
                                                 # env-override e.g. MIG_LO=0 MIG_HI=1250000 to migrate the LOWER
                                                 # half g0=[0,1.25M) (r0, the highest-scan region) instead.
MIG_BUCKETS="${ALIGN_GROUPS}:2,3"                 # hash equiv: move 2 of 8 buckets (~25%)
# [stopgo §26] live | stopgo. stopgo = at migration start the src/dst servers stop their foreground (OP_PAUSE,
# every op pending) -> transfer (same wire sequence per strategy) -> OP_RESUME. Common to all 4 strategies.
# Default live = byte-identical to before. Both the serverclient --stopgo=1 gate and the userclient --mig_mode
# are wired here (stopgo needs the new serverclient — an old server drops the connection on OP_PAUSE).
# ★ RUN_S sizing (spec §10 #6): for stopgo iter/sst/sst_all the stop = the transfer time (0812 measured 1813~2862 s),
#   so make RUN_S large, >= AT_S + worst transfer + tail (e.g. RUN_S=4200). If needed, MIG_BUDGET_S adds
#   slack to the poll budget.
MIG_MODE=${MIG_MODE:-live}
# Coordinator journal latency experiment. Only the main driver of a migrating
# relink group gets these options; baseline groups keep logging disabled.
MIGRATION_LOG_MODE=${MIGRATION_LOG_MODE:-off}
MIGRATION_LOG_ROOT=${MIGRATION_LOG_ROOT:-}
MIGRATION_LOG_SYNC=${MIGRATION_LOG_SYNC:-barriers}
case "$MIGRATION_LOG_MODE" in
  off|noop|hdfs) ;;
  *) echo "MIGRATION_LOG_MODE must be off|noop|hdfs" >&2; exit 1 ;;
esac
case "$MIGRATION_LOG_SYNC" in
  barriers|each) ;;
  *) echo "MIGRATION_LOG_SYNC must be barriers|each" >&2; exit 1 ;;
esac
if [ "$MIGRATION_LOG_MODE" != off ] && [ "$MIG_MODE" != stopgo ]; then
  echo "MIGRATION_LOG_MODE=$MIGRATION_LOG_MODE requires MIG_MODE=stopgo" >&2
  exit 1
fi
if [ "$MIGRATION_LOG_MODE" = hdfs ]; then
  # This URI crosses two remote shell parsers. Admit only literal URI characters
  # so the new option cannot expand into shell syntax in the existing launcher.
  if [[ ! "$MIGRATION_LOG_ROOT" =~ ^hdfs://[A-Za-z0-9._:-]+/[A-Za-z0-9._/-]+$ ]]; then
    echo "MIGRATION_LOG_ROOT must be hdfs://host:port/path using letters, digits, '.', '_', '-', ':', '/'" >&2
    exit 1
  fi
fi
MIG_BUDGET_S=${MIG_BUDGET_S:-0}   # extra poll-budget slack (s): budget = 2*RUN_S+600+MIG_BUDGET_S
# [write-once shipping 2026-08-19] chunk buffer (MB) of G7 (sst_merged). 0=unlimited=one merged SST
# (the write-once sst). A smaller value cuts it into several key-disjoint chunks shipped in order (peak memory = one buffer).
MIG_BUFFER_MB=${MIG_BUFFER_MB:-0}
# [sst_all pipeline 2026-09-18] src export pipeline depth of G6 (sst_all = per-file write-once install).
# 0 (default) = the old serial loop (extract i → ship i → dst install ack i → extract i+1); server argv and RUN_CONFIG byte-identical.
# N>0 = serverclient --sst_pipeline_depth=N: while the dst writes and registers file i, the extract thread pre-cuts files
# i+1..i+N into MemEnv (bounded queue of N, ship order = file order, same GSN assignment). Window ≈ sum → max
# (measured on 16 GB/249 files: P1_extract 117 s vs P2_ship+P3_install 137 s → the serial 258 s should drop to ~140 s).
# Peak memory = N+2 MemEnv slices (N queued + 1 extracting + 1 shipping). sst_all only — other transfers (sst_copy included) do not read it.
SST_PIPELINE_DEPTH=${SST_PIPELINE_DEPTH:-0}
# [sst_copy 2026-10-12] src copy streams of G8 (sst_copy = copy live SST bytes → one dst write → register at the original level).
# 1 (default) = one data connection copies the files in order (server argv, RUN_CONFIG byte-identical); N>1 = serverclient --mig_copy_streams=N:
# the src opens N-1 more data connections to the dst and copies each level's files on N threads (barrier per level batch, deepest level first).
# sst_copy only -- other transfers do not read it. SST_PIPELINE_DEPTH, conversely, is sst_all only (sst_copy ignores it).
MIG_COPY_STREAMS=${MIG_COPY_STREAMS:-1}
# [iter streams 2026-10-28] key iteration (G1/G3, key-range, tcp): N>1 = serverclient --mig_iter_streams=N: the source cuts the group
# into N byte-balanced sub-ranges and exports them on N data conns in parallel from ONE snapshot (the dst is unchanged).
# 1 (default) = one iterator, one conn; server argv and RUN_CONFIG byte-identical.
MIG_ITER_STREAMS=${MIG_ITER_STREAMS:-1}
case "$MIG_ITER_STREAMS" in *[!0-9]*|'') echo "invalid MIG_ITER_STREAMS=$MIG_ITER_STREAMS (1..64)" >&2; exit 1 ;; esac
if [ "$MIG_ITER_STREAMS" -lt 1 ] || [ "$MIG_ITER_STREAMS" -gt 64 ]; then echo "invalid MIG_ITER_STREAMS=$MIG_ITER_STREAMS (1..64)" >&2; exit 1; fi
case "$MIG_COPY_STREAMS" in *[!0-9]*|'') echo "invalid MIG_COPY_STREAMS=$MIG_COPY_STREAMS (1..64)" >&2; exit 1 ;; esac
if [ "$MIG_COPY_STREAMS" -lt 1 ] || [ "$MIG_COPY_STREAMS" -gt 64 ]; then echo "invalid MIG_COPY_STREAMS=$MIG_COPY_STREAMS (1..64)" >&2; exit 1; fi
# [sst_copy pipeline 2026-10-16] MIG_COPY_PIPELINE=1 (sst_copy, single stream only): the src does not wait for the dst's write+register
# ack per file and sends them all back-to-back (OP 30). On the src a reader thread opens the files in order and keeps reading 64 MiB pieces
# (up to MIG_COPY_PIPE_READAHEAD pieces ahead, default 4); while receiving, the dst's MIG_COPY_PIPE_WRITERS threads (default 1) write
# once to HDFS, and files are registered one at a time in arrival order (same order, level, GSN as the serial loop). MIG_COPY_PIPE_BUF_MB
# (default 4096) = cap on bytes the dst holds received but not yet written. 0 (default) = server argv and RUN_CONFIG byte-identical. The dst
# knobs are read by the server that receives OP 30, so they are passed to every server.
# [sst_copy pipe readers 2026-10-16] MIG_COPY_PIPE_READERS=N (1..16, default 1 = the old single reader thread, argv byte-identical):
# N src reader threads claim the units strictly in ship order and read them from HDFS concurrently (same stream and wire; in the W=16 cells
# the dst sat idle while the src's single ~340 MB/s HDFS read stream was the bottleneck). PIPELINE=1 only.
MIG_COPY_PIPELINE=${MIG_COPY_PIPELINE:-0}
MIG_COPY_PIPE_WRITERS=${MIG_COPY_PIPE_WRITERS:-1}
MIG_COPY_PIPE_BUF_MB=${MIG_COPY_PIPE_BUF_MB:-4096}
MIG_COPY_PIPE_READAHEAD=${MIG_COPY_PIPE_READAHEAD:-4}
MIG_COPY_PIPE_READERS=${MIG_COPY_PIPE_READERS:-1}
# [sst_copy L0 dump 2026-10-30] MIG_COPY_L0=1 (sst_copy, G8): serverclient --mig_copy_l0=1 -- registers every copied file and the memtable slice
# at the dst's L0, not at the original level, each with its own GSN (ship order). Plain SST shipping drops the shipped files into L0 as they
# are -- registering at the original level was our design (relink's register path) leaking into the baseline, and is why SST shipping never
# hit a write stall. 0 (default) = the copy-and-register used so far, server argv and RUN_CONFIG byte-identical.
MIG_COPY_L0=${MIG_COPY_L0:-0}
case "$MIG_COPY_L0" in 0|1) ;; *) echo "invalid MIG_COPY_L0=$MIG_COPY_L0 (0|1)" >&2; exit 1 ;; esac
# [sst_copy whole 2026-11-04] MIG_COPY_WHOLE=1 (sst_copy, G8, needs MIG_COPY_L0=1): serverclient --mig_copy_whole=1 -- copies every file
# that overlaps the range whole (bytes as-is), even across a boundary. No L0 copy-extract (one thread merging all overlapping L0 before any file
# ships -- 28.7 s of the 73.6-s copy in Nutanix live nlm195) and no boundary L1+ slices. The dst's OwnershipFilter drops the out-of-range keys.
# With no level wait and no one-stream L0 batch, MIG_COPY_STREAMS streams send every file (+ memtable slice) in parallel from one queue (OP 33,
# the dst only writes); at the end the dst registers the whole set at once (OP 34, one MANIFEST write). nlm195 kept only 23.8 of 64 streams busy.
# Cannot be combined with MIG_COPY_PIPELINE=1.
# 0 (default) = server argv and RUN_CONFIG byte-identical.
MIG_COPY_WHOLE=${MIG_COPY_WHOLE:-0}
case "$MIG_COPY_WHOLE" in 0|1) ;; *) echo "invalid MIG_COPY_WHOLE=$MIG_COPY_WHOLE (0|1)" >&2; exit 1 ;; esac
if [ "$MIG_COPY_WHOLE" = 1 ] && [ "$MIG_COPY_L0" != 1 ]; then echo "MIG_COPY_WHOLE=1 needs MIG_COPY_L0=1" >&2; exit 1; fi
if [ "$MIG_COPY_WHOLE" = 1 ] && [ "${MIG_COPY_PIPELINE:-0}" = 1 ]; then echo "MIG_COPY_WHOLE=1 cannot run with MIG_COPY_PIPELINE=1" >&2; exit 1; fi
case "$MIG_COPY_PIPELINE" in 0|1) ;; *) echo "invalid MIG_COPY_PIPELINE=$MIG_COPY_PIPELINE (0|1)" >&2; exit 1 ;; esac
for _pv in MIG_COPY_PIPE_WRITERS MIG_COPY_PIPE_BUF_MB MIG_COPY_PIPE_READAHEAD MIG_COPY_PIPE_READERS; do
  case "${!_pv}" in *[!0-9]*|'') echo "invalid $_pv=${!_pv}" >&2; exit 1 ;; esac
done
if [ "$MIG_COPY_PIPE_READERS" -lt 1 ] || [ "$MIG_COPY_PIPE_READERS" -gt 16 ]; then
  echo "invalid MIG_COPY_PIPE_READERS=$MIG_COPY_PIPE_READERS (1..16)" >&2; exit 1
fi
if [ "$MIG_COPY_PIPELINE" = 1 ] && [ "$MIG_COPY_STREAMS" -gt 1 ]; then
  echo "MIG_COPY_PIPELINE=1 is the single-stream pipelined copy: it cannot be combined with MIG_COPY_STREAMS=$MIG_COPY_STREAMS" >&2; exit 1
fi
if [ "$MIG_COPY_PIPELINE" != 1 ] && [ "$MIG_COPY_PIPE_READERS" -gt 1 ]; then
  echo "MIG_COPY_PIPE_READERS=$MIG_COPY_PIPE_READERS feeds the pipelined copy: it needs MIG_COPY_PIPELINE=1" >&2; exit 1
fi
# [cache policy 2026-09-20] a single arm selector for relink's cache/metadata transfer policy.
# The old pile of independent gates (RELINK_PRELOAD_THREADS / RELINK_DEFER_PRELOAD) is gone:
#   - preload is no longer an option. Files registered by relink are never opened inside LogAndApply;
#     they are opened lazily on first read (CaaS-LSM db/version_builder.cc). The project rule that
#     max_open_files is finite makes this unconditional.
#   - MIG_WARMUP was OFF by default on the server but forced ON by run/ycsb_e_stopgo_sweep.sh, so the old figure set
#     mixed warm-on and warm-off cells. Taking one arm name and printing it in the server banner prevents that.
# The arms are cumulative: each one includes the arms listed before it.
#   none        baseline 1. Moves no cache/metadata state at all (the dst reads everything itself).
#   meta        + 6 table stats per file (48 B/file) carried in the register RPC.
#   meta_table  + sends the source-resident table-cache metadata on a separate async stream,
#                 and the dst admits the resident+incoming union in its current level order.
#   full        + block-cache data block handoff (CacheDumper path). Default = our policy.
# G0/G1/G2 never take the relink export path, so the value has no effect on them.
# Legacy compatibility: old scripts that set MIG_WARMUP but not MIG_CACHE_POLICY (run/ycsb_e_stopgo_sweep.sh etc.)
# are mapped the same way as on the server — MIG_WARMUP=0 -> meta, anything else -> full.
if [ -z "${MIG_CACHE_POLICY:-}" ]; then
  if [ "${MIG_WARMUP:-}" = "0" ]; then MIG_CACHE_POLICY=meta; else MIG_CACHE_POLICY=full; fi
fi
case "$MIG_CACHE_POLICY" in
  none|meta|meta_table|full) ;;
  *) echo "unknown MIG_CACHE_POLICY=$MIG_CACHE_POLICY (none|meta|meta_table|full)" >&2; exit 1 ;;
esac
# [table-cache policy] the server rejects -1 (the RocksDB default) and exits. experiment.conf's
# max_open_files is the default; overriding it here gives a per-arm sweep. For the policy to have any effect, it
# must be below the measured number of registered files (321~858 per cell).
MAX_OPEN_FILES=${MAX_OPEN_FILES:-}
# Optional cache-plane bounds. Keep an unset knob unset so the server owns the
# default, but forward every explicit experiment override to BOTH the initial
# launch and the readiness-restart path. In particular, an 8GiB cache A/B must
# be able to raise the default 4GiB block-stream ceiling without editing this
# harness again.
MIG_CACHE_MAX_ENTRY_MB=${MIG_CACHE_MAX_ENTRY_MB:-}
MIG_BLOCK_CACHE_MAX_ENTRIES=${MIG_BLOCK_CACHE_MAX_ENTRIES:-}
MIG_BLOCK_CACHE_MAX_TOTAL_MB=${MIG_BLOCK_CACHE_MAX_TOTAL_MB:-}
MIG_TABLE_CACHE_MAX_TOTAL_MB=${MIG_TABLE_CACHE_MAX_TOTAL_MB:-}
MIG_CACHE_MAX_PENDING=${MIG_CACHE_MAX_PENDING:-}
MIG_CACHE_IO_TIMEOUT_S=${MIG_CACHE_IO_TIMEOUT_S:-}
MIG_CACHE_TOTAL_TIMEOUT_S=${MIG_CACHE_TOTAL_TIMEOUT_S:-}
# [rdma pull 2026-09-23] transport of the 'full' arm's block-cache handoff (OP 20). tcp (default, the old source push,
# bit-identical) | rdma (the destination pulls from the source heap with one-sided RDMA READ). A server built without
# it (no HAVE_IBVERBS) is startup-fatal on rdma; the banner prints block_transport=/rdma_built= (A/B gate).
# [rdma push 2026-09-23] rdma_push = SOURCE-driven one-sided RDMA WRITE (the source WRITEs the blocks its catalog+arena filter picked
# straight into the receive region the dst registered with REMOTE_WRITE; the dst admits them only after done). Prerequisites (device,
# arena) are the same as for rdma; banner block_transport=rdma_push.
MIG_CACHE_TRANSPORT=${MIG_CACHE_TRANSPORT:-}
case "${MIG_CACHE_TRANSPORT:-tcp}" in
  tcp|rdma|rdma_push) ;;
  *) echo "unknown MIG_CACHE_TRANSPORT=$MIG_CACHE_TRANSPORT (tcp|rdma|rdma_push)" >&2; exit 1 ;;
esac
# [rdma arena 2026-09-23] where the source's block-cache payload lives. Measured (0923, 53<->54, 200k 4 KiB blocks, 819 MB):
# implicit ODP needs a 4.1~4.3 s prefetch (~22 us per block), or else the pull takes 22 s on first-touch faults, with or without THP;
# whereas registering an mmap+MADV_HUGEPAGE region once at startup as pinned (REMOTE_READ) takes 0.03~0.05 s/3.3 GB, pull 10.7 GB/s.
# So the server allocates the cache's data blocks from that region (PinnedArena, LRUCacheOptions::memory_allocator).
#   MIG_CACHE_ARENA=0|1          default: 1 if transport=rdma, else 0. An explicit value wins → turn the arena on even under tcp/none
#                                to measure its baseline effect with a G0 A/B (arena on/off, no migration). Banner arena=1|0.
#   MIG_CACHE_ARENA_SLACK_PCT=N  region = cache_mb*(100+N)/100 (server default 25).
#   MIG_CACHE_ARENA_HUGE=0|1     MADV_HUGEPAGE (server default 1; 0 = 4 KiB pages, to compare their 0.6 s registration).
#   MIG_CACHE_RDMA_MEMORY=arena|odp  arena (default): the catalog skips blocks outside the arena (arena_skipped=N), no prefetch;
#                                odp = fallback to the previous behavior (whole-address-space implicit-ODP MR + ibv_advise_mr).
MIG_CACHE_ARENA=${MIG_CACHE_ARENA:-}
case "${MIG_CACHE_ARENA:-0}" in
  0|1) ;;
  *) echo "unknown MIG_CACHE_ARENA=$MIG_CACHE_ARENA (0|1)" >&2; exit 1 ;;
esac
MIG_CACHE_ARENA_SLACK_PCT=${MIG_CACHE_ARENA_SLACK_PCT:-}
MIG_CACHE_ARENA_HUGE=${MIG_CACHE_ARENA_HUGE:-}
case "${MIG_CACHE_ARENA_HUGE:-1}" in
  0|1) ;;
  *) echo "unknown MIG_CACHE_ARENA_HUGE=$MIG_CACHE_ARENA_HUGE (0|1)" >&2; exit 1 ;;
esac
MIG_CACHE_RDMA_MEMORY=${MIG_CACHE_RDMA_MEMORY:-}
case "${MIG_CACHE_RDMA_MEMORY:-arena}" in
  arena|odp) ;;
  *) echo "unknown MIG_CACHE_RDMA_MEMORY=$MIG_CACHE_RDMA_MEMORY (arena|odp)" >&2; exit 1 ;;
esac
# [rdma bulk 2026-09-23] MIG_CACHE_RDMA_MODE=selective|bulk — transport=rdma (pull) only. selective (default) =
# the old pull as is (one READ per block). bulk = the dst reads the whole src arena region through a window of eight 64 MiB READs
# and filters it locally by the catalog (ack bytes = region bytes read). The server is startup-fatal when it is combined with
# tcp/rdma_push/odp; banner rdma_mode=selective|bulk (A/B gate).
MIG_CACHE_RDMA_MODE=${MIG_CACHE_RDMA_MODE:-}
case "${MIG_CACHE_RDMA_MODE:-selective}" in
  selective|bulk) ;;
  *) echo "unknown MIG_CACHE_RDMA_MODE=$MIG_CACHE_RDMA_MODE (selective|bulk)" >&2; exit 1 ;;
esac
if [ "${MIG_CACHE_RDMA_MODE:-selective}" = bulk ] && [ "${MIG_CACHE_TRANSPORT:-tcp}" != rdma ]; then
  echo "MIG_CACHE_RDMA_MODE=bulk needs MIG_CACHE_TRANSPORT=rdma (got '${MIG_CACHE_TRANSPORT:-tcp}')" >&2; exit 1
fi
# [push src 2026-09-27] MIG_CACHE_PUSH_SRC=arena|stage|pin — where the SOURCE side of rdma_push reads the WRITE payload
# from. Decision (0927): PinnedArena (putting the block-cache allocator in registered memory) stays out of the paper — the
# block cache's memory layout must not be touched. Hence two arena-free sources:
#   arena (server default; empty = unchanged) = current behavior: WRITE straight from the arena slot with the arena lkey.
#   stage = memcpy the cataloged heap blocks into a 256 MiB staging buffer (64 MiB x 4) registered at startup → one WRITE per piece (<=64 MiB).
#   pin   = at handoff, register (pin) the heap ranges holding the blocks (one span per rw VMA in /proc/self/maps) → SGE gather-WRITE
#           (no source copy) → dereg after sending done.
# In both, the dst uses grant mode 0 (persistent recv region registered at startup + copy-mode insert), so the two arms differ only in
# the source mechanism. The server is startup-fatal on stage/pin + transport!=rdma_push, or + MIG_CACHE_ARENA=1 — the two checks below
# catch that before a cell is launched (same approach as the bulk rule). Banner push_src=arena|stage|pin (every transport, A/B gate),
# src line rdma_memory=none ... push_src= pieces= stage_secs= pin_secs= pin_mb= pin_mrs= maps_secs= dereg_secs=
# src_cpu_secs=.
MIG_CACHE_PUSH_SRC=${MIG_CACHE_PUSH_SRC:-}
case "${MIG_CACHE_PUSH_SRC:-arena}" in
  arena|stage|pin) ;;
  *) echo "unknown MIG_CACHE_PUSH_SRC=$MIG_CACHE_PUSH_SRC (arena|stage|pin)" >&2; exit 1 ;;
esac
if [ "${MIG_CACHE_PUSH_SRC:-arena}" != arena ] && [ "${MIG_CACHE_TRANSPORT:-tcp}" != rdma_push ]; then
  echo "MIG_CACHE_PUSH_SRC=$MIG_CACHE_PUSH_SRC needs MIG_CACHE_TRANSPORT=rdma_push (got '${MIG_CACHE_TRANSPORT:-tcp}')" >&2; exit 1
fi
if [ "${MIG_CACHE_PUSH_SRC:-arena}" != arena ] && [ "${MIG_CACHE_ARENA:-}" = 1 ]; then
  echo "MIG_CACHE_PUSH_SRC=$MIG_CACHE_PUSH_SRC with MIG_CACHE_ARENA=1: stage/pin are the arena-free source paths (leave MIG_CACHE_ARENA unset or 0)" >&2; exit 1
fi
# [sst access stats 2026-10-04] MIG_CACHE_SELECT=off|file — destination pre-selection. off (server default; empty = unchanged) =
# current behavior (block wire v3 / table wire v2, byte-identical). file = the source's catalog carries per-file {fg hits, fg misses, open time,
# cache-resident bytes} (wire v5); the destination keeps only files whose rate lambda_f = (hits in window + 0.5)/window length/cache bytes
# (Jeffreys) beats its own rate mu_dst (no threshold), fits them into each shard's free/evictable bytes, and returns the list of records
# to receive → the source copies and WRITEs only those. The 'window' on both sides = the node cache's latest full turnover (inserted bytes >=
# capacity; since the first insert if it has not turned over yet) — the source counts each file's hits gained in that window (a stats thread
# records reader counters every 2 s), the destination uses its own hit ticker over the window up to registration (redirect). The table
# cache follows the same rule: table stream v4 carries per-file source lookups/window, and the destination measures its resident readers
# over the same window, ranks reader slots by lookups/s instead of level, and on a full shard evicts only slower residents.
# The server is startup-fatal on file + (transport!=rdma_push or push_src not stage|pin) — the check below
# catches that before a cell is launched. Banner select=off|file, dst line [warmup:select] mu_dst= mu_from= mu_window_s= ...,
# [warmup:table:select] dst: rate_mode= ..., src line ... select=file accepted= skipped_by_dst= sel_files= sel_files_open=.
# [block hit count 2026-10-06] block = per-block selection: each block carries "hits since it entered the source cache / time resident / bytes"
# (counters on the engine's LRU entries, one add per hit on the GET path, no periodic walk) in wire v6, and the destination takes only blocks
# denser than its own (hit-ticker window). No file table or 2 s reader records (table stream: reader-lifetime rate). Same conditions as file.
# [recency 2026-10-06] age = recency merge: each block carries "seconds since its last reference in the source cache" (wire v7, with a per-pool
# summary); the destination takes them while evicting from its own LRU only entries last referenced before that block — least recent first
# (engine InsertForCacheWarmupByRecency). No density, rate, window or prior. Same conditions as file.
MIG_CACHE_SELECT=${MIG_CACHE_SELECT:-}
case "${MIG_CACHE_SELECT:-off}" in
  off|file|block|age) ;;
  *) echo "unknown MIG_CACHE_SELECT=$MIG_CACHE_SELECT (off|file|block|age)" >&2; exit 1 ;;
esac
if [ "${MIG_CACHE_SELECT:-off}" != off ] && { [ "${MIG_CACHE_TRANSPORT:-tcp}" != rdma_push ] || [ "${MIG_CACHE_PUSH_SRC:-arena}" = arena ]; }; then
  echo "MIG_CACHE_SELECT=${MIG_CACHE_SELECT} needs MIG_CACHE_TRANSPORT=rdma_push and MIG_CACHE_PUSH_SRC=stage|pin (got '${MIG_CACHE_TRANSPORT:-tcp}' / '${MIG_CACHE_PUSH_SRC:-arena}')" >&2; exit 1
fi
# [recv ring 2026-10-11] MIG_CACHE_RECV_RING_MB=N — bounds the rdma_push destination's receive area by an N MiB ring (N/64 pieces of 64 MiB)
# instead of "a region that holds the whole payload" (min(cache_mb, MIG_BLOCK_CACHE_MAX_TOTAL_MB) pinned on every CN at startup), and
# streams through it: the source WRITEs a piece (records never cross a piece boundary) into slot k%S → 'piece ready' → the dst inserts the
# piece and credits it → the source reuses the slot. Why: node 54's hard memlock of 7.8 GiB (recv region + memtable
# pool slot + staging 256 MiB + reserve 256 MiB) keeps the cap below ~4 GiB, and the source cuts a catalog larger than the cap in
# hash-bucket order (not hotness order), which skews the selection-policy comparison — with the ring the cap can rise to the cache size while
# only N MiB is pinned. Empty or 0 = off (server argv, RUN_CONFIG, wire and logs all byte-identical). 64..4096, a multiple of 64.
# rdma_push + PUSH_SRC=stage|pin only (same value on both CNs: a mismatch = OP 20 BAD_HEADER = cold). Server banner recv_ring=1
# recv_ring_slots=, '[memtable-block] pool budget:' recv=N, src line grant_mode=3 ... ring=1 slots= credit_wait_secs=
# ring_pieces= ring_credits=, dst detail ring=1 slots= credit_wait_secs= ready_wait_secs= ring_pieces=.
MIG_CACHE_RECV_RING_MB=${MIG_CACHE_RECV_RING_MB:-}
[ "$MIG_CACHE_RECV_RING_MB" = 0 ] && MIG_CACHE_RECV_RING_MB=""   # 0 = off = unset: not forwarded, not printed
if [ -n "$MIG_CACHE_RECV_RING_MB" ]; then
  case "$MIG_CACHE_RECV_RING_MB" in
    *[!0-9]*|0*) echo "invalid MIG_CACHE_RECV_RING_MB=$MIG_CACHE_RECV_RING_MB (0 = off, else 64..4096 and a multiple of 64)" >&2; exit 1 ;;
  esac
  if [ "$MIG_CACHE_RECV_RING_MB" -lt 64 ] || [ "$MIG_CACHE_RECV_RING_MB" -gt 4096 ] || [ $((MIG_CACHE_RECV_RING_MB % 64)) -ne 0 ]; then
    echo "invalid MIG_CACHE_RECV_RING_MB=$MIG_CACHE_RECV_RING_MB (0 = off, else 64..4096 and a multiple of 64)" >&2; exit 1
  fi
  if [ "${MIG_CACHE_TRANSPORT:-tcp}" != rdma_push ] || [ "${MIG_CACHE_PUSH_SRC:-arena}" = arena ]; then
    echo "MIG_CACHE_RECV_RING_MB=$MIG_CACHE_RECV_RING_MB needs MIG_CACHE_TRANSPORT=rdma_push and MIG_CACHE_PUSH_SRC=stage|pin (got '${MIG_CACHE_TRANSPORT:-tcp}' / '${MIG_CACHE_PUSH_SRC:-arena}')" >&2; exit 1
  fi
  if [ -n "${MIG_CACHE_MAX_ENTRY_MB:-}" ] && [ "$MIG_CACHE_MAX_ENTRY_MB" -gt 64 ] 2>/dev/null; then
    echo "MIG_CACHE_RECV_RING_MB=$MIG_CACHE_RECV_RING_MB with MIG_CACHE_MAX_ENTRY_MB=$MIG_CACHE_MAX_ENTRY_MB: a record must fit one 64 MiB ring slot" >&2; exit 1
  fi
fi
# [warmup insert 2026-09-23] destination-side insertion policy for the block-cache handoff (every
# transport). Measured: the dst's single-threaded insert loop takes 6.7~7.5 us per block = 90~95 % of the handoff (0.9~1.3 s for
# 117k~163k blocks), the wire 0.03~0.06 s, and the dst uses ~20 % of its 48 cores. So the dst first inserts HIGH (blocks re-hit at
# the src) with threads_high workers, then LOW+BOTTOM with threads_bottom workers within a budget, and drops what is
# left (dst line insert(... skipped_budget=)). With ZERO_COPY=1, rdma/rdma_push receive the RDMA bytes straight into arena
# slots that the cache then owns as is (no malloc or memcpy; warmed blocks also live in the arena → they can be shipped on
# when this node later becomes a src). To reproduce the old numbers: INSERT_THREADS=1 BOTTOM_THREADS=1 BOTTOM_BUDGET_MS=0 ZERO_COPY=0.
#   MIG_WARMUP_INSERT_THREADS=auto|N   HIGH-phase workers (auto = clamp(round(idle_cores) - reserve, 1, MAX_THREADS))
#   MIG_WARMUP_BOTTOM_THREADS=auto|N   BOTTOM-phase workers (auto = clamp((round(idle_cores) - reserve)/4, 1, MAX_THREADS/4))
#   MIG_WARMUP_MAX_THREADS=N           [push gather 2026-09-23] cap of the auto values above (server default 48; the old hard-coded 16/4 = 16)
#   MIG_WARMUP_GATHER_MAX=N            [push gather 2026-09-23] rdma_push: max blocks carried by one gather-WRITE
#                                      (server default 32, 1..64; actual run length = min(this, src max_sge, dst max_sge) = 30 on mlx5)
#   MIG_WARMUP_RESERVE_CORES=N         cores left for service threads (server default 2)
#   MIG_WARMUP_BOTTOM_BUDGET_MS=N      BOTTOM-phase wall-clock budget (server default 2000; 0 = unlimited)
#   MIG_WARMUP_HIGH_BUDGET_MS=N        HIGH-phase budget (server default 0 = unlimited)
#   MIG_WARMUP_ZERO_COPY=0|1           rdma/rdma_push zero-copy landing (server default 1)
# Server banner warmup_insert=threads_high:..,bottom:..,reserve:..,bottom_budget_ms:..,zero_copy:..,gather_max:..,max_threads:.. (A/B gate).
MIG_WARMUP_INSERT_THREADS=${MIG_WARMUP_INSERT_THREADS:-}
case "${MIG_WARMUP_INSERT_THREADS:-auto}" in
  auto|[1-9]|[1-5][0-9]|6[0-4]) ;;
  *) echo "invalid MIG_WARMUP_INSERT_THREADS=$MIG_WARMUP_INSERT_THREADS (auto|1..64)" >&2; exit 1 ;;
esac
MIG_WARMUP_BOTTOM_THREADS=${MIG_WARMUP_BOTTOM_THREADS:-}
case "${MIG_WARMUP_BOTTOM_THREADS:-auto}" in
  auto|[1-9]|[1-5][0-9]|6[0-4]) ;;
  *) echo "invalid MIG_WARMUP_BOTTOM_THREADS=$MIG_WARMUP_BOTTOM_THREADS (auto|1..64)" >&2; exit 1 ;;
esac
MIG_WARMUP_RESERVE_CORES=${MIG_WARMUP_RESERVE_CORES:-}
case "${MIG_WARMUP_RESERVE_CORES:-2}" in
  [0-9]|[0-9][0-9]|[0-9][0-9][0-9]) ;;
  *) echo "invalid MIG_WARMUP_RESERVE_CORES=$MIG_WARMUP_RESERVE_CORES (0..999)" >&2; exit 1 ;;
esac
MIG_WARMUP_BOTTOM_BUDGET_MS=${MIG_WARMUP_BOTTOM_BUDGET_MS:-}
case "${MIG_WARMUP_BOTTOM_BUDGET_MS:-2000}" in
  *[!0-9]*|'') echo "invalid MIG_WARMUP_BOTTOM_BUDGET_MS=$MIG_WARMUP_BOTTOM_BUDGET_MS (integer ms, 0 = unlimited)" >&2; exit 1 ;;
esac
MIG_WARMUP_HIGH_BUDGET_MS=${MIG_WARMUP_HIGH_BUDGET_MS:-}
case "${MIG_WARMUP_HIGH_BUDGET_MS:-0}" in
  *[!0-9]*|'') echo "invalid MIG_WARMUP_HIGH_BUDGET_MS=$MIG_WARMUP_HIGH_BUDGET_MS (integer ms, 0 = unlimited)" >&2; exit 1 ;;
esac
MIG_WARMUP_ZERO_COPY=${MIG_WARMUP_ZERO_COPY:-}
case "${MIG_WARMUP_ZERO_COPY:-1}" in
  0|1) ;;
  *) echo "unknown MIG_WARMUP_ZERO_COPY=$MIG_WARMUP_ZERO_COPY (0|1)" >&2; exit 1 ;;
esac
# [push gather 2026-09-23]
MIG_WARMUP_GATHER_MAX=${MIG_WARMUP_GATHER_MAX:-}
case "${MIG_WARMUP_GATHER_MAX:-32}" in
  [1-9]|[1-5][0-9]|6[0-4]) ;;
  *) echo "invalid MIG_WARMUP_GATHER_MAX=$MIG_WARMUP_GATHER_MAX (1..64)" >&2; exit 1 ;;
esac
MIG_WARMUP_MAX_THREADS=${MIG_WARMUP_MAX_THREADS:-}
case "${MIG_WARMUP_MAX_THREADS:-48}" in
  [1-9]|[1-9][0-9]|[1-9][0-9][0-9]|10[01][0-9]|102[0-4]) ;;
  *) echo "invalid MIG_WARMUP_MAX_THREADS=$MIG_WARMUP_MAX_THREADS (1..1024)" >&2; exit 1 ;;
esac
# [memtable block 2026-09-24] relink's memtable slice now always lands as ONE sorted block in the dst's landing slot
# and is installed as an immutable memtable by DB::InstallExternalMemTable (OP 23; the migmemt_*.sst extract and batch item (0)
# are gone, and there is no SST fallback — if the dst declines or any step fails, the src stops the export with
# '[memtable-block] src: ABORT ...'). The pool is created at startup on both CNs that open a verbs device (regardless of MIG_CACHE_TRANSPORT).
# Empty values keep the server defaults (see RUN_CONFIG below).
#   MIG_MEMTABLE_TRANSPORT=rdma|tcp  [T6 2026-09-24] rdma (server default) = the src stages the block in its own pool slot and RDMA-WRITEs it
#                                    into the dst pool slot (both pools required); tcp = the same block streamed over the export conn (64 MiB
#                                    writes), received by the dst into its pool slot if it has one, else into a 2 MiB-aligned malloc →
#                                    works on CNs without verbs. migphase src row P2_memtable_tcp, [export TIMING]
#                                    memtable_tcp=, banner memtable_handoff=tcp.
#   MIG_MEMTABLE_BUILD_THREADS=N    [parallel memtable 2026-10-24] splits relink's DBIter range into N parts, builds the block
#                                    pieces in parallel from the same snapshot and joins them in key order (unified default 1 = serial, 1..64).
#                                    1 = the serial comparison; fewer workers when the range is narrow. OP 23 format unchanged.
#   MIG_MEMTABLE_POOL_SLOTS=N        slots per node (1..16). Empty = the server picks from its memlock budget: 2, or 1 if a persistent recv
#                                    region (bulk / rdma_push+ZERO_COPY=0) is pinned along with the arena, then shrunk until arena+recv+pool
#                                    <= hard RLIMIT_MEMLOCK-256 MiB ('[memtable-block] pool budget:' line).
#                                    [push src 2026-09-27] PUSH_SRC=stage|pin has no arena, so the recv region (cache_mb x
#                                    (100+slack)/100, 2.5 GiB for a 2 GiB cache) is pinned regardless of ZERO_COPY, and stage also pins
#                                    its 256 MiB staging → both count against this budget (node 54 hard 7.8 GiB).
#                                    With no arena the default is 2, not 1 (54: recv 2.5 + staging 0.25 + 2x1.25 GiB
#                                    fits, fit=3/4) → the same slot count as the none and zero-copy push arms. With 1, relink k+1 ABORTs with
#                                    'staging pool busy' whenever relink k's OP 24 does not return within the ~5 s plan gap.
#   MIG_MEMTABLE_POOL_MB=N           slot data size MiB (server default = that server's write_buffer_mb; 1..4095; +25 % offsets).
#                                    The memtable-tier walk covers every active+immutable memtable, so a whole-shard move can
#                                    carry up to max_write_buffer_number x write_buffer_mb → overflow = ABORT
#                                    ('block N MB > slot M MB'; rdma stops early during the walk); set it per cell, within node 54's
#                                    memlock 7.8 GiB (arena + recv + pool).
#   MIG_MEMTABLE_VERIFY=0|1          crc32c over the data, computed on both sides and compared at the dst (server default 0)
#   MIG_MEMTABLE_FLUSH_TIMEOUT_S=N   max seconds the src holds its staging slot waiting for OP 24 (dst flushed) (server default 600)
#   MIG_MEMTABLE_REQUEST_FLUSH=0|1   whether the dst queues a block flush right after install (server default 1; 0 = at the next memtable switch)
# Server banner memtable_handoff=rdma|tcp pool=<slots>x<MB>MB|absent verify=<v> request_flush=<f> | memtable_handoff=absent
# (= rdma but no pool: every relink ABORTs) (A/B gate). A pool registration failure prints '[memtable-block] pool ABSENT (registration
# failed):' and is startup-fatal with the relink setting (keygroup_aligned_sst=1) and rdma.
MIG_MEMTABLE_TRANSPORT=${MIG_MEMTABLE_TRANSPORT:-}
case "${MIG_MEMTABLE_TRANSPORT:-rdma}" in
  rdma|tcp) ;;
  *) echo "unknown MIG_MEMTABLE_TRANSPORT=$MIG_MEMTABLE_TRANSPORT (rdma|tcp)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_BUILD_THREADS=${MIG_MEMTABLE_BUILD_THREADS:-}
case "${MIG_MEMTABLE_BUILD_THREADS:-1}" in
  [1-9]|[1-5][0-9]|6[0-4]) ;;
  *) echo "invalid MIG_MEMTABLE_BUILD_THREADS=$MIG_MEMTABLE_BUILD_THREADS (1..64)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_POOL_SLOTS=${MIG_MEMTABLE_POOL_SLOTS:-}
case "${MIG_MEMTABLE_POOL_SLOTS:-2}" in
  [1-9]|1[0-6]) ;;
  *) echo "invalid MIG_MEMTABLE_POOL_SLOTS=$MIG_MEMTABLE_POOL_SLOTS (1..16)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_POOL_MB=${MIG_MEMTABLE_POOL_MB:-}
case "${MIG_MEMTABLE_POOL_MB:-1}" in
  [1-9]|[1-9][0-9]|[1-9][0-9][0-9]|[1-3][0-9][0-9][0-9]|40[0-8][0-9]|409[0-5]) ;;
  *) echo "invalid MIG_MEMTABLE_POOL_MB=$MIG_MEMTABLE_POOL_MB (1..4095 MiB; empty = server write_buffer_mb)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_VERIFY=${MIG_MEMTABLE_VERIFY:-}
case "${MIG_MEMTABLE_VERIFY:-0}" in
  0|1) ;;
  *) echo "unknown MIG_MEMTABLE_VERIFY=$MIG_MEMTABLE_VERIFY (0|1)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_FLUSH_TIMEOUT_S=${MIG_MEMTABLE_FLUSH_TIMEOUT_S:-}
case "${MIG_MEMTABLE_FLUSH_TIMEOUT_S:-600}" in
  *[!0-9]*|''|0) echo "invalid MIG_MEMTABLE_FLUSH_TIMEOUT_S=$MIG_MEMTABLE_FLUSH_TIMEOUT_S (integer seconds >= 1)" >&2; exit 1 ;;
esac
MIG_MEMTABLE_REQUEST_FLUSH=${MIG_MEMTABLE_REQUEST_FLUSH:-}
case "${MIG_MEMTABLE_REQUEST_FLUSH:-1}" in
  0|1) ;;
  *) echo "unknown MIG_MEMTABLE_REQUEST_FLUSH=$MIG_MEMTABLE_REQUEST_FLUSH (0|1)" >&2; exit 1 ;;
esac
# [copy rdma 2026-09-24] data path of the copy-based baselines (key iteration G1/G1NF, SST shipping G6(+SST_PIPELINE_DEPTH), merged G7).
# tcp (server default; empty = unchanged) = today's socket stream (OP 7/16) as is; rdma = the src puts 64 MiB pieces /
# batches into pinned staging and one-sided RDMA-WRITEs them into a pinned landing ring the dst registered at startup; the export
# conn is a control plane carrying only session open (OP 25), piece frames and 1 B credits (OP 26/27). No tcp fallback: dst decline/failure =
# '[copy-rdma] src: ABORT' + export failure → coordinator 'ABORTING migration'. G2/G4 (XFER_SST), sst_all_legacy and relink stay
# tcp even with rdma (one srv log line '[copy-rdma] src: transfer=N has no rdma form'). Both CNs must get the same value, so
# (_RLENV) the ring is created on every CN set to rdma — its memlock budget follows the memtable pool rule ('[copy-rdma] ring budget:' line;
# default geometry shrinks, an explicit knob fails loudly, node 54 hard 7.8 GiB). Server banner copy_transport=tcp|rdma (+ copy_ring=
# inflight= verify= ring_touch= ring_reg=); migphase src rows P0_copy_transport (marker, items=1) P2_rdma_write (wire busy)
# P2_stage (MemEnv/payload → pinned staging memcpy) P2_credit_wait (waiting for dst credit) are added only under rdma, and
# P2_ship/P2_write/P3_install_ack keep their names and brackets; dst P0_copy_rdma_open; under rdma dst P2_recv = frame wait (not wire
# time), dst P3a_write_once = sum of Append+Close per file (overlaps the wire).
#   MIG_COPY_TRANSPORT=tcp|rdma
#   MIG_COPY_RDMA_SST_SLOTS=N      dst SST ring slots (2..64, server default 8; slot = 64 MiB = one piece)
#   MIG_COPY_RDMA_SST_INFLIGHT=N   concurrent src WRITEs = src staging slots (1..64, server default 4; <= SST_SLOTS)
#   MIG_COPY_RDMA_KV_SLOTS=N       dst KV ring slots (2..1024, server default 64)
#   MIG_COPY_RDMA_KV_SLOT_KB=N     KV slot size KiB (256..65536, server default 1024; >= one batch = batch_kb*1024+12+VS)
#   MIG_COPY_RDMA_VERIFY=0|1       crc32c per piece/batch carried in the frame, checked by the dst before Append/Put (server default 0)
#   MIG_COPY_RDMA_IO_TIMEOUT_S=N   [fix F3 2026-09-24] no-progress limit per session control-plane read/write (OP 25 handshake, header, frame,
#                                  credit, [st]) + CQ stuck guard (1..86400, server default 120); the side that trips it drops its socket+QP and
#                                  logs '[copy-rdma] ... timeout' → the export fails (not applied to op-byte waits: G7 merge etc.)
# [fix F1/F2/F4/F5 2026-09-24] src staging lease (a 2nd concurrent export gets '[copy-rdma] src: ABORT source staging busy'), dst Put Status
# check (rejected Put = st=1, not counted), OP 26 register failure deletes the file + st=1, 'session closed ... ok=' = ok=0 on any abnormal end.
# The harness gate (end of run_one) does more than print: it writes the $OUT/INVALID + $gout/COPY_RDMA_INVALID sentinels, run_one returns 1,
# and that run never gets DONE (consolidate_0924/make_runs_json.py and consol.py both reject it).
MIG_COPY_TRANSPORT=${MIG_COPY_TRANSPORT:-}
case "${MIG_COPY_TRANSPORT:-tcp}" in
  tcp|rdma) ;;
  *) echo "unknown MIG_COPY_TRANSPORT=$MIG_COPY_TRANSPORT (tcp|rdma)" >&2; exit 1 ;;
esac
_copy_int_knob() {  # NAME DEFAULT LO HI -- empty = server default; else an integer in [LO,HI]
  local _v=${!1:-$2}
  case "$_v" in *[!0-9]*|'') echo "invalid $1=${!1} ($3..$4)" >&2; exit 1 ;; esac
  if [ "$_v" -lt "$3" ] || [ "$_v" -gt "$4" ]; then echo "invalid $1=${!1} ($3..$4)" >&2; exit 1; fi
}
MIG_COPY_RDMA_SST_SLOTS=${MIG_COPY_RDMA_SST_SLOTS:-};       _copy_int_knob MIG_COPY_RDMA_SST_SLOTS 8 2 64
MIG_COPY_RDMA_SST_INFLIGHT=${MIG_COPY_RDMA_SST_INFLIGHT:-}; _copy_int_knob MIG_COPY_RDMA_SST_INFLIGHT 4 1 64
MIG_COPY_RDMA_KV_SLOTS=${MIG_COPY_RDMA_KV_SLOTS:-};         _copy_int_knob MIG_COPY_RDMA_KV_SLOTS 64 2 1024
MIG_COPY_RDMA_KV_SLOT_KB=${MIG_COPY_RDMA_KV_SLOT_KB:-};     _copy_int_knob MIG_COPY_RDMA_KV_SLOT_KB 1024 256 65536
MIG_COPY_RDMA_VERIFY=${MIG_COPY_RDMA_VERIFY:-}
case "${MIG_COPY_RDMA_VERIFY:-0}" in
  0|1) ;;
  *) echo "unknown MIG_COPY_RDMA_VERIFY=$MIG_COPY_RDMA_VERIFY (0|1)" >&2; exit 1 ;;
esac
MIG_COPY_RDMA_IO_TIMEOUT_S=${MIG_COPY_RDMA_IO_TIMEOUT_S:-}; _copy_int_knob MIG_COPY_RDMA_IO_TIMEOUT_S 120 1 86400   # [fix F3 2026-09-24]
if [ "${MIG_COPY_RDMA_SST_INFLIGHT:-4}" -gt "${MIG_COPY_RDMA_SST_SLOTS:-8}" ]; then
  echo "invalid MIG_COPY_RDMA_SST_INFLIGHT=${MIG_COPY_RDMA_SST_INFLIGHT:-4} > MIG_COPY_RDMA_SST_SLOTS=${MIG_COPY_RDMA_SST_SLOTS:-8}" >&2; exit 1
fi
if [ "${MIG_COPY_TRANSPORT:-tcp}" = rdma ]; then
  case " $GRPS " in
    *" G1 "*|*" G1NF "*|*" G6 "*|*" G7 "*) ;;
    *) echo "  [copy-rdma] WARN: MIG_COPY_TRANSPORT=rdma but GRPS='$GRPS' has no key-iteration / SST-shipping group (G1 G1NF G6 G7): nothing will use it" ;;
  esac
fi
# [release defer 2026-10-12] MIG_RELINK_DEFER_RELEASE=1 -- the relink src keeps its deletion pin PAST the export and
# runs the obsolete-file purge (design step (7), release: one Storage-CP RequestDelete per dropped file in-place,
# one hdfsDelete per renamed-away path under rename; 0.16 s / 0.34 s at 66 GB, today inside the stop window) at
# the coordinator's post-resume SETOWN(0) instead. MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS (server default 30000) =
# the src-side watchdog that releases anyway if that SETOWN never comes. 0 = off = unset: not forwarded, not
# printed (CN launch lines, banner, srv logs byte-identical). Proof: srv banner ' relink_defer_release=1', srv log
# '[export] release DEFERRED' + '[export RELEASE] release=... at=setown|timeout', migphase src row P7_release.
MIG_RELINK_DEFER_RELEASE=${MIG_RELINK_DEFER_RELEASE:-}
case "${MIG_RELINK_DEFER_RELEASE:-0}" in
  0|1) ;;
  *) echo "unknown MIG_RELINK_DEFER_RELEASE=$MIG_RELINK_DEFER_RELEASE (0|1)" >&2; exit 1 ;;
esac
[ "$MIG_RELINK_DEFER_RELEASE" = 0 ] && MIG_RELINK_DEFER_RELEASE=""   # 0 = off = unset: not forwarded, not printed
MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=${MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS:-}; _copy_int_knob MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS 30000 1 3600000
# [release defer 2026-10-12] STOPGO_SETTLE=1 holds OP_RESUME (and therefore the post-resume SETOWN(0) that consumes the
# token) for up to STOPGO_SETTLE_MAX_S, so the 30 s watchdog default would release INSIDE the window: default the
# watchdog to the settle bound + 60 s (capped at the server's 3600000 ms) unless set explicitly. Same env defaults as the
# STOPGO_SETTLE block below (assigned there; only read here).
if [ -n "$MIG_RELINK_DEFER_RELEASE" ] && [ "${STOPGO_SETTLE:-0}" = 1 ] && [ -z "$MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS" ]; then
  MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=$(( (${STOPGO_SETTLE_MAX_S:-3600} + 60) * 1000 ))
  [ "$MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS" -gt 3600000 ] && MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=3600000
fi
_RLENV="MIG_CACHE_POLICY=$MIG_CACHE_POLICY "
for _rlvar in MIG_CACHE_MAX_ENTRY_MB MIG_BLOCK_CACHE_MAX_ENTRIES \
              MIG_BLOCK_CACHE_MAX_TOTAL_MB MIG_TABLE_CACHE_MAX_TOTAL_MB \
              MIG_CACHE_MAX_PENDING MIG_CACHE_IO_TIMEOUT_S \
              MIG_CACHE_TOTAL_TIMEOUT_S MIG_CACHE_TRANSPORT \
              MIG_CACHE_ARENA MIG_CACHE_ARENA_SLACK_PCT MIG_CACHE_ARENA_HUGE \
              MIG_CACHE_RDMA_MEMORY MIG_CACHE_RDMA_MODE MIG_CACHE_PUSH_SRC MIG_CACHE_SELECT \
              MIG_CACHE_RECV_RING_MB \
              MIG_RELINK_DEFER_RELEASE MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS \
              MIG_WARMUP_INSERT_THREADS MIG_WARMUP_BOTTOM_THREADS MIG_WARMUP_RESERVE_CORES \
              MIG_WARMUP_BOTTOM_BUDGET_MS MIG_WARMUP_HIGH_BUDGET_MS MIG_WARMUP_ZERO_COPY \
              MIG_WARMUP_GATHER_MAX MIG_WARMUP_MAX_THREADS \
              MIG_MEMTABLE_TRANSPORT MIG_MEMTABLE_BUILD_THREADS \
              MIG_MEMTABLE_POOL_SLOTS MIG_MEMTABLE_POOL_MB MIG_MEMTABLE_VERIFY \
              MIG_MEMTABLE_FLUSH_TIMEOUT_S MIG_MEMTABLE_REQUEST_FLUSH MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS; do
  _rlval=${!_rlvar}
  [ -n "$_rlval" ] && _RLENV="${_RLENV}${_rlvar}=${_rlval} "
done
# [copy rdma fix 2026-09-24] the MIG_COPY_* env goes to the CN launch lines PER GROUP (_COPYENV, set in
# run_one): only a migrating group whose transfer has an rdma form (iter / sst_all / sst_merged) gets it.
# Every other group (relink G5, G2/G4, G0, legacy) is launched without it, so its servers stay at
# copy_transport=tcp and do not pin + pre-touch the ~834 MiB copy ring for nothing.
_COPYENV_ALL=""
for _rlvar in MIG_COPY_TRANSPORT MIG_COPY_RDMA_SST_SLOTS MIG_COPY_RDMA_SST_INFLIGHT \
              MIG_COPY_RDMA_KV_SLOTS MIG_COPY_RDMA_KV_SLOT_KB MIG_COPY_RDMA_VERIFY \
              MIG_COPY_RDMA_IO_TIMEOUT_S; do
  _rlval=${!_rlvar}
  [ -n "$_rlval" ] && _COPYENV_ALL="${_COPYENV_ALL}${_rlvar}=${_rlval} "
done
_COPYENV=""   # per-group slice of _COPYENV_ALL (run_one), read by both CN launch lines in start_shards
_SG=0; [ "$MIG_MODE" = stopgo ] && _SG=1   # serverclient --stopgo value
# [stopgo scope 2026-09-09, design §26.5] all | write. all = as before (PUT/SCAN/GET all pending, bit-identical).
# write = only PUT pending, GET/SCAN served throughout the stop window (the literature's "read lock" stop-and-copy; src cache
# pollution during the copy is observed directly inside the window). Both the server and client --stopgo_scope are wired here
# (if they differ, read-pool re-anchoring/accounting breaks). ★ A write window runs the export under read load and is not comparable
# to an all window — tables must carry the scope label. keyrange only (hash: the dst filter is off before the first SETOWN → dup keys).
STOPGO_SCOPE=${STOPGO_SCOPE:-all}
# [lift-stall 2026-10-22] STOPGO_LIFT_STALL=1 -> server --stopgo_lift_stall=1: OP_PAUSE lifts the write-stall triggers (SetOptions)
# for writers still in-flight after 200 ms, so write-delayed/stopped PUTs land in the memtable before the export instead of
# holding the pause drain (10:90 at 60k: 14.3 s; at 72k: 60 s + watchdog); OP_RESUME restores them. Default 0 = byte-identical.
# [lift-at-arm 2026-10-23] also -> coordinator --stopgo_lift_stall=1: copy baselines lift at the arm (OP 31), BEFORE their put-pipeline
# quiesce, which otherwise waits for the stalled PUTs until its 30-s watchdog (10:90 @64k SST shipping / key iteration).
STOPGO_LIFT_STALL=${STOPGO_LIFT_STALL:-0}
STORAGE_CP_DURABLE=${STORAGE_CP_DURABLE:-0}   # [unified 2026-10-24] 1 = give the G5 Storage-CP a durable per-cell registry dir (fillrandom-1009); 0 = byte-identical
# The engine runs one of two Storage-CP protocols and every process must use the same one: the volatile reference table
# (default) or, with STORAGE_CP_DURABLE=1, the durable publication protocol of the journaled Ownership Module. The CP
# picks it from STORAGE_CP_STATE_DIR; the CNs and CSAs from STORAGE_CP_DURABLE in their environment.
cp_protocol_env(){ [ "$STORAGE_CP_DURABLE" = 1 ] && printf ' STORAGE_CP_DURABLE=1'; true; }
# [ft 2026-11-04] failure-tolerance cells. FT_MODE=1 => every shard runs with the write-ahead log ON (serverclient --wal=1
# --wal_sync=$FT_WAL_SYNC --wal_dir=<host local dir>/wal_s<i> --wal_size_limit_mb=$FT_WAL_ARCHIVE_MB) under
# ROCKSDB_LOCAL_PREFIX=<host local dir> (the engine's env_local_route.h keeps those paths on the compute node's NVMe),
# and the source's MANIFEST drop sits at the commit (relink_src_drop_at_setown=1, the paper's step order) in BOTH modes.
# Default 0 = byte-identical. Local dirs: FT_LOCAL_DIR below.
FT_MODE=${FT_MODE:-0}
FT_WAL_SYNC=${FT_WAL_SYNC:-1}
FT_WAL_ARCHIVE_MB=${FT_WAL_ARCHIVE_MB:-8192}
# FT_LOCAL_DIR = the compute nodes' local WAL directory (default $OMG_LOCAL_DIR/ftwal); FT_LOCAL_DIR_<last octet> overrides it per node.
FT_LOCAL_DIR=${FT_LOCAL_DIR:-$OMG_LOCAL_DIR/ftwal}
ft_local_dir_of() { local _v="FT_LOCAL_DIR_${1##*.}"; echo "${!_v:-$FT_LOCAL_DIR}"; }
FT_MM_PORT=${FT_MM_PORT:-50200}              # migcoord control port on DRIVER_HOST (userclient --mm_addr)
FT_STEP_GAP_S=${FT_STEP_GAP_S:-0}            # migcoord: pause after STARTED (room for an external kill between steps 1 and 2)
FT_PLAN=${FT_PLAN:-}                         # migcoord plan "lo:hi:src:dst@at_s;..."; empty = MIG_LO:MIG_HI:MIG_SRC:MIG_DST@AT_S
FT_DRIVER_DIR=${FT_DRIVER_DIR:-$OMG_NODE_ROOT/ft}   # on DRIVER_HOST (and CP_HOST): migcoord log/timeline, acked dumps, crash files
[ "$FT_MODE" = 1 ] && STORAGE_CP_DURABLE=1   # the fault-tolerance protocol needs the durable Ownership Module
FT_LOG_ROOT_BASE=${FT_LOG_ROOT_BASE:-/ftlog}      # HDFS: the migration log root is $FT_LOG_ROOT_BASE/<RTAG>_<G>
FT_RPC_ATTEMPTS=${FT_RPC_ATTEMPTS:-600}           # STORAGE_CP_RPC_ATTEMPTS for CN/CSA: wait out a restarting Storage-CP
ft_crash_file_of() { echo "$(ft_local_dir_of "$1")/ft_crash_$2"; }
case "$STOPGO_SCOPE" in all|write) ;; *) echo "STOPGO_SCOPE must be all|write (got '$STOPGO_SCOPE')"; exit 1 ;; esac
# [rename 2026-10-10] MIG_RELINK_MODE=inplace (default: external_path reference + Storage-CP refcount, compaction
# keeps running at the src) | rename (the June baseline re-added as an option: src PauseBackgroundWork wait ->
# dst hdfsRename into its own dir -> register without external_path -> src unregister; no Storage-CP anywhere
# in the cell). The server reads it as its --relink_mode default. Forwarded via _RLENV ONLY when rename, so
# the default CN launch lines (start_shards) stay byte-identical. rename requires:
#   - MIG_MODE=stopgo + STOPGO_SCOPE=all: the source physically loses the renamed files INSIDE the export, so
#     reads to the range must stall for the whole window (live / scope=write would read a hole at the src);
#   - MIG_CACHE_POLICY in none|meta: the table-cache handoff stream is matched at the dst by
#     fd.external_path, which renamed files do not have (the server also refuses rename + meta_table|full).
MIG_RELINK_MODE=${MIG_RELINK_MODE:-inplace}
case "$MIG_RELINK_MODE" in inplace|rename) ;; *) echo "MIG_RELINK_MODE must be inplace|rename (got '$MIG_RELINK_MODE')" >&2; exit 1 ;; esac
if [ "$MIG_RELINK_MODE" = rename ]; then
  if [ "$MIG_MODE" != stopgo ] || [ "$STOPGO_SCOPE" != all ]; then
    echo "MIG_RELINK_MODE=rename requires MIG_MODE=stopgo and STOPGO_SCOPE=all (got MIG_MODE=$MIG_MODE STOPGO_SCOPE=$STOPGO_SCOPE): reads to the range must stall for the whole window -- the source loses the renamed files inside the export" >&2
    exit 1
  fi
  case "$MIG_CACHE_POLICY" in
    none|meta) ;;
    *) echo "MIG_RELINK_MODE=rename requires MIG_CACHE_POLICY in none|meta (got $MIG_CACHE_POLICY): the table-cache stream is keyed by external_path, which renamed files do not have" >&2; exit 1 ;;
  esac
  _RLENV="${_RLENV}MIG_RELINK_MODE=rename "
  # [bulk rename 2026-10-10] the dst engine renames the handed-off files in PARALLEL (env RELINK_RENAME_THREADS,
  # engine default 32, capped at the file count; the dst records the pass as migphase row P3b_rename). Forwarded
  # only when set here, so the launch line is otherwise unchanged. [rename fix 2026-10-11] it rides the ssh launch
  # string as an env-assignment WORD that the REMOTE shell re-parses, so it must be a plain integer (1..1024);
  # anything else would split or quote-break the launch line on the CN.
  if [ -n "${RELINK_RENAME_THREADS:-}" ]; then
    case "$RELINK_RENAME_THREADS" in *[!0-9]*|'') echo "invalid RELINK_RENAME_THREADS=$RELINK_RENAME_THREADS (1..1024)" >&2; exit 1 ;; esac
    if [ "$RELINK_RENAME_THREADS" -lt 1 ] || [ "$RELINK_RENAME_THREADS" -gt 1024 ]; then
      echo "invalid RELINK_RENAME_THREADS=$RELINK_RENAME_THREADS (1..1024)" >&2; exit 1
    fi
    _RLENV="${_RLENV}RELINK_RENAME_THREADS=$RELINK_RENAME_THREADS "
  fi
  # [rename fix 2026-10-11] Coordinator watchdog rule for rename cells (documented, deliberately NOT resized):
  # SG_WATCHDOG_S (the coordinator's SO_RCVTIMEO on its control conns, default 3600 s) must exceed the longest
  # in-flight CSA compaction job + the export, because the src's P0_wait_compaction (PauseBackgroundWork) is
  # unbounded and the whole wait sits inside the coordinator's EXPORT ReadN. A trip is LOSSLESS since
  # 2026-10-11 (the src looks at the coordinator conn right before the batch register and aborts with nothing
  # registered when it is gone) but the cell is INVALID (run.log ABORT_EXPORT_PIN_HELD + src ★RENAME_INVALID).
  # Set SG_WATCHDOG_S explicitly on a cluster whose compaction jobs run long; RUN_CONFIG records the value.
  echo "  [rename] coordinator watchdog SG_WATCHDOG_S=${SG_WATCHDOG_S:-3600 (default)}: must exceed the longest in-flight compaction job + the export (P0_wait_compaction is unbounded); a trip is lossless but INVALIDATES the cell"
fi
# [stopgo settle 2026-09-18] STOPGO_SETTLE=1 (stopgo only): after the install the coordinator polls the dst control conn with
# OP_MIG_SETTLE (read-only probe) every 1 s and holds OP_RESUME until the dst's compaction debt (pending_comp_bytes==0 &&
# running_comp==0 && running_flush==0, STOPGO_SETTLE_QUIET times in a row) is gone.
# => ph_stop_window = transfer + install + dst compaction drain (the downtime until the dst is fully
# compacted). Copy-based transfers pay their L0 debt inside the window; relink installs nothing new, so settle≈0 — that
# contrast is the point. Applies to every transfer (relink included). breakdown gains ph_stop_settle/stop_settle_ok
# (stop_settle_ok=0 = STOPGO_SETTLE_MAX_S reached / probe died → the window is a lower bound). ★ Never mix settle on/off windows
# in one table. RUN_S must cover AT_S + window + settle + tail. MIG_BUDGET_S/SG_WATCHDOG_S are
# unaffected (polling is outside the export RPC, the watchdog works per ReadN). Default 0 = stopgo argument line byte-identical.
STOPGO_SETTLE=${STOPGO_SETTLE:-0}
STOPGO_SETTLE_MAX_S=${STOPGO_SETTLE_MAX_S:-3600}   # settle cap (s); past it, WARN + resume anyway
STOPGO_SETTLE_QUIET=${STOPGO_SETTLE_QUIET:-3}      # consecutive quiet polls (1 s apart)

# ---- hosts / paths ----
# [2026-09-17 node-53 outage] CN/CP hosts are env-overridable ROLE SLOTS. CN_A hosts s0,s1 (and is the
# default CP host), CN_B hosts s2,s3. CP_HOST runs procp_server (Storage-CP refcount + remote-compaction
# ProCP) and is also where the HDFS admin clear runs; CP_ADDR is what every serverclient/CSA/userclient
# dials (exported to the REMOTE processes as PRO_CP_ADDR, and via STORAGE_CP_ADDR/--storage_cp_addr for G5).
# S53/S54 are kept as LEGACY ALIASES of CN_A/CN_B so the body of this script reads unchanged.
# Outage override (node 53 physically gone; run this script ON the CP host, i.e. 54):
#   CN_A=<node B> CN_B=<driver> CP_HOST=<node B>   (DRIVER_HOST stays the driver)
# Unset all three to revert to node 53 when it returns. Caveats under the override: node 71 is both
# CN_B and the load driver (CPU collides), and PER_NODE_CACHE=1 gives CACHE_HIGH to CN_A (=54, 62GB RAM
# — size CACHE_HIGH down). PRO_CP_ADDR unset/empty on a node => CaaS compile-time default (53:8020).
# ★ DEPLOY PREREQ: the PRO_CP_ADDR override is COMPILED INTO librocksdb.so (compaction_service.cc),
# procp_server and csa_server. A host running a build from before 2026-09-17 ignores it and silently
# dials/binds the compiled 53:8020. Before a run under the override: rebuild librocksdb.so (rocksdb-shared,
# gold) on CN_A AND CN_B, procp_server on CP_HOST (needs the CaaS CMakeLists `hdfs` link hunk), csa_server
# on 87/88. reset_cluster() checks all three (procp.log/csa.log startup lines + the string in librocksdb.so)
# and prints ★WARN★ on a stale build — see build.sh header.
CN_A=${CN_A:-$OMG_SUBNET.$OMG_CN_A}; CN_B=${CN_B:-$OMG_SUBNET.$OMG_CN_B}
# S53/S54/S71 are role aliases (compute node A, compute node B, driver), named after the testbed they were written on.
S53=$CN_A; S54=$CN_B; S71=$OMG_SUBNET.$OMG_DRIVER
CP_HOST=${CP_HOST:-$CN_A}; CP_ADDR=$CP_HOST:8020
# [2026-06-30] userclient(driver) host. DESIGN = node71 (pure-g++, NO STORAGE_CP: relink NotifyLink is
# best-effort and the serverclient/CP maintains the refcount). Keeping the driver SEPARATE from the
# 53/54 serverclients matters: its 128 scan + 32 put threads must not steal serverclient CPU (running it
# on node53 was a measurement confound). Env-overridable: DRIVER_HOST=$S53 to revert.
DRIVER_HOST=${DRIVER_HOST:-$S71}
EXTRA_DRIVERS=${EXTRA_DRIVERS:-}   # [multi-driver] more RUN-phase load generators (space-separated hosts);
                                   # open-loop rates split evenly, see the RUN section. Empty = single driver.
CN_CORES=${CN_CORES:-}   # [core-limit] taskset cpu list for serverclient (e.g. "0-31" = 32 cores).
                         # Scales the CN's serving ceiling down so ONE driver can saturate it (core-count
                         # axis / client-bottleneck avoidance). Rootless (core offlining + cgroup cpuset
                         # both need root here). Caveat: kernel net softirq still runs outside the pin —
                         # account CPU by the serverclient PROCESS (kgstats cpu_user/sys_s). Empty = all cores.
# [node-role swap] SWAP_NODES=1 puts s0,s1 (incl. the HOT shard s0) on node54 (62GB RAM) and s2,s3 on
# node53 (751GB). Then the UNCHANGED migration (MIG_SRC=0=s0 -> MIG_DST=2=s2) reshards 54->53
# (small RAM -> big RAM) — opposite of the default 53->54. Only the physical host mapping flips; the
# workload/regions/mig knobs are identical. CP(@53) and the userclient driver stay on node53.
SWAP_NODES=${SWAP_NODES:-0}
if [ "$SWAP_NODES" = 1 ]; then HA=$S54; HB=$S53; else HA=$S53; HB=$S54; fi   # s0,s1@HA ; s2,s3@HB
NS=${NUM_SHARDS:-4}; HALF=$(( NS/2 ))   # NUM_SHARDS=2 => 1 shard/node (s0@HA, s1@HB); 4 => 2 shards/node (default)
[ "$HALF" -ge 1 ] || HALF=1             # NUM_SHARDS=1: single shard s0@HA (HALF=0 divided the port calc by zero)
SHARDS=""; for _i in $(seq 0 $((NS-1))); do _h=$([ "$_i" -lt "$HALF" ] && echo "$HA" || echo "$HB"); _p=$((50051 + _i % HALF)); SHARDS="${SHARDS:+$SHARDS,}$_h:$_p"; done   # first HALF@HA, rest@HB
# [per-node cache] PER_NODE_CACHE=1 sizes block cache by PHYSICAL node RAM (not uniform): node53(751GB) gets
# CACHE_HIGH (holds the hot working set/backlog -> scan cache-HIT), node54(62GB) gets CACHE_LOW (too small ->
# scan MISS -> HDFS). With SWAP_NODES=1 the hot shard starts on node54(small) and migrates to node53(big), so
# SCAN goes miss->hit at the migration == recovery. Overrides experiment.conf cache_mb per shard (CLI wins).
PER_NODE_CACHE=${PER_NODE_CACHE:-0}
CACHE_HIGH=${CACHE_HIGH:-65536}   # node53 MB/shard (>= per-shard backlog so the hot set all fits in DRAM)
CACHE_LOW=${CACHE_LOW:-4096}      # node54 MB/shard (<< working set -> forced HDFS misses)
NN=${NN:-hdfs://$OMG_SUBNET.$OMG_NN:$OMG_NN_PORT}   # ★ HDFS NameNode URI — clear MUST use this (fs.defaultFS is
                                      #   unset, so bare `hdfs dfs` paths hit the LOCAL fs and clear nothing!)
DBPATHS=(/kg/s0 /kg/s1 /kg/s2 /kg/s3)
EXP=$OMG_HARNESS_DIR   # the harness checkout, same path on every node
# [2026-09-17 shared-cluster regime] the lab now shares nodes via per-user cgroup slices: ours is
# /sys/fs/cgroup/<user> on the compute and storage nodes (cgroup v2, pre-created by root: cpuset = the NUMA node that owns
# the 100G NIC, memory.max set). Moving a pid into it needs root, so every remote launch below is
# wrapped in $EXP/ops/cg_exec.sh, which calls the sudo-NOPASSWD root helper
# (`<helper> write /sys/fs/cgroup/$CG_NAME/cgroup.procs $$`) and then execs the real command, so
# serverclient/CSA/procp/userclient and everything they fork land in the slice. Node 71 (driver) has
# no slice/helper: cg_exec falls back to a rootless `systemd-run --user --scope -p MemoryMax=$CG_MEM_MAX`
# (+ `taskset -c $CG_CPUS`) — ONLY if `loginctl enable-linger` is on for us there (one-time, no sudo;
# without linger the scope dies with our last ssh session, i.e. on a ControlMaster drop mid-run) —
# else runs unconfined with a WARN (CG_STRICT=1 => refuse, exit 7).
# CG_NAME EMPTY (default) => CGPRE/CGX expand to NOTHING and every launch line is byte-identical to
# before (cg_exec.sh is not even invoked). Receipt: one '[cg_exec] <host> pid=.. -> ..' stderr line
# per launch (srv_s*.log / csa.log / procp.log). ★ cg_exec.sh must exist on every launch host
# (CN_A/CN_B/CP_HOST/driver AND 87/88 under $EXP/ops) — it only gets there via git.
CG_NAME=${CG_NAME:-}          # e.g. <user> = /sys/fs/cgroup/<user>. Empty = off (isolation default).
CG_MEM_MAX=${CG_MEM_MAX:-}    # systemd-run fallback memory cap (hosts WITHOUT the slice, e.g. 71): "200G"
CG_CPUS=${CG_CPUS:-}          # systemd-run fallback taskset list (slice hosts ignore it: cpuset applies)
CG_STRICT=${CG_STRICT:-0}     # 1 = never run unconfined (cg_exec exits 7 -> launch fails loudly)
# [sn-cpus 2026-10-12] SN_CPUS = taskset CPU list for the STORAGE-NODE services the harness launches (csa_server on
# 87/88; the DataNode gets the same list through hdfsbench/dn_ctl.sh start_capped). 16 logical CPUs on the NUMA node
# that owns the NIC + NVMe (node 1 on 87/88 = odd CPUs): "1,3,5,7,9,11,13,15,25,27,29,31,33,35,37,39". Empty = today's
# unpinned launch (byte-identical). The chains' gate checks both DNs and CSAs run on exactly this set.
SN_CPUS=${SN_CPUS:-}
# [sn-cpus per host 2026-10-20] SN_CPUS_87 / SN_CPUS_88 override SN_CPUS for that storage node's csa_server (Chameleon A: the
# two SN types can differ in SMT, so one list may name CPUs the other node lacks). Unset = SN_CPUS on both (byte-identical).
sn_cpus_of(){ local v="SN_CPUS_$1"; echo "${!v:-$SN_CPUS}"; }
# [sn-hosts 2026-10-20] SN_HOSTS = last octets of the storage nodes the harness drives (CSA restart / check / log collection,
# DataNode samplers), from cluster.env. A subset (e.g. one storage node) is allowed; one validation smoke ran on one node while the other
# was held by a dead Blazar lease.
SN_HOSTS=${SN_HOSTS:?set SN_HOSTS (last octets of the storage nodes) in cluster.env}
# [dn-disk 2026-10-20] DN_DISK_RE = grep pattern for the DataNode data disk in /proc/diskstats (the dnstats sampler).
# Default "nvme" = the lab / Chameleon-A NVMe DataNodes; the sampler line is then byte-identical to before. Chameleon
# cluster B keeps HDFS on the SATA root disk (sda), where "nvme" matches nothing and dnstats_<H>.csv came out empty:
# run B with DN_DISK_RE=sda.
DN_DISK_RE=${DN_DISK_RE:-nvme}
case "$DN_DISK_RE" in ''|*[!A-Za-z0-9_]*) echo "invalid DN_DISK_RE='$DN_DISK_RE' (letters, digits, _ only)" >&2; exit 1 ;; esac
CGENV="CG_NAME=$CG_NAME CG_MEM_MAX=$CG_MEM_MAX CG_CPUS=$CG_CPUS CG_STRICT=$CG_STRICT"
CGPRE=""; CGX=""              # remote env prefix + wrapper; BOTH empty unless CG_NAME is set
[ -n "$CG_NAME" ] && { CGPRE="$CGENV "; CGX="$EXP/ops/cg_exec.sh "; }
# ssh/scp wrappers. This script runs ON 53 (detached) so it survives the driver's network drops.
# 53 reaches 54/87/88 (and itself) via the user's key + a config that fixes the AD username/host-keys.
# ControlMaster: reuse one authenticated TCP connection per host for the whole sweep.
# ★ CORRECTION (0821, second NSS incident): this does NOT immunize against SSSD/NSS
# outages — sshd does a getpwuid at every NEW SESSION (exec channel) even over an
# existing master connection, so multiplexed commands still fail during an outage.
# Kept for latency; the real mitigation is the ~6min escalating retry below, and for a
# lost collection the artifacts survive in each node's /tmp (recover manually).
# [master-host 2026-09-17] SSH_CONFIG = the `-F` config the MASTER uses to reach the nodes. Default = the
# cluster-side file (master on 53/54, node-to-node keys). When the master runs on the Mac instead (no
# Falcon sensor there, and the node-to-node keys were lost with 53), point it at ops/ssh_config.mac,
# which maps the data-network addresses used throughout this script to reachable hostnames + a key
# (`ssh -F` does not read ~/.ssh/config, so that file is self-contained). Pair it with OUT_ROOT=<local dir>.
SSH_CONFIG=${SSH_CONFIG:-${OMG_SSH_CONFIG:-$HOME/.ssh/config}}
SSH="ssh -F $SSH_CONFIG -o ConnectTimeout=20 -o ControlMaster=auto -o ControlPath=/tmp/rg_cm_%h -o ControlPersist=14400"
SCP="scp -F $SSH_CONFIG -o ConnectTimeout=20 -o ControlMaster=auto -o ControlPath=/tmp/rg_cm_%h -o ControlPersist=14400"
# The remote side sources ITS OWN cluster.env (a node may keep the JDK or Hadoop elsewhere). CAAS_HDFS_URI = the engine's
# shared-storage NameNode; OMG_FABRIC_PREFIX = the data-network prefix the shards look for when they pick the RDMA
# device's interface.
HENV=". '$OMG_HARNESS_DIR/cluster.env'; export JAVA_HOME=\"\$OMG_JAVA_HOME\" HADOOP_HOME=\"\$OMG_HADOOP_HOME\" HADOOP_USER_NAME=\"\$OMG_HDFS_USER\"
export CAAS_HDFS_URI='$NN/' OMG_FABRIC_PREFIX='$OMG_SUBNET.'
"'
# serverclient carries a per-node RUNPATH to the exact librocksdb build it was
# linked against. Do not put the generic CaaS-LSM/build directory ahead of that
# RUNPATH: it can be an older ABI-compatible-looking build and either fail at
# process startup or silently run a different experiment revision. Only the
# Hadoop/JVM runtime libraries belong in LD_LIBRARY_PATH here.
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)'
# The same HENV prefixes userclient LOAD/RUN, including the opt-in libhdfs
# journal: the driver needs Hadoop jars and libjvm even without librocksdb.
# [jvm-knob 2026-08-28] SRV_LIBHDFS_OPTS: JVM flags for the serverclient-embedded libhdfs
# JVM (heap / direct-memory / GC / -Xlog:gc). Default EMPTY = JVM defaults, bit-identical
# to before. Added while chasing the bistable global read-stall (eh_4: all-shard sstread
# 6ms->120ms with idle SN/NIC/CPU; same family as the C-G5 78s read-stall). %p in a log
# path expands to the JVM pid, so two shards on one node cannot collide.
if [ -n "${SRV_LIBHDFS_OPTS:-}" ]; then
  HENV="$HENV; export LIBHDFS_OPTS='${SRV_LIBHDFS_OPTS}'"
fi
# [jvm-knob per node 2026-10-16] SRV_LIBHDFS_OPTS_<last octet> (e.g. SRV_LIBHDFS_OPTS_53=-Xmx16g) replaces
# SRV_LIBHDFS_OPTS for the serverclient on THAT host only (appended after HENV, so it wins; libhdfs reads
# LIBHDFS_OPTS once, when the JVM is created). Why: -Xmx4g is set for node 54's 62 GB, but the destination's
# pipelined copy (16 writers) calls hdfsWrite with up to 256 MB chunks, each a Java byte[] of that size --
# 16 x 256 MB = the whole 4 GB heap -> "OutOfMemoryError: Java heap space" (1016_nxeg4k65_1, readers=4).
# Unset (default) = empty string = every launch line byte-identical to before.
srv_jvm_env(){ local _n="SRV_LIBHDFS_OPTS_${1##*.}"; [ -n "${!_n:-}" ] && printf "; export LIBHDFS_OPTS='%s'" "${!_n}"; true; }

# [trace-replay 2026-10-17] WORKLOAD=trace validation: every check runs before any group starts (the client has the same guards,
# but by then the reset/LOAD cost is already paid). Nothing changes outside trace mode.
if [ "${WORKLOAD:-}" = trace ]; then
  [ -n "$TRACE_FILE" ] \
    || { echo "[run_group] ★WORKLOAD=trace needs TRACE_FILE=<RTRACE v1/v2 path on the driver node>" >&2; exit 1; }
  $SSH "$DRIVER_HOST" "test -f '$TRACE_FILE'" \
    || { echo "[run_group] ★TRACE_FILE=$TRACE_FILE not found on driver $DRIVER_HOST" >&2; exit 1; }
  [ "$VS" = 0 ] \
    || { echo "[run_group] ★WORKLOAD=trace needs VS=0 (each PUT/LOAD record carries its own value size)" >&2; exit 1; }
  [ -z "${EXTRA_DRIVERS:-}" ] \
    || { echo "[run_group] ★WORKLOAD=trace is single-driver (shared stream cursors): unset EXTRA_DRIVERS" >&2; exit 1; }
  [ "${SHARD_AFFINITY:-0}" = 0 ] || [ -z "${SHARD_AFFINITY:-}" ] \
    || { echo "[run_group] ★WORKLOAD=trace needs SHARD_AFFINITY unset/0 (the redraw loop would consume trace records)" >&2; exit 1; }
  if [ "$TRACE_RATE" != 0 ]; then
    [ "$TPR" = 0 ] && [ "$TSR" = 0 ] && [ "$TGR" = 0 ] \
      || { echo "[run_group] ★TRACE_RATE and TPR/TSR/TGR are exclusive: give the one total rate OR the three pool rates" >&2; exit 1; }
  else
    [ "$TPR" != 0 ] || [ "$TSR" != 0 ] || [ "$TGR" != 0 ] \
      || { echo "[run_group] ★WORKLOAD=trace replays open-loop: set TRACE_RATE>0 or the TPR/TSR/TGR rates" >&2; exit 1; }
  fi
  # [trace-order 2026-10-20] ordered mode paces by the one total rate only (cannot coexist with pool rates)
  if [ "$TRACE_ORDER" = 1 ]; then
    [ "$TRACE_RATE" != 0 ] \
      || { echo "[run_group] ★TRACE_ORDER=1 needs TRACE_RATE>0 (one dispatcher paces the ordered stream)" >&2; exit 1; }
    [ "${PUT_RTT:-0}" = 0 ] \
      || { echo "[run_group] ★TRACE_ORDER=1 does not support PUT_RTT=1 (PUT-pool instrument)" >&2; exit 1; }
    [ "$MIG_MODE" != stopgo ] || [ "$STOPGO_SCOPE" = all ] \
      || { echo "[run_group] ★TRACE_ORDER=1 with MIG_MODE=stopgo needs STOPGO_SCOPE=all (one stream, one schedule anchor)" >&2; exit 1; }
  elif [ -n "$TRACE_WORKERS" ]; then
    echo "[run_group] ★TRACE_WORKERS needs TRACE_ORDER=1" >&2; exit 1
  fi
elif [ -n "$TRACE_FILE" ] || [ "$TRACE_RATE" != 0 ] || [ "$TRACE_ORDER" != 0 ] || [ -n "$TRACE_WORKERS" ]; then
  echo "[run_group] ★TRACE_FILE/TRACE_RATE/TRACE_ORDER/TRACE_WORKERS need WORKLOAD=trace" >&2; exit 1
fi

# ---- output dir (exp_out/migration_mechanism_{date}_{N}, N monotonic per date) ----
OUT_ROOT=${OUT_ROOT:-$OMG_NODE_ROOT/exp_out}   # on the node running this script
_TAG="${DATE}${WL:+_$WL}"
N=1; while [ -d "$OUT_ROOT/migration_mechanism_${_TAG}_${N}" ]; do N=$((N+1)); done
OUT="$OUT_ROOT/migration_mechanism_${_TAG}_${N}"; mkdir -p "$OUT"
# [immortal-artifacts 2026-08-27] RTAG makes every remote scratch path run-unique
# (/tmp/${RTAG}_G5/, /tmp/${RTAG}_${G}_kgstats_s0.csv ...). Nothing wipes another run's
# sources, stale done-markers cannot collide, and a failed collection can ALWAYS be
# re-fetched later (run/collect_pending.sh <run_dir>) — an lsass outage now delays
# data instead of destroying it (0827 puthp95: collection + G5 launch both died in
# one outage and the cell was unrecoverable because the next cell's reset wiped /tmp).
RTAG="${_TAG}_${N}"
# [lsass gate] "No user exists for uid <n>" == THIS node's PBIS/lsass (AD Bridge) is
# down; local ssh/scp CLIENTS then fail at getpwuid() before any connection happens
# (ControlMaster cannot help — the client never starts). Outages self-heal on the
# provider's online check (~300s). Gate each ssh-burst phase on a LOCAL lookup.
wait_local_nss() {
  local w=0
  # [master-host portability] `timeout` is coreutils — absent on macOS when the master runs on the Mac
  # (SSH_CONFIG override). Without it the local lsass gate degrades to a plain `id -un` (no hang guard).
  local _to=""; command -v timeout >/dev/null 2>&1 && _to="timeout 5"
  until $_to id -un >/dev/null 2>&1; do
    w=$((w+15)); sleep 15
    [ $((w % 60)) -eq 0 ] && echo "  [nss] local lsass down ${w}s — waiting (sources are run-scoped; nothing is lost)"
    if [ "$w" -ge "${NSS_WAIT_MAX_S:-900}" ]; then echo "  [nss] ★still down after ${w}s — proceeding, ops may fail"; return 1; fi
  done; return 0
}
echo "=== migration_mechanism_${_TAG}_${N} | KS=$KS VS=$VS RUN_S=$RUN_S AT_S=$AT_S remote=$REMOTE groups=[$GRPS] ==="
cp "$EXP/experiment.conf" "$OUT/experiment.conf.snapshot" 2>/dev/null || true

# group_config <G> -> "mode transfer aligned migrate_enable mig_spec"
gcfg() { case "$1" in
  G5) echo "keyrange relink 1 1 kg" ;;
  G1) echo "keyrange iter   0 1 kg" ;;
  G1NF) echo "keyrange iter   0 1 kg" ;;  # [iter-cache 2026-09-22] key iteration whose EXPORT iterator runs with
                                          # fill_cache=false (run_one sets MIG_ITER_FILL_CACHE=0 for this group only):
                                          # same victim reads, no source block-cache inserts = attribution control
                                          # for the cache-pollution cell. Engine/transfer otherwise identical to G1.
  G2) echo "keyrange sst    0 1 kg" ;;
  G6) echo "keyrange sst_all 0 1 kg" ;;  # G6 dumb sst: per-file no-merge — write-once install since 2026-08-19
                                          # (transfer=sst_all_legacy reproduces the old copy install)
  G7) echo "keyrange sst_merged 0 1 kg" ;;  # [2026-08-19] merged-chunk write-once shipping;
                                             # chunk size = MIG_BUFFER_MB (0=unlimited=one chunk)
  G8) echo "keyrange sst_copy 0 1 kg" ;;   # [sst_copy 2026-10-12] copy-and-register SST shipping: live SST bytes copied
                                           # as-is -> dst write-once -> RegisterInPlace at the ORIGINAL level, relink GSN
                                           # layout (mv-OMG with the rename replaced by a copy). aligned=0 like every
                                           # baseline: the boundary L1+ file at lo/hi of a level is slice-extracted; L0 is
                                           # bucket-pure under BUCKET_ALL=1 (else the overlapping set is copy-extracted).
                                           # tcp only; SST_PIPELINE_DEPTH ignored; MIG_COPY_STREAMS = parallel streams.
  G8A) echo "keyrange sst_copy 1 1 kg" ;;  # [sst_copy] same transfer on key-group-aligned SSTs (= mv-OMG's file
                                           # inventory, straddle=0). A/B only -- NOT the baseline (gets the proposal's engine feature).
  G3) echo "hash     iter   0 1 buckets" ;;
  G4) echo "hash     sst    0 1 buckets" ;;
  G0) echo "keyrange iter   0 0 none" ;;   # control: no migration
esac; }

shard_idx_for() { [ "$1" -lt "$HALF" ] && echo "$HA" || echo "$HB"; }

reset_cluster() {  # $1=storage_cp (1 = G5 ownership + CP-only SST deletion)
  local scp="${1:-}"
  echo "  [reset] kill shards + clear HDFS + restart CP/CSA"
  wait_local_nss || true   # [lsass gate] reset is an ssh burst; don't fire it into an outage
  # [cgroup] CG_NAME set => EVERY launch host execs $EXP/ops/cg_exec.sh (serverclient on HA/HB, procp on
  # CP_HOST, userclient on the drivers, start_csa.sh on 87/88 when REMOTE=1). The wrapper only gets there
  # via git; the start_cp.sh check below covers CP_HOST alone. A miss on 87/88 would make `nohup` fail to
  # exec it -> csa_server never starts -> in the default topology only the ★WARN★ "0 CSA registered" (not
  # fatal) -> the group runs on silent local-compaction fallback and is INVALID. Hard verdict up front,
  # before anything is killed, mirroring the start_cp.sh check.
  if [ -n "$CG_NAME" ]; then
    local _cgh
    for _cgh in "$HA" "$HB" "$CP_HOST" $DRIVER_HOST ${EXTRA_DRIVERS:-} $( [ "$REMOTE" = 1 ] && for _h in $SN_HOSTS; do printf "%s.%s " "$OMG_SUBNET" "$_h"; done ); do
      if ! $SSH "$_cgh" "test -x $EXP/ops/cg_exec.sh"; then
        echo "  [reset] ★FATAL CG_NAME=$CG_NAME but $EXP/ops/cg_exec.sh missing or not executable on $_cgh (ops/ not committed/pulled?) -- sync the harness checkout there; group must be skipped"
        return 1
      fi
    done
  fi
  [ "$FT_MODE" = 1 ] && for H in "$S53" "$S54"; do $SSH "$H" "for f in /tmp/${RTAG}_*_ftsup_s*.log; do [ -f \$f ] && touch \$f.stop; done 2>/dev/null; true"; done   # [ft] no restart after this kill
  for H in "$S53" "$S54"; do $SSH "$H" "pgrep -f '[s]erverclient --config' | xargs -r kill -9 2>/dev/null; true" ; done
  # ★ 2026-08-24: wipe the previous run's per-shard artifacts. When a shard dies at startup
  # (0823 nxf_5 G0: transient HDFS NPE -> DB::Open failed) the collector otherwise scp's the
  # PREVIOUS run's /tmp/${RTAG}_${G}_kgstats_s*.csv as if it were this group's — the 0808_2 stale-collection
  # trap, second occurrence. A dead shard must yield NO file, not yesterday's.
  for H in "$S53" "$S54"; do $SSH "$H" "rm -f /tmp/${RTAG}_${G}_kgstats_s*.csv /tmp/${RTAG}_${G}_pcsamples_s*.csv /tmp/${RTAG}_${G}_gpsamples_s*.csv /tmp/${RTAG}_${G}_migphase_s*.csv /tmp/comptrace_s*.csv /tmp/${RTAG}_${G}_srv_s*.log 2>/dev/null; true"; done
  $SSH "$CP_HOST" "$HENV; for d in ${DBPATHS[*]}; do \$HADOOP_HOME/bin/hdfs dfs -rm -r -skipTrash $NN\$d >/dev/null 2>&1; done; \$HADOOP_HOME/bin/hdfs dfs -mkdir -p $NN/kg 2>/dev/null; echo hdfs-cleared"
  # start_cp.sh owns the clean kill: SIGKILL old procp, WAIT until process gone AND 8020 free, start
  # fresh, VERIFY it bound 8020. Synchronous so we see the verdict before loading.
  # [2026-06-29] procp (Storage-CP refcount @53:8020 = $CP_ADDR) is required by G5 RELINK NotifyLink REGARDLESS of
  # REMOTE — with REMOTE=0 it used to be skipped, so the userclient's relink gRPC hit a refused 8020 and
  # the process SIGPIPE-died (0629_14 G5 exit=141 -> lost ALL measurement CSVs). Start procp ALWAYS;
  # only the CSA workers below are remote-compaction-specific.
  # [2026-09-17] the launcher is now TRACKED: $EXP/ops/start_cp.sh (the old untracked
  # launcher outside the repository was lost once). PRO_CP_ADDR tells procp_server where to LISTEN.
  # ★ The launcher must EXIST on $CP_HOST: it only gets there via git (commit ops/ together with this
  # file, then `git reset --hard origin/<branch>` on the server). A missing file makes the ssh exit 127,
  # which used to be a mere WARN -> no procp -> CSAs register once against a dead address -> every
  # compaction silently local (0626_1 trap) and G5 NotifyLink dials a refused port. Hard verdict instead.
  if ! $SSH "$CP_HOST" "test -x $EXP/ops/start_cp.sh"; then
    echo "  [reset] ★FATAL $EXP/ops/start_cp.sh missing or not executable on $CP_HOST (ops/ not committed/pulled?) -- sync the harness checkout there; group must be skipped"
    return 1
  fi
  # [cgroup] $CGPRE passes CG_* through; start_cp.sh itself wraps ./procp_server in ops/cg_exec.sh when CG_NAME is set.
  # reset_cluster has just destroyed this cell's HDFS namespace. Assign a NEW
  # durable registry incarnation; never erase/reuse a live CP journal on restart.
  # For a CP-only restart within the cell reuse the recorded state directory.
  local cp_state_env=""
  # [unified 2026-10-24] opt-in (STORAGE_CP_DURABLE=1): no deployed engine (adc0c12 / 7b85569 / bad7db3) reads
  # STORAGE_CP_STATE_DIR, and run/sst_latency.py sets it itself; off = the start_cp.sh line of every earlier G5 cell.
  if [ "$scp" = 1 ] && [ "$STORAGE_CP_DURABLE" = 1 ]; then
    local cp_state_dir="$OMG_NODE_ROOT/ownership_state/${RTAG}_${G}_$(date +%s)_$$"
    printf -v cp_state_env 'STORAGE_CP_STATE_DIR=%q ' "$cp_state_dir"
    mkdir -p "$OUT/$G"
    printf '%s\n' "$cp_state_dir" >"$OUT/$G/storage_cp_state_dir.txt"
  fi
  local ft_cp_env=""   # [ft 2026-11-04] the FT engine tree + crash file + restart loop for the Storage-CP
  if [ "$FT_MODE" = 1 ]; then
    $SSH "$CP_HOST" "mkdir -p $FT_DRIVER_DIR/${RTAG}_${G}; rm -f $FT_DRIVER_DIR/${RTAG}_${G}/ft_crash_om" 2>/dev/null
    ft_cp_env="FT_CRASH_FILE=$FT_DRIVER_DIR/${RTAG}_${G}/ft_crash_om FT_SUPERVISE_LOG=$FT_DRIVER_DIR/${RTAG}_${G}/ftsup_om.log "
  fi
  if $SSH "$CP_HOST" "PRO_CP_ADDR=$CP_ADDR PROCP_MAX_ACCUMULATION=$PROCP_MAX_ACCUM ${cp_state_env}${ft_cp_env}${CGPRE}bash $EXP/ops/start_cp.sh"; then
    # [verify 2026-09-17] a procp_server built WITH the override prints its effective listen address on
    # its own startup line ("ProCP knobs: ... pro_cp_address=<addr> (from PRO_CP_ADDR)"). A stale-but-
    # present binary prints no such line and listens on the compiled 53:8020 regardless of CP_ADDR
    # (harmless only while CP_HOST=53). ANCHORED on 'ProCP knobs:' because librocksdb.so (linked into
    # procp_server) writes a look-alike '[procp-client] pro_cp_address=... (from PRO_CP_ADDR)' into the
    # same log at library load — a fresh .so next to a stale procp_server must not pass.
    # start_cp.sh rotates the old log, so the suffix-less live file is this instance's. ops/start_cp.sh
    # step 5 already exits 5 on the same condition; this is the belt-and-braces re-check on our side.
    if ! $SSH "$CP_HOST" "grep 'ProCP knobs:' $OMG_NODE_ROOT/logs/procp.log 2>/dev/null | grep -qF 'pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)'"; then
      echo "  [reset] ★WARN★ procp.log on $CP_HOST lacks 'ProCP knobs: ... pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)' -> procp_server is a STALE build (ignores PRO_CP_ADDR, binds compiled 53:8020); relink CaaS-LSM procp_server on $CP_HOST"
    fi
  elif [ "$scp" = 1 ] || [ "$REMOTE" = 1 ]; then
    # A relink group needs procp for NotifyLink (refused port => userclient SIGPIPE, 0629_14) and a
    # REMOTE=1 group needs it for every offloaded compaction (else silent local fallback): no valid
    # measurement is possible, so skip the group rather than run it degraded.
    echo "  [reset] ★FATAL procp restart FAILED on $CP_HOST (see start_cp.sh message above) and this group needs the CP (relink=$scp REMOTE=$REMOTE) -- group must be skipped"
    return 1
  else
    echo "  [reset] WARN: procp restart reported failure"
  fi
  if [ "$REMOTE" = 1 ]; then
    # [verify 2026-09-17] the CN side of the override lives in librocksdb.so (compaction_service.cc
    # getenv("PRO_CP_ADDR")). A librocksdb.so built before it has no such string and dials the compiled
    # 53:8020 for every offloaded compaction -> refused on a dead 53 -> silent kUseLocal fallback (remote
    # run INVALID, no error anywhere). Cheap binary grep for the literal; harmless only while CP_ADDR=53:8020.
    for H in "$CN_A" "$CN_B"; do
      $SSH "$H" "grep -q PRO_CP_ADDR $OMG_ENGINE_BUILD/librocksdb.so 2>/dev/null" \
        || echo "  [reset] ★WARN★ librocksdb.so on $H predates PRO_CP_ADDR (CN dials compiled 53:8020, not $CP_ADDR) -> rebuild rocksdb-shared on $H (gold link)"
    done
    for H in $SN_HOSTS; do
      # [relink/Storage-CP] G5 ONLY: with remote compaction the CSA CREATES the aligned SSTs, so it
      # must NotifyCreate them or the refcount under-counts (CSA-made files would start at 0, then
      # NotifyLink->1, then a single RequestDelete->0 deletes a file the dst still references -> loss).
      # PLAIN COUNT keys on path, so the CSA's shard id is just its node number. Empty for G0-G4 =>
      # CSA env_hdfs hook stays nullptr => baseline bit-identical.
      local cpenv=""; [ "$scp" = 1 ] && cpenv="STORAGE_CP_ADDR=$CP_ADDR STORAGE_CP_SHARD=$H$(cp_protocol_env)"
      # [tuning] per-CSA concurrent compaction-task limit = (all shards' buckets)/(CSA count)
      # = num_shards*L0_BUCKETS/2. Default CSA cap is 5 (far too few for 112 buckets/shard).
      # ★ kill the OLD csa_server with a SELF-EXCLUDING pattern. `pgrep -f csa_server` also matches THIS
      # ssh command's own shell (its cmdline contains the literal "csa_server") -> kill -9 SUICIDES the
      # shell before `start_csa.sh` ever runs -> CSA never (re)starts -> 0 registered -> all compaction
      # falls back to local. This silently invalidated migration_mechanism_0626_1. The '[c]sa_server'
      # bracket trick (same as the [s]erverclient kills) makes the pattern not match its own cmdline.
      # PRO_CP_ADDR: the CSA dials the ProCP at $CP_ADDR (csa_server reads it; unset => compile-time 53:8020).
      # [cgroup] ${CGPRE}/${CGX} are EMPTY unless CG_NAME is set (then: CG_* env + $EXP/ops/cg_exec.sh wrapper,
      # which moves itself into the slice and execs start_csa.sh -> csa_server inherits it).
      local _csa_sh="bash $EXP/ops/start_csa.sh" _csa_env=""   # the tracked launcher; it reads the storage node's cluster.env
      if [ "$FT_MODE" = 1 ]; then
        _csa_env="STORAGE_CP_RPC_ATTEMPTS=$FT_RPC_ATTEMPTS "
      fi
      $SSH "$OMG_SUBNET.$H" "pgrep -f '[c]sa_server' | xargs -r kill -9; sleep 1; PRO_CP_ADDR=$CP_ADDR CSA_MAX_CONCURRENT_TASKS=$CSA_TASKS $cpenv ${_csa_env}${CGPRE}setsid nohup ${CGX}$(_snc=$(sn_cpus_of "$H"); [ -n "$_snc" ] && echo "taskset -c $_snc ")$_csa_sh $H </dev/null >/tmp/csa.log 2>&1 & echo CSA-$H-restarted"
    done
    sleep 5
    # [verify] confirm the CSA actually REGISTERED with the ProCP (poll up to ~15s). A run with 0
    # registered CSAs is NOT a valid remote-compaction measurement: ProCP ConsumeTask sees
    # csa_status_map_.empty() => set_code(1) => CN kUseLocal => every compaction runs LOCAL. This silent
    # mode invalidated migration_mechanism_0626_1. (grep -c prints "0" and exits 1 on no-match, so
    # capture stdout and sanitize to digits — do NOT `|| echo 0` which yields "0\n0".)
    local _ppv _nreg=0 _try=0
    # ★ the LIVE procp writes to logs/procp.log (no suffix); the .{epoch} files are ROTATED old
    # instances. Grepping only .* made the verify read a dead log -> perpetual false "0 registered"
    # (0819 smoke: WARN fired while csa_server ran compactions at 319% CPU).
    _ppv=$($SSH "$CP_HOST" "ls -t $OMG_NODE_ROOT/logs/procp.log $OMG_NODE_ROOT/logs/procp.log.* 2>/dev/null | head -1")
    while [ "$_try" -lt 5 ]; do
      _nreg=$($SSH "$CP_HOST" "grep -c 'Register CSA' '$_ppv' 2>/dev/null")
      _nreg=$(printf '%s' "$_nreg" | tr -dc '0-9'); _nreg=${_nreg:-0}
      [ "$_nreg" -ge 1 ] && break
      sleep 2; _try=$((_try+1))
    done
    # [verify 2026-09-17] each csa_server built WITH the override prints "CSA knobs: pro_cp_address=<addr>
    # (from PRO_CP_ADDR)" at startup (before RegisterCSA). A stale csa_server dials the compiled 53:8020 — it
    # may even have "registered" with a leftover procp on 53 in the default topology, so 'Register CSA'
    # alone cannot tell the two apart. /tmp/csa.log is truncated by the launch above => this instance's.
    # ANCHORED on 'CSA knobs:': csa_server links librocksdb.so, whose own '[procp-client] pro_cp_address=...'
    # line lands in the same log and must not vouch for a stale csa_server binary.
    # ★ POLL, don't sample once (0917 d16m_1/d32m_1): a loaded SN (Anushwar's db_bench co-resident on 87)
    # takes >5 s to get through `hadoop classpath --glob` + JVM init before csa_server prints its knobs, so a
    # single grep right after launch fired a false "STALE build" WARN (and the registration loop above,
    # which stops at >=1, reported "1 CSA registered") although both CSAs came up seconds later. Wait up
    # to ~30 s per SN for the line; only then call it stale. The Register-CSA count is re-read afterwards.
    for H in $SN_HOSTS; do
      local _ct=0
      until $SSH "$OMG_SUBNET.$H" "grep 'CSA knobs:' /tmp/csa.log 2>/dev/null | grep -qF 'pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)'"; do
        _ct=$((_ct+1))
        if [ "$_ct" -ge 10 ]; then
          echo "  [reset] ★WARN★ /tmp/csa.log on $H lacks 'CSA knobs: pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)' after ~30s -> csa_server is a STALE build (dials compiled 53:8020) or never started; relink csa_server on $H / check /tmp/csa.log"
          break
        fi
        sleep 3
      done
    done
    _nreg=$($SSH "$CP_HOST" "grep -c 'Register CSA' '$_ppv' 2>/dev/null"); _nreg=$(printf '%s' "$_nreg" | tr -dc '0-9'); _nreg=${_nreg:-0}
    [ "$_nreg" -ge 2 ] || echo "  [reset] note: $_nreg/2 CSA registered so far (expected 2 with REMOTE=1) -- compaction offload runs on the registered SN(s) only"
    if [ "$_nreg" -ge 1 ]; then
      echo "  [reset] OK: $_nreg CSA registered with ProCP ($_ppv)"
    elif [ "$CP_HOST" != "$OMG_SUBNET.$OMG_CN_A" ]; then
      # Under the CP_HOST override an unregistered CSA is exactly the stale-binary / wrong-CP case the
      # override introduces (see the WARNs above); every compaction would silently fall back to local
      # and invalidate the group, so this is a hard verdict: run_one SKIPS the group instead of WARNing.
      echo "  [reset] ★FATAL 0 CSA registered with ProCP@$CP_ADDR (CP_HOST override active) -> remote run INVALID; group must be skipped. Check 87/88 /tmp/csa.log and $CP_HOST:$OMG_NODE_ROOT/logs/procp.log."
      return 1
    else
      echo "  [reset] ★WARN★ 0 CSA registered with ProCP -> ALL compaction will FALL BACK to local; remote run INVALID. Check 87/88 /tmp/csa.log."
    fi
  fi
  return 0
}

start_shards() {  # $1=mode $2=aligned $3=storage_cp (1 = G5 relink only)
  local mode="$1" aligned="$2" scp="${3:-}"
  # [BucketLSM] L0-bucketing engine ON when this is the relink shard (aligned=1) OR BUCKET_ALL=1 and keyrange.
  # BUCKET_ALL=1 holds the engine constant across all keyrange groups so only the migration method varies.
  local bkton=0
  if [ "$aligned" = 1 ]; then bkton=1; elif [ "$BUCKET_ALL" = 1 ] && [ "$mode" = keyrange ]; then bkton=1; fi
  local l0buckets=$([ "$bkton" = 1 ] && echo "$L0_BUCKETS" || echo 0)
  local parsplit=$([ "$bkton" = 1 ] && echo "$PARALLEL_FLUSH" || echo 0)
  local _srv_ks=$KS; [ "$ROUTER_KS" != 0 ] && _srv_ks=$ROUTER_KS   # [multi-mig] servers route in ROUTER_KS space
  local common="--config=$EXP/experiment.conf --shards=$SHARDS --num_shards=$NS --key_space=$_srv_ks --value_size=$VS --mode=$mode --keygroup_aligned_sst=$aligned --keygroup_align_groups=$ALIGN_GROUPS$([ "$aligned" = 1 ] && [ -n "${ALIGN_BOUNDARIES:-}" ] && echo " --keygroup_align_boundaries=$ALIGN_BOUNDARIES") --remote_compaction=$REMOTE --l0_bucket_count=$l0buckets --parallel_split_flush=$parsplit --max_bg_jobs=$MAX_BG$([ "$MAX_SUBC" != 0 ] && echo " --max_subcompactions=$MAX_SUBC")$([ "$WB_MB" != 0 ] && echo " --write_buffer_mb=$WB_MB")$([ "$MAX_WBN" != 0 ] && echo " --max_write_buffer_number=$MAX_WBN") --trace_compaction=$TRACE --trace_phase=$PHASE --stopgo=$_SG$([ "$_SG" = 1 ] && echo " --stopgo_scope=$STOPGO_SCOPE")$([ "$_SG" = 1 ] && [ "$STOPGO_LIFT_STALL" = 1 ] && echo " --stopgo_lift_stall=1")$([ "$WALL_STATS" != 0 ] && echo " --wall_stats=1")$([ "${SST_PIPELINE_DEPTH:-0}" -gt 0 ] 2>/dev/null && echo " --sst_pipeline_depth=$SST_PIPELINE_DEPTH")$([ "${MIG_COPY_STREAMS:-1}" -gt 1 ] 2>/dev/null && echo " --mig_copy_streams=$MIG_COPY_STREAMS")$([ "${MIG_ITER_STREAMS:-1}" -gt 1 ] 2>/dev/null && echo " --mig_iter_streams=$MIG_ITER_STREAMS")$([ "${MIG_COPY_L0:-0}" = 1 ] && echo " --mig_copy_l0=1")$([ "${MIG_COPY_WHOLE:-0}" = 1 ] && echo " --mig_copy_whole=1")$([ "${COPY_DOUBLE_READ:-0}" = 1 ] && echo " --import_dirty_guard=1")$([ "${RELINK_CATCHUP:-0}" = 1 ] && echo " --relink_src_drop_at_setown=1")$([ "${MIG_COPY_PIPELINE:-0}" = 1 ] && echo " --mig_copy_pipeline=1 --mig_copy_pipe_writers=$MIG_COPY_PIPE_WRITERS --mig_copy_pipe_buf_mb=$MIG_COPY_PIPE_BUF_MB --mig_copy_pipe_readahead=$MIG_COPY_PIPE_READAHEAD$([ "$MIG_COPY_PIPE_READERS" != 1 ] && echo " --mig_copy_pipe_readers=$MIG_COPY_PIPE_READERS")")$([ -n "${MAX_OPEN_FILES:-}" ] && echo " --max_open_files=$MAX_OPEN_FILES")$([ -n "${PCB_STOP_GB:-}" ] && echo " --pending_stop_gb=$PCB_STOP_GB")$([ "${COPY_SRC_RECLAIM:-0}" = 1 ] && echo " --copy_src_reclaim=1")$([ "${LIVE_DST_LIFT:-0}" = 1 ] && echo " --live_dst_lift=1")$([ "${LIVE_LIFT_BARRIER:-0}" = 1 ] && echo " --live_lift_barrier=1")$([ "$MIG_ITER_FILL_CACHE" != 1 ] && echo " --mig_iter_fill_cache=$MIG_ITER_FILL_CACHE")$([ "$MIG_ITER_READAHEAD_MB" != 0 ] && echo " --mig_iter_readahead_mb=$MIG_ITER_READAHEAD_MB")"
  for i in $(seq 0 $((NS-1))); do
    local H; H=$(shard_idx_for $i); local port=$((50051 + i % HALF))
    # [relink/Storage-CP] G5 ONLY: each shard registers SST create/delete to the CP refcount with its
    # OWN shard id. Empty for G0-G4 => env_hdfs GetStorageCpClient() returns nullptr => bit-identical.
    local cpenv=""; [ "$scp" = 1 ] && cpenv="STORAGE_CP_ADDR=$CP_ADDR STORAGE_CP_SHARD=$i$(cp_protocol_env)"
    local ccache=""; [ "$PER_NODE_CACHE" = 1 ] && { [ "$H" = "$S53" ] && ccache="--cache_mb=$CACHE_HIGH" || ccache="--cache_mb=$CACHE_LOW"; }
    local dstl0=""; [ -n "$DST_L0_STOP" ] && [ "$i" = "$MIG_DST" ] && dstl0="--l0_slowdown=${DST_L0_SLOW:-$DST_L0_STOP} --l0_stop=$DST_L0_STOP"   # [dst-bulk]
    local pprobe=""; [ "$PERF_SAMPLE" != 0 ] && pprobe="--perf_sample=$PERF_SAMPLE --perf_csv=/tmp/${RTAG}_${G}_pcsamples_s${i}.csv"
    local gprobe=""; [ "$GET_PERF_SAMPLE" != 0 ] && gprobe="--gperf_sample=$GET_PERF_SAMPLE --gperf_csv=/tmp/${RTAG}_${G}_gpsamples_s${i}.csv"
    local sprobe=""; [ "$SCAN_PERF_SAMPLE" != 0 ] && sprobe="--sperf_sample=$SCAN_PERF_SAMPLE --sperf_csv=/tmp/${RTAG}_${G}_spsamples_s${i}.csv"
    local echof="";  [ "${ECHO_GET:-0}" != 0 ] && echof="--echo_get=$ECHO_GET"   # [echo-ablation] diagnostic only
    # [bottommost-trigger] pass-through: migration snapshots skip the bottommost sweep arm.
    # serverclient default = ON (verified 0820_c16k_2); export MIG_SNAP_NOTRIGGER=0 for the old behavior.
    local snotrig=""; [ -n "${MIG_SNAP_NOTRIGGER:-}" ] && snotrig="MIG_SNAP_NOTRIGGER=$MIG_SNAP_NOTRIGGER"
    # [ft 2026-11-04] FT_MODE=1: WAL on a local dir under ROCKSDB_LOCAL_PREFIX; src drop at the commit in both modes
    local ftflags="" FTSUP=""; if [ "$FT_MODE" = 1 ]; then local _ftd; _ftd=$(ft_local_dir_of "$H")
      $SSH "$H" "rm -rf $_ftd/wal_s$i $_ftd/log_s$i; mkdir -p $_ftd/wal_s$i $_ftd/log_s$i; rm -f $_ftd/ft_crash_s$i /tmp/${RTAG}_${G}_ftsup_s${i}.log.stop" 2>/dev/null   # fresh WAL + engine-LOG dirs per cell
      ftflags="--wal=1 --wal_sync=$FT_WAL_SYNC --wal_dir=$_ftd/wal_s$i --wal_size_limit_mb=$FT_WAL_ARCHIVE_MB --db_log_dir=$_ftd/log_s$i --relink_src_drop_at_setown=1 --ft_mode=1 --ft_log_root=$FT_LOG_ROOT_BASE/${RTAG}_${G}"
      snotrig="$snotrig ROCKSDB_LOCAL_PREFIX=$_ftd STORAGE_CP_RPC_ATTEMPTS=$FT_RPC_ATTEMPTS MIG_MEMTABLE_REQUEST_FLUSH=1 FT_TRACE=1 FT_CRASH_FILE=$(ft_crash_file_of "$H" s$i)"
      FTSUP="bash $EXP/ops/ft_supervise.sh s$i /tmp/${RTAG}_${G}_ftsup_s${i}.log -- "   # restart loop (t1/t2 timestamps)
    fi
    # [cache-handoff] MIG_WARMUP=1: relink ships the moved files' hot blocks src->dst post-cutover
    [ -n "${MIG_WARMUP:-}" ] && snotrig="$snotrig MIG_WARMUP=$MIG_WARMUP"
    # PRO_CP_ADDR (ALL groups): librocksdb's compaction_service.cc dials the ProCP at $CP_ADDR for
    # REMOTE=1 offload; unset => compile-time 53:8020. Env prefix must sit INSIDE the remote string.
    # [cgroup] ${CGPRE}/${CGX} are EMPTY unless CG_NAME is set (see the knob block): then the CG_* env
    # rides the same prefix and $EXP/ops/cg_exec.sh wraps the (taskset) serverclient.
    $SSH "$H" "$HENV$(srv_jvm_env "$H"); cd $EXP; ulimit -n 65536 2>/dev/null; PRO_CP_ADDR=$CP_ADDR $cpenv $_RLENV $_COPYENV $snotrig ${CGPRE}setsid nohup ${CGX}${CN_CORES:+taskset -c $CN_CORES }${FTSUP}build/serverclient $common $ftflags --port=$port --db_path=${DBPATHS[$i]} --shard_index=$i --stats_csv=/tmp/${RTAG}_${G}_kgstats_s${i}.csv --phase_csv=/tmp/${RTAG}_${G}_migphase_s${i}.csv $ccache $dstl0 $pprobe $gprobe $sprobe $echof </dev/null >/tmp/${RTAG}_${G}_srv_s${i}.log 2>&1 & echo s$i-up@$H:$port"
  done
  # ★ 2026-08-24 [shard-readiness gate]: verify every shard ACCEPTS on its port before LOAD.
  # 0823 nxf_5 G0: s0's DB::Open failed on a transient HDFS-client NPE right after the reset;
  # LOAD/RUN then burned 60s x N in connect-retries and the group silently produced garbage.
  # Probe each port ~45s; on failure restart that one shard ONCE and probe again; if it is
  # still down the caller must SKIP the group (start_shards returns 1).
  for i in $(seq 0 $((NS-1))); do
    local rH; rH=$(shard_idx_for $i); local rport=$((50051 + i % HALF)); local up=0 rtry
    for rtry in $(seq 1 15); do
      if $SSH "$rH" "timeout 2 bash -c '</dev/tcp/127.0.0.1/$rport' 2>/dev/null"; then up=1; break; fi
      sleep 3
    done
    # ★ 2026-08-25 [restart backoff]: two restarts, each preceded by a settle pause, instead of one
    # immediate retry. The failure this gate exists for is not a code bug and is not instant to clear:
    # DB::Open dies with "KerberosAuthException: failure to login ... UnixPrincipal: invalid null
    # input: name", i.e. the JVM asked the OS for the user's name and got nothing back. That happens
    # for a stretch of seconds after a heavy run (the directory service goes unresponsive under load),
    # so relaunching in the same second reproduces it -- which is exactly what cost three cells on
    # 0825 (nic out112, cpu out56) and three runs on 0822. Waiting first is the whole fix.
    local ratt
    for ratt in $(seq 1 "${SHARD_RESTART_TRIES:-3}"); do
      [ "$up" = 1 ] && break
      echo "  [start] ★WARN s$i@$rH:$rport not accepting after ~45s — settling ${SHARD_RESTART_WAIT_S:-25}s, then restart $ratt/${SHARD_RESTART_TRIES:-3}"
      local cpenv=""; [ "$scp" = 1 ] && cpenv="STORAGE_CP_ADDR=$CP_ADDR STORAGE_CP_SHARD=$i$(cp_protocol_env)"
      local ccache=""; [ "$PER_NODE_CACHE" = 1 ] && { [ "$rH" = "$S53" ] && ccache="--cache_mb=$CACHE_HIGH" || ccache="--cache_mb=$CACHE_LOW"; }
      local dstl0=""; [ -n "$DST_L0_STOP" ] && [ "$i" = "$MIG_DST" ] && dstl0="--l0_slowdown=${DST_L0_SLOW:-$DST_L0_STOP} --l0_stop=$DST_L0_STOP"   # [dst-bulk]
      local pprobe=""; [ "$PERF_SAMPLE" != 0 ] && pprobe="--perf_sample=$PERF_SAMPLE --perf_csv=/tmp/${RTAG}_${G}_pcsamples_s${i}.csv"
      local gprobe=""; [ "$GET_PERF_SAMPLE" != 0 ] && gprobe="--gperf_sample=$GET_PERF_SAMPLE --gperf_csv=/tmp/${RTAG}_${G}_gpsamples_s${i}.csv"
      local sprobe=""; [ "$SCAN_PERF_SAMPLE" != 0 ] && sprobe="--sperf_sample=$SCAN_PERF_SAMPLE --sperf_csv=/tmp/${RTAG}_${G}_spsamples_s${i}.csv"
      local rechof=""; [ "${ECHO_GET:-0}" != 0 ] && rechof="--echo_get=$ECHO_GET"
      local rsnotrig=""; [ -n "${MIG_SNAP_NOTRIGGER:-}" ] && rsnotrig="MIG_SNAP_NOTRIGGER=$MIG_SNAP_NOTRIGGER"
      [ -n "${MIG_WARMUP:-}" ] && rsnotrig="$rsnotrig MIG_WARMUP=$MIG_WARMUP"
      $SSH "$rH" "pkill -f '[s]erverclient.*--shard_index=$i ' 2>/dev/null; true"
      sleep "${SHARD_RESTART_WAIT_S:-25}"
      # ★ 2026-08-26 [NSS recovery GATE]: the old check only LOGGED "name lookup STILL failing"
      # and relaunched anyway — 0826_ch_1 burned both restarts inside the same PBIS/sssd outage
      # and skipped G5. These outages last MINUTES (id -un observed taking 2min+), so WAIT until
      # the box can resolve its own user (fast) before paying for another launch+45s probe.
      # Bounded by NSS_WAIT_MAX_S (default 600s); HADOOP_USER_NAME cannot rescue this because
      # JAAS runs the required UnixLoginModule (getpwuid) BEFORE the name override applies.
      local _nssw=0
      while ! $SSH "$rH" "timeout 8 id -un >/dev/null 2>&1"; do
        _nssw=$((_nssw + 20))
        if [ "$_nssw" -ge "${NSS_WAIT_MAX_S:-600}" ]; then
          echo "  [start] ★NSS still down on $rH after ${NSS_WAIT_MAX_S:-600}s — launching anyway (last resort)"
          break
        fi
        echo "  [start] name lookup still failing on $rH — waiting for sssd recovery (${_nssw}s/${NSS_WAIT_MAX_S:-600}s)"
        sleep 20
      done
      $SSH "$rH" "$HENV$(srv_jvm_env "$rH"); cd $EXP; ulimit -n 65536 2>/dev/null; PRO_CP_ADDR=$CP_ADDR $cpenv $_RLENV $_COPYENV $rsnotrig ${CGPRE}setsid nohup ${CGX}${CN_CORES:+taskset -c $CN_CORES }build/serverclient $common --port=$rport --db_path=${DBPATHS[$i]} --shard_index=$i --stats_csv=/tmp/${RTAG}_${G}_kgstats_s${i}.csv --phase_csv=/tmp/${RTAG}_${G}_migphase_s${i}.csv $ccache $dstl0 $pprobe $gprobe $sprobe $rechof </dev/null >>/tmp/${RTAG}_${G}_srv_s${i}.log 2>&1 & echo s$i-RErestarted@$rH:$rport"
      up=0
      for rtry in $(seq 1 15); do
        if $SSH "$rH" "timeout 2 bash -c '</dev/tcp/127.0.0.1/$rport' 2>/dev/null"; then up=1; break; fi
        sleep 3
      done
    done
    if [ "$up" != 1 ]; then
      echo "  [start] ★FATAL s$i@$rH:$rport still down after ${SHARD_RESTART_TRIES:-3} restarts — group must be skipped (check /tmp/${RTAG}_${G}_srv_s${i}.log on $rH)"
      return 1
    fi
  done
  echo "  [start] readiness OK: all $NS shard ports accepting"
  # [2026-09-17 stale-binary guard] librocksdb's compaction_service.cc logs
  # '[procp-client] pro_cp_address=<addr> (from PRO_CP_ADDR)' to stderr at library load (=> in
  # srv_s*.log before LOAD) — ONLY when PRO_CP_ADDR is set in the process env (unset => silent, so
  # baselines outside this harness stay byte-identical); the launch above always sets it. A librocksdb
  # built before PRO_CP_ADDR support prints nothing and dials the compiled default 53:8020 for every
  # REMOTE=1 compaction -> silent kUseLocal fallback with no other signal. Under the CP_HOST override
  # with REMOTE=1 that makes the group invalid (FATAL, caller skips); otherwise it is only a WARN
  # (REMOTE=0 never dials the ProCP).
  local _stale_lib="" _si _sH
  for _si in $(seq 0 $((NS-1))); do
    _sH=$(shard_idx_for $_si)
    $SSH "$_sH" "grep -qF '[procp-client] pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)' /tmp/${RTAG}_${G}_srv_s${_si}.log" 2>/dev/null \
      || _stale_lib="$_stale_lib s$_si@$_sH"
  done
  if [ -n "$_stale_lib" ]; then
    echo "  [start] ★WARN★ shard(s)$_stale_lib did not log '[procp-client] pro_cp_address=$CP_ADDR (from PRO_CP_ADDR)' -> librocksdb.so predates PRO_CP_ADDR support (dials 53:8020): rebuild + git-sync CaaS there."
    if [ "$CP_HOST" != "$OMG_SUBNET.$OMG_CN_A" ] && [ "$REMOTE" = 1 ]; then
      echo "  [start] ★FATAL CP_HOST override + REMOTE=1 with a stale librocksdb -> every compaction would fall back to local; group must be skipped"
      return 1
    fi
  fi
  # [cn-cpu-stat 2026-08-24] node-wide CPU-line sampler on each CN. Process rusage
  # (kgstats cpu_user/sys_s) misses bottom-half kernel work — NIC softirq/IRQ,
  # DMA/IOMMU completion — which runs OUTSIDE any process context. /proc/stat's
  # aggregate "cpu" row (user nice system idle iowait irq softirq steal) catches
  # it; 2s cumulative ticks -> /tmp/cnstat.csv, diff offline for per-op budgets.
  # Best-effort like dnstat; bracketed pkill (self-match trap).
  for _cn in "$HA" "$HB" $DRIVER_HOST ${EXTRA_DRIVERS:-}; do
    $SSH "$_cn" 'pkill -f "cnstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_cn" 'printf "%s\n" "echo ts_ms,stat > /tmp/cnstat.csv" "while :; do t=\$(date +%s%3N); head -1 /proc/stat | sed \"s/^/\$t,/\" >> /tmp/cnstat.csv; sleep 2; done" > /tmp/cnstat_loop.sh; setsid nohup bash /tmp/cnstat_loop.sh </dev/null >/dev/null 2>&1 & echo cnstat-started' 2>/dev/null || true
  done
  # [nic-stat 2026-08-24] wire-byte sampler on every CN *and* every load driver. The 0824_e1
  # overnight sampler parsed /proc/net/dev on a hardcoded host and silently recorded 0 for half
  # the cells (it was watching a node the server wasn't on), which is why "64KB is line-rate
  # bound" has no wire evidence. This one derives the interface FROM the data-plane IP on the
  # box it runs on, so it cannot aim at the wrong node, and reads sysfs counters (no column
  # parsing to get wrong). Drivers are sampled too: for the 2-node 64KB case we must be able to
  # show the *clients* were not the wall. 2s cumulative bytes -> /tmp/nicstat.csv.
  for _nh in "$HA" "$HB" $DRIVER_HOST ${EXTRA_DRIVERS:-}; do
    $SSH "$_nh" 'pkill -f "nicstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_nh" 'printf "%s\n" "IF=\$(ip -o -4 addr show | awk \"\\\$4 ~ /^'"$OMG_SUBNET_RE"'[.]/ {print \\\$2; exit}\")" "echo ts_ms,iface,rx_bytes,tx_bytes > /tmp/nicstat.csv" "while :; do t=\$(date +%s%3N); echo \"\$t,\$IF,\$(cat /sys/class/net/\$IF/statistics/rx_bytes),\$(cat /sys/class/net/\$IF/statistics/tx_bytes)\" >> /tmp/nicstat.csv; sleep 2; done" > /tmp/nicstat_loop.sh; setsid nohup bash /tmp/nicstat_loop.sh </dev/null >/dev/null 2>&1 & echo nicstat-started' 2>/dev/null || true
  done
  # [dram-stat 2026-08-24] DRAM bandwidth on each CN via the memory-controller counters
  # (uncore_imc CAS read/write). Needed to tell "the NIC is the wall" apart from "memory
  # bandwidth is the wall" at large value sizes -- at 64KB one GET is copied several times
  # (block cache -> std::string -> socket page frag) and we currently have no measurement of
  # that traffic at all, only an estimate. Works unprivileged here: 53 has perf_event_paranoid=0.
  # -I 2000 emits an interval line per counter; diff-free (already per-interval MiB).
  for _cn in "$HA" "$HB"; do
    $SSH "$_cn" 'pkill -f "cas_count_read" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_cn" 'setsid nohup perf stat -a -e uncore_imc/cas_count_read/,uncore_imc/cas_count_write/ -x, -I 2000 -o /tmp/dramstat.csv -- sleep 86400 </dev/null >/dev/null 2>&1 & echo dramstat-started' 2>/dev/null || true
  done
  # [hdfs-io-stats] supply-side sampler: cumulative /proc/diskstats lines matching DN_DISK_RE (default nvme) on each DataNode,
  # 2s ticks -> /tmp/dnstats.csv (ts_ms + raw line; diff sectors offline for MB/s). Pairs with
  # the per-CN hdfs_rd/wr_mb kgstats columns: CN = demand, DN = what the disks actually did
  # (incl. non-CN consumers like CSA under REMOTE=1). Best-effort: a dead sampler never gates a run.
  # ★ pkill must live in its OWN ssh (bracketed regex): a pkill sharing the launch command
  # would match the launching shell's cmdline (it contains the marker) and kill it pre-launch.
  for _dn in $(for _h in $SN_HOSTS; do printf "%s.%s " "$OMG_SUBNET" "$_h"; done); do
    $SSH "$_dn" 'pkill -f "dnstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_dn" 'printf "%s\n" "echo ts_ms,diskstats > /tmp/dnstats.csv" "while :; do t=\$(date +%s%3N); grep '"$DN_DISK_RE"' /proc/diskstats | sed \"s/^/\$t,/\" >> /tmp/dnstats.csv; sleep 2; done" > /tmp/dnstat_loop.sh; setsid nohup bash /tmp/dnstat_loop.sh </dev/null >/dev/null 2>&1 & echo dnstat-started' 2>/dev/null || true
    # [foreign-load] colleagues' CPU on the shared SN (run/dnload_loop.sh -> /tmp/dnload.csv),
    # the contamination signal the 2026-09-23 RDMA arms lacked. Same bracketed-pkill rule.
    $SSH "$_dn" 'pkill -f "dnload[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$(dirname "${BASH_SOURCE[0]}")/dnload_loop.sh" "$_dn:/tmp/dnload_loop.sh" 2>/dev/null || true
    $SSH "$_dn" 'setsid nohup bash /tmp/dnload_loop.sh </dev/null >/dev/null 2>&1 & echo dnload-started' 2>/dev/null || true
    # [dn-jmx 2026-10-12] HDFS-level DataNode I/O (run/dnjmx_loop.sh -> /tmp/dnjmx.csv): the DataNode service's own
    # BytesWritten/BytesRead (+Remote* = from other hosts) every 2 s, i.e. the storage layer's demand as HDFS sees it,
    # between the CN demand (kgstats hdfs_rd/wr_mb, our shards only) and the device (dnstats). Same bracketed-pkill rule.
    $SSH "$_dn" 'pkill -f "dnjmx[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$(dirname "${BASH_SOURCE[0]}")/dnjmx_loop.sh" "$_dn:/tmp/dnjmx_loop.sh" 2>/dev/null || true
    $SSH "$_dn" 'setsid nohup bash /tmp/dnjmx_loop.sh </dev/null >/dev/null 2>&1 & echo dnjmx-started' 2>/dev/null || true
    # [sn-proc-cpu 2026-10-12] per-process CPU of the two shared services on the storage node: the CSA (remote
    # compaction executor, csa_server) and the DataNode JVM. /proc/<pid>/stat utime+stime (jiffies, USER_HZ=100),
    # cumulative, 2 s -> /tmp/dnproc.csv; pid re-resolved every tick so a restarted service is followed.
    # Pairs with dnload (foreign CPU) and dnstats: "who burned the storage node's CPU during the migration".
    $SSH "$_dn" 'pkill -f "dnproc[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_dn" 'printf "%s\n" "echo ts_ms,csa_pid,csa_jiffies,csa_rss_kb,dn_pid,dn_jiffies,dn_rss_kb > /tmp/dnproc.csv" "j(){ [ -n \"\$1\" ] && [ -r /proc/\$1/stat ] && awk \"{print \\\$14+\\\$15}\" /proc/\$1/stat || echo 0; }" "r(){ [ -n \"\$1\" ] && [ -r /proc/\$1/status ] && awk \"/^VmRSS/{print \\\$2}\" /proc/\$1/status || echo 0; }" "while :; do t=\$(date +%s%3N); c=\$(pgrep -of \"[c]sa_server\" | head -1); d=\$(pgrep -of \"Dproc_[d]atanode\" | head -1); echo \"\$t,\${c:-0},\$(j \$c),\$(r \$c),\${d:-0},\$(j \$d),\$(r \$d)\" >> /tmp/dnproc.csv; sleep 2; done" > /tmp/dnproc_loop.sh; setsid nohup bash /tmp/dnproc_loop.sh </dev/null >/dev/null 2>&1 & echo dnproc-started' 2>/dev/null || true
    # [dn-nic 2026-10-12] the DataNode's fabric NIC counters (same loop as the CN nicstat, /tmp/dnnic.csv): the
    # storage node's share of the fabric = the "shared storage bandwidth" denominator's numerator on the SN side.
    $SSH "$_dn" 'pkill -f "dnnic[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SSH "$_dn" 'printf "%s\n" "IF=\$(ip -o -4 addr show | awk \"\\\$4 ~ /^'"$OMG_SUBNET_RE"'[.]/ {print \\\$2; exit}\")" "echo ts_ms,iface,rx_bytes,tx_bytes > /tmp/dnnic.csv" "while :; do t=\$(date +%s%3N); echo \"\$t,\$IF,\$(cat /sys/class/net/\$IF/statistics/rx_bytes),\$(cat /sys/class/net/\$IF/statistics/tx_bytes)\" >> /tmp/dnnic.csv; sleep 2; done" > /tmp/dnnic_loop.sh; setsid nohup bash /tmp/dnnic_loop.sh </dev/null >/dev/null 2>&1 & echo dnnic-started' 2>/dev/null || true
  done
  sleep 6
}

# Coordinator aborts invalidate every transport, even when the detached driver
# still writes its .done marker. Run this after collection retries so a late
# run.log cannot bypass the gate. Kept standalone for the local gate regression.
migration_validity_gate() {
  local gout="$1" out="$2" group="$3" transfer="$4" migen="${5:-1}" why=""
  if grep -qF -e '[mig] ABORTING migration' \
              -e '[mig] migration aborted; this run is INVALID' \
              -e '[stopgo] ★ABORT' "$gout/run.log" 2>/dev/null; then
    why="coordinator-ABORT"
  elif [ "$migen" = 1 ] && grep -qE '^\[run_group\] userclient exit=[1-9]' "$gout/run.log" 2>/dev/null; then
    # [integrate 2026-10-09] positive evidence only: the migrating group's driver exited non-zero,
    # e.g. an option-validation exit (journal hdfs on a build without MIGRATION_LOG_HDFS) after
    # reset + LOAD had already run. A missing run.log still passes here, as before.
    why="userclient-exit-$(grep -oE '^\[run_group\] userclient exit=[0-9]+' "$gout/run.log" | tail -1 | grep -oE '[0-9]+$')"
  fi
  [ -z "$why" ] && return 0
  local reason="MIGRATION_INVALID group=$group transfer=$transfer failed: $why"
  { echo "$reason"; date '+%Y-%m-%d %H:%M:%S %Z'; } > "$gout/MIGRATION_INVALID"
  echo "$reason" >> "$out/INVALID"
  echo "  [$group] ★MIGRATION_INVALID -- $why -> $gout/MIGRATION_INVALID, no DONE for this run"
  return 1
}

# [rename 2026-10-10] Rename-relink gate (relink groups under MIG_RELINK_MODE=rename only; run_one calls it
# next to the copy-rdma gate). Standalone and OUTSIDE migration_validity_gate -- like that function it is
# sed-extracted and exercised by tools/test_migration_validity_gate.sh without the cluster, so it takes
# everything it needs as arguments: $1 gout $2 out $3 group $4 transfer $5 src shard $6 dst shard
# $7 PHASE (1 = migphase tracing on). Requires ALL of:
#   - the 'relink_mode=rename' banner token in BOTH srv logs (the mode is a server launch env; servers that
#     came up in-place measured the wrong mechanism);
#   - PHASE=1: a ',P0_wait_compaction,' row in migphase_s<src>.csv (the PauseBackgroundWork wait is the
#     baseline's defining cost and must have been recorded -- its absence means the rename path never ran).
#     [bulk rename 2026-10-10] The dst's ',P3b_rename,' row (the parallel hdfsRename pass) is checked too but
#     [rename fix 2026-10-10] ADVISORY only ('★WARNING no P3b_rename row'): the row exists only with an engine
#     that carries the bulk-rename out-param, and a mandatory check would couple this harness to one
#     librocksdb.so build across two repos (a clean cell under an older engine would lose its DONE). The mode
#     receipt is the dst's 'rename-registered' stderr line + the banner; without the row the decomposition
#     merely cannot carve "N files renamed in X ms" out of P3b_register;
#   - NONE of the integrity markers in ANY srv_s*.log: '★RENAME_INVALID' (src copy-extract / PauseBackgroundWork /
#     unregister / lost register ack checks, and [rename fix 2026-10-10] every dst-side rename failure line),
#     'RenameFile.*fail' (dst hdfsRename: the engine's status text inside the register-failed line, or the dst's
#     '[relink] ★RENAME_INVALID RenameFile rename-back failed for N of M files' line = files left at the dst's
#     in-DB path untracked by any MANIFEST while the src MANIFEST still names the old path), 'unsupported
#     batch-register envelope' (binary/mode skew in EITHER direction: an in-place dst refused the rename flag, or
#     a rename dst refused an in-place envelope), 'RegisterExternalFilesInPlace.*failed' /
#     'UnregisterFilesInPlace.*failed' (a LogAndApply failed on either side);
#   - [rename fix 2026-10-11] no serverclient RESTART inside/after the window on either CN: a launch banner that
#     appears after the log's first migration line ('[stopgo] PAUSED', '[export] ENTER', 'rename-registered') ->
#     'restart(sN)' (a rename cell is non-recoverable, design §26; a pre-LOAD readiness restart is benign);
#   - none of migration_validity_gate's three coordinator-abort patterns in run.log ('[mig] ABORTING migration',
#     '[mig] migration aborted; this run is INVALID', '[stopgo] ★ABORT').
# NOTE [rename fix 2026-10-10]: a src-drop failure AFTER the dst acked the register no longer fails the export
# (the dst holds the only copy, so the coordinator proceeds to SETOWN(1)); the cell is invalidated here, from
# the src's ★RENAME_INVALID marker, with no coordinator ABORT in run.log.
# Failure writes $gout/RELINK_RENAME_INVALID + appends to $out/INVALID and returns 1 (run_one then withholds
# DONE, exactly like COPY_RDMA_INVALID). Gate lines: '[G] relink-rename: OK' | '[G] ★RELINK_RENAME_INVALID'.
relink_rename_gate() {
  local gout="$1" out="$2" group="$3" transfer="$4" src="$5" dst="$6" phase="${7:-1}" why="" _s _f _rs
  for _s in "$src" "$dst"; do
    grep -q 'relink_mode=rename' "$gout/srv_s${_s}.log" 2>/dev/null || why="$why banner(s$_s)"
    # [rename fix 2026-10-11] restart receipt: the launch banner (relink_mode=) printed AGAIN after the first
    # migration line of that log ('[stopgo] PAUSED' = the window opened on this CN; '[export] ENTER' /
    # 'rename-registered' = the export touched it) = a serverclient restarted inside or after the window. A
    # rename cell is non-recoverable (design §26: the moved files are referenced by ONE MANIFEST and ownership
    # is process-local, so a restarted dst reclaims the group at its next compaction) -> INVALID. A second
    # banner BEFORE any migration line is start_shards' pre-LOAD readiness restart (benign, passes); a log
    # with no migration line cannot be judged here (the banner / row / marker checks still apply).
    _rs=$(awk '/relink_mode=/ { b = NR } !m && (/\[stopgo\] PAUSED/ || /\[export\] ENTER/ || /rename-registered/) { m = NR } END { print (m && b > m) ? 1 : 0 }' "$gout/srv_s${_s}.log" 2>/dev/null)
    [ "${_rs:-0}" = 1 ] && why="$why restart(s$_s)"
  done
  if [ "$phase" = 1 ]; then
    grep -q ',P0_wait_compaction,' "$gout/migphase_s${src}.csv" 2>/dev/null || why="$why P0_wait_compaction"
    # [bulk rename 2026-10-10] [rename fix 2026-10-10] advisory (see the header): a warning line, never a `why` member
    grep -q ',P3b_rename,' "$gout/migphase_s${dst}.csv" 2>/dev/null \
      || echo "  [$group] ★WARNING no P3b_rename row in migphase_s${dst}.csv (engine predates bulk rename? the rename pass cannot be carved out of P3b_register; cell still valid)"
  fi
  for _f in "$gout"/srv_s*.log; do
    [ -f "$_f" ] || continue
    if grep -qE 'RENAME_INVALID|RenameFile.*fail|unsupported batch-register envelope|RegisterExternalFilesInPlace.*failed|UnregisterFilesInPlace.*failed' "$_f" 2>/dev/null; then
      why="$why integrity($(basename "$_f"))"
    fi
  done
  # [rename fix 2026-10-11] the same three coordinator-abort patterns migration_validity_gate greps (a stopgo
  # abort never prints 'ABORTING migration'; the exit-time summary line covers the INVALID-but-completed cases:
  # truncated inventory, ★RELINK_MODE_SKEW)
  ! grep -qF -e '[mig] ABORTING migration' -e '[mig] migration aborted; this run is INVALID' \
             -e '[stopgo] ★ABORT' "$gout/run.log" 2>/dev/null || why="$why coordinator-ABORT"
  if [ -z "$why" ]; then
    echo "  [$group] relink-rename: OK (banner on both CNs, no restart after the window opened, src P0_wait_compaction, no RENAME_INVALID/rename/envelope/register/unregister failure, no ABORT/INVALID in run.log; dst P3b_rename row advisory)"
    return 0
  fi
  local reason="RELINK_RENAME_INVALID group=$group transfer=$transfer failed:$why"
  echo "  [$group] ★RELINK_RENAME_INVALID -- failed:$why (the cell did not run the rename baseline cleanly) -> $gout/RELINK_RENAME_INVALID, no DONE for this run"
  { echo "$reason"; date '+%Y-%m-%d %H:%M:%S %Z'; } > "$gout/RELINK_RENAME_INVALID"
  echo "$reason" >> "$out/INVALID"
  return 1
}

# [sst_copy 2026-10-12] tcp gate for transfer=sst_copy (run_one calls it next to the rename gate). Proves the export
# really ran the byte-copy path (the coordinator prints the raw --transfer string, so run.log alone cannot tell a stale
# userclient's silent key iteration from sst_copy): src summary line, no src ABORT, no 'unknown transfer byte' (old
# serverclient), no dst register failure, src files= == dst kgstats mig_ingest_files (cumulative; one migration per
# cell), no coordinator abort. Failure -> $gout/SST_COPY_INVALID + $OUT/INVALID, no DONE.
sst_copy_gate() {
  local gout="$1" out="$2" group="$3" transfer="$4" src="$5" dst="$6" why="" _sf _df
  local _srcl="$gout/srv_s${src}.log" _dstl="$gout/srv_s${dst}.log"
  grep -q '^\[sst_copy\] shipped ' "$_srcl" 2>/dev/null || why="$why src-summary"
  ! grep -q '^\[sst_copy\] ABORT' "$_srcl" 2>/dev/null || why="$why src-ABORT"
  ! grep -q 'EXPORT: unknown transfer byte' "$_srcl" 2>/dev/null || why="$why old-serverclient"
  ! grep -q '^\[sst_direct\] register(' "$_dstl" 2>/dev/null || why="$why dst-register-failed"
  _sf=$(awk 'index($0, "[sst_copy] shipped ") == 1 { for (i = 1; i <= NF; i++) if (index($i, "files=") == 1) s += substr($i, 7) } END { printf "%d", s + 0 }' "$_srcl" 2>/dev/null)
  _df=$(awk -F, 'NR == 1 { for (i = 1; i <= NF; i++) if ($i == "mig_ingest_files") c = i } c && NR > 1 && NF >= c { v = $c } END { printf "%d", v + 0 }' "$gout/kgstats_s${dst}.csv" 2>/dev/null)
  { [ "$_sf" = "$_df" ] && [ "$_sf" != 0 ]; } || why="$why counts(src files=$_sf vs dst registered=$_df)"
  ! grep -qF -e '[mig] ABORTING migration' -e '[mig] migration aborted; this run is INVALID' \
             -e '[stopgo] ★ABORT' "$gout/run.log" 2>/dev/null || why="$why coordinator-ABORT"
  if [ -z "$why" ]; then
    echo "  [$group] sst_copy: OK (src summary, no ABORT, no old-binary line, no dst register failure, src files=$_sf == dst registered=$_df, no coordinator abort)"
    return 0
  fi
  local reason="SST_COPY_INVALID group=$group transfer=$transfer failed:$why"
  echo "  [$group] ★SST_COPY_INVALID -- failed:$why -> $gout/SST_COPY_INVALID, no DONE for this run"
  { echo "$reason"; date '+%Y-%m-%d %H:%M:%S %Z'; } > "$gout/SST_COPY_INVALID"
  echo "$reason" >> "$out/INVALID"
  return 1
}

run_one() {  # $1 = group name
  local G="$1"; read -r mode transfer aligned migen mig <<<"$(gcfg "$G")"
  local gout="$OUT/$G"; mkdir -p "$gout"
  echo "=== [$G] mode=$mode transfer=$transfer aligned=$aligned migrate=$migen ($mig) ==="
  local journal_mode=off
  if [ "$migen" = 1 ] && [ "$transfer" = relink ]; then
    journal_mode=$MIGRATION_LOG_MODE
  fi
  echo "  [$G] migration log: mode=$journal_mode sync=$MIGRATION_LOG_SYNC root=${MIGRATION_LOG_ROOT:-<unset>} (coordinator latency measurement; baseline groups remain off)"
  # [copy rdma fix 2026-09-24] arm the copy ring only where it can be used (see _COPYENV_ALL above)
  _COPYENV=""
  if [ "$migen" = 1 ]; then case "$transfer" in iter|sst_all|sst_merged) _COPYENV="$_COPYENV_ALL" ;; esac; fi
  [ -n "$_COPYENV_ALL" ] && echo "  [$G] copy env: ${_COPYENV:-<not forwarded: transfer=$transfer migrate=$migen has no rdma form -> servers at copy_transport=tcp, no ring>}"
  local _copy_invalid=0   # [fix F5] set by the copy-rdma gate below (and [rename 2026-10-10] the rename gate); run_one then returns 1 and the run gets no DONE
  # [rename 2026-10-10] Storage-CP only for IN-PLACE relink. A rename cell's dst is the sole owner of every file it
  # references (renamed into its dir, or the copy-extracted SST) -- no shared files, no NotifyLink -- so its CNs run
  # WITHOUT STORAGE_CP_ADDR (env_hdfs RenameFile/DeleteFile hooks are no-ops: GetStorageCpClient()==nullptr) and the
  # coordinator gets no --storage_cp_addr. The CSAs are reset under the SAME condition, so the CP is told nothing at
  # all in a rename cell (a CP-armed CSA would NotifyCreate outputs the CP-less CNs then hdfsDelete directly, and
  # procp's 'tracked' count would climb for nothing). procp itself still runs: its GC only deletes refcount-0 queued
  # paths, never untracked files.
  local _scp=""; [ "$transfer" = relink ] && [ "$MIG_RELINK_MODE" = inplace ] && _scp=1
  reset_cluster "$_scp" \
    || { echo "  [$G] ★FATAL cluster reset failed (launcher missing / procp did not start / CSA not registered -- see [reset] lines above) -- SKIPPING group"; return 1; }
  # [iter-cache] G1NF: the export iterator must not fill the source block cache (flag goes into the
  # server command line built by start_shards; restored right after so later groups are untouched).
  local _fc_save="$MIG_ITER_FILL_CACHE"; [ "$G" = G1NF ] && MIG_ITER_FILL_CACHE=0
  start_shards "$mode" "$aligned" "$_scp" \
    || { MIG_ITER_FILL_CACHE="$_fc_save"; echo "  [$G] ★FATAL a shard never came up -- SKIPPING group"; return 1; }
  MIG_ITER_FILL_CACHE="$_fc_save"
  local common="--config=$EXP/experiment.conf --shards=$SHARDS --num_shards=$NS --key_space=$KS --value_size=$VS --mode=$mode$([ "$ROUTER_KS" != 0 ] && echo " --router_key_space=$ROUTER_KS")${SEED:+ --seed=$SEED}$([ -n "$INIT_OWN" ] && echo " --init_own=$INIT_OWN")"
  # LOAD  ([cgroup] synchronous foreground launch, so no setsid/nohup: just the CG_* prefix + cg_exec wrapper,
  #        both EMPTY unless CG_NAME is set)
  $SSH "$DRIVER_HOST" "$HENV; cd $EXP; ulimit -n 65536 2>/dev/null; ${CGPRE}${CGX}build/userclient $common --phase=load${TRACE_FILE:+ --workload=trace --trace_file=$TRACE_FILE}" 2>&1 | tail -3 | sed "s/^/  [$G load] /"
  # [flush-before-drain 2026-10-12, opt-in FLUSH_BEFORE_DRAIN=1] whole-DB flush of every shard right after LOAD
  # and BEFORE the drain gate, so the gate (below) also waits for the flush's L0 files to be compacted away and
  # RUN starts with an empty memtable AND L0=0. The cal chains' "run-start flush" (OP_MIG_FLUSH sent right after
  # RUN launch) emptied the memtable but left its 64 bucket L0 files to compact DURING the run: in c66f 14 of them
  # were still there at the 1200 s trigger -> a 20 GB post-cutover compaction burst at the DataNodes that c66r
  # (L0=0 at the trigger) did not have -- run-state noise in the storage-bandwidth and after-window tails.
  # OP_MIG_FLUSH = 3: [3][lo 8B][hi 8B] -> [st 1B]; the server runs db->Flush(wait=true) (lo/hi ignored, not
  # stop-and-go gated). Sent from the driver host over the fabric; st=0 = flushed. Off = byte-identical harness.
  if [ "${FLUSH_BEFORE_DRAIN:-0}" = 1 ]; then
    local _fsh _fh _fp _fst
    for _fsh in $(echo "$SHARDS" | tr ',' ' '); do
      _fh=${_fsh%%:*}; _fp=${_fsh##*:}
      _fst=$($SSH "$DRIVER_HOST" "timeout 900 bash -c 'exec 3<>/dev/tcp/$_fh/$_fp || exit 9; printf \"\\003\\000\\000\\000\\000\\000\\000\\000\\000\\377\\377\\377\\377\\377\\377\\377\\377\" >&3; head -c 1 <&3 | od -An -tu1 | tr -d \" \"'" 2>/dev/null)
      echo "  [$G flush-before-drain] $_fsh -> st=${_fst:-none} (0 = flushed)"
    done
  fi
  # ★ [drain gate 2026-08-20, opt-in DRAIN_GATE=1] LOAD leaves a compaction backlog whose drain
  # time varies wildly with VS/key count; entering RUN mid-drain contaminated the 0819 C x VS
  # sweep's 16k row (arms carried different LOAD debt => post-window asymmetry, row invalid).
  # Gate: poll each shard's live kgstats until pending_comp_bytes < DRAIN_PENDING_MB AND
  # running_comp==0 on DRAIN_QUIET consecutive samples, or give up at DRAIN_MAX_S (run proceeds
  # either way — the gate makes runs comparable, it must never wedge the night). Column indices
  # are resolved from the CSV header, so appended kgstats columns can't break this.
  if [ "${DRAIN_GATE:-0}" = 1 ]; then
    # ★ [2026-09-20] STALE-ESTIMATE ESCAPE. pending_comp_bytes is RocksDB's
    # estimate-pending-compaction-bytes, and at VS=128KB it can PIN at a value
    # the compaction picker never acts on: measured on 0920 eh128kp85r_1 s0, it
    # froze at 8068 MB at ts=20 and never moved again for 3,683 s -- while the
    # tree demonstrably kept compacting underneath it (l0_files 18 -> 17 -> 14
    # -> 6, compact_wr 1425 MB at ts=114) and then went fully idle
    # (running_comp=0, running_flush=0). The gate cannot be satisfied by a
    # counter that no longer tracks reality, so it burned the whole 3600 s
    # DRAIN_MAX_S on a tree that had been quiescent for an hour.
    # Fix: also watch running_flush and l0_files, and treat "nothing has run for
    # DRAIN_STALE consecutive polls AND pending has not moved" as drained. Real
    # debt either has work running or has a pending value that changes; a pinned
    # estimate with an idle engine is the stale case and nothing else.
    local d_deadline=$(( $(date +%s) + ${DRAIN_MAX_S:-3600} )) d_quiet=0 d_stale=0 d_prev=-1
    local d_pb d_rc d_rf d_l0 d_line
    echo "  [$G drain] gate ON: pending<${DRAIN_PENDING_MB:-256}MB & running_comp=0 x${DRAIN_QUIET:-3}"\
         "(stale-escape: idle & pending unchanged x${DRAIN_STALE:-8}; max ${DRAIN_MAX_S:-3600}s)"
    while :; do
      d_pb=0; d_rc=0; d_rf=0; d_l0=0
      for i in $(seq 0 $((NS-1))); do
        local dH; dH=$(shard_idx_for $i)
        # %.0f: awk OFMT prints big pending bytes as 8.3e+09 -> bash integer [ -gt ] errors (seen 0820;
        # gate stayed valid via running_comp, but the pending threshold was silently skipped)
        d_line=$($SSH "$dH" "awk -F, 'NR==1{for(j=1;j<=NF;j++){if(\$j==\"pending_comp_bytes\")p=j;if(\$j==\"running_comp\")r=j;if(\$j==\"running_flush\")f=j;if(\$j==\"l0_files\")l=j}} END{if(p&&r)printf \"%.0f %.0f %.0f %.0f\", \$p, \$r, (f?\$f:0), (l?\$l:0)}' /tmp/${RTAG}_${G}_kgstats_s${i}.csv" 2>/dev/null)
        set -- ${d_line:-0 999 999 999}   # unreadable/missing stats => treat as busy, keep waiting
        [ "$1" -gt "$d_pb" ] && d_pb=$1
        [ "$2" -gt "$d_rc" ] && d_rc=$2
        [ "$3" -gt "$d_rf" ] && d_rf=$3
        [ "$4" -gt "$d_l0" ] && d_l0=$4
      done
      if [ "$d_pb" -lt $(( ${DRAIN_PENDING_MB:-256} * 1048576 )) ] && [ "$d_rc" -eq 0 ]; then
        d_quiet=$((d_quiet+1))
        [ "$d_quiet" -ge "${DRAIN_QUIET:-3}" ] && { echo "  [$G drain] quiescent — starting RUN"; break; }
      else
        d_quiet=0
      fi
      # stale-estimate escape: engine idle (no compaction, no flush) AND the
      # pending estimate has not budged since the previous poll.
      if [ "$d_rc" -eq 0 ] && [ "$d_rf" -eq 0 ] && [ "$d_pb" -eq "$d_prev" ]; then
        d_stale=$((d_stale+1))
        if [ "$d_stale" -ge "${DRAIN_STALE:-8}" ]; then
          echo "  [$G drain] idle with a PINNED pending estimate (${d_pb} B unchanged x$d_stale, l0=$d_l0,"\
               "no compaction, no flush) — treating as drained, starting RUN"
          break
        fi
      else
        d_stale=0
      fi
      d_prev=$d_pb
      if [ "$(date +%s)" -ge "$d_deadline" ]; then
        echo "  [$G drain] ★WARN★ DRAIN_MAX_S hit with pending=$((d_pb/1048576))MB running=$d_rc — proceeding anyway (flag this group)"
        break
      fi
      echo "  [$G drain] pending=$((d_pb/1048576))MB running=$d_rc flush=$d_rf l0=$d_l0 quiet=$d_quiet/${DRAIN_QUIET:-3} stale=$d_stale/${DRAIN_STALE:-8}"
      sleep "${DRAIN_POLL_S:-15}"
    done
  fi
  # migration spec
  local migargs="--migrate_enable=$migen"
  if [ "$migen" = 1 ]; then
    migargs="$migargs --transfer=$transfer --migrate_src=$MIG_SRC --migrate_dst=$MIG_DST --migrate_at_s=$AT_S"
    if [ "$mig" = kg ]; then migargs="$migargs --migrate_kg=$MIG_LO:$MIG_HI"; else migargs="$migargs --migrate_buckets=$MIG_BUCKETS"; fi
    # [multi-mig] sequential relink plan (client-side --migrate_plan overrides --migrate_kg)
    [ -n "$MIG_PLAN" ] && migargs="$migargs --migrate_plan=$MIG_PLAN"
    # [par-mig 2026-11-13] all plan entries at once inside one stop-and-go window (off: no flag, byte-identical)
    [ -n "$MIG_PLAN" ] && [ "$MIG_PLAN_PARALLEL" = 1 ] && migargs="$migargs --migrate_plan_parallel=1"
    # [relink/Storage-CP] G5 ONLY: driver bumps the CP refcount (NotifyLink) at relink commit. Empty
    # --storage_cp_addr for G0-G4 => StorageNotifyLink() is a no-op => baselines unaffected.
    # [rename 2026-10-10] and only for IN-PLACE relink (a rename src returns an empty path list anyway).
    [ "$transfer" = relink ] && [ "$MIG_RELINK_MODE" = inplace ] && migargs="$migargs --storage_cp_addr=$CP_ADDR"
    # [rename fix 2026-10-11] the coordinator's own view of the mode (its journal EXPORT records carry
    # relink_mode=rename, and a src that returns shared paths is ★RELINK_MODE_SKEW -> INVALID). The driver host
    # does not get _RLENV, so this is an explicit flag; inplace: no flag => the migargs line is byte-identical.
    [ "$transfer" = relink ] && [ "$MIG_RELINK_MODE" = rename ] && migargs="$migargs --relink_mode=rename"
    # [stopgo §26] coordinator side of the mode (server side = --stopgo in start_shards' common).
    # SG_WATCHDOG_S: coordinator SO_RCVTIMEO (§26 #8). Default 3600 is BELOW the 128B iter transfer
    # (~3600s measured 0807_2) — a sweep that runs slow copy baselines under stopgo must raise it
    # above its worst expected transfer, or the watchdog aborts the migration right before it lands.
    [ "$MIG_MODE" = stopgo ] && migargs="$migargs --mig_mode=stopgo --stopgo_watchdog_s=${SG_WATCHDOG_S:-3600} --stopgo_scope=$STOPGO_SCOPE"
    # [lift-at-arm 2026-10-23] the coordinator half of STOPGO_LIFT_STALL: copy baselines send OP 31 before their quiesce
    [ "$MIG_MODE" = stopgo ] && [ "$STOPGO_LIFT_STALL" = 1 ] && migargs="$migargs --stopgo_lift_stall=1"
    if [ "$transfer" = relink ] && [ "$journal_mode" != off ]; then
      migargs="$migargs --migration_log=$journal_mode --migration_log_sync=$MIGRATION_LOG_SYNC"
      if [ "$journal_mode" = hdfs ]; then
        migargs="$migargs --migration_log_root=$MIGRATION_LOG_ROOT"
      fi
    fi
    # [stopgo settle 2026-09-18] STOPGO_SETTLE=1: hold OP_RESUME until the dst's compaction debt is
    # drained (coordinator polls OP_MIG_SETTLE on its dst control conn) -> ph_stop_window = transfer
    # + install + dst compaction drain. Off (default): the stopgo line above is byte-identical.
    [ "$MIG_MODE" = stopgo ] && [ "$STOPGO_SETTLE" = 1 ] && migargs="$migargs --stopgo_settle=1 --stopgo_settle_max_s=$STOPGO_SETTLE_MAX_S --stopgo_settle_quiet=$STOPGO_SETTLE_QUIET"
    # [sst_merged] chunk-buffer hyperparameter (harmless for other transfers)
    [ "$MIG_BUFFER_MB" != 0 ] && migargs="$migargs --mig_buffer_mb=$MIG_BUFFER_MB"
    # [catch-up pipeline 2026-09-19] copy-first live catch-up: CATCHUP_PIPE=W PUTs in flight per replay round,
    # CATCHUP_MAX_S=S time cap (then the cutover moves the rest under FORBIDDEN). Unset/0 = old serial, unbounded.
    [ "${CATCHUP_PIPE:-0}" -gt 1 ] 2>/dev/null && migargs="$migargs --catchup_pipeline=$CATCHUP_PIPE"
    [ "${CATCHUP_MAX_S:-0}" -gt 0 ] 2>/dev/null && migargs="$migargs --catchup_max_s=$CATCHUP_MAX_S"
  fi
  # ★ 2026-08-08: wipe the driver's scratch + done-marker in their OWN verified ssh, BEFORE
  # launching. 0808_2's G5 launch ssh died on a transient `No user exists for uid <AD uid>`
  # from node71's NSS, so nothing was cleared and nothing was started -- but a /tmp/G5.done
  # left by an earlier smoke run was still there, so the poll below returned instantly and the
  # group "completed" by collecting that older run's CSVs (a 240s KS=20M relink silently
  # published as a 1500s KS=100M one). Retry the wipe, and refuse to run the group if it fails.
  local cleared=""
  # NSS/SSSD blips on the driver last MINUTES, not seconds (0821: 3 groups skipped on a
  # 15s retry budget) -> escalating backoff totalling ~6min before giving up. The FATAL
  # skip below stays as the last resort — never publish stale CSVs.
  wait_local_nss || true   # [lsass gate] the wipe/launch ssh clients die locally during an outage
  for _slp in 0 5 15 30 60 60 60 60 60; do
    sleep "$_slp"
    cleared=$($SSH "$DRIVER_HOST" "rm -rf /tmp/${RTAG}_$G /tmp/${RTAG}_$G.done && mkdir -p /tmp/${RTAG}_$G && test ! -e /tmp/${RTAG}_$G.done && echo wiped" 2>/dev/null)
    [ "$cleared" = wiped ] && break
    echo "  [$G] driver scratch wipe failed; retrying in ${_slp}s+"
  done
  if [ "$cleared" != wiped ]; then
    echo "  [$G] ★FATAL cannot clear $DRIVER_HOST:/tmp/${RTAG}_$G -- SKIPPING (would publish stale CSVs)"
    return 1
  fi
  # [multi-driver] EXTRA_DRIVERS (space-separated hosts) share the RUN load. Rationale: one driver
  # node saturates its own CPU near ~500-600k GET/s (kernel socket+scheduler work per op exceeds the
  # server's), so single-driver "ceilings" are client artifacts. Open-loop TOTAL rates are split
  # evenly across all 1+N drivers; each driver runs its own full thread pool. Server-side kgstats
  # get_cnt is the ground truth for achieved throughput (client run.logs are per-driver partials).
  # EXTRA_DRIVERS empty (default) => single-driver behavior, byte-identical to before.
  local DRIVERS="$DRIVER_HOST${EXTRA_DRIVERS:+ $EXTRA_DRIVERS}"
  local ND=0; for _d in $DRIVERS; do ND=$((ND+1)); done
  local TSR_D=$(( TSR / ND )) TPR_D=$(( TPR / ND )) TGR_D=$(( TGR / ND ))
  for EH in ${EXTRA_DRIVERS:-}; do
    $SSH "$EH" "rm -rf /tmp/${RTAG}_$G /tmp/${RTAG}_$G.done && mkdir -p /tmp/${RTAG}_$G" 2>/dev/null \
      || { echo "  [$G] ★FATAL cannot clear extra driver $EH:/tmp/${RTAG}_$G -- SKIPPING"; return 1; }
  done
  # RUN (measurement CSVs -> remote /tmp/gout then fetched). Detached on 53 + polled so a driver
  # network drop can't kill it; marker file /tmp/${RTAG}_$G.done signals completion.
  local launched="" DH=""
  for DH in $DRIVERS; do
  launched=""
  # ★ 2026-08-23: ONLY the main driver runs the migration coordinator. Replicating $migargs to
  # EXTRA_DRIVERS launched N concurrent coordinators for the SAME range (first multi-driver run
  # with a migrating group, 0823 nxf_4): 3 exports raced, the dst installed the same 77-file
  # relink batch twice, and the 3rd RegisterExternalFilesInPlace died with force_consistency_checks
  # "L1 has overlapping ranges" -> every coordinator aborted. Extras are pure load generators.
  if [ "$FT_MODE" = 1 ] && [ "$migen" = 1 ]; then   # [ft 2026-11-04] the Migration Module is its own process: launch migcoord, the client follows its routes
    local _ftd="$FT_DRIVER_DIR/${RTAG}_${G}" _ftplan="${FT_PLAN:-$MIG_LO:$MIG_HI:$MIG_SRC:$MIG_DST@$AT_S}"
    migargs="--migrate_enable=0 --ft_client=1 --mm_addr=$DRIVER_HOST:$FT_MM_PORT --ft_ack_dump=$_ftd/acked --live_copy_redirect=1 --scan_redirect=1"
    # pkill -x (process name), NOT -f with a pattern: the remote 'bash -c' command line below contains the literal
    # 'migcoord --shards=' of the launch, so a -f pattern killed the launching shell itself (smoke 1105_ftss_3: no migcoord).
    $SSH "$DRIVER_HOST" "pkill -9 -x migcoord 2>/dev/null; mkdir -p $_ftd; rm -f $_ftd/ft_crash_mm $_ftd/ftsup_mm.log.stop; $HENV; cd $EXP; FT_CRASH_FILE=$_ftd/ft_crash_mm setsid nohup bash $EXP/ops/ft_supervise.sh mm $_ftd/ftsup_mm.log -- build/migcoord --shards=$SHARDS --ft_hdfs=$OMG_SUBNET.$OMG_NN:$OMG_NN_PORT --ft_log_root=$FT_LOG_ROOT_BASE/${RTAG}_${G} --mm_port=$FT_MM_PORT --mig_mode=$MIG_MODE --plan='$_ftplan' --drop_delay_s=${STOPGO_DROP_DELAY_S:-5} --step_gap_s=$FT_STEP_GAP_S --out=$_ftd/mm_timeline.csv >> $_ftd/migcoord.log 2>&1 < /dev/null & echo mm-launched"
    sleep 2
    echo "  [$G] [ft] migcoord launched on $DRIVER_HOST: plan $_ftplan, log root $FT_LOG_ROOT_BASE/${RTAG}_${G}, client routes from $DRIVER_HOST:$FT_MM_PORT"
  fi
  local _ma="$migargs"; [ "$DH" != "$DRIVER_HOST" ] && _ma="--migrate_enable=0"
  # [cgroup] ${CGPRE}/${CGX} EMPTY unless CG_NAME is set. The wrapper goes INSIDE the bash -c, directly in
  # front of userclient (CG_* env is inherited from the outer prefix; cg_exec execs userclient so it still
  # lands in the slice) — NOT around the bash -c: there a refusal (CG_STRICT=1 -> exit 7) or a missing/
  # broken wrapper would leave `echo $G-run-launched` firing, no receipt anywhere (stdout/err -> /dev/null),
  # no 'userclient exit=' line and no .done -> run_one sleeps the full budget and collects an empty group.
  # Inside, cg_exec's receipt/FATAL lands in run.log, exit=7 is logged and .done is written as before.
  for _try in 1 2 3; do
    launched=$($SSH "$DH" "$HENV; cd $EXP; ${CGPRE}setsid nohup bash -c 'ulimit -n 65536 2>/dev/null; ${CGX}build/userclient $common --phase=run --run_seconds=$RUN_S --put_threads=$PUT_T --put_pipeline=$PUT_PIPE$([ "$PUT_POOL_PER_SHARD" = 1 ] && echo " --put_pool_per_shard=1")${MIG_BARRIER_WATCHDOG_S:+ --mig_barrier_watchdog_s=$MIG_BARRIER_WATCHDOG_S} --scan_threads=$SCAN_T --scan_pipeline=$SCAN_PIPE --target_put_rate=$TPR_D --target_scan_rate=$TSR_D --get_threads=$GET_T --get_pipeline=$GET_PIPE --target_get_rate=$TGR_D ${WORKLOAD:+--workload=$WORKLOAD} ${YCSB_DIST:+--ycsb_dist=$YCSB_DIST} ${ZIPF_THETA:+--zipf_theta=$ZIPF_THETA} ${KEY_CLUSTERS:+--key_clusters=$KEY_CLUSTERS} ${SHARD_AFFINITY:+--shard_affinity=$SHARD_AFFINITY}${TRACE_FILE:+ --trace_file=$TRACE_FILE}$([ "$TRACE_RATE" != 0 ] && echo " --trace_rate=$TRACE_RATE")$([ "$TRACE_ORDER" = 1 ] && echo " --trace_order=1")${TRACE_WORKERS:+ --trace_workers=$TRACE_WORKERS}$([ "$SCAN_SPLIT" != 0 ] && echo " --scan_split=$SCAN_SPLIT")$([ "$ND" != 1 ] && echo " --num_drivers=$ND") ${HOT_SET:+--hot_set_fraction=$HOT_SET} ${HOT_OP:+--hot_op_fraction=$HOT_OP} ${KR_A:+--kr_a=$KR_A} ${KR_B:+--kr_b=$KR_B} ${KR_NUM:+--keyrange_num=$KR_NUM} ${PFX_A:+--keyrange_dist_a=$PFX_A} ${PFX_B:+--keyrange_dist_b=$PFX_B} ${PFX_C:+--keyrange_dist_c=$PFX_C} ${PFX_D:+--keyrange_dist_d=$PFX_D} ${KEY_DIST_A:+--key_dist_a=$KEY_DIST_A} ${KEY_DIST_B:+--key_dist_b=$KEY_DIST_B} $( [ "$SCAN_MAX" != 0 ] && echo "--scan_max=$SCAN_MAX" ) ${REGIONS:+--regions=$REGIONS} ${CDF_WINDOWS:+--cdf_windows=$CDF_WINDOWS} ${PHASE_WINDOWS:+--phase_windows=$PHASE_WINDOWS} $( [ "$CDF_MIG_WINDOWS" != 0 ] && echo "--cdf_mig_windows=$CDF_MIG_WINDOWS" )$( [ "$LAT_BIN_MS" != 0 ] && echo " --lat_bin_ms=$LAT_BIN_MS --lat_bin_range=${LAT_BIN_RANGE:-$MIG_LO:$MIG_HI}" )$( [ "$RELINK_WINDOW_WAIT_MS" != 0 ] && echo " --relink_window_wait_ms=$RELINK_WINDOW_WAIT_MS" )$( [ "$LIVE_ARM_BARRIER" = 1 ] && echo " --live_arm_barrier=1" )$( [ "${LIVE_LIFT_BARRIER:-0}" = 1 ] && echo " --live_lift_barrier=1" )$( [ "$LIVE_SRC_DROP_DELAY_S" != 0 ] && echo " --live_src_drop_delay_s=$LIVE_SRC_DROP_DELAY_S" )$( [ "$LIVE_COPY_REDIRECT" = 1 ] && echo " --live_copy_redirect=1" )$( [ "$SCAN_REDIRECT" = 1 ] && echo " --scan_redirect=1" )$( [ "${RELINK_CATCHUP:-0}" = 1 ] && echo " --relink_catchup=1" )$( [ "${COPY_DOUBLE_READ:-0}" = 1 ] && echo " --copy_double_read=1" ) --read_op=$READ_OP $( [ "$PUT_RTT" != 0 ] && echo "--put_rtt=1" ) --out_dir=/tmp/${RTAG}_$G $_ma > /tmp/${RTAG}_$G/run.log 2>&1; rc=\$?; echo \"[run_group] userclient exit=\$rc\" >> /tmp/${RTAG}_$G/run.log; echo done > /tmp/${RTAG}_$G.done' </dev/null >/dev/null 2>&1 & echo $G-run-launched" 2>/dev/null | grep -c -- "-run-launched")
    [ "${launched:-0}" -gt 0 ] && { echo "$G-run-launched@$DH"; break; }
    echo "  [$G] launch attempt $_try on $DH produced no confirmation; retrying"; sleep 5
  done
  if [ "${launched:-0}" -eq 0 ]; then
    echo "  [$G] ★FATAL userclient never launched on $DH -- SKIPPING group"
    return 1
  fi
  done
  # poll for completion. budget MUST exceed the actual run: at high throughput (8 buckets) the
  # closed-loop in-flight backlog drains for a long time AFTER run_seconds expires (observed ~1985s
  # for RUN_S=1200, ~1.65x). RUN_S+240 timed out mid-drain -> premature collect+shard-kill corrupted
  # the LAST group's measurement (run_3 G0: empty run.log). 2*RUN_S+600 covers ~2.5x overshoot.
  local waited=0 budget=$(( RUN_S * 2 + 600 + MIG_BUDGET_S ))   # [stopgo] +MIG_BUDGET_S slack
  while [ "$waited" -lt "$budget" ]; do
    local _all=1
    for DH in $DRIVERS; do $SSH "$DH" "test -f /tmp/${RTAG}_$G.done" 2>/dev/null || { _all=0; break; }; done
    [ "$_all" = 1 ] && break
    sleep 10; waited=$((waited+10))
  done
  wait_local_nss || true   # [lsass gate] collection is the biggest ssh/scp burst
  $SSH "$DRIVER_HOST" "grep -iE 'mechanism|mig\]|throughput|breakdown|dispersion|relink' /tmp/${RTAG}_$G/run.log 2>/dev/null" | sed "s/^/  [$G run] /"
  for EH in ${EXTRA_DRIVERS:-}; do
    $SSH "$EH" "grep -iE 'throughput' /tmp/${RTAG}_$G/run.log 2>/dev/null" | sed "s/^/  [$G run@$EH] /"
  done
  # collect: measurement CSVs + per-shard stats (CSVs live on the DRIVER host's /tmp/${RTAG}_$G)
  $SCP -q "$DRIVER_HOST:/tmp/${RTAG}_$G/*.csv" "$gout/" 2>/dev/null || true
  # [multi-driver] extra drivers' partial run.log+CSVs -> per-driver subdirs (server kgstats is the
  # ground truth for totals; these are for per-driver latency/sanity)
  for EH in ${EXTRA_DRIVERS:-}; do
    mkdir -p "$gout/driver_$EH"
    $SCP -q "$EH:/tmp/${RTAG}_$G/run.log" "$gout/driver_$EH/" 2>/dev/null || true
    $SCP -q "$EH:/tmp/${RTAG}_$G/*.csv" "$gout/driver_$EH/" 2>/dev/null || true
  done
  for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_kgstats_s${i}.csv" "$gout/kgstats_s${i}.csv" 2>/dev/null || true; done
  # [comptrace] per-compaction event trace (only present when TRACE=1) — dst=s2 (node54) is the one to read.
  [ "$TRACE" = 1 ] && for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/comptrace_s${i}.csv" "$gout/comptrace_s${i}.csv" 2>/dev/null || true; done
  # [perfprobe] raw PerfContext samples (only when PERF_SAMPLE>0)
  [ "$PERF_SAMPLE" != 0 ] && for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_pcsamples_s${i}.csv" "$gout/pcsamples_s${i}.csv" 2>/dev/null || true; done
  # [getprobe] raw GET PerfContext samples (only when GET_PERF_SAMPLE>0)
  [ "$GET_PERF_SAMPLE" != 0 ] && for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_gpsamples_s${i}.csv" "$gout/gpsamples_s${i}.csv" 2>/dev/null || true; done
  # [scanprobe] raw SCAN PerfContext samples (only when SCAN_PERF_SAMPLE>0)
  [ "$SCAN_PERF_SAMPLE" != 0 ] && for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_spsamples_s${i}.csv" "$gout/spsamples_s${i}.csv" 2>/dev/null || true; done
  # [migphase] per-phase migration trace. src and dst rows come from DIFFERENT nodes and are joined on
  # their absolute epoch_ms, so record each node's clock ONE MORE TIME right after the run: clock_skew.csv
  # holds (node, epoch_ms, local_epoch_ms) so the offline join can bound the skew instead of assuming
  # perfect NTP. Cheap (one ssh per node) and it makes any cross-node overlap claim falsifiable.
  if [ "$PHASE" = 1 ]; then
    for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_migphase_s${i}.csv" "$gout/migphase_s${i}.csv" 2>/dev/null || true; done
    { echo "node,remote_epoch_ms,local_epoch_ms"
      for H in $S53 $S54 $DRIVER_HOST; do
        r=$($SSH "$H" "date +%s%3N" 2>/dev/null); l=$(date +%s%3N 2>/dev/null || date +%s000)
        echo "$H,${r:-NA},$l"
      done; } > "$gout/clock_skew.csv" 2>/dev/null || true
  fi
  # [per-run log archive] preserve ProCP/CSA/serverclient/run logs ALONGSIDE the CSVs so a later
  # diagnosis can't be contaminated by subsequent runs. These logs live in shared /tmp + rotated
  # $OMG_NODE_ROOT/logs and get overwritten — exactly why migration_mechanism_0626_1's freeze could
  # not be root-caused (could not tell its procp log from a later run's). Now self-contained per run.
  $SCP -q "$DRIVER_HOST:/tmp/${RTAG}_$G/run.log" "$gout/run.log" 2>/dev/null || true
  # ★ 2026-08-08: collect the CURRENT log, $OMG_NODE_ROOT/logs/procp.log. start_cp.sh
  # rotates the previous instance's log to procp.log.<epoch> when it starts THIS group's
  # procp, so `ls -t procp.log.*` returns the PREVIOUS group's log — every "G5 procp.log"
  # we have ever archived is actually G6's. That off-by-one-group log sent the 0807_2
  # post-mortem down a dead end (it showed tracked=0, i.e. a baseline group with no
  # relink, and looked like the refcount had never armed at all).
  $SCP -q "$CP_HOST:$OMG_NODE_ROOT/logs/procp.log" "$gout/procp.log" 2>/dev/null || true
  # Gate: a relink group MUST show NotifyLink (refcount++ for the adopted external_path
  # reference). Zero means the destination's references are unprotected and the CP's GC
  # will reclaim files it is still reading -- exactly the 0807_2 dst destruction.
  # [batch 2026-09-09] The engine now sends ONE NotifyLinkBatch RPC per register; procp still
  # prints one "NotifyLink   path=" line per path (+ one "link-batch n=N" summary that does
  # NOT contain the substring), so this per-file count is unchanged.
  if [ "$transfer" = relink ]; then
    # grep -c prints 0 AND exits 1 on no-match, so `|| echo 0` appended a second
    # line and made the arithmetic test below barf ("[: 0\n0"). Read it plainly.
    local _nl=0
    [ -f "$gout/procp.log" ] && _nl=$(grep -c 'NotifyLink' "$gout/procp.log")
    if [ "$MIG_RELINK_MODE" = rename ]; then
      # [rename 2026-10-10] nothing is shared in a rename cell: the src returns an EMPTY path list, the
      # coordinator's NotifyLink is a no-op and no CN/CSA is CP-armed, so the expectation inverts -- a
      # NotifyLink here means some node ran CP-armed (mode skew), not protection.
      if [ "${_nl:-0}" -gt 0 ]; then
        echo "  [$G] ★WARNING storage-cp: rename mode, dst sole owner, no NotifyLink expected -- but procp saw NotifyLink x$_nl (a CP-armed node in a rename cell?)"
      else
        echo "  [$G] storage-cp: rename mode, dst sole owner, no NotifyLink expected (x$_nl)"
      fi
    elif [ "${_nl:-0}" -gt 0 ]; then
      echo "  [$G] storage-cp: NotifyLink x$_nl (refcount armed)"
    else
      echo "  [$G] ★WARNING storage-cp: ZERO NotifyLink -- relinked files are UNPROTECTED"
    fi
  fi
  for H in $SN_HOSTS; do $SCP -q "$OMG_SUBNET.$H:/tmp/csa.log" "$gout/csa_$H.log" 2>/dev/null || true; done
  # [hdfs-io-stats] stop + collect the DataNode disk samplers
  for H in $SN_HOSTS; do
    $SSH "$OMG_SUBNET.$H" 'pkill -f "dnstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$OMG_SUBNET.$H:/tmp/dnstats.csv" "$gout/dnstats_$H.csv" 2>/dev/null || true
    # [foreign-load] stop + collect the colleagues'-CPU sampler (dnload_<H>.csv)
    $SSH "$OMG_SUBNET.$H" 'pkill -f "dnload[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$OMG_SUBNET.$H:/tmp/dnload.csv" "$gout/dnload_$H.csv" 2>/dev/null || true
    # [dn-jmx 2026-10-12] + [dn-nic]: stop + collect (dnjmx_<H>.csv, nicstat_<subnet>.<H>.csv like the CN files)
    $SSH "$OMG_SUBNET.$H" 'pkill -f "dnjmx[_]loop" 2>/dev/null; pkill -f "dnnic[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$OMG_SUBNET.$H:/tmp/dnjmx.csv" "$gout/dnjmx_$H.csv" 2>/dev/null || true
    $SCP -q "$OMG_SUBNET.$H:/tmp/dnnic.csv" "$gout/nicstat_$OMG_SUBNET.$H.csv" 2>/dev/null || true
    # [sn-proc-cpu 2026-10-12] stop + collect the CSA / DataNode process-CPU sampler (dnproc_<H>.csv)
    $SSH "$OMG_SUBNET.$H" 'pkill -f "dnproc[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$OMG_SUBNET.$H:/tmp/dnproc.csv" "$gout/dnproc_$H.csv" 2>/dev/null || true
  done
  # [cn-cpu-stat] stop + collect the CN node-CPU samplers (softirq/IRQ accounting)
  for H in "$HA" "$HB" $DRIVER_HOST ${EXTRA_DRIVERS:-}; do
    $SSH "$H" 'pkill -f "cnstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$H:/tmp/cnstat.csv" "$gout/cnstat_$H.csv" 2>/dev/null || true
  done
  # [dram-stat] stop + collect the memory-controller counters (CN only)
  for H in "$HA" "$HB"; do
    $SSH "$H" 'pkill -f "cas_count_read" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$H:/tmp/dramstat.csv" "$gout/dramstat_$H.csv" 2>/dev/null || true
  done
  # [nic-stat] stop + collect the wire-byte samplers (CNs AND drivers; filename carries the host
  # so a mis-aimed sampler is visible in the filename instead of silently reading zero)
  for H in "$HA" "$HB" $DRIVER_HOST ${EXTRA_DRIVERS:-}; do
    $SSH "$H" 'pkill -f "nicstat[_]loop" 2>/dev/null; true' 2>/dev/null || true
    $SCP -q "$H:/tmp/nicstat.csv" "$gout/nicstat_$H.csv" 2>/dev/null || true
  done
  for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_srv_s${i}.log" "$gout/srv_s${i}.log" 2>/dev/null || true; done
  # [copy rdma 2026-09-24] soft gate: a copy-based group under MIG_COPY_TRANSPORT=rdma must show the
  # banner token on BOTH CNs, no '[copy-rdma] src: ABORT', the P0_copy_transport marker row on the src
  # and no coordinator abort -- otherwise the arm did not run rdma (or aborted) and its bar is worthless.
  # [fix F5 2026-09-24] the gate is no longer print-only: it also needs a POSITIVE src marker (the rdma
  # summary line), the dst 'session closed ... ok=1' line (and no ok=0), and src/dst counts that agree
  # (files/pieces/bytes for sst, batches/bytes for iter, all > 0). A failure writes $gout/COPY_RDMA_INVALID
  # + appends to $OUT/INVALID, and run_one returns 1 -> the run gets NO DONE (make_runs_json.py /
  # consol.py refuse both). Gate lines: '[G] copy-rdma: OK' | '[G] ★COPY_RDMA_INVALID -- failed: ...'.
  if [ "${MIG_COPY_TRANSPORT:-tcp}" = rdma ] && [ "$migen" = 1 ]; then
    case "$transfer" in
      iter|sst_all|sst_merged)
        local _cr=1 _s _crw="" _srcl="$gout/srv_s${MIG_SRC}.log" _dstl="$gout/srv_s${MIG_DST}.log"
        for _s in $MIG_SRC $MIG_DST; do grep -q 'copy_transport=rdma' "$gout/srv_s${_s}.log" 2>/dev/null || { _cr=0; _crw="$_crw banner(s$_s)"; }; done
        ! grep -q '\[copy-rdma\] src: ABORT' "$_srcl" 2>/dev/null || { _cr=0; _crw="$_crw src-ABORT"; }
        ! grep -q '\[copy-rdma\] dst: ABORT' "$_dstl" 2>/dev/null || { _cr=0; _crw="$_crw dst-ABORT"; }
        # [review fix 2026-09-24] the P0 marker is a PhaseAdd row, so it only exists with tracing on (PHASE=1, the default)
        [ "${PHASE:-1}" != 1 ] || grep -q ',P0_copy_transport,' "$gout/migphase_s${MIG_SRC}.csv" 2>/dev/null || { _cr=0; _crw="$_crw P0_copy_transport"; }
        ! grep -q 'ABORTING migration' "$gout/run.log" 2>/dev/null || { _cr=0; _crw="$_crw coordinator-ABORT"; }
        local _src_re _src_fx _n_ok _n_bad _sf _sp _sb _sn _df _dp _db _dn _dst_fx='[copy-rdma] dst: session closed'
        case "$transfer" in   # _src_re = grep regex; _src_fx = the same line's fixed prefix for awk index() (gawk -v mangles backslashes)
          iter)       _src_re='^\[copy-rdma\] src: iter .*transport=rdma';       _src_fx='[copy-rdma] src: iter ' ;;
          sst_all)    _src_re='^\[sst_all_1w\] shipped .*transport=rdma';        _src_fx='[sst_all_1w] shipped ' ;;
          sst_merged) _src_re='^\[copy-rdma\] src: sst_merged .*transport=rdma'; _src_fx='[copy-rdma] src: sst_merged ' ;;
        esac
        grep -qE "$_src_re" "$_srcl" 2>/dev/null || { _cr=0; _crw="$_crw src-summary"; }
        _n_ok=$(grep -c '\[copy-rdma\] dst: session closed .* ok=1' "$_dstl" 2>/dev/null); _n_ok=${_n_ok:-0}
        _n_bad=$(grep -c '\[copy-rdma\] dst: session closed .* ok=0' "$_dstl" 2>/dev/null); _n_bad=${_n_bad:-0}
        [ "$_n_ok" -ge 1 ] && [ "$_n_bad" = 0 ] || { _cr=0; _crw="$_crw dst-session(ok1=$_n_ok,ok0=$_n_bad)"; }
        # counts: KEY=<number>[MB] tokens summed over the lines that START with PREFIX (and contain NEED when
        # given) on each side; the same %.1f formatting of the same byte totals on both sides, so equal
        # transfers print equal strings. Fixed-string index() on purpose: no regex/backslash through awk -v.
        _copy_kv_sum() {  # FILE PREFIX NEED KEY
          awk -v pre="$2" -v need="$3" -v key="$4" 'index($0, pre) == 1 && (need == "" || index($0, need) > 0) { for (i = 1; i <= NF; i++) if (index($i, key "=") == 1) { v = substr($i, length(key) + 2); sub(/MB$/, "", v); s += v } } END { printf "%.1f", s + 0 }' "$1" 2>/dev/null; }
        _df=$(_copy_kv_sum "$_dstl" "$_dst_fx" "" files)
        _dp=$(_copy_kv_sum "$_dstl" "$_dst_fx" "" pieces)
        _dn=$(_copy_kv_sum "$_dstl" "$_dst_fx" "" batches)
        _db=$(_copy_kv_sum "$_dstl" "$_dst_fx" "" bytes)
        _sb=$(_copy_kv_sum "$_srcl" "$_src_fx" transport=rdma bytes)
        case "$transfer" in
          iter)
            _sn=$(_copy_kv_sum "$_srcl" "$_src_fx" transport=rdma batches)
            [ "$_sn" = "$_dn" ] && [ "$_sb" = "$_db" ] && [ "$_sn" != 0.0 ] \
              || { _cr=0; _crw="$_crw counts(src batches=$_sn bytes=$_sb vs dst batches=$_dn bytes=$_db)"; } ;;
          sst_all|sst_merged)
            if [ "$transfer" = sst_all ]; then   # 'shipped N file slice(s) + M memtable slice' -> files = N + M
              _sf=$(awk -v pre="$_src_fx" 'index($0, pre) == 1 && index($0, "transport=rdma") > 0 { s += $3 + $7 } END { printf "%.1f", s + 0 }' "$_srcl" 2>/dev/null)
            else _sf=$(_copy_kv_sum "$_srcl" "$_src_fx" transport=rdma chunks); fi
            _sp=$(_copy_kv_sum "$_srcl" "$_src_fx" transport=rdma pieces)
            [ "$_sf" = "$_df" ] && [ "$_sp" = "$_dp" ] && [ "$_sb" = "$_db" ] && [ "$_sp" != 0.0 ] \
              || { _cr=0; _crw="$_crw counts(src files=$_sf pieces=$_sp bytes=$_sb vs dst files=$_df pieces=$_dp bytes=$_db)"; }
            # [review fix 2026-09-24] sst_all: 'shipped N' now counts slices actually shipped (0-key slices are skipped on
            # the src and never reach the dst); an SST the src could not open is real data loss -> skipped_open must be 0
            if [ "$transfer" = sst_all ]; then
              local _so; _so=$(_copy_kv_sum "$_srcl" "$_src_fx" transport=rdma skipped_open)
              [ "$_so" = 0.0 ] || { _cr=0; _crw="$_crw skipped_open=$_so(DATA-LOSS)"; }
            fi ;;
        esac
        if [ "$_cr" = 1 ]; then echo "  [$G] copy-rdma: OK (banner on both CNs + src summary + P0_copy_transport + dst session ok=1 + counts agree + no ABORT)"
        else
          echo "  [$G] ★COPY_RDMA_INVALID -- failed:$_crw (the arm did not run rdma, aborted, or src/dst counts disagree) -> $gout/COPY_RDMA_INVALID, no DONE for this run"
          { echo "COPY_RDMA_INVALID group=$G transfer=$transfer failed:$_crw"; date '+%Y-%m-%d %H:%M:%S %Z'; } > "$gout/COPY_RDMA_INVALID"
          echo "COPY_RDMA_INVALID group=$G transfer=$transfer failed:$_crw" >> "$OUT/INVALID"
          _copy_invalid=1
        fi ;;
    esac
  fi
  # [rename 2026-10-10] rename-relink gate (see relink_rename_gate above). Reuses _copy_invalid so the cell
  # status and the DONE withholding follow the copy-rdma gate's path exactly.
  if [ "$transfer" = relink ] && [ "$MIG_RELINK_MODE" = rename ] && [ "$migen" = 1 ]; then
    relink_rename_gate "$gout" "$OUT" "$G" "$transfer" "$MIG_SRC" "$MIG_DST" "${PHASE:-1}" || _copy_invalid=1
  fi
  # [sst_copy 2026-10-12] byte-copy gate (reuses _copy_invalid so DONE is withheld exactly like the other gates)
  if [ "$transfer" = sst_copy ] && [ "$migen" = 1 ]; then
    sst_copy_gate "$gout" "$OUT" "$G" "$transfer" "$MIG_SRC" "$MIG_DST" || _copy_invalid=1
  fi
  # [collect-verify 2026-08-27] core artifacts must land non-empty. Sources are run-scoped
  # and never wiped, so on failure we retry here and, as a last resort, leave COLLECT_PENDING
  # + SOURCES.txt for run/collect_pending.sh — a collection outage delays data, never loses it.
  if [ "$FT_MODE" = 1 ] && [ "$migen" = 1 ]; then   # [ft] stop the Migration Module; keep its files and the restart logs with the group
    local _ftd="$FT_DRIVER_DIR/${RTAG}_${G}"
    echo "  [$G] [ft] audit: every acknowledged write at its owner, one owner per key"
    $SSH "$DRIVER_HOST" "$HENV; cd $EXP; timeout 14400 build/userclient $common --phase=ftaudit --ft_client=1 --mm_addr=$DRIVER_HOST:$FT_MM_PORT --ft_ack_dump=$_ftd/acked --audit_all_keys=$KS > $_ftd/audit.log 2>&1; echo audit-rc=\$? >> $_ftd/audit.log; tail -n 3 $_ftd/audit.log"
    $SSH "$DRIVER_HOST" "touch $_ftd/ftsup_mm.log.stop; pkill -9 -x migcoord 2>/dev/null; true"
    mkdir -p "$gout/ft"; $SSH "$DRIVER_HOST" "cd $_ftd && tar cf - ." | tar xf - -C "$gout/ft" 2>/dev/null || true   # (scp -r host:dir/. copied nothing, smoke 1105_ftss_5)
    for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i); $SCP -q "$H:/tmp/${RTAG}_${G}_ftsup_s${i}.log" "$gout/ft/" 2>/dev/null || true
      mkdir -p "$gout/ft/log_s$i"; $SCP -q "$H:$(ft_local_dir_of "$H")/log_s$i/*LOG*" "$gout/ft/log_s$i/" 2>/dev/null || true; done   # engine LOG per restart (kg_s<i>_LOG, *.old.*)
    $SSH "$CP_HOST" "touch $_ftd/ftsup_om.log.stop; pkill -f '[f]t_supervise.sh om ' 2>/dev/null; true"   # the OM itself stays up (as in every cell); its restart loop ends here
    $SCP -q "$CP_HOST:$_ftd/ftsup_om.log" "$gout/ft/" 2>/dev/null || true
  fi
  { echo "$DRIVER_HOST:/tmp/${RTAG}_$G/*.csv ."
    echo "$DRIVER_HOST:/tmp/${RTAG}_$G/run.log run.log"
    for i in $(seq 0 $((NS-1))); do H=$(shard_idx_for $i)
      echo "$H:/tmp/${RTAG}_${G}_kgstats_s${i}.csv kgstats_s${i}.csv"
      [ "$PERF_SAMPLE" != 0 ] && echo "$H:/tmp/${RTAG}_${G}_pcsamples_s${i}.csv pcsamples_s${i}.csv"
      [ "$GET_PERF_SAMPLE" != 0 ] && echo "$H:/tmp/${RTAG}_${G}_gpsamples_s${i}.csv gpsamples_s${i}.csv"
      [ "$SCAN_PERF_SAMPLE" != 0 ] && echo "$H:/tmp/${RTAG}_${G}_spsamples_s${i}.csv spsamples_s${i}.csv"
      echo "$H:/tmp/${RTAG}_${G}_srv_s${i}.log srv_s${i}.log"
    done; } > "$gout/SOURCES.txt"
  local _cok=0 _ctry _src _dst
  for _ctry in 1 2 3; do
    _cok=1
    [ -s "$gout/run.log" ] || _cok=0
    [ -s "$gout/latency_timeseries.csv" ] || _cok=0
    [ -s "$gout/kgstats_s0.csv" ] || _cok=0
    [ "$_cok" = 1 ] && break
    echo "  [$G] collect incomplete (try $_ctry) — re-fetching via SOURCES.txt"
    wait_local_nss || true
    while read -r _src _dst; do
      if [ "$_dst" = "." ]; then $SCP -q "$_src" "$gout/" 2>/dev/null || true
      else $SCP -q "$_src" "$gout/$_dst" 2>/dev/null || true; fi
    done < "$gout/SOURCES.txt"
    sleep 10
  done
  if [ "$_cok" != 1 ]; then
    echo "  [$G] ★COLLECT_PENDING — core CSVs missing; sources intact on nodes (run collect_pending.sh)"
    : > "$gout/COLLECT_PENDING"
  fi
  # kill shards
  [ "$FT_MODE" = 1 ] && for H in "$S53" "$S54"; do $SSH "$H" "for f in /tmp/${RTAG}_*_ftsup_s*.log; do [ -f \$f ] && touch \$f.stop; done 2>/dev/null; true"; done   # [ft]
  for H in "$S53" "$S54"; do $SSH "$H" "pgrep -f '[s]erverclient --config' | xargs -r kill -9 2>/dev/null; true"; done
  migration_validity_gate "$gout" "$OUT" "$G" "$transfer" "$migen" || return 1
  echo "  [$G] done -> $gout"
  [ "$_copy_invalid" = 1 ] && return 1   # [fix F5] nonzero cell status (the run gets no DONE below)
  return 0
}

# [provenance] dump the full run config into the result folder so a future reader knows exactly
# which options this run used (knobs + per-group + engine commits). Self-documenting every run.
{
  echo "run            = migration_mechanism_${_TAG}_${N}"
  echo "launched       = $(date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "--- run_group knobs ---"
  echo "KS=$KS  VS=$VS  RUN_S=$RUN_S  AT_S=$AT_S"
  echo "NUM_SHARDS=$NS  ($([ "$HALF" = 1 ] && echo '1 shard/node' || echo "$HALF shards/node"))  SHARDS=$SHARDS"
  echo "ALIGN_GROUPS=$ALIGN_GROUPS  L0_BUCKETS=$L0_BUCKETS  PARALLEL_FLUSH=$PARALLEL_FLUSH"
  echo "ROUTER_KS=$([ "$ROUTER_KS" != 0 ] && echo "$ROUTER_KS (s0 owns all keys before migration)" || echo '<=KS, legacy even split>')  MIG_PLAN=${MIG_PLAN:-<single MIG_LO:MIG_HI>}$([ "$MIG_PLAN_PARALLEL" = 1 ] && echo "  MIG_PLAN_PARALLEL=1 (all entries at once inside one stop-and-go window; per-job times in migration_parallel.csv)")"
  echo "INIT_OWN=${INIT_OWN:-<none: even-split start>}$([ -n "$INIT_OWN" ] && echo " (each lo:hi:shard range starts on that shard: LOAD SETOWN add=1/add=0 + router fold; client lines [init-own])")"
  echo "READ_OP=$READ_OP
SCAN_MAX_override=$SCAN_MAX  REGIONS_override=${REGIONS:-<conf>}
PUT_T=$PUT_T  PUT_PIPE=$PUT_PIPE (offered write concurrency=$((PUT_T*PUT_PIPE)))  SCAN_T=$SCAN_T  GET_T=$GET_T  REMOTE=$REMOTE  BUCKET_ALL=$BUCKET_ALL"
  # [put pools 2026-11-01] printed ONLY when armed (default RUN_CONFIG text unchanged)
  [ "$PUT_POOL_PER_SHARD" = 1 ] && echo "PUT_POOL_PER_SHARD=1  (PUT_T split into one pool per shard, worker = tid % NUM_SHARDS; each pool draws the whole write stream at the full PUT rate and sends only its shard's records -> a write stop on one shard parks only that pool; client line '[put-pools]')"
  [ -n "$MIG_BARRIER_WATCHDOG_S" ] && echo "MIG_BARRIER_WATCHDOG_S=$MIG_BARRIER_WATCHDOG_S  (live arm barrier + cutover barrier wait up to this many s for source-side PUT acks; client default 30 / 60 s)"
  echo "WORKLOAD=${WORKLOAD:-<conf>}  YCSB_DIST=${YCSB_DIST:-<default>}  ZIPF_THETA=${ZIPF_THETA:-<default>}  KEY_CLUSTERS=${KEY_CLUSTERS:-1}  HOT_SET=${HOT_SET:-<default>}  HOT_OP=${HOT_OP:-<default>}${SEED:+  SEED=$SEED}"
  echo "MIXGRAPH key model: $([ -n "${KR_NUM:-}" ] && [ "${KR_NUM:-1}" -gt 1 ] 2>/dev/null && echo "Prefix_dist KR_NUM=$KR_NUM PFX=${PFX_A:-14.18}/${PFX_B:--2.917}/${PFX_C:-0.0164}/${PFX_D:--0.08082} KEY_DIST=${KEY_DIST_A:-0.002312}/${KEY_DIST_B:-0.3467} (hot range position: see run.log '[mixgraph] rank1')" || echo "legacy single band KR_A=${KR_A:-<conf>} KR_B=${KR_B:-<conf>} (NOT the paper's prefix model)")"
  echo "CSA_TASKS=$CSA_TASKS  PROCP_MAX_ACCUM=$PROCP_MAX_ACCUM  MAX_BG=$MAX_BG  MAX_SUBC=$([ "$MAX_SUBC" != 0 ] && echo "$MAX_SUBC" || echo '<conf, 8>')  PERF_SAMPLE=$PERF_SAMPLE  GET_PERF_SAMPLE=$GET_PERF_SAMPLE  SCAN_PERF_SAMPLE=$SCAN_PERF_SAMPLE  WALL_STATS=$WALL_STATS  PUT_RTT=$PUT_RTT"
  echo "PCB_STOP_GB=${PCB_STOP_GB:-<RocksDB default 256 GB>} (pending-compaction STOP limit on every shard, soft = hard)"
  echo "LIVE_LIFT_BARRIER=$LIVE_LIFT_BARRIER (1: the coordinator lifts the source's stall triggers before the live arm / cutover barriers)"
  echo "LIVE_DST_LIFT=$LIVE_DST_LIFT (1: the live copy destination lifts its stall triggers while data lands, restores them at the flip)"
  echo "COPY_SRC_RECLAIM=$COPY_SRC_RECLAIM (1: the source deletes the whole SST files of a copied range at SETOWN(0), DeleteFilesInRange)"
  echo "DST_L0_STOP=${DST_L0_STOP:-<off: conf 8/12 everywhere>} $([ -n "$DST_L0_STOP" ] && echo "(dst-bulk: shard s$MIG_DST only runs --l0_slowdown=${DST_L0_SLOW:-$DST_L0_STOP} --l0_stop=$DST_L0_STOP)")"
  echo "SCAN_REDIRECT=$SCAN_REDIRECT (1 = a 0-row SCAN from a shard that no longer owns the range is re-read once at the current owner; relink SCAN double-reads are always counted)"
  [ "${RELINK_CATCHUP:-0}" = 1 ] && echo "RELINK_CATCHUP=1 (relink under the copy baselines' protocol: group reads+writes at the source during the relink, writes buffered, catch-up -> barrier -> final drain -> dst SETOWN -> flip; no arm-time redirect / in-window double read; servers --relink_src_drop_at_setown=1: the source keeps its relinked files until the flip's SETOWN(0))"
  [ "${COPY_DOUBLE_READ:-0}" = 1 ] && echo "COPY_DOUBLE_READ=1 (copy baselines ownership-first: dst SETOWN at the arm, group writes -> dst, GETs double-read dst then source on a miss, SCANs merge both sides, no catch-up / barrier; servers --import_dirty_guard=1 so a copied key-iteration version never overwrites a newer client write; sst_copy window reserved by the coordinator before the arm)"
  echo "MIG_ITER_FILL_CACHE=$MIG_ITER_FILL_CACHE $([ "$MIG_ITER_FILL_CACHE" = 1 ] && echo '(stock iterator: key-iteration export fills the SOURCE block cache)' || echo '(fill_cache=false: attribution control, no source cache inserts)')  MIG_ITER_READAHEAD_MB=$MIG_ITER_READAHEAD_MB $([ "$MIG_ITER_READAHEAD_MB" = 0 ] && echo '(stock 256 KiB auto-readahead)' || echo '(fixed readahead on the export iterator)')  PHASE_WINDOWS=${PHASE_WINDOWS:-<migration-derived: P2=[AT_S,flip]>}$( [ "$CDF_MIG_WINDOWS" != 0 ] && echo "  CDF_MIG_WINDOWS=$CDF_MIG_WINDOWS (client before/during/after-migration latency CDFs, W s each side)")$( [ "$RELINK_WINDOW_WAIT_MS" != 0 ] && echo "  RELINK_WINDOW_WAIT_MS=$RELINK_WINDOW_WAIT_MS (live-relink GET misses wait for the handoff instead of completing empty)")$( [ "$LIVE_ARM_BARRIER" = 1 ] && echo "  LIVE_ARM_BARRIER=1 (the export waits until every PUT routed before the arm is acknowledged)")$( [ "$LIVE_SRC_DROP_DELAY_S" != 0 ] && echo "  LIVE_SRC_DROP_DELAY_S=$LIVE_SRC_DROP_DELAY_S (copies: the source drops the range that long after the flip)")$( [ "$LIVE_COPY_REDIRECT" = 1 ] && echo "  LIVE_COPY_REDIRECT=1 (copies: a stale-route miss at the old owner is re-read once at the current owner)")$( [ "$LAT_BIN_MS" != 0 ] && echo "  LAT_BIN_MS=$LAT_BIN_MS (latency_bins.csv: every GET/PUT/SCAN in per-${LAT_BIN_MS}-ms histograms by issue time, op, shard, key class 1 = [${LAT_BIN_RANGE:-$MIG_LO:$MIG_HI}))")"
  echo "WB_MB=$([ "$WB_MB" != 0 ] && echo "$WB_MB" || echo '<conf, 1024>')  MAX_WBN=$([ "$MAX_WBN" != 0 ] && echo "$MAX_WBN" || echo '<default, 2>')"
  echo "TPR=$TPR  TSR=$TSR  TGR=$TGR  (load=$([ "$TPR" != 0 ] || [ "$TSR" != 0 ] || [ "$TGR" != 0 ] && echo OPEN-LOOP || echo closed-loop))"
  echo "DRIVER_HOST=$DRIVER_HOST  EXTRA_DRIVERS=${EXTRA_DRIVERS:-<none>}  (open-loop rates split evenly across drivers)"
  echo "CN_A=$CN_A  CN_B=$CN_B  CP_HOST=$CP_HOST  CP_ADDR=$CP_ADDR  (role slots; defaults = node53/node54/53:8020; PRO_CP_ADDR=$CP_ADDR exported to serverclient/CSA/procp)"
  echo "SHARD_AFFINITY=${SHARD_AFFINITY:-0}  (1 = read threads pinned one-per-shard)"
  # [trace-replay 2026-10-17] printed only when set (default RUN_CONFIG byte-identical)
  if [ -n "$TRACE_FILE" ]; then
    echo "TRACE_FILE=$TRACE_FILE  TRACE_RATE=$TRACE_RATE  SCAN_SPLIT=$SCAN_SPLIT  (RTRACE v1 replay, single driver, VS=0: per-record value sizes; TRACE_RATE>0 splits over the pools by record share -- run.log '[trace] trace_rate=' line; cursor lines '[trace] t=' every 60 s and at the migration trigger; LOAD writes exactly the trace's LOAD records)"
    # [trace-order 2026-10-20] printed only when on
    [ "$TRACE_ORDER" = 1 ] && echo "TRACE_ORDER=1  TRACE_WORKERS=${TRACE_WORKERS:-<PUT_T+GET_T+SCAN_T>}  (ordered replay: one dispatcher at TRACE_RATE in file order, worker = stream % W, <= --trace_pipeline (64, the client default; run_group does not pass it) ops in flight per worker on FIFO connections; RTRACE v1 is pos-merged with stream = hash(key); v2 GET arg=1 probes are expected misses, excluded from the empty-response check; REQ = per-(stream,pos) request latency -> req_cdf*.csv; run.log '[trace] order=1' and '[trace] ordered replay:' lines; a dead worker => exit 3)"
  elif [ "$SCAN_SPLIT" != 0 ]; then
    echo "SCAN_SPLIT=$SCAN_SPLIT  (a scan covering more than S keys goes out as consecutive synchronous sub-scans, one account_scan per original op; bounds the server's one-message scan response)"
  fi
  echo "CN_CORES=${CN_CORES:-<all>}  (serverclient taskset cpu list; process-CPU accounting via kgstats)"
  [ -n "$SN_CPUS" ] && echo "SN_CPUS=$SN_CPUS  (storage-node services pinned: csa_server by this harness, DataNode by dn_ctl.sh start_capped)"
  echo "SN_HOSTS=$SN_HOSTS  (storage nodes driven by the harness)"
  [ "$STOPGO_LIFT_STALL" = 1 ] && echo "STOPGO_LIFT_STALL=1  (OP_PAUSE lifts the write-stall triggers for writers still in-flight after 200 ms; copy baselines lift at the arm (OP 31) before their quiesce; OP_RESUME restores)"
  for _h in $SN_HOSTS; do _v="SN_CPUS_$_h"; [ -n "${!_v:-}" ] && echo "SN_CPUS_$_h=${!_v}  (csa_server on $_h, overrides SN_CPUS)"; done
  [ "$DN_DISK_RE" != nvme ] && echo "DN_DISK_RE=$DN_DISK_RE  (dnstats_<H>.csv = /proc/diskstats lines matching it on the DataNodes)"
  echo "CG_NAME=${CG_NAME:-<off>}  CG_MEM_MAX=${CG_MEM_MAX:-<unset>}  CG_CPUS=${CG_CPUS:-<unset>}  CG_STRICT=$CG_STRICT  ($([ -n "$CG_NAME" ] && echo "launches wrapped in ops/cg_exec.sh -> /sys/fs/cgroup/$CG_NAME (slice hosts) / systemd-run scope (others); receipts in srv_s*.log, csa.log, procp.log" || echo 'off: launch lines byte-identical to pre-cgroup harness'))"
  echo "GRPS=\"$GRPS\""
  echo "migration: src_shard=$MIG_SRC dst_shard=$MIG_DST key_range=[$MIG_LO,$MIG_HI) buckets=$MIG_BUCKETS"
  echo "MIGRATION_LOG_MODE=$MIGRATION_LOG_MODE MIGRATION_LOG_SYNC=$MIGRATION_LOG_SYNC MIGRATION_LOG_ROOT=${MIGRATION_LOG_ROOT:-<unset>} (main coordinator, stopgo relink only; baseline groups and extra drivers remain off; latency measurement only, no recovery)"
  echo "MIG_MODE=$MIG_MODE  $([ "$MIG_MODE" = stopgo ] && echo "(stop-and-go, STOPGO_SCOPE=$STOPGO_SCOPE: $([ "$STOPGO_SCOPE" = write ] && echo 'PUT pends, GET/SCAN served throughout; ph_stop_window = WRITE downtime' || echo 'src/dst PUT/SCAN/GET all pend for the whole transfer; downtime=ph_stop_window'))" || echo '(live: double-read+catchup, no service stop)')  MIG_BUDGET_S=$MIG_BUDGET_S$([ "$MIG_MODE" = stopgo ] && [ "$STOPGO_SETTLE" = 1 ] && echo "  STOPGO_SETTLE=1 (window = transfer+install+dst compaction drain; quiet x$STOPGO_SETTLE_QUIET, max ${STOPGO_SETTLE_MAX_S}s; ph_stop_settle/stop_settle_ok in breakdown)")"
  # [sst_all pipeline 2026-09-18] printed ONLY when armed (default RUN_CONFIG text unchanged)
  if true; then
    echo "MIG_CACHE_POLICY=$MIG_CACHE_POLICY MAX_OPEN_FILES=${MAX_OPEN_FILES:-<experiment.conf>} (relink cache policy; preload is always off, max_open_files must be finite)"
    # [rename 2026-10-10]
    echo "MIG_RELINK_MODE=$MIG_RELINK_MODE (inplace = external_path + Storage-CP refcount; rename = June baseline: src PauseBackgroundWork wait -> dst hdfsRename into its dir -> register without external_path -> src unregister (bucket-pure L0 renamed, a straddling L0 set copy-extracted into one SST, src keeps its L0); STORAGE_CP off on the G5 shards, CSAs and coordinator alike (procp still runs, told nothing); requires stopgo scope=all + cache policy none|meta; srv banner relink_mode=; migphase src rows P0_wait_compaction (items = running jobs at the pause) / P1_l0_extract (bytes = SST written, items = keys); [export TIMING] ends with wait_compaction= l0_extract= mode=; gate line '[G] relink-rename: OK' | '★RELINK_RENAME_INVALID' -- INVALID writes \$OUT/INVALID + G/RELINK_RENAME_INVALID and withholds DONE; [bulk rename] the dst renames in parallel, migphase dst row P3b_rename = that pass (items = files renamed), RELINK_RENAME_THREADS=${RELINK_RENAME_THREADS:-<engine-default:32>})$([ "$MIG_RELINK_MODE" = rename ] && echo "; SG_WATCHDOG_S=${SG_WATCHDOG_S:-3600} = coordinator watchdog, must exceed the longest in-flight compaction job + export (P0_wait_compaction is unbounded; a trip is lossless since 2026-10-11 but INVALIDATES the cell); coordinator --relink_mode=rename (journal EXPORT records carry relink_mode=rename; a shared path list = ★RELINK_MODE_SKEW -> INVALID); gate also fails on a serverclient restart inside/after the window (restart(sN): launch banner after the first migration line)")"
    # [release defer 2026-10-12] printed ONLY when armed (default RUN_CONFIG text unchanged)
    if [ -n "${MIG_RELINK_DEFER_RELEASE:-}" ]; then
      echo "MIG_RELINK_DEFER_RELEASE=$MIG_RELINK_DEFER_RELEASE (relink src keeps its deletion pin past the export: the obsolete-file purge -- design step (7), release; one Storage-CP RequestDelete per dropped file in-place, one hdfsDelete per renamed-away path under rename -- runs at the coordinator's post-resume SETOWN(0) instead of inside the stop window; watchdog MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS=${MIG_RELINK_DEFER_RELEASE_TIMEOUT_MS:-<server-default:30000>}; srv banner relink_defer_release=1, srv log '[export TIMING] release=' at=setown|timeout, migphase src row P7_release)"
    fi
    echo "MIG_CACHE_MAX_ENTRY_MB=${MIG_CACHE_MAX_ENTRY_MB:-<server-default:8>}  MIG_BLOCK_CACHE_MAX_ENTRIES=${MIG_BLOCK_CACHE_MAX_ENTRIES:-<server-default:4194304>}  MIG_BLOCK_CACHE_MAX_TOTAL_MB=${MIG_BLOCK_CACHE_MAX_TOTAL_MB:-<server-default:4096>}"
    echo "MIG_TABLE_CACHE_MAX_TOTAL_MB=${MIG_TABLE_CACHE_MAX_TOTAL_MB:-<server-default:512>}  MIG_CACHE_MAX_PENDING=${MIG_CACHE_MAX_PENDING:-<server-default:1>}  MIG_CACHE_IO_TIMEOUT_S=${MIG_CACHE_IO_TIMEOUT_S:-<server-default:15>}  MIG_CACHE_TOTAL_TIMEOUT_S=${MIG_CACHE_TOTAL_TIMEOUT_S:-<server-default:300>}"
    echo "MIG_CACHE_TRANSPORT=${MIG_CACHE_TRANSPORT:-<server-default:tcp>} (block-cache handoff transport: tcp = source push, rdma = destination one-sided READ pull, rdma_push = source one-sided WRITE push; table stream is always tcp)"
    echo "MIG_CACHE_RDMA_MODE=${MIG_CACHE_RDMA_MODE:-<server-default:selective>} (rdma pull only: selective = one READ per cataloged block, bulk = destination reads the whole source arena region and filters by the catalog; srv banner rdma_mode=)"
    echo "MIG_CACHE_PUSH_SRC=${MIG_CACHE_PUSH_SRC:-<server-default:arena>} (rdma_push source: arena = WRITE from the pinned arena; stage = memcpy into a 256 MiB registered staging buffer + one WRITE per 64 MiB piece; pin = register the heap ranges holding the blocks per handoff + SGE gather-WRITE)"
    echo "MIG_CACHE_SELECT=${MIG_CACHE_SELECT:-<server-default:off>} (destination pre-selection: off = every source-resident block of the relinked files is pushed (wire v3); file = the destination keeps only files whose fg hits/s per resident byte over the source's last cache turnover beat its own over its last turnover, and fits them into per-shard free/evictable room before any byte moves (wire v5, rdma_push + stage|pin only), and ranks table-cache reader slots (incoming and resident alike, same windows) by fg lookups/s instead of level (table wire v4); block = per-BLOCK selection: each cataloged block carries its hits since it entered the source cache and its age there (engine per-entry counters, no periodic walk; wire v6) and the destination keeps the blocks whose hits/s per byte beat its own density, table stream rated by reader lifetimes; age = recency merge: each block carries seconds since its last reference at the source (wire v7) and the destination takes the blocks that would survive in its own LRU, evicting only entries referenced before them, oldest first; dst lines [warmup:select] (mode=block|age ...) / [warmup:table:select], src line select=file|block|age accepted= skipped_by_dst=)"
    # [recv ring 2026-10-11] printed ONLY when armed (default RUN_CONFIG text unchanged)
    if [ -n "${MIG_CACHE_RECV_RING_MB:-}" ]; then
      echo "MIG_CACHE_RECV_RING_MB=$MIG_CACHE_RECV_RING_MB (rdma_push destination receive RING of $MIG_CACHE_RECV_RING_MB MiB = $((MIG_CACHE_RECV_RING_MB / 64)) x 64 MiB slots instead of a region holding the whole payload: the source WRITEs piece k (whole records) into slot k % slots after the credit of piece k - slots, sends 'piece ready', the destination inserts that piece then credits it (OP 20 flag RecvRing, grant mode 3); the startup recv region = the ring on every CN ('[memtable-block] pool budget:' recv=$MIG_CACHE_RECV_RING_MB), so MIG_BLOCK_CACHE_MAX_TOTAL_MB is only the catalog ceiling; srv banner recv_ring=1 recv_ring_slots=; src line grant_mode=3 ... ring=1 slots= credit_wait_secs= ring_pieces= ring_credits=; dst detail ring=1 slots= credit_wait_secs= (source's) ready_wait_secs= ring_pieces=)"
    fi
    echo "MIG_CACHE_ARENA=${MIG_CACHE_ARENA:-<server-default:1 if rdma else 0>}  MIG_CACHE_ARENA_SLACK_PCT=${MIG_CACHE_ARENA_SLACK_PCT:-<server-default:25>}  MIG_CACHE_ARENA_HUGE=${MIG_CACHE_ARENA_HUGE:-<server-default:1>}  MIG_CACHE_RDMA_MEMORY=${MIG_CACHE_RDMA_MEMORY:-<server-default:arena>} (pinned huge-page block-cache arena = the region the destination RDMA-READs; srv banner: arena=1|0 region_mb= huge= rdma_memory= arena_rkey=; kgstats arena_slot_mb/arena_fallback)"
    echo "MIG_WARMUP_INSERT_THREADS=${MIG_WARMUP_INSERT_THREADS:-<server-default:auto>} MIG_WARMUP_BOTTOM_THREADS=${MIG_WARMUP_BOTTOM_THREADS:-<server-default:auto>} MIG_WARMUP_RESERVE_CORES=${MIG_WARMUP_RESERVE_CORES:-<server-default:2>} MIG_WARMUP_BOTTOM_BUDGET_MS=${MIG_WARMUP_BOTTOM_BUDGET_MS:-<server-default:2000>} MIG_WARMUP_HIGH_BUDGET_MS=${MIG_WARMUP_HIGH_BUDGET_MS:-<server-default:0>} MIG_WARMUP_ZERO_COPY=${MIG_WARMUP_ZERO_COPY:-<server-default:1>} MIG_WARMUP_GATHER_MAX=${MIG_WARMUP_GATHER_MAX:-<server-default:32>} MIG_WARMUP_MAX_THREADS=${MIG_WARMUP_MAX_THREADS:-<server-default:48>} (destination insert: phased HIGH->BOTTOM on several threads, auto = idle cores - reserve capped at max_threads; zero_copy = RDMA bytes land in arena slots the cache owns; gather_max = blocks per rdma_push SGE gather-WRITE into a run of same-class dst slots (wire run = min(gather_max, src/dst max_sge)); srv banner warmup_insert=; dst line insert(threads_high= ... skipped_budget= arena_slots= slot_fallback=); dst detail mode=push_gather runs= run_max= alloc_secs=; src line gather_wrs= runs= post_secs=)"
    echo "MIG_MEMTABLE_TRANSPORT=${MIG_MEMTABLE_TRANSPORT:-<server-default:rdma>} MIG_MEMTABLE_POOL_SLOTS=${MIG_MEMTABLE_POOL_SLOTS:-<server-default:memlock budget, 2 or 1 (1 only when the arena and a recv region are both pinned)>} MIG_MEMTABLE_POOL_MB=${MIG_MEMTABLE_POOL_MB:-<server-default:write_buffer_mb>} MIG_MEMTABLE_VERIFY=${MIG_MEMTABLE_VERIFY:-<server-default:0>} MIG_MEMTABLE_FLUSH_TIMEOUT_S=${MIG_MEMTABLE_FLUSH_TIMEOUT_S:-<server-default:600>} MIG_MEMTABLE_REQUEST_FLUSH=${MIG_MEMTABLE_REQUEST_FLUSH:-<server-default:1>} (relink memtable slice: ALWAYS one block installed at dst as an immutable memtable via OP 23, no SST fallback -- a decline or failure aborts the export; transport rdma = src pool slot RDMA-WRITTEN into the dst pool slot, tcp = same block streamed over the export conn into the dst pool slot or an ad-hoc buffer (works without verbs); the recv region for rdma_push is created only with MIG_WARMUP_ZERO_COPY=0 or MIG_CACHE_RDMA_MODE=bulk or MIG_CACHE_PUSH_SRC=stage|pin (no arena: grant mode 0 only, whatever MIG_WARMUP_ZERO_COPY says; the pool default stays 2 there); srv banner memtable_handoff=rdma|tcp pool=SxMMB|absent verify= request_flush= | memtable_handoff=absent (rdma, no pool); '[memtable-block] pool budget:' / 'pool ABSENT (registration failed):' lines; src line [memtable-block] src: keys= bytes= build= write= (... transport=); dst lines [memtable-block] dst: installed id= keys= bytes= in= (... transport= landing=pool|adhoc) / flushed gsn= l0=# after=; dst decline status=6 (dup_seq) = a block at that seqno was already admitted; migphase relink rows P1_memtable_block P2_memtable_rdma|P2_memtable_tcp (src) P2_memtable_recv P3a_install_memtable P5_memtable_flushed (dst); [export TIMING] memtable_block= memtable_rdma=|memtable_tcp= replace memtable_extract=; [relink] memtable_keys= line carries transport=)"
    echo "MIG_MEMTABLE_BUILD_THREADS=${MIG_MEMTABLE_BUILD_THREADS:-<server-default:1>} (relink DBIter memtable build: 1..64 workers, same snapshot, disjoint numeric subranges, ordered block concatenation; 1 = serial comparison; actual workers capped by range width; OP 23 unchanged)"
    echo "MIG_COPY_TRANSPORT=${MIG_COPY_TRANSPORT:-<server-default:tcp>} MIG_COPY_RDMA_SST_SLOTS=${MIG_COPY_RDMA_SST_SLOTS:-<server-default:8>} MIG_COPY_RDMA_SST_INFLIGHT=${MIG_COPY_RDMA_SST_INFLIGHT:-<server-default:4>} MIG_COPY_RDMA_KV_SLOTS=${MIG_COPY_RDMA_KV_SLOTS:-<server-default:64>} MIG_COPY_RDMA_KV_SLOT_KB=${MIG_COPY_RDMA_KV_SLOT_KB:-<server-default:1024>} MIG_COPY_RDMA_VERIFY=${MIG_COPY_RDMA_VERIFY:-<server-default:0>} MIG_COPY_RDMA_IO_TIMEOUT_S=${MIG_COPY_RDMA_IO_TIMEOUT_S:-<server-default:120>} (copy-based data path for key iteration / SST shipping (pipelined) / merged chunks: tcp = today's socket stream (OP 7/16), rdma = source one-sided RDMA WRITE in 64 MiB pieces / batch_kb batches into a pinned destination ring registered at startup, credits over the export conn (OP 25/26/27), NO tcp fallback: a decline or failure -> '[copy-rdma] src: ABORT' and the export fails; G2/G4 (XFER_SST), sst_all_legacy and relink stay tcp; srv banner copy_transport=tcp|rdma (+ copy_ring= inflight= verify= ring_touch= ring_reg= under rdma), '[copy-rdma] ring budget:' line, src lines '[sst_all_1w] shipped ... transport=rdma pieces= wire_s= stage_s= credit_wait_s=' / '[copy-rdma] src: iter batches= ... transport=rdma', dst lines '[copy-rdma] dst: session open' / 'session closed files= pieces= batches= append_s= put_s= frame_wait_s= ok='; migphase src rows P0_copy_transport (marker, items=1) P2_rdma_write (wire-busy) P2_stage P2_credit_wait (rdma only; P2_ship/P2_write/P3_install_ack keep their names and brackets), dst P0_copy_rdma_open; under rdma dst P2_recv = time blocked on the piece/batch frame and dst P3a_write_once = sum of Appends+Close per file (overlaps the wire); gate line '[G] copy-rdma: OK' | '★COPY_RDMA_INVALID' -- INVALID writes \$OUT/INVALID + G/COPY_RDMA_INVALID and withholds DONE; the MIG_COPY_* env is forwarded only to migrating iter/sst_all/sst_merged groups (others: no ring))"
  fi
  if [ "${SST_PIPELINE_DEPTH:-0}" -gt 0 ] 2>/dev/null; then
    echo "SST_PIPELINE_DEPTH=$SST_PIPELINE_DEPTH (per-file SST export: extract file i+1 while dst installs file i)"
  fi
  if [ "${MIG_COPY_STREAMS:-1}" -gt 1 ] 2>/dev/null; then
    echo "MIG_COPY_STREAMS=$MIG_COPY_STREAMS (sst_copy: parallel source copy streams, one level batch at a time, barrier per level)"
  fi
  if [ "${MIG_COPY_PIPELINE:-0}" = 1 ]; then
    echo "MIG_COPY_PIPELINE=1 MIG_COPY_PIPE_WRITERS=$MIG_COPY_PIPE_WRITERS MIG_COPY_PIPE_BUF_MB=$MIG_COPY_PIPE_BUF_MB MIG_COPY_PIPE_READAHEAD=$MIG_COPY_PIPE_READAHEAD (sst_copy pipelined: src streams every file back-to-back (OP 30) with a reader thread $MIG_COPY_PIPE_READAHEAD x 64 MiB ahead, no per-file ack wait; dst receives while $MIG_COPY_PIPE_WRITERS writer(s) write once and one registrar registers in arrival order; srv lines '[sst_pipe] dst: session open/closed', src '[sst_copy] shipped ... pipeline=1'; migphase dst P2_buf_wait, src P3_install_ack = one tail row)"
    # [sst_copy pipe readers 2026-10-16] nothing is printed at 1 (default), so RUN_CONFIG stays byte-identical
    if [ "$MIG_COPY_PIPE_READERS" != 1 ]; then
      echo "MIG_COPY_PIPE_READERS=$MIG_COPY_PIPE_READERS (sst_copy pipelined src: N reader threads claim the files strictly in ship order and read the next few from HDFS concurrently -- same single stream, same wire bytes, memory <= N x READAHEAD x 64 MiB; srv '[sst_copy] shipped ... pipeline=1 readahead_segs=... readers=N', banner token pipe_readers=)"
    fi
  fi
  if [ "${MIG_COPY_L0:-0}" = 1 ]; then
    echo "MIG_COPY_L0=1 (sst_copy L0 dump: every shipped file + the memtable slice registered at the destination's L0, one GSN per file in ship order; nothing at its original level)"
  fi
  if [ "${MIG_COPY_WHOLE:-0}" = 1 ]; then
    echo "MIG_COPY_WHOLE=1 (sst_copy whole: every file overlapping the range is copied whole, straddling L0/L1+ included -- no L0 copy-extract, no slices; all units + the memtable slice on MIG_COPY_STREAMS parallel streams from one queue (OP 33, the dst only writes), then ONE batch register at the dst (OP 34); keys outside the range are dropped by the destination's OwnershipFilter; src lines '[sst_copy] WHOLE ...' and '... whole=1 register=batch', dst '[sst_defer] dst: registered N deferred file(s)', migphase src P4_register_all)"
  fi
  # [jvm-knob per node 2026-10-16] printed ONLY when a per-node override is set (RUN_CONFIG byte-identical otherwise)
  for _jh in "$S53" "$S54"; do
    _jn="SRV_LIBHDFS_OPTS_${_jh##*.}"
    [ -n "${!_jn:-}" ] && echo "$_jn=${!_jn} (serverclient libhdfs JVM flags on $_jh only; replaces SRV_LIBHDFS_OPTS=${SRV_LIBHDFS_OPTS:-<unset>} there)"
  done
  # [catch-up pipeline 2026-09-19] printed ONLY when armed
  if [ "${CATCHUP_PIPE:-0}" -gt 1 ] 2>/dev/null || [ "${CATCHUP_MAX_S:-0}" -gt 0 ] 2>/dev/null; then
    echo "CATCHUP_PIPE=${CATCHUP_PIPE:-1}  CATCHUP_MAX_S=${CATCHUP_MAX_S:-0}  (live catch-up: W PUTs in flight per replay round; cap -> cutover moves the rest under FORBIDDEN; breakdown keys catchup_*)"
  fi
  echo "SWAP_NODES=$SWAP_NODES  (s0,s1@$HA  s2,s3@$HB ; $([ "$SWAP_NODES" = 1 ] && echo 'reshard 54->53, hot on small-RAM node54' || echo 'reshard 53->54, default'))"
  echo "PER_NODE_CACHE=$PER_NODE_CACHE  $([ "$PER_NODE_CACHE" = 1 ] && echo "(node53=${CACHE_HIGH}MB/shard  node54=${CACHE_LOW}MB/shard -> scan miss@54 -> hit@53 after migration)" || echo "(uniform cache_mb from experiment.conf)")"
  echo "--- CN environment (0824: the e1 matrix lost 12 of 16 cells because none of this was recorded ---"
  echo "                    the server had silently moved to node54 and nothing in the output said so) ---"
  for _ph in "$HA" "$HB"; do
    echo "host $_ph:"
    $SSH "$_ph" 'IF=$(ip -o -4 addr show | awk "\$4 ~ /^'"$OMG_SUBNET_RE"'[.]/ {print \$2; exit}");
      echo "  hostname=$(hostname)  iface=$IF  link=$(cat /sys/class/net/$IF/speed 2>/dev/null)Mb/s  nic_numa=$(cat /sys/class/net/$IF/device/numa_node 2>/dev/null)";
      echo "  cpus=$(nproc)  sockets=$(lscpu | awk "/^Socket\\(s\\)/{print \$2}")  threads_per_core=$(lscpu | awk "/^Thread\\(s\\) per core/{print \$4}")";
      echo "  mem_total_gb=$(awk "/MemTotal/{printf \"%.0f\", \$2/1048576}" /proc/meminfo)";
      echo "  bpf_progs=$(bpftool prog show 2>/dev/null | grep -c ^[0-9] || echo n/a)  agents=$(pgrep -a -f "falcon|ECAgent" 2>/dev/null | awk "{print \$2}" | paste -sd, -)"' 2>/dev/null || echo "  (unreachable)"
  done
  echo "--- engine commits ---"
  echo "engine         = $(git -C "$OMG_ENGINE_SRC" rev-parse --short HEAD 2>/dev/null)"
  echo "migration_exp  = $(git -C $EXP rev-parse --short HEAD 2>/dev/null)"
  echo "--- per-group (l0_bucket_count/parallel_split_flush ON when aligned=1 OR BUCKET_ALL=1&keyrange) ---"
  for G in $GRPS; do
    read -r gm gt ga gmig gspec <<<"$(gcfg "$G")"
    gbk=0; { [ "$ga" = 1 ] || { [ "$BUCKET_ALL" = 1 ] && [ "$gm" = keyrange ]; }; } && gbk=$L0_BUCKETS
    gpf=0; [ "$gbk" != 0 ] && gpf=$PARALLEL_FLUSH
    gjournal=off; [ "$gmig" = 1 ] && [ "$gt" = relink ] && gjournal=$MIGRATION_LOG_MODE
    echo "$G: mode=$gm transfer=$gt aligned=$ga migrate=$gmig l0_bucket_count=$gbk parallel_split_flush=$gpf migration_log=$gjournal"
  done
  echo "--- engine budget (experiment.conf, all groups) ---"
  grep -E "^(max_bg_jobs|max_subcompactions|write_buffer_mb|cache_mb)" "$EXP/experiment.conf" 2>/dev/null
} > "$OUT/RUN_CONFIG.txt"
echo "wrote $OUT/RUN_CONFIG.txt"

_RUN_FAILED=""
for G in $GRPS; do run_one "$G" || _RUN_FAILED="$_RUN_FAILED $G"; done
# A coordinator abort or copy-rdma INVALID group withholds DONE for the whole run dir: the mapper / figure
# loaders key on DONE, so an invalid arm can never become a plottable cell. (FATAL-skipped groups keep
# today's behaviour: DONE is still written.) Server-side chain waiters that poll DONE must also watch
# $OUT/INVALID, or they wait forever on an invalid run.
if [ -e "$OUT/INVALID" ]; then
  echo "ALL GROUPS FINISHED but INVALID (no DONE written; failed groups:${_RUN_FAILED:-<none>}) -> $OUT"
  sed 's/^/  /' "$OUT/INVALID"
  exit 1
fi
[ -n "$_RUN_FAILED" ] && echo "note: groups that returned nonzero (skipped/FATAL):$_RUN_FAILED"
echo "ALL GROUPS DONE -> $OUT" | tee "$OUT/DONE"
echo "next: plot (exp_scripts) over $OUT/G*/  (CDF, latency_timeseries, migration_breakdown, dispersion[P1/P3], per_shard_throughput)"
