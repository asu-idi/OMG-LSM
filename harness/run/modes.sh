#!/usr/bin/env bash
# ============================================================================================================================
# run/modes.sh — ONE table of every workload MODE, mechanism ARM, paper GEOMETRY and cluster SITE of the evaluation
# (Figure 12 and the cache figures), as plain env strings for run/run_group.sh.
#
#   Sourcing this file changes NOTHING: it only defines shell functions that PRINT knob strings (no exports, no side effects).
#   Every knob is a run_group.sh env knob with an "unset = byte-identical" default, so a chain that does not use this file is
#   unaffected, and a chain that does gets exactly the strings the paper cells ran with.  There is no runtime cost: the branching is in the shell
#   (which flags go on the serverclient / userclient command lines); the C++ hot paths are the same code with the flag unset.
#
#   A cell is composed as:   env $(mode <m>) $(geom <g>) $(rates ...) $(arm <a> [cache_mb]) RUN_S=.. AT_S=.. WL=.. GRPS=$(arm_grp <a>) bash run/run_group.sh
#   `env` keeps the LAST assignment of a repeated knob, so later words override earlier ones (chains rely on this, e.g. the
#   16 GiB cache's MIG_BLOCK_CACHE_MAX_TOTAL_MB after the arm's 8192).  See docs/EXPERIMENTS.md for the map figure -> entry.
# ============================================================================================================================

# ---- mechanism ARMS ----
# arm <nomig|omg|block|none|lock|iter|sst> [cache_mb] [sst_dst_host_octet]
#   nomig  no migration (control)                             group G0
#   omg    OMG = in-place reference relink + file-hotness cache transfer (Our Proposal)   G5
#   block  OMG with block-granularity cache transfer (cache-figure arm)                   G5
#   none   OMG without cache transfer (cache-figure arm)                                  G5
#   lock   lock-OMG = rename relink (source PauseBackgroundWork wait)                     G5
#   iter   key iteration (stock iterator export + re-insert)                              G1
#   sst    SST shipping = pipelined copy-and-register (16 writers, 4 readers, destination JVM -Xmx16g)   G8
#   cache_mb (optional): appended as MIG_BLOCK_CACHE_MAX_TOTAL_MB=<cache_mb> (the chains' CAT for 16 GiB caches)
#   sst_dst_host_octet (optional, default 53): last octet of the destination CN whose libhdfs JVM gets -Xmx16g (SRV_LIBHDFS_OPTS_<octet>);
#                      "none" = no JVM flag (IBM072 x8L: its geom already sets SRV_LIBHDFS_OPTS_54=-Xmx8g)
MODES_XPORT="MIG_CACHE_TRANSPORT=rdma_push MIG_CACHE_PUSH_SRC=stage MIG_WARMUP_ZERO_COPY=0 MIG_CACHE_RECV_RING_MB=256 MIG_BLOCK_CACHE_MAX_TOTAL_MB=8192"
arm(){
  local a=$1 cache=${2:-} dst=${3:-53} s
  case "$a" in
    nomig) s="MIG_CACHE_POLICY=meta" ;;
    omg)   s="MIG_CACHE_POLICY=full $MODES_XPORT MIG_CACHE_SELECT=file MIG_RELINK_DEFER_RELEASE=1" ;;
    block) s="MIG_CACHE_POLICY=full $MODES_XPORT MIG_CACHE_SELECT=block MIG_RELINK_DEFER_RELEASE=1" ;;
    none)  s="MIG_CACHE_POLICY=meta $MODES_XPORT MIG_RELINK_DEFER_RELEASE=1" ;;
    lock)  s="MIG_CACHE_POLICY=meta MIG_RELINK_MODE=rename MIG_RELINK_DEFER_RELEASE=1" ;;
    iter)  s="MIG_CACHE_POLICY=meta" ;;
    sst)   s="MIG_CACHE_POLICY=meta MIG_COPY_PIPELINE=1 MIG_COPY_PIPE_WRITERS=16 MIG_COPY_PIPE_READERS=4"
           [ "$dst" != none ] && s="$s SRV_LIBHDFS_OPTS_$dst=-Xmx16g" ;;
    *) echo "arm: unknown '$a' (nomig omg block none lock iter sst)" >&2; return 1 ;;
  esac
  [ -n "$cache" ] && s="$s MIG_BLOCK_CACHE_MAX_TOTAL_MB=$cache"
  echo "$s"
}
arm_grp(){ case "$1" in nomig) echo G0;; omg|block|none|lock) echo G5;; iter) echo G1;; sst) echo G8;; *) echo "arm_grp: unknown '$1'" >&2; return 1;; esac; }

# ---- common engine / harness knobs shared by every paper cell (BucketLSM 64 buckets, remote compaction, stop-and-go, samplers) ----
# Differences between workloads are deliberate and kept in the mode strings below (e.g. nutanix MAX_BG=40, PUT_RTT=1, 100/10 samplers).
MODES_ENGINE_COMMON="NUM_SHARDS=2 ALIGN_GROUPS=64 L0_BUCKETS=64 PARALLEL_FLUSH=16 BUCKET_ALL=1 PER_NODE_CACHE=1 WB_MB=2048 REMOTE=1 \
PROCP_MAX_ACCUM=1024 DST_L0_STOP=1000 DST_L0_SLOW=1000 MIG_ITER_READAHEAD_MB=8 MIG_MEMTABLE_REQUEST_FLUSH=0 MIG_MEMTABLE_POOL_SLOTS=1 \
MIG_MODE=stopgo STOPGO_SCOPE=all SG_WATCHDOG_S=7200 FLUSH_BEFORE_DRAIN=1 DRAIN_GATE=1 WALL_STATS=1 CDF_MIG_WINDOWS=100"

# ---- workload MODES (engine + client knobs; geometry, rates, caches and the time axis come from geom / rates / the chain) ----
# mode <name>
#   ycsb_rw        Figure 12 (a)-(c) rwrandom 90:10 / 50:50 / 10:90 — uniform GET+PUT pools, db_bench-style, fixed SEED.
#   ycsb_hot       Figure 12 (d)-(e) YCSB-C / YCSB-E — hotspot request distribution (HOT_SET 0.375, HOT_OP 0.95).
#   mixgraph       Figure 12 (f) MixGraph (ZippyDB prefix_dist model, KR_NUM 30) — 5000/850/180 GET/PUT/SCAN ops/s open loop.
#   nutanix        Figure 12 (h) Nutanix — ycsb zipfian 0.9, 1 hot cluster, 57:41:2 PUT:GET:SCAN open loop, 4 KiB values, PUT_RTT=1.
#   trace_pool     Figure 12 (g) IBM072 x8L — RTRACE pool replay (PUT/GET/SCAN cursors, each paced by record share; no ordering).
#   trace_ordered  IBM036 x2 (cluster B) / IBM043 x4 (cluster A) — RTRACE ORDERED replay (one dispatcher, 64 stream-affine workers),
#                  required when objects are created inside the trace. Needs TRACE_FILE + TRACE_RATE + geom.
#   kvcache        Figure 12 (j) KVCache Indexing — use the preset run/kvcache.sh (it execs run_group.sh); KVCACHE_ENV = the converter's
#                  run_group_env_<cfg>.sh (KS, L0_BUCKETS, ALIGN_*, MIG_LO/HI), TRACE_FILE, TRACE_RATE, CN_CORES pin. `mode kvcache` prints
#                  only the knobs the paper cells added on top of the preset.
#   live           Live migration variant (no stop-and-go): MIG_MODE=live + the catch-up values.
#   OLAP (CAB, Figure 12 (i)) runs MyRocks with the migration agent in library mode (myrocks/ and workloads/cab/), not run_group.sh.
mode(){
  case "$1" in
    ycsb_rw) echo "WORKLOAD=ycsb YCSB_DIST=uniform READ_OP=get VS=1024 SEED=12345 SWAP_NODES=1 MIG_SRC=0 MIG_DST=1 \
GET_T=1024 PUT_T=1024 PUT_PIPE=1 SCAN_T=0 TSR=0 MAX_BG=64 MIG_ITER_FILL_CACHE=1 GET_PERF_SAMPLE=10 SCAN_PERF_SAMPLE=2 $MODES_ENGINE_COMMON" ;;
    ycsb_hot) echo "WORKLOAD=ycsb YCSB_DIST=hotspot HOT_SET=0.375 HOT_OP=0.95 VS=1024 SWAP_NODES=1 MIG_SRC=0 MIG_DST=1 \
MAX_BG=64 MIG_ITER_FILL_CACHE=1 GET_PERF_SAMPLE=10 SCAN_PERF_SAMPLE=2 $MODES_ENGINE_COMMON" ;;
    mixgraph) echo "WORKLOAD=mixgraph KR_NUM=30 READ_OP=scan SCAN_MAX=16 VS=1024 TGR=5000 GET_T=64 TPR=850 PUT_T=16 PUT_PIPE=1 TSR=180 SCAN_T=16 SWAP_NODES=0 MIG_SRC=1 MIG_DST=0 \
MAX_BG=64 MIG_ITER_FILL_CACHE=1 GET_PERF_SAMPLE=10 SCAN_PERF_SAMPLE=2 $MODES_ENGINE_COMMON" ;;
    nutanix) echo "WORKLOAD=ycsb YCSB_DIST=zipfian ZIPF_THETA=0.9 KEY_CLUSTERS=1 READ_OP=scan SCAN_MAX=16 VS=4096 ROUTER_KS=0 SWAP_NODES=1 MIG_SRC=0 MIG_DST=1 \
GET_T=1024 PUT_T=1024 SCAN_T=128 PUT_PIPE=1 MAX_BG=40 MAX_WBN=2 SRV_LIBHDFS_OPTS=-Xmx4g GET_PERF_SAMPLE=100 SCAN_PERF_SAMPLE=10 PERF_SAMPLE=1024 PUT_RTT=1 $MODES_ENGINE_COMMON" ;;
    trace_pool) echo "WORKLOAD=trace VS=0 SCAN_SPLIT=64 READ_OP=scan GET_T=64 PUT_T=16 PUT_PIPE=1 SCAN_T=128 MAX_BG=64 GET_PERF_SAMPLE=10 SCAN_PERF_SAMPLE=2 \
MIG_SRC=1 MIG_DST=0 $MODES_ENGINE_COMMON" ;;
    trace_ordered) echo "WORKLOAD=trace TRACE_ORDER=1 TRACE_WORKERS=64 VS=0 PUT_RTT=0 SCAN_SPLIT=64 SWAP_NODES=0 MIG_SRC=1 MIG_DST=0 \
MAX_BG=64 MIG_ITER_FILL_CACHE=1 GET_PERF_SAMPLE=10 SCAN_PERF_SAMPLE=2 $MODES_ENGINE_COMMON" ;;
    kvcache) echo "CSA_TASKS=16 PROCP_MAX_ACCUM=1024 CACHE_HIGH=8192 CACHE_LOW=8192" ;;
    live) echo "MIG_MODE=live CATCHUP_PIPE=64 CATCHUP_MAX_S=900" ;;
    *) echo "mode: unknown '$1' (ycsb_rw ycsb_hot mixgraph nutanix trace_pool trace_ordered kvcache live)" >&2; return 1 ;;
  esac
}

# ---- open-loop RATES ----
# rates rw <read%> <total ops/s>      rwrandom: TGR/TPR split of one total rate
# rates ycsbc <R>                     100 % GET: READ_OP=get GET_T=1024, PUT/SCAN pools off
# rates ycsbe <R>                     5:0:95 PUT:GET:SCAN: READ_OP=scan SCAN_MAX=100 SCAN_T=256 TSR=0.95R, PUT_T=16 PUT_PIPE=1 TPR=0.05R
# rates nutanix <R>                   57:41:2 PUT:GET:SCAN
# rates trace <R>                     TRACE_RATE=R (pool: split by record share; ordered: the dispatcher's rate)
rates(){
  case "$1" in
    rw)      echo "TGR=$(( $3 * $2 / 100 )) TPR=$(( $3 - $3 * $2 / 100 ))" ;;
    ycsbc)   echo "READ_OP=get GET_T=1024 PUT_T=0 SCAN_T=0 TPR=0 TSR=0 TGR=$2" ;;
    ycsbe)   echo "READ_OP=scan SCAN_MAX=100 GET_T=0 TGR=0 SCAN_T=256 TSR=$(( $2 * 95 / 100 )) PUT_T=16 PUT_PIPE=1 TPR=$(( $2 * 5 / 100 ))" ;;
    nutanix) echo "TPR=$(( $2 * 57 / 100 )) TGR=$(( $2 * 41 / 100 )) TSR=$(( $2 * 2 / 100 ))" ;;
    trace)   echo "TRACE_RATE=$2" ;;
    *) echo "rates: unknown '$1' (rw ycsbc ycsbe nutanix trace)" >&2; return 1 ;;
  esac
}

# ---- paper GEOMETRIES (key space, moved range, L0-bucket boundaries, caches, thread pools) — what each Figure 12 panel ran ----
# geom <name>
#   rw_a             (a)-(c)  KS 120M x 1 KiB owned by s0@54, s1@53 empty; move [60M,120M) = 60 GB; cache 10 % of the DB (11,718 MiB)
#   ycsb_b15         (d)-(e)  KS 80M, ROUTER_KS 160M, move [15M,80M) = 65 GB, cache 15 GiB (Chameleon cluster B)
#   mixgraph_1018    (f)      KS 384M, move [312M,378M) = 66 GB, cache 8 GiB (lab cluster)
#   ibm072_x8L       (g)      8 staggered copies (6 active on s1@53, 2 idle on s0@54), KS 8,388,608, move copies 4-5 [6891116,8239522), cache 16 GiB,
#                             SWAP_NODES=1, destination JVM SRV_LIBHDFS_OPTS_54=-Xmx8g (workloads/ibm_cos: 8 copies of the trace)
#   nutanix_1015     (h)      KS 24M x 4 KiB, move [75085,11575085) = 47 GB, cache 8 GiB, CSA 4 / PROCP_MAX_ACCUM 5
#   ibm036_x2        (B)      2 copies on s1, KS 16,777,216, move copy 1 [11118270,13847932), cache 16 GiB (Chameleon cluster B)
#   ibm043_x4        (A)      4 copies on s1, KS 4,194,304, move copies 2-3 [3035716,3974280) ~63 GB, cache 16 GiB (Chameleon cluster A)
#   kvcache          (j)      from the converter's run_group_env_<cfg>.sh (KS 2^38, L0_BUCKETS 112, ALIGN_GROUPS 8, tenant-aligned move) — not here
geom(){
  case "$1" in
    rw_a)          echo "KS=120000000 ROUTER_KS=240000000 MIG_LO=60000000 MIG_HI=120000000 CACHE_HIGH=11718 CACHE_LOW=11718" ;;
    ycsb_b15)      echo "KS=80000000 ROUTER_KS=160000000 MIG_LO=15000000 MIG_HI=80000000 CACHE_HIGH=15360 CACHE_LOW=15360" ;;
    mixgraph_1018) echo "KS=384000000 MIG_LO=312000000 MIG_HI=378000000 CACHE_HIGH=8192 CACHE_LOW=8192" ;;
    ibm072_x8L)    echo "KS=8388608 MIG_LO=6891116 MIG_HI=8239522 ALIGN_BOUNDARIES=674203,1348406,4194304,4868507,5542710,6216913,6891116,7565319,8239522 \
CACHE_HIGH=16384 CACHE_LOW=16384 SWAP_NODES=1 SRV_LIBHDFS_OPTS_54=-Xmx8g" ;;
    nutanix_1015)  echo "KS=24000000 MIG_LO=75085 MIG_HI=11575085 ALIGN_BOUNDARIES=75085,11575085,12000000 CACHE_HIGH=8192 CACHE_LOW=8192 CSA_TASKS=4 PROCP_MAX_ACCUM=5" ;;
    ibm036_x2)     echo "KS=16777216 MIG_LO=11118270 MIG_HI=13847932 ALIGN_BOUNDARIES=8388608,11118270,13847932 CACHE_HIGH=16384 CACHE_LOW=16384" ;;
    ibm043_x4)     echo "KS=4194304 MIG_LO=3035716 MIG_HI=3974280 ALIGN_BOUNDARIES=2097152,2566434,3035716,3504998,3974280 CACHE_HIGH=16384 CACHE_LOW=16384" ;;
    *) echo "geom: unknown '$1'" >&2; return 1 ;;
  esac
}

# ---- scale-in (Section "Scale-In Migration"): start from the scale-out AFTER-state and move the range back ----
# scalein <lo> <hi> <start_shard>   -> INIT_OWN=lo:hi:shard (LOAD SETOWN + router fold) with MIG_SRC/MIG_DST SWAPPED by the caller
#   e.g. mixgraph: $(mode mixgraph) $(geom mixgraph_1018) $(scalein 312000000 378000000 0) MIG_SRC=0 MIG_DST=1
scalein(){ echo "INIT_OWN=$1:$2:$3"; }

# ---- SITES: what differs per cluster (storage-node disk name for the samplers, CSA slots, CN pin) ----
# site <lab|chameleon_a|chameleon_b>
#   lab          storage-node NVMe (Samsung 980 PRO), DN page cache 2.5 GiB + 16 vCPU (dn_ctl start_capped 1), CSA_TASKS 16 (mixgraph/IBM) or 4 (nutanix, in geom)
#   chameleon_a  storage-node PM1733 NVMe: DN page cache 10 GiB, 32 cores per SN, CSA_TASKS 48, SN_CPUS_<octet> per host
#   chameleon_b  SATA SNs (DN_DISK_RE=sda), 10G driver, CSA_TASKS 16, CN pin 32 vCPU (CN_CORES = a 32-CPU list)
site(){
  case "$1" in
    lab)         echo "DN_DISK_RE=nvme CSA_TASKS=16" ;;
    chameleon_a) echo "DN_DISK_RE=nvme CSA_TASKS=48" ;;
    chameleon_b) echo "DN_DISK_RE=sda CSA_TASKS=16" ;;
    *) echo "site: unknown '$1' (lab chameleon_a chameleon_b)" >&2; return 1 ;;
  esac
}

# ---- self-check: `bash run/modes.sh` prints every entry and verifies each knob is one run_group.sh knows ----
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  RG="$(cd "$(dirname "$0")" && pwd)/run_group.sh"; bad=0
  for a in nomig omg block none lock iter sst; do echo "arm $a ($(arm_grp $a)): $(arm $a)"; done
  for m in ycsb_rw ycsb_hot mixgraph nutanix trace_pool trace_ordered kvcache live; do echo "mode $m: $(mode $m)"; done
  for g in rw_a ycsb_b15 mixgraph_1018 ibm072_x8L nutanix_1015 ibm036_x2 ibm043_x4; do echo "geom $g: $(geom $g)"; done
  echo "rates: $(rates rw 50 40000) | $(rates ycsbc 20000) | $(rates ycsbe 20000) | $(rates nutanix 260000) | $(rates trace 2100)"
  for s in lab chameleon_a chameleon_b; do echo "site $s: $(site $s)"; done
  for k in $( { for a in nomig omg block none lock iter sst; do arm $a 16384 54; done; for m in ycsb_rw ycsb_hot mixgraph nutanix trace_pool trace_ordered kvcache live; do mode $m; done
               for g in rw_a ycsb_b15 mixgraph_1018 ibm072_x8L nutanix_1015 ibm036_x2 ibm043_x4; do geom $g; done; rates rw 50 1; rates ycsbc 1; rates ycsbe 100; rates nutanix 100; rates trace 1
               scalein 1 2 0; site lab; site chameleon_b; } | tr ' ' '\n' | sed -E 's/=.*//' | sort -u ); do
    case "$k" in SRV_LIBHDFS_OPTS_*) kk=SRV_LIBHDFS_OPTS_;; *) kk=$k;; esac
    grep -qE "(^|[^A-Z_])${kk}[A-Z_0-9]*(=|\\})|\\\$\\{?${kk}" "$RG" || { echo "★ knob $k is not referenced by run_group.sh"; bad=1; }
  done
  [ $bad = 0 ] && echo "modes.sh self-check OK: every knob is a run_group.sh knob" || exit 1
fi
