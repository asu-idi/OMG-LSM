#!/usr/bin/env bash
# ============================================================================
# PRESET: YCSB-E-style read-dominated workload with scan-hot resharding
# ============================================================================
# Restores the exact configuration behind migration_mechanism_0810_4 / _5 / _6,
# where relink first beat no-migration on reads AND writes simultaneously.
#
#   ssh <node A> 'cd <harness checkout> && \
#           setsid nohup bash run/ycsb_e.sh </dev/null >run_ycsbE.log 2>&1 &'
#
# Every knob below is an override-able default, so a variant is one env var:
#   GRPS="G0 G5" bash run/ycsb_e.sh          # just the controlled pair (~20 min)
#   RUN_S=600 bash run/ycsb_e.sh             # longer observation window
#   TPR=0 TSR=0 bash run/ycsb_e.sh           # closed-loop (real service latency)
#
# ---------------------------------------------------------------------------
# WHY EACH VALUE (these were all found the hard way -- do not change casually)
# ---------------------------------------------------------------------------
# VS=524288 (512KB), KS=200000  -> ~100GB dataset.
#   The ONLY value size at which this cluster produces real write stalls. At
#   VS=128B no client configuration reaches backpressure: offered concurrency
#   32 -> 1024 -> 16384 gave 255k -> 545k -> 657k put/s with stall_total = 0.00s
#   throughout, because l0_bucket_count=8 splits L0 across 8 buckets and so
#   dilutes the l0_slowdown/l0_stop triggers ~8x. At 512KB, L0 slowdown fires
#   (446 events) and node54 stalls ~137s of a 200s window.
#
# PUT_T=128, PUT_PIPE=8  -> 1024 PUT requests in flight.
#   Concurrency comes from the pipeline, NOT from threads. One request in flight
#   per thread pins throughput at threads/latency and pays a block+wake per op;
#   that left both shards so far below saturation that per-op latency FELL as
#   load rose (node54: 191k->205k put/s took mean latency 150.0->139.8us), which
#   makes resharding lose by construction. Raising the thread count instead is
#   worse: PUT_T=512 x PIPE=8 measured 235k put/s, below the 32-thread baseline.
#
# SCAN_T=256  -> 256 SCAN requests in flight.
#   This is the single most important measurement fix in the whole study. With
#   SCAN_T=32 against PUT's 1024, any capacity relink freed went to PUT by a
#   32:1 structural advantage, and the SCAN result swung meaninglessly across
#   runs (+50% / -2% / -27% / -9%). At 256 the read gain became visible and
#   reproducible immediately (+123% .. +158% over three runs).
#
# SCAN_MAX=4  -> 1..4 keys per scan (~1.3MB response at 512KB records).
#   YCSB-E specifies maxscanlength=100, which would be a 51MB response here.
#   Note this does NOT cost scan throughput: scan cost is per-operation (~4 HDFS
#   reads to seek through the levels) and essentially independent of bytes
#   returned -- measured 4.2 reads/scan at 16KB/scan vs 3.8 at 1280KB/scan.
#
# REGIONS  -> put-hot r0,r1 in [0,50k); SCAN-HOT r2,r3 in [50k,100k); cold r4-7.
#   Format center:demand(SCAN):supply(PUT):spread, normalized to key_space.
#   The migrated range must contain ONLY scan-hot groups. Moving a put-hot group
#   hands its writes to the destination's now-deeper tree and raises total write
#   amplification (measured 2.55 -> 3.02); moving a scan-hot group hands its
#   reads to the 128GB block cache, which is where the entire gain comes from.
#   sigma=0.015*KS=3000 keys and groups are 25000 apart, so 3-sigma stays inside
#   its own group and regions never straddle the migration boundary.
#
# MIG [50000,100000)  -> exactly key groups 2,3 = the two scan-hot regions.
#   Moves 65% of read demand but only 28% of write load to the big-cache node.
#
# AT_S=150, RUN_S=360
#   LOAD writes 100GB in ~110s and leaves ~50GB of compaction debt per node, so
#   anything before RUN t~120 is contaminated. AT_S=150 puts the migration after
#   that; analysis uses the window [160,360)s.
#
# TPR=500 TSR=9500  -> offered load at the YCSB-E 95:5 ratio.
#   Both targets exceed what any mechanism sustains, so pacing never engages and
#   throughput matches the TPR=0/TSR=0 closed-loop runs. It documents the offered
#   ratio; the ACHIEVED ratio is ~85:15 because the two pools saturate
#   independently. ★ Under overload, open-loop latency is measured from the
#   SCHEDULED send time and degenerates into accumulated schedule backlog (it
#   grows linearly with run time, reaching 180s). For real service latency, rerun
#   with TPR=0 TSR=0.
#
# ---------------------------------------------------------------------------
# HOW TO READ THE RESULTS
# ---------------------------------------------------------------------------
# * Use the COMMON WINDOW [160,360)s, never each group's own elapsed time.
#   run_group keeps a group alive until its migration finishes, so elapsed was
#   376s (no-mig) / 537s (iter) / 957s (sst) / 361s (relink). Dividing each
#   group's ops by its own elapsed exaggerated sst's loss by 3.9x (-62% vs -16%).
# * iter and sst never finish inside the run, so their bars are "cost paid,
#   benefit not yet arrived" -- mark them, do not read them as steady state.
# * Per-region THROUGHPUT carries no information: with shared closed-loop threads
#   every region moves by the same factor (all 8 regions moved -11.8% / -31.9%
#   to three significant figures). Use per-region LATENCY instead.
#
# REFERENCE RESULTS (common window, relink vs no-mig)
#   0810_4  PUT +74%   SCAN +158%  scan latency -61%   (closed-loop)
#   0810_5  PUT +20%   SCAN +136%  scan latency -58%   (closed-loop, 4-way)
#   0810_6  PUT +143%  SCAN +123%  total +126%          (open-loop 95:5 offered)
#   Mechanism: HDFS reads per scan on the 128GB-cache node 5.0 -> 0.8, which
#   frees shared storage bandwidth; system compaction I/O 556 -> 1129 MB/s.
#   Migration time relink 1.2-3.9s vs iter 269-389s vs sst 662-890s.
# ============================================================================
set -u

export KS=${KS:-200000}
export VS=${VS:-524288}
export RUN_S=${RUN_S:-360}
export AT_S=${AT_S:-150}

export NUM_SHARDS=${NUM_SHARDS:-2}
export SWAP_NODES=${SWAP_NODES:-1}          # s0@node54 (1GB cache), s1@node53 (128GB cache)
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export REMOTE=${REMOTE:-0}                  # compaction local on the CN

export PUT_T=${PUT_T:-128}
export PUT_PIPE=${PUT_PIPE:-8}
export SCAN_T=${SCAN_T:-256}
export SCAN_MAX=${SCAN_MAX:-4}
export TPR=${TPR:-500}
export TSR=${TSR:-9500}

export ALIGN_GROUPS=${ALIGN_GROUPS:-8}
export L0_BUCKETS=${L0_BUCKETS:-8}
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}          # bucketed L0 on ALL keyrange groups (engine held constant)
export CSA_TASKS=${CSA_TASKS:-16}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}

export MIG_SRC=${MIG_SRC:-0}
export MIG_DST=${MIG_DST:-1}
export MIG_LO=${MIG_LO:-50000}              # ★ must be passed explicitly: the run_group default
export MIG_HI=${MIG_HI:-100000}             #   is KS/8..KS/4, which is the WRONG range here

export REGIONS=${REGIONS:-"0.0625:0.15:0.35:0.015,0.1875:0.15:0.35:0.015,0.3125:0.35:0.15:0.015,0.4375:0.35:0.15:0.015,0.5625:0.02:0.02:0.015,0.6875:0.02:0.02:0.015,0.8125:0.02:0.02:0.015,0.9375:0.02:0.02:0.015"}

export WL=${WL:-e}                          # run dir -> migration_mechanism_{MMDD}_e_{N}
export GRPS=${GRPS:-"G0 G1 G6 G5"}

echo "=== preset: YCSB-E style (scan-hot migration to the big-cache node) ==="
echo "  data      KS=$KS x VS=$VS  (~$((KS/1024*VS/1024/1024)) GB)"
echo "  load      PUT ${PUT_T}x${PUT_PIPE}=$((PUT_T*PUT_PIPE)) in flight | SCAN $SCAN_T in flight | offered TSR:TPR=$TSR:$TPR"
echo "  migrate   [$MIG_LO,$MIG_HI) shard $MIG_SRC -> $MIG_DST at t=${AT_S}s of ${RUN_S}s"
echo "  groups    $GRPS"
echo "  analyse   common window [160,360)s"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
