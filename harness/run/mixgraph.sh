#!/usr/bin/env bash
# ============================================================================
# PRESET: mixgraph — get:put:seek ~ 83:14:3, two-term-power keyrange hotspot
# ============================================================================
#   ssh <node A> 'cd <harness checkout> && \
#           setsid nohup bash run/mixgraph.sh </dev/null >run_mixgraph.log 2>&1 &'
#
# [3-pool 2026-08-18] harness. workload/mixgraph.h mirrors db_bench mixgraph
# (keyrange_dist a,b + Pareto value/iter + sine); the db_bench op mix is
# mix_get:mix_put:mix_seek = 0.83:0.14:0.03 — GET-dominant — expressed here by the
# three pool sizes (previously impossible: GET was folded out of this harness).
#
# ---------------------------------------------------------------------------
# ★ KEY MODEL = the paper's Prefix_dist (FAST'20 Cao et al. §7.2, Appendix A.3) — since 2026-09-22
# ---------------------------------------------------------------------------
# KR_NUM=30 (default) selects KeyrangeHotspot, a byte-for-byte port of db_bench's
# GenerateTwoTermExpKeys (verified: same range table and identical key IDs over 1M draws).
#   1. key space cut into 30 EQUAL ranges ("prefixes", 3.33% of keys each);
#      hotness f(pfx)=14.18*e^(-2.917*pfx)+0.0164*e^(-0.08082*pfx)  (ZippyDB fit)
#   2. ranges SHUFFLED to fixed pseudo-random positions (seed = rand_max = 667, independent of KS):
#        rank1 pfx=1  pos=29  [0.9667*KS, KS)          80.66% of accesses   <- the "prefix"
#        rank2 pfx=2  pos=23  [0.7667*KS, 0.8000*KS)    5.70%
#        rank3 pfx=3  pos=9   [0.3000*KS, 0.3333*KS)    1.50%
#        rank4..30                                       1.2% .. 0.15% tail  (cum 86.4% at rank2)
#   3. inside a range, key offset = mt19937_64(seed)%size with seed from the power model
#      a=0.002312 b=0.3467 => a warm tail: top 10% of the hot range's keys take ~32% of its
#      accesses, top 50% take ~90%, ~37% of its keys are (nearly) never touched.
# Exact table for any KS:  build/userclient --workload=mixgraph --keyrange_num=30 --key_space=$KS --dump_keyranges=1
# KR_NUM=1 restores the pre-0922 stand-in (single x^25 band at the top, KR_A/KR_B) — NOT mixgraph.
#
# KEY-GROUP DESIGN at KS=200k, ALIGN_GROUPS=64 (width 3125): the hot range [193314,200000) spans
#   group[61] [190625,193750) — only its top 436 keys are hot (~5% of the range)
#   group[62] [193750,196875) — ~47% of the hot range (~38% of all ops)
#   group[63] [196875,200000) — ~47% of the hot range (~38% of all ops)   <- STAYS on src
# so the default MIG_LO/HI below moves groups 61..62 (~43% of ops) and keeps group 63 (~38%) on the
# source — the same "top group stays, the band under it moves" split as before, now on the paper's model.
# Hot keys inside the range are hash-scattered, so a boundary through the range splits its load ~evenly
# by key width (no atom: the hottest single key is ~1% of the range).
#
# NODE MAPPING: hot = LAST shard s1 (top range), so SWAP_NODES=0 puts s0@node53 (751GB,
# big cache, the dst) and s1@node54 (62GB, small cache, the hot src) — the mirror of the
# zipf presets, achieved by NOT swapping. Migration runs s1 -> s0 (54 -> 53).
#
# Coupled hotspots caveat (holds for mixgraph exactly as for ycsb): op type is drawn
# independently of the key, so every range receives the same 83:14:3 mix — a moved slice
# carries its writes with it. The claim to test is capacity/frontend recruitment (L3/L6);
# with GET-dominant traffic and a big-cache dst, the L4 read-locality chain is also live
# IF the moved band's working set exceeds node54's cache but fits node53's.
#
# VALUE SIZES: default fixed VS=524288 — ★ 0922 pilot verdict: 512KiB is NIC-bound on this cluster;
# set VS explicitly (16384 / 1024) for any new cell. VS=0 switches the PUT pool to db_bench's per-op
# generalized-Pareto values (value_k/sigma/theta) — trace-faithful but tiny (mean ~10-100B), so pair it
# with a much larger KS if you use it.
# ---------------------------------------------------------------------------
set -u

export KS=${KS:-200000}
export VS=${VS:-524288}
export RUN_S=${RUN_S:-360}
export AT_S=${AT_S:-150}

export NUM_SHARDS=${NUM_SHARDS:-2}
export SWAP_NODES=${SWAP_NODES:-0}   # ★ NOT swapped: hot TOP shard s1 lands on node54 (small); dst s0@node53 (big)
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export CACHE_HIGH=${CACHE_HIGH:-32768}
export REMOTE=${REMOTE:-0}

# --- workload: mixgraph (3-pool) ---
export WORKLOAD=${WORKLOAD:-mixgraph}
export KR_NUM=${KR_NUM:-30}            # 30 = paper Prefix_dist (see header). 1 = legacy single-band stand-in.
export KR_A=${KR_A:-1}; export KR_B=${KR_B:-25}   # legacy band only (KR_NUM=1): b>1 = hot at TOP
# PFX_A/B/C/D, KEY_DIST_A/B: leave unset = paper fit (14.18/-2.917/0.0164/-0.08082, 0.002312/0.3467)
export READ_OP=${READ_OP:-scan}
export SCAN_MAX=${SCAN_MAX:-16}      # caps the Pareto iter draw at 16 keys (8MB/scan at 512KB)

# --- the ratio lever: in-flight proportional to get:put:seek = 83:14:3 ---
export GET_T=${GET_T:-832}           # 832 GET in flight            (83)
export PUT_T=${PUT_T:-18}
export PUT_PIPE=${PUT_PIPE:-8}       # 18x8 = 144 PUT in flight     (14)
export SCAN_T=${SCAN_T:-30}          # 30 SCAN in flight            (3)
export TPR=${TPR:-0}; export TGR=${TGR:-0}; export TSR=${TSR:-0}   # open-loop alt: TGR=8300 TPR=1400 TSR=300

# --- engine / grouping ---
export ALIGN_GROUPS=${ALIGN_GROUPS:-64}
export L0_BUCKETS=${L0_BUCKETS:-64}
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}
export CSA_TASKS=${CSA_TASKS:-16}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}

# --- migration: top group stays, the two groups under it move (s1 -> s0 = 54 -> 53) ---
export MIG_SRC=${MIG_SRC:-1}
export MIG_DST=${MIG_DST:-0}
export MIG_LO=${MIG_LO:-190625}      # groups 61..62 move (~43% of ops under Prefix_dist; hot range starts at 193314)
export MIG_HI=${MIG_HI:-196875}      # group[63] [196875,200000) (~38% of ops) STAYS on src

export WL=${WL:-mg}                  # run dir -> migration_mechanism_{MMDD}_mg_{N}
export GRPS=${GRPS:-"G0 G5"}

echo "=== preset: mixgraph (get:put:seek~83:14:3, key model=$([ "$KR_NUM" -gt 1 ] && echo "Prefix_dist KR_NUM=$KR_NUM (paper)" || echo "LEGACY band kr_b=$KR_B"), 3-pool) ==="
echo "  data      KS=$KS x VS=$VS (~$((KS/1024*VS/1024/1024)) GB; VS=0 => per-op Pareto values)"
echo "  pools     GET $GET_T | PUT ${PUT_T}x${PUT_PIPE}=$((PUT_T*PUT_PIPE)) | SCAN $SCAN_T in flight (83:14:3 lever)"
echo "  hot       group[63] [${MIG_HI},${KS}) STAYS on s${MIG_SRC}@node54 | migrate [${MIG_LO},${MIG_HI}) -> s${MIG_DST}@node53  (hot range = top 3.33%% of KS, 80.7%% of ops; exact split in run.log [mixgraph] lines)"
echo "  groups    $GRPS"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
