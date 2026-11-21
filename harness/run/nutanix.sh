#!/usr/bin/env bash
# ============================================================================
# PRESET: nutanix-style PUT-intensive — put:get:scan = 57:41:2, zipfian 0.9
# ============================================================================
#   ssh <node A> 'cd <harness checkout> && \
#           setsid nohup bash run/nutanix.sh </dev/null >run_nutanix.log 2>&1 &'
#
# Read run/ycsb_e.sh + run/ycsb_c.sh first — the traps carry over. This preset uses the
# [3-pool 2026-08-18] harness: THREE coexisting pools (PUT_T / GET_T / SCAN_T), no regions.
#
# ---------------------------------------------------------------------------
# WHAT "nutanix" MEANS HERE
# ---------------------------------------------------------------------------
# No new generator: it is the YCSB workload parameterized to the nutanix trace shape —
# write-dominant 57:41:2 with zipfian(0.9) keys — over --workload=ycsb. Our zipfian is
# UNSCRAMBLED (rank k = key k), so the hot head is CONTIGUOUS at key 0; that is what makes
# key-range resharding meaningful, and it is a documented claim-scope point:
# write "zipfian(0.9) request distribution with hot ranks mapped contiguously", not "YCSB verbatim".
#
# ---------------------------------------------------------------------------
# THE RATIO LEVER (by design: approximate, not enforced)
# ---------------------------------------------------------------------------
# Closed-loop: the achieved mix emerges from pool sizes x per-op latencies.
# ★ TUNED 2026-08-20 (tune_pools.sh, 3 iterations at KS=200k VS=512KB REMOTE=0 SWAP=1):
#   PUT 128x8=1024 : GET 15 : SCAN 5 in flight  ->  achieved 58.3 : 39.7 : 2.0  (target 57:41:2)
#   The in-flight-proportional guess (GET_T=736) measured 1.4 : 98.0 : 0.6 — at VS=512KB one GET
#   is ~50-100x faster than one stall-bound PUT, so GET threads must be ~1/50 of the naive share.
#   Convergence path: GET_T 736 -> 8 (71:27:1.5, overshoot) -> 15 (58:40:2, done).
#   Post-relink drift: the mix moves ~+5%p toward PUT (G5 validation 66:32.5:1.6 vs G0 61:37:1.8)
#   because migration relieves PUT more than GET. Expected; retune only if the drift matters.
# If a config knob changes (VS/KS/cache/REMOTE), re-run the loop: read the "ACHIEVED op mix"
# line, scale GET_T/SCAN_T by (target/achieved)/(put_target/put_achieved), repeat (~2 iters).
# Open-loop alternative (offered mix is exact by construction):
#   TPR=5700 TGR=4100 TSR=200 bash run/nutanix.sh     # 10k ops/s total at 57:41:2
#
# ---------------------------------------------------------------------------
# ★ KEY-GROUP DESIGN — "the head stays, the warm middle moves"
# ---------------------------------------------------------------------------
# zipf(0.9) mass is ATOM-dominated: rank-0 alone ~4%, and with ALIGN_GROUPS=64 (group width
# KS/64 = 3125 keys) group[0] = [0,3125) still carries ~53% of ALL ops — an unsplittable head.
# (Analytic estimates at KS=200k; empirical tables pending.) Load per aligned group:
#   group[0] [0,3125)      ~53%   <- STAYS on src (indivisible; keeps src saturated = L1)
#   group[1] [3125,6250)   ~6%    \
#   ...                            > the movable inventory (a few % each)
#   group[15] [46875,50000) ~1%   /
#   s1's half [100000,200000) ~9%
# MIG default = groups 1..15 = [3125,50000), ~29% of total load, aligned boundaries -> whole-file
# relink. Post-migration node split ~62:38. src stays hot on group[0] alone -> the saturation
# precondition (L1) holds; the expected gain rides on capacity/frontend recruitment (L3/L6),
# NOT read locality — op type is drawn independently of the key, so every moved slice carries
# its writes too (coupled hotspots; the WAF tax is inherent to YCSB-shaped mixes).
# ---------------------------------------------------------------------------
set -u

export KS=${KS:-200000}
export VS=${VS:-524288}          # THE saturation knob (512KB = the only size that stalls; see ycsb_e.sh)
export RUN_S=${RUN_S:-360}
export AT_S=${AT_S:-150}

export NUM_SHARDS=${NUM_SHARDS:-2}
export SWAP_NODES=${SWAP_NODES:-1}   # hot head at key 0 -> s0 hot -> node54 (small); s1@node53 (big)
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export CACHE_HIGH=${CACHE_HIGH:-32768}
export REMOTE=${REMOTE:-0}

# --- workload: ycsb / zipfian 0.9 (3-pool) ---
export WORKLOAD=${WORKLOAD:-ycsb}
export YCSB_DIST=${YCSB_DIST:-zipfian}
export ZIPF_THETA=${ZIPF_THETA:-0.9}
export READ_OP=${READ_OP:-scan}      # SCAN pool stays a scan pool; GET has its own pool now
export SCAN_MAX=${SCAN_MAX:-16}      # short scans (the 2%); 16 keys x 512KB = 8MB per scan

# --- the ratio lever (TUNED 2026-08-20 -> achieved 58.3:39.7:2.0; see header) ---
export PUT_T=${PUT_T:-128}
export PUT_PIPE=${PUT_PIPE:-8}       # 128x8 = 1024 PUT in flight   -> 57-61% of ops
export GET_T=${GET_T:-15}            # 15 GET threads               -> ~40% of ops (was 736 = 98%!)
export SCAN_T=${SCAN_T:-5}           # 5 SCAN threads               -> ~2% of ops
export TPR=${TPR:-0}; export TGR=${TGR:-0}; export TSR=${TSR:-0}   # 0 = closed-loop

# --- engine / grouping ---
export ALIGN_GROUPS=${ALIGN_GROUPS:-64}   # fine groups (3125 keys) = the movable inventory.
                                          # More groups => more relink files; §21 register cost —
                                          # check NotifyLink count/relink window on the first run.
export L0_BUCKETS=${L0_BUCKETS:-64}       # nest in align_groups (64 = 1/group)
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}
export CSA_TASKS=${CSA_TASKS:-16}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}

# --- migration: head stays, warm middle moves ---
export MIG_SRC=${MIG_SRC:-0}
export MIG_DST=${MIG_DST:-1}
export MIG_LO=${MIG_LO:-3125}        # group[0] [0,3125) (~53%, atom) STAYS on src
export MIG_HI=${MIG_HI:-50000}       # groups 1..15 move (~29% of load), aligned boundaries

export WL=${WL:-nx}                  # run dir -> migration_mechanism_{MMDD}_nx_{N}
export GRPS=${GRPS:-"G0 G5"}

echo "=== preset: nutanix-style (put:get:scan=57:41:2, zipf ${ZIPF_THETA}, 3-pool) ==="
echo "  data      KS=$KS x VS=$VS (~$((KS/1024*VS/1024/1024)) GB)"
echo "  pools     PUT ${PUT_T}x${PUT_PIPE}=$((PUT_T*PUT_PIPE)) | GET $GET_T | SCAN $SCAN_T in flight (57:41:2 lever)"
echo "  open-loop TPR=$TPR TGR=$TGR TSR=$TSR (0 0 0 = closed-loop; tune pools via ACHIEVED op mix)"
echo "  hot       group[0] [0,${MIG_LO}) ~53%% STAYS | migrate [${MIG_LO},${MIG_HI}) ~29%% s${MIG_SRC}->s${MIG_DST} at t=${AT_S}s"
echo "  groups    $GRPS"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
