#!/usr/bin/env bash
# ============================================================================
# PRESET: YCSB-C — 100% single-key reads, twin-hot-group controlled migration
# ============================================================================
#   ssh <node A> 'cd <harness checkout> && \
#           setsid nohup bash run/ycsb_c.sh </dev/null >run_ycsbC.log 2>&1 &'
#
# Read run/ycsb_e.sh first — most knobs and all the traps carry over. This file
# documents only what C does DIFFERENTLY and why.
#
# ---------------------------------------------------------------------------
# WHY YCSB-C AT ALL
# ---------------------------------------------------------------------------
# C is 100% GET, so there is no compaction, no write stall, and no "freed
# bandwidth -> compaction -> PUT" chain. That is the point: it ISOLATES read
# locality instead of letting it arrive tangled with the write effects.
#
# A range scan pays ~4 HDFS reads just seeking through the levels regardless of
# how many records it returns (measured 4.2 reads/scan at 16KB/scan vs 3.8 at
# 1280KB/scan). That fixed cost dilutes the cache effect. One GET is one block
# lookup: hit or miss, 1:1.
#
# And with a single operation type there is no op mix to enforce, so unlike the
# E-style runs "YCSB workload C" is claimable without qualification.
#
# ---------------------------------------------------------------------------
# ★ THE KEY-GROUP DESIGN: TWO IDENTICAL HOT GROUPS, MIGRATE EXACTLY ONE
# ---------------------------------------------------------------------------
# Groups are KS/ALIGN_GROUPS = 25000 keys wide. Two hot regions sit on the
# source shard, one per aligned group, with IDENTICAL weights:
#
#   group 1 = [25000,50000)   hot, center 37500   -> STAYS on s0   (control)
#   group 2 = [50000,75000)   hot, center 62500   -> MIGRATES to s1 (treatment)
#   everything else            cold
#
# Migrating exactly one of two otherwise-identical hot groups gives a control
# INSIDE the run. Both groups get the same relief from the shard's reduced load,
# so the difference between them is the cache alone:
#
#     (moved group's read latency)  vs  (stayed group's read latency)
#
# That is far stronger than a cross-run comparison, and it survives the baseline
# instability that makes every cross-run percentage in this study n=1
# (no-mig PUT measured 213..425 across runs). Precedent: run 0806_1 used the same
# trick and separated a 264ms pure-cache gain from the load-relief component
# (moved group 831->458ms, stayed group 831->722ms).
#
# Why not move both hot groups: then there is no control left on the source, and
# the split over-corrects (s1 ends up with all the hot reads). Moving one also
# leaves the end state balanced 1:1, which is the honest "resharding" scenario.
#
# NOTE the optimum here is NOT a 50/50 load split. The destination has 32-128x
# the block cache, so the best placement is "as much read-hot data as its cache
# holds", not "half the requests". Sizing below.
#
# ---------------------------------------------------------------------------
# SIZING — the experiment only works if the moved working set fits ONE cache
# ---------------------------------------------------------------------------
#   spread 0.015 * KS = 3000 keys sigma, at VS=512KB:
#     +/-1 sigma  =  6000 keys =  3.1 GB   (68% of that group's reads)
#     +/-3 sigma  = 18000 keys =  9.2 GB   (99.7%)
#   node54 cache 1 GB    -> cannot hold even one group  => every GET hits HDFS
#   node53 cache CACHE_HIGH -> must hold the moved group but NOT the whole dataset
#
# CACHE_HIGH is dropped to 32 GB (from the 128 GB the E runs used) so the cache is
# smaller than the 100 GB dataset. With 128 GB the destination can cache
# everything it owns, which makes the result true but easy to dismiss as a rigged
# cache size. 32 GB still holds the moved group ~10x over.
#
# ---------------------------------------------------------------------------
# GET_T (=SCAN_T, the read pool)
# ---------------------------------------------------------------------------
# 256, matching the E runs. Rationale: on the source every GET misses the 1 GB
# cache and costs one HDFS read, and shared HDFS tops out near 6700 reads/s at
# 13-40ms each, so saturating it needs O(200) outstanding reads. 256 clears that
# with margin. There is no PUT pool to compete with here (PUT_T=0), so the 32:1
# concurrency asymmetry that hid the read gain in the early E runs cannot occur.
# If throughput turns out to be flat from 128 to 256, the ceiling is HDFS, not
# the client -- check reads/s in kgstats before adding threads.
#
# ---------------------------------------------------------------------------
# EXPECTED SHAPE OF THE RESULT
# ---------------------------------------------------------------------------
# No writes => no compaction => stall stays 0 and that is CORRECT here, not a
# sign of an unsaturated system (see ycsb_e.sh on why stall==0 is not evidence).
# The bottleneck is shared HDFS read IOPS; the win is converting the moved
# group's reads into DRAM hits, which both speeds up that group and returns IOPS
# to everyone else. Watch: per-region read latency for the moved vs stayed group,
# and sst_read_cnt per node in kgstats.
#
# ---------------------------------------------------------------------------
# ★ WHAT ACTUALLY HAPPENED (0810_c_1, 0811_c_1) — read before believing the above
# ---------------------------------------------------------------------------
# relink +111%/+115% GET throughput, 29.8 -> 13.9ms, migration 4.7s vs iter 266s
# vs sst 480s (neither finishes inside the run). That part held.
#
# But the in-run control came back NEGATIVE on the cache hypothesis: moved group
# 13.2ms vs stayed group 14.5ms (0.91x), and the cold groups already living on
# the destination went 2.2 -> 13.8ms. Everything converges. The source shed half
# its demand and gained 5% (8019 -> 8450 GET/s), i.e. it was at its ceiling both
# before and after; the entire gain is the destination's 9945 GET/s being
# recruited. The 8x cache is worth only the 18% by which s1's ceiling exceeds
# s0's -- because at VS=512KB, 8.5k GET/s is ~4.3 GB/s and a node saturates there
# whether the bytes come from DRAM or HDFS.
#
# So this preset as written measures CAPACITY RECRUITMENT, not read locality.
# To isolate locality, rerun with VS=4096 (KS up to keep the dataset size, and
# re-derive the sigma sizing above) so bandwidth is nowhere near the wall.
# Note sst_read_cnt in kgstats is 0 for GET-only runs -- add BLOCK_CACHE_HIT/MISS
# tickers to StatsDumper before relying on a cache-hit claim.
#
# Follow-up worth running once this lands: sweep the migrated fraction (1,2,3,4
# groups) with the four source groups made equally hot, and shrink CACHE_HIGH
# until the gain curve visibly knees when the cache fills. The knee landing at
# the cache size is direct proof the mechanism is the cache.
# ============================================================================
set -u

export KS=${KS:-200000}
export VS=${VS:-524288}
export RUN_S=${RUN_S:-360}
export AT_S=${AT_S:-150}

export NUM_SHARDS=${NUM_SHARDS:-2}
export SWAP_NODES=${SWAP_NODES:-1}          # s0@node54 (small cache), s1@node53 (big cache)
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export CACHE_HIGH=${CACHE_HIGH:-32768}      # node53 block cache MB — below the 100GB dataset
export REMOTE=${REMOTE:-0}

export READ_OP=${READ_OP:-get}              # ★ single-key reads, not range scans
export PUT_T=${PUT_T:-0}                    # ★ YCSB-C is 100% read
export PUT_PIPE=${PUT_PIPE:-1}
export SCAN_T=${SCAN_T:-256}                # = the GET pool (read_op=get)
export SCAN_MAX=${SCAN_MAX:-1}              # unused for GET; keep it 1 so a stray scan is a point read
export TPR=${TPR:-0}
export TSR=${TSR:-0}                        # closed-loop: latency here is real service time

export ALIGN_GROUPS=${ALIGN_GROUPS:-8}
export L0_BUCKETS=${L0_BUCKETS:-8}
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}
export CSA_TASKS=${CSA_TASKS:-16}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}

export MIG_SRC=${MIG_SRC:-0}
export MIG_DST=${MIG_DST:-1}
export MIG_LO=${MIG_LO:-50000}              # ★ group 2 ONLY — group 1 stays as the in-run control
export MIG_HI=${MIG_HI:-75000}

# center : demand(READ) : supply(unused, no writes) : spread
#   r1 @37500 and r2 @62500 are the twin hot groups; r2 is the one that moves.
export REGIONS=${REGIONS:-"0.0625:0.01:0.01:0.015,0.1875:0.45:0.01:0.015,0.3125:0.45:0.01:0.015,0.4375:0.01:0.01:0.015,0.5625:0.02:0.01:0.015,0.6875:0.02:0.01:0.015,0.8125:0.02:0.01:0.015,0.9375:0.02:0.01:0.015"}

export WL=${WL:-c}                          # run dir -> migration_mechanism_{MMDD}_c_{N}
export GRPS=${GRPS:-"G0 G5"}                # relink vs no-mig; add G1 G6 for the 4-way

echo "=== preset: YCSB-C (100% GET, twin hot groups, migrate exactly one) ==="
echo "  data      KS=$KS x VS=$VS  (~$((KS/1024*VS/1024/1024)) GB) | cache s0=small s1=${CACHE_HIGH}MB"
echo "  load      GET pool $SCAN_T threads, no writes (PUT_T=$PUT_T), closed-loop"
echo "  hot       group1 [25000,50000) stays  |  group2 [50000,75000) migrates"
echo "  migrate   [$MIG_LO,$MIG_HI) shard $MIG_SRC -> $MIG_DST at t=${AT_S}s of ${RUN_S}s"
echo "  groups    $GRPS"
echo "  compare   moved group vs stayed group WITHIN the run = pure cache effect"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
