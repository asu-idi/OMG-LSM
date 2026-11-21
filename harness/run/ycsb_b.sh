#!/usr/bin/env bash
# ============================================================================
# PRESET: YCSB-B — GET-intensive 95:5 (get:put), zipfian 0.9   [3-pool]
# ============================================================================
#   ssh <node A> 'cd <harness checkout> && \
#           setsid nohup bash run/ycsb_b.sh </dev/null >run_ycsbB.log 2>&1 &'
#
# The GET-intensive sibling of run/nutanix.sh — same workload engine (ycsb/zipfian 0.9,
# unscrambled -> contiguous hot head at key 0), same key-group design ("group[0] stays,
# the warm middle moves" — see nutanix.sh for the group mass table), different mix:
# 95:5 get:put via the pool lever. vs ycsb_c.sh: B has writes, so compaction/stall
# dynamics return, and it uses the dedicated GET pool (READ_OP stays 'scan'-compatible)
# instead of flipping the scan pool.
set -u

export KS=${KS:-200000}
export VS=${VS:-524288}
export RUN_S=${RUN_S:-360}
export AT_S=${AT_S:-150}

export NUM_SHARDS=${NUM_SHARDS:-2}
export SWAP_NODES=${SWAP_NODES:-1}   # hot head -> s0@node54 (small); s1@node53 (big)
export PER_NODE_CACHE=${PER_NODE_CACHE:-1}
export CACHE_HIGH=${CACHE_HIGH:-32768}
export REMOTE=${REMOTE:-0}

export WORKLOAD=${WORKLOAD:-ycsb}
export YCSB_DIST=${YCSB_DIST:-zipfian}
export ZIPF_THETA=${ZIPF_THETA:-0.9}
export READ_OP=${READ_OP:-scan}

# 95:5 get:put lever (in-flight proportional; tune via "ACHIEVED op mix")
export GET_T=${GET_T:-950}
export PUT_T=${PUT_T:-50}
export PUT_PIPE=${PUT_PIPE:-1}
export SCAN_T=${SCAN_T:-0}           # B has no scans
export SCAN_MAX=${SCAN_MAX:-1}
export TPR=${TPR:-0}; export TGR=${TGR:-0}; export TSR=${TSR:-0}   # open-loop alt: TGR=9500 TPR=500

export ALIGN_GROUPS=${ALIGN_GROUPS:-64}
export L0_BUCKETS=${L0_BUCKETS:-64}
export PARALLEL_FLUSH=${PARALLEL_FLUSH:-16}
export BUCKET_ALL=${BUCKET_ALL:-1}
export CSA_TASKS=${CSA_TASKS:-16}
export PROCP_MAX_ACCUM=${PROCP_MAX_ACCUM:-1024}

export MIG_SRC=${MIG_SRC:-0}
export MIG_DST=${MIG_DST:-1}
export MIG_LO=${MIG_LO:-3125}        # group[0] (~53%, atom) STAYS
export MIG_HI=${MIG_HI:-50000}       # groups 1..15 move (~29% of load)

export WL=${WL:-b}
export GRPS=${GRPS:-"G0 G5"}

echo "=== preset: YCSB-B (get:put=95:5, zipf ${ZIPF_THETA}, 3-pool) ==="
echo "  pools     GET $GET_T | PUT ${PUT_T}x${PUT_PIPE} in flight (95:5 lever) | open-loop TGR=$TGR TPR=$TPR"
echo "  migrate   [${MIG_LO},${MIG_HI}) s${MIG_SRC}->s${MIG_DST} at t=${AT_S}s ; group[0] stays"
echo "  groups    $GRPS"
exec bash "$(cd "$(dirname "$0")" && pwd)/run_group.sh"
