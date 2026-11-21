#!/usr/bin/env bash
# Generate the 20 CAB small-set tenants at SF/k into $CAB_DIR/data/k<k>/db<dbid>/.
# dbgen takes fractional SF only below 1 (0.001 steps) and truncates SF >= 1 to an
# integer, so scaled SF = round(SF/k, 3) below 1, else int(SF/k). One chunk per SF unit.
# Writes $CAB_DIR/data/k<k>/tenants.txt: "dbid sf chunks". usage: gen_scaled.sh <k> [procs]
set -euo pipefail
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
[ -f "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}" ] && . "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"
B=${CAB_DIR:?set CAB_DIR (holds dl/tpch-kit and streams/; output goes to data/k<k>)}
K=$1
P=${2:-32}
DBGEN=$B/dl/tpch-kit/src/dbgen/dbgen
DISTS=$B/dl/tpch-kit/src/dbgen/dists.dss
ROOT=$B/data/k$K
mkdir -p "$ROOT"
python3 -I - "$B/streams/small_1tb_10cpu" "$K" > "$ROOT/tenants.txt" <<'EOF'
import glob, json, sys
src, k = sys.argv[1], float(sys.argv[2])
for f in sorted(glob.glob(f"{src}/query_stream_*.json"), key=lambda p: int(p.rsplit("_", 1)[1][:-5])):
    d = json.load(open(f))
    s = d["scale_factor"] / k
    sf = round(s, 3) if s < 1 else int(s)
    chunks = 1 if sf < 1 else min(int(sf), 40)
    print(d["database_id"], sf, chunks)
EOF
CMDS=$ROOT/gen_cmds.txt
: > "$CMDS"
while read -r dbid sf ch; do
  d=$ROOT/db$dbid
  mkdir -p "$d"
  if [ "$ch" = 1 ]; then
    echo "cd $d && $DBGEN -qf -s $sf -b $DISTS" >> "$CMDS"
  else
    echo "cd $d && $DBGEN -qf -s $sf -T l -b $DISTS" >> "$CMDS"
    for i in $(seq 1 "$ch"); do
      for t in o p c s; do echo "cd $d && $DBGEN -qf -s $sf -C $ch -S $i -T $t -b $DISTS" >> "$CMDS"; done
    done
  fi
done < "$ROOT/tenants.txt"
t0=$(date +%s)
nice -n 19 xargs -d '\n' -P "$P" -I{} sh -c "{}" < "$CMDS"
echo "k=$K secs=$(( $(date +%s) - t0 ))"
cat "$ROOT/tenants.txt"
du -sh "$ROOT"
