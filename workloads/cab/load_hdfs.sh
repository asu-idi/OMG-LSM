#!/usr/bin/env bash
# Load k-scaled CAB tenants into the HDFS-backed MyRocks on THIS CN (run on 53 or 54).
# dbid -> tables <name>_<100+dbid> in database `cab`; .tbl files from
# $CAB_DIR/data/k<k>/db<dbid>/ (gen_scaled.sh output, must exist on this node).
# One session per (tenant, table): PK + secondary keys bulk loaded (allow_sk), chunk files in key
# order, partsupp with allow_unsorted; largest tables first, P sessions at a time.
# usage: load_hdfs.sh <k> <dbid[,dbid...]|all> [procs]
set -euo pipefail
_CAB_SELF=$(cd "$(dirname "$0")" && pwd -P)
. "${OMG_CLUSTER_ENV:-$_CAB_SELF/../../harness/cluster.env}"   # MYROCKS_DIR, CAB_DIR come from there too
R=${MYROCKS_DIR:?set MYROCKS_DIR}
K=$1; WHICH=$2; P=${3:-48}
ROOT=${CAB_DIR:?set CAB_DIR}/data/k$K
MY="$R/install/bin/mysql --defaults-file=$R/my.cnf"
DDL=$(cd "$(dirname "$0")" && pwd)/ddl_tenant.sql
TABLES="region nation supplier customer part partsupp orders lineitem"
declare -A ROWS_PER_SF=([region]=0 [nation]=0 [supplier]=0.01 [customer]=0.15 [part]=0.2 [partsupp]=0.8 [orders]=1.5 [lineitem]=6)
NODE=$(hostname -I | tr ' ' '\n' | grep -m1 -F "$OMG_SUBNET." | sed 's/.*\.//')
OUT=$R/out/load_k${K}_$(echo "$WHICH" | tr ',' '_')
mkdir -p "$OUT"; rm -f "$OUT"/*.log
[ -f "$ROOT/tenants.txt" ] || { echo "missing $ROOT/tenants.txt (run gen_scaled.sh $K first)"; exit 1; }
if [ "$WHICH" = all ]; then SEL=$(awk '{print $1}' "$ROOT/tenants.txt" | paste -sd, -); else SEL=$WHICH; fi
CMDS=$OUT/load_cmds.txt; : > "$CMDS.unsorted"
$MY -e "CREATE DATABASE IF NOT EXISTS cab"
for dbid in ${SEL//,/ }; do
  read -r _ sf ch < <(awk -v d="$dbid" '$1==d' "$ROOT/tenants.txt")
  [ -n "${sf:-}" ] || { echo "dbid $dbid not in tenants.txt"; exit 1; }
  [ -d "$ROOT/db$dbid" ] || { echo "missing $ROOT/db$dbid"; exit 1; }
  T=$((100 + dbid))
  # KEEP_DDL=1: load into the EXISTING (empty) tables. A DROP/CREATE would hand the tenant new index ids and
  # break the src/dst index-id equality that MyRocks migration needs (ddl_check.py); never do that on one side.
  if [ "${KEEP_DDL:-0}" = 1 ]; then
    for tbl in $TABLES; do
      n=$($MY cab -N -e "SELECT COUNT(*) FROM ${tbl}_$T" 2>/dev/null) || { echo "KEEP_DDL=1 but ${tbl}_$T is missing"; exit 1; }
      [ "$n" = 0 ] || { echo "KEEP_DDL=1 but ${tbl}_$T already has $n rows"; exit 1; }
    done
  else
    for tbl in $TABLES; do $MY cab -e "DROP TABLE IF EXISTS ${tbl}_$T"; done
    sed "s/@T@/$T/g" $DDL | $MY cab
  fi
  for tbl in $TABLES; do
    d=$ROOT/db$dbid
    if [ -f "$d/$tbl.tbl" ]; then files=("$d/$tbl.tbl"); else files=(); for i in $(seq 1 "$ch"); do files+=("$d/$tbl.tbl.$i"); done; fi
    sql="SET SESSION rocksdb_bulk_load_allow_sk=1;"
    [ "$tbl" = partsupp ] && sql+=" SET SESSION rocksdb_bulk_load_allow_unsorted=1;"
    sql+=" SET SESSION rocksdb_bulk_load=1;"
    for f in "${files[@]}"; do sql+=" LOAD DATA INFILE '$f' INTO TABLE ${tbl}_$T FIELDS TERMINATED BY '|' LINES TERMINATED BY '\\\\n';"; done
    sql+=" SET SESSION rocksdb_bulk_load=0;"
    w=$(awk -v a="$sf" -v b="${ROWS_PER_SF[$tbl]}" 'BEGIN{printf "%.4f", a*b}')
    printf '%s\t%s\n' "$w" "$MY cab -e \"$sql\" > $OUT/db${dbid}_$tbl.log 2>&1" >> "$CMDS.unsorted"
  done
done
sort -t$'\t' -k1,1 -g -r "$CMDS.unsorted" | cut -f2- > "$CMDS"
echo "node $NODE: $(wc -l < "$CMDS") load sessions, $P at a time, tenants $SEL"
t0=$(date +%s)
xargs -d '\n' -P "$P" -I{} sh -c "{}" < "$CMDS"
echo "load secs=$(( $(date +%s) - t0 ))" | tee "$OUT/times.txt"
$MY -e "SET GLOBAL rocksdb_force_flush_memtable_now=1"
bad=0; : > "$OUT/counts.txt"
for dbid in ${SEL//,/ }; do
  T=$((100 + dbid))
  for tbl in $TABLES; do
    $MY cab -N -e "ANALYZE TABLE ${tbl}_$T" > /dev/null
    want=$(cat "$ROOT/db$dbid/$tbl".tbl* | wc -l)
    got=$($MY cab -N -e "SELECT COUNT(*) FROM ${tbl}_$T")
    echo "db$dbid t$T $tbl rows=$got tbl_lines=$want" >> "$OUT/counts.txt"
    [ "$got" = "$want" ] || { bad=1; echo "MISMATCH db$dbid $tbl $got/$want"; }
  done
done
grep -l ERROR "$OUT"/*.log 2>/dev/null | head || true
export HADOOP_HOME=$OMG_HADOOP_HOME HADOOP_USER_NAME=$OMG_HDFS_USER JAVA_HOME=$OMG_JAVA_HOME
DBDIR=$(awk -F= '/^rocksdb_datadir=/{print $2}' $R/my.cnf)   # e.g. /kg/sql54c (DBSUFFIX), not necessarily /kg/sql<node>
timeout 120 $HADOOP_HOME/bin/hdfs dfs -du -s -h hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}$DBDIR | tee "$OUT/hdfs_du.txt"
[ "$bad" = 0 ] || { echo "LOAD MISMATCH"; exit 1; }
echo "LOAD OK node=$NODE tenants=$SEL"; date -Is > "$OUT/LOAD_OK"
