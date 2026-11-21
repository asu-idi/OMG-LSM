#!/bin/bash
# Compaction service agent (csa_server) launcher for a storage node.  arg $1 = the node's last octet: the CSA listens
# on $OMG_SUBNET.<N>:8010 (CSA_ADDR overrides) and registers with the ProCP at $PRO_CP_ADDR.
# run_group wraps this in `setsid nohup ... &` and prefixes PRO_CP_ADDR, CSA_MAX_CONCURRENT_TASKS and, for relink
# groups, STORAGE_CP_ADDR/STORAGE_CP_SHARD (and STORAGE_CP_DURABLE=1 for the durable protocol); all pass through
# untouched to csa_server.
set -u
N="${1:?usage: start_csa.sh <last octet of this storage node>}"
_OPS_DIR=$(cd "$(dirname "$0")" && pwd)
OMG_CLUSTER_ENV=${OMG_CLUSTER_ENV:-$_OPS_DIR/../cluster.env}
[ -f "$OMG_CLUSTER_ENV" ] || { echo "start_csa: $OMG_CLUSTER_ENV not found (copy cluster.env.example)" >&2; exit 9; }
. "$OMG_CLUSTER_ENV"
export JAVA_HOME=$OMG_JAVA_HOME
export HADOOP_HOME=$OMG_HADOOP_HOME
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-$OMG_HDFS_USER}
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export CSA_ADDR=${CSA_ADDR:-$OMG_SUBNET.$N:8010}
B=${CSA_BUILD_DIR:-$OMG_ENGINE_BUILD}   # the engine build holding csa_server
export LD_LIBRARY_PATH=$B:$JAVA_HOME/lib/server:$JAVA_HOME/lib:$HADOOP_HOME/lib/native
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob)
cd "$B" || exit 9
exec ./csa_server "$N"
