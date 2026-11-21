#!/bin/bash
# Launch ONE shard server with the CaaS-LSM runtime env (libhdfs/libjvm).
# SST goes to HDFS by default (this build's Env::Default() == HDFS).
#   ./start_server.sh <port> <hdfs_db_path> <shard_index>   e.g.  ./start_server.sh 50051 /kg/s0 0
# shard_index (+ num_shards/key_space/mode from experiment.conf) drives the migration
# ownership filter — must match the userclient router (key→shard). (plan §2.3)
cd "$(dirname "$0")"
. "${OMG_CLUSTER_ENV:-./cluster.env}" || { echo "cluster.env not found (copy cluster.env.example)" >&2; exit 1; }
export JAVA_HOME=$OMG_JAVA_HOME
export HADOOP_HOME=$OMG_HADOOP_HOME
export CAAS_HDFS_URI=${CAAS_HDFS_URI:-hdfs://$OMG_SUBNET.$OMG_NN:${OMG_NN_PORT:-9000}/}
export LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$LD_LIBRARY_PATH
export CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath --glob 2>/dev/null)
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-$OMG_HDFS_USER}
PORT=${1:-50051}; DB=${2:-/kg/s0}; IDX=${3:-0}
exec build/serverclient --config=experiment.conf --port="$PORT" --db_path="$DB" --shard_index="$IDX"
