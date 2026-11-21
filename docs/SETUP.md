# Setting up a cluster

Five Linux nodes with the roles of [HARDWARE.md](HARDWARE.md): compute nodes A and B, a driver, and two storage nodes.
Every node needs the same directory layout; all site values go into one file, `harness/cluster.env`.

## 1. Code and site configuration (every node)

```bash
git clone <this repository> /data/omg/repo          # any path; the same path on every node is simplest
cd /data/omg/repo/harness
cp cluster.env.example cluster.env                   # edit: data-network prefix, node roles, paths, JDK/Hadoop, HDFS user
```

`cluster.env` names nodes by the last octet of their data-network address (`OMG_SUBNET.N`). Set `OMG_HARNESS_DIR` to the
`harness/` directory of this checkout, `OMG_ENGINE_SRC` to `engine/`, and `OMG_ENGINE_BUILD` to the engine build
directory. Copy the same file to every node (a node may override its own JDK/Hadoop paths: remote commands source the
node's own copy).

## 2. JDK and Hadoop (every node)

The stack uses Temurin JDK 11 and Hadoop 3.3.1 (libhdfs), not the system Java:

```bash
cd /data/omg
curl -fsSLO https://github.com/adoptium/temurin11-binaries/releases/download/jdk-11.0.24%2B8/OpenJDK11U-jdk_x64_linux_hotspot_11.0.24_8.tar.gz
curl -fsSLO https://archive.apache.org/dist/hadoop/common/hadoop-3.3.1/hadoop-3.3.1.tar.gz
tar xzf OpenJDK11U-jdk_x64_linux_hotspot_11.0.24_8.tar.gz; tar xzf hadoop-3.3.1.tar.gz
```

(verify the published checksums), then point `OMG_JAVA_HOME` / `OMG_HADOOP_HOME` at them. If a node also has Java 8
installed, keep Java 11's `lib/server` first in `LD_LIBRARY_PATH` (the launchers do): `libhdfs.so` carries a RUNPATH to
Java 8 on some distributions, and the wrong `libjvm.so` crashes the process inside libhdfs.

## 3. Build

```bash
# compute nodes A and B, and both storage nodes (csa_server): the engine
scripts/build_engine.sh                      # -> $OMG_ENGINE_BUILD/{librocksdb.so, procp_server, csa_server}
# compute nodes A and B: shard server + client + tools (links the engine build of this node)
cd harness && ./build.sh                     # -> harness/build/{serverclient, userclient, rdma_selftest, ...}
# driver: client only (prints "[serverclient] SKIP"); add MIGRATION_LOG_HDFS=1 for the Migration Module (migcoord)
cd harness && CAAS_BUILD=/nonexistent MIGRATION_LOG_HDFS=1 ./build.sh
```

`./build.sh` enables RDMA when `libibverbs-dev` is installed. Build the engine with `PORTABLE=OFF` on each node (or build
once per CPU type).

## 4. HDFS (storage nodes; clients on the other nodes)

Storage nodes, `$OMG_HADOOP_HOME/etc/hadoop/`:

```xml
<!-- core-site.xml -->
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://NAMENODE:9000</value></property>
</configuration>
<!-- hdfs-site.xml -->
<configuration>
  <property><name>dfs.replication</name><value>2</value></property>
  <property><name>dfs.namenode.name.dir</name><value>/nvme/omg/hadoopdata/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>/nvme/omg/hadoopdata/datanode</value></property>
  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.http-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.datanode.drop.cache.behind.reads</name><value>true</value></property>
  <property><name>dfs.datanode.drop.cache.behind.writes</name><value>true</value></property>
  <property><name>dfs.datanode.readahead.bytes</name><value>0</value></property>
  <property><name>dfs.datanode.lock.fair</name><value>false</value></property>
</configuration>
```

`workers` lists the two storage nodes' data-network addresses, and `hadoop-env.sh` exports the JDK. Put the HDFS data on
the NVMe. The drop-behind settings plus the DataNode memory cap keep storage reads real device reads, and
`lock.fair=false` avoids a DataNode lock convoy under load.

Compute nodes and driver: `core-site.xml` stays empty (every HDFS path the stack uses is a full URI), and
`hdfs-site.xml` sets `dfs.replication=1`, `dfs.client.socketcache.capacity=8192` and
`dfs.client.socketcache.expiryMsec=60000`. The compute nodes write with replication 1.

Start the cluster:

```bash
# NameNode (first storage node)
$OMG_HADOOP_HOME/bin/hdfs namenode -format -nonInteractive        # once
$OMG_HADOOP_HOME/bin/hdfs --daemon start namenode
# DataNodes (each storage node): memory-capped (2.5 GiB incl. page cache) systemd user unit, pinned to SN_CPUS
loginctl enable-linger "$(id -un)"                                  # once; keeps the user unit alive after logout
SN_CPUS=<16 CPUs on the NIC/NVMe NUMA node> bash harness/hdfsbench/dn_ctl.sh start_capped 1
# check
$OMG_HADOOP_HOME/bin/hdfs dfsadmin -fs hdfs://NAMENODE:9000 -report | grep '^Name:'   # both DataNodes
$OMG_HADOOP_HOME/bin/hdfs dfs -mkdir -p hdfs://NAMENODE:9000/kg
```

Never put the string `Dproc_datanode` inside an `ssh host '...'` command: `dn_ctl.sh stop` kills processes matching it,
including that ssh shell.

## 5. ssh between the nodes

`run/run_group.sh` runs on compute node A and drives every node over ssh by data-network address, with
`ssh -F $OMG_SSH_CONFIG`. That file must be self-contained (`ssh -F` does not read `~/.ssh/config`): one `Host` entry per
data-network address with `User`, `IdentityFile`, and `StrictHostKeyChecking`. Node A must reach itself the same way.

## 6. A first run

Every experiment is one `run/run_group.sh` invocation configured by env knobs; `run/modes.sh` prints the knob strings of
the paper's workloads, mechanisms and geometries ([EXPERIMENTS.md](EXPERIMENTS.md)). A short OMG migration on MixGraph
(48M keys of 1 KiB, an 8 GiB range from shard 1 to shard 0 after 120 s, ~15 minutes end to end):

```bash
cd harness && . run/modes.sh
sudo fstrim -v <HDFS volume>                     # on both storage nodes, before every run
KS=48000000; G=750000
AB=$( { seq $G $G $((KS-G)); echo 39000000; echo 47250000; } | sort -n | uniq | paste -sd, )
env $(mode mixgraph) $(arm omg) $(site lab) KS=$KS MIG_LO=39000000 MIG_HI=47250000 ALIGN_BOUNDARIES=$AB \
    CACHE_HIGH=8192 CACHE_LOW=8192 RUN_S=300 AT_S=120 WL=smoke GRPS=G5 \
    setsid nohup bash run/run_group.sh > smoke.log 2>&1 &
```

Results land in `$OMG_NODE_ROOT/exp_out/migration_mechanism_<MMDD>_smoke_<N>/G5/`: `migration_breakdown.csv` (the
migration's phases and its stop window), `latency_timeseries.csv` and the CDFs (client side), `kgstats_s*.csv` (server
side), `run.log` (client), `srv_s*.log` (servers), `procp.log` (Storage-CP). A valid run ends with `DONE` in the run
directory, `empty responses: none` and `put failures: none` in `run.log`, and no `INVALID` file.
