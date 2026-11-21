#!/usr/bin/env bash
# DataNode control — runs ON a DataNode, invoked by run_group (start_capped) or the page-cache sweep agents. Provides the per-node primitives for the page-cache sweep:
#
#   stop                 stop the DataNode however it is currently running (daemon or capped unit)
#   noconf               generate $OMG_NODE_ROOT/sweepconf_nocache = etc/hadoop + fadvise drop-behind
#   start_fadvise        start DN as a normal daemon but with the drop-behind conf ("cache off")
#   start_capped <G>     start DN in the foreground inside a systemd --user unit with
#                        MemoryMax = G*1024 + 1536 MB (1536 MB covers the JVM: -Xmx1g pinned,
#                        RSS ~1.2-1.4G). The page cache the DN generates is charged to this
#                        cgroup, so the kernel keeps DN-served file pages under ~G GB. Rootless.
#   setcap <G>           adjust MemoryMax of the running capped unit (no restart; going UP only —
#                        going down would need an eviction pass)
#   start_normal         start DN as a plain daemon with the stock conf (restore)
#   cgstat               print "memory.current,file_bytes" of the capped unit's cgroup (0,0 if none)
#
# The 10G cap used for migration_0807_1 was the same trick (systemd-run --user); it does not
# survive DN restarts, which is why this script owns the DN lifecycle for the sweep.
set -u
_DN_DIR=$(cd "$(dirname "$0")" && pwd)
[ -f "${OMG_CLUSTER_ENV:-$_DN_DIR/../cluster.env}" ] && . "${OMG_CLUSTER_ENV:-$_DN_DIR/../cluster.env}"
HADOOP=${HADOOP:-${OMG_HADOOP_HOME:?set OMG_HADOOP_HOME in cluster.env}}
JH=${JH:-${OMG_JAVA_HOME:?set OMG_JAVA_HOME in cluster.env}}
NOCONF=${OMG_NODE_ROOT:-/tmp}/sweepconf_nocache
OVERHEAD_MB=1536
export JAVA_HOME=$JH
export XDG_RUNTIME_DIR=/run/user/$(id -u)

cmd=${1:?usage: dn_ctl.sh stop|noconf|start_fadvise|start_capped G|setcap G|start_normal|cgstat}

case "$cmd" in
  stop)
    systemctl --user stop dncap.service 2>/dev/null || true
    "$HADOOP/bin/hdfs" --daemon stop datanode 2>/dev/null || true
    for _ in $(seq 1 20); do pgrep -f 'Dproc_datanode' >/dev/null || break; sleep 1; done
    pkill -9 -f 'Dproc_datanode' 2>/dev/null || true
    rm -f /tmp/hadoop-*-datanode.pid   # a stale pid can make the next --daemon start refuse
    sleep 1
    exit 0
    ;;
  noconf)
    rm -rf "$NOCONF"
    cp -r "$HADOOP/etc/hadoop" "$NOCONF"
    # posix_fadvise(DONTNEED) after every served read/written block: the DN keeps ~nothing in the
    # page cache. This is the "0" point of the sweep — same code path, no accumulation.
    sed -i 's#</configuration>#  <property><name>dfs.datanode.drop.cache.behind.reads</name><value>true</value></property>\n  <property><name>dfs.datanode.drop.cache.behind.writes</name><value>true</value></property>\n</configuration>#' \
      "$NOCONF/hdfs-site.xml"
    grep -q drop.cache.behind "$NOCONF/hdfs-site.xml" || { echo "noconf: sed failed"; exit 1; }
    ;;
  start_fadvise)
    HADOOP_CONF_DIR=$NOCONF "$HADOOP/bin/hdfs" --daemon start datanode
    ;;
  start_capped)
    G=${2:?start_capped needs GB}
    systemctl --user reset-failed dncap.service 2>/dev/null || true
    # Foreground `hdfs datanode` so systemd owns the process (daemon mode would double-fork out of
    # the unit). MemorySwapMax=0: reclaim must evict file pages, not swap the JVM heap out.
    # [sn-cpus 2026-10-12] SN_CPUS (env, e.g. "1,3,5,...,39" = 16 logical CPUs on the NUMA node that owns the
    # NIC + NVMe): pin the DataNode to that set with taskset (rootless; cpuset is not delegated to user
    # units here, CPUQuota is but time-slices across all cores). The CSA is pinned to the SAME set by
    # run_group's launch line, so "storage node = SN_CPUS vCPUs" is shared by I/O serving and compaction.
    # Unset = today's launch (affinity 0-47), byte-identical.
    systemd-run --user --collect --unit=dncap \
      -p MemoryMax=$(( G * 1024 + OVERHEAD_MB ))M -p MemorySwapMax=0 \
      --setenv=JAVA_HOME="$JH" \
      --setenv=HDFS_DATANODE_OPTS="-Xmx1g -Xms1g" \
      ${SN_CPUS:+taskset -c "$SN_CPUS"} "$HADOOP/bin/hdfs" datanode
    ;;
  setcap)
    G=${2:?setcap needs GB}
    systemctl --user set-property dncap.service MemoryMax=$(( G * 1024 + OVERHEAD_MB ))M
    ;;
  start_normal)
    "$HADOOP/bin/hdfs" --daemon start datanode
    ;;
  cgstat)
    CG=$(systemctl --user show dncap.service -p ControlGroup --value 2>/dev/null)
    if [ -n "$CG" ] && [ -f "/sys/fs/cgroup$CG/memory.current" ]; then
      cur=$(cat "/sys/fs/cgroup$CG/memory.current")
      fil=$(awk '$1=="file"{print $2}' "/sys/fs/cgroup$CG/memory.stat")
      echo "$cur,${fil:-0}"
    else
      echo "0,0"
    fi
    ;;
  *) echo "dn_ctl.sh: unknown cmd $cmd"; exit 1 ;;
esac
