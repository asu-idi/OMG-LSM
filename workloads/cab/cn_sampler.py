#!/usr/bin/env python3
"""CN sampler (started by cn_sampler.sh): every IV seconds one CSV row with
  t_epoch, cpu_cores (mysqld utime+stime per second), rss_mb, threads, rx_bytes, tx_bytes (100G NIC),
  ncpu_allowed (size of mysqld's Cpus_allowed_list), node_busy_pct / node_user_pct / node_sys_pct /
  node_iowait_pct (whole node, from /proc/stat: busy = 100 - idle - iowait; sys = system+irq+softirq+steal),
  set_busy_pct (busy % over mysqld's allowed CPUs only = the CN utilization when mysqld is pinned).
The first six columns are the old schema (cn_window.py reads both). Rows are written only while mysqld runs;
a mysqld restart (new pid) resets the deltas. usage: cn_sampler.py <out.csv> <interval_s> <nic> <mysqld.pid file>"""
import os, sys, time

out, iv, nic, pidf = sys.argv[1], float(sys.argv[2]), sys.argv[3], sys.argv[4]
CLK = os.sysconf("SC_CLK_TCK"); PG = os.sysconf("SC_PAGE_SIZE")
HDR = "t_epoch,cpu_cores,rss_mb,threads,rx_bytes,tx_bytes,ncpu_allowed,node_busy_pct,node_user_pct,node_sys_pct,node_iowait_pct,set_busy_pct"


def cpuset(s):
    r = set()
    for part in s.strip().split(","):
        if "-" in part:
            a, b = part.split("-"); r.update(range(int(a), int(b) + 1))
        elif part:
            r.add(int(part))
    return r


def proc_stat():
    """{cpu_index or -1 for the total: (user+nice, system+irq+softirq+steal, idle, iowait, total)}"""
    d = {}
    for line in open("/proc/stat"):
        if not line.startswith("cpu"):
            break
        f = line.split(); v = [int(x) for x in f[1:9]]   # user nice system idle iowait irq softirq steal
        user, sysv, idle, iow = v[0] + v[1], v[2] + v[5] + v[6] + v[7], v[3], v[4]
        d[-1 if f[0] == "cpu" else int(f[0][3:])] = (user, sysv, idle, iow, user + sysv + idle + iow)
    return d


def read_nic(k):
    try:
        return int(open(f"/sys/class/net/{nic}/statistics/{k}_bytes").read())
    except OSError:
        return 0


def pct(cur, prev):
    """(busy, user, sys, iowait) % between two (user, sys, idle, iow, total) tuples"""
    tot = cur[4] - prev[4]
    if tot <= 0:
        return (float("nan"),) * 4
    return (100.0 * (tot - (cur[2] - prev[2]) - (cur[3] - prev[3])) / tot, 100.0 * (cur[0] - prev[0]) / tot,
            100.0 * (cur[1] - prev[1]) / tot, 100.0 * (cur[3] - prev[3]) / tot)


def agg(stat, cpus):
    return tuple(sum(stat[c][i] for c in cpus if c in stat) for i in range(5))


with open(out, "w") as f:
    f.write(HDR + "\n")
prev = None   # (pid, ticks, t, stat, setstat)
while True:
    try:
        pid = int(open(pidf).read().strip())
        st = open(f"/proc/{pid}/stat").read()
        rest = st[st.rindex(")") + 2:].split()
        ticks = int(rest[11]) + int(rest[12]); thr = int(rest[17]); rss = int(rest[21]) * PG // 1048576
        allowed = cpuset([l for l in open(f"/proc/{pid}/status") if l.startswith("Cpus_allowed_list")][0].split(":")[1])
    except (OSError, ValueError, IndexError):
        prev = None; time.sleep(iv); continue
    now = time.time(); stat = proc_stat(); setstat = agg(stat, allowed)
    if prev and prev[0] == pid:
        cores = (ticks - prev[1]) / CLK / (now - prev[2])
        nb, nu, ns, ni = pct(stat[-1], prev[3][-1]); sb = pct(setstat, prev[4])[0]
        with open(out, "a") as f:
            f.write(f"{now:.0f},{cores:.2f},{rss},{thr},{read_nic('rx')},{read_nic('tx')},{len(allowed)},"
                    f"{nb:.1f},{nu:.1f},{ns:.1f},{ni:.1f},{sb:.1f}\n")
    prev = (pid, ticks, now, stat, setstat)
    time.sleep(iv)
