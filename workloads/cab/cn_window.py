#!/usr/bin/env python3
"""CN resource summary of one run over the driver-time window: per CN host, mean/max mysqld CPU cores,
node CPU busy % (if the sampler recorded it), RSS, NIC rx MB/s. Window = [t0_epoch + win_lo, t0_epoch + win_hi)
with t0_epoch from the driver's args.json. Tolerates the old 6-column sampler schema (no node_* columns).
usage: cn_window.py <ramp_dir> [win_lo win_hi]   (defaults: the run's own window from args.json)"""
import csv, json, os, sys, glob


def stats(rows, key):
    v = [float(r[key]) for r in rows if r.get(key) not in (None, "", "nan")]
    return (sum(v) / len(v), max(v)) if v else (float("nan"), float("nan"))


def main():
    d = sys.argv[1]
    a = json.load(open(os.path.join(d, "args.json")))
    lo = float(sys.argv[2]) if len(sys.argv) > 2 else float(a.get("win_lo", 0))
    hi = float(sys.argv[3]) if len(sys.argv) > 3 else float(a.get("win_hi", 1e18))
    t0 = float(a["t0_epoch"])
    for f in sorted(glob.glob(os.path.join(d, "cn_*.csv"))):
        host = os.path.basename(f)[3:-4]
        rows = list(csv.DictReader(open(f)))
        win = [r for r in rows if lo <= float(r["t_epoch"]) - t0 < hi]
        if len(win) < 2:
            print(f"  CN {host}: no sampler rows in window [{lo:.0f},{hi:.0f})"); continue
        cores_m, cores_x = stats(win, "cpu_cores")
        rss_m, rss_x = stats(win, "rss_mb")
        rx = (float(win[-1]["rx_bytes"]) - float(win[0]["rx_bytes"])) / (float(win[-1]["t_epoch"]) - float(win[0]["t_epoch"])) / 1e6
        line = f"  CN {host} window [{lo:.0f},{hi:.0f}): mysqld {cores_m:.1f} cores mean / {cores_x:.1f} max"
        if "ncpu_allowed" in win[0]:
            n = float(win[-1]["ncpu_allowed"]); line += f" of {n:.0f} allowed = {100 * cores_m / n:.0f}% util"
        if "node_busy_pct" in win[0]:
            b_m, b_x = stats(win, "node_busy_pct"); u_m, _ = stats(win, "node_user_pct"); s_m, _ = stats(win, "node_sys_pct")
            line += f" | node busy {b_m:.1f}% mean / {b_x:.1f}% max (user {u_m:.1f}, sys+irq {s_m:.1f})"
        line += f" | rss {rss_m / 1024:.1f} GB (max {rss_x / 1024:.1f}) | NIC rx {rx:.0f} MB/s"
        print(line)


if __name__ == "__main__":
    main()
