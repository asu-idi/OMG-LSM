#!/usr/bin/env python3
"""ft_extract.py <cell G dir> [...] -- the recovery timeline of a fault-tolerance cell (run/ft_cell.sh).

Per cell directory (.../migration_mechanism_<tag>_<N>/G5) it reads
  ft/mm_timeline.csv        id,event,epoch_ms,detail   (the Migration Module: STARTED/prepared/.../COMMITTED/.../DONE|ABORTED)
  ft/migcoord.log           [ft-crash] point=... (MM crash); [ft] t3 mm main / t6 log_read / t7 recovery_done (each MM start)
  ft/*ftsup_<role>.log      [ftsup <epoch>] <role> t1 exit #n rc= / t2 launch #n   (the restart loop: crash seen, relaunch)
  srv_s<i>.log              [ft] t3 main / t4a db_open_begin / t4w wal_replay_begin,end / t4 db_open / t6 state_restored; [ft-crash]
  procp.log                 [ft-crash] point=om_... ; [ft] t4 om_ready epoch_ms=   (the Ownership Module)
  migphase_s<i>.csv         P5_src_drop / P7_release rows of a restarted source (steps 6-7 redone after a post-commit crash)
  ft/audit.log              [ft-audit] RESULT ...
and prints one row per migration: injection point, crashed role, outcome and the segments
  restart   = t3 - t2   process relaunched -> main()                          (reported, not drawn)
  engine    = t4 - t3   DB open minus the WAL replay (CN); registry recovery + bind (OM, from t2); 0 (MM)
  wal       = t4w_end - t4w_begin   WAL replay (CN)
  restore   = t6 - t4   migration-log read, ownership map, pins (CN); t6 - t3 log read (MM)
  migration = final - ready   undo / redo until the MM's final state (or the restarted source's step-7 row / the OM-stalled step)
Writes <G dir>/ft/ft_recovery.csv.
"""
import csv, glob, os, re, sys

POINT_LABEL = {"src_export_begin": "1", "src_after_memtable": "2", "dst_after_prepare": "3", "om_after_link": "OM3",
               "dst_after_register": "4", "mm_after_commit": "5", "src_after_drop": "6", "src_after_release": "7",
               "om_after_release": "OM7"}
FINAL = ("DONE", "ABORTED")


def read_timeline(d):
    rows = []
    p = os.path.join(d, "ft", "mm_timeline.csv")
    if os.path.exists(p):
        for r in csv.reader(open(p)):
            if len(r) >= 3 and r[2].isdigit():
                rows.append({"id": r[0], "ev": r[1], "t": int(r[2]), "detail": r[3] if len(r) > 3 else ""})
    return rows


def supervisor_events(d):
    """role -> [(epoch, 't1 exit'|'t2 launch', n)]  roles: s0, s1, om, mm"""
    ev = {}
    for f in glob.glob(os.path.join(d, "ft", "*ftsup_*.log")):
        for line in open(f, errors="replace"):
            m = re.search(r"\[ftsup (\d+)\] (\S+) (t1 exit|t2 launch) #(\d+)", line)
            if m:
                ev.setdefault(m.group(2), []).append((int(m.group(1)), m.group(3), int(m.group(4))))
    for v in ev.values():
        v.sort()
    return ev


def crash_points(d):
    """role -> [point, ...] in log order (the role's own stderr)"""
    out = {}
    files = [(re.search(r"srv_(s\d+)\.log", f).group(1), f) for f in sorted(glob.glob(os.path.join(d, "srv_s*.log")))]
    files += [("mm", os.path.join(d, "ft", "migcoord.log")), ("om", os.path.join(d, "procp.log"))]
    for role, f in files:
        if not os.path.exists(f):
            continue
        for line in open(f, errors="replace"):
            m = re.search(r"\[ft-crash\] point=(\S+) pid=(\d+)", line)
            if m:
                out.setdefault(role, []).append(m.group(1))
    return out


def server_starts(d):
    """role -> [{t3, t4a, t4w0, t4w1, t4, t6}] per process start"""
    out = {}
    for f in sorted(glob.glob(os.path.join(d, "srv_s*.log"))):
        role = re.search(r"srv_(s\d+)\.log", f).group(1)
        starts = []
        for line in open(f, errors="replace"):
            for key, rx in (("t3", r"\[ft\] t3 main epoch_ms=(\d+)"), ("t3h0", r"\[ft\] t3h hdfs_connect_begin epoch_ms=(\d+)"),
                            ("t3h1", r"\[ft\] t3h hdfs_connect_end epoch_ms=(\d+)"), ("t4a", r"\[ft\] t4a db_open_begin epoch_ms=(\d+)"),
                            ("t4w0", r"\[ft\] t4w wal_replay_begin epoch_ms=(\d+)"), ("t4w1", r"\[ft\] t4w wal_replay_end epoch_ms=(\d+)"),
                            ("t4", r"\[ft\] t4 db_open epoch_ms=(\d+)"), ("t6", r"\[ft\] t6 state_restored epoch_ms=(\d+)")):
                m = re.search(rx, line)
                if m:
                    if key == "t3":
                        starts.append({"t3": int(m.group(1))})
                    elif starts:
                        starts[-1][key] = int(m.group(1))
        out[role] = starts
    return out


def mm_starts(d):
    starts = []
    p = os.path.join(d, "ft", "migcoord.log")
    if os.path.exists(p):
        for line in open(p, errors="replace"):
            for key, rx in (("t3", r"\[ft\] t3 mm main epoch_ms=(\d+)"), ("t5", r"\[ft\] t5 hdfs_connected epoch_ms=(\d+)"),
                            ("t6", r"\[ft\] t6 log_read epoch_ms=(\d+)"), ("t7", r"\[ft\] t7 recovery_done epoch_ms=(\d+)")):
                m = re.search(rx, line)
                if m:
                    if key == "t3":
                        starts.append({"t3": int(m.group(1))})
                    elif starts:
                        starts[-1][key] = int(m.group(1))
    return starts


def om_ready(d):
    out = []
    p = os.path.join(d, "procp.log")
    if os.path.exists(p):
        for line in open(p, errors="replace"):
            m = re.search(r"\[ft\] t4 om_ready epoch_ms=(\d+)", line)
            if m:
                out.append(int(m.group(1)))
    return out


def migphase_rows(d):
    """[(epoch_ms, shard, phase)] for the source-side steps 6/7"""
    rows = []
    for f in glob.glob(os.path.join(d, "migphase_s*.csv")):
        for r in csv.reader(open(f)):
            if len(r) >= 5 and r[0].isdigit() and r[4] in ("P5_src_drop", "P7_release"):
                rows.append((int(r[0]), r[1], r[4]))
    rows.sort()
    return rows


def first_after(seq, t, key=lambda x: x):
    for x in seq:
        if key(x) >= t:
            return x
    return None


def main():
    for d in sys.argv[1:]:
        tl = read_timeline(d)
        sup = supervisor_events(d)
        pts = crash_points(d)
        srv = server_starts(d)
        mms = mm_starts(d)
        omr = om_ready(d)
        mph = migphase_rows(d)
        audit = ""
        ap = os.path.join(d, "ft", "audit.log")
        if os.path.exists(ap):
            for line in open(ap, errors="replace"):
                if "RESULT" in line:
                    audit = line.strip()
        print(f"== {d}")
        print(f"   timeline rows={len(tl)} supervisor roles={sorted(sup)} crash points={{{', '.join(f'{k}:{len(v)}' for k, v in pts.items())}}} "
              f"server starts={{{', '.join(f'{k}:{len(v)}' for k, v in srv.items())}}} mm starts={len(mms)} om_ready={len(omr)}")
        if audit:
            print("   " + audit)
        ids = []
        for r in tl:
            if r["id"] not in ids:
                ids.append(r["id"])
        used = {}   # role -> number of crashes consumed (to pair crash points with supervisor exits in order)
        rows = []
        for k, mid in enumerate(ids, 1):
            evs = {}
            for r in tl:
                if r["id"] == mid:
                    evs.setdefault(r["ev"], r["t"])
            t_start = evs.get("STARTED")
            nxt = min([r["t"] for r in tl if r["ev"] == "STARTED" and r["t"] > (t_start or 0)] or [10**18])
            final_ev = "DONE" if "DONE" in evs else ("ABORTED" if "ABORTED" in evs else "?")
            t_final = evs.get("DONE") or evs.get("ABORTED")
            # the crash of this migration = the first supervisor exit between its STARTED and the next STARTED
            crash = None
            for role, lst in sup.items():
                relaunched = {nn for (t, kind, nn) in lst if kind == "t2 launch"}
                for (t, kind, n) in lst:
                    # an exit the loop did not relaunch (stop file at the cell end) is not an injected crash
                    if kind == "t1 exit" and (n + 1) in relaunched and t_start and t_start <= t < nxt and (crash is None or t < crash[0]):
                        crash = (t, role, n)
            row = {"k": k, "id": mid, "outcome": final_ev, "point": "", "label": "", "role": "", "t1_crash": "", "t2_launch": "",
                   "t3_main": "", "t4_db_open": "", "t6_ready": "", "t_final": t_final or "",
                   "restart_s": "", "init_s": "", "storage_s": "", "open_s": "", "wal_s": "", "restore_s": "", "migration_s": "", "total_s": ""}
            if crash:
                t1, role, n = crash
                i = used.get(role, 0); used[role] = i + 1
                point = (pts.get(role) or [""] * (i + 1))[i] if i < len(pts.get(role, [])) else ""
                row.update({"role": role, "point": point, "label": POINT_LABEL.get(point, point), "t1_crash": t1})
                t2 = next((t for (t, kind, nn) in sup[role] if kind == "t2 launch" and nn == n + 1), None)
                row["t2_launch"] = t2 or ""
                seg = lambda a, b: round((b - a) / 1000.0, 3) if a is not None and b is not None else ""
                if role.startswith("s"):
                    st = first_after(srv.get(role, []), t1, key=lambda x: x["t3"])
                    if st:
                        t3, t4a, t4, t6 = st.get("t3"), st.get("t4a"), st.get("t4"), st.get("t6")
                        # init = main -> DB open begin (flags, JVM/HDFS client, RDMA, memory pools); open = DB::Open minus the WAL
                        # replay (CURRENT/MANIFEST, ownership references, the recovery flush of the replayed memtable)
                        # storage open = the HDFS client connect (JVM start + NameNode handshake), stamped by the engine (t3h); it sits
                        # inside init or inside DB open depending on when the first HDFS access happens -> subtracted from that window
                        sto = (st["t3h1"] - st["t3h0"]) / 1000.0 if "t3h0" in st and "t3h1" in st else 0.0
                        in_init = ("t3h1" in st) and t4a and st["t3h1"] <= t4a
                        init = round((t4a - t3) / 1000.0 - (sto if in_init else 0.0), 3) if t3 and t4a else 0.0
                        wal = (st["t4w1"] - st["t4w0"]) / 1000.0 if "t4w0" in st and "t4w1" in st else 0.0
                        ready = t6
                        # steps 6-7 redone by the restarted source: the last P5_src_drop / P7_release row after its start
                        redo = [t for (t, sh, ph) in mph if sh == role[1:] and t3 and t3 <= t < nxt]
                        end = max([x for x in (t_final, max(redo) if redo else None) if x is not None] or [None]) if (t_final or redo) else None
                        if end is not None and ready and end < ready: end = None   # the migration was final before the restart (step 7): no redo
                        row.update({"t3_main": t3, "t4_db_open": t4 or "", "t6_ready": t6 or "",
                                    "restart_s": seg(t2, t3), "init_s": init, "storage_s": round(sto, 3),
                                    "open_s": round((t4 - (t4a or t3)) / 1000.0 - wal - (0.0 if in_init else sto), 3) if t3 and t4 else "",
                                    "wal_s": round(wal, 3), "restore_s": seg(t4, t6),
                                    "migration_s": max(0.0, (end - ready) / 1000.0) if ready and end else 0.0,
                                    "total_s": seg(t3, end) if end else seg(t3, ready)})
                elif role == "mm":
                    st = first_after(mms, t1, key=lambda x: x["t3"])
                    if st:
                        t3, t5, t6, t7 = st.get("t3"), st.get("t5"), st.get("t6"), st.get("t7")
                        end = t_final if t_final and t7 and t_final >= t7 else t7
                        # engine = process start + HDFS client connect (t3->t5, like a CN's DB open); restore = the log read (t5->t6)
                        row.update({"t3_main": t3, "t6_ready": t6 or "", "restart_s": seg(t2, t3), "init_s": 0.0, "storage_s": seg(t3, t5) if t5 else 0.0, "open_s": 0.0, "wal_s": 0.0,
                                    "restore_s": seg(t5, t6) if t5 else seg(t3, t6), "migration_s": seg(t6, end), "total_s": seg(t3, end)})
                elif role == "om":
                    rd = first_after(omr, t1)
                    if rd:
                        # the stalled step: the first MM mark after the OM is back, or the source's step-7 row
                        marks = sorted(r["t"] for r in tl if r["id"] == mid and r["t"] >= rd)
                        p7 = [t for (t, sh, ph) in mph if ph == "P7_release" and t >= rd]
                        end = min([x for x in (marks[0] if marks else None, p7[0] if p7 else None) if x is not None] or [None]) if (marks or p7) else None
                        # no stalled step after the OM is back (the migration had completed; a failed release is retried later) -> 0
                        row.update({"t3_main": "", "t6_ready": rd, "restart_s": "", "init_s": seg(t2, rd), "storage_s": 0.0, "open_s": 0.0, "wal_s": 0.0, "restore_s": 0.0,
                                    "migration_s": seg(rd, end) if end else 0.0, "total_s": seg(t2, end) if end else seg(t2, rd)})
            rows.append(row)
            print("   #{k} {label:4s} {role:3s} {outcome:8s} restart={restart_s} init={init_s} storage={storage_s} open={open_s} wal={wal_s} logread={restore_s} "
                  "undo/redo={migration_s} total={total_s}".format(**row))
        out = os.path.join(d, "ft", "ft_recovery.csv")
        if rows:
            os.makedirs(os.path.dirname(out), exist_ok=True)
            with open(out, "w", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
            print(f"   -> {out}")


if __name__ == "__main__":
    main()
