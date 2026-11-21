#!/usr/bin/env python3
"""Replay CAB query streams over TCP against MyRocks CNs (runs on the driver, 71).

Open loop with CAB's own arrival times: a query at CAB stream time t is scheduled at
(t - from_s) / speed driver seconds after t0 (= replay start, x = 0 of every time axis). The run
lasts --run_s driver seconds; when speed * run_s exceeds one CAB hour the stream is replayed again
(lap L adds L * --lap_s stream seconds), so every speed gets the same driver-time window.
Each tenant (= CAB stream query_stream_<dbid>.json) is served by the host it is ROUTED to (initial
route from --tenants, changed at run time through --control); its tables are <name>_<100+dbid> in
database `cab`. Arguments are the stream's, except Q11 (scale-factor argument -> loaded SF) and
Q23, whose update block is CAB's k-th block (k counted over laps, including skipped occurrences),
orders = SF * 1.5 M as in CAB.

Plans (--plan): index = MySQL's own plans (index nested-loop joins: one RocksDB Get per joined row);
scan = IGNORE INDEX on every table reference + optimizer_switch subquery_to_derived=on + (optional)
rocksdb_skip_fill_cache=1 around the query -> table scans + hash joins, as CAB's native engines run
it, and the scans do not evict the cache; auto = scan for tenants with SF >= --scan_min_sf, else
index. --index_tenants / --scan_tenants override per dbid.

Stop-and-go hooks (--control FILE, JSON, polled every 0.5 s):
  {"hold": [dbid, ...], "route": {"dbid": "host", ...}, "kill": [dbid, ...]}
  hold  : queries of these tenants that have not started yet wait (their arrival time is kept, the
          wait is in hold_s / qdelay_s / lat_s) until the dbid leaves the list
  route : queries that start after the change go to this host (the migration cutover)
  kill  : in-flight statements of these tenants are KILLed once (status held_kill), for a cutover
          that does not drain
  The driver writes --state FILE (per tenant: running, held, route) so a coordinator can drain.

Each host has its own worker pool (--max_inflight workers, one connection each). A watchdog sends
KILL QUERY to a statement that runs longer than its tenant's timeout, max(--timeout_s,
--timeout_per_sf * SF); that covers Q23's INSERT ... SELECT / DELETE, which max_execution_time does
not. At --run_s nothing new is issued; after --grace_s every query still queued or running is cut.

Write fence (--q23 commit, 2026-10-21): a source that is exporting / has handed off a tenant refuses Q23's COMMIT with
1213 (the transaction is rolled back). The driver then waits out the tenant's hold and re-runs the whole Q23 at the
tenant's current route, backing off while the route is unchanged (an aborted move's fence lapses after its grace), up to
--q23_max_tries attempts; the row keeps its arrival time, tries/retry_s record the retries, k23 the update block.
q23_blocks.csv lists every planned Q23 block (dbid, k23, [lo, hi), rotation slots): restore_orders.sh reverts them.

Outputs in --out: queries.csv (per query: sched/start/end, qdelay, hold, svc, lat, status
ok|timeout|cut|held_kill|error, host, plan, k23, tries, retry_s), q23_blocks.csv, status.csv (per host every --sample_s: running, queued,
held, Threads_running, rocksdb rates), summary.json (window-only verdicts per host and tenant),
args.json (+ t0_epoch).
usage: replay_tcp.py --tenants DBID:HOST:SF[,...] --streams DIR --out DIR --cnf FILE [options]
"""
import argparse
import csv
import json
import pathlib
import re
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait

import pymysql

TABLES = ["region", "nation", "customer", "lineitem", "orders", "partsupp", "part", "supplier"]
COUNTERS = {
    "rows_read": "rocksdb_rows_read", "get": "rocksdb_number_keys_read",
    "seek": "rocksdb_number_db_seek", "next": "rocksdb_number_db_next",
    "kv_written": "rocksdb_number_keys_written", "bc_hit": "rocksdb_block_cache_hit",
    "bc_miss": "rocksdb_block_cache_miss", "bytes_read": "rocksdb_bytes_read",
    "stall_us": "rocksdb_stall_micros",
}
QDIR = pathlib.Path(__file__).resolve().parent / "queries_mysql"
TIMEOUT_CODES = (3024, 1317)   # max_execution_time exceeded, query interrupted (KILL QUERY)
FENCE_CODES = (1213, 1180)     # [fence 2026-10-21] ER_LOCK_DEADLOCK from the write fence (1180 = a wrapped commit error)
# indexes of ddl_tenant.sql, per table: IGNORE INDEX (...) on every reference forces table scans +
# hash joins instead of MySQL's index-nested-loop plans, whose per-row Gets are HDFS round trips
# (~1.2 ms each) when the tenant's data is not in the block cache (2026-10-19)
IDX = {"region": ["PRIMARY"], "nation": ["PRIMARY", "n_rk"], "supplier": ["PRIMARY", "s_nk"],
       "customer": ["PRIMARY", "c_nk"], "part": ["PRIMARY"], "partsupp": ["PRIMARY", "ps_sk"],
       "orders": ["PRIMARY", "o_ck", "o_od"], "lineitem": ["PRIMARY", "l_pk_sk", "l_sk", "l_sd"]}
_TABLE_REF = re.compile(r":(region|nation|supplier|customer|partsupp|part|orders|lineitem)(\s+(?:n1|n2|l1|l2|l3)\b)?")
# with the hints, correlated scalar subqueries (Q2, Q17, Q20) must be decorrelated or MySQL rescans
# lineitem once per outer row ("Select #2 ... dependent" in EXPLAIN)
SCAN_PRE = ["SET SESSION optimizer_switch = 'subquery_to_derived=on'"]
SCAN_POST = ["SET SESSION optimizer_switch = 'subquery_to_derived=off'"]
FILL_PRE, FILL_POST = ["SET SESSION rocksdb_skip_fill_cache = 1"], ["SET SESSION rocksdb_skip_fill_cache = 0"]


def q23_block(order_count, k, update_count=1000):
    """Arguments of the k-th (1-based) Q23 of a tenant, per CAB's UpdateState::GenerateNext."""
    max_order_key = 1 + order_count * 4
    group_count = 1 + max_order_key // 32
    update = update_count - ((k - 1) % update_count)
    rotation = ((k - 1) // update_count) % 4
    first = (group_count * (update - 1)) // update_count
    last = (group_count * update) // update_count
    return [first * 32, last * 32, rotation * 8, (rotation + 1) * 8 - 1]


def _binds(sql, binds):
    for i in range(len(binds) - 1, -1, -1):   # $10 before $1, as CAB does
        v = binds[i]
        sql = sql.replace("$" + str(i + 1), f"'{v}'" if isinstance(v, str) else str(v))
    return sql


def fill(sql, tid, binds):
    for t in TABLES:
        sql = sql.replace(":" + t, f"{t}_{tid}")
    return _binds(sql, binds)


def fill_scan(sql, tid, binds):
    """fill() plus IGNORE INDEX (all indexes) after every table reference (alias kept)."""
    sql = _TABLE_REF.sub(lambda m: f"{m.group(1)}_{tid}{m.group(2) or ''} IGNORE INDEX ({', '.join(IDX[m.group(1)])})", sql)
    return _binds(sql, binds)


def templates():
    return {q: (QDIR / f"{q}.sql").read_text().strip() for q in range(1, 24)}


def statements(tmpl, qid, tid, sf, args, k23, q23_mode, scan=False, skip_fill=False):
    """SQL statements of one CAB query. Q23 = one transaction with index plans (a key-range
    update; DELETE takes no index hints). scan=True wraps Q1-Q22 in the scan-plan session settings."""
    if qid == 23:
        orders = int(round(float(sf) * 1500000))
        ins, dele = (fill(s.strip().rstrip(";"), tid, q23_block(orders, k23)) for s in tmpl[23].split(":split:"))
        return ["BEGIN", ins, dele, "COMMIT" if q23_mode == "commit" else "ROLLBACK"]
    args = list(args)
    if qid == 11:
        args[1] = float(sf)
    if not scan:
        return [fill(tmpl[qid], tid, args).rstrip(";")]
    q = fill_scan(tmpl[qid], tid, args).rstrip(";")
    pre, post = list(SCAN_PRE), list(SCAN_POST)
    if skip_fill:
        pre, post = pre + FILL_PRE, FILL_POST + post
    return pre + [q] + post


def tenant_timeout(a, sf):
    return max(float(a.timeout_s), float(a.timeout_per_sf) * float(sf))


def connect(host, cnf, read_timeout, session_sql=()):
    c = pymysql.connect(host=host, database="cab", read_default_file=cnf, autocommit=True,
                        connect_timeout=30, read_timeout=read_timeout, write_timeout=120)
    if session_sql:
        with c.cursor() as cur:
            for s in session_sql:
                cur.execute(s)
    return c


def session_sql_for(a):
    jb = int(getattr(a, "join_buffer_mb", 0) or 0)
    return [f"SET SESSION join_buffer_size = {jb * 1048576}"] if jb > 0 else []


class Killer:
    """KILL QUERY for statements that overrun, through one side connection per host.

    run_stmts() registers (host, connection id) -> token before executing and clears it after,
    both under the host's lock; kill() checks the token under the same lock and sends KILL QUERY
    while still holding it, so a kill can never land on a later statement of that connection.
    """

    def __init__(self, cnf):
        self.cnf = cnf
        self.locks, self.side, self.active, self.reason = {}, {}, {}, {}
        self.glock = threading.Lock()

    def lock(self, host):
        with self.glock:
            self.active.setdefault(host, {})
            return self.locks.setdefault(host, threading.Lock())

    def register(self, host, cid, token):
        with self.lock(host):
            self.active[host][cid] = token

    def clear(self, host, cid, token):
        with self.lock(host):
            if self.active[host].get(cid) is token:
                del self.active[host][cid]
            return self.reason.pop(token, None)

    def kill(self, host, cid, token, why):
        with self.lock(host):
            if self.active[host].get(cid) is not token:
                return
            self.reason[token] = why
            for attempt in (1, 2):
                try:
                    if host not in self.side:
                        self.side[host] = connect(host, self.cnf, 60)
                    with self.side[host].cursor() as cur:
                        cur.execute(f"KILL QUERY {int(cid)}")
                    return
                except Exception:
                    self.side.pop(host, None)

    def kill_where(self, why, pred):
        """Kill every active statement whose token satisfies pred(token)."""
        with self.glock:
            hosts = list(self.locks)
        items = []
        for h in hosts:
            with self.lock(h):
                items += [(h, cid, t) for cid, t in self.active[h].items() if pred(t)]
        for host, cid, token in items:
            self.kill(host, cid, token, why)

    def kill_all(self, why):
        self.kill_where(why, lambda t: True)


class Token:
    __slots__ = ("dbid",)

    def __init__(self, dbid):
        self.dbid = dbid


def run_stmts(conn, cid, host, stmts, timeout, killer, token, info=None):
    """Execute one query's statements; returns (status, rows, err). info (dict): gets the MySQL error code ("code")
    and the failing statement's index ("stmt") of a failed query."""
    killer.register(host, cid, token)
    timer = threading.Timer(timeout, killer.kill, args=(host, cid, token, "timeout"))
    timer.daemon = True
    timer.start()
    st, rows, err = "ok", 0, ""
    i = -1
    try:
        with conn.cursor() as cur:
            for i, s in enumerate(stmts):
                n = cur.execute(s)
                head = s.lstrip()[:6].upper()
                if head.startswith(("SELECT", "WITH")):
                    rows = len(cur.fetchall())
                elif head.startswith(("INSERT", "DELETE")):
                    rows += n
    except Exception as e:  # pymysql errors and socket errors alike
        code = e.args[0] if getattr(e, "args", None) else None
        st, err = ("timeout" if code in TIMEOUT_CODES else "error"), str(e)[:200]
        if info is not None:
            info["code"], info["stmt"] = code, i
    finally:
        timer.cancel()
        why = killer.clear(host, cid, token)
    if st != "ok" and why:
        st = why          # killed by the watchdog (timeout), the cutover (held_kill) or the end-of-run cut
    return st, rows, err


def load_base(path):
    """base.csv from calib_tcp.py -> {(host, dbid, qid): s} plus a host-free {(dbid, qid): s} fallback."""
    base = {}
    if path:
        for r in csv.DictReader(open(path)):
            if r.get("base_s") not in (None, "", "nan"):
                s = float(r["base_s"])
                base[(r.get("host", ""), int(r["dbid"]), int(r["qid"]))] = s
                base.setdefault((int(r["dbid"]), int(r["qid"])), s)
    return base


def base_of(base, r):
    k = (int(r["dbid"]), int(r["qid"]))
    return base.get((r["host"],) + k, base.get(k))


def plan_for(a, dbid, sf):
    """Plan mode of a tenant; tolerant of partial option objects (calib_tcp, tests)."""
    if dbid in getattr(a, "index_set", set()):
        return "index"
    if dbid in getattr(a, "scan_set", set()):
        return "scan"
    mode = getattr(a, "plan", "auto")
    if mode == "auto":
        return "scan" if float(sf) >= getattr(a, "scan_min_sf", 2.0) else "index"
    return mode


def build_plan(a):
    tmpl = templates()
    plan, route = [], {}
    for spec in a.tenants.split(","):
        dbid, host, sf = spec.split(":")
        dbid, tid = int(dbid), 100 + int(dbid)
        route[dbid] = host
        tmo = tenant_timeout(a, sf)
        mode = plan_for(a, dbid, sf)
        stream = json.loads((pathlib.Path(a.streams) / f"query_stream_{dbid}.json").read_text())
        k23, lap = 0, 0
        while (lap * a.lap_s - a.from_s) / a.speed < a.run_s:
            for q in stream["queries"]:
                qid = q["query_id"]
                if qid == 23:
                    k23 += 1          # every occurrence counts, replayed or not
                t = lap * a.lap_s + q["start"] / 1000.0 - a.from_s
                sched = t / a.speed
                if t < 0 or sched >= a.run_s:
                    continue
                if qid == 23 and a.q23 == "skip":
                    continue
                plan.append({"dbid": dbid, "tid": tid, "sf": sf, "qid": qid, "lap": lap, "sched": sched,
                             "tmo": tmo, "plan": mode, "k23": k23 if qid == 23 else "",
                             "stmts": statements(tmpl, qid, tid, sf, q["arguments"], k23, a.q23,
                                                 scan=(mode == "scan"), skip_fill=bool(getattr(a, "scan_skip_fill_cache", 1)))})
            lap += 1
    plan.sort(key=lambda r: r["sched"])
    return plan, route


class Control(threading.Thread):
    """Polls --control (hold / route / kill) and writes --state."""

    def __init__(self, a, route, state, lock, cond, killer, t0):
        super().__init__(daemon=True)
        self.a, self.route, self.state, self.lock, self.cond, self.killer, self.t0 = a, route, state, lock, cond, killer, t0
        self.hold, self.killed_once, self.stop = set(), set(), threading.Event()
        self.log = []

    def apply(self, doc):
        hold = set(int(x) for x in doc.get("hold", []))
        route = {int(k): v for k, v in doc.get("route", {}).items()}
        kill = set(int(x) for x in doc.get("kill", []))
        now = time.monotonic() - self.t0
        with self.lock:
            changed = []
            if hold != self.hold:
                changed.append(f"hold={sorted(hold)}")
                self.hold = hold
                self.cond.notify_all()
            for d, h in route.items():
                if self.route.get(d) != h:
                    changed.append(f"route[{d}]={h}")
                    self.route[d] = h
            fresh_kill = kill - self.killed_once
            self.killed_once |= kill
        if fresh_kill:
            changed.append(f"kill={sorted(fresh_kill)}")
            self.killer.kill_where("held_kill", lambda t: t.dbid in fresh_kill)
        if changed:
            self.log.append({"t_s": round(now, 3), "change": changed})

    def run(self):
        last = None
        while not self.stop.wait(0.5):
            if self.a.control:
                try:
                    txt = pathlib.Path(self.a.control).read_text()
                    if txt != last:
                        last = txt
                        self.apply(json.loads(txt) if txt.strip() else {})
                except FileNotFoundError:
                    pass
                except Exception as e:
                    self.log.append({"t_s": round(time.monotonic() - self.t0, 3), "error": str(e)[:120]})
            if self.a.state:
                with self.lock:
                    doc = {"t_s": round(time.monotonic() - self.t0, 1), "hold": sorted(self.hold),
                           "route": {str(k): v for k, v in self.route.items()},
                           "running": {str(k): v for k, v in self.state["t_running"].items() if v},
                           "held": {str(k): v for k, v in self.state["t_held"].items() if v}}
                tmp = pathlib.Path(self.a.state + ".tmp")
                tmp.write_text(json.dumps(doc))
                tmp.replace(self.a.state)


class Status(threading.Thread):
    """Per-host server counters every sample_s; never dies on a failed connect or query."""

    def __init__(self, hosts, a, out, t0, state, lock):
        super().__init__(daemon=True)
        self.hosts, self.a, self.out, self.t0, self.state, self.lock = sorted(hosts), a, out, t0, state, lock
        self.stop = threading.Event()

    @staticmethod
    def snap(c):
        with c.cursor() as cur:
            cur.execute("SHOW GLOBAL STATUS WHERE Variable_name LIKE 'rocksdb%' OR Variable_name='Threads_running'")
            return {k: int(v) for k, v in cur.fetchall() if str(v).isdigit()}

    def run(self):
        conns, prev = {}, {}
        with open(self.out / "status.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["t_s", "host", "running", "queued", "held", "done", "threads_running"] + list(COUNTERS))
            f.flush()
            while True:
                for h in self.hosts:
                    try:
                        if h not in conns:
                            conns[h] = connect(h, self.a.cnf, 60)
                        s, now = self.snap(conns[h]), time.monotonic()
                    except Exception:
                        conns.pop(h, None)
                        continue
                    with self.lock:
                        run = self.state["running"].get(h, 0)
                        queued = self.state["submitted"].get(h, 0) - self.state["started"].get(h, 0)
                        held = self.state["held"].get(h, 0)
                        done = self.state["done"].get(h, 0)
                    if h in prev:
                        p, pt = prev[h]
                        dt = max(1e-6, now - pt)
                        w.writerow([f"{now - self.t0:.1f}", h, run, queued, held, done, s.get("Threads_running", 0)]
                                   + [f"{(s.get(v, 0) - p.get(v, 0)) / dt:.1f}" for v in COUNTERS.values()])
                        f.flush()
                    prev[h] = (s, now)
                if self.stop.wait(self.a.sample_s):
                    return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tenants", required=True)
    ap.add_argument("--streams", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--cnf", required=True)
    ap.add_argument("--hosts", default="", help="extra hosts to open pools for (migration destinations)")
    ap.add_argument("--speed", type=float, default=1.0)
    ap.add_argument("--run_s", type=float, default=1800.0)
    ap.add_argument("--win_lo", type=float, default=900.0)
    ap.add_argument("--win_hi", type=float, default=1800.0)
    ap.add_argument("--grace_s", type=float, default=300.0)
    ap.add_argument("--from_s", type=float, default=0.0)
    ap.add_argument("--lap_s", type=float, default=3600.0)
    ap.add_argument("--q23", choices=["commit", "rollback", "skip"], default="commit")
    ap.add_argument("--q23_max_tries", type=int, default=40, help="[fence] attempts of a Q23 whose COMMIT is refused")
    ap.add_argument("--plan", choices=["index", "scan", "auto"], default="auto")
    ap.add_argument("--scan_min_sf", type=float, default=2.0)
    ap.add_argument("--index_tenants", default="")
    ap.add_argument("--scan_tenants", default="")
    ap.add_argument("--scan_skip_fill_cache", type=int, default=1)
    ap.add_argument("--join_buffer_mb", type=int, default=0)
    ap.add_argument("--timeout_s", type=float, default=900.0)
    ap.add_argument("--timeout_per_sf", type=float, default=120.0)
    ap.add_argument("--max_inflight", type=int, default=256)
    ap.add_argument("--sample_s", type=float, default=5.0)
    ap.add_argument("--base", default="")
    ap.add_argument("--control", default="")
    ap.add_argument("--state", default="")
    ap.add_argument("--plan_only", action="store_true", help="write q23_blocks.csv (+ args.json) for these arguments and exit")
    a = ap.parse_args()
    a.index_set = {int(x) for x in a.index_tenants.split(",") if x}
    a.scan_set = {int(x) for x in a.scan_tenants.split(",") if x}

    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    plan, route = build_plan(a)
    hosts = sorted(set(route.values()) | {h for h in a.hosts.split(",") if h})
    read_timeout = int(max(r["tmo"] for r in plan) + 300) if plan else 600
    session_sql = session_sql_for(a)
    killer = Killer(a.cnf)
    lock = threading.Lock()
    cond = threading.Condition(lock)
    state = {k: {h: 0 for h in hosts} for k in ("submitted", "started", "running", "held", "done", "max_running")}
    state["t_running"], state["t_held"] = {}, {}
    state["cutting"] = False
    state["fence_refusals"] = 0
    local = threading.local()

    qf = open(out / "queries.csv", "w", newline="")
    qw = csv.writer(qf)
    qw.writerow(["dbid", "tid", "host", "sf", "qid", "lap", "plan", "sched_s", "start_s", "end_s", "qdelay_s",
                 "hold_s", "svc_s", "lat_s", "status", "rows", "err", "k23", "tries", "retry_s"])
    with open(out / "q23_blocks.csv", "w", newline="") as bf:   # every planned Q23 block (restore_orders.sh input)
        bw = csv.writer(bf)
        bw.writerow(["dbid", "tid", "sf", "k23", "lo", "hi", "slot_lo", "slot_hi", "sched_s"])
        for r in plan:
            if r["qid"] == 23:
                lo, hi, s_lo, s_hi = q23_block(int(round(float(r["sf"]) * 1500000)), r["k23"])
                bw.writerow([r["dbid"], r["tid"], r["sf"], r["k23"], lo, hi, s_lo, s_hi, f"{r['sched']:.3f}"])

    if a.plan_only:   # [fence 2026-10-21] the Q23 blocks a run with these arguments touches (restore_orders.py baseline)
        (out / "args.json").write_text(json.dumps(dict(vars(a), queries_planned=len(plan), index_set=sorted(a.index_set),
                                                       scan_set=sorted(a.scan_set)), indent=1))
        qf.close()
        (out / "queries.csv").unlink()
        print(f"plan_only: {len(plan)} queries, {sum(r['qid'] == 23 for r in plan)} Q23 -> {out / 'q23_blocks.csv'}")
        return
    t0 = time.monotonic()
    t0_epoch = time.time()
    meta = dict(vars(a), t0_epoch=t0_epoch, queries_planned=len(plan), hosts=hosts, read_timeout=read_timeout,
                plans={str(d): plan_for(a, d, next(r["sf"] for r in plan if r["dbid"] == d)) for d in sorted(route) if any(r["dbid"] == d for r in plan)},
                index_set=sorted(a.index_set), scan_set=sorted(a.scan_set))
    (out / "args.json").write_text(json.dumps(meta, indent=1))
    control = Control(a, route, state, lock, cond, killer, t0)
    control.start()
    sampler = Status(hosts, a, out, t0, state, lock)
    sampler.start()

    def record(r, host, start, end, hold_s, st, rows, err, tries=1, retry_s=0.0):
        with lock:
            state["done"][host] = state["done"].get(host, 0) + 1
            qw.writerow([r["dbid"], r["tid"], host, r["sf"], r["qid"], r["lap"], r["plan"], f"{r['sched']:.3f}",
                         f"{start:.3f}", f"{end:.3f}", f"{start - r['sched']:.3f}", f"{hold_s:.3f}",
                         f"{end - start:.3f}", f"{end - r['sched']:.3f}", st, rows, err, r.get("k23", ""), tries,
                         f"{retry_s:.3f}"])
            qf.flush()

    def run_one(r, pool_host, enter=None):
        d = r["dbid"]
        enter = (time.monotonic() - t0) if enter is None else enter   # deferred queries keep their arrival time
        with lock:
            state["started"][pool_host] += 1
            # stop-and-go hold: wait here (arrival time kept) until the tenant is released or the run is cut
            held = d in control.hold and not state["cutting"]
            if held:
                state["held"][pool_host] += 1
                state["t_held"][d] = state["t_held"].get(d, 0) + 1
                while d in control.hold and not state["cutting"]:
                    cond.wait(0.5)
                state["held"][pool_host] -= 1
                state["t_held"][d] -= 1
            host = control.route.get(d, pool_host)
            cut = state["cutting"]
            if not cut:
                state["running"][host] = state["running"].get(host, 0) + 1
                state["max_running"][host] = max(state["max_running"].get(host, 0), state["running"][host])
                state["t_running"][d] = state["t_running"].get(d, 0) + 1
        start = time.monotonic() - t0
        hold_s = start - enter
        if cut:
            record(r, host, start, start, hold_s, "cut", 0, "not started before the end-of-run cut")
            return
        conns = getattr(local, "conns", None)
        if conns is None:
            conns = local.conns = {}
        tries, retry_s, released = 1, 0.0, False
        while True:
            info = {}
            try:
                if host not in conns:
                    c = connect(host, a.cnf, read_timeout, session_sql)
                    conns[host] = (c, c.thread_id())
                c, cid = conns[host]
                st, rows, err = run_stmts(c, cid, host, r["stmts"], r["tmo"], killer, Token(d), info)
                if st != "ok":
                    # a killed Q23 leaves its transaction open on this session, and the next BEGIN would
                    # implicitly COMMIT the half-done INSERT: drop the session (the server rolls back)
                    try:
                        c.close()
                    except Exception:
                        pass
                    conns.pop(host, None)
            except Exception as e:
                st, rows, err = "error", 0, f"connect: {str(e)[:180]}"
                conns.pop(host, None)
            if not (r["qid"] == 23 and st == "error" and info.get("code") in FENCE_CODES and tries < a.q23_max_tries):
                break
            # [fence 2026-10-21] the source's write fence refused the COMMIT (the tenant is being exported or was handed
            # off); the server rolled the transaction back. Wait out the tenant's hold, then re-run the whole Q23 at the
            # tenant's current route; back off while the route is unchanged (an aborted move's fence lapses after its
            # grace). The arrival time is kept: the wait is in lat_s, and in retry_s.
            tr0 = time.monotonic()
            with lock:
                state["running"][host] -= 1
                state["t_running"][d] -= 1
                state["fence_refusals"] += 1
                if d in control.hold and not state["cutting"]:
                    state["held"][pool_host] += 1
                    state["t_held"][d] = state["t_held"].get(d, 0) + 1
                    while d in control.hold and not state["cutting"]:
                        cond.wait(0.5)
                    state["held"][pool_host] -= 1
                    state["t_held"][d] -= 1
                new_host = control.route.get(d, pool_host)
                released = state["cutting"]
                if not released:
                    state["running"][new_host] = state["running"].get(new_host, 0) + 1
                    state["max_running"][new_host] = max(state["max_running"].get(new_host, 0), state["running"][new_host])
                    state["t_running"][d] = state["t_running"].get(d, 0) + 1
            if released:   # the end-of-run cut came while the retry waited
                st, err = "cut", f"fence retry {tries} not restarted before the end-of-run cut; {err}"[:200]
                break
            if new_host == host:
                time.sleep(min(2.0, 0.25 * 2 ** (tries - 1)))
            host = new_host
            retry_s += time.monotonic() - tr0
            tries += 1
        end = time.monotonic() - t0
        if not released:
            with lock:
                state["running"][host] -= 1
                state["t_running"][d] -= 1
        record(r, host, start, end, hold_s, st, rows, err, tries, retry_s)

    pools = {h: ThreadPoolExecutor(max_workers=a.max_inflight, thread_name_prefix=f"w{h}") for h in hosts}
    futs = []
    # [2026-10-20] A stop-and-go hold must not occupy a worker. A query whose tenant is on hold when it ARRIVES is
    # parked here with its arrival time and handed to the pool of its (possibly new) host once the hold is lifted.
    # Until now a held query sat inside one of the --max_inflight workers of its arrival host for the whole hold,
    # which at 4x (a) starved the staying tenants on the source (1,571 queued on 53 behind ~256 parked workers) and
    # (b) released up to two pools' worth of queries onto the destination at the flip (1,644 connection refusals on
    # 54, 22:00 MST). The in-worker wait in run_one() stays as a fallback for a hold that starts after submission.
    deferred = []   # [(r, arrival_s, host_at_arrival)]

    def submit(r, enter=None):
        with lock:
            h = control.route.get(r["dbid"])
            state["submitted"][h] = state["submitted"].get(h, 0) + 1
        futs.append(pools[h].submit(run_one, r, h, enter))

    def release_deferred():
        if not deferred:
            return
        keep = []
        for r, enter, h0 in deferred:
            if r["dbid"] in control.hold and not state["cutting"]:
                keep.append((r, enter, h0))
                continue
            with lock:
                state["held"][h0] -= 1
                state["t_held"][r["dbid"]] -= 1
            submit(r, enter)
        deferred[:] = keep

    for r in plan:
        delay = r["sched"] - (time.monotonic() - t0)
        if delay > 0:
            time.sleep(delay)
        release_deferred()
        if r["dbid"] in control.hold and not state["cutting"]:
            with lock:
                h0 = control.route.get(r["dbid"])
                state["held"][h0] += 1
                state["t_held"][r["dbid"]] = state["t_held"].get(r["dbid"], 0) + 1
            deferred.append((r, time.monotonic() - t0, h0))
            continue
        submit(r)

    deadline = t0 + a.run_s + a.grace_s
    while deferred and time.monotonic() < deadline:   # arrivals are over; keep releasing parked queries until the cut
        release_deferred()
        time.sleep(0.5)
    wait(futs, timeout=max(0.0, deadline - time.monotonic()))
    with lock:
        state["cutting"] = True
        cond.notify_all()
    release_deferred()   # anything still parked is submitted now and recorded as "cut" by run_one()
    while not all(f.done() for f in futs):   # a worker that registered after a sweep is caught by the next
        killer.kill_all("cut")
        wait(futs, timeout=5)
    for p in pools.values():
        p.shutdown(wait=True)
    wall = time.monotonic() - t0
    control.stop.set()
    sampler.stop.set()
    sampler.join(timeout=30)
    qf.close()
    (out / "control_log.json").write_text(json.dumps(control.log, indent=1))
    summarize(out, wall, a, state["max_running"])


# ---------------------------------------------------------------- summary / verdict
def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 3) if xs else None


def outstanding_mean(rs, lo, hi):
    """Time-averaged number of outstanding queries (sched <= t < end) over [lo, hi)."""
    if hi <= lo:
        return 0.0
    tot = 0.0
    for r in rs:
        s, e = float(r["sched_s"]), float(r["end_s"])
        tot += max(0.0, min(e, hi) - max(s, lo))
    return tot / (hi - lo)


def verdict(rs, win_lo, win_hi, base=None, over_slowdown=3.0, loaded_slowdown=1.5):
    """Load verdict for one host/tenant from its query rows. Returns (verdict, metrics dict).

    Window = queries SCHEDULED in [win_lo, win_hi) driver seconds (fixed in driver time at every speed).
    backlog: time-averaged outstanding queries in the last third of the window minus the first third;
             growing = > max(5, 50 % of the first third), i.e. arrivals outpace completions.
    slowdown: lat / base_s per query (lat = end - sched; a timed-out or cut query contributes a lower
             bound), needs --base. Median >= over_slowdown -> OVER, >= loaded_slowdown -> LOADED.
    timeouts: the watchdog sheds overload by killing queries, which keeps the backlog flat, so more
             than 1 % of the window's queries timing out is OVER on its own.
    INVALID: any status=error. Completed = status ok only.
    """
    base = base or {}
    W = win_hi - win_lo
    win = [r for r in rs if win_lo <= float(r["sched_s"]) < win_hi]
    errors = sum(r["status"] == "error" for r in rs)
    ok_done = sum(1 for r in rs if r["status"] == "ok" and win_lo <= float(r["end_s"]) < win_hi)
    third = W / 3.0
    b1 = outstanding_mean(rs, win_lo, win_lo + third)
    b3 = outstanding_mean(rs, win_hi - third, win_hi)
    growing = (b3 - b1) > max(5.0, 0.5 * b1)
    sd = [float(r["lat_s"]) / b for r in win for b in [base_of(base, r)] if b]
    sd_med = statistics.median(sd) if sd else None
    m = {"win_offered": len(win), "win_completed_ok": ok_done,
         "win_arrival_per_min": round(60 * len(win) / W, 2) if W > 0 else None,
         "win_completion_per_min": round(60 * ok_done / W, 2) if W > 0 else None,
         "win_ok_ratio": round(ok_done / len(win), 3) if win else None,
         "backlog_first_third": round(b1, 2), "backlog_last_third": round(b3, 2), "backlog_growing": growing,
         "slowdown_n": len(sd), "slowdown_p50": round(sd_med, 2) if sd_med is not None else None,
         "slowdown_p90": pct(sd, .9),
         "win_timeouts": sum(r["status"] == "timeout" for r in win),
         "win_cut": sum(r["status"] == "cut" for r in win),
         "win_held_kill": sum(r["status"] == "held_kill" for r in win),
         "qdelay_max": max((float(r["qdelay_s"]) for r in rs), default=0.0),
         "hold_max": max((float(r.get("hold_s", 0) or 0) for r in rs), default=0.0),
         "lat_p50": pct([float(r["lat_s"]) for r in win], .5),
         "lat_p99": pct([float(r["lat_s"]) for r in win], .99),
         "svc_p50": pct([float(r["svc_s"]) for r in win if r["status"] == "ok"], .5)}
    shed = m["win_timeouts"] > 0.01 * len(win)
    if errors:
        v = f"INVALID errors={errors}"
    elif growing or shed or (sd_med is not None and sd_med >= over_slowdown):
        v = "OVER" + (" backlog" if growing else "") + (f" timeouts={m['win_timeouts']}" if shed else "") + \
            (f" slowdown={sd_med:.1f}" if sd_med is not None and sd_med >= over_slowdown else "")
    elif sd_med is not None and sd_med >= loaded_slowdown:
        v = f"LOADED slowdown={sd_med:.1f}"
    else:
        v = "OK" if sd_med is not None else "OK(no-base)"
    return v, m


def summarize(out, wall, a, max_running=None):
    rows = list(csv.DictReader(open(out / "queries.csv")))
    base = load_base(getattr(a, "base", ""))
    summ = {"wall_s": round(wall, 1), "queries": len(rows), "speed": a.speed,
            "window": [a.win_lo, a.win_hi], "tenants": {}, "hosts": {}}
    for key, field in (("tenants", "dbid"), ("hosts", "host")):
        groups = {}
        for r in rows:
            groups.setdefault(r[field], []).append(r)
        for g, rs in sorted(groups.items()):
            v, m = verdict(rs, a.win_lo, a.win_hi, base)
            d = {"n": len(rs), "ok": sum(r["status"] == "ok" for r in rs),
                 "q23_retried": sum(1 for r in rs if int(r.get("tries") or 1) > 1),
                 "q23_tries_max": max((int(r.get("tries") or 1) for r in rs), default=1),
                 "timeout": sum(r["status"] == "timeout" for r in rs),
                 "cut": sum(r["status"] == "cut" for r in rs),
                 "held_kill": sum(r["status"] == "held_kill" for r in rs),
                 "error": sum(r["status"] == "error" for r in rs)}
            d.update(m)
            d["verdict"] = v
            if key == "hosts":
                d["max_running"] = (max_running or {}).get(g)
                d["pool"] = a.max_inflight
                if d["max_running"] is not None and d["max_running"] >= a.max_inflight:
                    d["verdict"] += " pool-bound"   # driver pool full: arrivals queued in the driver
            else:
                d["sf"] = rs[0]["sf"]
                d["plan"] = rs[0].get("plan")
                d["hosts"] = sorted({r["host"] for r in rs})
            summ[key][g] = d
    (out / "summary.json").write_text(json.dumps(summ, indent=1))
    (out / "DONE").write_text("ok\n")
    print(json.dumps({"wall_s": summ["wall_s"], "hosts": summ["hosts"]}, indent=1))


if __name__ == "__main__":
    main()
