#!/usr/bin/env python3
"""[fence 2026-10-21] Undo CAB Q23 on node 53 between cells (Q23 now COMMITs).

Q23 k of a tenant rewrites the orders rows of one key block [lo, hi) = [first*32, last*32) (INSERT copies at
o_orderkey+8, DELETE of the rotation's slots). q23_blocks.csv (replay_tcp.py, also --plan_only) lists every planned
block. restore: per tenant, DELETE each merged range, then LOAD DATA the tenant's ORIGINAL rows of those ranges, cut
from its dbgen orders .tbl files, and verify count + CRC32 sum over all columns of the ranges against the baseline.
Run it on 53 after mysqld was restarted (a restart clears the write fences and the agent's ownership state).
  restore_orders.py baseline <q23_blocks.csv> <baseline.csv>          # once, on pristine data
  restore_orders.py restore  <q23_blocks.csv> <baseline.csv> [dbids]  # after a cell (default: every tenant in blocks)
  restore_orders.py check    <q23_blocks.csv> <baseline.csv> [dbids]  # verify only
  restore_orders.py tables_baseline <dbids> <tables.csv> / tables_check <dbids> <tables.csv>
      CHECKSUM TABLE of all 8 tables of the given tenants (moved tenants: a source that kept its rows may have lost
      some to its ownership compaction filter before the restart)
"""
import csv
import os
import subprocess
import sys
import time

R = os.environ["MYROCKS_DIR"]                      # the myrocks/build.sh work dir
MYSQL = [f"{R}/install/bin/mysql", f"--defaults-file={R}/my.cnf", "-N", "-B"]
TBL_ROOT = os.path.join(os.environ["CAB_DIR"], "data", "k" + os.environ.get("CAB_K", "10"))   # gen_scaled.sh output
OUT_DIR = os.path.join(R, "load", "restore")         # under mysqld's secure-file-priv
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
COLS = "o_orderkey,o_custkey,o_orderstatus,o_totalprice,o_orderdate,o_orderpriority,o_clerk,o_shippriority,o_comment"


def sql(q):
    r = subprocess.run(MYSQL + ["-e", q], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"mysql failed ({r.returncode}): {r.stderr.strip()[:300]} :: {q[:200]}")
    return r.stdout


def ranges_of(blocks_csv, only=None):
    """{dbid: sorted merged [(lo, hi)]} from q23_blocks.csv."""
    per = {}
    for r in csv.DictReader(open(blocks_csv)):
        d = int(r["dbid"])
        if only is not None and d not in only:
            continue
        per.setdefault(d, []).append((int(r["lo"]), int(r["hi"])))
    out = {}
    for d, rs in per.items():
        rs.sort()
        m = []
        for lo, hi in rs:
            if m and lo <= m[-1][1]:
                m[-1] = (m[-1][0], max(m[-1][1], hi))
            else:
                m.append((lo, hi))
        out[d] = m
    return out


def where(rs):
    return " OR ".join(f"(o_orderkey >= {lo} AND o_orderkey < {hi})" for lo, hi in rs)


def agg(d, rs):
    t = 100 + d
    out = sql(f"SELECT COUNT(*), COALESCE(SUM(CRC32(CONCAT_WS('|',{COLS}))),0) FROM cab.orders_{t} WHERE {where(rs)}")
    n, c = out.split()
    return int(n), int(c)


def orders_files(d):
    base = os.path.join(TBL_ROOT, f"db{d}")
    one = os.path.join(base, "orders.tbl")
    if os.path.exists(one):
        return [one]
    fs, i = [], 1
    while os.path.exists(os.path.join(base, f"orders.tbl.{i}")):
        fs.append(os.path.join(base, f"orders.tbl.{i}"))
        i += 1
    if not fs:
        raise RuntimeError(f"no orders .tbl for db{d} under {base}")
    return fs


def first_last_key(path):
    with open(path, "rb") as f:
        first = int(f.readline().split(b"|", 1)[0])
        f.seek(0, 2)
        size = f.tell()
        f.seek(max(0, size - 65536))
        tail = f.read().rstrip(b"\n").split(b"\n")[-1]
        last = int(tail.split(b"|", 1)[0])
    return first, last


def extract(d, rs, dst):
    """Write the tenant's original orders lines whose key lies in rs (sorted, disjoint) to dst; returns line count."""
    n = 0
    with open(dst, "wb") as out:
        for p in orders_files(d):
            a, b = first_last_key(p)
            if not any(lo <= b and a < hi for lo, hi in rs):
                continue
            with open(p, "rb") as f:
                for line in f:
                    k = int(line.split(b"|", 1)[0])
                    for lo, hi in rs:
                        if lo <= k < hi:
                            out.write(line)
                            n += 1
                            break
    return n


def load_baseline(path):
    return {int(r["dbid"]): (int(r["count"]), int(r["crc"]), int(r["ranges"])) for r in csv.DictReader(open(path))}


def cmd_baseline(blocks, base_csv):
    rng = ranges_of(blocks)
    with open(base_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dbid", "ranges", "count", "crc"])
        for d in sorted(rng):
            n, c = agg(d, rng[d])
            w.writerow([d, len(rng[d]), n, c])
            print(f"baseline tenant {d}: {len(rng[d])} ranges, {n} rows")
    return 0


def cmd_check(blocks, base_csv, only):
    rng, base, bad = ranges_of(blocks, only), load_baseline(base_csv), 0
    for d in sorted(rng):
        n, c = agg(d, rng[d])
        if d not in base or base[d][2] != len(rng[d]):
            print(f"tenant {d}: no baseline for these ranges")
            bad += 1
        elif (n, c) != base[d][:2]:
            print(f"tenant {d}: MISMATCH rows {n} vs {base[d][0]}, crc {c} vs {base[d][1]}")
            bad += 1
    print("RESTORE CHECK " + ("OK" if bad == 0 else f"FAILED ({bad} tenants)") + f" ({len(rng)} tenants)")
    return 1 if bad else 0


def cmd_restore(blocks, base_csv, only):
    rng = ranges_of(blocks, only)
    os.makedirs(OUT_DIR, exist_ok=True)
    t0 = time.time()
    tot_del = tot_ins = 0
    for d in sorted(rng):
        t, rs = 100 + d, rng[d]
        before = int(sql(f"SELECT COUNT(*) FROM cab.orders_{t} WHERE {where(rs)}").split()[0])
        for lo, hi in rs:   # one autocommit DELETE per range (bounded transactions)
            sql(f"DELETE FROM cab.orders_{t} WHERE o_orderkey >= {lo} AND o_orderkey < {hi}")
        dst = os.path.join(OUT_DIR, f"orders_{t}.tbl")
        n = extract(d, rs, dst)
        if n:
            sql("SET SESSION rocksdb_commit_in_the_middle=1; "
                f"LOAD DATA INFILE '{dst}' INTO TABLE cab.orders_{t} FIELDS TERMINATED BY '|' LINES TERMINATED BY '\\n'")
        os.remove(dst)
        tot_del += before
        tot_ins += n
        print(f"tenant {d}: {len(rs)} ranges, deleted {before} rows, reloaded {n} original rows")
    print(f"restore: deleted {tot_del}, reloaded {tot_ins} rows in {time.time() - t0:.1f} s")
    return cmd_check(blocks, base_csv, only)


def table_sums(dbids):
    out = {}
    for d in dbids:
        for tb in TABLES:
            out[(d, tb)] = sql(f"CHECKSUM TABLE cab.{tb}_{100 + d}").split()[-1]
    return out


def main():
    if len(sys.argv) < 4:
        print(__doc__)
        return 2
    cmd = sys.argv[1]
    if cmd in ("tables_baseline", "tables_check"):
        dbids = [int(x) for x in sys.argv[2].split(",") if x]
        cur = table_sums(dbids)
        if cmd == "tables_baseline":
            with open(sys.argv[3], "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["dbid", "table", "checksum"])
                for (d, tb), v in sorted(cur.items()):
                    w.writerow([d, tb, v])
            print(f"tables baseline: {len(cur)} tables")
            return 0
        base = {(int(r["dbid"]), r["table"]): r["checksum"] for r in csv.DictReader(open(sys.argv[3]))}
        bad = [k for k in cur if base.get(k) != cur[k]]
        for d, tb in bad:
            print(f"tenant {d} {tb}: CHECKSUM {cur[(d, tb)]} vs baseline {base.get((d, tb))}")
        print("TABLES CHECK " + ("OK" if not bad else f"FAILED ({len(bad)} tables)") + f" ({len(cur)} tables)")
        return 1 if bad else 0
    blocks, base_csv = sys.argv[2], sys.argv[3]
    only = {int(x) for x in sys.argv[4].split(",") if x} if len(sys.argv) > 4 else None
    if cmd == "baseline":
        return cmd_baseline(blocks, base_csv)
    if cmd == "check":
        return cmd_check(blocks, base_csv, only)
    if cmd == "restore":
        return cmd_restore(blocks, base_csv, only)
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
