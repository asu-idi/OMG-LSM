#!/usr/bin/env python3
"""LMCache x ServeGen -> KV-cache index RTRACE.

  python -I convert.py --raw <kvcache_raw> --out out/<cfg> --cfg <name> \
      --rate 120000 --run_s 4500 [--margin 1.1] | --run_ops N \
      [--load_frac 0.3] [--k_total 200] [--cold_copies N | --target_db_gb 100 --bytes_per_key 50] \
      [--format v2|v1|both] [--stream session|tenant] [--seed 20261020] [--limit_rows N]

Outputs in --out: kvcache_<cfg>.rtrace (v2) [and .v1.rtrace], requests_<cfg>.parquet,
keys_<cfg>.parquet (active tenants; auto-skipped above --keys_max rows), tenants_<cfg>.csv,
stats_<cfg>.md, validation_<cfg>.md, layout_<cfg>.json, run_group_env_<cfg>.sh, sha256_<cfg>.txt.
Deterministic: same inputs + flags + seed => byte-identical rtrace/parquet (sha256 listed).
"""
import argparse
import hashlib
import json
import os
import statistics
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kvtrace import __version__  # noqa: E402
from kvtrace.emit import emit  # noqa: E402
from kvtrace.lmcache import GROUP_ORDER, MessageStore, group_name, load_sessions, sessions_by_group  # noqa: E402
from kvtrace.plan import SLOT, assign_layout, plan_tenants  # noqa: E402
from kvtrace.rtrace import RtraceV1Writer, RtraceV2Writer, validate  # noqa: E402
from kvtrace.sarp import sarp_replay  # noqa: E402
from kvtrace.schedule import simulate  # noqa: E402
from kvtrace.servegen import load_shares  # noqa: E402
from kvtrace.sessions import build_group_chains  # noqa: E402
from kvtrace.tokenize import Llama2Tokenizer  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(1 << 24)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", required=True, help="kvcache_raw dir (lmcache_agentic/, tokenizer_llama2/)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--cfg", default="test")
    ap.add_argument("--shares", default=os.path.join(HERE, "data", "servegen_mlarge_shares.csv"))
    ap.add_argument("--top_clients", type=int, default=None, help="use only the top-N ServeGen clients (default all 162)")
    ap.add_argument("--rate", type=float, default=0, help="offered KV ops/s R (with --run_s)")
    ap.add_argument("--run_s", type=float, default=0, help="RUN seconds")
    ap.add_argument("--margin", type=float, default=1.1, help="generate rate*run_s*margin ops")
    ap.add_argument("--run_ops", type=float, default=0, help="explicit number of RUN ops (overrides rate*run_s)")
    ap.add_argument("--load_frac", type=float, default=0.3)
    ap.add_argument("--k_total", type=int, default=200)
    ap.add_argument("--warm_start", type=int, default=1)
    ap.add_argument("--copy_safety", type=float, default=1.25)
    ap.add_argument("--cold_copies", type=int, default=None)
    ap.add_argument("--target_db_gb", type=float, default=100.0)
    ap.add_argument("--bytes_per_key", type=float, default=50.0, help="assumed on-disk bytes per entry (calibrate on the cluster)")
    ap.add_argument("--s1_load_frac", type=float, default=0.15)
    ap.add_argument("--move_load_frac", type=float, default=0.45)
    ap.add_argument("--move_gb_lo", type=float, default=40.0)
    ap.add_argument("--move_gb_hi", type=float, default=66.0)
    ap.add_argument("--s0_data_frac", type=float, default=0.7)
    ap.add_argument("--l0_buckets", type=int, default=112, help="engine L0_BUCKETS the layout is aligned to (run_group default 112; nutanix preset 64)")
    ap.add_argument("--align_groups", type=int, default=8, help="engine ALIGN_GROUPS the slot grid is aligned to (run_group default 8; nutanix preset 64)")
    ap.add_argument("--value_size", type=int, default=32)
    ap.add_argument("--stream", choices=["session", "tenant"], default="session")
    ap.add_argument("--format", choices=["v2", "v1", "both"], default="v2")
    ap.add_argument("--seed", type=int, default=20261020)
    ap.add_argument("--limit_rows", type=int, default=None, help="(tests) read only the first N LMCache rows")
    ap.add_argument("--keys_max", type=int, default=20_000_000, help="skip keys parquet above this many rows")
    ap.add_argument("--no_requests", action="store_true")
    ap.add_argument("--no_sarp", action="store_true")
    ap.add_argument("--plan_only", action="store_true",
                    help="stop after the simulation + layout: write plan_<cfg>.md/json + tenants csv, no RTRACE")
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    if a.run_ops <= 0:
        if a.rate <= 0 or a.run_s <= 0:
            sys.exit("give --run_ops or --rate and --run_s")
        a.run_ops = a.rate * a.run_s * a.margin
    a.run_ops = int(a.run_ops)
    if not (0.0 <= a.load_frac < 1.0):
        sys.exit("--load_frac must be in [0, 1)")
    if a.copy_safety <= 0 or a.k_total < 1 or a.value_size < 1 or a.bytes_per_key <= 0:
        sys.exit("--copy_safety > 0, --k_total >= 1, --value_size >= 1, --bytes_per_key > 0 are required")
    os.makedirs(a.out, exist_ok=True)
    cfg = a
    T = {"t0": time.time()}
    log = lambda *x: print("[convert %.0fs]" % (time.time() - T["t0"]), *x, flush=True)  # noqa: E731
    # ---- 1. load + tokenize + chains ----
    tok = Llama2Tokenizer(os.path.join(a.raw, "tokenizer_llama2", "tokenizer.model"))
    store = MessageStore(tok)
    sessions, n_rows = load_sessions(os.path.join(a.raw, "lmcache_agentic"), store, a.limit_rows)
    log("rows=%d sessions=%d distinct_messages=%d tokens=%d" % (n_rows, len(sessions), len(store.tokens), tok.n_encoded_tokens))
    by_g = sessions_by_group(sessions)
    gcs = []
    for g in GROUP_ORDER + [k for k in by_g if k not in GROUP_ORDER]:
        if by_g.get(g):
            gcs.append(build_group_chains(g, g[1], by_g[g], store))
    log("chains: " + ", ".join("%s=%d blocks" % (group_name(gc.group), len(gc.trie)) for gc in gcs))
    # ---- 2. SARP-mode replay: validation item 6 + per-group op totals for the supply estimate ----
    sarp_tot, sarp_per = sarp_replay(gcs)
    log("SARP mode token hit rate %.4f %% (ref 96.69), reads/turn %.1f" % (100 * sarp_tot["token_hit_rate"], sarp_tot["gets"] / max(1, sarp_tot["turns"])))
    group_info = {gc.group: {"n_sessions": len(gc.sessions), "n_blocks": len(gc.trie), "turns": gc.stats["turns"],
                             "ops_total": sarp_per[gc.group]["gets"] + sarp_per[gc.group]["puts"],
                             "synthetic": gc.stats["synthetic_blocks"],
                             "mean_ctx_blocks": sum(c.n_in for _, ch in gc.sessions for c in ch) / max(1, gc.stats["turns"])}
                  for gc in gcs}
    # ---- 3. plan ----
    clients = load_shares(a.shares, a.top_clients)
    tenants, groups = plan_tenants(group_info, clients, cfg, a.seed)
    n_active = sum(1 for t in tenants if t.active)
    log("plan: %d active tenants (%d copies), %d cold tenants; run_ops=%d" % (
        n_active, sum(len(t.copies) for t in tenants if t.active), len(tenants) - n_active, a.run_ops))
    # ---- 4. simulate (phase 1) ----
    picks, states, rt, total_ops = simulate(tenants, gcs, cfg, a.seed, log)
    log("simulate: %d requests, %d ops" % (len(picks), total_ops))
    # refine key counts (LOAD + RUN PUT) for the layout's data-mass targets
    for t in tenants:
        if t.active:
            t.n_keys = int(sum(np.count_nonzero(states[(t.tid, ci)].present) for ci in range(len(t.copies))))
    layout = assign_layout(tenants, cfg, a.bytes_per_key, load={tid: s["ops"] for tid, s in rt.items()})
    log("layout: n_slot=%d key_space=%d move=[%d,%d) slots %s" % (layout["n_slot"], layout["key_space"], layout["move_lo_key"], layout["move_hi_key"], layout["move_slots"]))
    if a.plan_only:
        load_per_tenant = {t.tid: (t.n_keys if not t.active else int(sum(
            np.count_nonzero(states[(t.tid, ci)].initial) for ci in range(len(t.copies))))) for t in tenants}
        rep = {"n_ops": total_ops, "n_load": sum(load_per_tenant.values()),
               "op_start": None, "tally": {tid: {"ops": s["ops"], "gets": s["gets"], "probes": s["probes"], "puts": s["puts"], "reqs": s["reqs"]} for tid, s in rt.items()},
               "load_per_tenant": load_per_tenant, "req_rows": None, "tenant_keys": None, "reads": {}, "first_put": {}}
        write_reports(a, tenants, gcs, picks, states, rt, rep, layout, sarp_tot, sarp_per, group_info, {},
                      {"v2": os.path.join(a.out, "kvcache_%s.rtrace" % a.cfg)}, store, tok, n_rows, log)
        log("plan_only: no RTRACE written")
        return 0
    # ---- 5. emit (phase 2) ----
    paths = {}
    writers = []
    if a.format in ("v2", "both"):
        paths["v2"] = os.path.join(a.out, "kvcache_%s.rtrace" % a.cfg)
        writers.append(RtraceV2Writer(paths["v2"], layout["key_space"]))
    if a.format in ("v1", "both"):
        paths["v1"] = os.path.join(a.out, "kvcache_%s.v1.rtrace" % a.cfg)
        writers.append(RtraceV1Writer(paths["v1"], layout["key_space"]))
    n_active_keys = sum(t.n_keys for t in tenants if t.active)
    rep = emit(tenants, gcs, picks, states, cfg, writers, log, keep_requests=not a.no_requests,
               keep_keys=n_active_keys <= a.keys_max)
    for wr in writers:
        wr.close()
    log("emit: ops=%d load=%d -> %s" % (rep["n_ops"], rep["n_load"], ", ".join(paths.values())))
    # ---- 6. validation ----
    val = {}
    for k, p in paths.items():
        try:
            h = validate(p, layout["key_space"])
            val[k] = ("OK", h)
        except ValueError as e:
            val[k] = ("FAIL: %s" % e, None)
    log("validate: " + ", ".join("%s=%s" % (k, v[0]) for k, v in val.items()))
    # ---- 7. reports ----
    write_reports(a, tenants, gcs, picks, states, rt, rep, layout, sarp_tot, sarp_per, group_info, val, paths, store, tok, n_rows, log)
    return 0


def write_reports(a, tenants, gcs, picks, states, rt, rep, layout, sarp_tot, sarp_per, group_info, val, paths, store, tok, n_rows, log):
    import pyarrow as pa
    import pyarrow.parquet as pq
    gc_by = {gc.group: gc for gc in gcs}
    P = picks.arrays()
    tmap = {t.tid: t for t in tenants}
    n_req = len(picks)
    # requests parquet
    if rep["req_rows"] is not None and n_req:
        rr = rep["req_rows"]
        slot = np.array([tmap[int(t)].slot for t in P["tid"]], dtype=np.int32)
        rank = np.array([tmap[int(t)].rank for t in P["tid"]], dtype=np.int32)
        tbl = pa.table({
            "req": pa.array(np.arange(n_req, dtype=np.int64)),
            "op_start": pa.array(rep["op_start"]),
            "tenant": pa.array(P["tid"].astype(np.int32)),
            "tenant_rank": pa.array(rank),
            "tenant_slot": pa.array(slot),
            "shard": pa.array(np.array([tmap[int(t)].shard for t in P["tid"]], dtype=np.int8)),
            "in_move": pa.array(np.array([tmap[int(t)].in_move for t in P["tid"]], dtype=bool)),
            "copy": pa.array(P["ci"].astype(np.int16)),
            "session_id": pa.array(rr["session_id"]),
            "turn": pa.array(P["turn"].astype(np.int32)),
            "stream": pa.array(P["stream"].astype(np.uint32)),
            "n_get_hit": pa.array(rr["n_get_hit"]), "probe": pa.array(rr["probe"]), "n_put": pa.array(rr["n_put"]),
            "n_ops": pa.array(P["n_ops"].astype(np.int32)),
            "prefix_len_tokens": pa.array((rr["n_get_hit"].astype(np.int64) * 16).astype(np.int32)),
            "context_tokens": pa.array(rr["context_tokens"]), "approx": pa.array(rr["approx"]),
        })
        pq.write_table(tbl, os.path.join(a.out, "requests_%s.parquet" % a.cfg), compression="zstd")
    # keys parquet (active tenants)
    if rep["tenant_keys"] is not None:
        cols = {"tenant": [], "tenant_slot": [], "copy": [], "block_id": [], "pos": [], "key": [], "hash": [],
                "in_load": [], "first_put_req": [], "read_count": [], "synthetic": []}
        for tid, tk in rep["tenant_keys"].items():
            t = tmap[tid]
            gc = gc_by[t.group]
            n = tk.n_keys
            if n == 0:
                continue
            owner = tk.owner_sorted
            bid = tk.id_sorted
            posv = np.empty(n, dtype=np.uint32)
            for ci in range(len(t.copies)):
                sel = owner == ci
                posv[sel] = tk.pos[ci][bid[sel]]
            cols["tenant"].append(np.full(n, tid, np.int32)); cols["tenant_slot"].append(np.full(n, t.slot, np.int32))
            cols["copy"].append(owner.astype(np.int16)); cols["block_id"].append(bid.astype(np.int32)); cols["pos"].append(posv)
            cols["key"].append(tk.base | posv.astype(np.uint64)); cols["hash"].append(tk.hashes_sorted)
            inl = np.empty(n, dtype=bool); fpr = np.empty(n, dtype=np.int32); rc = np.empty(n, dtype=np.uint32)
            for ci in range(len(t.copies)):
                sel = owner == ci
                inl[sel] = states[(tid, ci)].initial[bid[sel]]
                fpr[sel] = rep["first_put"][(tid, ci)][bid[sel]]
                rc[sel] = rep["reads"][(tid, ci)][bid[sel]]
            cols["in_load"].append(inl); cols["first_put_req"].append(fpr); cols["read_count"].append(rc)
            cols["synthetic"].append(np.array([gc.trie.tok[int(b)] is None for b in bid], dtype=bool))
        if cols["tenant"]:
            tbl = pa.table({k: pa.array(np.concatenate(v)) if k != "hash"
                            else pa.array([x.tobytes() for x in np.concatenate(v)], type=pa.binary(32))
                            for k, v in cols.items()})
            pq.write_table(tbl, os.path.join(a.out, "keys_%s.parquet" % a.cfg), compression="zstd")
    # tenants csv
    import csv
    tot_ops = max(1, rep["n_ops"])
    with open(os.path.join(a.out, "tenants_%s.csv" % a.cfg), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["tid", "name", "active", "rank", "client_id", "share_target", "group", "copies", "k_slots", "slot", "shard",
                    "in_move", "demand_ops", "supply_ops", "reqs", "ops", "share_achieved", "gets", "probes", "puts",
                    "hit_rate_tokens", "n_keys", "load_keys", "sessions_started", "exhausted_at_op"])
        for t in sorted(tenants, key=lambda t: t.slot):
            tl = rep["tally"].get(t.tid, {})
            s = rt.get(t.tid, {})
            w.writerow([t.tid, t.name, int(t.active), t.rank, t.client_id, "%.6f" % t.share, group_name(t.group), len(t.copies),
                        t.k_slots, t.slot, t.shard, int(t.in_move), int(t.demand_ops), int(t.supply_ops), tl.get("reqs", 0),
                        tl.get("ops", 0), "%.6f" % (tl.get("ops", 0) / tot_ops), tl.get("gets", 0), tl.get("probes", 0), tl.get("puts", 0),
                        "%.5f" % (s["hit_tokens"] / s["prompt_tokens"]) if s.get("prompt_tokens") else "",
                        t.n_keys, rep["load_per_tenant"].get(t.tid, 0), s.get("sessions_started", ""), s.get("exhausted_at_op", "")])
    # shard / move tallies
    by_shard = {0: 0, 1: 0}
    move_ops = 0
    gets = puts = probes = 0
    for tid, tl in rep["tally"].items():
        t = tmap[tid]
        by_shard[t.shard] += tl["ops"]
        if t.in_move:
            move_ops += tl["ops"]
        gets += tl["gets"]; puts += tl["puts"]; probes += tl["probes"]
    keys_shard = {0: 0, 1: 0}
    keys_move = 0
    for t in tenants:
        if t.slot >= 0:
            keys_shard[t.shard] += t.n_keys
            if t.in_move:
                keys_move += t.n_keys
    bpk = a.bytes_per_key
    hit_tokens = sum(s["hit_tokens"] for s in rt.values()); prompt_tokens = sum(s["prompt_tokens"] for s in rt.values())
    # hot data = keys of ACTIVE tenants (the only ones ever read); cache working-set proxy = concurrent
    # sessions x mean context blocks (what the GET chains of the in-flight sessions touch)
    hot_keys = {0: 0, 1: 0, "move": 0}
    for t in tenants:
        if t.active and t.slot >= 0:
            hot_keys[t.shard] += t.n_keys
            if t.in_move:
                hot_keys["move"] += t.n_keys
    ws_blocks = {0: 0.0, 1: 0.0, "move": 0.0}
    for t in tenants:
        if t.active and t.slot >= 0:
            wsb = t.k_slots * group_info[t.group]["mean_ctx_blocks"]
            ws_blocks[t.shard] += wsb
            if t.in_move:
                ws_blocks["move"] += wsb
    layout.update({
        "ops": {"total": rep["n_ops"], "s0": by_shard[0], "s1": by_shard[1], "move": move_ops,
                "move_of_s0": move_ops / by_shard[0] if by_shard[0] else 0.0, "s1_of_all": by_shard[1] / tot_ops},
        "keys_final": {"s0": keys_shard[0], "s1": keys_shard[1], "move": keys_move, "total": keys_shard[0] + keys_shard[1], "load": rep["n_load"]},
        "gb_est": {"s0": keys_shard[0] * bpk / 1e9, "s1": keys_shard[1] * bpk / 1e9, "move": keys_move * bpk / 1e9,
                   "total": (keys_shard[0] + keys_shard[1]) * bpk / 1e9,
                   "s0_hot": hot_keys[0] * bpk / 1e9, "s1_hot": hot_keys[1] * bpk / 1e9, "move_hot": hot_keys["move"] * bpk / 1e9,
                   "s0_working_set": ws_blocks[0] * bpk / 1e9, "move_working_set": ws_blocks["move"] * bpk / 1e9},
        "run": {"rate": a.rate, "run_s": a.run_s, "margin": a.margin, "run_ops": a.run_ops, "requests": n_req,
                "value_size": a.value_size, "stream": a.stream, "load_frac": a.load_frac, "k_total": a.k_total,
                "warm_start": a.warm_start, "seed": a.seed, "copy_safety": a.copy_safety},
        "version": __version__,
    })
    with open(os.path.join(a.out, "layout_%s.json" % a.cfg), "w") as f:
        json.dump(layout, f, indent=1, default=int)
    # run_group env snippet
    env = [
        "# run_group.sh env for %s (generated by convert.py %s). Layout = TWO shards, s0 = hot source (CN_A), s1 = destination" % (a.cfg, __version__),
        "# (the nutanix preset's roles); the slot grid is aligned to L0_BUCKETS=%d and ALIGN_GROUPS=%d -- pass the SAME values." % (a.l0_buckets, a.align_groups),
        "WORKLOAD=trace TRACE_ORDER=1 VS=0",
        "NUM_SHARDS=2 L0_BUCKETS=%d ALIGN_GROUPS=%d" % (a.l0_buckets, a.align_groups),
        "# TRACE_FILE=<path on the DRIVER node>/%s   (give it on the command line; the preset keeps the command-line value)" % os.path.basename(paths.get("v2", paths.get("v1", ""))),
        "KS=%d" % layout["key_space"],
        ("TRACE_RATE=${TRACE_RATE:-%d}" % int(a.rate)) if a.rate else "# TRACE_RATE=<R from the knee ramp> (command line)",
        "MIG_SRC=0 MIG_DST=1 MIG_LO=%d MIG_HI=%d" % (layout["move_lo_key"], layout["move_hi_key"]),
        "ALIGN_BOUNDARIES=%s" % ",".join(str(b) for b in layout["align_boundaries"]),
        "# shards: s0 = [0,%d) s1 = [%d,%d); move = slots [%d,%d) (%d slots/bucket) = %.1f%% of s0 ops, %.1f GB est. (%.2f GB of it ever read in RUN)" % (
            layout["shard_boundary_key"], layout["shard_boundary_key"], layout["key_space"], layout["move_slots"][0],
            layout["move_slots"][1], layout["slots_per_bucket"], 100 * layout["ops"]["move_of_s0"], layout["gb_est"]["move"],
            layout["gb_est"]["move_hot"]),
    ]
    open(os.path.join(a.out, "run_group_env_%s.sh" % a.cfg), "w").write("\n".join(env) + "\n")
    # stats md
    n_active = sum(1 for t in tenants if t.active)
    md = ["# stats %s (kvtrace %s)" % (a.cfg, __version__), ""]
    md.append("- input: %d rows, groups: %s" % (n_rows, ", ".join("%s %d sessions / %d blocks (%d synthetic)" % (group_name(g), v["n_sessions"], v["n_blocks"], v["synthetic"]) for g, v in group_info.items())))
    md.append("- run: run_ops target %d (rate %.0f x run_s %.0f x margin %.2f), requests %d, ops %d, load_frac %.2f, K_total %d, warm_start %d, stream=%s, seed %d" % (
        a.run_ops, a.rate, a.run_s, a.margin, n_req, rep["n_ops"], a.load_frac, a.k_total, a.warm_start, a.stream, a.seed))
    md.append("- tenants: %d active (%d copies), %d cold; slots %d (key_space %d = n_slot x 2^32)" % (
        n_active, sum(len(t.copies) for t in tenants if t.active), len(tenants) - n_active, layout["n_slot"], layout["key_space"]))
    md.append("- ops: GET %d (probes %d) : PUT %d = %.2f : %.2f ; ops/request %.1f ; GET/request %.1f ; PUT/request %.1f" % (
        gets, probes, puts, 100.0 * gets / tot_ops, 100.0 * puts / tot_ops, rep["n_ops"] / max(1, n_req), gets / max(1, n_req), puts / max(1, n_req)))
    md.append("- RUN token hit rate (hits x16 / prompt tokens): %.4f %% ; requests with every block present (no probe): %d of %d" % (
        100.0 * hit_tokens / max(1, prompt_tokens), n_req - probes, n_req))
    md.append("- SARP mode (no tenants): %.4f %% token hit rate (SARP Table 3: 96.69 %%), %.1f reads/turn (SARP 1,840.2)" % (100 * sarp_tot["token_hit_rate"], sarp_tot["gets"] / max(1, sarp_tot["turns"])))
    md.append("- layout: s0 ops %.1f %% / s1 ops %.1f %% ; move range slots [%d,%d) keys [%d,%d) = %.1f %% of s0 ops (target %.0f %%), %.1f %% of all ops" % (
        100 * by_shard[0] / tot_ops, 100 * by_shard[1] / tot_ops, layout["move_slots"][0], layout["move_slots"][1], layout["move_lo_key"], layout["move_hi_key"],
        100 * layout["ops"]["move_of_s0"], 100 * a.move_load_frac, 100 * move_ops / tot_ops))
    md.append("- keys (LOAD + RUN PUT): s0 %d, s1 %d, move %d ; LOAD records %d ; at %.0f B/key: total %.1f GB, s0 %.1f GB, move %.1f GB (target %.0f-%.0f GB)" % (
        keys_shard[0], keys_shard[1], keys_move, rep["n_load"], bpk, layout["gb_est"]["total"], layout["gb_est"]["s0"], layout["gb_est"]["move"], a.move_gb_lo, a.move_gb_hi))
    md.append("- HOT data (keys of active tenants, the only ones ever read): s0 %.2f GB, s1 %.2f GB, move range %.2f GB; cache working-set proxy "
              "(concurrent sessions x mean context blocks x B/key): s0 %.3f GB, move range %.3f GB. the move-range conditions wants >= 2 GB of source-cached "
              "hit blocks in the move range: %s" % (
                  layout["gb_est"]["s0_hot"], layout["gb_est"]["s1_hot"], layout["gb_est"]["move_hot"], layout["gb_est"]["s0_working_set"],
                  layout["gb_est"]["move_working_set"],
                  "MET on hot data" if layout["gb_est"]["move_hot"] >= 2.0 else "NOT met -- cold filler is never read; the cache arms need a larger active set or a smaller block cache"))
    md.append("- active tenants in move set: %d (%s)" % (layout["move_active"], ", ".join(t.name for t in tenants if t.active and t.in_move)))
    md.append("- cold filler: move %d, s0 rest %d, s1 %d ; holes s0 %d (inside the move range %d), s1 %d ; slot grid %d (lcm of L0_BUCKETS %d, ALIGN_GROUPS %d, 2), %d slots per L0 bucket" % (
        layout["cold_in_move"], layout["cold_in_s0_rest"], layout["cold_in_s1"], layout["holes_s0"], layout["holes_in_move"], layout["holes_s1"],
        layout["slot_grid"], layout["l0_buckets"], layout["align_groups"], layout["slots_per_bucket"]))
    exhausted = [t.name for t in tenants if t.active and rt[t.tid]["exhausted_at_op"] >= 0]
    for t in tenants:   # a tenant that drains its RUN sessions mid-run silently hands its share to the others
        if t.active and rt[t.tid]["exhausted_at_op"] >= 0:
            log("[convert] WARNING: tenant %s ran out of RUN sessions at op %d (demand %d ops, supply %d ops): raise --copy_safety"
                % (t.name, rt[t.tid]["exhausted_at_op"], int(t.demand_ops), int(t.supply_ops)))
    md.append("- tenants that ran out of RUN sessions: %d %s" % (len(exhausted), exhausted[:10]))
    md.append("")
    md.append("## top tenants (achieved vs target share)")
    md.append("| tid | name | group | copies | K | slot | shard | move | share target % | share achieved % | reqs | ops | hit % |")
    md.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for t in sorted([t for t in tenants if t.active], key=lambda t: -t.share)[:25]:
        tl = rep["tally"].get(t.tid, {"ops": 0, "reqs": 0}); s = rt[t.tid]
        md.append("| %d | %s | %s | %d | %d | %d | %d | %d | %.3f | %.3f | %d | %d | %.2f |" % (
            t.tid, t.name, group_name(t.group), len(t.copies), t.k_slots, t.slot, t.shard, int(t.in_move), 100 * t.share,
            100 * tl["ops"] / tot_ops, tl["reqs"], tl["ops"], 100 * s["hit_tokens"] / max(1, s["prompt_tokens"])))
    open(os.path.join(a.out, "stats_%s.md" % a.cfg), "w").write("\n".join(md) + "\n")
    # validation md
    approx = sum(gc.stats["approx_no_assistant"] + gc.stats["approx_last"] for gc in gcs)
    turns = sum(gc.stats["turns"] for gc in gcs)
    synth = sum(gc.stats["synthetic_blocks"] for gc in gcs)
    blocks = sum(len(gc.trie) for gc in gcs)
    v = ["# validation %s" % a.cfg, ""]
    v.append("1-5. unit tests: `python -I -m unittest discover -s tests` (chain identity, message-level prefix property, first-miss stop, order/sharing, tenant separation).")
    v.append("6. SARP mode token hit rate: %.4f %% vs 96.69 %% (SARP Table 3). Differences: recovered outputs hit in full here (SARP synthesizes outputs from output_length), message-level tokenization with role headers, one index per model group." % (100 * sarp_tot["token_hit_rate"]))
    v.append("7. output recovery: approx turns %d / %d = %.2f %% (no assistant in next input %d, last turns %d); synthetic blocks %d / %d = %.2f %% of blocks; synthetic PUT ops in RUN: see tenants csv (probes/puts)." % (
        approx, turns, 100.0 * approx / max(1, turns), sum(gc.stats["approx_no_assistant"] for gc in gcs), sum(gc.stats["approx_last"] for gc in gcs), synth, blocks, 100.0 * synth / max(1, blocks)))
    shas = {}
    for k, p in paths.items():
        if os.path.exists(p):   # [10-21] --plan_only passes the would-be path without writing it
            shas[os.path.basename(p)] = sha256_file(p)
    for extra in ("requests_%s.parquet" % a.cfg, "keys_%s.parquet" % a.cfg):
        p = os.path.join(a.out, extra)
        if os.path.exists(p):
            shas[extra] = sha256_file(p)
    v.append("8. determinism: sha256 of outputs below; re-run with the same flags and compare (tests/test_kvtrace.py checks this on synthetic sessions).")
    for k, s in shas.items():
        v.append("   - %s %s" % (s, k))
    for k, (st, h) in val.items():
        v.append("9. RTRACE %s validator (python twin of trace.h): %s %s" % (k, st, json.dumps(h.get("counts", {})) if h else ""))
    open(os.path.join(a.out, "validation_%s.md" % a.cfg), "w").write("\n".join(v) + "\n")
    open(os.path.join(a.out, "sha256_%s.txt" % a.cfg), "w").write("".join("%s  %s\n" % (s, k) for k, s in shas.items()))
    log("reports written to %s" % a.out)


if __name__ == "__main__":
    sys.exit(main())
