"""Phase 2: key numbering and RTRACE emission.

Active tenant: every key it will ever hold (LOAD history + RUN PUTs = the final present set of each
copy) is ranked by its chain hash over the WHOLE tenant (all copies together, distinct hashes because
copies use disjoint token offsets); pos_in_tenant = floor((rank + 0.5) * 2^32 / n_t) and
key = slot << 32 | pos. Cold tenant: all blocks of the group are LOADed and never read, so its key
set is the full grid over its slot (the rank permutation of never-read keys is immaterial; their
hashes are not materialized -- this keeps a 1,000-copy LOAD cheap).
"""
import numpy as np

from .chain import BLOCK, HASH_BYTES, BlockTrie
from .plan import SLOT, SLOT_BITS
from .rtrace import OP_DTYPE, OP_GET, OP_PUT

NOPOS = np.uint32(0xFFFFFFFF)


def grid_positions(n):
    """pos of ranks 0..n-1: floor((rank + 0.5) * 2^32 / n), strictly increasing for n <= 2^31."""
    r = np.arange(n, dtype=np.uint64)
    return ((2 * r + 1) * np.uint64(SLOT) // np.uint64(2 * n)).astype(np.uint64)


class TenantKeys:
    """pos arrays per copy for one active tenant."""

    def __init__(self, tenant, gc, states, log=None, hash_cache=None, keep=True):
        self.tenant = tenant
        n_g = len(gc.trie)
        self.pos = []                 # per copy: uint32[n_g] (NOPOS where the key never exists)
        hashes, owners, ids = [], [], []
        for ci, cp in enumerate(tenant.copies):
            st = states[(tenant.tid, ci)]
            fin = np.flatnonzero(st.present)
            H = hash_cache.pop((tenant.gi, cp.offset), None) if hash_cache is not None else None
            if H is None:
                H = gc.trie.hashes_for_offset(cp.offset)
            hashes.append(H[fin])
            owners.append(np.full(len(fin), ci, dtype=np.int32))
            ids.append(fin.astype(np.int64))
            self.pos.append(np.full(n_g, NOPOS, dtype=np.uint32))
        hashes = np.concatenate(hashes) if hashes else np.empty((0, HASH_BYTES), dtype=np.uint8)
        owners = np.concatenate(owners) if owners else np.empty(0, dtype=np.int32)
        ids = np.concatenate(ids) if ids else np.empty(0, dtype=np.int64)
        order = BlockTrie.argsort_hashes(hashes)
        n_t = len(order)
        self.n_keys = n_t
        grid = grid_positions(n_t).astype(np.uint32) if n_t else np.empty(0, dtype=np.uint32)
        # rank r -> element order[r]
        for ci in range(len(tenant.copies)):
            sel = owners[order] == ci
            self.pos[ci][ids[order][sel]] = grid[sel]
        if keep:                                # only the keys parquet needs these (skipped above --keys_max rows)
            self.hashes_sorted = hashes[order]  # uint8 [n,32]
            self.owner_sorted = owners[order]
            self.id_sorted = ids[order]
        else:                                   # full-size traces: ~32 B per active key would stay resident for nothing
            self.hashes_sorted = self.owner_sorted = self.id_sorted = None
        del hashes, owners, ids, order
        self.base = np.uint64(tenant.slot) << np.uint64(SLOT_BITS)

    def keys(self, ci, block_ids):
        p = self.pos[ci][block_ids]
        if np.any(p == NOPOS):
            raise RuntimeError("block without a key in tenant %d copy %d" % (self.tenant.tid, ci))
        return self.base | p.astype(np.uint64)


def _hash_job(args):
    gi, offset = args
    return (gi, offset, _HASH_GCS[gi].trie.hashes_for_offset(offset))


_HASH_GCS = None


def precompute_hashes(gcs, active_tenants, log=None, procs=None):
    """Chain hashes of every active (group, copy offset) -- the one expensive Python loop of the
    emit phase (~7 s per 1.1M-block copy) -- computed in parallel with fork()ed workers (the tries
    are shared copy-on-write; no pickling). Returns {(gi, offset): uint8[n,32]}."""
    global _HASH_GCS
    jobs = sorted({(t.gi, cp.offset) for t in active_tenants for cp in t.copies})
    jobs = [j for j in jobs if j[1] != 0]        # offset 0 = the stored base hashes (free)
    out = {}
    if not jobs:
        return out
    import multiprocessing as mp
    import os
    _HASH_GCS = {i: gc for i, gc in enumerate(gcs)}
    n = procs or max(1, min(len(jobs), (os.cpu_count() or 2) - 1))
    if log is not None:
        log("emit: hashing %d copies in %d processes" % (len(jobs), n))
    try:
        ctx = mp.get_context("fork")
        with ctx.Pool(n) as pool:
            for k, (gi, off, H) in enumerate(pool.imap_unordered(_hash_job, jobs, chunksize=1)):
                out[(gi, off)] = H
                if log is not None and (k + 1) % 20 == 0:
                    log("emit: hashed %d / %d copies" % (k + 1, len(jobs)))
    except (ValueError, OSError):               # no fork (unlikely): sequential fallback
        for gi, off in jobs:
            out[(gi, off)] = _HASH_GCS[gi].trie.hashes_for_offset(off)
    return out


def emit(tenants, gcs, picks, states, cfg, writers, log=print, keep_requests=True, keep_keys=True):
    """Write ops (global order) and LOAD to every writer in `writers`. Returns a report dict with
    per-request rows (optional), per-key rows (optional) and per-tenant/shard tallies."""
    gc_by = {gc.group: gc for gc in gcs}
    active = {t.tid: t for t in tenants if t.active}
    for t in active.values():                     # tenant.gi must index `gcs` (plan and convert share the group order)
        assert gcs[t.gi].group == t.group, "group index mismatch between the plan and the chains"
    hash_cache = precompute_hashes(gcs, [t for t in active.values()], log)
    tk = {}
    for n_done, (tid, t) in enumerate(active.items()):
        tk[tid] = TenantKeys(t, gc_by[t.group], states, log, hash_cache, keep=keep_keys)
        t.n_keys = tk[tid].n_keys
        if log is not None and (n_done + 1) % 20 == 0:
            log("emit: keys ranked for %d / %d active tenants" % (n_done + 1, len(active)))
    reads = {}     # (tid, ci) -> uint32[n_g] read counts
    first_put = {}  # (tid, ci) -> int32[n_g] request index of the first RUN PUT (-1 = LOAD/never)
    for (tid, ci), st in states.items():
        reads[(tid, ci)] = np.zeros(len(st.present), dtype=np.uint32)
        first_put[(tid, ci)] = np.full(len(st.present), -1, dtype=np.int32)
    P = picks.arrays()
    n_req = len(P["tid"])
    vs = np.uint32(cfg.value_size)
    buf, buf_n, FLUSH = [], 0, 1 << 20
    op_start = np.zeros(n_req, dtype=np.int64)
    req_rows = {"n_get_hit": np.zeros(n_req, np.int32), "probe": np.zeros(n_req, np.int8),
                "n_put": np.zeros(n_req, np.int32), "context_tokens": np.zeros(n_req, np.int32),
                "approx": np.zeros(n_req, np.int8), "session_id": [None] * n_req}
    tally = {}
    total = 0
    for i in range(n_req):
        tid = int(P["tid"][i]); ci = int(P["ci"][i]); si = int(P["si"][i]); r = int(P["turn"][i]); k = int(P["k"][i])
        t = active[tid]
        gc = gc_by[t.group]
        sess, chains = gc.sessions[si]
        tc = chains[r]
        k_in = min(k, tc.n_in)                  # k = first absent block of the COMPLETED chain (schedule.request_ops)
        probe = 1 if k < tc.n_in else 0
        n_put = tc.n_complete - k
        n_get = k_in + probe
        n = n_get + n_put
        rec = np.zeros(n, dtype=OP_DTYPE)
        ids_get = tc.ids[:n_get]
        keys = tk[tid]
        if n_get:
            rec["key"][:n_get] = keys.keys(ci, ids_get)
            rec["op"][:n_get] = OP_GET
            if probe:
                rec["arg"][k_in] = 1
            reads[(tid, ci)][ids_get] += 1      # a chain never repeats a block id
        if n_put:
            ids_put = tc.ids[k:tc.n_complete]
            rec["key"][n_get:] = keys.keys(ci, ids_put)
            rec["op"][n_get:] = OP_PUT
            rec["arg"][n_get:] = vs
            fp = first_put[(tid, ci)]
            fp[ids_put] = np.where(fp[ids_put] < 0, i, fp[ids_put])
        if log is not None and i and i % 50000 == 0:
            log("emit: %d / %d requests, %d ops" % (i, n_req, total))
        rec["pos"] = i
        rec["stream"] = int(P["stream"][i])
        buf.append(rec); buf_n += n
        op_start[i] = total
        total += n
        req_rows["n_get_hit"][i] = k_in; req_rows["probe"][i] = probe; req_rows["n_put"][i] = n_put
        req_rows["context_tokens"][i] = tc.context_tokens; req_rows["approx"][i] = tc.approx
        req_rows["session_id"][i] = sess.sid
        tl = tally.setdefault(tid, {"ops": 0, "gets": 0, "probes": 0, "puts": 0, "reqs": 0})
        tl["ops"] += n; tl["gets"] += n_get; tl["probes"] += probe; tl["puts"] += n_put; tl["reqs"] += 1
        if buf_n >= FLUSH:
            chunk = np.concatenate(buf)
            for wr in writers:
                wr.write_ops(chunk)
            buf, buf_n = [], 0
    if buf:
        chunk = np.concatenate(buf)
        for wr in writers:
            wr.write_ops(chunk)
    # LOAD: slot order
    n_load = 0
    load_per_tenant = {}
    for t in sorted(tenants, key=lambda t: t.slot):
        if t.slot < 0:
            continue
        base = np.uint64(t.slot) << np.uint64(SLOT_BITS)
        if t.active:
            parts = []
            for ci in range(len(t.copies)):
                ini = np.flatnonzero(states[(t.tid, ci)].initial)
                if len(ini):
                    parts.append(tk[t.tid].keys(ci, ini))
            ks = np.sort(np.concatenate(parts)) if parts else np.empty(0, dtype=np.uint64)
        else:
            n_g = len(gc_by[t.group].trie)
            ks = base | grid_positions(n_g)
        for wr in writers:
            wr.write_load(ks, cfg.value_size)
        n_load += len(ks)
        load_per_tenant[t.tid] = len(ks)
    rep = {"n_ops": total, "n_load": n_load, "op_start": op_start, "tally": tally,
           "load_per_tenant": load_per_tenant, "req_rows": req_rows if keep_requests else None,
           "tenant_keys": tk if keep_keys else None, "reads": reads, "first_put": first_put}
    return rep
