"""Global ordered stream = phase 1 of the conversion.

Tenant choice: deterministic stride scheduling (a min-heap of (pass, tid); pass += 1/w_t after each
request; ties broken by tid). Inside a tenant: K_t session slots served round-robin; a slot holds a
(copy, session, next turn); when its session ends it takes the tenant's next RUN session (copies
interleaved), and the tenant is exhausted when every slot has run dry (logged). The first K_t
sessions of a tenant start mid-way (warm start: their earlier turns are LOAD history) so the RUN does
not open with K_total fresh short contexts. Each request is matched against the tenant's virtual
index (one boolean bitmap per copy, infinite capacity, no deletes): GET h_1..h_k with k = first miss
(binary-free: the present set is prefix-closed, so one vectorized lookup gives k), one expected-miss
probe GET if k < n_in, then PUT h_k..h_{n_complete}. The picks are recorded compactly; phase 2 (emit)
turns them into RTRACE records once every key has its rank-based number.
"""
import heapq

import numpy as np

from .sarp import request_ops


class CopyState:
    __slots__ = ("present", "initial")

    def __init__(self, n_blocks):
        self.present = np.zeros(n_blocks, dtype=bool)
        self.initial = None


class Picks:
    """Columnar record of the RUN requests in global order."""

    def __init__(self):
        self.tid, self.ci, self.si, self.turn, self.k, self.stream, self.n_ops = [], [], [], [], [], [], []

    def add(self, tid, ci, si, turn, k, stream, n_ops):
        self.tid.append(tid); self.ci.append(ci); self.si.append(si); self.turn.append(turn)
        self.k.append(k); self.stream.append(stream); self.n_ops.append(n_ops)

    def __len__(self):
        return len(self.tid)

    def arrays(self):
        return {k: np.asarray(getattr(self, k), dtype=np.int64)
                for k in ("tid", "ci", "si", "turn", "k", "stream", "n_ops")}


def mark_history(present, chains, upto=None):
    for tc in (chains if upto is None else chains[:upto]):
        if len(tc.ids):
            present[tc.ids] = True


def interleave(lists):
    out = []
    n = max((len(L) for L in lists), default=0)
    for i in range(n):
        for ci, L in enumerate(lists):
            if i < len(L):
                out.append((ci, int(L[i])))
    return out


def simulate(tenants, gcs, cfg, seed, log=print):
    """Returns (picks, states {(tid, ci): CopyState}, tenant_stats {tid: dict}, total_ops)."""
    gc_by = {gc.group: gc for gc in gcs}
    active = [t for t in tenants if t.active]
    states = {}
    for t in active:
        gc = gc_by[t.group]
        for ci, cp in enumerate(t.copies):
            st = CopyState(len(gc.trie))
            for si in cp.load_sessions:
                mark_history(st.present, gc.sessions[int(si)][1])
            states[(t.tid, ci)] = st
    rt = {}
    stream_next = 1
    rng = np.random.default_rng([int(seed) & 0xFFFFFFFF, 7])
    for t in active:
        gc = gc_by[t.group]
        order = interleave([cp.run_sessions for cp in t.copies])
        slots = []
        for j in range(min(t.k_slots, len(order))):
            ci, si = order[j]
            chains = gc.sessions[si][1]
            start = int(rng.integers(0, len(chains))) if cfg.warm_start and len(chains) > 1 else 0
            if start > 0:
                mark_history(states[(t.tid, ci)].present, chains, start)
            stream = t.tid if cfg.stream == "tenant" else stream_next
            stream_next += 1
            slots.append([ci, si, start, stream])
        rt[t.tid] = {"order": order, "next": len(slots), "slots": slots, "rr": 0, "reqs": 0, "ops": 0,
                     "gets": 0, "probes": 0, "puts": 0, "hit_tokens": 0, "prompt_tokens": 0,
                     "sessions_started": len(slots), "exhausted_at_op": -1}
    for (tid, ci), st in states.items():
        st.initial = st.present.copy()
    tot_w = sum(t.share for t in active)
    w = {t.tid: t.share / tot_w for t in active}
    heap = [(0.0, t.tid) for t in active]
    heapq.heapify(heap)
    picks = Picks()
    total_ops = 0
    tmap = {t.tid: t for t in active}
    while total_ops < cfg.run_ops and heap:
        p, tid = heapq.heappop(heap)
        s = rt[tid]
        slots = s["slots"]
        if not slots:                              # (cannot happen: an empty tenant is never re-pushed)
            s["exhausted_at_op"] = total_ops
            continue
        idx = s["rr"] % len(slots)
        slot = slots[idx]
        ci, si, r, stream = slot
        t = tmap[tid]
        gc = gc_by[t.group]
        chains = gc.sessions[si][1]
        tc = chains[r]
        k, k_in, probe, n_put = request_ops(states[(tid, ci)].present, tc)
        n_ops = k_in + probe + n_put
        picks.add(tid, ci, si, r, k, stream, n_ops)
        total_ops += n_ops
        s["reqs"] += 1; s["ops"] += n_ops; s["gets"] += k_in + probe; s["probes"] += probe; s["puts"] += n_put
        s["hit_tokens"] += 16 * k_in; s["prompt_tokens"] += tc.context_tokens
        slot[2] = r + 1
        if slot[2] >= len(chains):
            if s["next"] < len(s["order"]):
                ci2, si2 = s["order"][s["next"]]
                s["next"] += 1
                stream2 = tid if cfg.stream == "tenant" else stream_next
                stream_next += 1
                slots[idx] = [ci2, si2, 0, stream2]
                s["sessions_started"] += 1
                s["rr"] = idx + 1
            else:
                del slots[idx]
                s["rr"] = idx
                if not slots:                      # this tenant has no RUN session left: say so once
                    s["exhausted_at_op"] = total_ops
                    continue                       # not re-pushed; the others absorb its share
        else:
            s["rr"] = idx + 1
        heapq.heappush(heap, (p + 1.0 / w[tid], tid))
    exhausted = [tid for tid, s in rt.items() if s["exhausted_at_op"] >= 0]
    if exhausted:
        log("[simulate] %d tenant(s) ran out of RUN sessions: %s" % (len(exhausted), exhausted[:20]))
    return picks, states, rt, total_ops
