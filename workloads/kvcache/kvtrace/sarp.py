"""SARP-mode replay: no tenants, no copies, one index per group
(one h_0 per model), sessions served round-robin by turn -- every session's turn 1, then every
session's turn 2, ... (SARP §6.1) -- each turn matching its context block by block until the first
miss and then inserting its completed chain. Token hit rate = reused prompt tokens / arriving prompt
tokens (SARP §6.4, exact block-level matching). LMCache-Agent reference: 96.69 % (SARP Table 3)."""
import numpy as np

from .chain import BLOCK


def first_miss(present, ids, n):
    """k = index of the first absent block among ids[:n] (== n if all present). `present` is a
    boolean numpy array indexed by block id. The present set is prefix-closed along every chain
    (a block is inserted together with its whole missing suffix), so one vectorized lookup over the
    COMPLETED chain gives both the GET prefix (min(k, n_in)) and the PUT start (k)."""
    if n == 0:
        return 0
    hit = present[ids[:n]]
    miss = np.flatnonzero(~hit)
    return int(miss[0]) if len(miss) else n


def request_ops(present, tc):
    """(k, k_in, probe, n_put) of one request against `present` and mark its new blocks present.
    k = first absent block of the completed chain; GET h_1..h_{k_in} with k_in = min(k, n_in); one
    expected-miss probe GET at h_{k_in+1} iff k < n_in; PUT h_{k+1}..h_{n_complete} (all new -- an
    all-hit input whose output blocks already exist, e.g. a twin session, PUTs nothing)."""
    k = first_miss(present, tc.ids, tc.n_complete)
    k_in = min(k, tc.n_in)
    probe = 1 if k < tc.n_in else 0
    n_put = tc.n_complete - k
    if n_put:
        present[tc.ids[k:tc.n_complete]] = True
    return k, k_in, probe, n_put


def sarp_replay(group_chains):
    """group_chains: list of GroupChains (all groups). Returns dict of totals and per-group rows."""
    present = {gc.group: np.zeros(len(gc.trie), dtype=bool) for gc in group_chains}
    per = {}
    tot = {"prompt_tokens": 0, "reused_tokens": 0, "turns": 0, "gets": 0, "probes": 0, "puts": 0,
           "all_hit_turns": 0}
    # round-robin by turn index across ALL sessions in dataset order
    items = []
    for gc in group_chains:
        for s, chains in gc.sessions:
            items.append((s.first_row, gc.group, chains))
    items.sort(key=lambda x: x[0])
    max_turns = max(len(c) for _, _, c in items) if items else 0
    for r in range(max_turns):
        for _, g, chains in items:
            if r >= len(chains):
                continue
            tc = chains[r]
            k, k_in, probe, puts = request_ops(present[g], tc)
            reused = k_in * BLOCK
            row = per.setdefault(g, {"prompt_tokens": 0, "reused_tokens": 0, "turns": 0, "gets": 0,
                                     "probes": 0, "puts": 0, "all_hit_turns": 0})
            for d in (row, tot):
                d["prompt_tokens"] += tc.context_tokens
                d["reused_tokens"] += reused
                d["turns"] += 1
                d["gets"] += k_in + probe
                d["probes"] += probe
                d["puts"] += puts
                d["all_hit_turns"] += (1 - probe)
    tot["token_hit_rate"] = tot["reused_tokens"] / tot["prompt_tokens"] if tot["prompt_tokens"] else 0.0
    for g, row in per.items():
        row["token_hit_rate"] = row["reused_tokens"] / row["prompt_tokens"] if row["prompt_tokens"] else 0.0
    return tot, per
