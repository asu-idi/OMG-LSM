"""Tenant plan and key-slot layout.

Tenant = (natural group) x (copies). Active tenants are the ServeGen clients in rank order; the
group a client gets is the SMALLEST group whose one-copy RUN supply (ops) covers the client's demand
(share x run_ops); a demand above the largest group's supply gets ceil(demand/supply) copies of the
largest group (with a safety factor). Cold tenants are single copies that only ever get LOADed; their
number pads the DB to the size target and their group mix mirrors the dataset's session mix.

Layout: slot = 2^32 keys per tenant, key = slot << 32 | pos. Shard s0 = lower half of the slots, s1 =
upper half. The smallest-share active tenants go to s1 until they carry --s1_load_frac of the load;
on s0 the move set M is the top-share prefix whose load is closest to --move_load_frac of s0's; the
s0 slot order is [other s0 tenants][M + cold filler][holes] so the moved range is one contiguous
key range ending at the shard boundary; holes make the slot count a multiple of 8 (ALIGN_GROUPS
grid) and put the shard boundary on a slot boundary.
"""
import math

import numpy as np

from .lmcache import GROUP_ORDER, group_name
from .tokenize import VOCAB

SLOT_BITS = 32
SLOT = 1 << SLOT_BITS


class CopySpec:
    __slots__ = ("group", "gi", "copy_idx", "offset", "perm", "n_load", "active")

    def __init__(self, group, gi, copy_idx, perm, n_load, active):
        self.group = group
        self.gi = gi
        self.copy_idx = copy_idx          # global index within the group (hot + cold)
        self.offset = copy_idx * VOCAB    # token-id offset (SARP replication rule)
        self.perm = perm                  # session permutation (indices into the group's sessions)
        self.n_load = n_load              # first n_load sessions of perm are history (LOAD)
        self.active = active

    @property
    def load_sessions(self):
        return self.perm[:self.n_load]

    @property
    def run_sessions(self):
        return self.perm[self.n_load:]


class Tenant:
    __slots__ = ("tid", "rank", "client_id", "share", "group", "gi", "copies", "k_slots",
                 "slot", "shard", "in_move", "demand_ops", "supply_ops", "n_keys")

    def __init__(self, tid, rank, client_id, share, group, gi):
        self.tid = tid
        self.rank = rank              # ServeGen rank (None for cold)
        self.client_id = client_id
        self.share = share            # 0 for cold
        self.group = group
        self.gi = gi
        self.copies = []
        self.k_slots = 0
        self.slot = -1
        self.shard = -1
        self.in_move = False
        self.demand_ops = 0.0
        self.supply_ops = 0.0
        self.n_keys = 0

    @property
    def active(self):
        return self.share > 0

    @property
    def name(self):
        return ("T%03d_r%03d_c%d_%s" % (self.tid, self.rank, self.client_id, group_name(self.group))
                if self.active else "C%03d_%s" % (self.tid, group_name(self.group)))


def rng_for(seed, *parts):
    return np.random.default_rng([int(seed) & 0xFFFFFFFF] + [int(p) & 0xFFFFFFFF for p in parts])


def largest_remainder(weights, total):
    """Integer allocation of `total` items proportional to weights (deterministic)."""
    w = np.asarray(weights, dtype=float)
    if total <= 0 or w.sum() <= 0:
        return [0] * len(w)
    raw = w / w.sum() * total
    base = np.floor(raw).astype(int)
    rem = total - int(base.sum())
    order = np.argsort(-(raw - base), kind="stable")
    for i in order[:rem]:
        base[i] += 1
    return [int(x) for x in base]


def plan_tenants(group_info, clients, cfg, seed):
    """group_info: {group: {"n_sessions", "n_blocks", "ops_total"}} (ops_total = GET+PUT ops of one
    copy when ALL its turns run, from the SARP-mode replay). clients: servegen.Client list.
    cfg: namespace with run_ops, load_frac, copy_safety, k_total, cold_copies | target_db_gb +
    bytes_per_key. Returns (tenants, groups_used) with copies and k_slots set, slots unassigned."""
    if not (0.0 <= cfg.load_frac < 1.0):
        raise ValueError("--load_frac must be in [0, 1): %r" % (cfg.load_frac,))
    if not (cfg.copy_safety > 0 and cfg.run_ops > 0 and cfg.k_total >= 1):
        raise ValueError("--copy_safety > 0, --run_ops > 0 and --k_total >= 1 are required")
    groups = [g for g in GROUP_ORDER if g in group_info] + [g for g in group_info if g not in GROUP_ORDER]
    gidx = {g: i for i, g in enumerate(groups)}
    # one unit for demand and supply: REQUESTS. The stride scheduler hands out requests in share
    # proportion, and a group's RUN requests per copy are (1 - load_frac) x its turns; the mean
    # ops/request of the assigned mix converts run_ops into requests (iterated to a fixed point).
    turns = {g: group_info[g]["turns"] for g in groups}
    opr = {g: group_info[g]["ops_total"] / max(1, turns[g]) for g in groups}   # ops per request
    supply_req = {g: (1.0 - cfg.load_frac) * turns[g] for g in groups}       # requests per copy
    by_supply = sorted(groups, key=lambda g: supply_req[g])
    copy_counter = {g: 0 for g in groups}
    tenants = []

    def new_copy(g, active):
        ci = copy_counter[g]
        copy_counter[g] += 1
        n = group_info[g]["n_sessions"]
        perm = rng_for(seed, 1, gidx[g], ci).permutation(n)
        n_load = int(math.floor(cfg.load_frac * n)) if active else n
        return CopySpec(g, gidx[g], ci, perm, n_load, active)

    def eff_supply_req(g, n_copies, k_slots):
        """RUN requests one tenant of n copies can serve: the warm start consumes about half of the
        first K_t sessions as history, so those sessions bring only half their turns."""
        n = group_info[g]["n_sessions"]
        n_run = max(1, n - int(math.floor(cfg.load_frac * n))) * n_copies
        warm = (0.5 * min(k_slots, n_run) / n_run) if cfg.warm_start else 0.0
        return supply_req[g] * n_copies * (1.0 - warm)

    def assign(mean_opr):
        plan = []
        run_req = cfg.run_ops / mean_opr
        for c in clients:
            demand_req = c.share * run_req
            k_slots = max(1, int(round(c.share * cfg.k_total)))
            choice = None
            for g in by_supply:                   # smallest group that fits with ONE copy
                if eff_supply_req(g, 1, k_slots) >= demand_req * cfg.copy_safety:
                    choice = (g, 1)
                    break
            if choice is None:                    # else copies of the largest group (closed form)
                g = by_supply[-1]
                n_copies = max(1, int(math.ceil(demand_req * cfg.copy_safety / eff_supply_req(g, 1, k_slots))))
                while eff_supply_req(g, n_copies, k_slots) < demand_req * cfg.copy_safety:
                    n_copies += 1
                choice = (g, n_copies)
            plan.append((c, choice[0], choice[1], k_slots, demand_req))
        mix = sum(c.share * opr[g] for c, g, _, _, _ in plan)
        return plan, mix

    mean_opr = sum(opr[g] * turns[g] for g in groups) / max(1, sum(turns.values()))
    for _ in range(8):                            # fixed point of the assigned mix's ops/request
        plan, mix = assign(mean_opr)
        if abs(mix - mean_opr) <= 1e-6 * mean_opr:
            break
        mean_opr = mix
    for c, g, n_copies, k_slots, demand_req in plan:
        t = Tenant(len(tenants), c.rank, c.client_id, c.share, g, gidx[g])
        t.demand_ops = demand_req * opr[g]
        t.supply_ops = eff_supply_req(g, n_copies, k_slots) * opr[g]
        t.copies = [new_copy(g, True) for _ in range(n_copies)]
        t.k_slots = k_slots
        tenants.append(t)
    # cold copies
    active_keys = sum(len(t.copies) * group_info[t.group]["n_blocks"] for t in tenants)
    if cfg.cold_copies is not None:
        n_cold = int(cfg.cold_copies)
    else:
        target_keys = cfg.target_db_gb * 1e9 / cfg.bytes_per_key
        mix = np.array([group_info[g]["n_sessions"] for g in groups], dtype=float)
        mean_blocks = float(np.dot(mix / mix.sum(), [group_info[g]["n_blocks"] for g in groups]))
        n_cold = max(0, int(round((target_keys - active_keys) / mean_blocks)))
    per_group = largest_remainder([group_info[g]["n_sessions"] for g in groups], n_cold)
    cold_specs = []
    for g, n in zip(groups, per_group):
        cold_specs += [g] * n
    # interleave groups in the cold list so any contiguous filler block is a mix (deterministic)
    cold_order = []
    lists = {g: [g] * n for g, n in zip(groups, per_group)}
    while any(lists.values()):
        for g in groups:
            if lists[g]:
                cold_order.append(lists[g].pop())
    for g in cold_order:
        t = Tenant(len(tenants), None, None, 0.0, g, gidx[g])
        t.copies = [new_copy(g, False)]
        tenants.append(t)
    for t in tenants:
        t.n_keys = len(t.copies) * group_info[t.group]["n_blocks"]  # upper bound; refined after sim
    return tenants, groups


def _lcm(a, b):
    return a * b // math.gcd(a, b)


def assign_layout(tenants, cfg, bytes_per_key, load=None):
    """Sets tenant.slot/shard/in_move; returns the layout dict. Uses tenant.n_keys (set after the
    simulation for active tenants: LOAD + RUN PUT keys) for the data-mass targets, and `load`
    ({tid: KV ops served in the simulation}; default = request share) for the load targets --
    ops per request differ by group, so the moved LOAD must be measured in ops."""
    weight = {t.tid: (float(load.get(t.tid, 0)) if load is not None else t.share) for t in tenants}
    active = sorted([t for t in tenants if t.active], key=lambda t: (-weight[t.tid], t.tid))
    cold = [t for t in tenants if not t.active]
    tot_share = sum(weight[t.tid] for t in active) or 1.0
    # s1: smallest shares until >= s1_load_frac
    s1, acc = [], 0.0
    for t in reversed(active):
        if acc >= cfg.s1_load_frac * tot_share or len(s1) >= len(active) - 1:
            break
        s1.append(t)
        acc += weight[t.tid]
    s1_set = set(t.tid for t in s1)
    s0 = [t for t in active if t.tid not in s1_set]
    s0_share = sum(weight[t.tid] for t in s0) or 1.0
    # move set: top-load prefix of s0 closest to move_load_frac of s0's load
    best_m, best_err, cum = 0, float("inf"), 0.0
    for i, t in enumerate(s0):
        cum += weight[t.tid]
        err = abs(cum / s0_share - cfg.move_load_frac)
        if err < best_err:
            best_m, best_err = i + 1, err
    M = s0[:best_m]
    s0_rest = s0[best_m:]
    # cold filler by data mass
    keys_M = sum(t.n_keys for t in M)
    keys_rest = sum(t.n_keys for t in s0_rest)
    keys_s1 = sum(t.n_keys for t in s1)
    keys_cold_total = sum(t.n_keys for t in cold)
    total_keys = keys_M + keys_rest + keys_s1 + keys_cold_total
    move_target = (cfg.move_gb_lo + cfg.move_gb_hi) / 2 * 1e9 / bytes_per_key
    need_move = max(0.0, move_target - keys_M)
    s0_target = cfg.s0_data_frac * total_keys
    need_rest = max(0.0, s0_target - keys_M - need_move - keys_rest)
    fill = {"move": [], "rest": [], "s1": []}
    need = {"move": need_move, "rest": need_rest, "s1": float("inf")}
    got = {"move": 0.0, "rest": 0.0, "s1": 0.0}
    for t in cold:
        # region with the largest remaining need (s1 takes the remainder)
        cand = [(need[r] - got[r], r) for r in ("move", "rest") if got[r] < need[r]]
        r = max(cand)[1] if cand else "s1"
        fill[r].append(t)
        got[r] += t.n_keys
    # Slot grid: N_slot is a multiple of lcm(L0_BUCKETS, ALIGN_GROUPS, 2) so every engine L0 bucket
    # (BucketOf: ceil(i*key_space/count)) and every ALIGN_GROUPS cut is a whole number of slots; the
    # shard boundary (N_slot/2) is a bucket boundary (even bucket counts); the move range [lo, half) is
    # bucket-aligned too (lo rounded DOWN to a bucket multiple, the gap is hole slots inside the moved
    # range). Rename-mode relink (lock-OMG) must not see an L0 file straddling the move boundary.
    l0b = max(1, int(getattr(cfg, "l0_buckets", 112)))
    agr = max(1, int(getattr(cfg, "align_groups", 8)))
    grid = _lcm(_lcm(l0b, agr), 2)
    s0_rest_slots = s0_rest + fill["rest"]
    m_block = M + fill["move"]
    s1_slots = s1 + fill["s1"]
    n_slot = grid * max(1, int(math.ceil(2.0 * max(len(s0_rest_slots) + len(m_block), len(s1_slots), 1) / grid)))
    while True:
        half = n_slot // 2
        bucket = n_slot // l0b
        m_start = half - len(m_block)
        move_lo_slot = (m_start // bucket) * bucket
        if move_lo_slot >= len(s0_rest_slots):
            break
        n_slot += grid
    for i, t in enumerate(s0_rest_slots):
        t.slot, t.shard = i, 0
    for i, t in enumerate(m_block):
        t.slot, t.shard = m_start + i, 0
    for i, t in enumerate(s1_slots):
        t.slot, t.shard = half + i, 1
    move_hi_slot = half
    for t in m_block:
        t.in_move = True
    key_space = n_slot * SLOT
    layout = {
        "slot_bits": SLOT_BITS, "n_slot": n_slot, "key_space": key_space,
        "shard_boundary_key": half * SLOT, "shards": 2,
        "l0_buckets": l0b, "align_groups": agr, "slots_per_bucket": bucket, "slot_grid": grid,
        "move_slots": [move_lo_slot, move_hi_slot],
        "move_lo_key": move_lo_slot * SLOT, "move_hi_key": move_hi_slot * SLOT,
        "align_boundaries": [move_lo_slot * SLOT, move_hi_slot * SLOT],
        "s1_load_frac_target": cfg.s1_load_frac, "move_load_frac_target": cfg.move_load_frac,
        "s0_active": len(s0), "s1_active": len(s1), "move_active": len(M),
        "cold_in_move": len(fill["move"]), "cold_in_s0_rest": len(fill["rest"]), "cold_in_s1": len(fill["s1"]),
        "holes_s0": half - len(s0_rest_slots) - len(m_block), "holes_in_move": m_start - move_lo_slot,
        "holes_s1": half - len(s1_slots),
        "keys": {"move_active": keys_M, "move_cold": got["move"], "s0_rest_active": keys_rest,
                 "s0_rest_cold": got["rest"], "s1_active": keys_s1, "s1_cold": got["s1"], "total": total_keys},
        "bytes_per_key_assumed": bytes_per_key,
        "load_weights": "simulated KV ops" if load is not None else "request share",
        "share": {"s0": s0_share / tot_share, "s1": acc / tot_share,
                  "move_of_all": sum(weight[t.tid] for t in M) / tot_share,
                  "move_of_s0": sum(weight[t.tid] for t in M) / s0_share if s0_share else 0.0},
    }
    return layout
