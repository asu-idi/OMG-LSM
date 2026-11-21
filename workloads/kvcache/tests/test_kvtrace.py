"""Deterministic unit tests for the converter on SYNTHETIC sessions -- no
dataset, no tokenizer file needed. Run:  python -I -m unittest discover -s tests -v
(from llm_kv_trace/; the real-data checks 6-7 are produced by convert.py's validation_<cfg>.md)."""
import hashlib
import os
import shutil
import sys
import tempfile
import types
import unittest

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from kvtrace.chain import BLOCK, BlockTrie, h0_for_model  # noqa: E402
from kvtrace.emit import emit, grid_positions  # noqa: E402
from kvtrace.plan import SLOT, assign_layout, plan_tenants  # noqa: E402
from kvtrace.rtrace import OP_GET, OP_PUT, RtraceV1Writer, RtraceV2Writer, read_ops_v2, read_v1, validate  # noqa: E402
from kvtrace.sarp import first_miss, request_ops, sarp_replay  # noqa: E402
from kvtrace.schedule import simulate  # noqa: E402
from kvtrace.servegen import Client  # noqa: E402
from kvtrace.sessions import build_group_chains  # noqa: E402
from kvtrace.tokenize import BOS, EOS  # noqa: E402


class FakeStore:
    """Message store with a toy tokenizer: each character -> one token id (3..), role header = one id."""

    def __init__(self):
        self.ids = {}
        self.tokens = []
        self.lengths = []
        self.roles = []

    def msg(self, role, text):
        key = (role, text)
        i = self.ids.get(key)
        if i is None:
            hdr = {"system": 100, "user": 101, "assistant": 102, "tool": 103}[role]
            t = np.array([hdr] + [3 + (ord(c) % 1000) for c in text] + [EOS], dtype=np.int32)
            i = len(self.tokens)
            self.ids[key] = i
            self.tokens.append(t)
            self.lengths.append(len(t))
            self.roles.append(role)
        return i


class FakeTurn:
    def __init__(self, msg_ids, output_length):
        self.msg_ids = np.array(msg_ids, dtype=np.int32)
        self.output_length = output_length


class FakeSession:
    def __init__(self, sid, group, turns, first_row):
        self.sid = sid
        self.group = group
        self.model = group[1]
        self.turns = turns
        self.first_row = first_row


def make_session(store, sid, group, sys_text, user_texts, assistant_texts, first_row, drop_assistant_at=()):
    """A cumulative agent session: system, then per turn a user message; the next turn's input
    contains the previous assistant reply unless that turn index is in drop_assistant_at."""
    msgs = [store.msg("system", sys_text)]
    turns = []
    for i, (u, a_) in enumerate(zip(user_texts, assistant_texts)):
        msgs.append(store.msg("user", u))
        turns.append(FakeTurn(list(msgs), len(a_)))
        if i not in drop_assistant_at:
            msgs.append(store.msg("assistant", a_))
    return FakeSession(sid, group, turns, first_row)


def text(n, seed):
    rng = np.random.default_rng(seed)
    return "".join(chr(97 + int(x)) for x in rng.integers(0, 26, n))


G1 = ("swebench", "modelA")
G2 = ("gaia", "modelB")


def build_world(n_sessions=6, turns=4, seed=1):
    store = FakeStore()
    sessions = []
    sysp = text(400, 999)
    for s in range(n_sessions):
        users = [text(60 + 7 * t, seed * 1000 + s * 10 + t) for t in range(turns)]
        assts = [text(40 + 5 * t, seed * 7777 + s * 10 + t) for t in range(turns)]
        sessions.append(make_session(store, "sess%d" % s, G1, sysp, users, assts, s, drop_assistant_at=(1,) if s == 0 else ()))
    return store, sessions


def cfg_ns(**kw):
    d = dict(run_ops=4000, load_frac=0.5, copy_safety=1.0, k_total=4, cold_copies=2, target_db_gb=0, bytes_per_key=50.0,
             s1_load_frac=0.0, move_load_frac=0.5, move_gb_lo=0, move_gb_hi=0, s0_data_frac=0.7, value_size=32,
             stream="session", warm_start=0)
    d.update(kw)
    return types.SimpleNamespace(**d)


class ChainTests(unittest.TestCase):
    def test_same_prefix_same_hash_one_token_differs_all_after(self):  # §7.1
        trie = BlockTrie("m")
        a = np.arange(16 * 5).reshape(5, 16)
        b = a.copy(); b[2, 3] += 1
        ia = trie.extend(BlockTrie.ROOT, a)
        ib = trie.extend(BlockTrie.ROOT, b)
        self.assertEqual(ia[:2], ib[:2])
        self.assertTrue(all(x != y for x, y in zip(ia[2:], ib[2:])))
        H = trie.hashes_for_offset(0)
        self.assertTrue(np.array_equal(H[ia[1]], H[ib[1]]))
        self.assertFalse(np.array_equal(H[ia[2]], H[ib[2]]))
        # hashes are the spec formula
        h = h0_for_model("m")
        for i in range(5):
            h = hashlib.sha256(h + a[i].astype("<u4").tobytes()).digest()
            self.assertEqual(H[ia[i]].tobytes(), h)
        # offsets change every hash but keep the structure
        H2 = trie.hashes_for_offset(32000)
        self.assertTrue(all(not np.array_equal(H2[i], H[i]) for i in range(len(H))))
        self.assertEqual(len(set(r.tobytes() for r in H2)), len(H2))
        h = hashlib.sha256(h0_for_model("m") + (a[0] + 32000).astype("<u4").tobytes()).digest()
        self.assertEqual(H2[ia[0]].tobytes(), h)
        # byte-order argsort
        order = BlockTrie.argsort_hashes(H2)
        rows = [H2[i].tobytes() for i in order]
        self.assertEqual(rows, sorted(rows))

    def test_message_level_prefix_property(self):  # §7.2
        store, sessions = build_world(n_sessions=2)
        gc = build_group_chains(G1, G1[1], sessions, store)
        s, chains = gc.sessions[1]      # session without dropped assistants
        for r in range(len(chains) - 1):
            comp = chains[r].ids                       # completed chain of turn r
            nxt = chains[r + 1].ids[:chains[r + 1].n_in]
            self.assertTrue(len(nxt) >= len(comp))
            self.assertTrue(np.array_equal(nxt[:len(comp)], comp), "turn %d completed chain is not a prefix of turn %d input" % (r, r + 1))
            self.assertEqual(chains[r].approx, 0)
        # session 0 dropped the assistant of turn 1 -> approx, synthetic blocks, next turn branches off T_r
        s0, ch0 = gc.sessions[0]
        self.assertEqual(ch0[1].approx, 1)
        self.assertEqual(ch0[0].approx, 0)
        self.assertTrue(np.array_equal(ch0[2].ids[:ch0[1].n_in], ch0[1].ids[:ch0[1].n_in]))
        self.assertEqual(gc.stats["approx_no_assistant"], 1)
        self.assertEqual(gc.stats["approx_last"], 2)

    def test_first_miss_and_puts(self):  # §7.3, §7.4
        store, sessions = build_world(n_sessions=3)
        gc = build_group_chains(G1, G1[1], sessions, store)
        present = np.zeros(len(gc.trie), dtype=bool)
        s, chains = gc.sessions[0]
        tc = chains[0]
        self.assertEqual(first_miss(present, tc.ids, tc.n_in), 0)       # empty index: miss at block 1
        k, k_in, probe, n_put = request_ops(present, tc)               # GET nothing, probe block 1, PUT the whole chain
        self.assertEqual((k, k_in, probe, n_put), (0, 0, 1, tc.n_complete))
        self.assertTrue(np.all(present[tc.ids]))
        k = first_miss(present, chains[1].ids, chains[1].n_in)
        self.assertEqual(k, tc.n_complete)                              # next turn hits exactly the completed chain
        # a twin request (same completed chain) PUTs nothing even though every input block hits
        k2, k_in2, probe2, n_put2 = request_ops(present, tc)
        self.assertEqual((k2, k_in2, probe2, n_put2), (tc.n_complete, tc.n_in, 0, 0))
        # a second session sharing the system prompt hits the shared prefix only
        s2, ch2 = gc.sessions[1]
        k2 = first_miss(present, ch2[0].ids, ch2[0].n_in)
        self.assertGreater(k2, 0)
        self.assertLess(k2, ch2[0].n_in)
        self.assertTrue(np.array_equal(ch2[0].ids[:k2], tc.ids[:k2]))
        # SARP replay: sharing between sessions (second session's turn 1 hits the system prompt)
        tot, per = sarp_replay([gc])
        self.assertGreater(tot["token_hit_rate"], 0.5)
        self.assertEqual(tot["turns"], 12)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        base = os.path.join(os.path.dirname(HERE), "out")
        os.makedirs(base, exist_ok=True)   # a fresh copy of the converter (rsync without out/) must still run the tests
        self.tmp = tempfile.mkdtemp(prefix="kvtrace_test_", dir=base)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_pipeline(self, out, seed=5, fmt="both", **kw):
        store, sessions = build_world(n_sessions=6)
        gc = build_group_chains(G1, G1[1], sessions, store)
        gcs = [gc]
        tot, per = sarp_replay(gcs)
        info = {G1: {"n_sessions": 6, "n_blocks": len(gc.trie), "turns": per[G1]["turns"],
                     "ops_total": per[G1]["gets"] + per[G1]["puts"]}}
        clients = [Client(1, 61, 10.0, 0.6), Client(2, 142, 5.0, 0.3), Client(3, 148, 1.0, 0.1)]
        cfg = cfg_ns(**kw)
        tenants, groups = plan_tenants(info, clients, cfg, seed)
        picks, states, rt, total = simulate(tenants, gcs, cfg, seed, log=lambda *a: None)
        for t in tenants:
            if t.active:
                t.n_keys = int(sum(np.count_nonzero(states[(t.tid, ci)].present) for ci in range(len(t.copies))))
        layout = assign_layout(tenants, cfg, 50.0, load={tid: s["ops"] for tid, s in rt.items()})
        writers = []
        p2 = os.path.join(out, "t.rtrace"); p1 = os.path.join(out, "t.v1.rtrace")
        if fmt in ("v2", "both"):
            writers.append(RtraceV2Writer(p2, layout["key_space"]))
        if fmt in ("v1", "both"):
            writers.append(RtraceV1Writer(p1, layout["key_space"]))
        rep = emit(tenants, gcs, picks, states, cfg, writers, log=lambda *a: None)
        for w in writers:
            w.close()
        return dict(tenants=tenants, layout=layout, picks=picks, states=states, rep=rep, p2=p2, p1=p1, gc=gc, rt=rt)

    def test_tenant_separation_and_copy_disjointness(self):  # §7.5
        os.makedirs(os.path.join(self.tmp, "a"))
        R = self.run_pipeline(os.path.join(self.tmp, "a"))
        h, ops, load = read_ops_v2(R["p2"])
        slots = ops["key"] >> np.uint64(32)
        tmap = {t.slot: t for t in R["tenants"]}
        # every op key lies in its tenant's slot; same content, different tenant => different keys
        P = R["picks"].arrays()
        pos = 0
        for i in range(len(P["tid"])):
            n = int(P["n_ops"][i])
            t = next(t for t in R["tenants"] if t.tid == int(P["tid"][i]))
            self.assertTrue(np.all(slots[pos:pos + n] == t.slot))
            pos += n
        # two active tenants of the same group never share a key; copies inside a tenant never share a key
        keys_by_slot = {}
        for s in np.unique(slots):
            keys_by_slot[int(s)] = set(ops["key"][slots == s].tolist())
        ss = sorted(keys_by_slot)
        for i in range(len(ss)):
            for j in range(i + 1, len(ss)):
                self.assertFalse(keys_by_slot[ss[i]] & keys_by_slot[ss[j]])
        for t in R["tenants"]:
            if t.active and len(t.copies) > 1:
                tk = R["rep"]["tenant_keys"][t.tid]
                sets = [set(tk.pos[ci][tk.pos[ci] != 0xFFFFFFFF].tolist()) for ci in range(len(t.copies))]
                for a_ in range(len(sets)):
                    for b_ in range(a_ + 1, len(sets)):
                        self.assertFalse(sets[a_] & sets[b_])
        # LOAD keys are strictly increasing and sit in their slots; the validator agrees
        self.assertTrue(np.all(np.diff(load["key"].astype(np.int64)) > 0))
        validate(R["p2"], R["layout"]["key_space"])
        validate(R["p1"], R["layout"]["key_space"])
        # the probe GET is the only GET with arg 1, and it is followed by PUTs of the same request
        g = ops[ops["op"] == OP_GET]
        self.assertTrue(np.all(g["arg"] <= 1))
        # per request: GETs then PUTs (same pos), and GET count = k + probe
        rr = R["rep"]["req_rows"]
        for i in range(min(50, len(P["tid"]))):
            sel = ops[ops["pos"] == i]
            n_get = int(np.count_nonzero(sel["op"] == OP_GET)); n_put = int(np.count_nonzero(sel["op"] == OP_PUT))
            self.assertEqual(n_get, int(rr["n_get_hit"][i]) + int(rr["probe"][i]))
            self.assertEqual(n_put, int(rr["n_put"][i]))
            ops_order = sel["op"]
            if n_get and n_put:
                self.assertTrue(np.all(ops_order[:n_get] == OP_GET) and np.all(ops_order[n_get:] == OP_PUT))
        # v1 twin holds the same records split by type
        h1, arrs = read_v1(R["p1"])
        self.assertEqual(len(arrs["put"]), int(np.count_nonzero(ops["op"] == OP_PUT)))
        self.assertEqual(len(arrs["get"]), int(np.count_nonzero(ops["op"] == OP_GET)))
        self.assertTrue(np.array_equal(arrs["load"]["key"], load["key"]))

    def test_replay_consistency_hits_exist(self):
        """Replaying the v2 file against a perfect in-order KV: every arg=0 GET finds its key (it was
        LOADed or PUT earlier in the file) and every arg=1 probe misses -- the virtual index and the
        emitted stream agree."""
        os.makedirs(os.path.join(self.tmp, "b"))
        R = self.run_pipeline(os.path.join(self.tmp, "b"), warm_start=1)
        h, ops, load = read_ops_v2(R["p2"])
        kv = set(load["key"].tolist())
        for rec in ops:
            if rec["op"] == OP_PUT:
                kv.add(int(rec["key"]))
            else:
                if rec["arg"] == 0:
                    self.assertIn(int(rec["key"]), kv)
                else:
                    self.assertNotIn(int(rec["key"]), kv)

    def test_layout_invariants(self):
        os.makedirs(os.path.join(self.tmp, "c"))
        R = self.run_pipeline(os.path.join(self.tmp, "c"), s1_load_frac=0.15, l0_buckets=112, align_groups=8)
        L = R["layout"]
        self.assertEqual(L["n_slot"] % 112, 0)
        self.assertEqual(L["n_slot"] % 8, 0)
        self.assertEqual(L["shard_boundary_key"], L["n_slot"] // 2 * SLOT)
        self.assertTrue(0 <= L["move_lo_key"] < L["move_hi_key"] <= L["shard_boundary_key"])
        # bucket alignment: move_lo, the shard boundary and move_hi (== shard boundary) are L0-bucket multiples
        self.assertEqual(L["move_slots"][0] % L["slots_per_bucket"], 0)
        self.assertEqual(L["move_slots"][1] % L["slots_per_bucket"], 0)
        self.assertEqual(L["move_hi_key"], L["shard_boundary_key"])
        for t in R["tenants"]:
            self.assertTrue(0 <= t.slot < L["n_slot"])
            self.assertEqual(t.shard, 0 if t.slot < L["n_slot"] // 2 else 1)
            self.assertEqual(t.in_move, L["move_slots"][0] <= t.slot < L["move_slots"][1])
        slots = [t.slot for t in R["tenants"]]
        self.assertEqual(len(slots), len(set(slots)))
        # grid positions strictly increasing and < 2^32
        g = grid_positions(1000)
        self.assertTrue(np.all(np.diff(g.astype(np.int64)) > 0) and int(g[-1]) < SLOT)

    def test_shares_and_scheduler(self):
        os.makedirs(os.path.join(self.tmp, "d"))
        R = self.run_pipeline(os.path.join(self.tmp, "d"), run_ops=20000, k_total=6)
        tot = sum(v["ops"] for v in R["rep"]["tally"].values())
        act = [t for t in R["tenants"] if t.active]
        for t in act:
            got = R["rep"]["tally"][t.tid]["ops"] / tot
            self.assertLess(abs(got - t.share), 0.12, "tenant %s share %.3f vs %.3f" % (t.name, got, t.share))
        # streams: within one session stream the turns appear in order (pos increasing)
        h, ops, load = read_ops_v2(R["p2"])
        for s in np.unique(ops["stream"]):
            p = ops["pos"][ops["stream"] == s]
            self.assertTrue(np.all(np.diff(p.astype(np.int64)) >= 0))

    def test_determinism(self):  # §7.8
        os.makedirs(os.path.join(self.tmp, "e1")); os.makedirs(os.path.join(self.tmp, "e2"))
        A = self.run_pipeline(os.path.join(self.tmp, "e1"), warm_start=1)
        B = self.run_pipeline(os.path.join(self.tmp, "e2"), warm_start=1)
        def sha(p):
            with open(p, "rb") as f:
                return hashlib.sha256(f.read()).hexdigest()
        for k in ("p2", "p1"):
            self.assertEqual(sha(A[k]), sha(B[k]))
        os.makedirs(os.path.join(self.tmp, "e3"))
        C = self.run_pipeline(os.path.join(self.tmp, "e3"), seed=6, warm_start=1)
        self.assertNotEqual(sha(A["p2"]), sha(C["p2"]))

    def test_validator_rejects(self):  # §7.9 twin checks
        os.makedirs(os.path.join(self.tmp, "f"))
        R = self.run_pipeline(os.path.join(self.tmp, "f"), fmt="v2")
        with open(R["p2"], "rb") as f:
            raw = bytearray(f.read())
        def corrupt(mut):
            b = bytearray(raw); mut(b)
            p = os.path.join(self.tmp, "f", "bad.rtrace")
            with open(p, "wb") as f:
                f.write(b)
            with self.assertRaises(ValueError):
                validate(p, R["layout"]["key_space"])
        corrupt(lambda b: b.__setitem__(slice(0, 8), b"RTRACEXX"))
        corrupt(lambda b: b.__setitem__(slice(32, 40), (1).to_bytes(8, "little")))        # flags
        corrupt(lambda b: b.extend(b"\0" * 8))                                             # size
        corrupt(lambda b: b.__setitem__(48 + 20, 9))                                       # op code
        corrupt(lambda b: b.__setitem__(48 + 21, 1))                                       # pad
        with self.assertRaises(ValueError):
            validate(R["p2"], R["layout"]["key_space"] + 1)


if __name__ == "__main__":
    unittest.main()
