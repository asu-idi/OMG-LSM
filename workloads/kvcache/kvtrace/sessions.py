"""Session token trunks and per-turn block chains.

For every session we keep one growing token "trunk" (the concatenation of its message tokens, BOS
first). Turn r's context T_r is a prefix of the trunk; when the next turn's message list extends this
one (24,105 of 24,113 consecutive pairs do) the trunk simply grows. Output recovery: if the first new
message of turn r+1 is an assistant message, that message IS turn r's output, so the completed
sequence of turn r (input + output) is again a prefix of the trunk and the next turn hits on all of
it. Otherwise (last turn of a session, or the agent framework dropped the reply: 7.4 % of pairs) the
output is modelled as output_length synthetic tokens -> ceil-to-block synthetic blocks that nobody
ever reads (approx=1), and the trunk continues from T_r without them.

Per turn we store the block ids of the COMPLETED chain (input blocks then output blocks) plus n_in,
so the replayer can emit GET h_1..h_k (k = first miss) and PUT h_k..h_{n_complete}.
"""
import numpy as np

from .chain import BLOCK, BlockTrie
from .tokenize import BOS


class TurnChain:
    __slots__ = ("ids", "n_in", "n_complete", "context_tokens", "output_tokens", "approx")

    def __init__(self, ids, n_in, n_complete, context_tokens, output_tokens, approx):
        self.ids = ids                    # int32 array, length n_complete (complete chain)
        self.n_in = n_in                  # input (prompt) blocks = len(T_r) // 16
        self.n_complete = n_complete      # blocks after appending the output
        self.context_tokens = context_tokens
        self.output_tokens = output_tokens  # recovered assistant tokens, or output_length (approx)
        self.approx = approx


class GroupChains:
    """All sessions of one group chained through one BlockTrie."""

    def __init__(self, group, model):
        self.group = group
        self.trie = BlockTrie(model)
        self.sessions = []          # list of (Session, [TurnChain])
        self.stats = {"turns": 0, "approx_last": 0, "approx_no_assistant": 0, "recovered": 0,
                      "non_extension": 0, "input_tokens": 0, "synthetic_blocks": 0}


def _msg_prefix_extends(prev_ids, next_ids):
    return len(next_ids) >= len(prev_ids) and np.array_equal(next_ids[:len(prev_ids)], prev_ids)


def build_group_chains(group, model, sessions, store):
    """Chain every turn of `sessions` (same group) into one trie. Deterministic in session order."""
    gc = GroupChains(group, model)
    trie = gc.trie
    st = gc.stats
    for s in sessions:
        chains = []
        trunk = np.array([BOS], dtype=np.int32)   # tokens of the current trunk (BOS first)
        trunk_ids = []                            # block ids of the trunk's full blocks
        trunk_msgs = np.empty(0, dtype=np.int32)
        n_turns = len(s.turns)
        for r in range(n_turns):
            t = s.turns[r]
            if not _msg_prefix_extends(trunk_msgs, t.msg_ids):
                if r > 0:
                    st["non_extension"] += 1
                # fresh trunk from this turn's messages
                parts = [np.array([BOS], dtype=np.int32)] + [store.tokens[i] for i in t.msg_ids]
                trunk = np.concatenate(parts)
                trunk_msgs = t.msg_ids.copy()
                n_full = len(trunk) // BLOCK
                trunk_ids = trie.extend(BlockTrie.ROOT, trunk[: n_full * BLOCK].reshape(n_full, BLOCK)) \
                    if n_full else []
            else:
                new = t.msg_ids[len(trunk_msgs):]
                if len(new):
                    add = [store.tokens[i] for i in new]
                    old_full = len(trunk) // BLOCK
                    trunk = np.concatenate([trunk] + add)
                    trunk_msgs = t.msg_ids.copy()
                    n_full = len(trunk) // BLOCK
                    if n_full > old_full:
                        prev_id = trunk_ids[-1] if trunk_ids else BlockTrie.ROOT
                        trunk_ids.extend(trie.extend(
                            prev_id, trunk[old_full * BLOCK: n_full * BLOCK].reshape(n_full - old_full, BLOCK)))
            L = len(trunk)
            n_in = L // BLOCK
            st["input_tokens"] += L
            # output recovery from the NEXT turn's first new message
            recovered = None
            if r + 1 < n_turns:
                nxt = s.turns[r + 1].msg_ids
                if _msg_prefix_extends(t.msg_ids, nxt) and len(nxt) > len(t.msg_ids):
                    first_new = int(nxt[len(t.msg_ids)])
                    tok = store.tokens[first_new]
                    role_is_assistant = store.roles[first_new] == "assistant"
                    if role_is_assistant:
                        recovered = tok
            if recovered is not None:
                comp = np.concatenate([trunk, recovered])
                n_complete = len(comp) // BLOCK
                if n_complete > n_in:
                    prev_id = trunk_ids[-1] if trunk_ids else BlockTrie.ROOT
                    extra = trie.extend(prev_id, comp[n_in * BLOCK: n_complete * BLOCK].reshape(n_complete - n_in, BLOCK))
                    # these blocks become part of the trunk once the next turn appends the message;
                    # pre-extend the trunk now so the ids are shared, not recomputed
                    trunk = comp
                    trunk_msgs = np.append(trunk_msgs, np.int32(first_new))
                    trunk_ids.extend(extra)
                else:
                    trunk = comp
                    trunk_msgs = np.append(trunk_msgs, np.int32(first_new))
                ids = np.array(trunk_ids[:n_complete], dtype=np.int32)
                chains.append(TurnChain(ids, n_in, n_complete, L, len(recovered), 0))
                st["recovered"] += 1
            else:
                n_complete = (L + t.output_length) // BLOCK
                n_syn = n_complete - n_in
                syn = []
                if n_syn > 0:
                    prev_id = trunk_ids[-1] if trunk_ids else BlockTrie.ROOT
                    tag = ("%s|%d" % (s.sid, r)).encode()
                    syn = trie.extend_synthetic(prev_id, n_syn, tag)
                    st["synthetic_blocks"] += n_syn
                ids = np.array(list(trunk_ids[:n_in]) + syn, dtype=np.int32)
                chains.append(TurnChain(ids, n_in, n_complete, L, t.output_length, 1))
                if r + 1 < n_turns:
                    st["approx_no_assistant"] += 1
                else:
                    st["approx_last"] += 1
            st["turns"] += 1
        gc.sessions.append((s, chains))
    return gc
