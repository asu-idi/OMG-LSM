"""LMCache agentic traces (HF sammshen/lmcache-agentic-traces, rev 6e043b9) -> sessions.

Schema: session_id '<source>__<task>__<model-short>', model, input (list of OpenAI messages, cumulative),
output_length (int tokens, the serving model's own tokenizer), pre_gap (s). Rows of one session are
contiguous and in turn order (verified 2026-10-20: 767 sessions, 24,880 rows, 0 non-contiguous).

Messages are interned: each distinct canonical message gets one integer id and is tokenized once
(MessageStore), so a session's turn is just an int32 array of message ids. Data is read with pyarrow
only; nothing in the dataset is ever executed.
"""
import glob
import os

import numpy as np
import pyarrow.parquet as pq

from .tokenize import canon_message

GROUP_ORDER = [  # natural groups (source x model), largest first -- fixed order for determinism
    ("swebench", "minimax-m2.5"),
    ("swebench", "claude-sonnet-4-6"),
    ("gaia", "claude-sonnet-4-6"),
    ("swebench", "deepseek-v3.1"),
    ("wildclaw", "claude-opus-4-6"),
]


def group_name(g):
    return "%s_x_%s" % (g[0], g[1])


class MessageStore:
    """Distinct messages -> id; token arrays per id (tokenized lazily by the tokenizer passed in)."""

    def __init__(self, tokenizer):
        self.tok = tokenizer
        self.ids = {}
        self.tokens = []     # id -> int32 array
        self.lengths = []    # id -> token count
        self.roles = []      # id -> role string

    def intern(self, m):
        cm = canon_message(m)
        i = self.ids.get(cm)
        if i is None:
            i = len(self.tokens)
            t = self.tok.encode_message(cm)
            self.ids[cm] = i
            self.tokens.append(t)
            self.lengths.append(len(t))
            self.roles.append(cm[0])
        return i


class Turn:
    __slots__ = ("msg_ids", "output_length", "pre_gap", "row")

    def __init__(self, msg_ids, output_length, pre_gap, row):
        self.msg_ids = msg_ids
        self.output_length = int(output_length)
        self.pre_gap = float(pre_gap)
        self.row = row


class Session:
    __slots__ = ("sid", "source", "task", "model", "group", "turns", "first_row")

    def __init__(self, sid, model, first_row):
        self.sid = sid
        parts = sid.split("__")
        self.source = parts[0]
        self.task = "__".join(parts[1:-1]) if len(parts) > 2 else ""
        self.model = model
        self.group = (self.source, model)
        self.turns = []
        self.first_row = first_row

    @property
    def n_turns(self):
        return len(self.turns)


def parquet_files(raw_dir):
    files = sorted(glob.glob(os.path.join(raw_dir, "train-*.parquet")))
    if not files:
        raise FileNotFoundError("no train-*.parquet under " + raw_dir)
    return files


def load_sessions(raw_dir, store, limit_rows=None, progress=None):
    """Read all rows in file order; return (sessions in first-appearance order, n_rows)."""
    sessions = {}
    order = []
    n = 0
    for f in parquet_files(raw_dir):
        pf = pq.ParquetFile(f)
        for rg in range(pf.metadata.num_row_groups):
            d = pf.read_row_group(rg).to_pydict()
            for sid, model, inp, ol, gap in zip(d["session_id"], d["model"], d["input"],
                                                 d["output_length"], d["pre_gap"]):
                s = sessions.get(sid)
                if s is None:
                    s = Session(sid, model, n)
                    sessions[sid] = s
                    order.append(s)
                elif s.model != model:
                    raise ValueError("session %s changes model" % sid)
                ids = np.fromiter((store.intern(m) for m in inp), dtype=np.int32, count=len(inp))
                s.turns.append(Turn(ids, ol, gap, n))
                n += 1
                if limit_rows is not None and n >= limit_rows:
                    return order, n
            if progress:
                progress(n)
    return order, n


def sessions_by_group(sessions):
    out = {g: [] for g in GROUP_ORDER}
    for s in sessions:
        out.setdefault(s.group, []).append(s)
    return out
