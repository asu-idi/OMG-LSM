"""16-token blocks, SHA-256 hash chains, and the per-group block trie.

Hash contract:
    h_0 = SHA-256("kvtrace|v1|model=" + model + "|block=16|tok=llama2")
    h_i = SHA-256(h_{i-1} || LE32(B_i[0]) || ... || LE32(B_i[15]))
A block's identity therefore IS the pair (identity of its predecessor, its 16 tokens): the set of
blocks a group ever produces forms a trie rooted at h_0. BlockTrie assigns every distinct (prev,
tokens) node a dense integer id in creation order (parents before children) and keeps the 16 tokens
and the parent id, so the chain hashes can be re-derived for any token OFFSET: dataset copies use
disjoint token-id ranges (token + copy*VOCAB, SARP's replication rule, footnote 1), which changes
every hash while keeping the sharing structure of the copy identical.

Synthetic blocks: nodes with a 32-byte salt instead of tokens,
hashed as SHA-256(h_prev || "S" || LE32(offset) || salt) -- unique per (session, turn, index, copy),
never matched by anyone.
"""
import hashlib
import struct

import numpy as np

BLOCK = 16
HASH_BYTES = 32


def h0_for_model(model):
    return hashlib.sha256(("kvtrace|v1|model=%s|block=16|tok=llama2" % model).encode()).digest()


def block_bytes(tokens16, offset=0):
    """LE32 packing of one block (numpy int array of 16 tokens) with a token-id offset."""
    return (np.asarray(tokens16, dtype=np.int64) + offset).astype("<u4").tobytes()


def chain_from(h_prev, blocks, offset=0):
    """Chained hashes for consecutive blocks (2-D array [n,16]) after h_prev. Returns list of digests."""
    out = []
    h = h_prev
    for i in range(blocks.shape[0]):
        h = hashlib.sha256(h + block_bytes(blocks[i], offset)).digest()
        out.append(h)
    return out


class BlockTrie:
    """Dense ids for the distinct blocks of one group (one h_0 = one model). Base-copy hashes
    (offset 0) are the dictionary keys, so looking a block up IS computing its chain hash."""

    ROOT = -1

    def __init__(self, model):
        self.model = model
        self.h0 = h0_for_model(model)
        self.by_hash = {}            # digest (offset 0) -> id
        self.prev = []               # id -> parent id (ROOT = -1)
        self.tok = []                # id -> bytes(16 x uint16 LE) or None for synthetic
        self.salt = []               # id -> 32-byte salt for synthetic, else None
        self.base_hash = []          # id -> digest at offset 0
        self.n_synth = 0

    def __len__(self):
        return len(self.prev)

    def hash_of(self, bid):
        return self.h0 if bid == self.ROOT else self.base_hash[bid]

    def extend(self, prev_id, blocks):
        """Walk/insert consecutive real blocks (2-D [n,16] int array) below prev_id. Returns the
        list of ids (len n)."""
        ids = []
        h = self.hash_of(prev_id)
        p = prev_id
        for i in range(blocks.shape[0]):
            b = blocks[i]
            h = hashlib.sha256(h + block_bytes(b)).digest()
            bid = self.by_hash.get(h)
            if bid is None:
                bid = len(self.prev)
                self.by_hash[h] = bid
                self.prev.append(p)
                self.tok.append(np.asarray(b, dtype="<u2").tobytes())
                self.salt.append(None)
                self.base_hash.append(h)
            ids.append(bid)
            p = bid
        return ids

    def extend_synthetic(self, prev_id, n, tag):
        """n synthetic (never-matched) blocks below prev_id; tag = bytes unique to (session, turn)."""
        ids = []
        h = self.hash_of(prev_id)
        p = prev_id
        for j in range(n):
            salt = hashlib.sha256(b"synth|" + tag + b"|" + struct.pack("<I", j)).digest()
            h = hashlib.sha256(h + b"S" + struct.pack("<I", 0) + salt).digest()
            bid = len(self.prev)
            self.by_hash[h] = bid
            self.prev.append(p)
            self.tok.append(None)
            self.salt.append(salt)
            self.base_hash.append(h)
            self.n_synth += 1
            ids.append(bid)
            p = bid
        return ids

    def hashes_for_offset(self, offset):
        """All ids' chain hashes for token offset `offset` (0 => the stored base hashes) as a uint8
        matrix [n, 32] (NOT numpy 'S32': that dtype strips trailing NUL bytes). Parents precede
        children in id order, so one forward pass suffices."""
        n = len(self.prev)
        if offset == 0:
            hashes = self.base_hash
        else:
            hashes = [None] * n
            off_le = struct.pack("<I", offset)
            for bid in range(n):
                p = self.prev[bid]
                hp = self.h0 if p == self.ROOT else hashes[p]
                t = self.tok[bid]
                if t is None:
                    h = hashlib.sha256(hp + b"S" + off_le + self.salt[bid]).digest()
                else:
                    h = hashlib.sha256(hp + block_bytes(np.frombuffer(t, dtype="<u2"), offset)).digest()
                hashes[bid] = h
        if n == 0:
            return np.empty((0, HASH_BYTES), dtype=np.uint8)
        return np.frombuffer(b"".join(hashes), dtype=np.uint8).reshape(n, HASH_BYTES)

    @staticmethod
    def argsort_hashes(H):
        """Lexicographic (byte-order) argsort of a uint8 [n,32] hash matrix, exact: sort on the
        first big-endian u64 word, then break the (astronomically rare) ties on the remaining
        three words. One argsort instead of a 4-key lexsort (6x faster on 6.7M rows)."""
        if len(H) == 0:
            return np.empty(0, dtype=np.int64)
        w = np.ascontiguousarray(H).view(">u8").reshape(len(H), 4)
        order = np.argsort(w[:, 0], kind="stable")
        w0 = w[order, 0]
        ties = np.flatnonzero(w0[1:] == w0[:-1])
        if len(ties):
            # runs of equal first words: lexsort each run on words 1..3
            runs = np.split(ties, np.flatnonzero(np.diff(ties) > 1) + 1)
            for run in runs:
                a, b = int(run[0]), int(run[-1]) + 2
                seg = order[a:b]
                sub = np.lexsort((w[seg, 3], w[seg, 2], w[seg, 1]))
                order[a:b] = seg[sub]
        return order

    def depth(self, bid):
        d = 0
        while bid != self.ROOT:
            bid = self.prev[bid]
            d += 1
        return d
