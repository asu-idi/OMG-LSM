"""Message-level Llama-2 tokenization.

Why message level: SentencePiece is not prefix-stable across a concatenation boundary
(encode(a)+encode(b) != encode(a+b) in general), so tokenizing a whole chat transcript would break
the property "turn k input + output == prefix of turn k+1 input" exactly where the KV-cache reuse
happens. Each message is tokenized on its own, framed by a fixed role header and EOS, and the
per-message token arrays are concatenated. The whole context starts with one BOS.

Tokenizer: Llama-2 SentencePiece model (32,000 pieces; official meta-llama/Llama-2-7b-hf is gated,
the NousResearch mirror's tokenizer.model is byte-identical in practice -- its sha256 is recorded by
the download step). Same tokenizer family as SARP's SSD-BlockHash baseline.
"""
import json

import numpy as np
import sentencepiece as spm

BOS = 1
EOS = 2
VOCAB = 32000
ROLES = ("system", "user", "assistant", "tool")


def canon_message(m):
    """Canonical, hashable form of one OpenAI-style message dict (role, content, tool_calls json,
    tool_call_id, name). Deterministic: tool_calls are serialized with sorted keys."""
    tc = m.get("tool_calls")
    tc_json = (json.dumps(tc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
               if tc else None)
    return (m.get("role") or "", m.get("content") or "", tc_json,
            m.get("tool_call_id") or None, m.get("name") or None)


def message_text(cm):
    """The text that is tokenized for a canonical message: content, plus the tool-call JSON (an
    assistant turn that only calls tools has empty content), plus tool metadata for tool results."""
    role, content, tc_json, tcid, name = cm
    parts = []
    if name:
        parts.append("name=" + name + "\n")
    if tcid:
        parts.append("tool_call_id=" + tcid + "\n")
    parts.append(content)
    if tc_json:
        parts.append("\ntool_calls=" + tc_json)
    return "".join(parts)


class Llama2Tokenizer:
    """SentencePiece wrapper with a per-message token cache."""

    def __init__(self, model_path):
        self.sp = spm.SentencePieceProcessor(model_file=model_path)
        if self.sp.get_piece_size() != VOCAB:
            raise ValueError("expected a Llama-2 tokenizer with %d pieces, got %d"
                             % (VOCAB, self.sp.get_piece_size()))
        # fixed role headers (plain pieces of a fixed string => deterministic ints)
        self.role_hdr = {r: tuple(self.sp.encode("[" + r.upper() + "]")) for r in ROLES}
        self.cache = {}
        self.n_encoded_tokens = 0

    def header(self, role):
        h = self.role_hdr.get(role)
        if h is None:
            h = tuple(self.sp.encode("[" + role.upper() + "]"))
            self.role_hdr[role] = h
        return h

    def encode_text(self, text):
        ids = self.sp.encode(text)
        self.n_encoded_tokens += len(ids)
        return ids

    def encode_message(self, cm):
        """int32 numpy array: role header + text tokens + EOS. Cached by canonical message."""
        t = self.cache.get(cm)
        if t is None:
            t = np.array(self.header(cm[0]) + tuple(self.encode_text(message_text(cm))) + (EOS,),
                         dtype=np.int32)
            t.flags.writeable = False
            self.cache[cm] = t
        return t
