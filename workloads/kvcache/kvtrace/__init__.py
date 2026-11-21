"""kvtrace -- LMCache agentic sessions -> KV-cache block-hash GET/PUT traces (RTRACE) for the
disaggregated LSM-KVS migration evaluation (see ../README.md).

Pipeline: lmcache.load_sessions -> tokenize (Llama-2 SentencePiece, message level) -> chain (16-token
blocks, SHA-256 chain, per-group block trie) -> tenants/schedule (ServeGen shares, copies, weighted
round-robin, virtual index hit/miss) -> keys (rank -> uint64) -> rtrace (RTRACE v2 / v1 writers).
Everything is deterministic for a fixed (input, config, seed): same bytes out.
"""
__version__ = "0.1.0"
