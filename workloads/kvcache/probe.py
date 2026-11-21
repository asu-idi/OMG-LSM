#!/usr/bin/env python3
"""Step-1 measurement: tokenize LMCache, chain blocks, report
per-group sizes, GETs per request, SARP-mode token hit rate, output-recovery rate, shared-prefix
lengths and copy-size estimates. Writes <out>/probe.md + probe_groups.csv + probe_turns.csv.

  python -I probe.py --raw <kvcache_raw dir> --out out/probe_<date> [--limit_rows N]
Reads data only; the dataset content is never executed.
"""
import argparse
import collections
import csv
import json
import os
import statistics
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kvtrace.chain import BLOCK  # noqa: E402
from kvtrace.lmcache import GROUP_ORDER, MessageStore, group_name, load_sessions, sessions_by_group  # noqa: E402
from kvtrace.sarp import sarp_replay  # noqa: E402
from kvtrace.sessions import build_group_chains  # noqa: E402
from kvtrace.tokenize import Llama2Tokenizer  # noqa: E402


def lcp_len(a, b):
    n = min(len(a), len(b))
    if n == 0:
        return 0
    ne = np.flatnonzero(a[:n] != b[:n])
    return int(ne[0]) if len(ne) else n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="dir with lmcache_agentic/ and tokenizer_llama2/")
    ap.add_argument("--out", required=True)
    ap.add_argument("--limit_rows", type=int, default=None)
    ap.add_argument("--bytes_per_key", type=float, default=50.0,
                    help="estimated on-disk bytes per index entry (8 B key + 32 B value + overhead)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    t0 = time.time()
    tok = Llama2Tokenizer(os.path.join(a.raw, "tokenizer_llama2", "tokenizer.model"))
    store = MessageStore(tok)
    sessions, n_rows = load_sessions(os.path.join(a.raw, "lmcache_agentic"), store, a.limit_rows)
    t1 = time.time()
    print("loaded %d rows, %d sessions, %d distinct messages, %d tokens encoded in %.1fs"
          % (n_rows, len(sessions), len(store.tokens), tok.n_encoded_tokens, t1 - t0))
    by_g = sessions_by_group(sessions)
    gcs = []
    rows = []
    turn_rows = []
    for g in GROUP_ORDER + [k for k in by_g if k not in GROUP_ORDER]:
        ss = by_g.get(g, [])
        if not ss:
            continue
        gc = build_group_chains(g, g[1], ss, store)
        gcs.append(gc)
        st = gc.stats
        n_in = [c.n_in for _, ch in gc.sessions for c in ch]
        ctx = [c.context_tokens for _, ch in gc.sessions for c in ch]
        outs_rec = [(c.output_tokens, s.turns[i].output_length) for s, ch in gc.sessions
                    for i, c in enumerate(ch) if c.approx == 0]
        # shared prefix among first turns (system prompt + task preamble): LCP of first-turn chains
        firsts = [ch[0].ids[:ch[0].n_in] for _, ch in gc.sessions if ch]
        lcp_all = firsts[0]
        for f in firsts[1:]:
            lcp_all = lcp_all[:lcp_len(lcp_all, f)]
        # pairwise with the first session (distribution of shared prefix)
        pair_lcp = [lcp_len(firsts[0], f) for f in firsts[1:]] or [0]
        ratio = [o / l for o, l in outs_rec if l > 0]
        row = collections.OrderedDict(
            group=group_name(g), sessions=len(ss), turns=st["turns"],
            unique_blocks=len(gc.trie), synthetic_blocks=st["synthetic_blocks"],
            real_blocks=len(gc.trie) - st["synthetic_blocks"],
            recovered=st["recovered"], approx_no_assistant=st["approx_no_assistant"], approx_last=st["approx_last"],
            non_extension=st["non_extension"],
            ctx_tokens_med=int(statistics.median(ctx)), ctx_tokens_mean=round(statistics.mean(ctx), 1),
            ctx_tokens_max=max(ctx),
            n_in_blocks_med=int(statistics.median(n_in)), n_in_blocks_mean=round(statistics.mean(n_in), 1),
            shared_prefix_blocks_all=len(lcp_all), shared_prefix_blocks_med_vs_first=int(statistics.median(pair_lcp)),
            out_tok_ratio_llama2_over_native_med=round(statistics.median(ratio), 3) if ratio else None,
            est_copy_mib_at_bpk=round(len(gc.trie) * a.bytes_per_key / 2 ** 20, 1),
        )
        rows.append(row)
        for s, ch in gc.sessions:
            for i, c in enumerate(ch):
                turn_rows.append((group_name(g), s.sid, i, c.context_tokens, c.n_in, c.n_complete,
                                  c.output_tokens, c.approx))
        print("group %-32s sessions=%4d turns=%6d blocks=%8d (synth %6d) recovered=%6d approx=%5d/%4d "
              "ctx_med=%6d n_in_med=%5d shared_prefix=%4d blocks  [%.1fs]"
              % (row["group"], row["sessions"], row["turns"], row["unique_blocks"], row["synthetic_blocks"],
                 row["recovered"], row["approx_no_assistant"], row["approx_last"], row["ctx_tokens_med"],
                 row["n_in_blocks_med"], row["shared_prefix_blocks_all"], time.time() - t1))
    # on the real data: a recovered turn's completed chain must be a prefix of the next
    # turn's input chain; an approx turn's input chain must still be one (except the non-extension pairs)
    pre_ok = pre_bad = apx_ok = apx_bad = 0
    for gc in gcs:
        for s, ch in gc.sessions:
            for i in range(len(ch) - 1):
                cur, nin = ch[i], ch[i + 1].ids[:ch[i + 1].n_in]
                ref = cur.ids if cur.approx == 0 else cur.ids[:cur.n_in]
                good = len(nin) >= len(ref) and np.array_equal(nin[:len(ref)], ref)
                if cur.approx == 0:
                    pre_ok += good; pre_bad += (not good)
                else:
                    apx_ok += good; apx_bad += (not good)
    print("prefix property (§7.2): recovered turns %d ok / %d bad; approx turns %d ok / %d bad (bad == non-extension pairs)"
          % (pre_ok, pre_bad, apx_ok, apx_bad))
    t2 = time.time()
    tot, per = sarp_replay(gcs)
    t3 = time.time()
    print("SARP mode: token hit rate = %.4f %%  (reference 96.69 %%)  gets=%d probes=%d puts=%d  turns=%d  [%.1fs]"
          % (100 * tot["token_hit_rate"], tot["gets"], tot["probes"], tot["puts"], tot["turns"], t3 - t2))
    for g, r in per.items():
        print("  %-32s hit=%.4f %%  gets/turn=%.1f  puts/turn=%.1f  GET:PUT=%.2f:%.2f"
              % (group_name(g), 100 * r["token_hit_rate"], r["gets"] / r["turns"], r["puts"] / r["turns"],
                 100 * r["gets"] / (r["gets"] + r["puts"]), 100 * r["puts"] / (r["gets"] + r["puts"])))
    # ---- write outputs ----
    with open(os.path.join(a.out, "probe_groups.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()) + ["sarp_hit_rate_pct", "sarp_gets_per_turn", "sarp_puts_per_turn"])
        w.writeheader()
        for row in rows:
            g = next(k for k in per if group_name(k) == row["group"])
            r = per[g]
            row2 = dict(row)
            row2["sarp_hit_rate_pct"] = round(100 * r["token_hit_rate"], 4)
            row2["sarp_gets_per_turn"] = round(r["gets"] / r["turns"], 2)
            row2["sarp_puts_per_turn"] = round(r["puts"] / r["turns"], 2)
            w.writerow(row2)
    with open(os.path.join(a.out, "probe_turns.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["group", "session_id", "turn", "context_tokens", "n_in_blocks", "n_complete_blocks", "output_tokens", "approx"])
        w.writerows(turn_rows)
    total_blocks = sum(len(gc.trie) for gc in gcs)
    total_turns = sum(gc.stats["turns"] for gc in gcs)
    approx = sum(gc.stats["approx_no_assistant"] + gc.stats["approx_last"] for gc in gcs)
    md = []
    md.append("# LMCache probe (%s)\n" % time.strftime("%Y-%m-%d"))
    md.append("rows %d, sessions %d, distinct messages %d, Llama-2 tokens encoded %d (message-level, BOS once, role header + EOS per message)\n"
              % (n_rows, len(sessions), len(store.tokens), tok.n_encoded_tokens))
    md.append("role headers: %s\n" % json.dumps({k: list(v) for k, v in tok.role_hdr.items()}))
    md.append("\n## Per group\n")
    md.append("| " + " | ".join(rows[0].keys()) + " |")
    md.append("|" + "---|" * len(rows[0]))
    for row in rows:
        md.append("| " + " | ".join(str(v) for v in row.values()) + " |")
    md.append("\n## SARP mode (no tenants, round-robin by turn, one index per group)\n")
    md.append("- token hit rate (exact, block-level matching; reused prompt tokens / arriving prompt tokens): **%.4f %%** (SARP Table 3: 96.69 %%)"
              % (100 * tot["token_hit_rate"]))
    md.append("- logical reads per turn (hits + the first-miss probe): %.1f (SARP SSD-BlockHash: 1,840.2 per match)" % (tot["gets"] / tot["turns"]))
    md.append("- PUTs per turn: %.1f; GET:PUT = %.2f : %.2f" % (tot["puts"] / tot["turns"], 100 * tot["gets"] / (tot["gets"] + tot["puts"]), 100 * tot["puts"] / (tot["gets"] + tot["puts"])))
    md.append("- turns with every input block present (no probe): %d / %d" % (tot["all_hit_turns"], tot["turns"]))
    for g, r in per.items():
        md.append("  - %s: hit %.4f %%, gets/turn %.1f, puts/turn %.1f" % (group_name(g), 100 * r["token_hit_rate"], r["gets"] / r["turns"], r["puts"] / r["turns"]))
    md.append("\n## Output recovery\n")
    md.append("- recovered from the next turn's assistant message: %d turns; approx (synthetic output blocks): %d (%.2f %% of turns: no assistant among new messages %d + last turns %d)"
              % (sum(gc.stats["recovered"] for gc in gcs), approx, 100.0 * approx / total_turns,
                 sum(gc.stats["approx_no_assistant"] for gc in gcs), sum(gc.stats["approx_last"] for gc in gcs)))
    md.append("- synthetic blocks: %d of %d unique blocks (%.2f %%)" % (sum(gc.stats["synthetic_blocks"] for gc in gcs), total_blocks, 100.0 * sum(gc.stats["synthetic_blocks"] for gc in gcs) / total_blocks))
    md.append("- consecutive turns whose message list is NOT an extension of the previous one: %d" % sum(gc.stats["non_extension"] for gc in gcs))
    md.append("- prefix property: recovered turns %d ok / %d bad; approx turns %d ok / %d bad (bad must equal the non-extension pairs)" % (pre_ok, pre_bad, apx_ok, apx_bad))
    md.append("\n## Size estimates\n")
    md.append("- unique blocks, all groups (= index entries of one full dataset copy): %d" % total_blocks)
    md.append("- at %.0f B/entry: %.1f MiB per copy; copies for 100 GB: %d" % (a.bytes_per_key, total_blocks * a.bytes_per_key / 2 ** 20, int(round(100e9 / (total_blocks * a.bytes_per_key)))))
    md.append("- timing: load+tokenize %.1fs, chains %.1fs, SARP replay %.1fs" % (t1 - t0, t2 - t1, t3 - t2))
    open(os.path.join(a.out, "probe.md"), "w").write("\n".join(md) + "\n")
    print("wrote", a.out)


if __name__ == "__main__":
    main()
