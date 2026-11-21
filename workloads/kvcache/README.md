# KVCache Indexing workload

Converts public LLM-agent sessions into a key-value trace of a KV-cache index (the "KVCache Indexing" workload): every
16-token block of a prompt is a key (a SHA-256 chain over the block's tokens and its prefix), a request looks up its
prompt's blocks (GET) and inserts the new ones (PUT). Tenants are ServeGen clients with fixed shares; each tenant owns a
contiguous key-slot range, so a migration moves whole tenants. The output is an RTRACE v2 file that
`harness/userclient` replays in order (`WORKLOAD=trace TRACE_ORDER=1`).

Inputs (public; nothing is redistributed here): the LMCache agentic traces and the Llama-2 tokenizer
(`fetch_raw.sh <dir>` downloads both at pinned revisions and checks their sha256), and the ServeGen per-client
request shares in `data/` (derived from the public ServeGen data by `scripts/shares_table.py`).

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt       # pyarrow, numpy, sentencepiece, tokenizers
bash fetch_raw.sh /path/to/kvcache_raw
.venv/bin/python -I -m unittest discover -s tests                         # converter unit tests, no dataset needed
.venv/bin/python -I probe.py --raw /path/to/kvcache_raw --out out/probe   # sizes, hit rates (optional)
.venv/bin/python -I convert.py --raw /path/to/kvcache_raw --out out/<cfg> --cfg <cfg> --rate <ops/s> --run_s 4500 \
    --align_groups 8
```

`convert.py --help` lists the layout options (`--top_clients`, `--cold_copies` or `--target_db_gb`, `--load_frac`,
`--move_gb_lo/--move_gb_hi`, `--stream session|tenant`, `--format v2|v1|both`, `--seed`, `--plan_only`).

Outputs in `out/<cfg>/`: `kvcache_<cfg>.rtrace` (the trace), `run_group_env_<cfg>.sh` (KS, MIG_LO, MIG_HI,
ALIGN_BOUNDARIES and the TRACE_* knobs for `run/run_group.sh`; generate it with the `--align_groups` the run uses), per-request and per-key parquet files, `stats_<cfg>.md`, `validation_<cfg>.md`, `layout_<cfg>.json`.

Replay: `run/kvcache.sh` in the harness (`KVCACHE_ENV=out/<cfg>/run_group_env_<cfg>.sh TRACE_FILE=<rtrace on the driver>
TRACE_RATE=<ops/s>`), or compose the knobs by hand from `run/modes.sh` (`mode kvcache`).
