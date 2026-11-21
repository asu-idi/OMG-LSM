#!/usr/bin/env bash
# Fetch the raw inputs of the KV-cache trace converter into <dir>/ (public datasets, pinned revisions and sha256);
# nothing inside the data is ever executed (read with python -I).
#   bash fetch_raw.sh <dir>
set -euo pipefail
DIR=${1:?usage: fetch_raw.sh <target dir>}
REV=6e043b9e89865df3aec19fd5679286b683bfd70e
mkdir -p "$DIR/lmcache_agentic" "$DIR/tokenizer_llama2"
cat > "$DIR/SHA256SUMS.txt" <<'SUMS'
7d8fde279e899c0cd97e1b4b73dd2a0d76132c533e77ac1cdd310494710d7447  lmcache_agentic/train-00000-of-00005.parquet
594c934498c9d099e75f9d3332feaaed3587b8b0b8eeb5063e79514cc2aedc8f  lmcache_agentic/train-00001-of-00005.parquet
476b661879f28732bf5c56af4887666194b4f489a1128af59e58bdbfdf6d1ccc  lmcache_agentic/train-00002-of-00005.parquet
ca61176d73e4de62e273983a44531ceeacb251405f8db3b92a791d9343e2c66f  lmcache_agentic/train-00003-of-00005.parquet
a59fe71cf84ae0beb460cabb4edfd3e04f7da945c5d6777ae5df18716eceab71  lmcache_agentic/train-00004-of-00005.parquet
9e556afd44213b6bd1be2b850ebbbd98f5481437a8021afaf58ee7fb1818d347  tokenizer_llama2/tokenizer.model
SUMS
fetch() {  # $1=target $2=url -- download to .part, move into place only when curl succeeded (a partial
           # file left behind would otherwise be skipped forever and fail the checksum on every rerun)
  [ -s "$1" ] && return 0
  curl -fL --retry 5 -C - -o "$1.part" "$2" && mv "$1.part" "$1"
}
for i in 0 1 2 3 4; do
  fetch "$DIR/lmcache_agentic/train-0000${i}-of-00005.parquet" \
    "https://huggingface.co/datasets/sammshen/lmcache-agentic-traces/resolve/${REV}/data/train-0000${i}-of-00005.parquet"
done
# Llama-2 tokenizer: the official meta-llama/Llama-2-7b-hf is gated; the NousResearch mirror ships the
# same tokenizer.model (sha256 pinned above). If you have official access, download that one instead
# and check it against the same sha256.
fetch "$DIR/tokenizer_llama2/tokenizer.model" "https://huggingface.co/NousResearch/Llama-2-7b-hf/resolve/main/tokenizer.model"
( cd "$DIR" && sha256sum -c SHA256SUMS.txt ) || { echo "CHECKSUM FAILED: delete the listed file(s) and rerun" >&2; exit 1; }
du -sh "$DIR"
echo "OK: $DIR (LMCache rev $REV, 2.37 GB + tokenizer)"
