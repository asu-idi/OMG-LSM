#!/usr/bin/env bash
# Launch this wrapper detached on compute node A (OMG_CN_A of cluster.env) after git deployment/build validation.
# Example: setsid nohup bash run/sst_latency.sh </dev/null >driver.log 2>&1 &
set -euo pipefail
exec python3 "$(cd "$(dirname "$0")" && pwd)/sst_latency.py" "$@"
