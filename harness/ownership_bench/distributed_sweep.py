#!/usr/bin/env python3
"""Run a four-node correctness preflight, then the requested distributed sweep."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    args, remaining = parser.parse_known_args()
    source = Path(__file__).resolve().parent
    output = args.output.resolve()
    preflight = output.with_name(output.name + '_preflight')
    if output.exists() or preflight.exists():
        parser.error('use a fresh output name; output/preflight must not exist')
    base = [sys.executable, '-u', str(source / 'distributed_runner.py')] + remaining + ['--execute']
    print('PREFLIGHT', preflight, flush=True)
    subprocess.run(base + ['--output=' + str(preflight), '--modes=striped_id,striped_path,global_path,noop',
                           '--batches=64', '--rates=1000', '--duration=2', '--repeats=1',
                           '--prefill-files=4000'], check=True)
    if json.loads((preflight / 'DONE').read_text())['failed_cells']:
        raise RuntimeError('preflight correctness/infrastructure failed; full sweep not started')
    subprocess.run([sys.executable, str(source / 'summarize.py'), str(preflight),
                    '--output=' + str(preflight / 'summary.json')], check=True)
    print('SWEEP', output, flush=True)
    subprocess.run(base + ['--output=' + str(output)], check=True)
    subprocess.run([sys.executable, str(source / 'summarize.py'), str(output),
                    '--output=' + str(output / 'summary.json')], check=True)
    print('ALL_DONE', output, flush=True)


if __name__ == '__main__':
    main()
