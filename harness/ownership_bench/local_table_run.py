#!/usr/bin/env python3
"""Run the unchanged ownership table locally; launch this via a detached driver."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import time
import traceback


def write_json(path, value):
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(value, indent=2) + '\n')
    tmp.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--duration', type=float, default=20)
    parser.add_argument('--threads', type=int, default=32)
    args = parser.parse_args()
    if args.duration <= 0 or args.threads <= 0:
        parser.error('duration and threads must be positive')
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    source = Path(__file__).resolve().parent
    repo = source.parent
    build = out / '_build'
    build.mkdir()
    (build / 'tmp').mkdir()
    env = dict(os.environ, TMPDIR=str(build / 'tmp'))
    start = time.time()
    cells = [(166000, 0), (400000, 0), (800000, 0), (800000, 1),
             (800000, 2), (1600000, 0), (3200000, 0), (6400000, 0),
             (12800000, 0), (0, 0), (0, 1), (0, 2)]
    plan = {
        'type': 'direct_table_single_node', 'hostname': platform.node(),
        'threads': args.threads, 'duration_s': args.duration,
        'mode': 'striped_id', 'partitions': 64, 'batch': 1,
        'prefill_files': 800000, 'reserve_files': 0,
        'own_weight': 3854, 'release_weight': 3636,
        'cells': [{'qps': q, 'repeat': r} for q, r in cells],
        'qps_zero': 'unpaced closed-loop direct calls; not an RPC latency capacity',
        'scope': 'Unmodified Table::ApplyBatch including path parsing, allocations, '
                 'mutexes and global atomic statistics. No gRPC, sockets, protobuf, '
                 'HDFS deletion or persistence. Harness shares CPUs with the table.',
        'started_unix_s': start,
    }
    write_json(out / 'plan.json', plan)
    logs = (out / 'driver.log').open('w', buffering=1)

    def run(command, timeout=180):
        print('RUN', command, file=logs, flush=True)
        subprocess.run(command, cwd=repo, env=env, stdout=logs,
                       stderr=subprocess.STDOUT, check=True, timeout=timeout)

    try:
        revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo,
                                           text=True).strip()
        (out / 'revision.txt').write_text(revision + '\n')
        snapshot = out / 'source'
        snapshot.mkdir()
        hashes = {}
        for name in ('table.h', 'table_test.cc', 'local_table_bench.cc', 'local_table_run.py'):
            data = (source / name).read_bytes()
            (snapshot / name).write_bytes(data)
            hashes[name] = hashlib.sha256(data).hexdigest()
        write_json(out / 'source_sha256.json', hashes)
        with (out / 'host.txt').open('w') as host:
            for command in (['date', '-u'], ['uname', '-a'], ['lscpu'],
                            ['free', '-h'], ['uptime'], ['g++', '--version']):
                subprocess.run(command, stdout=host, stderr=subprocess.STDOUT,
                               check=False, timeout=20)
        write_json(out / 'progress.json', {'state': 'building', 'started_unix_s': start})
        binary = build / 'local_table_bench'
        common = ['g++', '-std=c++17', '-O3', '-pthread', '-fuse-ld=gold']
        run(common + ['-DNDEBUG', str(source / 'local_table_bench.cc'), '-o', str(binary)])
        test = build / 'table_test'
        run(common + [str(source / 'table_test.cc'), '-o', str(test)])
        run([str(test)])
        smoke = out / 'smoke.json'
        run([str(binary), '--threads=4', '--prefill-files=10000', '--duration=0.2',
             '--qps=0', '--output=' + str(smoke)])
        if not json.loads(smoke.read_text()).get('valid'):
            raise RuntimeError('direct-call smoke validation failed')
        results = []
        for index, (qps, repeat) in enumerate(cells):
            name = f'{index:02d}_q{qps}_r{repeat}'
            write_json(out / 'progress.json', {
                'state': 'running', 'cell': name, 'completed_cells': index,
                'total_cells': len(cells), 'elapsed_s': time.time() - start,
                'remaining_measurement_s': (len(cells) - index) * args.duration,
            })
            output = out / (name + '.json')
            run([str(binary), '--threads=' + str(args.threads),
                 '--prefill-files=800000', '--duration=' + str(args.duration),
                 '--qps=' + str(qps), '--output=' + str(output)],
                timeout=max(180, args.duration + 120))
            result = json.loads(output.read_text())
            if not result.get('valid'):
                raise RuntimeError(f'{name}: table accounting validation failed')
            results.append({'cell': name, 'qps': qps, 'repeat': repeat,
                            'achieved_ops_s': result['achieved_ops_s'],
                            'completion_fraction': result['completion_fraction'],
                            'direct_call_p99_us': result['direct_call_latency']['p99_us'],
                            'scheduled_to_complete_p99_us': result['scheduled_to_complete_latency']['p99_us'],
                            'mean_lock_wait_us': result['mean_lock_wait_us'],
                            'mean_lock_hold_us': result['mean_lock_hold_us'],
                            'result': result})
            write_json(out / 'summary.json', {
                'complete': False, 'plan': plan, 'revision': revision, 'results': results})
        unpaced = [r['achieved_ops_s'] for r in results if r['qps'] == 0]
        target = [r for r in results if r['qps'] == 800000]
        headline = {
            'unpaced_ops_s_min': min(unpaced),
            'unpaced_ops_s_mean': sum(unpaced) / len(unpaced),
            'unpaced_ops_s_max': max(unpaced),
            'at_800k_min_completion_fraction': min(r['completion_fraction'] for r in target),
            'at_800k_max_direct_call_p99_us': max(r['direct_call_p99_us'] for r in target),
            'at_800k_max_scheduled_to_complete_p99_us': max(r['scheduled_to_complete_p99_us'] for r in target),
            'interpretation': 'Observed throughput of this direct-call harness and unchanged table. '
                              'Unpaced closed-loop throughput is not a latency-SLO capacity; '
                              'paced shortfall can include generator scheduling overhead.',
        }
        write_json(out / 'summary.json', {
            'complete': True, 'plan': plan, 'revision': revision, 'results': results,
            'headline': headline, 'elapsed_s': time.time() - start})
        write_json(out / 'progress.json', {
            'state': 'done', 'completed_cells': len(cells), 'total_cells': len(cells),
            'elapsed_s': time.time() - start})
        (out / 'DONE').write_text(time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()) + '\n')
    except Exception:
        error = traceback.format_exc()
        print(error, file=logs, flush=True)
        (out / 'FAILED').write_text(error)
        write_json(out / 'progress.json', {'state': 'failed', 'error': error,
                                          'elapsed_s': time.time() - start})
        raise
    finally:
        logs.close()


if __name__ == '__main__':
    main()
