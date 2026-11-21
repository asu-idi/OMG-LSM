#!/usr/bin/env python3
"""Smoke-test the real coordinator/HDFS journal using isolated loopback peers.

This starts no RocksDB, Storage-CP, CSA, or bulk SST transfer. The peer replies
are test doubles; HDFS journal creation, writes, syncs, close, and stat are real.
All results and HDFS journals are retained. No cluster service is restarted and
no existing file is removed. Run from an isolated checkout/build on the server.
"""

import argparse
import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import uuid

from test_migration_log_measurement import FakeShard, RelinkCase, RECORDS


class SmokeCase(RelinkCase):
    def __init__(self, timeout):
        super().__init__()
        self.timeout = timeout

    def handle(self, shard, conn):
        # Real JNI startup/HDFS sync can exceed the local unit suite's 3 s.
        conn.settimeout(self.timeout)
        super().handle(shard, conn)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def read_rows(directory, name):
    with (directory / name).open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    require(all(None not in row and None not in row.values() for row in rows),
            f'malformed CSV: {name}')
    return rows


def validate(directory, mode, policy, expected_root):
    summaries = read_rows(directory, 'migration_log_summary.csv')
    events = read_rows(directory, 'migration_log_events.csv')
    parts = read_rows(directory, 'migration_log_breakdown.csv')
    require(len(summaries) == 1, 'expected exactly one migration summary')
    summary = summaries[0]
    migration_id = summary['migration_id']
    require(all(row['migration_id'] == migration_id for row in events + parts),
            'CSV migration IDs disagree')
    require(summary['mode'] == mode and summary['sync_policy'] == policy,
            'effective journal settings disagree with requested settings')
    require(summary['success'] == '1' and not summary['error'],
            f'migration reported failure: {summary}')
    require(int(summary['records']) == 7, 'expected seven complete journal records')
    expected_syncs = 7 if policy == 'each' else 4
    require(int(summary['sync_count']) == expected_syncs,
            f'expected {expected_syncs} sync calls')
    require([row['phase'] for row in events] == ['SETUP', 'OPEN'] + RECORDS + ['CLOSE'],
            'unexpected journal event order')
    records = [row for row in events if int(row['sequence']) > 0]
    require([int(row['sequence']) for row in records] == list(range(1, 8)),
            'journal sequence numbers are not 1..7')
    require(all(row['ok'] == '1' for row in events), 'a journal operation failed')
    require(sum(int(row['sync_requested']) for row in records) == expected_syncs,
            'event sync flags disagree with summary')
    require(sum(int(row['bytes']) for row in records) == int(summary['log_bytes']),
            'event byte counts disagree with summary')
    for earlier, later in zip(events, events[1:]):
        require(float(earlier['end_us']) <= float(later['start_us']) + 0.002,
                'journal timing spans overlap')
    for row in events:
        wall = float(row['wall_us'])
        require(wall >= 0 and abs(float(row['end_us']) - float(row['start_us']) - wall) < 0.003,
                'invalid event timing interval')
    require(abs(sum(float(row['wall_us']) for row in events) -
                float(summary['migration_log_total_us'])) < 0.03,
            'journal wall-time sum disagrees with summary')
    totals = [row for row in parts if row['phase'] == 'total']
    require(len(totals) == 1 and all(row['success'] == '1' for row in parts),
            'expected one successful exclusive partition')
    total = float(totals[0]['seconds'])
    require(abs(sum(float(row['seconds']) for row in parts if row['phase'] != 'total') - total) < 3e-8,
            'exclusive migration phases do not sum to total')
    require(abs(total * 1e6 - float(summary['migration_total_us'])) < 0.003,
            'partition total disagrees with summary')
    require(float(summary['route_elapsed_us']) <= float(summary['source_cleanup_elapsed_us']) <=
            float(summary['migration_total_us']), 'migration phase timestamps are out of order')
    if mode == 'hdfs':
        require(summary['log_uri'].startswith(expected_root + '/'),
                'journal was published outside this smoke case namespace')
    else:
        require(not summary['log_uri'], 'noop unexpectedly has a storage URI')
    return summary


def save_process(directory, prefix, result):
    (directory / f'{prefix}.stdout').write_text(result.stdout or '')
    (directory / f'{prefix}.stderr').write_text(result.stderr or '')
    (directory / f'{prefix}.exit').write_text(str(result.returncode) + '\n')


def run_case(args, run_dir, root, mode, policy):
    name = f'{mode}_{policy}'
    directory = run_dir / name
    directory.mkdir()
    case_root = root + '/' + name
    case = SmokeCase(args.timeout)
    src = FakeShard(0, case)
    dst = None
    try:
        dst = FakeShard(1, case)
        command = [
            str(args.client),
            f'--shards=127.0.0.1:{src.port},127.0.0.1:{dst.port}',
            '--workload=ycsb', '--key_space=32', '--mode=keyrange',
            '--put_threads=0', '--scan_threads=0', '--get_threads=0',
            '--run_seconds=1', '--migrate_enable=1', '--migrate_at_s=0.01',
            '--migrate_src=0', '--migrate_dst=1', '--migrate_kg=0:8',
            '--transfer=relink', '--mig_mode=stopgo', '--stopgo_drop_delay_s=0',
            f'--stopgo_watchdog_s={args.timeout}', f'--out_dir={directory}',
            f'--migrate_log={directory / "migration.log"}',
            f'--migration_log={mode}', f'--migration_log_sync={policy}',
        ]
        if mode == 'hdfs':
            command.append(f'--migration_log_root={case_root}')
        (directory / 'command.json').write_text(json.dumps(command, indent=2) + '\n')
        try:
            result = subprocess.run(command, cwd=directory, capture_output=True,
                                    text=True, timeout=args.timeout)
        except subprocess.TimeoutExpired as exc:
            for suffix, value in (('stdout', exc.stdout), ('stderr', exc.stderr)):
                if isinstance(value, bytes):
                    value = value.decode(errors='replace')
                (directory / f'client.{suffix}').write_text(value or '')
            (directory / 'client.exit').write_text('TIMEOUT\n')
            raise RuntimeError(f'{name}: coordinator exceeded {args.timeout} s') from exc
        save_process(directory, 'client', result)
        require(result.returncode == 0, f'{name}: coordinator exit {result.returncode}; see {directory}')
    finally:
        src.close()
        if dst is not None:
            dst.close()
        (directory / 'peer_events.json').write_text(json.dumps(case.events, indent=2) + '\n')
        (directory / 'peer_errors.json').write_text(json.dumps(case.errors, indent=2) + '\n')
    require(not case.errors, f'{name}: loopback peer errors: {case.errors}')
    require(not case.paused, f'{name}: a mock participant was left paused')
    summary = validate(directory, mode, policy, case_root)
    if mode == 'hdfs':
        command = [str(args.hdfs_cli), 'dfs', '-stat', '%b', summary['log_uri']]
        result = subprocess.run(command, cwd=directory, capture_output=True,
                                text=True, timeout=args.timeout)
        save_process(directory, 'hdfs_stat', result)
        require(result.returncode == 0, f'{name}: real HDFS stat failed; see {directory}')
        try:
            actual_bytes = int(result.stdout.strip())
        except ValueError as exc:
            raise RuntimeError(f'{name}: invalid HDFS stat output: {result.stdout!r}') from exc
        require(actual_bytes == int(summary['log_bytes']),
                f'{name}: HDFS file length {actual_bytes} differs from recorded bytes {summary["log_bytes"]}')
        summary['hdfs_verified_bytes'] = actual_bytes
    print(f'PASS {name}: records={summary["records"]} syncs={summary["sync_count"]} '
          f'bytes={summary["log_bytes"]} journal_us={summary["migration_log_total_us"]}', flush=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client', required=True, type=Path,
                        help='isolated userclient built with MIGRATION_LOG_HDFS=1')
    parser.add_argument('--scratch', required=True, type=Path,
                        help='retained local output parent, e.g. a task-specific /nvme directory')
    parser.add_argument('--hdfs-root', required=True,
                        help='explicit task namespace, hdfs://authority/path; a unique child is created')
    parser.add_argument('--hdfs-cli', type=Path,
                        help='Hadoop bin/hdfs; defaults to HADOOP_HOME/bin/hdfs or PATH')
    parser.add_argument('--timeout', type=int, default=120,
                        help='per-client/stat deadline in seconds (default: 120)')
    args = parser.parse_args()
    args.client = args.client.resolve()
    require(args.client.is_file() and os.access(args.client, os.X_OK), 'client executable not found')
    require(args.timeout >= 10, 'timeout must be at least 10 seconds')
    root = args.hdfs_root.rstrip('/')
    authority, separator, path = root[7:].partition('/')
    require(root.startswith('hdfs://') and authority and separator and path and
            not any(c in root for c in '\r\n\0?#'),
            'hdfs-root must be hdfs://authority/nonempty/task-path')
    if args.hdfs_cli is None:
        candidate = Path(os.environ.get('HADOOP_HOME', '')) / 'bin/hdfs'
        resolved = str(candidate) if candidate.is_file() else shutil.which('hdfs')
        require(resolved is not None, 'set HADOOP_HOME or pass --hdfs-cli for real file-length validation')
        args.hdfs_cli = Path(resolved)
    args.hdfs_cli = args.hdfs_cli.resolve()
    require(args.hdfs_cli.is_file() and os.access(args.hdfs_cli, os.X_OK), 'HDFS CLI executable not found')
    run_id = 'coordinator_hdfs_' + uuid.uuid4().hex
    run_dir = args.scratch.resolve() / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    root += '/' + run_id
    print(f'Retained local results: {run_dir}\nRetained HDFS namespace: {root}', flush=True)
    report = {'scope': 'real coordinator journal + real HDFS + loopback shard doubles; no engine migration',
              'local_results': str(run_dir), 'hdfs_namespace': root, 'cases': [], 'success': False}
    try:
        for mode, policy in (('noop', 'barriers'), ('hdfs', 'barriers'), ('hdfs', 'each')):
            report['cases'].append(run_case(args, run_dir, root, mode, policy))
        report['success'] = True
    except Exception as exc:
        report['error'] = str(exc)
        print(f'FAIL: {exc}', file=sys.stderr)
    finally:
        (run_dir / 'smoke_report.json').write_text(json.dumps(report, indent=2) + '\n')
    return 0 if report['success'] else 1


if __name__ == '__main__':
    sys.exit(main())
