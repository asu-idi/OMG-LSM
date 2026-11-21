#!/usr/bin/env python3
"""Plan or run isolated batched ownership experiments. Launch this detached on node 53."""
import argparse
import itertools
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time

from control import snapshot


def csv_values(value, kind=str):
    return [kind(item) for item in value.split(',')]


def main():
    source = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', choices=['smoke', 'ramp', 'empirical'], default='smoke')
    parser.add_argument('--event-profile', type=Path, default=None,
                        help='own/release mix extracted from a Storage-CP log by extract_profile.py (needed by --profile=empirical)')
    parser.add_argument('--execute', action='store_true', help='without this, only print plan')
    parser.add_argument('--target', default='127.0.0.1:58071')
    parser.add_argument('--server-ssh', default='', help='empty = local integration test')
    parser.add_argument('--ssh-config')
    parser.add_argument('--known-hosts', help='optional verified task-specific known_hosts')
    parser.add_argument('--server-repo', default=str(source.parent))
    parser.add_argument('--server-output', help='remote logs; default OUTPUT/server')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--modes', default='noop,global_path,striped_path,striped_id')
    parser.add_argument('--batches')
    parser.add_argument('--rates')
    parser.add_argument('--workloads')
    parser.add_argument('--duration', type=float)
    parser.add_argument('--warmup', type=float)
    parser.add_argument('--repeats', type=int)
    parser.add_argument('--prefill-files', type=int)
    parser.add_argument('--partitions', type=int, default=64)
    parser.add_argument('--channels', type=int, default=8)
    parser.add_argument('--cq-threads', type=int, default=8)
    parser.add_argument('--max-inflight', type=int, default=4096)
    parser.add_argument('--deadline-ms', type=int, default=2000)
    parser.add_argument('--max-pollers', type=int, default=32)
    parser.add_argument('--logical-shards', type=int, default=1024)
    parser.add_argument('--fanin', type=int, default=4)
    parser.add_argument('--reserve-files', type=int, default=0)
    args = parser.parse_args()
    smoke = args.profile == 'smoke'
    modes = csv_values(args.modes)
    batches = csv_values(args.batches or ('8' if smoke else '1,64,256'), int)
    rates = csv_values(args.rates or ('200' if smoke else '500,1000,2000,5000,10000,20000'), float)
    workloads = csv_values(args.workloads or ('flush,compaction,migration,mixed' if smoke else
                                            'empirical' if args.profile == 'empirical' else 'mixed'))
    event_profile = None
    if 'empirical' in workloads:
        if args.event_profile is None:
            parser.error('--profile=empirical needs --event-profile=<json from extract_profile.py>')
        event_profile = json.loads(args.event_profile.read_text())
        if min(event_profile['own_weight'], event_profile['release_weight']) < 1:
            parser.error('event profile needs positive own_weight and release_weight')
    duration = args.duration if args.duration is not None else (2 if smoke else 20)
    warmup = args.warmup if args.warmup is not None else (0 if smoke or 'empirical' in workloads else 3)
    repeats = args.repeats if args.repeats is not None else (1 if smoke else 3)
    prefill = args.prefill_files if args.prefill_files is not None else (256 if smoke else 100000)
    if 'empirical' in workloads and warmup:
        parser.error('empirical uses prefill to warm the server; separate churn warmup would alter live refs')
    if (set(modes) - {'noop', 'global_path', 'striped_path', 'striped_id'} or
        set(workloads) - {'flush', 'compaction', 'migration', 'mixed', 'empirical'} or
        min(batches) < 1 or max(batches) * args.fanin > 65536 or
        min(rates) <= 0 or duration <= 0 or warmup < 0 or repeats < 1 or prefill < 0):
        parser.error('invalid matrix or batch*fanin exceeds server max-batch=65536')
    cells = []
    for repeat, mode, batch, workload, rate in itertools.product(range(repeats), modes, batches, workloads, rates):
        cells.append({'index': len(cells), 'repeat': repeat, 'mode': mode, 'batch': batch,
                      'workload': workload, 'rpc_qps': rate})
    output = args.output.resolve()
    remote_output = args.server_output or str(output / 'server')
    remote_source = str(Path(args.server_repo) / 'ownership_bench')
    plan = {'profile': args.profile, 'cells': cells, 'duration_s': duration, 'warmup_s': warmup,
            'prefill_files': prefill, 'arguments': vars(args).copy(),
            'minimum_workload_seconds': len(cells) * (duration + warmup),
            'measurement': 'gRPC + in-memory reference table; no durability or HDFS I/O'}
    plan['arguments']['output'] = str(output)
    plan['arguments']['event_profile'] = str(args.event_profile.resolve()) if args.event_profile else None
    if event_profile is not None:
        plan['event_profile'] = event_profile
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return
    # Refuse to mix with an earlier experiment or overwrite its results.
    output.mkdir(parents=True, exist_ok=False)
    (output / 'plan.json').write_text(json.dumps(plan, indent=2) + '\n')
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    (output / 'revision.txt').write_text(revision + '\n')
    if (source / 'build/build_manifest.json').exists():
        (output / 'client_build_manifest.json').write_text((source / 'build/build_manifest.json').read_text())
    (output / 'driver.pid').write_text(str(os.getpid()) + '\n')
    ssh = ['ssh']
    if args.ssh_config:
        ssh += ['-F', args.ssh_config]
    ssh += ['-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '-o', 'StrictHostKeyChecking=yes']
    if args.known_hosts:
        ssh += ['-o', 'UserKnownHostsFile=' + args.known_hosts]

    def remote(command):
        invocation = ssh + [args.server_ssh, shlex.join(command)] if args.server_ssh else command
        return subprocess.check_output(invocation, text=True, timeout=40)

    def control(action, *extra):
        return json.loads(remote(['python3', remote_source + '/control.py', action] + list(extra)))

    def host_snapshot(label):
        data = {'client': snapshot(), 'server': control('snapshot')}
        (output / (label + '.json')).write_text(json.dumps(data, indent=2) + '\n')

    def run_client(cell, cell_dir, seconds, fill, run_id, name):
        cmd = [str(source / 'build/ownership_client'), '--target=' + args.target,
               '--rpc-qps=' + str(cell['rpc_qps']), '--duration=' + str(seconds),
               '--batch=' + str(cell['batch']), '--workload=' + cell['workload'],
               '--fanin=' + str(args.fanin), '--logical-shards=' + str(args.logical_shards),
               '--channels=' + str(args.channels), '--cq-threads=' + str(args.cq_threads),
               '--max-inflight=' + str(args.max_inflight), '--deadline-ms=' + str(args.deadline_ms),
               '--prefill-files=' + str(fill), '--run-id=' + str(run_id),
               '--output=' + str(cell_dir / (name + '.json'))]
        if cell['workload'] == 'empirical':
            cmd += ['--own-weight=' + str(event_profile['own_weight']),
                    '--release-weight=' + str(event_profile['release_weight']),
                    '--profile-source=' + str(args.event_profile.resolve())]
        (cell_dir / (name + '.command.json')).write_text(json.dumps(cmd) + '\n')
        with (cell_dir / (name + '.log')).open('w') as log:
            # Four dependent phases plus per-RPC deadline drain. Setup may take longer.
            result = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT,
                                    timeout=seconds + max(180, 8 * args.deadline_ms / 1000 + fill / 1000))
        return result.returncode

    failures = 0
    try:
        host_snapshot('hosts_before')
        # Same source and compiler/dependency evidence from both machines.
        remote_revision = remote(['git', '-C', args.server_repo, 'rev-parse', 'HEAD']).strip()
        if remote_revision != revision:
            raise RuntimeError('client/server git revisions differ')
        remote_manifest = remote(['cat', remote_source + '/build/build_manifest.json'])
        (output / 'server_build_manifest.json').write_text(remote_manifest)
        run_base = time.time_ns() // 1000
        for cell in cells:
            name = '{index:04d}_{mode}_b{batch}_{workload}_q{rpc_qps:g}_r{repeat}'.format(**cell)
            cell_dir = output / name
            cell_dir.mkdir()
            server_dir = remote_output + '/' + name
            (cell_dir / 'parameters.json').write_text(json.dumps(cell, indent=2) + '\n')
            print('START', name, flush=True)
            started = False
            try:
                control('start', '--directory', server_dir, '--binary', remote_source + '/build/ownership_server',
                        '--', '--listen=' + args.target, '--mode=' + cell['mode'],
                        '--partitions=' + str(args.partitions), '--max-pollers=' + str(args.max_pollers),
                        '--reserve-files=' + str(args.reserve_files))
                started = True
                if warmup:
                    rc = run_client(cell, cell_dir, warmup, 0, run_base + 2 * cell['index'], 'warmup')
                    if rc:
                        raise RuntimeError('warmup failed: ' + str(rc))
                before = {'client': snapshot(), 'server': control('snapshot')}
                rc = run_client(cell, cell_dir, duration, prefill, run_base + 2 * cell['index'] + 1, 'result')
                after = {'client': snapshot(), 'server': control('snapshot')}
                (cell_dir / 'hosts.json').write_text(json.dumps({'before': before, 'after': after}, indent=2) + '\n')
                flaps = {side: {nic: count - before[side]['carrier_down_count'].get(nic, count)
                               for nic, count in after[side]['carrier_down_count'].items()
                               if count > before[side]['carrier_down_count'].get(nic, count)}
                         for side in ('client', 'server')}
                (cell_dir / 'status.json').write_text(json.dumps({'client_exit_code': rc,
                    'carrier_flaps': flaps, 'infrastructure_ok': not any(flaps.values())}) + '\n')
                failures += int(rc != 0 or any(flaps.values()))
                print('FINISH', name, 'exit=' + str(rc), 'carrier_flaps=' + str(flaps), flush=True)
            except Exception as error:
                failures += 1
                (cell_dir / 'ERROR').write_text(str(error) + '\n')
                print('ERROR', name, str(error), flush=True)
                # A setup/control failure is not a saturation point. Stop the sweep.
                raise
            finally:
                if started:
                    control('stop', '--directory', server_dir)
        host_snapshot('hosts_after')
        (output / 'DONE').write_text(json.dumps({'cells': len(cells), 'failed_cells': failures}) + '\n')
    except BaseException as error:
        (output / 'FAILED').write_text(str(error) + '\n')
        raise


if __name__ == '__main__':
    main()
