#!/usr/bin/env python3
"""Four hosts each offer N/4 RPC/s to one ownership CP; run detached on 53."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import itertools
import json
import math
from pathlib import Path
import selectors
import shlex
import subprocess
import sys
import time

from aggregate_distributed import aggregate


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def parallel(function, values):
    with ThreadPoolExecutor(max_workers=5) as pool:
        return list(pool.map(function, values))


class Endpoint:
    def __init__(self, host, repo, ssh, local=False):
        self.host, self.repo, self.ssh, self.local = host, repo, ssh, local
        self.source = str(Path(repo) / 'ownership_bench')

    def invocation(self, command):
        return command if self.local else self.ssh + [self.host, shlex.join(command)]

    def run(self, command, timeout=40):
        return subprocess.check_output(self.invocation(command), text=True, timeout=timeout)

    def control(self, action, directory=None, *extra, server=False):
        command = ['python3', self.source + ('/control.py' if server else '/distributed_control.py'), action]
        if directory is not None:
            command += ['--directory', str(directory)]
        return json.loads(self.run(command + list(extra)))

    def read(self, directory, name):
        return self.run(['python3', self.source + '/distributed_control.py', 'read',
                         '--directory', str(directory), '--file', name])

    def clock(self):
        if self.local:
            return {'offset_us': 0, 'uncertainty_us': 0, 'samples': []}
        command = ['python3', self.source + '/distributed_control.py', 'clock']
        proc = subprocess.Popen(self.invocation(command), stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, text=True, bufsize=1)
        selector = selectors.DefaultSelector()
        selector.register(proc.stdout, selectors.EVENT_READ)
        def line():
            if not selector.select(15):
                raise RuntimeError('clock probe timeout: ' + self.host)
            value = proc.stdout.readline().strip()
            if not value:
                raise RuntimeError('clock probe disconnected: ' + self.host)
            return value
        try:
            if line() != 'ready':
                raise RuntimeError('bad clock probe handshake')
            samples = []
            for _ in range(7):
                begin = time.time_ns() // 1000
                proc.stdin.write('ping\n')
                proc.stdin.flush()
                remote = int(line())
                end = time.time_ns() // 1000
                samples.append({'offset_us': remote - (begin + end) / 2,
                                'uncertainty_us': (end - begin) / 2})
            best = min(samples, key=lambda row: row['uncertainty_us'])
            return dict(best, samples=samples)
        finally:
            selector.close()
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdout.close()

    def provenance(self):
        revision = self.run(['git', '-C', self.repo, 'rev-parse', 'HEAD']).strip()
        manifest = json.loads(self.run(['cat', self.source + '/build/build_manifest.json']))
        built = self.run(['cat', self.source + '/build/BUILD_OK']).strip()
        if manifest['revision'] != revision or built != revision:
            raise RuntimeError('stale build on ' + self.host)
        return {'revision': revision, 'build_manifest': manifest}


def main():
    source = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--local', action='store_true', help='local processes for integration checks')
    parser.add_argument('--client-hosts', required=True, help='comma-separated load-generator hosts')
    parser.add_argument('--server-ssh', required=True, help='host that runs ownership_server')
    parser.add_argument('--repo', required=True, help='harness checkout on every host (same path)')
    parser.add_argument('--target', required=True, help='host:port the generators dial (the server)')
    parser.add_argument('--ssh-config')
    parser.add_argument('--known-hosts')
    parser.add_argument('--ssh-control-dir', type=Path, help='short private path for reused SSH connections')
    parser.add_argument('--client-processes-per-node', type=int, default=1)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--event-profile', type=Path, required=True,
                        help='own/release mix extracted from a Storage-CP log by extract_profile.py')
    parser.add_argument('--modes', default='striped_id,striped_path,global_path,noop')
    parser.add_argument('--batches', default='1,64,256')
    parser.add_argument('--rates', default='500,1000,2000,5000,10000,20000,40000,80000',
                        help='TOTAL RPC/s across all four generator hosts')
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--duration', type=float, default=20)
    parser.add_argument('--prefill-files', type=int, default=100000, help='TOTAL prefill, divided across all client processes')
    parser.add_argument('--partitions', type=int, default=64)
    parser.add_argument('--channels', type=int, default=8)
    parser.add_argument('--cq-threads', type=int, default=8)
    parser.add_argument('--max-inflight', type=int, default=4096)
    parser.add_argument('--deadline-ms', type=int, default=2000)
    parser.add_argument('--max-pollers', type=int, default=32)
    parser.add_argument('--server-api', choices=['sync', 'async'], default='sync')
    parser.add_argument('--server-cq-count', type=int, default=16)
    parser.add_argument('--server-cq-threads', type=int, default=32)
    parser.add_argument('--server-request-slots', type=int, default=4096)
    parser.add_argument('--logical-shards', type=int, default=1024)
    parser.add_argument('--start-delay-s', type=float, default=10)
    parser.add_argument('--max-clock-uncertainty-ms', type=float, default=2.5)
    args = parser.parse_args()
    hosts = args.client_hosts.split(',')
    client_count = 4 * args.client_processes_per_node
    modes, batches, rates = args.modes.split(','), list(map(int, args.batches.split(','))), list(map(float, args.rates.split(',')))
    if (len(hosts) != 4 or len(set(hosts)) != 4 or
            set(modes) - {'striped_id', 'striped_path', 'global_path', 'noop'} or
            not rates or any(not math.isfinite(q) or q <= 0 for q in rates) or
            not batches or min(batches) < 1 or max(batches) > 65536 or
            args.duration <= 0 or args.repeats < 1 or args.prefill_files < client_count or
            not 1 <= args.client_processes_per_node <= 8 or
            args.start_delay_s < 2 or args.max_clock_uncertainty_ms <= 0):
        parser.error('invalid matrix, four distinct hosts, or barrier configuration')
    profile = json.loads(args.event_profile.read_text())
    if min(profile['own_weight'], profile['release_weight']) <= 0:
        parser.error('profile weights must be positive')
    cells = []
    for repeat, mode, batch, rate in itertools.product(range(args.repeats), modes, batches, rates):
        cells.append({'index': len(cells), 'repeat': repeat, 'mode': mode, 'batch': batch,
                      'workload': 'empirical', 'rpc_qps': rate,
                      'rpc_qps_per_host': rate / 4,
                      'rpc_qps_per_client': rate / client_count})
    fill = [args.prefill_files // client_count + (i < args.prefill_files % client_count)
            for i in range(client_count)]
    plan = {'distributed': True, 'client_hosts': hosts, 'server': args.server_ssh,
            'client_processes_per_node': args.client_processes_per_node, 'client_count': client_count,
            'cells': cells, 'duration_s': args.duration, 'prefill_files': args.prefill_files,
            'prefill_per_client': fill, 'event_profile': profile,
            'minimum_workload_seconds': len(cells) * args.duration,
            'measurement': 'gRPC + in-memory table; no persistence or HDFS delete',
            'arguments': {key: str(value) if isinstance(value, Path) else value
                          for key, value in vars(args).items()}}
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    save(output / 'plan.json', plan)
    ssh = ['ssh']
    if args.ssh_config:
        ssh += ['-F', args.ssh_config]
    ssh += ['-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '-o', 'StrictHostKeyChecking=yes']
    if args.known_hosts:
        ssh += ['-o', 'UserKnownHostsFile=' + args.known_hosts]
    if args.ssh_control_dir and not args.local:
        control_dir = args.ssh_control_dir.resolve()
        control_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        if control_dir.stat().st_uid != __import__('os').getuid():
            raise RuntimeError('SSH socket directory is not owned by current user')
        control_dir.chmod(0o700)
        if len(str(control_dir)) + 42 >= 104:
            raise RuntimeError('SSH control path too long; choose a shorter directory')
        ssh += ['-o', 'ControlMaster=auto', '-o', 'ControlPersist=600',
                '-o', 'ControlPath=' + str(control_dir / '%C')]
    repo = str(source.parent) if args.local else args.repo
    host_endpoints = [Endpoint(host, repo, ssh, args.local) for host in hosts]
    clients = [endpoint for endpoint in host_endpoints for _ in range(args.client_processes_per_node)]
    server = Endpoint(args.server_ssh, repo, ssh, args.local)
    endpoints = host_endpoints + [server]
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    (output / 'driver.pid').write_text(str(__import__('os').getpid()) + '\n')
    (output / 'revision.txt').write_text(revision + '\n')
    def inspect():
        return json.loads(server.run([server.source + '/build/ownership_client', '--inspect-only',
                                     '--target=' + args.target, '--deadline-ms=10000']))
    def snapshots():
        return {endpoint.host: value for endpoint, value in zip(endpoints, parallel(
            lambda endpoint: endpoint.control('snapshot'), endpoints))}
    failures, records = 0, []
    try:
        provenance = parallel(lambda endpoint: endpoint.provenance(), endpoints)
        if any(record['revision'] != revision for record in provenance):
            raise RuntimeError('source revision differs between driver and participating nodes')
        save(output / 'builds.json', dict(zip([e.host for e in endpoints], provenance)))
        save(output / 'hosts_before.json', snapshots())
        base = time.time_ns() // 1000
        for cell in cells:
            name = '{index:04d}_{mode}_b{batch}_empirical_q{rpc_qps:g}_r{repeat}'.format(**cell)
            directory = output / name
            directory.mkdir()
            save(directory / 'parameters.json', cell)
            server_dir = output / 'server' / name
            client_dirs = [output / 'clients' / str(i) / name for i in range(client_count)]
            started, launched = False, []
            print('START', name, 'total_qps=', cell['rpc_qps'], 'each_qps=', cell['rpc_qps_per_client'], flush=True)
            try:
                before_hosts = snapshots()
                host_clocks = parallel(lambda endpoint: endpoint.clock(), host_endpoints)
                save(directory / 'clocks.json', dict(zip(hosts, host_clocks)))
                clocks = [clock for clock in host_clocks for _ in range(args.client_processes_per_node)]
                if any(clock['uncertainty_us'] > args.max_clock_uncertainty_ms * 1000 for clock in clocks):
                    raise RuntimeError('clock uncertainty exceeds start-window tolerance')
                started = True
                server.control('start', server_dir, '--binary', server.source + '/build/ownership_server',
                               '--', '--listen=' + args.target, '--mode=' + cell['mode'],
                               '--partitions=' + str(args.partitions),
                               '--max-pollers=' + str(args.max_pollers),
                               '--api=' + args.server_api,
                               '--cq-count=' + str(args.server_cq_count),
                               '--cq-threads=' + str(args.server_cq_threads),
                               '--request-slots=' + str(args.server_request_slots), server=True)
                initial = inspect()
                if initial['snapshot']['files'] or initial['snapshot']['refs'] or initial['snapshot']['batches']:
                    raise RuntimeError('CP is not a fresh empty process')
                save(directory / 'server_initial.json', initial)
                commands = []
                for i, endpoint in enumerate(clients):
                    child_dir = client_dirs[i]
                    command = [endpoint.source + '/build/ownership_client', '--distributed',
                               '--target=' + args.target, '--workload=empirical',
                               '--rpc-qps=' + str(cell['rpc_qps_per_client']),
                               '--phase-offset-fraction=' + str(i / client_count),
                               '--duration=' + str(args.duration), '--batch=' + str(cell['batch']),
                               '--prefill-files=' + str(fill[i]), '--run-id=' + str(base + cell['index'] * client_count + i),
                               '--logical-shards=' + str(args.logical_shards), '--channels=' + str(args.channels),
                               '--cq-threads=' + str(args.cq_threads), '--max-inflight=' + str(args.max_inflight),
                               '--deadline-ms=' + str(args.deadline_ms), '--own-weight=' + str(profile['own_weight']),
                               '--release-weight=' + str(profile['release_weight']),
                               '--profile-source=' + str(args.event_profile),
                               '--ready-file=' + str(child_dir / 'ready.json'),
                               '--start-file=' + str(child_dir / 'start.txt'),
                               '--output=' + str(child_dir / 'result.json')]
                    save(directory / ('client_' + str(i) + '.command.json'), command)
                    # Track before launch so a partially started helper is also cleaned up.
                    launched.append(i)
                    commands.append(command)
                parallel(lambda i: clients[i].control('start', client_dirs[i], '--', *commands[i]),
                         range(client_count))
                deadline = time.monotonic() + 100
                while True:
                    statuses = parallel(lambda i: clients[i].control('status', client_dirs[i]), range(client_count))
                    if any('done' in status for status in statuses):
                        raise RuntimeError('client exited before common start barrier: ' + str(statuses))
                    if all('ready' in status for status in statuses):
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError('clients did not all reach prefill barrier')
                    time.sleep(.2)
                save(directory / 'ready.json', statuses)
                global_begin = time.monotonic()
                before = inspect()
                save(directory / 'server_before.json', before)
                expected_prefill = 0 if cell['mode'] == 'noop' else sum(fill)
                if (before['snapshot']['files'] != expected_prefill or
                        before['snapshot']['refs'] != expected_prefill or
                        any(before['snapshot'][key] for key in ['duplicates', 'missing', 'invalid'])):
                    raise RuntimeError('global prefill validation failed before timed window')
                target = time.time_ns() // 1000 + round(args.start_delay_s * 1e6)
                armed = parallel(lambda i: clients[i].control('arm', client_dirs[i], '--start-unix-us',
                                 str(round(target + clocks[i]['offset_us']))), range(client_count))
                save(directory / 'barrier.json', {'controller_target_start_unix_us': target, 'armed': armed})
                deadline = time.monotonic() + args.start_delay_s + args.duration + 4 * args.deadline_ms / 1000 + 45
                # No SSH status polling during the measured workload window.
                time.sleep(max(0, target / 1e6 + args.duration - time.time()))
                while True:
                    statuses = parallel(lambda i: clients[i].control('status', client_dirs[i]), range(client_count))
                    if all('done' in status for status in statuses):
                        break
                    if any(not status.get('running') and not status.get('supervisor_running')
                           and 'done' not in status for status in statuses):
                        raise RuntimeError('client disappeared without exit record')
                    if time.monotonic() >= deadline:
                        raise RuntimeError('clients did not drain within bounded run deadline')
                    time.sleep(.5)
                after = inspect()
                after['elapsed_since_before_s'] = time.monotonic() - global_begin
                save(directory / 'server_after.json', after)
                results = []
                collected = parallel(lambda i: clients[i].control('collect', client_dirs[i]), range(client_count))
                for i, endpoint in enumerate(clients):
                    (directory / ('client_' + str(i) + '.log')).write_text(collected[i]['log'])
                    if not statuses[i].get('result_exists'):
                        continue
                    result = collected[i]['result']
                    result['generator_host'] = endpoint.host
                    result['generator_process_index'] = i % args.client_processes_per_node
                    result['config']['client_processes_per_node'] = args.client_processes_per_node
                    result['timing'].update({'controller_target_start_unix_us': target,
                        'controller_actual_start_unix_us': result['timing']['actual_start_unix_us'] - clocks[i]['offset_us'],
                        'clock_offset_us': clocks[i]['offset_us'], 'clock_uncertainty_us': clocks[i]['uncertainty_us']})
                    save(directory / ('client_' + str(i) + '.json'), result)
                    results.append(result)
                after_hosts = snapshots()
                save(directory / 'hosts.json', {'before': before_hosts, 'after': after_hosts})
                flaps = {host: {nic: count - before_hosts[host]['carrier_down_count'].get(nic, count)
                               for nic, count in after_hosts[host]['carrier_down_count'].items()
                               if count > before_hosts[host]['carrier_down_count'].get(nic, count)}
                         for host in before_hosts}
                if len(results) == client_count:
                    result = aggregate(results, before, after, cell['rpc_qps'],
                                       expected_client_count=client_count)
                    actuals = [row['timing']['controller_actual_start_unix_us'] for row in results]
                    start_bound_ms = (max(actuals) - min(actuals) + 2 * max(c['uncertainty_us'] for c in clocks)) / 1000
                else:
                    result = {'distributed': True, 'incomplete': True, 'valid': False,
                              'capacity_met': False, 'qos_met': False, 'classification': 'invalid',
                              'config': dict(cell, duration_s=args.duration),
                              'server': {'mode': cell['mode'], 'before': before, 'after': after},
                              'errors': ['one or more clients exited without result JSON'],
                              'available_clients': len(results)}
                    start_bound_ms = None
                infrastructure_ok = not any(flaps.values()) and (start_bound_ms is None or start_bound_ms <= 10)
                exits = [status['done']['exit_code'] for status in statuses]
                result['correctness_valid'] = result['valid']
                if not infrastructure_ok or any(exits):
                    result['valid'] = False
                    result['qos_met'] = False
                    result['classification'] = 'infrastructure' if not infrastructure_ok else 'invalid'
                    result['errors'].append('infrastructure gate failed' if not infrastructure_ok else 'nonzero client exit')
                save(directory / 'result.json', result)
                status = {'client_exit_codes': exits, 'client_exit_code': max(exits),
                          'carrier_flaps': flaps, 'infrastructure_ok': infrastructure_ok,
                          'start_spread_upper_bound_ms': start_bound_ms}
                save(directory / 'status.json', status)
                invalid = not result['valid'] or not infrastructure_ok or any(exits)
                failures += int(invalid)
                records.append({'cell': cell, 'valid': result['valid'], 'status': status,
                                'classification': result.get('classification'),
                                'qos_met': result.get('qos_met')})
                save(output / 'progress.json', {'completed_cells': len(records), 'failed_cells': failures,
                                               'planned_cells': len(cells), 'last': records[-1]})
                print('FINISH', name, 'valid=', result['valid'], 'exits=', exits,
                      'qos_met=', result.get('qos_met'), flush=True)
            except Exception as error:
                (directory / 'ERROR').write_text(str(error) + '\n')
                raise
            finally:
                cleanup_errors = []
                def stop_client(i):
                    try:
                        clients[i].control('stop', client_dirs[i])
                    except Exception as error:
                        return str(error)
                    return None
                cleanup_errors.extend(error for error in parallel(stop_client, launched) if error)
                if started:
                    try:
                        server.control('stop', server_dir, server=True)
                    except Exception as error:
                        cleanup_errors.append(str(error))
                if cleanup_errors:
                    save(directory / 'cleanup_errors.json', cleanup_errors)
                    raise RuntimeError('could not stop owned benchmark processes: ' + str(cleanup_errors))
        save(output / 'hosts_after.json', snapshots())
        save(output / 'DONE', {'cells': len(cells), 'failed_cells': failures})
        save(output / 'distributed_summary.json', records)
    except BaseException as error:
        (output / 'FAILED').write_text(str(error) + '\n')
        raise


if __name__ == '__main__':
    main()
