#!/usr/bin/env python3
"""Fixed async ownership configuration; vary only aggregate offered RPC/s."""
import argparse
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

RATES = [166000, 400000, 800000, 1000000, 1200000, 1600000,
         1000000, 1200000, 1000000, 1200000]
FIXED = {'modes': 'striped_id', 'batches': 1, 'repeats': 1,
         'client-processes-per-node': 8, 'partitions': 64, 'channels': 2,
         'cq-threads': 2, 'max-inflight': 256, 'deadline-ms': 2000,
         'server-api': 'async', 'server-cq-count': 16,
         'server-cq-threads': 32, 'server-request-slots': 4096}


def save(path, value):
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def assess(result, status):
    """Use due-to-ACK latency and successful window throughput, never legacy QoS."""
    reasons = []
    fatal = (not status.get('infrastructure_ok') or not result.get('valid') or
             result.get('incomplete') or any(status.get('client_exit_codes', [])))
    if fatal:
        return {'fatal': True, 'slo_met': False, 'million_goal_met': False,
                'reasons': ['invalid_or_infrastructure_failure'],
                'errors': result.get('errors', []), 'status': status}
    clients = result['clients']
    if len(clients) != 32 or result['config']['client_count'] != 32:
        return {'fatal': True, 'slo_met': False, 'million_goal_met': False,
                'reasons': ['requires_all_32_clients']}
    target = result['config']['rpc_qps']
    successful = result['mutations']['successful_mutations_per_s_window']
    for key in ('grpc_errors', 'app_errors', 'duplicates', 'missing', 'invalid'):
        if result['rpc'][key]:
            reasons.append(key)
    for key in ('schedule_missed_jobs', 'capacity_rejected_jobs', 'pool_underflows', 'failed_jobs'):
        if result['workload_accounting'][key]:
            reasons.append(key)
    rows = [('pooled', result['latency'], successful / target)]
    for client in clients:
        rows.append(('client_' + str(client['index']), client['latency'],
                     client['successful_mutations_per_s_window'] / client['target_rpc_qps']))
        for key in ('schedule_missed_jobs', 'capacity_rejected_jobs', 'pool_underflows', 'failed_jobs'):
            if client['workload_accounting'][key]:
                reasons.append('client_' + str(client['index']) + ':' + key)
    for label, latency, fraction in rows:
        hist = latency['scheduled_to_complete_lifecycle']
        if not hist['samples']:
            reasons.append(label + ':missing_lifecycle_samples')
        if hist['p99_ms'] > 1:
            reasons.append(label + ':lifecycle_p99_above_1ms')
        if hist['p99_9_ms'] > 5:
            reasons.append(label + ':lifecycle_p99_9_above_5ms')
        if fraction < .999:
            reasons.append(label + ':successful_window_fraction_below_99_9_percent')
    lifecycle = result['latency']['scheduled_to_complete_lifecycle']
    return {'fatal': False, 'slo_met': not reasons,
            'million_goal_met': not reasons and successful >= 1000000,
            'reasons': reasons, 'target_rpc_qps': target,
            'successful_mutations_per_s_window': successful,
            'minimum_client_successful_window_fraction': min(row[2] for row in rows[1:]),
            'pooled_lifecycle_p99_ms': lifecycle['p99_ms'],
            'pooled_lifecycle_p99_9_ms': lifecycle['p99_9_ms'],
            'maximum_client_lifecycle_p99_ms': max(row[1]['scheduled_to_complete_lifecycle']['p99_ms'] for row in rows[1:]),
            'maximum_client_lifecycle_p99_9_ms': max(row[1]['scheduled_to_complete_lifecycle']['p99_9_ms'] for row in rows[1:]),
            'latency': result['latency'], 'rpc': result['rpc'],
            'workload_accounting': result['workload_accounting'],
            'timing': result['timing'], 'server_metrics': result['server'].get('metrics', {}),
            'raw_valid': result['valid'], 'legacy_qos_met_not_used': result.get('qos_met')}


def command(args, directory, rate, smoke=False):
    options = dict(FIXED, rates=rate, duration=2 if smoke else args.duration,
                   **{'prefill-files': 3200 if smoke else 800000,
                      'repo': args.repo, 'ssh-config': args.ssh_config,
                      'client-hosts': args.client_hosts, 'server-ssh': args.server_ssh,
                      'target': args.target, 'event-profile': args.event_profile,
                      'known-hosts': args.known_hosts, 'ssh-control-dir': args.ssh_control_dir,
                      'output': directory})
    return [sys.executable, str(Path(__file__).with_name('distributed_runner.py')), '--execute'] + [
        '--' + key + '=' + str(value) for key, value in options.items()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--repo', required=True, help='harness checkout on every host (same path)')
    parser.add_argument('--client-hosts', required=True, help='comma-separated load-generator hosts')
    parser.add_argument('--server-ssh', required=True, help='host that runs ownership_server')
    parser.add_argument('--target', required=True, help='host:port the generators dial')
    parser.add_argument('--event-profile', required=True, help='own/release mix from extract_profile.py')
    parser.add_argument('--ssh-config', default=str(Path.home() / '.ssh/config'))
    parser.add_argument('--known-hosts', required=True)
    parser.add_argument('--ssh-control-dir', required=True, help='short private path for reused SSH connections')
    parser.add_argument('--duration', type=float, default=20)
    args = parser.parse_args()
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error('duration must be positive and finite')
    plan = {'rates': RATES, 'duration_s': args.duration, 'fixed': FIXED,
            'prefill_files': 800000, 'smoke': {'rate': 10000, 'duration_s': 2, 'prefill_files': 3200},
            'scope': 'async gRPC plus in-memory reference table; no HDFS delete or durability',
            'thresholds': {'successful_mutations_per_s_window': 1000000,
                           'pooled_and_each_client_lifecycle_p99_ms': 1,
                           'pooled_and_each_client_lifecycle_p99_9_ms': 5,
                           'minimum_successful_window_fraction': .999,
                           'missed_jobs': 0, 'inflight_rejections': 0, 'errors': 0},
            'latency_scope': 'all admitted scheduled arrivals through ACK, including drain',
            'measurement_seconds': 2 + len(RATES) * args.duration,
            'arguments': {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()}}
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    plan['revision'] = subprocess.check_output(['git', '-C', str(Path(__file__).resolve().parent.parent),
                                                'rev-parse', 'HEAD'], text=True).strip()
    save(output / 'plan.json', plan)
    (output / 'driver.pid').write_text(str(os.getpid()) + '\n')
    records = []
    begin = time.time()
    try:
        for index, rate in enumerate([10000] + RATES):
            smoke = index == 0
            name = f'{index:02d}_' + ('smoke' if smoke else 'q' + str(rate))
            directory = output / 'trials' / name
            argv = command(args, directory, rate, smoke)
            save(output / 'active_trial.json', {'index': index, 'smoke': smoke, 'rate': rate,
                                               'directory': str(directory), 'command': argv})
            print('START', name, flush=True)
            with (output / (name + '.log')).open('w') as log:
                child = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT)
                try:
                    code = child.wait()
                except BaseException:
                    if child.poll() is None:
                        child.send_signal(signal.SIGINT)
                        child.wait()  # Allow distributed runner to clean up owned processes.
                    raise
            paths = list(directory.glob('[0-9]*_*/result.json'))
            if len(paths) != 1:
                raise RuntimeError(f'{name}: missing unique result; runner exit {code}')
            result = json.loads(paths[0].read_text())
            status = json.loads(paths[0].with_name('status.json').read_text())
            observation = assess(result, status)
            observation.update(index=index, smoke=smoke, result_path=str(paths[0]), runner_exit_code=code)
            records.append(observation)
            save(output / 'summary.json', {'plan': plan, 'trials': records,
                 'confirmed_million_rates': [q for q in sorted(set(RATES)) if
                     sum(not row['smoke'] and row.get('target_rpc_qps') == q and row['million_goal_met']
                         for row in records) >= 3]})
            save(output / 'progress.json', {'completed_trials': len(records), 'planned_trials': len(RATES) + 1,
                                            'elapsed_s': time.time() - begin, 'last': observation})
            print('FINISH', name, 'slo_met=', observation['slo_met'],
                  'million_goal_met=', observation['million_goal_met'], flush=True)
            if code or observation['fatal']:
                raise RuntimeError(f'{name}: invalid result or infrastructure/runner failure')
        save(output / 'DONE', {'completed_trials': len(records), 'elapsed_s': time.time() - begin})
    except BaseException as error:
        save(output / 'FAILED', {'error': str(error), 'completed_trials': len(records),
                                 'elapsed_s': time.time() - begin})
        raise


if __name__ == '__main__':
    main()
