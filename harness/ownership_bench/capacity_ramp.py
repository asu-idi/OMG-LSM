#!/usr/bin/env python3
"""Adaptively bracket ownership CP capacity with four load-generator hosts.

The reported boundary is the configured latency/completion objective, not an
assertion of an absolute server maximum. Generator-limited trials never become
CP capacity failures. All distributed_runner arguments not listed here pass
through unchanged; each trial has a fresh CP and its own complete artifacts.
"""
import argparse
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time


def save(path, value):
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def classify(result, status, rpc_p99_ms=10.0, generator_p99_ms=1.0):
    """Separate delivered CP overload from load-generator/infrastructure limits.

    A single unsent terminal job per process is tolerated only here: the raw
    strict matrix QoS verdict is retained unmodified. Every process must still
    deliver >=99% of its target and meet the generator latency objective.
    """
    if not status.get('infrastructure_ok') or result.get('incomplete'):
        return {'classification': 'invalid', 'reason': 'infrastructure_or_incomplete_results'}
    clients = result.get('clients', [])
    if not clients or len(clients) != result['config']['client_count']:
        return {'classification': 'invalid', 'reason': 'missing_client_results'}
    rpc = result['rpc']
    pool_underflows = result['workload_accounting']['pool_underflows']
    if (any(rpc.get(key, 0) for key in ('duplicates', 'missing', 'invalid')) or
            rpc.get('app_errors', 0) != pool_underflows):
        return {'classification': 'invalid', 'reason': 'application_or_reference_error'}
    if any(result.get('server', {}).get('delta', {}).get(key, 0)
           for key in ('duplicates', 'missing', 'invalid')):
        return {'classification': 'invalid', 'reason': 'global_reference_error'}
    grpc_errors = rpc['grpc_errors']
    if not result['valid'] and not grpc_errors and not pool_underflows:
        return {'classification': 'invalid', 'reason': 'failed_validation_without_transport_errors',
                'errors': result.get('errors', [])}
    if not result['valid']:
        explained_by_lost_ack = {
            'client_local_validation_failed', 'rpc_or_application_errors',
            'failed_jobs_or_pool_underflow', 'global_final_files_mismatch',
            'global_final_refs_mismatch', 'nonzero client exit',
            'live_pool_differs_from_ACK_accounting',
            *(f'global_{key}_differs_from_ACK_accounting' for key in
              ('batches', 'mutations', 'registered', 'unregistered', 'gc_decisions'))}
        unexpected = [error for error in result.get('errors', [])
                      if re.sub(r'^client_\d+:', '', error) not in explained_by_lost_ack]
        if unexpected:
            return {'classification': 'invalid', 'reason': 'validation_errors_beyond_lost_ack',
                    'errors': unexpected}
    # Error responses can leave CP-applied requests without a client ACK. Keep
    # those counters for diagnosis, but do not infer a CP limit from a transport
    # error whose status code/cause was not captured by this client.
    starts = [row['rpc']['actual_started_rpcps_window'] / row['target_rpc_qps']
              for row in clients]
    completions = [row['rpc']['actual_completed_rpcps_window'] / row['target_rpc_qps']
                   for row in clients]
    lag = max(row['latency']['generator_start_lag']['p99_ms'] for row in clients)
    rtt = max(row['latency']['rpc_rtt']['p99_ms'] for row in clients)
    missed = [row['workload_accounting']['schedule_missed_jobs'] for row in clients]
    rejected = sum(row['workload_accounting']['capacity_rejected_jobs'] for row in clients)
    samples = all(row['latency']['generator_start_lag']['samples'] and
                  row['latency']['rpc_rtt']['samples'] for row in clients)
    generator_ok = samples and min(starts) >= .99 and lag <= generator_p99_ms and max(missed) <= 1 and rejected == 0
    if pool_underflows:
        outcome = 'pool_underflow'
    elif not generator_ok:
        outcome = 'generator_limited'
    elif grpc_errors:
        outcome = 'transport_errors'
    elif min(completions) < .99 or rtt > rpc_p99_ms:
        outcome = 'cp_path_overload'
    else:
        outcome = 'pass'
    metrics = result.get('server', {}).get('metrics', {})
    return {'classification': outcome, 'generator_gate_passed': bool(generator_ok),
            'raw_valid': result['valid'], 'raw_qos_met': result.get('qos_met'),
            'target_rpc_qps': result['config']['rpc_qps'],
            'actual_started_rpcps_window': rpc['actual_started_rpcps_window'],
            'actual_completed_rpcps_window': rpc['actual_completed_rpcps_window'],
            'successful_mutations_per_s_window': result['mutations']['successful_mutations_per_s_window'],
            'minimum_client_start_fraction': min(starts),
            'minimum_client_completion_fraction': min(completions),
            'maximum_client_rpc_p99_ms': rtt, 'maximum_client_generator_p99_ms': lag,
            'grpc_errors': grpc_errors, 'pool_underflows': pool_underflows,
            'schedule_missed_jobs_per_process': missed,
            'capacity_rejected_jobs': rejected,
            'server_avg_cpu_cores_global_snapshot_interval': metrics.get('avg_cpu_cores_global_snapshot_interval'),
            'server_rss_after_mb': metrics.get('rss_after_mb')}


class SearchLimit(RuntimeError):
    pass


class InvalidTrial(RuntimeError):
    pass


class CapacitySearch:
    """A bounded adaptive search with an injectable trial executor for tests."""
    def __init__(self, trial, *, start_rate=1000, max_rate=1000000,
                 processes_per_node=8, repeats=3, refinement_rounds=3,
                 max_trials=36, probe_overload=True):
        self.trial = trial
        self.start_rate, self.max_rate = start_rate, max_rate
        self.repeats = repeats
        self.refinement_rounds, self.max_trials = refinement_rounds, max_trials
        self.probe_overload = probe_overload
        self.processes = processes_per_node
        self.history = []
        self.cache = {}

    def run_trial(self, rate, phase='ramp'):
        if len(self.history) >= self.max_trials:
            raise SearchLimit('trial_budget_reached')
        observation = self.trial(rate, self.processes, phase)
        record = dict(observation, rpc_qps=rate, processes_per_node=self.processes,
                      mode='striped_id', phase=phase)
        self.history.append(record)
        if record['classification'] == 'invalid':
            raise InvalidTrial('invalid trial: ' + json.dumps(record))
        return record

    def assess(self, rate, repeats=1, phase='ramp'):
        while True:
            key = (rate, self.processes)
            records = self.cache.setdefault(key, [])
            terminal = records[-1]['classification'] if records and records[-1]['classification'] not in ('pass', 'cp_path_overload') else None
            while len(records) < repeats and not terminal:
                records.append(self.run_trial(rate, phase=phase))
                outcome = records[-1]['classification']
                terminal = outcome if outcome not in ('pass', 'cp_path_overload') else None
            if terminal:
                return terminal
            outcomes = [record['classification'] for record in records]
            if all(outcome == 'pass' for outcome in outcomes):
                return 'pass'
            if repeats == 1 or outcomes.count('cp_path_overload') >= 2:
                return 'cp_path_overload'
            return 'unstable'

    def run(self):
        lower, upper, candidate = None, None, None
        rate, stop = self.start_rate, None
        probe = None
        search_guard, search_guard_reason, fatal_error = None, None, None
        try:
            # One observation per doubling, then repeat the first failure.
            while upper is None:
                verdict = self.assess(rate)
                if verdict == 'cp_path_overload':
                    verdict = self.assess(rate, self.repeats, 'confirm_overload')
                if verdict == 'pass':
                    candidate = rate
                    if rate >= self.max_rate:
                        stop = 'configured_rate_guard_reached'
                        break
                    rate = min(self.max_rate, rate * 2)
                elif verdict == 'cp_path_overload':
                    upper = rate
                else:
                    stop = verdict
                    search_guard, search_guard_reason = rate, verdict
                    break
            # Confirm a passing lower bound under the same fixed configuration.
            # If the first tested point failed, search down rather than inventing
            # a passing zero-load baseline.
            if candidate is None and (upper is not None or search_guard is not None):
                candidate = max(1, (upper if upper is not None else search_guard) / 2)
            while candidate is not None:
                verdict = self.assess(candidate, self.repeats, 'confirm_pass')
                if verdict == 'pass':
                    lower = candidate
                    break
                if verdict == 'cp_path_overload':
                    upper = candidate if upper is None else min(upper, candidate)
                elif verdict == 'unstable':
                    stop = stop or 'unstable'
                else:
                    stop = stop or verdict
                    if search_guard is None or candidate < search_guard:
                        search_guard, search_guard_reason = candidate, verdict
                if candidate <= 1:
                    stop = stop or 'no_confirmed_passing_rate'
                    break
                candidate = max(1, candidate / 2)
            # Doubling can skip a moderate latency boundary and land directly
            # in lost ACKs, exhausted client pools, or generator lag. Such a
            # point is only a search guard, never a confirmed CP upper bound.
            # Approach it from the confirmed pass without changing any setting.
            if upper is None and lower is not None and search_guard is not None:
                for _ in range(self.refinement_rounds):
                    if search_guard <= lower or search_guard / lower <= 1.10:
                        break
                    midpoint = round(math.sqrt(lower * search_guard), 3)
                    verdict = self.assess(midpoint, self.repeats, 'recover_boundary')
                    if verdict == 'pass':
                        lower = midpoint
                    elif verdict == 'cp_path_overload':
                        upper, stop = midpoint, None
                        break
                    else:
                        search_guard, search_guard_reason, stop = midpoint, verdict, verdict
            if stop is None and lower is not None and upper is not None:
                for _ in range(self.refinement_rounds):
                    if upper / lower <= 1.10:
                        break
                    midpoint = round(math.sqrt(lower * upper), 3)
                    verdict = self.assess(midpoint, self.repeats, 'refine')
                    if verdict == 'pass':
                        lower = midpoint
                    elif verdict == 'cp_path_overload':
                        upper = midpoint
                    else:
                        stop = verdict
                        break
            if (stop is None and upper is not None and self.probe_overload and
                    upper < self.max_rate):
                probe_rate = min(self.max_rate, upper * 2)
                verdict = self.assess(probe_rate, phase='overload_probe')
                probe = {'target_rpc_qps': probe_rate, 'classification': verdict,
                         'records': self.cache.get((probe_rate, self.processes), [])}
                if verdict == 'pass':
                    stop = 'non_monotonic_overload_probe'
        except SearchLimit as error:
            stop = str(error)
        except InvalidTrial as error:
            stop, fatal_error = 'invalid_trial', str(error)
        confirmed = stop is None and lower is not None and upper is not None
        return {'status': 'invalid' if fatal_error else 'confirmed_service_boundary' if confirmed else 'unresolved',
                'stop_reason': stop, 'confirmed_passing_rpc_qps': lower,
                'confirmed_overload_rpc_qps': upper,
                'upper_search_guard_rpc_qps': search_guard,
                'upper_search_guard_reason': search_guard_reason,
                'upper_search_guard_is_cp_capacity_evidence': False,
                'fatal_error': fatal_error,
                'fixed_generator_processes_per_node': self.processes,
                'overload_probe': probe,
                'absolute_throughput_maximum_claimed': False,
                'history': self.history}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--batch', type=int, default=1)
    parser.add_argument('--client-processes-per-node', type=int, default=8)
    parser.add_argument('--prefill-files', type=int, default=800000)
    parser.add_argument('--channels', type=int, default=2)
    parser.add_argument('--cq-threads', type=int, default=2)
    parser.add_argument('--partitions', type=int, default=64)
    parser.add_argument('--max-pollers', type=int, default=32)
    parser.add_argument('--duration', type=float, default=20)
    parser.add_argument('--start-rpc-qps', type=float, default=1000)
    parser.add_argument('--max-rpc-qps', type=float, default=1000000)
    parser.add_argument('--confirm-repeats', type=int, default=3)
    parser.add_argument('--refinement-rounds', type=int, default=3)
    parser.add_argument('--max-trials', type=int, default=36)
    parser.add_argument('--observed-mutations-per-instance-s', type=float, default=7490 / 300 / 2,
                        help='observed total CP own+release events / 300s / 2 LSM instances, including CSA own')
    parser.add_argument('--max-rpc-p99-ms', type=float, default=10)
    parser.add_argument('--max-generator-p99-ms', type=float, default=1)
    parser.add_argument('--skip-overload-probe', action='store_true')
    args, forwarded = parser.parse_known_args()
    owned = {'--rates', '--modes', '--repeats', '--batches'}
    if any(arg.split('=', 1)[0] in owned for arg in forwarded):
        parser.error('this experiment fixes one table and one batch; only the adaptive RPC rate varies')
    if (args.batch < 1 or args.batch > 65536 or
            not 0 < args.start_rpc_qps <= args.max_rpc_qps or not math.isfinite(args.max_rpc_qps) or
            not 1 <= args.client_processes_per_node <= 8 or args.confirm_repeats < 3 or
            min(args.channels, args.cq_threads, args.partitions, args.max_pollers) < 1 or
            args.prefill_files < args.client_processes_per_node * 4 or
            args.refinement_rounds < 0 or args.max_trials < args.confirm_repeats or
            not math.isfinite(args.observed_mutations_per_instance_s) or args.observed_mutations_per_instance_s <= 0 or
            not math.isfinite(args.duration) or args.duration <= 0 or
            not math.isfinite(args.max_rpc_p99_ms) or args.max_rpc_p99_ms <= 0 or
            not math.isfinite(args.max_generator_p99_ms) or args.max_generator_p99_ms <= 0):
        parser.error('invalid rate, duration, thresholds, batch, process, or confirmation configuration')
    plan = {'type': 'adaptive_capacity_search', 'primary_mode': 'striped_id',
            'per_host_target': 'N/4, divided equally among that host\'s processes',
            'only_varied_parameter': 'total RPC/s',
            'fixed_processes_per_host': args.client_processes_per_node,
            'fixed_batch': args.batch,
            'fixed_channels_per_process': args.channels,
            'fixed_cq_threads_per_process': args.cq_threads,
            'fixed_partitions': args.partitions, 'fixed_max_server_pollers': args.max_pollers,
            'thresholds': {'min_each_client_start_fraction': .99, 'min_each_client_completion_fraction': .99,
                           'max_rpc_p99_ms': args.max_rpc_p99_ms,
                           'max_generator_p99_ms': args.max_generator_p99_ms,
                           'max_schedule_missed_jobs_per_process': 1, 'capacity_rejected_jobs': 0,
                           'passing_repeats': args.confirm_repeats, 'overloaded_repeats_minimum': 2},
            'scope': 'gRPC plus in-memory reference table; no HDFS delete or durability',
            'ceiling_interpretation': 'configured rate/trial guards and generator limits are unresolved, not CP maximum',
            'arguments': {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
            'distributed_runner_arguments': forwarded,
            'maximum_measurement_seconds': args.max_trials * args.duration}
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    save(output / 'plan.json', plan)
    (output / 'driver.pid').write_text(str(os.getpid()) + '\n')
    runner = Path(__file__).resolve().with_name('distributed_runner.py')
    all_trials = []
    begin = time.time()

    def trial(rate, processes, phase):
        index = len(all_trials)
        batch, mode = args.batch, 'striped_id'
        name = f'{index:04d}_{mode}_b{batch}_q{rate:g}_p{processes}_{phase}'
        directory = output / 'trials' / name
        command = [sys.executable, str(runner), '--execute', '--output=' + str(directory),
                   '--modes=' + mode, '--batches=' + str(batch), '--rates=' + str(rate),
                   '--repeats=1', '--duration=' + str(args.duration),
                   '--prefill-files=' + str(args.prefill_files),
                   '--channels=' + str(args.channels), '--cq-threads=' + str(args.cq_threads),
                   '--partitions=' + str(args.partitions), '--max-pollers=' + str(args.max_pollers),
                   '--client-processes-per-node=' + str(processes)] + forwarded
        save(output / 'active_trial.json', {'index': index, 'batch': batch, 'rate': rate,
                                         'processes_per_node': processes, 'mode': mode,
                                         'phase': phase, 'directory': str(directory),
                                         'command': command, 'start_unix_s': time.time()})
        print('TRIAL_START', name, flush=True)
        started = time.time()
        with (output / (name + '.driver.log')).open('w') as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            try:
                code = process.wait()
            except BaseException:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    # The child owns remote process identities and must finish
                    # its finally cleanup before the adaptive parent exits.
                    process.wait()
                raise
        if code:
            raise RuntimeError(f'distributed runner failed ({code}): {directory}')
        paths = list(directory.glob('[0-9]*_*/result.json'))
        if len(paths) != 1:
            raise RuntimeError('trial did not produce exactly one global result: ' + str(directory))
        result = json.loads(paths[0].read_text())
        status = json.loads(paths[0].with_name('status.json').read_text())
        observation = classify(result, status, args.max_rpc_p99_ms, args.max_generator_p99_ms)
        observation.update({'result_path': str(paths[0]), 'wall_time_s': time.time() - started,
                            'batch': batch, 'mode': mode, 'phase': phase,
                            'processes_per_node': processes, 'rpc_qps': rate})
        all_trials.append(observation)
        save(output / 'trials.json', all_trials)
        save(output / 'progress.json', {'completed_trials': len(all_trials),
                                       'maximum_trials': args.max_trials, 'fixed_batch': batch,
                                       'elapsed_s': time.time() - begin, 'last': observation})
        print('TRIAL_FINISH', name, observation['classification'],
              'completed_rpcps=', observation.get('actual_completed_rpcps_window'),
              'rpc_p99_ms=', observation.get('maximum_client_rpc_p99_ms'),
              'generator_p99_ms=', observation.get('maximum_client_generator_p99_ms'), flush=True)
        return observation

    try:
        search = CapacitySearch(trial, start_rate=args.start_rpc_qps, max_rate=args.max_rpc_qps,
                                processes_per_node=args.client_processes_per_node,
                                repeats=args.confirm_repeats, refinement_rounds=args.refinement_rounds,
                                max_trials=args.max_trials, probe_overload=not args.skip_overload_probe)
        summary = dict(search.run(), batch=args.batch, scope=plan['scope'], thresholds=plan['thresholds'])
        lower = summary['confirmed_passing_rpc_qps']
        passing = [row for row in search.history if row['rpc_qps'] == lower and row['classification'] == 'pass']
        capacity = min((row['successful_mutations_per_s_window'] for row in passing), default=None)
        equivalent = capacity / args.observed_mutations_per_instance_s if capacity else None
        summary['workload_normalization'] = {
            'confirmed_successful_mutations_per_s_minimum': capacity,
            'observed_own_release_mutations_per_lsm_instance_s': args.observed_mutations_per_instance_s,
            'observed_workload_equivalent_lsm_instances': equivalent,
            'ideal_batching_equivalent_lsm_instances': equivalent if args.batch > 1 else None,
            'interpretation': ('one mutation per RPC, normalized to the observed mean own+release rate including remote compaction; workload equivalent only, not a deployment guarantee or burst/durability/HDFS-delete capacity'
                               if args.batch == 1 else
                               'mutation throughput normalized to the observed mean workload, assuming full benchmark-size batches; not a deployment guarantee or an unbatched RPC capacity'),
            'includes_remote_compaction_own_events': True}
        save(output / 'capacity_summary.json', summary)
        print('SEARCH_FINISH', summary['status'], 'lower=', summary['confirmed_passing_rpc_qps'],
              'upper=', summary['confirmed_overload_rpc_qps'], 'stop=', summary['stop_reason'], flush=True)
        if summary['status'] == 'invalid':
            raise RuntimeError(summary['fatal_error'])
        save(output / 'DONE', {'trials': len(all_trials), 'elapsed_s': time.time() - begin,
                               'service_boundary_confirmed': summary['status'] == 'confirmed_service_boundary'})
    except BaseException as error:
        save(output / 'FAILED', {'error': str(error), 'error_type': type(error).__name__,
                                 'completed_trials': len(all_trials), 'elapsed_s': time.time() - begin})
        raise


if __name__ == '__main__':
    main()
