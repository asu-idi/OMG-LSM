#!/usr/bin/env python3
"""Detached node-53 controller: git deploy, detached builds, checks, async sweep."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback

from distributed_runner import Endpoint, parallel, save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--status', action='store_true')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--repo', required=True, help='harness checkout on every host (same path)')
    parser.add_argument('--base-repo', required=True, help='checkout the deploy step fetches from')
    parser.add_argument('--branch', default='main')
    parser.add_argument('--hosts', required=True,
                        help='five comma-separated hosts: driver(local), gen, SERVER, gen, gen (the third one serves)')
    parser.add_argument('--ssh-config', default=str(Path.home() / '.ssh/config'))
    parser.add_argument('--known-hosts', required=True)
    parser.add_argument('--ssh-control-dir', type=Path, required=True, help='short private path for reused SSH connections')
    parser.add_argument('--event-profile', type=Path, required=True, help='own/release mix from extract_profile.py')
    args = parser.parse_args()
    out = args.output.resolve()
    if args.status:
        for name in ('progress.json', 'FAILED', 'DONE'):
            path = out / name
            if path.exists():
                print(name, path.read_text())
        path = out / 'data/progress.json'
        if path.exists():
            progress = json.loads(path.read_text())
            last = progress.pop('last', {})
            progress['last'] = {k: last.get(k) for k in (
                'index', 'smoke', 'target_rpc_qps', 'successful_mutations_per_s_window',
                'pooled_lifecycle_p99_ms', 'pooled_lifecycle_p99_9_ms',
                'slo_met', 'million_goal_met', 'reasons')}
            print('data/progress.json', json.dumps(progress, indent=2))
        path = out / 'data/active_trial.json'
        if path.exists():
            active = json.loads(path.read_text())
            print('active_trial', json.dumps({k: active[k] for k in ('index', 'smoke', 'rate')}))
        return
    if not args.execute:
        print(json.dumps(vars(args), default=str, indent=2))
        return
    source = Path(__file__).resolve().parent
    repo = source.parent
    if repo != Path(args.repo).resolve():
        raise RuntimeError('controller must run from the deployed experiment worktree')
    out.mkdir(parents=True, exist_ok=False)
    revision = subprocess.check_output(['git', '-C', str(repo), 'rev-parse', 'HEAD'], text=True).strip()
    (out / 'revision.txt').write_text(revision + '\n')
    (out / 'driver.pid').write_text(str(os.getpid()) + '\n')
    start = time.time()
    ssh = ['ssh', '-F', args.ssh_config, '-o', 'BatchMode=yes',
           '-o', 'ConnectTimeout=15', '-o', 'StrictHostKeyChecking=yes',
           '-o', 'UserKnownHostsFile=' + args.known_hosts]
    hosts = [h.strip() for h in args.hosts.split(',') if h.strip()]
    if len(hosts) != 5:
        parser.error('--hosts needs exactly five hosts')
    endpoints = [Endpoint(h, args.repo, ssh, local=(i == 0)) for i, h in enumerate(hosts)]
    server = endpoints[2]
    build_dirs = {e.host: out / 'build_jobs' / e.host for e in endpoints}
    active_builds = []
    selftest_server = out / 'selftest_server'
    selftest_started = False
    try:
        save(out / 'progress.json', {'state': 'git_deploy', 'revision': revision})

        def prepare(e):
            if not e.local:
                e.run(['git', '-C', args.base_repo, 'fetch', 'origin', args.branch], timeout=120)
                exists = e.run(['python3', '-c',
                               'import os,sys; print(int(os.path.exists(sys.argv[1])))',
                               args.repo]).strip() == '1'
                if not exists:
                    e.run(['git', '-C', args.base_repo, 'worktree', 'add', '--detach',
                           args.repo, revision], timeout=120)
            actual = e.run(['git', '-C', args.repo, 'rev-parse', 'HEAD']).strip()
            if actual != revision:
                raise RuntimeError('isolated worktree has different revision on ' + e.host)
            if e.run(['git', '-C', args.repo, 'status', '--porcelain', '--untracked-files=no']).strip():
                raise RuntimeError('tracked source edits on ' + e.host)
            old_manifest = json.loads(e.run(['cat', args.base_repo + '/ownership_bench/build/build_manifest.json']))
            tmp = args.repo + '/ownership_bench/build/tmp'
            e.run(['mkdir', '-p', tmp])
            return old_manifest['caas_build'], tmp

        preparation = parallel(prepare, endpoints)
        save(out / 'host_before.json', {e.host: e.control('snapshot') for e in endpoints})
        save(out / 'progress.json', {'state': 'building', 'revision': revision,
                                     'elapsed_s': time.time() - start})
        for e, (cache, tmp) in zip(endpoints, preparation):
            active_builds.append(e)
            e.control('start', build_dirs[e.host], '--', 'env', 'TMPDIR=' + tmp,
                      'python3', '-u', e.source + '/build.py', '--caas-build=' + cache)
        deadline = time.monotonic() + 1200
        while True:
            statuses = parallel(lambda e: e.control('status', build_dirs[e.host]), endpoints)
            save(out / 'build_status.json', dict(zip(hosts, statuses)))
            if any(s.get('done', {}).get('exit_code', 0) for s in statuses):
                raise RuntimeError('cluster build/test failed; see build_jobs on the matching host')
            if all('done' in s for s in statuses):
                break
            if time.monotonic() > deadline:
                raise RuntimeError('cluster build deadline exceeded')
            time.sleep(3)
        save(out / 'builds.json', dict(zip(hosts, parallel(lambda e: e.provenance(), endpoints))))
        save(out / 'progress.json', {'state': 'async_selftest', 'elapsed_s': time.time() - start})
        server.control('start', selftest_server, '--binary', server.source + '/build/ownership_server',
                       '--', '--listen=' + hosts[2] + ':58071', '--mode=striped_id',
                       '--partitions=64', '--api=async', '--cq-count=16',
                       '--cq-threads=32', '--request-slots=4096', server=True)
        selftest_started = True
        result = endpoints[0].run([endpoints[0].source + '/build/ownership_client',
                                  '--target=' + hosts[2] + ':58071', '--self-test'], timeout=60)
        (out / 'selftest.log').write_text(result)
        server.control('stop', selftest_server, server=True)
        selftest_started = False
        save(out / 'progress.json', {'state': 'experiment', 'elapsed_s': time.time() - start,
                                     'results': str(out / 'data')})
        command = [sys.executable, '-u', str(source / 'async_capacity.py'), '--execute',
                   '--output=' + str(out / 'data'), '--repo=' + args.repo,
                   '--ssh-config=' + args.ssh_config, '--known-hosts=' + args.known_hosts,
                   '--ssh-control-dir=' + str(args.ssh_control_dir),
                   '--client-hosts=' + ','.join(hosts[i] for i in (0, 1, 3, 4)),
                   '--server-ssh=' + hosts[2], '--target=' + hosts[2] + ':58071',
                   '--event-profile=' + str(args.event_profile)]
        with (out / 'experiment.log').open('w') as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
        save(out / 'progress.json', {'state': 'done', 'elapsed_s': time.time() - start,
                                     'results': str(out / 'data')})
        save(out / 'DONE', {'elapsed_s': time.time() - start, 'revision': revision})
    except BaseException:
        error = traceback.format_exc()
        (out / 'FAILED').write_text(error)
        save(out / 'progress.json', {'state': 'failed', 'error': error,
                                     'elapsed_s': time.time() - start})
        raise
    finally:
        if selftest_started:
            server.control('stop', selftest_server, server=True)
        # The supervisor only stops its own identity-checked child. Successful
        # completed builders are no-ops; unrelated cluster processes are untouched.
        for e in active_builds:
            try:
                e.control('stop', build_dirs[e.host])
            except Exception as error:
                print('builder cleanup:', e.host, str(error), file=sys.stderr)


if __name__ == '__main__':
    main()
