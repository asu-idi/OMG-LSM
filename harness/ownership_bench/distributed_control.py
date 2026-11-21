#!/usr/bin/env python3
"""Detached, identity-checked benchmark client jobs and a start barrier."""
import argparse
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import time

from control import identity, snapshot


def write_json(path, value):
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value) + '\n')
    temporary.replace(path)


def terminate(record):
    if not record or record.get('start') is None:
        return
    pid, start = record['pid'], record['start']
    if identity(pid) != start:
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    for _ in range(50):
        if identity(pid) != start:
            return
        time.sleep(.1)
    if identity(pid) == start:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['start', 'run', 'status', 'stop', 'arm',
                                         'read', 'collect', 'snapshot', 'clock'])
    parser.add_argument('--directory', type=Path)
    parser.add_argument('--start-unix-us', type=int)
    parser.add_argument('--file', choices=['result.json', 'client.log'])
    raw = sys.argv[1:]
    command = []
    if '--' in raw:
        split = raw.index('--')
        command, raw = raw[split + 1:], raw[:split]
    args = parser.parse_args(raw)
    if args.action == 'clock':
        # Persistent SSH excludes authentication/startup time from RTT estimates.
        print('ready', flush=True)
        for _ in sys.stdin:
            print(time.time_ns() // 1000, flush=True)
        return
    if args.action == 'snapshot':
        print(json.dumps(snapshot()))
        return
    if args.directory is None:
        parser.error('--directory required')
    directory = args.directory.resolve()
    if args.action == 'start':
        if not command:
            parser.error('command after -- required')
        directory.mkdir(parents=True, exist_ok=False)
        write_json(directory / 'command.json', command)
        launch = [sys.executable, str(Path(__file__).resolve()), 'run',
                  '--directory', str(directory)]
        if platform.system() == 'Linux':
            launch = ['setsid', 'nohup'] + launch
        with (directory / 'supervisor.log').open('w') as log:
            proc = subprocess.Popen(launch, stdin=subprocess.DEVNULL, stdout=log,
                                    stderr=subprocess.STDOUT,
                                    start_new_session=platform.system() != 'Linux')
        start = identity(proc.pid)
        if start is None:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)
            raise RuntimeError('cannot identify newly launched supervisor')
        write_json(directory / 'supervisor.pid.json', {'pid': proc.pid, 'start': start})
        for _ in range(100):
            if (directory / 'child.pid.json').exists() or (directory / 'DONE').exists():
                print(json.dumps({'pid': proc.pid, 'directory': str(directory)}))
                return
            if proc.poll() is not None:
                raise RuntimeError('client supervisor exited during startup')
            time.sleep(.05)
        raise RuntimeError('client supervisor failed to start in 5s')
    elif args.action == 'run':
        command = json.loads((directory / 'command.json').read_text())
        try:
            with (directory / 'client.log').open('w') as log:
                proc = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                        stdout=log, stderr=subprocess.STDOUT)
                write_json(directory / 'child.pid.json',
                           {'pid': proc.pid, 'start': identity(proc.pid)})
                rc = proc.wait()
            write_json(directory / 'DONE', {'exit_code': rc, 'end_unix_us': time.time_ns() // 1000})
        except BaseException as error:
            write_json(directory / 'DONE', {'exit_code': 2, 'error': str(error)})
            raise
    elif args.action == 'stop':
        for name in ['child.pid.json', 'supervisor.pid.json']:
            path = directory / name
            if path.exists():
                terminate(json.loads(path.read_text()))
        print(json.dumps({'stopped': str(directory)}))
    elif args.action == 'status':
        result = {}
        for name, key in [('child.pid.json', 'running'), ('supervisor.pid.json', 'supervisor_running')]:
            path = directory / name
            if path.exists():
                record = json.loads(path.read_text())
                result[key] = record['start'] is not None and identity(record['pid']) == record['start']
        # Read DONE last: child exit can precede its supervisor's atomic publication.
        for name, key in [('ready.json', 'ready'), ('DONE', 'done')]:
            path = directory / name
            if path.exists():
                result[key] = json.loads(path.read_text())
        result['result_exists'] = (directory / 'result.json').is_file()
        print(json.dumps(result))
    elif args.action == 'arm':
        if args.start_unix_us is None or args.start_unix_us <= time.time_ns() // 1000:
            raise RuntimeError('start must be in the future')
        path = directory / 'start.txt'
        if path.exists():
            raise RuntimeError('start barrier already armed')
        temporary = directory / 'start.txt.tmp'
        temporary.write_text(str(args.start_unix_us) + '\n')
        temporary.replace(path)
        print(json.dumps({'armed_unix_us': time.time_ns() // 1000,
                          'start_unix_us': args.start_unix_us}))
    elif args.action == 'read':
        if not args.file:
            parser.error('--file required')
        print((directory / args.file).read_text(), end='')
    elif args.action == 'collect':
        result = directory / 'result.json'
        print(json.dumps({'log': (directory / 'client.log').read_text(),
                          'result': json.loads(result.read_text()) if result.exists() else None}))


if __name__ == '__main__':
    main()
