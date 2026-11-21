#!/usr/bin/env python3
"""Control ONLY a benchmark process launched into its own cell directory."""
import argparse
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import time


def identity(pid):
    """PID plus process start time prevents killing a reused PID."""
    stat = Path('/proc') / str(pid) / 'stat'
    try:
        if Path('/proc').exists():
            fields = stat.read_text().rsplit(')', 1)[1].split()
            return None if fields[0] == 'Z' else fields[19]
        value = subprocess.check_output(['ps', '-p', str(pid), '-o', 'lstart=', '-o', 'command='],
                                        text=True, stderr=subprocess.DEVNULL).strip()
        return value or None
    except (OSError, subprocess.CalledProcessError):
        return None


def snapshot():
    result = {'host': platform.node(), 'platform': platform.platform(),
              'cpu_count': os.cpu_count(), 'time_unix': time.time(),
              'loadavg': os.getloadavg()}
    if hasattr(os, 'sched_getaffinity'):
        result['affinity'] = sorted(os.sched_getaffinity(0))
    for name in ('cpuinfo', 'meminfo', 'loadavg', 'net/dev'):
        path = Path('/proc') / name
        if path.exists():
            result[name] = path.read_text()
    result['carrier_down_count'] = {}
    for path in Path('/sys/class/net').glob('*/carrier_down_count'):
        try:
            result['carrier_down_count'][path.parent.name] = int(path.read_text())
        except OSError:
            pass
    return result


def stop(directory):
    path = directory / 'server.pid.json'
    if not path.exists():
        return
    record = json.loads(path.read_text())
    pid, start = record['pid'], record['start']
    if start is None:
        raise RuntimeError('refusing to stop a PID without recorded process identity')
    if identity(pid) != start:
        return
    os.kill(pid, signal.SIGTERM)
    for _ in range(50):
        if identity(pid) != start:
            return
        time.sleep(0.1)
    if identity(pid) == start:
        os.kill(pid, signal.SIGKILL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['start', 'stop', 'snapshot'])
    parser.add_argument('--directory', type=Path)
    parser.add_argument('--binary', type=Path)
    # Arguments after '--' are passed verbatim to the benchmark binary.
    raw = list(__import__('sys').argv[1:])
    command = []
    if '--' in raw:
        i = raw.index('--')
        command, raw = raw[i + 1:], raw[:i]
    args = parser.parse_args(raw)
    action = args.action
    if action == 'snapshot':
        print(json.dumps(snapshot()))
        return
    if args.directory is None:
        parser.error('--directory required')
    directory = args.directory.resolve()
    if action == 'stop':
        stop(directory)
        print(json.dumps({'stopped': str(directory)}))
        return
    if args.binary is None:
        parser.error('--binary required')
    directory.mkdir(parents=True, exist_ok=False)
    binary = args.binary.resolve(strict=True)
    log_path = directory / 'server.log'
    launch = [str(binary)] + command
    # Linux cluster jobs survive the SSH session and laptop disconnect.
    if platform.system() == 'Linux':
        launch = ['setsid', 'nohup'] + launch
    with log_path.open('w') as log:
        process = subprocess.Popen(launch, stdin=subprocess.DEVNULL, stdout=log,
                                   stderr=subprocess.STDOUT, start_new_session=platform.system() != 'Linux')
    start = identity(process.pid)
    if start is None:
        # Popen still owns this child, so this cannot target an unrelated PID.
        process.terminate()
        process.wait(timeout=5)
        raise RuntimeError('cannot read new server process identity')
    (directory / 'server.pid.json').write_text(json.dumps({
        'pid': process.pid, 'start': start, 'binary': str(binary), 'command': launch}) + '\n')
    for _ in range(150):
        if process.poll() is not None:
            raise RuntimeError('server exited: ' + log_path.read_text())
        if 'ownership_bench listening=' in log_path.read_text():
            print(json.dumps({'pid': process.pid, 'directory': str(directory)}))
            return
        time.sleep(0.1)
    stop(directory)
    raise RuntimeError('server not ready in 15 seconds; see ' + str(log_path))


if __name__ == '__main__':
    main()
