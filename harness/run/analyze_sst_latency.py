#!/usr/bin/env python3
"""Analyze per-SST traces and draw flush, compaction, and combined CDFs.

The cohort consists of physical SSTs opened during the driver's scheduled RUN
window. Completions after that window are retained. Every file has equal weight;
we neither divide job duration by output count nor average two CDF curves.
"""
import argparse
import collections
import csv
import json
import math
from pathlib import Path
import re
import statistics

from sst_publication import FINAL, LEGACY, PublicationIndex, protocol_for, publication_rows, rpc_attempt_issues


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def distribution(values):
    values = sorted(values)
    if not values:
        return {'n': 0}
    out = {'n': len(values), 'mean': statistics.fmean(values),
           'min': values[0], 'max': values[-1]}
    for label, fraction in [('p50', .5), ('p90', .9), ('p95', .95), ('p99', .99), ('p999', .999)]:
        out[label] = values[max(0, math.ceil(fraction * len(values)) - 1)]
    return out


def run_window(cell):
    rows = []
    for path in cell.rglob('*anchor*.csv'):
        with path.open() as source:
            rows.extend(row for row in csv.DictReader(source) if row.get('phase') == 'run')
    starts = [int(r['wall_us']) for r in rows if r['event'] == 'start']
    deadlines = [int(r['wall_us']) for r in rows if r['event'] == 'planned_deadline']
    ends = [int(r['wall_us']) for r in rows if r['event'] == 'end']
    if len(starts) != 1 or len(deadlines) != 1 or len(ends) != 1:
        raise ValueError(f'{cell}: expected one RUN start, planned deadline, and end anchor')
    if not starts[0] < deadlines[0] <= ends[0]:
        raise ValueError(f'{cell}: invalid RUN anchor ordering')
    return starts[0], deadlines[0], ends[0]


HOST_DIRECTORY = r'(?:^|/)host(\d+)(?:/|\.)'


def driver_host(cell):
    """The driver's node octet: the host<N> directory holding the RUN anchor, whose clock defines the window."""
    hosts = set()
    for path in cell.rglob('*anchor*.csv'):
        with path.open() as source:
            if any(row.get('phase') == 'run' for row in csv.DictReader(source)):
                match = re.search(HOST_DIRECTORY, str(path.relative_to(cell)))
                hosts.add(match.group(1) if match else None)
    if len(hosts) != 1 or None in hosts:
        raise ValueError(f'{cell}: the RUN anchor must lie in exactly one host<N> directory')
    return hosts.pop()


def analyze_cell(cell, write_outputs=True):
    start, deadline, drained_end = run_window(cell)
    clock_path = cell / 'clock_offsets.json'
    clocks = {}
    reference = None
    if clock_path.exists():
        for row in json.loads(clock_path.read_text()):
            host = str(row['host'])
            if host not in clocks or row['uncertainty_us'] < clocks[host]['uncertainty_us']:
                clocks[host] = row
        reference = driver_host(cell)
        if reference not in clocks:
            raise ValueError('missing driver clock offset')
    def align(wall_us, trace_name):
        host_match = re.search(HOST_DIRECTORY, trace_name)
        if not clocks:
            return wall_us
        if not host_match or host_match.group(1) not in clocks:
            raise ValueError(f'missing trace host/clock offset: {trace_name}')
        return wall_us - clocks[host_match.group(1)]['offset_us'] + clocks[reference]['offset_us']
    events = collections.defaultdict(lambda: collections.defaultdict(list))
    scopes = {}
    rpc, all_rpc = [], []
    trace_paths = [path for path in cell.rglob('*.jsonl')
                   if not path.name.endswith('.resources.jsonl')]
    if not trace_paths:
        raise ValueError(f'{cell}: no SST JSONL trace files')
    for path in trace_paths:
        with path.open() as source:
            for lineno, line in enumerate(source, 1):
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(f'{path}:{lineno}: incomplete trace record') from error
                if row.get('schema') != 1:
                    raise ValueError(f'{path}:{lineno}: unknown trace schema')
                event = row['event']
                identity = (str(path.relative_to(cell)), row['pid'], row.get('scope_id', 0))
                if event == 'scope_end':
                    scopes[identity] = row
                elif event == 'ownership_rpc':
                    all_rpc.append(row)
                    if start <= align(row['wall_us'], identity[0]) < deadline:
                        rpc.append(row)
                elif event in ('file_open', 'file_close', 'build_result'):
                    events[identity + (row['path'],)][event].append(row)

    publications = [row for path in sorted(trace_paths)
                    for row in publication_rows(path, trace_name=str(path.relative_to(cell)))]
    plan_path = cell / "plan.json"
    requested_protocol = (json.loads(plan_path.read_text()).get("ownership_protocol", "auto")
                          if plan_path.exists() else "auto")
    ownership_protocol = protocol_for(publications, requested_protocol)
    publication_index = PublicationIndex(publications)
    samples = []
    exclusions = collections.Counter()
    issues = []
    for identity, records in events.items():
        opens = records['file_open']
        closes = records['file_close']
        builds = records['build_result']
        if len(opens) > 1 or len(closes) > 1 or len(builds) > 1:
            issues.append({'identity': identity, 'reason': 'duplicate file event'})
            continue
        opened = (closes[0]['start_wall_us'] if closes else opens[0]['wall_us'] if opens else None)
        if opened is not None:
            opened = align(opened, identity[0])
        if opened is None or not start <= opened < deadline:
            exclusions['outside_run_open_cohort'] += 1
            continue
        if not opens or not closes or not builds:
            issues.append({'identity': identity, 'reason': 'unfinished or missing file events',
                           'counts': {k: len(v) for k, v in records.items()}})
            continue
        close, build = closes[0], builds[0]
        scope = scopes.get(identity[:3])
        if not scope or not scope['success_known']:
            issues.append({'identity': identity, 'reason': 'producer scope incomplete or outcome unknown'})
            continue
        if (not build['success'] or not all(close[k] for k in ('open_ok', 'io_ok', 'close_ok'))
                or (scope and scope['success_known'] and not scope['success'])):
            issues.append({'identity': identity, 'reason': 'file or producer failed'})
            continue
        if build['empty']:
            exclusions['empty_output'] += 1
            continue
        if close['close_kind'] != 'explicit':
            issues.append({'identity': identity, 'reason': 'no successful explicit close'})
            continue
        if ownership_protocol == LEGACY and (not close['own_attempted'] or not close['own_ok']):
            issues.append({'identity': identity, 'reason': 'initial ownership registration absent or failed'})
            continue
        proof = publication_index.check(close['path']) if ownership_protocol == FINAL else None
        if proof and proof['state'] != 'published':
            issues.append({'identity': identity, 'reason': proof['reason'], 'publication': proof})
            continue
        if ownership_protocol == FINAL and (close['own_attempted'] or close['own_rpc_ns'] != 0):
            issues.append({'identity': identity, 'reason': 'unexpected own-at-open in final-path protocol'})
            continue
        elapsed = close['open_to_close_ns']
        own = close['own_rpc_ns']
        if (close['bytes'] != build['bytes'] or
                close['close_end_ns'] - close['open_start_ns'] != elapsed or
                not opens[0]['origin'] == close['origin'] == build['origin'] == scope['origin']):
            issues.append({'identity': identity, 'reason': 'inconsistent bytes, origin, or clock accounting'})
            continue
        if elapsed <= 0 or own < 0 or own > elapsed:
            issues.append({'identity': identity, 'reason': 'invalid timing bounds'})
            continue
        if close['origin'] not in ('flush', 'compaction'):
            issues.append({'identity': identity, 'reason': f'unknown origin {close["origin"]}'})
            continue
        samples.append({
            'trace_file': identity[0], 'pid': close['pid'], 'path': close['path'],
            'scope_id': close['scope_id'], 'origin': close['origin'],
            'start_wall_us': opened, 'bytes': close['bytes'],
            'sst_ms': elapsed / 1e6,
            'ownership_protocol': ownership_protocol,
            'final_path': proof['final_path'] if proof else close['path'],
            'publication': proof,
            'initial_own_ms': own / 1e6 if ownership_protocol == LEGACY else None,
            'initial_own_fraction_pct': 100 * own / elapsed if ownership_protocol == LEGACY else None,
            'one_ms_fraction_pct': 1e8 / elapsed,
            'completed_after_planned_deadline': opened + elapsed / 1000 >= deadline,
            'first_output_preopen_ms': (close['first_output_preopen_ns'] / 1e6
                                         if close['first_output_preopen_ns'] is not None else None),
        })
    groups = {}
    for name in ('flush', 'compaction', 'combined'):
        selected = [s for s in samples if name == 'combined' or s['origin'] == name]
        groups[name] = {
            'sst_ms': distribution([s['sst_ms'] for s in selected]),
            'initial_own_ms': distribution([s['initial_own_ms'] for s in selected if s['initial_own_ms'] is not None]),
            'initial_own_fraction_pct': distribution([s['initial_own_fraction_pct'] for s in selected if s['initial_own_fraction_pct'] is not None]),
            'hypothetical_one_ms_fraction_pct': distribution([s['one_ms_fraction_pct'] for s in selected]),
            'bytes': distribution([s['bytes'] for s in selected]),
        }
    if not samples:
        issues.append({'reason': 'no valid SST samples in the main window'})
    for name in ('flush', 'compaction'):
        if groups[name]['sst_ms']['n'] == 0:
            issues.append({'reason': f'no {name} SST samples in the main window'})
    rpc_issues, rpc_pending = rpc_attempt_issues(all_rpc if ownership_protocol == FINAL else rpc,
                                                ownership_protocol)
    issues.extend(rpc_issues + rpc_pending)
    result = {
        'workload': cell.name, 'valid': not issues,
        'window': {'start_wall_us': start, 'planned_deadline_wall_us': deadline,
                   'driver_drained_end_wall_us': drained_end},
        'ownership_protocol': ownership_protocol,
        'measurement': ('HDFS open start through explicit Close completion, including merge/encoding/IO; final-path own and MANIFEST publication occur after this interval'
                        if ownership_protocol == FINAL else
                        'HDFS open start through explicit Close completion, including merge/encoding/IO and initial own wait while the file is open'),
        'scope_limit': 'Input/iterator work before file open is outside this per-file interval; first-output preopen and producer scope durations remain in raw traces',
        'cohort': 'Files opened during scheduled RUN; completions after deadline retained; each nonempty successful physical file has equal weight',
        'initial_own_scope': ('not applicable: final-path batch own occurs after file close; no per-file RPC latency is assigned from a batch'
                              if ownership_protocol == FINAL else
                              'NotifyCreate in NewWritableFile only; excludes later rename/release ownership calls'),
        'implementation_scope': 'Integrated engine StorageService/procp_server; protocol recorded separately; distinct from the standalone ApplyBatch+striped_id capacity prototype',
        'rpc_record_scope': 'Each ownership_rpc row is one attempt, including retries; files is the batch size, not extra RPCs. wall_us is record-emission time. Attempts are not deduplicated into logical operations.',
        'publication_scope': 'For final_path_batch, require exactly prepared then published on the final path; join CSA birth paths through CN file_rename. Missing/aborted/uncertain publication invalidates the cohort.',
        'trace_files': len(trace_paths), 'issues': issues, 'excluded': dict(exclusions),
        'clock_alignment': {'reference_host': reference, 'best_midpoint_estimates': clocks},
        'ownership_rpc_emitted_during_run': {
            op: {'latency_ms': distribution([r['duration_ns'] / 1e6 for r in rpc if r['op'] == op]),
                 'attempts': sum(r['op'] == op for r in rpc),
                 'batch_files': distribution([r.get('files', 1) for r in rpc if r['op'] == op]),
                 'attempted_file_entries': sum(r.get('files', 1) for r in rpc if r['op'] == op),
                 'failed': sum(not r['success'] for r in rpc if r['op'] == op)}
            for op in sorted(set(r['op'] for r in rpc))},
        'completed_after_deadline': sum(s['completed_after_planned_deadline'] for s in samples),
        'groups': groups,
    }
    if write_outputs:
        write_json(cell / 'sst_samples.json', samples)
        write_json(cell / 'sst_analysis.json', result)
    return result, samples


def cdf_points(samples, category='combined'):
    """Physical files have equal weight, including ties and post-window closes."""
    values = sorted(s['sst_ms'] for s in samples
                    if category == 'combined' or s['origin'] == category)
    if not values or any(not math.isfinite(v) or v <= 0 for v in values):
        raise ValueError(f'no positive finite {category} SST samples')
    return ([max(values[0] * .95, .00001)] + values,
            [0.] + [100 * (i + 1) / len(values) for i in range(len(values))])


def plot_all(root, results):
    import os
    os.environ.setdefault('MPLCONFIGDIR', str(root / '_mplcache'))
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 11,
                         'axes.spines.top': False, 'axes.spines.right': False,
                         'pdf.fonttype': 42})
    names = {'nutanix': 'Nutanix', 'mixgraph': 'MixGraph', 'fillrandom': 'FillRandom'}
    colors = {'nutanix': '#216ca5', 'mixgraph': '#d06b32', 'fillrandom': '#26845b'}
    for category in ('flush', 'compaction', 'combined'):
        fig, ax = plt.subplots(figsize=(9.2, 5.8))
        fig.subplots_adjust(left=.11, right=.97, bottom=.32, top=.86)
        max_latency = 1.
        for name, (analysis, samples) in results.items():
            if not analysis['valid']:
                raise ValueError(f'{name}: invalid SST cohort')
            x, y = cdf_points(samples, category)
            values = x[1:]
            max_latency = max(max_latency, values[-1])
            label = f'{names.get(name, name)} (n={len(values):,}, mean={statistics.fmean(values):.2f} ms)'
            ax.step(x, y, where='post', lw=2, color=colors.get(name), label=label)
        ax.axvline(1, lw=1.1, ls='--', color='#748093', label='1 ms reference')
        ax.set_xscale('log')
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:g}'))
        ax.set(xlabel='SST creation wall time: HDFS open to Close (ms, log scale)',
               ylabel='Cumulative fraction of SST files (%)', ylim=(0, 101),
               xlim=(.1, max_latency * 1.2))
        ax.grid(alpha=.2)
        ax.legend(loc='lower right', frameon=False, fontsize=10)
        title = {'flush': 'Flush SST creation latency', 'compaction': 'Compaction SST creation latency',
                 'combined': 'All SST creation latency (flush + compaction)'}[category]
        fig.suptitle(title, fontsize=16)
        fig.text(.11, .055, 'Ownership ON | Migration OFF | Files opened during RUN; later completions retained.\n'
                 'Open-to-Close includes merge/encoding/I/O within that interval; one sample per physical SST.\n'
                 'Pre-open input preparation is outside the measured interval. 1 ms is a reference, not an observed constant.',
                 fontsize=9, color='#526175', linespacing=1.6)
        for ext in ('png', 'pdf'):
            fig.savefig(root / f'sst_creation_cdf_{category}.{ext}', dpi=190, facecolor='white')
        plt.close(fig)


def workload_names(root, requested=None):
    plan_path = root / 'plan.json'
    plan = json.loads(plan_path.read_text()) if plan_path.is_file() else {}
    completed_path = root / 'CELLS_DONE.json'
    completed = json.loads(completed_path.read_text()) if completed_path.is_file() else {}
    planned_names = (['nutanix'] if plan.get('reused_nutanix') else []) + plan.get('executed_workloads', [])
    names = requested or completed.get('workloads') or planned_names or [
        p.name for p in sorted(root.iterdir())
        if p.is_dir() and any(p.rglob('*anchor*.csv'))]
    if not names or len(set(names)) != len(names):
        raise ValueError('expected one or more distinct workload cells')
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument('--cell', type=Path)
    choice.add_argument('--root', type=Path)
    parser.add_argument('--workloads', nargs='+', help='cell names; by default discover completed trace cells')
    args = parser.parse_args()
    if args.cell:
        analysis, samples = analyze_cell(args.cell)
        print(json.dumps({'workload': args.cell.name, 'valid': analysis['valid'],
                          'sst_files': len(samples), 'issues': analysis['issues']}))
        return 0 if analysis['valid'] else 2
    names = workload_names(args.root, args.workloads)
    results = {name: analyze_cell(args.root / name) for name in names}
    write_json(args.root / 'sst_summary.json', {name: a for name, (a, _) in results.items()})
    if any(not a['valid'] for a, _ in results.values()):
        raise ValueError('SST trace validation failed; see per-cell sst_analysis.json')
    plot_all(args.root, results)
    print(json.dumps({name: a['groups'] for name, (a, _) in results.items()}, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
