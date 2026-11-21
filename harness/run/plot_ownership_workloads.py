#!/usr/bin/env python3
"""Compare a new FillRandom cell with existing Nutanix and MixGraph traces.

Baseline files are read only. Exact source revisions and ownership measurement
semantics are recorded in JSON; figures show workload names. Every RPC trace row
is an attempt, including retries; a batch of N files is still one RPC attempt.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re

from analyze_sst_latency import analyze_cell, distribution, plot_all, write_json


OWN_OPS = {'NotifyCreate', 'NotifyCreate(rename)', 'NotifyCreateBatch',
           'NotifyLink', 'NotifyLinkBatch', 'PrepareReferences'}
RELEASE_OPS = {'RequestDelete', 'RequestDelete(rename)'}
WORKLOADS = ('nutanix', 'mixgraph', 'fillrandom')
LABELS = {'nutanix': 'Nutanix', 'mixgraph': 'MixGraph', 'fillrandom': 'FillRandom'}


def operation_group(op):
    if op in OWN_OPS:
        return 'own'
    if op in RELEASE_OPS:
        return 'release'
    return 'other'


def cn_for_path(path):
    """The runner has exactly s0 on CN53 and s1 on CN54, including CSA paths."""
    shards = re.findall(r'(?:^|/)s([01])(?=/)', path)
    return {'0': '53', '1': '54'}.get(shards[0], 'unattributed') if len(shards) == 1 else 'unattributed'


def binned_rate(timestamps_us, start, deadline):
    """Nonoverlapping bins anchored at RUN start; idle bins are retained."""
    seconds = (deadline - start) / 1e6
    if seconds <= 0:
        raise ValueError('nonpositive measurement window')
    counts = [0] * math.ceil(seconds)
    for timestamp in timestamps_us:
        if not start <= timestamp < deadline:
            raise ValueError('rate event outside scheduled RUN window')
        counts[min(len(counts) - 1, int((timestamp - start) // 1e6))] += 1
    widths = [min(1., seconds - i) for i in range(len(counts))]
    rates = [count / width for count, width in zip(counts, widths)]
    return {'bin_width_s': 1., 'counts': counts, 'durations_s': widths,
            'rate_per_second': distribution(rates), 'peak_per_second': max(rates),
            'p99_per_second': distribution(rates)['p99']}


def summarize_rpc(rows, start, deadline):
    duration = (deadline - start) / 1e6
    return {'calls': len(rows), 'duration_s': duration,
            'calls_per_second': len(rows) / duration,
            'failed_attempts': sum(not r['success'] for r in rows),
            'attempted_file_entries': sum(r.get('files', 1) for r in rows),
            'attempted_file_entries_per_second': sum(r.get('files', 1) for r in rows) / duration,
            'batch_files': distribution([r.get('files', 1) for r in rows]),
            'latency_ms': distribution([r['duration_ns'] / 1e6 for r in rows]),
            'sum_wait_s': sum(r['duration_ns'] for r in rows) / 1e9,
            'one_second_bins': binned_rate([r['aligned_wall_us'] for r in rows], start, deadline)}


def summarize_births(samples, start, deadline):
    return {'files': len(samples), 'births_per_second': len(samples) / ((deadline - start) / 1e6),
            'sst_ms': distribution([s['sst_ms'] for s in samples]),
            'bytes': distribution([s['bytes'] for s in samples]),
            'one_second_bins': binned_rate([s['start_wall_us'] for s in samples], start, deadline)}


def summarize_cell(cell, analysis, samples):
    if not analysis['valid']:
        raise ValueError(f'{cell}: invalid or incomplete selected SST cohort: {analysis["issues"]}')
    window = analysis['window']
    start, deadline = window['start_wall_us'], window['planned_deadline_wall_us']
    clocks = analysis['clock_alignment']['best_midpoint_estimates']
    if '71' not in clocks:
        raise ValueError(f'{cell}: clock alignment is required for cluster rate comparison')
    validation_path = cell / 'validation.json'
    if validation_path.is_file() and not json.loads(validation_path.read_text()).get('valid'):
        raise ValueError(f'{cell}: workload validation failed')
    selected, trace_receipts = [], []
    for path in sorted(cell.glob('host*/sst_*.jsonl')):
        host = path.parent.name.removeprefix('host')
        if host not in clocks:
            raise ValueError(f'{path}: missing host clock alignment')
        shift = clocks['71']['offset_us'] - clocks[host]['offset_us']
        raw = path.read_bytes()
        trace_receipts.append({'path': str(path.resolve()), 'sha256': hashlib.sha256(raw).hexdigest(),
                               'bytes': len(raw)})
        for line in raw.splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            if row['event'] != 'ownership_rpc':
                continue
            timestamp = row['wall_us'] + shift
            if start <= timestamp < deadline:
                if row.get('files', 1) <= 0 or row['duration_ns'] < 0:
                    raise ValueError(f'{path}: malformed ownership RPC accounting')
                selected.append(dict(row, aligned_wall_us=timestamp, caller_host=host,
                                     owner_cn=cn_for_path(row.get('path', '')),
                                     operation=operation_group(row['op'])))
    if not trace_receipts:
        raise ValueError(f'{cell}: no cluster SST trace files')
    present_hosts = {Path(r['path']).parent.name.removeprefix('host') for r in trace_receipts}
    if present_hosts != {'53', '54', '87', '88'}:
        raise ValueError(f'{cell}: expected exactly four CN/CSA trace hosts, got {sorted(present_hosts)}')

    def groups(rows):
        return {name: summarize_rpc([r for r in rows if r['operation'] == name], start, deadline)
                for name in ('own', 'release', 'other')}

    result = {'source_cell': str(cell.resolve()), 'window': window,
              'ownership_protocol': analysis['ownership_protocol'],
              'groups': groups(selected), 'all_rpc': summarize_rpc(selected, start, deadline),
              'operations': {op: summarize_rpc([r for r in selected if r['op'] == op], start, deadline)
                             for op in sorted({r['op'] for r in selected})},
              'by_caller_host': {host: groups([r for r in selected if r['caller_host'] == host])
                                 for host in sorted(clocks) if host != '71'},
              'by_owner_cn': {host: groups([r for r in selected if r['owner_cn'] == host])
                              for host in ('53', '54', 'unattributed')},
              'sst': {kind: summarize_births([s for s in samples
                                             if kind == 'combined' or s['origin'] == kind], start, deadline)
                      for kind in ('flush', 'compaction', 'combined')},
              'sst_by_owner_cn': {host: summarize_births([s for s in samples
                                                        if cn_for_path(s['path']) == host], start, deadline)
                                  for host in ('53', '54', 'unattributed')},
              'trace_receipts': trace_receipts,
              'measurement': analysis['measurement'], 'cohort': analysis['cohort']}
    for filename in ('plan.json', 'profile.json', 'validation.json'):
        if (cell / filename).is_file():
            result[filename.removesuffix('.json')] = json.loads((cell / filename).read_text())
    for filename in ('source_revisions.json', 'pipeline_plan.json'):
        path = cell.parent / filename
        if path.is_file():
            result[filename.removesuffix('.json')] = json.loads(path.read_text())
    return result


def baseline_directory(root):
    for directory in (root, root / 'data'):
        if all((directory / name).is_dir() for name in ('nutanix', 'mixgraph')):
            return directory
    raise ValueError(f'{root}: missing Nutanix and MixGraph baseline cells')


def compare(root, baseline, render=True):
    root, baseline = root.resolve(), baseline_directory(baseline.resolve())
    if root == baseline or root == baseline.parent:
        raise ValueError('new output must not replace historical baseline artifacts')
    cells = {name: baseline / name for name in ('nutanix', 'mixgraph')}
    cells['fillrandom'] = root / 'fillrandom'
    results, metrics = {}, {}
    for name, cell in cells.items():
        analysis, samples = analyze_cell(cell, write_outputs=False)
        metrics[name] = summarize_cell(cell, analysis, samples)
        results[name] = (analysis, samples)
    rates = [dict(workload=name, operation=operation,
                  **{k: metrics[name]['groups'][operation][k]
                     for k in ('calls', 'duration_s', 'calls_per_second', 'attempted_file_entries',
                               'attempted_file_entries_per_second', 'failed_attempts')})
             for name in WORKLOADS for operation in ('own', 'release')]
    metadata = {
        'schema': 1, 'workloads': metrics,
        'rpc_definition': 'One ownership_rpc row is one network attempt, including retries. Batch file entries are separate metrics and never additional RPC calls.',
        'operation_groups': {'own': sorted(OWN_OPS), 'release': sorted(RELEASE_OPS),
                             'other': 'All remaining operations are retained separately.'},
        'window_rule': 'Clock-aligned RPC record-emission timestamps inside scheduled RUN [start, deadline). LOAD and post-deadline RPC records excluded. Legacy open registration records can be emitted at file close.',
        'source_comparison': 'Historical Nutanix/MixGraph and the new FillRandom use the exact source revisions and ownership protocols recorded per workload. These are observed workload measurements; differences are not isolated causal workload effects.',
        'cdf_rule': 'Pool successful nonempty physical files, equal weight per file, selected by open timestamp during RUN. Keep post-deadline completions; fail on incomplete/failed selected cohort.',
        'per_cn_attribution': 'Runner topology: s0=CN53 and s1=CN54. Infer origin CN from an unambiguous /s0/ or /s1/ path segment, including CSA paths. Batch RPCs use the representative path of a single-DB publication batch. Unrecognized paths remain unattributed. Actual RPC senders are separately grouped in by_caller_host.',
        'burst_rule': 'Nonoverlapping one-second bins anchored at RUN start; includes idle bins. Peak and p99 use observed bin rates. Partial last bin is normalized by its actual duration.',
        'interpretation': 'Open-to-close latency is not inter-file arrival time. SST births/s and ownership RPC calls/s are separately measured. Aggregate RPC wait divided by runtime is not workload slowdown.'}
    root.mkdir(parents=True, exist_ok=True)
    write_json(root / 'ownership_workload_metrics.json', metadata)
    write_json(root / 'ownership_rpc_rate.json', rates)
    write_json(root / 'sst_summary.json', {name: value[0] for name, value in results.items()})
    # Store reused samples in the new output, leaving every baseline file unchanged.
    write_json(root / 'sst_comparison_samples.json', {name: value[1] for name, value in results.items()})
    if render:
        plot_all(root, results)
        plot_rpc(root, rates)
    return metadata, rates


def plot_rpc(root, rates):
    import os
    os.environ.setdefault('MPLCONFIGDIR', str(root / '_mplcache'))
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 12,
                         'axes.spines.top': False, 'axes.spines.right': False,
                         'pdf.fonttype': 42})
    fig, ax = plt.subplots(figsize=(8.5, 5.3))
    fig.subplots_adjust(left=.13, right=.97, bottom=.24, top=.83)
    width = .32
    for operation, offset, color in (('own', -width / 2, '#216ca5'),
                                      ('release', width / 2, '#d06b32')):
        values = [next(r['calls_per_second'] for r in rates
                       if r['workload'] == name and r['operation'] == operation)
                  for name in WORKLOADS]
        bars = ax.bar([i + offset for i in range(len(WORKLOADS))], values,
                      width=width, label=operation, color=color, zorder=3)
        ax.bar_label(bars, labels=[f'{v:.2f}' for v in values], padding=5)
    ax.set_xticks(range(len(WORKLOADS)), [LABELS[n] for n in WORKLOADS])
    ax.set_ylabel('Average RPC calls/s')
    ax.set_ylim(0, max(1., max(r['calls_per_second'] for r in rates)) * 1.24)
    ax.set_axisbelow(True)
    ax.grid(axis='y', alpha=.22)
    ax.legend(frameon=False, ncol=2, loc='upper right')
    ax.tick_params(axis='x', length=0, pad=10)
    fig.suptitle('Ownership RPC rate by workload', fontsize=17, y=.96)
    fig.text(.13, .065,
             'Ownership ON | Migration OFF | Mean over each scheduled RUN window\n'
             'Sum across all CN/CSA nodes; one RPC attempt counts once, including batches.\n'
             'Window selection uses clock-aligned RPC record timestamps.',
             fontsize=9, color='#526175', linespacing=1.5)
    for extension in ('png', 'pdf'):
        fig.savefig(root / f'ownership_rpc_rate.{extension}', dpi=200, facecolor='white')
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--baseline', type=Path, required=True)
    args = parser.parse_args()
    _, rates = compare(args.root, args.baseline)
    print(json.dumps(rates, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
