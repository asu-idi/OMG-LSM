#!/usr/bin/env python3
"""Check coordinator journal measurements against small local TCP shard doubles.

No HDFS, RocksDB, data transfer, or recovery tests are performed. Scratch output
defaults to the workspace's exp_out/_scratch directory.
"""

import argparse
import csv
import io
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import threading
import unittest


OP_EXPORT = 4
OP_SETOWN = 5
OP_GETSEQ_RELINK = 28  # [gsn window 2026-09-28] relink reserves [base][window_lo]
OP_PREPARE = 29  # [own-before-add 2026-10-10] dst import pin: the FIRST wire op of every migration
OP_PAUSE = 14
OP_RESUME = 15
GSN = 123456
WINDOW_LO = 123400  # base >= window_lo >= 1 (the dst's reserved window)
SST_PATHS = ['/kg/source/000123.sst', '/kg/source/comma,"quote"\\line\n.sst']
RECORDS = [
    'BEGIN', 'EXPORT_REQUESTED', 'EXPORT_COMPLETED', 'ROUTE_SWITCH_INTENT',
    'ROUTE_PUBLISHED', 'SOURCE_OWNERSHIP_DROPPED', 'END',
]


def read_exact(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise EOFError('connection closed mid-request')
        data.extend(chunk)
    return bytes(data)


def read_group(conn):
    if read_exact(conn, 1) != b'\0':
        raise AssertionError('expected key-range group')
    group = struct.unpack('=QQ', read_exact(conn, 16))
    if group not in ((0, 8), (8, 16)):
        raise AssertionError(f'unexpected group {group}')
    return group


class RelinkCase:
    def __init__(self, failure=None, rename=False):
        self.failure = failure
        # [rename fix 2026-10-11] the src of a rename cell shares nothing: its EXPORT reply carries an
        # EMPTY path list (failure='rename_skew' answers with the in-place list instead = mode skew).
        self.rename = rename
        self.lock = threading.Lock()
        self.events = []
        self.errors = []
        self.paused = set()
        self.gains = set()
        self.accepted = 0
        # [own-before-add 2026-10-10] import pins keyed PER CONNECTION (id(conn) -> group); an
        # entry is removed when that connection closes (handle()'s finally), which is also when
        # the real dst's ImportGuard releases the pin. One RelinkCase serves a whole run, so a
        # --migrate_plan with two migrations pins twice, each on its own fresh control conn.
        self.prepared = {}

    def record(self, phase, shard, group=None):
        with self.lock:
            self.events.append((phase, shard, group))

    def since_boundary(self):
        """Events after the last migration boundary ('drop' or 'prepare'); caller holds lock."""
        for index in range(len(self.events) - 1, -1, -1):
            if self.events[index][0] in ('drop', 'prepare'):
                return self.events[index + 1:]
        return list(self.events)

    def handle(self, shard, conn):
        try:
            while True:
                opcode = conn.recv(1)
                if not opcode:
                    return
                op = opcode[0]
                if op == OP_PREPARE:
                    # [own-before-add 2026-10-10] the import pin. Destination only, the first wire
                    # op of each migration: before the dst pause, OP 28 and EXPORT. Rejected (st=1)
                    # under failure='prepare_rejected' -> the coordinator must abort before any of
                    # those (ABORT_PREPARE_DST); nothing is pinned then.
                    if shard != 1:
                        raise AssertionError('PREPARE sent to source')
                    group = read_group(conn)
                    with self.lock:
                        if id(conn) in self.prepared:
                            raise AssertionError('duplicate PREPARE on one connection')
                        if any(e[0] in ('getseq', 'export') for e in self.since_boundary()):
                            raise AssertionError('PREPARE after GETSEQ/EXPORT')
                        if 1 in self.paused:
                            raise AssertionError('PREPARE after the destination pause')
                        # 'prepare_rejected' rejects the FIRST PREPARE only: a --migrate_plan that
                        # wrongly went on to its next migration would be accepted there and show
                        # up as a second 'prepare' event (test_prepare_rejection_stops_the_plan).
                        accepted = not (self.failure == 'prepare_rejected'
                                        and not any(e[0] == 'prepare' for e in self.events))
                        if accepted:
                            self.prepared[id(conn)] = group
                        self.events.append(('prepare', shard, group))
                    conn.sendall(b'\0' if accepted else b'\1')
                elif op in (OP_PAUSE, OP_RESUME):
                    with self.lock:
                        if op == OP_PAUSE:
                            self.paused.add(shard)
                        else:
                            self.paused.discard(shard)
                    self.record('pause' if op == OP_PAUSE else 'resume', shard)
                    conn.sendall(b'\0')
                elif op == OP_GETSEQ_RELINK:
                    if shard != 1:
                        raise AssertionError('GETSEQ_RELINK sent to source')
                    self.record('getseq', shard)
                    if self.failure == 'getseq_failed':
                        conn.sendall(struct.pack('=QQ', 0, 0))  # the dst's failure reply
                    else:
                        conn.sendall(struct.pack('=QQ', GSN, WINDOW_LO))
                elif op == OP_EXPORT:
                    if shard != 0:
                        raise AssertionError('EXPORT sent to destination')
                    group = read_group(conn)
                    transfer = read_exact(conn, 1)[0]
                    if transfer != 2:
                        raise AssertionError(f'expected relink transfer 2, got {transfer}')
                    host_len = struct.unpack('=H', read_exact(conn, 2))[0]
                    host = read_exact(conn, host_len)
                    read_exact(conn, 2 + 4)  # Destination port, batch_kb.
                    gsn, window_lo = struct.unpack('=QQ', read_exact(conn, 16))
                    if host != b'127.0.0.1' or gsn != GSN or window_lo != WINDOW_LO:
                        raise AssertionError('bad destination host or relink GSN window')
                    with self.lock:
                        if self.paused != {0, 1}:
                            raise AssertionError('EXPORT before both stopgo pause ACKs')
                    self.record('export', shard, group)
                    if self.failure == 'export_rejected':
                        # [own-before-add 2026-10-10] st=1 and no path list: nothing in the dst
                        # MANIFEST, but the coordinator still keeps the dst pin (it costs nothing;
                        # [rename fix 2026-10-11] the lossless st=1 vs the unknown st=2 are told
                        # apart in its message only): no gain, no drop, no 'pin_closed' before exit.
                        conn.sendall(b'\1')
                        continue
                    if self.failure == 'export_st2':
                        # [rename fix 2026-10-11] st=2 = rename mode, the src lost its batch-register
                        # ack after the request went out: the dst may hold the only copy -> pin kept.
                        conn.sendall(b'\2')
                        continue
                    if self.rename and self.failure != 'rename_skew':
                        conn.sendall(b'\0' + struct.pack('=I', 0))
                        continue
                    conn.sendall(b'\0' + struct.pack('=I', len(SST_PATHS)))
                    if self.failure == 'truncated_paths':
                        conn.sendall(struct.pack('=H', 40) + b'/incomplete')
                        return
                    for path in SST_PATHS:
                        encoded = path.encode()
                        conn.sendall(struct.pack('=H', len(encoded)) + encoded)
                elif op == OP_SETOWN:
                    gain = read_exact(conn, 1)[0]
                    group = read_group(conn)
                    if gain not in (0, 1) or shard != gain:
                        raise AssertionError('SETOWN sent to the wrong participant')
                    if gain:
                        # [own-before-add 2026-10-10] the gain must ride the PREPARE connection
                        # (the pin is still held while ownership is granted). The ONE exception
                        # is the coordinator's retry on a fresh conn after a nack.
                        with self.lock:
                            if id(conn) in self.prepared:
                                if self.prepared[id(conn)] != group:
                                    raise AssertionError('gain for a group other than the pinned one')
                                phase = 'gain'
                            elif (self.failure == 'gain_rejected'
                                  and any(e[0] == 'gain' for e in self.since_boundary())):
                                if not self.prepared:
                                    raise AssertionError('retry gain after the pin was released')
                                phase = 'gain_retry'
                            else:
                                raise AssertionError('gain not on the PREPARE connection')
                            self.events.append((phase, shard, group))
                        accepted = self.failure != 'gain_rejected'
                        if accepted:
                            with self.lock:
                                self.gains.add(group)
                    else:
                        self.record('drop', shard, group)
                        with self.lock:
                            if group not in self.gains and self.failure != 'gain_rejected':
                                raise AssertionError('source drop before destination gain ACK')
                        accepted = self.failure != 'drop_rejected'
                    conn.sendall(b'\0' if accepted else b'\1')
                else:
                    raise AssertionError(f'unexpected opcode {op}')
        except Exception as exc:
            with self.lock:
                self.errors.append(f'shard {shard}: {exc}')
        finally:
            # [own-before-add 2026-10-10] closing the control connection releases its pin.
            with self.lock:
                group = self.prepared.pop(id(conn), None)
            if group is not None:
                self.record('pin_closed', shard, group)
            conn.close()


class FakeShard:
    def __init__(self, shard, case):
        self.shard = shard
        self.case = case
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen()
        self.listener.settimeout(0.05)
        self.port = self.listener.getsockname()[1]
        self.stop = threading.Event()
        self.workers = []
        self.thread = threading.Thread(target=self.accept, daemon=True)
        self.thread.start()

    def accept(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            conn.settimeout(3)
            with self.case.lock:
                self.case.accepted += 1
            worker = threading.Thread(
                target=self.case.handle, args=(self.shard, conn), daemon=True)
            self.workers.append(worker)
            worker.start()

    def close(self):
        self.stop.set()
        self.listener.close()
        self.thread.join(timeout=1)
        for worker in self.workers:
            worker.join(timeout=4)


class MigrationLogMeasurementTest(unittest.TestCase):
    client = None
    scratch = None

    def run_client(self, mode='noop', sync='barriers', failure=None, multi=False,
                   overrides=(), invalid=False, rename=False):
        case = RelinkCase(failure, rename)
        src, dst = FakeShard(0, case), FakeShard(1, case)
        try:
            with tempfile.TemporaryDirectory(prefix='journal_', dir=self.scratch) as path:
                out = Path(path)
                command = [
                    str(self.client),
                    f'--shards=127.0.0.1:{src.port},127.0.0.1:{dst.port}',
                    '--workload=ycsb', '--key_space=32', '--mode=keyrange',
                    '--put_threads=0', '--scan_threads=0', '--get_threads=0',
                    '--run_seconds=0.6', '--migrate_enable=1', '--migrate_at_s=0.01',
                    '--migrate_src=0', '--migrate_dst=1', '--migrate_kg=0:8',
                    '--transfer=relink', '--mig_mode=stopgo', '--stopgo_drop_delay_s=0',
                    '--stopgo_watchdog_s=2', f'--out_dir={out}',
                    f'--migrate_log={out / "migration.log"}',
                    f'--migration_log={mode}', f'--migration_log_sync={sync}',
                ]
                if multi:
                    command += ['--migrate_plan=0:8:1,8:16:1', '--migrate_plan_gap_s=0.01']
                if rename:
                    command.append('--relink_mode=rename')
                command.extend(overrides)
                # [rename fix 2026-10-11] an exported MIG_RELINK_MODE (relink/smoke_relink.sh exports
                # it) must not leak into the client's --relink_mode default: scrubbed here.
                result = subprocess.run(command, cwd=out, capture_output=True, text=True, timeout=10,
                                        env=dict(os.environ, MIG_RELINK_MODE=''))
                files = {p.name: p.read_text() for p in out.iterdir() if p.is_file()}
        finally:
            src.close()
            dst.close()
        detail = result.stdout + result.stderr
        self.assertEqual(case.errors, [], f'{case.errors}; events={case.events}; {detail}')
        if invalid:
            self.assertNotEqual(result.returncode, 0, detail)
            self.assertEqual(case.accepted, 0, 'invalid options connected to a shard')
        else:
            self.assertEqual(result.returncode, 2 if failure else 0, detail)
            # [own-before-add 2026-10-10] PREPARE is the first wire op of EVERY migration and the
            # pin is held at least until the dst gain; on success it outlives the src drop.
            runs = self.migrations(case)
            # an aborted --migrate_plan stops before its next migration: one PREPARE'd migration.
            expected = [(0, 8), (8, 16)] if multi and not failure else [(0, 8)]
            self.assertEqual([run[0][2] for run in runs], expected)
            for run in runs:
                tags = [event[0] for event in run]
                self.assertEqual(tags[0], 'prepare', tags)
                if 'gain' in tags and 'pin_closed' in tags:
                    self.assertLess(tags.index('gain'), tags.index('pin_closed'), tags)
                if 'drop' in tags:
                    self.assertIn('pin_closed', tags)
                    self.assertLess(tags.index('drop'), tags.index('pin_closed'), tags)
        return case, files, detail

    def migrations(self, case):
        """Split case.events into one list per migration; each starts with its PREPARE."""
        runs = []
        for event in case.events:
            if event[0] == 'prepare':
                runs.append([])
            self.assertTrue(runs, f'wire op before the first PREPARE: {case.events}')
            runs[-1].append(event)
        return runs

    def rows(self, files, filename):
        self.assertIn(filename, files)
        rows = list(csv.DictReader(io.StringIO(files[filename])))
        self.assertTrue(all(None not in row and None not in row.values() for row in rows),
                        f'malformed CSV: {filename}')
        return rows

    def check_success(self, files, sync='barriers', count=1, rename=False):
        summaries = self.rows(files, 'migration_log_summary.csv')
        events = self.rows(files, 'migration_log_events.csv')
        breakdown = self.rows(files, 'migration_log_breakdown.csv')
        self.assertEqual(len(summaries), count)
        self.assertEqual(len({row['migration_id'] for row in summaries}), count)
        for number, summary in enumerate(summaries):
            migration_id = summary['migration_id']
            current = [row for row in events if row['migration_id'] == migration_id]
            parts = [row for row in breakdown if row['migration_id'] == migration_id]
            self.assertEqual(summary['mode'], 'noop')
            self.assertEqual(summary['sync_policy'], sync)
            self.assertEqual(summary['success'], '1')
            self.assertEqual(summary['error'], '')
            self.assertEqual(int(summary['records']), 7)
            self.assertEqual(int(summary['sync_count']), 7 if sync == 'each' else 4)
            self.assertEqual([row['phase'] for row in current], ['SETUP', 'OPEN'] + RECORDS + ['CLOSE'])
            records = [row for row in current if int(row['sequence']) > 0]
            self.assertEqual([int(row['sequence']) for row in records], list(range(1, 8)))
            self.assertTrue(all(row['ok'] == '1' for row in current))
            self.assertEqual(sum(int(row['sync_requested']) for row in current),
                             int(summary['sync_count']))
            for earlier, later in zip(current, current[1:]):
                self.assertLessEqual(float(earlier['end_us']), float(later['start_us']) + 0.001)
            for row in current:
                self.assertGreaterEqual(float(row['wall_us']), 0)
                self.assertAlmostEqual(float(row['end_us']) - float(row['start_us']),
                                       float(row['wall_us']), delta=0.002)
            self.assertAlmostEqual(sum(float(row['wall_us']) for row in current),
                                   float(summary['migration_log_total_us']), delta=0.02)
            self.assertEqual(sum(int(row['bytes']) for row in records), int(summary['log_bytes']))
            exported = next(row for row in records if row['phase'] == 'EXPORT_COMPLETED')
            requested = next(row for row in records if row['phase'] == 'EXPORT_REQUESTED')
            metadata = {'schema': 1, 'purpose': 'latency_measurement',
                        'migration_id': migration_id, 'source': 0, 'destination': 1,
                        'lo': 8 * number, 'hi': 8 * (number + 1)}
            # [rename fix 2026-10-11] rename mode: sst_paths=[] (nothing shared) and the mode rides on
            # both EXPORT records, AFTER the fields every other mode writes (byte-identical otherwise).
            mode_mark = {'relink_mode': 'rename'} if rename else {}
            requested_payload = {**metadata, 'gsn_base': GSN, 'gsn_window_lo': WINDOW_LO, **mode_mark}
            payload = {**metadata, 'gsn_base': GSN, 'gsn_window_lo': WINDOW_LO,
                       'sst_paths': [] if rename else SST_PATHS, **mode_mark}
            encode = lambda d: json.dumps(d, separators=(',', ':'), ensure_ascii=False).encode()
            self.assertEqual(int(requested['bytes']),
                             32 + len('EXPORT_REQUESTED') + len(encode(requested_payload)))
            self.assertEqual(int(exported['bytes']), 32 + len('EXPORT_COMPLETED') + len(encode(payload)))
            if not rename:
                self.assertGreater(int(exported['bytes']), sum(len(p.encode()) for p in SST_PATHS))
            total = next(row for row in parts if row['phase'] == 'total')
            self.assertTrue(all(row['success'] == '1' for row in parts))
            self.assertAlmostEqual(sum(float(row['seconds']) for row in parts if row['phase'] != 'total'),
                                   float(total['seconds']), delta=2e-8)
            self.assertAlmostEqual(float(total['seconds']) * 1e6,
                                   float(summary['migration_total_us']), delta=0.002)
            self.assertLessEqual(float(summary['route_elapsed_us']),
                                 float(summary['source_cleanup_elapsed_us']))
            self.assertLessEqual(float(summary['source_cleanup_elapsed_us']),
                                 float(summary['migration_total_us']))

    def test_noop_barriers_records_inventory_and_exclusive_timing(self):
        _, files, _ = self.run_client()
        self.check_success(files)

    def test_each_syncs_all_seven_records(self):
        _, files, _ = self.run_client(sync='each')
        self.check_success(files, sync='each')

    def test_multiple_migrations_keep_separate_measurements(self):
        case, files, _ = self.run_client(multi=True)
        self.check_success(files, count=2)
        self.assertEqual([event[2] for event in case.events if event[0] == 'export'],
                         [(0, 8), (8, 16)])
        # [own-before-add 2026-10-10] one pin per migration, each on its own fresh control conn.
        self.assertEqual([event[2] for event in case.events if event[0] == 'prepare'],
                         [(0, 8), (8, 16)])
        self.assertEqual([event[2] for event in case.events if event[0] == 'pin_closed'],
                         [(0, 8), (8, 16)])

    def test_off_emits_no_journal_measurement_csvs(self):
        _, files, _ = self.run_client(mode='off')
        self.assertFalse(any(name.startswith('migration_log_') for name in files))
        self.assertIn('DONE ', files['migration.log'])

    def test_invalid_options_fail_before_connecting(self):
        for mode, overrides in (
            ('unknown', ()),
            ('noop', ('--mig_mode=live',)),
            ('noop', ('--transfer=iter',)),
            ('noop', ('--migration_log_sync=unknown',)),
            ('hdfs', ('--migration_log_root=not-an-hdfs-uri',)),
            # [rename fix 2026-10-11] --relink_mode: unknown value; rename needs stopgo scope=all
            ('off', ('--relink_mode=bogus',)),
            ('off', ('--relink_mode=rename', '--stopgo_scope=write')),
        ):
            with self.subTest(mode=mode, overrides=overrides):
                self.run_client(mode=mode, overrides=overrides, invalid=True)

    def test_unavailable_hdfs_fails_before_connecting(self):
        # This suite exercises a default build without libhdfs. It never opens
        # an HDFS endpoint; unsupported mode must be rejected before shard I/O.
        _, _, detail = self.run_client(
            mode='hdfs', overrides=('--migration_log_root=hdfs://127.0.0.1:1/test',), invalid=True)
        self.assertIn('MIGRATION_LOG_HDFS', detail)

    def test_no_migration_attempt_is_an_invalid_measurement(self):
        _, files, detail = self.run_client(
            overrides=('--run_seconds=0.05', '--migrate_at_s=0.06'), invalid=True)
        self.assertIn('no migration was measured', detail)
        self.assertEqual(self.rows(files, 'migration_log_summary.csv'), [])

    def check_failure(self, failure, absent):
        case, files, detail = self.run_client(failure=failure)
        summaries = self.rows(files, 'migration_log_summary.csv')
        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0]['success'], '0')
        self.assertTrue(summaries[0]['error'])
        events = self.rows(files, 'migration_log_events.csv')
        phases = [row['phase'] for row in events]
        for phase in absent:
            self.assertNotIn(phase, phases)
        self.assertNotIn('END', phases)
        self.assertIn('INVALID', detail)
        self.assertNotIn('DONE ', files.get('migration.log', ''))
        parts = self.rows(files, 'migration_log_breakdown.csv')
        self.assertEqual([row['phase'] for row in parts], ['total'])
        self.assertEqual(parts[0]['success'], '0')
        return case, files

    def test_truncated_sst_inventory_is_not_export_completed(self):
        self.check_failure('truncated_paths', ['EXPORT_COMPLETED', 'ROUTE_PUBLISHED'])

    def test_truncated_sst_inventory_is_invalid_without_journal(self):
        # [own-before-add 2026-10-10] the truncated-inventory abort is no longer journal-gated:
        # with --migration_log=off the run still prints INVALID, withholds DONE and exits 2
        # (run_client asserts the exit code); the flip and src drop proceed, no rollback.
        _, files, detail = self.run_client(mode='off', failure='truncated_paths')
        self.assertIn('incomplete SST inventory after successful EXPORT', detail)
        self.assertIn('this run is INVALID', detail)
        self.assertNotIn('DONE ', files.get('migration.log', ''))
        self.assertIn('MOVED ', files.get('migration.log', ''))
        self.assertFalse(any(name.startswith('migration_log_') for name in files))

    def test_export_rejection_keeps_the_pin(self):
        # [own-before-add 2026-10-10] a st!=0 EXPORT reply is NOT proof that nothing was registered
        # at the dst (rename mode: the src fails after the dst registered and renamed; a lost
        # register ack), so the coordinator keeps the dst pin: no gain, no flip, no src drop, both
        # servers resumed on fresh conns, and the PREPARE connection is closed only by the
        # coordinator's exit (the fake sees 'pin_closed' after both resumes).
        case, files = self.check_failure('export_rejected', [
            'EXPORT_COMPLETED', 'ROUTE_SWITCH_INTENT', 'ROUTE_PUBLISHED', 'SOURCE_OWNERSHIP_DROPPED'])
        tags = [event[0] for event in case.events]
        self.assertEqual(tags.count('export'), 1)
        for absent in ('gain', 'gain_retry', 'drop'):
            self.assertNotIn(absent, tags)
        self.assertEqual(tags.count('resume'), 2)
        self.assertLess(max(i for i, t in enumerate(tags) if t == 'resume'), tags.index('pin_closed'))
        self.assertNotIn('MOVED ', files.get('migration.log', ''))
        self.assertIn('ABORT_EXPORT', files.get('migration.log', ''))
        summary = self.rows(files, 'migration_log_summary.csv')[0]
        # [rename fix 2026-10-11] st=1 = nothing in the dst MANIFEST (the pin is kept anyway)
        self.assertIn('nothing registered', summary['error'])

    def test_export_st2_keeps_the_pin(self):
        # [rename fix 2026-10-11] st=2 = the src lost the batch-register ack (rename mode): the same
        # pin-held abort as a lost reply -- no gain, no flip, no src drop, both servers resumed on fresh
        # conns, the PREPARE connection closed only by the coordinator's exit, 'register state unknown'.
        case, files = self.check_failure('export_st2', [
            'EXPORT_COMPLETED', 'ROUTE_SWITCH_INTENT', 'ROUTE_PUBLISHED', 'SOURCE_OWNERSHIP_DROPPED'])
        tags = [event[0] for event in case.events]
        self.assertEqual(tags.count('export'), 1)
        for absent in ('gain', 'gain_retry', 'drop'):
            self.assertNotIn(absent, tags)
        self.assertEqual(tags.count('resume'), 2)
        self.assertLess(max(i for i, t in enumerate(tags) if t == 'resume'), tags.index('pin_closed'))
        self.assertIn('ABORT_EXPORT_PIN_HELD', files.get('migration.log', ''))
        summary = self.rows(files, 'migration_log_summary.csv')[0]
        self.assertIn('st=2', summary['error'])
        self.assertIn('register state unknown', summary['error'])

    def test_rename_mode_records_the_mode_and_an_empty_inventory(self):
        # [rename fix 2026-10-11] --relink_mode=rename: the EXPORT_REQUESTED / EXPORT_COMPLETED records
        # carry "relink_mode":"rename" (what a replay must refuse to re-execute: the files were moved,
        # the design notes) and the src's reply carries no shared paths (sst_paths=[] is
        # the rename signature); records / sync counts and the pin -> gain -> drop order are unchanged.
        case, files, _ = self.run_client(rename=True)
        self.check_success(files, rename=True)
        tags = [event[0] for event in case.events]
        self.assertEqual(tags.count('export'), 1)
        self.assertLess(tags.index('gain'), tags.index('drop'))
        self.assertIn('DONE ', files['migration.log'])

    def test_rename_mode_rejects_shared_paths(self):
        # [rename fix 2026-10-11] mode skew: a rename coordinator whose src returned shared paths ran
        # the in-place relink under a coordinator that NotifyLinks nothing -> run INVALID (exit 2), but
        # the export already changed both nodes, so the flip and the src drop still proceed (no
        # rollback); the journal stops at EXPORT_REQUESTED and the measurement is published as failed.
        case, files, detail = self.run_client(failure='rename_skew', rename=True)
        self.assertIn('RELINK_MODE_SKEW', detail)
        self.assertIn('this run is INVALID', detail)
        tags = [event[0] for event in case.events]
        self.assertEqual([tags.count(t) for t in ('export', 'gain', 'drop')], [1, 1, 1])
        self.assertIn('MOVED ', files.get('migration.log', ''))
        self.assertNotIn('DONE ', files.get('migration.log', ''))
        summary = self.rows(files, 'migration_log_summary.csv')[0]
        self.assertEqual(summary['success'], '0')
        self.assertIn('mode skew', summary['error'])
        phases = [row['phase'] for row in self.rows(files, 'migration_log_events.csv')]
        self.assertIn('EXPORT_REQUESTED', phases)
        self.assertNotIn('EXPORT_COMPLETED', phases)

    def test_destination_gain_rejection_invalidates_measurement(self):
        # [own-before-add 2026-10-10] a dst SETOWN(1) nack is fatal: ONE retry on a fresh conn,
        # then no flip, no src drop, and the PREPARE connection (the pin) is NOT closed by the
        # abort path — it stays open until the coordinator exits (the fake can only observe that
        # the pin outlives the retry and the stopgo resumes; the exit-time close is a code fact).
        case, files = self.check_failure(
            'gain_rejected', ['ROUTE_SWITCH_INTENT', 'ROUTE_PUBLISHED', 'SOURCE_OWNERSHIP_DROPPED'])
        tags = [event[0] for event in case.events]
        self.assertNotIn('drop', tags)
        self.assertEqual(tags.count('gain'), 1)
        self.assertEqual(tags.count('gain_retry'), 1)
        self.assertLess(tags.index('gain'), tags.index('gain_retry'))
        self.assertEqual(tags.count('resume'), 2)
        self.assertLess(max(i for i, t in enumerate(tags) if t == 'resume'), tags.index('pin_closed'))
        self.assertNotIn('MOVED ', files.get('migration.log', ''))
        self.assertIn('ABORT_SETOWN_DST_EARLY', files.get('migration.log', ''))
        summary = self.rows(files, 'migration_log_summary.csv')[0]
        self.assertEqual(summary['error'], 'destination ownership gain was not acknowledged')

    def test_source_drop_rejection_is_invalid_and_not_acknowledged(self):
        self.check_failure('drop_rejected', ['SOURCE_OWNERSHIP_DROPPED'])

    def test_prepare_rejection_aborts_before_export(self):
        # [own-before-add 2026-10-10] the pin is the first wire op; a rejected PREPARE aborts
        # before the dst pause, the GSN-window reservation, the arm and the export.
        case, _ = self.check_failure('prepare_rejected', [
            'EXPORT_REQUESTED', 'EXPORT_COMPLETED', 'ROUTE_SWITCH_INTENT', 'ROUTE_PUBLISHED'])
        tags = [event[0] for event in case.events]
        self.assertEqual(tags[0], 'prepare')
        for absent in ('getseq', 'export', 'pause', 'gain', 'drop', 'pin_closed'):
            self.assertNotIn(absent, tags)

    def test_prepare_rejection_stops_the_plan(self):
        # [own-before-add 2026-10-10] the fake rejects only the FIRST PREPARE; a plan that went on
        # to its second migration would PREPARE again (accepted) and run it. The aborted plan must
        # stop: exactly one 'prepare' (group (0,8)), nothing else on the wire but the stopgo
        # resumes, one failed journal measurement, and exit 2 (run_client).
        case, files, detail = self.run_client(failure='prepare_rejected', multi=True)
        tags = [event[0] for event in case.events]
        self.assertEqual([event[2] for event in case.events if event[0] == 'prepare'], [(0, 8)])
        self.assertEqual(sorted(set(tags)), ['prepare', 'resume'])
        self.assertIn('INVALID', detail)
        self.assertEqual(len(self.rows(files, 'migration_log_summary.csv')), 1)

    def test_gsn_window_failure_aborts_before_export(self):
        # [integrate 2026-10-09] the GSN-window reservation (OP 28) fails closed:
        # no redirect, no EXPORT, and the journal measurement is published as failed.
        case, _ = self.check_failure('getseq_failed', [
            'EXPORT_REQUESTED', 'EXPORT_COMPLETED', 'ROUTE_SWITCH_INTENT', 'ROUTE_PUBLISHED'])
        tags = [event[0] for event in case.events]
        self.assertNotIn('export', tags)
        # [own-before-add 2026-10-10] a pre-export abort releases the pin (stopgo_abort closes dfd).
        self.assertLess(tags.index('getseq'), tags.index('pin_closed'))

    def test_live_gsn_window_failure_is_invalid(self):
        # [integrate 2026-10-09] the live relink path must also stop a plan and exit 2
        # (it used to return 0 and let a --migrate_plan continue). Journal stays off.
        case, files, detail = self.run_client(
            mode='off', failure='getseq_failed', overrides=('--mig_mode=live',))
        self.assertIn('this run is INVALID', detail)
        tags = [event[0] for event in case.events]
        self.assertNotIn('export', tags)
        # [own-before-add 2026-10-10] live: copy_abort now closes the (already open) dst conn.
        self.assertEqual(tags, ['prepare', 'getseq', 'pin_closed'])
        self.assertIn('ABORT_GETSEQ', files.get('migration.log', ''))
        self.assertFalse(any(name.startswith('migration_log_') for name in files))


if __name__ == '__main__':
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client', type=Path, default=root / 'build/userclient')
    parser.add_argument('--scratch', type=Path,
                        default=root.parent / 'exp_out/_scratch/migration_log_measurement')
    args = parser.parse_args()
    MigrationLogMeasurementTest.client = args.client.resolve()
    MigrationLogMeasurementTest.scratch = args.scratch.resolve()
    MigrationLogMeasurementTest.scratch.mkdir(parents=True, exist_ok=True)
    unittest.main(argv=[__file__], verbosity=2)
