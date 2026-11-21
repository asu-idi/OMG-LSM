// harness/common/wire.h
//
// Raw-TCP wire protocol shared by serverclient & userclient (scaffolded from
// keygroup_exp). Length-prefixed binary over persistent TCP. Same arch both
// ends, so fields are raw little-endian memcpy (no htonl).
//
//   PUT  req : [op=1 (1B)][key (8B)][vlen (4B)][value (vlen B)]
//   PUT  resp: [status (1B)]                         (0 = ok)
//   SCAN req : [op=2 (1B)][lo (8B)][hi (8B)][limit (4B)]   (limit 0 = unlimited)
//   SCAN resp: [paylen (4B)][payload]                payload = N×{key(8B),vlen(4B),value}
//   GET  req : [op=13 (1B)][key (8B)]
//   GET  resp: [status (1B)][vlen (4B)][value (vlen B)]    (status 1 = not found, vlen 0)
//
// ===== migration (plan §3 = kvrocks-style, §6.2). control plane vs data plane =====
// CONTROL (userclient -> server). userclient never touches bulk data bytes.
//   OP_MIG_FLUSH    req : [3][lo(8B)][hi(8B)]                        resp [st(1B)]
//                         # src flushes memtable for [lo,hi) (B2 seal). local, no data.
//   OP_MIG_EXPORT   req : [4][lo(8B)][hi(8B)][transfer(1B)]          resp [st(1B)]
//                         [dst_host_len(2B)][dst_host][dst_port(2B)][batch_kb(4B)]
//                         # src opens its OWN socket to dst and snapshot-copies g
//                         # (server->server). transfer: 0=iter(scan->re-PUT) 1=sst(ship->ingest).
//                         # returns when the snapshot copy is done.
//                         # relink (transfer=2) appends [gsn_base(8B)][window_lo(8B)]
//                         # ([gsn window 2026-09-28]; was [gsn_base(8B)] only), see OP 28.
//                         # st ([rename fix 2026-10-11] contract made exact):
//                         #  0 = done. In place: files shared + src MANIFEST drop. Rename: ALSO when
//                         #      the src drop failed AFTER the dst's register ack (!ok / skipped_busy /
//                         #      skipped_gone): the dst holds the only copy, so the coordinator
//                         #      proceeds to SETOWN(1); the src prints ★RENAME_INVALID and run_group's
//                         #      rename gate withholds DONE (cell INVALID, no loss).
//                         #  1 = failed with nothing registered in the dst MANIFEST; the src still owns
//                         #      and serves everything, the coordinator may release its OP 29 pin
//                         #      (copy_abort). Rename corner: the dst may have acked st=1 after a
//                         #      failed rename-BACK (RegisterInPlaceStats::rename_back_failed > 0) --
//                         #      those files sit at dst/<num>.sst untracked by any MANIFEST while the
//                         #      src MANIFEST still names their old path: nothing registered, but not
//                         #      "nothing changed" (dst ★RENAME_INVALID line, operator rename-back).
//                         #      [rename fix 2026-10-11] also returned when the src found the
//                         #      coordinator conn dead right before the batch RPC (nobody reads it).
//                         #  2 = [rename fix 2026-10-10] relink under --relink_mode=rename only: failed
//                         #      AFTER the batch-register request reached the wire with no reply -- the
//                         #      dst may hold the ONLY copy of the renamed files, so the coordinator
//                         #      must keep its OP 29 pin (dfd open) and mark the run INVALID, never
//                         #      copy_abort. In-place never writes 2.
//   OP_MIG_SETOWN  req : [5][add(1B)][lo(8B)][hi(8B)]               resp [st(1B)]
//                         # server's ownership view: add=1 gain [lo,hi), add=0 drop it
//                         # (ownership compaction filter reads this; cleanup is lazy).
//   OP_MIG_STAT     req : [6]                                        resp [st(1B)][approx_keys(8B)]
// DATA (server src -> server dst). Heavy bytes flow here, NOT through userclient.
//   OP_MIG_RECV_KV  req : [7][lo(8B)][hi(8B)] then stream:           resp [st(1B)]
//                         repeat [plen(4B)][payload = N×{key(8B),vlen(4B),value}], end plen=0
//                         # dst applies as normal Put (re-PUT). copyfirst => correct.
//   OP_MIG_RECV_SST req : [8][flen(8B)][file bytes...]               resp [st(1B)]
//                         # one external SST; dst saves to a per-connection temp path.
//   OP_MIG_INGEST   req : [9]                                        resp [st(1B)]
//                         # dst IngestExternalFile()s all SSTs received on THIS connection
//                         # (overwrite mode; copyfirst => no concurrent write => correct).
//   OP_MIG_GETSEQ_RELINK req : [28]                                  resp [base(8B)][window_lo(8B)]
//                         # [gsn window 2026-09-28] relink: dst reserves a fresh seqno window above
//                         # its sequence (0/0 = failed -> do not arm). See the enum entry.
//   OP_MIG_COPY_RDMA_OPEN / OP_MIG_RECV_SST_RDMA / OP_MIG_RECV_KV_RDMA  (25/26/27, [copy rdma 2026-09-24])
//                         # the RDMA forms of 16 / 7: the bytes land by one-sided RDMA WRITE in a pinned
//                         # dst ring; THIS conn carries the session grant, per-piece frames and credits.
#pragma once
#include <unistd.h>
#include <sys/uio.h>   // writev (WritevN)

#include <cstdint>

namespace keygroup {

enum : uint8_t {
  // [dbl-read 2026-10-30] flag bit OR-ed into a request's op byte by the client when the request is one side of a double
  // read (relink-window src+dst pair, GET repair hop, stale-route redirect). The server masks it off and PerfContext-samples
  // the request unconditionally (gpsamples/spsamples column dbl=1), so both sides' storage I/O are on record. Op codes < 0x80.
  OP_FLAG_DBL = 0x80,
  // [dbl-read v2 2026-10-30] with OP_FLAG_DBL: this request is the SECOND read of a double read (a GET repair hop, a stale-route
  // redirect, a SCAN redirect). Without it, a flagged request is the FIRST side (a GET issued inside the relink window, either
  // side of a relink-window SCAN pair). Op codes stay below 0x40.
  OP_FLAG_HOP = 0x40,
  OP_PUT = 1,
  OP_SCAN = 2,
  // migration control (userclient -> server)
  OP_MIG_FLUSH = 3,
  OP_MIG_EXPORT = 4,
  OP_MIG_SETOWN = 5,
  OP_MIG_STAT = 6,
  // migration data (server src -> server dst)
  OP_MIG_RECV_KV = 7,
  OP_MIG_RECV_SST = 8,
  OP_MIG_INGEST = 9,
  // relink (G5):
  OP_MIG_GETSEQ =
      10, // [10] -> [seq(8B)]  : dst latest seqno (coordinator GSN preallocate; since
          // [gsn window 2026-09-28] relink uses OP_MIG_GETSEQ_RELINK = 28 instead)
  OP_MIG_RELINK_REG = 11, // [11][plen(2B)][path][level(4B)][gsn(8B)] ->
                          // [st(1B)] : dst RegisterExternalFileInPlace (legacy single-file,
                          // in-place; the harness speaks the batch opcodes below. [rename
                          // 2026-10-10] it ignores the rename mode: the flag bit rides BATCH3 only)
  // [relink §21] BATCH register: all N relink files in ONE RPC -> dst
  // RegisterExternalFilesInPlace (1 VersionEdit + 1 LogAndApply). Per file
  // carries the src-known user-key bounds + size so the dst skips the per-file
  // HDFS open (empty bounds / size=0 => dst opens that file as fallback).
  OP_MIG_RELINK_REG_BATCH =
      12, // [12][count(4B)][ per file: plen(2B) path lvl(4B) gsn(8B)
          //   slen(2B) smallest llen(2B) largest size(8B) ] -> [st(1B)]
  // [relink fast-register 2026-09-19] Same as 12 plus the six table-stat fields
  // the src already holds (num_entries, num_deletions, raw_key_size,
  // raw_value_size, oldest_ancester_time, file_creation_time = 48 B/file). They
  // let the dst skip the SECOND per-file HDFS read — the one RocksDB itself
  // does inside LogAndApply (LoadTableHandlers) and in
  // MaybeInitializeFileMetaData. A NEW opcode rather than a longer 12 so a
  // sender built without
  // --relink_ship_meta and a receiver built with it still speak; 12's bytes are
  // untouched.
  OP_MIG_RELINK_REG_BATCH2 =
      19, // [19][count(4B)][ ...as 12..., then 6 x uint64 ] -> [st(1B)]
  // Versioned batch registration. Old opcodes 12/19 remain byte-for-byte
  // unchanged. Header: [version(2B)=1][flags(2B)][count(4B)]. Each record is
  // the opcode-12 record, optionally the six uint64 stats when flags&1, then
  // [unique_id_len(1B)][unique_id]. The stable SST ID is empty or exactly 16
  // binary bytes in RocksDB's public unique-id representation.
  // [rename 2026-10-10] flags&2 = the rename baseline (src --relink_mode=rename): the
  // dst MOVES each path into its own DB directory (FileSystem::RenameFile, a metadata
  // rename on HDFS) and registers it as a plain in-DB file -- no external_path, no
  // Storage-CP NotifyLink, GSN override kept. A rename-mode src always sends 21 (unique
  // ids or not) and always writes the unique_id_len byte. A receiver built before this
  // bit, or one running --relink_mode=inplace, rejects the envelope (st=1 -> the src
  // export fails -> coordinator ABORT_EXPORT), so binary/mode skew is loud, never silent.
  // [rename fix 2026-10-10] The REVERSE skew is refused the same way: a dst running
  // --relink_mode=rename answers st=1 (★RENAME_INVALID line) to an in-place envelope (opcode
  // 12/19, or a 21 without this bit) -- in a rename cell no CN is Storage-CP armed, so a shared
  // external_path reference would be unprotected against the src's next compaction delete.
  OP_MIG_RELINK_REG_BATCH3 = 21,
  // [YCSB-C] Single-key read. SCAN already covers ranges, but a range query
  // pays ~4 HDFS reads just seeking through the levels regardless of how many
  // records it returns, which dilutes the block-cache effect this study is
  // about. One GET is one block lookup: it either hits the cache or it does
  // not, so read locality shows up 1:1. Also lets us claim YCSB workload C
  // honestly -- with a single operation type there is no op mix to enforce.
  OP_GET =
      13, // [13][key(8B)] -> [st(1B)][vlen(4B)][value]  (st=1 => not found)
  // [stopgo §26] service pause (coordinator -> src/dst servers; MIG_MODE=stopgo
  // only, server gate
  // --stopgo=1). PAUSE: every SUBSEQUENT foreground op (PUT/SCAN/GET) blocks at
  // the dispatch point until RESUME — pending, never dropped/rejected; the st=0
  // ack is sent only after the in-flight foreground ops drained. The connection
  // that sent OP_PAUSE becomes privileged (its own later ops bypass the gate)
  // so the coordinator's catch-up re-PUTs pass. OP_MIG_* and the src->dst data
  // plane are NEVER gated (gating them would deadlock the migration itself).
  // st=1 = server not armed (--stopgo=0) — the coordinator must abort loudly,
  // not proceed.
  OP_PAUSE = 14,  // [14] -> [st(1B)]   (st=0 after foreground quiesce)
  OP_RESUME = 15, // [15] -> [st(1B)]
  // [write-once shipping 2026-08-19] src->dst: ONE external SST chunk,
  // installed with exactly one storage write. dst writes the bytes ONCE into
  // its DB dir and RegisterExternalFilesInPlace()s them (no temp file, no
  // ingest copy — the seqno comes from the MANIFEST GSN, so nothing in the file
  // is patched). Bounds ride the header so the dst never re-opens the file for
  // metadata.
  //   req:
  //   [16][flen(8B)][level(4B)][gsn(8B)][slen(2B)][smallest][llen(2B)][largest][file
  //   bytes] resp: [st(1B)]
  OP_MIG_RECV_SST_DIRECT = 16,
  // [sst_copy pipeline 2026-10-16] src->dst: the SAME request as 16 (identical header + file bytes), but
  // PIPELINED: the src streams every file back-to-back without waiting for a per-file reply, and the dst
  // receives the next file while earlier ones are written / registered. Registration stays strictly in
  // arrival order (one RegisterExternalFilesInPlace per file, exactly as 16), so the installed state
  // sequence is identical to the serial loop. Replies are the same one status byte per file, in arrival
  // order, written by the dst's registrar; the src reads them after its last file. On a write / register
  // failure the dst sends st=1 for that file and shuts the connection down (no later file registers).
  // Only sent by serverclient --mig_copy_pipeline=1 (sst_copy, 1 stream); never on the default path.
  //   req : [30][flen(8B)][level(4B)][gsn(8B)][slen(2B)][smallest][llen(2B)][largest][file bytes]
  //   resp: [st(1B)] per file, in order, asynchronous
  OP_MIG_RECV_SST_PIPE = 30,
  // [lift-at-arm 2026-10-23] coordinator -> src, stopgo copy baselines only, BEFORE the put-pipeline
  // quiesce: lift the write-stall triggers now (server --stopgo_lift_stall=1), so pre-arm PUTs stuck
  // in a write stall are acked and the quiesce completes instead of hitting its 30-s watchdog
  // (cluster A 10:90 @64k: SST shipping / key iteration waited 30 s). OP_RESUME restores the
  // triggers. st=1 = server not started with --stopgo_lift_stall=1 (the coordinator aborts).
  OP_STOPGO_LIFT = 31,  // [31] -> [st(1B)]
  // [sst_copy L0 dump 2026-10-30] OP_MIG_GETSEQ_RELINK with an EXPLICIT window size: [32][want_slots(8B)] ->
  // [base(8B)][window_lo(8B)], the same sentinel batch and reply as OP 28 but W = want_slots (2..65536, else
  // reply 0/0). The source of a --mig_copy_l0=1 SST shipping asks for one slot per shipped unit + the memtable
  // slice + the sentinel top, because every unit registers at the destination's L0 with its own GSN.
  OP_MIG_GETSEQ_RELINK_N = 32,
  // [sst_copy whole 2026-11-04] src->dst: the SAME request as 16 (identical header + file bytes), but the dst only
  // WRITES the file once (migdirect_<n>.sst -- a name RocksDB never parses, so no obsolete-file scan deletes it) and
  // queues it UNREGISTERED; st=0 = written. Sent only by serverclient --mig_copy_whole=1 (sst_copy), from N streams in
  // parallel with no level order: nothing is visible at the dst until OP 34 registers the whole set at once.
  //   req : [33][flen(8B)][level(4B)][gsn(8B)][slen(2B)][smallest][llen(2B)][largest][file bytes]
  //   resp: [st(1B)]
  OP_MIG_RECV_SST_DEFER = 33,
  // [sst_copy whole 2026-11-04] src->dst after the src holds st=0 for every OP 33: register EVERY queued file in ONE
  // RegisterExternalFilesInPlace (one VersionEdit, one MANIFEST write), GSN ascending. count = the OP 33 files the src
  // shipped; a mismatch or a register failure deletes every queued file and answers st=1 (nothing registered).
  //   req : [34][count(8B)]
  //   resp: [st(1B)]
  OP_MIG_SST_REGISTER_DEFERRED = 34,
  // Legacy, unversioned general cache-dump stream. Retained only so old senders
  // keep their original opcode and framing; new relink warmup never emits 17.
  OP_MIG_CACHE_DUMP = 17,
  // Versioned relink block-cache warmup. Header after the opcode is
  // [magic(4B)][version(2B)][flags(2B)][max_entry_bytes(8B)], followed by a
  // one-byte receiver ack and then the framed CacheDumper warmup stream.
  // Entries are data-block-only and ordered HIGH -> LOW -> BOTTOM. The
  // destination admits them without overwriting duplicates or displacing
  // equal/higher-priority residents. A bounded background worker owns this
  // transfer; migration never waits for it.
  // [recv ring 2026-10-11] MIG_CACHE_RECV_RING_MB: flag kCacheWarmupWireFlagRecvRing + grant mode 3
  // (the RecvRing block below the RdmaPush constants); never sent with the env unset.
  OP_MIG_CACHE_WARMUP = 20,
  // Independent table-cache warmup stream. Header:
  // [magic(4B)][version(2B)][flags(2B)][max_entry_bytes(8B)]
  // [max_total_bytes(8B)], then a one-byte receiver ack. Each data record is
  // [kind=1][path_len(4B)][file_size(8B)][unique_id_len(1B)]
  // [range_count(4B)][external_path][unique_id]
  // followed by range_count * [offset(8B)][len(4B)][bytes]. The footer is
  // [kind=0][entries_sent(8B)][payload_bytes(8B)][skipped_limit(8B)]. Records
  // carry exact metadata ranges retained by resident source TableReaders,
  // keyed by the relink physical path. The destination validates the complete
  // footer, combines incoming entries with its current residents, and admits
  // capacity winners by its CURRENT LSM levels (L0 first).
  OP_MIG_TABLE_CACHE_WARMUP = 22,
  // [stopgo settle 2026-09-18] read-only "is the dst compacted yet?" probe
  // (coordinator -> dst, MIG_MODE=stopgo + --stopgo_settle=1 only). After the
  // install the coordinator polls this on its dst control conn and delays
  // OP_RESUME until the dst's compaction debt is gone, so the stop window
  // becomes transfer + install + dst compaction drain ("downtime until the
  // destination is fully compacted"). Compaction is REMOTE (procp -> CSA) and
  // keeps running while the shard is paused, which is what makes the drain
  // observable inside the window. It is NOT a foreground op
  // => never gated by the pause (the gate covers PUT/SCAN/GET only) and allowed
  // on any conn.
  //   req : [18]
  //   resp:
  //   [st(1B)][pending_comp_bytes(8B)][running_comp(4B)][running_flush(4B)][l0_files(4B)]
  //         (little-endian raw structs like the other ops; st=0 always — the
  //         values come from
  //          GetIntProperty: estimate-pending-compaction-bytes /
  //          num-running-compactions / num-running-flushes /
  //          num-files-at-level0)
  OP_MIG_SETTLE = 18,
  // [memtable block 2026-09-24] src -> dst, on the export data conn, BEFORE the batch register
  // (OP 12/19/21): the group's memtable slice as ONE sorted block (engine memtable entry encoding,
  // see rocksdb/external_memtable.h), RDMA-WRITTEN into a pinned landing slot the dst pre-registered
  // at startup and installed with DB::InstallExternalMemTable as an immutable memtable (no
  // re-insert, no SST, no HDFS). A decline (no verbs / no pool / busy / oversize / dup seq / bad
  // header) or any later failure makes the SOURCE abort the whole export ('[memtable-block] src:
  // ABORT ...'); there is no SST fallback. Raw little-endian structs like every other op.
  // Transport = flags bit0 Rdma XOR bit1 Tcp (MIG_MEMTABLE_TRANSPORT=rdma|tcp at the src, default
  // rdma; 2026-09-24 T6). SAME block, SAME header fields, SAME done/ack/OP 24 for both.
  //   src -> dst: [23][version u16=1][flags u16 (bit0 Rdma | bit1 Tcp, exactly one; bit2 Verify)]
  //               [src_port u16][lo u64][hi u64][smallest u64][largest u64][count u64][data_size u64]
  //               [offsets_bytes u64 = 4*count][crc32c u32 (over data; 0 unless Verify)]
  //               (= kMemTableBlockHdrBytes after the opcode), then ONLY under Rdma:
  //               [RdmaEndpoint src 40 B]   (the src endpoint rides the header so the dst can move
  //               its RC QP to RTS BEFORE replying)
  //   dst -> src (Rdma): [status u8][RdmaEndpoint dst 40 B][data_addr u64][data_rkey u32][offsets_addr u64]
  //               (kMemTableBlockReplyBytes; zeros after a non-zero status: 1 bad header, 2 no
  //               verbs/pool, 3 pool busy, 4 oversize, 5 rdma setup, 6 dup seq). dst QP remote_write=true.
  //   dst -> src (Tcp):  [status u8] only (kMemTableBlockTcpReplyBytes; same status values, 5 never)
  //   src (Rdma): Connect(dst ep), WRITE data in 64 MiB pieces to data_addr then the offsets to
  //        offsets_addr (window 64, completions polled), then
  //   src (Tcp):  stream data (64 MiB write()s) then the offsets over THIS conn; the dst reads them
  //        straight into its landing slot (pool slot, or a 2 MiB-aligned malloc when it has no pool:
  //        tcp works on a CN without verbs), then
  //   src -> dst: [done u8 (0 = every WRITE completed)][write_secs f64]          (kMemTableBlockDoneBytes)
  //   dst: closes its QP (Rdma), validates the offsets (+ CRC when Verify), installs the block, then
  //   dst -> src: [st u8 (0 = installed)][memtable_id u64 (reserved, 0)][install_secs f64]
  //               (kMemTableBlockAckBytes)
  // Dup seq (T3): the dst keeps a process-lifetime set of the {smallest} it admitted; a header whose
  // smallest is already there is declined with 6 (two blocks at one seqno would put two external-shape
  // L0 files at the same seqno and fail the engine's L0 order check at the second flush).
  OP_MIG_MEMTABLE_BLOCK = 23,
  // [memtable block 2026-09-24] dst -> src on a FRESH conn to src_port on the export conn's peer
  // IP, sent from the installed block's release callback (= after the dst flushed the block to L0
  // and the last reader let go of it). The src then frees its staging slot (until then, or until
  // MIG_MEMTABLE_FLUSH_TIMEOUT_S, it keeps the slot as the block's second copy).
  //   req : [24][lo u64][hi u64][smallest u64][l0_file_number u64 (0 = unknown)][flush_secs f64]
  //         (kMemTableFlushedBytes after the opcode)
  //   resp: [st u8 (0 = pending entry found (+ staging slot released under rdma), 1 = unknown
  //         block: already reaped, or never registered)]
  OP_MIG_MEMTABLE_FLUSHED = 24,
  // [copy rdma 2026-09-24] src -> dst on the export DATA conn (ConnectToShard, no timeouts, like ops
  // 7/16): the RDMA form of the copy-based baselines (key iteration OP 7, SST shipping OP 16). Sent
  // ONCE per export before any 26/27, only by a src running MIG_COPY_TRANSPORT=rdma. The src endpoint
  // rides the request so the dst moves its RC QP to RTS BEFORE replying (a WRITE to a responder still
  // in INIT is dropped silently). The dst grants its whole pinned landing ring (registered once at
  // startup with REMOTE_WRITE) for this connection: ONE session per process at a time (a second
  // concurrent export gets BUSY and the src ABORTs -- there is no tcp fallback; the SOURCE side holds
  // the mirror-image lease on its pinned staging, fix F1 2026-09-24: a second concurrent export on
  // one CN fails with '[copy-rdma] src: ABORT source staging busy' before sending OP 25). The
  // request read / reply write are bounded by MIG_COPY_RDMA_IO_TIMEOUT_S (fix F3). Ring + QP are released
  // when the conn closes; the QP is closed BEFORE the ring is released so a late WRITE hits a dead QP,
  // never memory another session reuses. Slot i of a ring = base + i*slot_bytes.
  //   req : [25][version u16=1][flags u16: bit0 SST ring, bit1 KV ring, bit2 Verify][RdmaEndpoint src 40 B]
  //   resp: [status u8][RdmaEndpoint dst 40 B][rkey u32]
  //         [sst_slots u16][sst_slot_bytes u32][sst_base u64][kv_slots u16][kv_slot_bytes u32][kv_base u64]
  //         (kCopyRdmaOpenReplyBytes = 73; status 0 OK | 1 BAD_HEADER | 2 NO_RING (dst not rdma / built
  //         without verbs / no ring) | 3 BUSY | 4 RDMA_SETUP; zeros after a non-zero status; on any
  //         non-zero status the dst drops the conn)
  OP_MIG_COPY_RDMA_OPEN = 25,
  // [copy rdma 2026-09-24] RDMA form of OP_MIG_RECV_SST_DIRECT (16): 16's header fields minus the file
  // bytes, plus the piece geometry. The file goes over as npieces one-sided WRITEs of piece_bytes (the
  // last one shorter) into SST ring slots (round-robin); after the WRITE of piece k COMPLETES at the src
  // it sends piece k's frame; the dst appends that slot to the HDFS file (NewWritableFile once, Append
  // per piece, Close after the last = the same one-write install as 16) and answers a 1 B credit.
  // Credits are implicit and ordered (exactly one pst per frame, same socket); the src blocks on a
  // credit only when every un-credited piece already has its frame on the wire, so the exchange is
  // deadlock-free. After the last credit today's per-file [st u8] (0 = closed + registered).
  // [fixes 2026-09-24] requires the session's SST flag (else the dst ABORTs); the Verify crc is the
  // crc of the staged bytes taken BEFORE the WRITE was posted; every read/write of this exchange is
  // bounded by MIG_COPY_RDMA_IO_TIMEOUT_S on both sides (a timeout = the session is torn down); on
  // any dst failure (Append/Close/crc/register) the dst answers [pst=1][st=1] best effort, deletes
  // the closed file and drops the conn -- a register failure installs nothing.
  //   req : [26][flen u64][level i32][gsn u64][slen u16][smallest][llen u16][largest]
  //         [piece_bytes u32][npieces u32]
  //         then npieces x [slot u16][len u32] (+[crc32c u32] when the session was opened with Verify)
  //   resp: npieces x [pst u8 (0 = appended, slot free; else the src ABORTs)]   then   [st u8]
  OP_MIG_RECV_SST_RDMA = 26,
  // [copy rdma 2026-09-24] RDMA form of OP_MIG_RECV_KV (7): the same batch bytes as 7's payload
  // (N x {key u64, vlen u32, value}) landed by ONE WRITE in a KV ring slot (round-robin), one frame per
  // batch, one credit per batch; end = slot 0xFFFF / plen 0 (same frame size, no credit); then today's
  // final [st u8]. [fixes 2026-09-24] requires the session's KV flag; every Put's Status is checked
  // (the shared OP 7 / OP 27 decoder MigApplyKvBatch): the first rejected Put or malformed record
  // stops the stream with [pst=1][st=1] best effort and the conn dropped; a batch counts only once
  // every Put returned ok; the decoder must end at exactly plen. Reads/writes bounded as for OP 26.
  //   req : [27][lo u64][hi u64][batch_kb u32]  then per batch [slot u16][plen u32] (+[crc32c u32] Verify)
  //         end: [0xFFFF u16][0 u32] (+[0 u32] Verify)
  //   resp: per batch [pst u8]   then   [st u8]
  OP_MIG_RECV_KV_RDMA = 27,
  // [gsn window 2026-09-28] coordinator -> dst, RELINK ONLY, before the redirect arms. Reserves a
  // FRESH window of W seqnos ABOVE the dst's current sequence and returns the relink layout's base
  // inside it (common/gsn_window.h). OP 10 stays byte-identical (SST shipping baselines + its
  // idle-tombstone path); relink no longer sends it.
  //   dst: W = (level0_stop_writes_trigger + max_write_buffer_number) * max(1, l0_bucket_count)
  //            + (num_levels - 1) + 2, read from db->GetOptions() (the DB's effective, sanitized
  //        options); writes ONE WriteBatch of W Delete(EncKey(UINT64_MAX)) (the sentinel key beyond
  //        every key space) with the server's usual WriteOptions -- a write stall WAITS here (a
  //        stalled node takes no more load until it recovers; the wait is logged + migphase row
  //        P0_reserve, it is not migration downtime); first = the batch's sequence after db->Write;
  //        window_lo = first, top = first + W - 1, base = top - 1.
  //   req : [28]
  //   resp: [base u64][window_lo u64]   (16 B; base = 0, window_lo = 0 = FAILED: W out of range,
  //         write error, or a reservation that failed its sanity check -- the coordinator must NOT
  //         arm the redirect and aborts the migration; ownership stays at the source)
  //   The coordinator forwards BOTH values at the end of the relink OP_MIG_EXPORT
  //   ([...][batch_kb(4B)][gsn_base u64][window_lo u64]); the source fails closed if any assigned
  //   GSN would fall below window_lo.
  OP_MIG_GETSEQ_RELINK = 28,
  // Coordinator -> dst: [29][group] -> [st u8]. [own-before-add 2026-10-10] The FIRST wire op
  // of EVERY mechanism -- relink AND the copies (iter/sst/sst_all/sst_merged), live and stopgo:
  // it precedes the stopgo OP_PAUSE of the dst, the relink GSN-window reservation (OP 28) and
  // the router arm, so the dst retains the group before the first group byte can arrive
  // (redirected write, OP 23 block, register batch, catch-up PUT). (Before 2026-10-10 relink
  // never sent it and copies sent it after the arm; the dst's register call schedules LOCAL
  // compactions through the OwnershipFilter, which dropped unowned relinked keys in the
  // register->SETOWN gap.) Group is the same kind/range-or-buckets encoding as EXPORT/SETOWN.
  // RETENTION ONLY: pins incoming keys against compaction without granting read ownership
  // (reads open with OP_MIG_SETOWN add=1 after the export). The pin lives until THIS control
  // connection closes -- after SETOWN on success, or on abort; keep it open throughout export,
  // catch-up and the ownership ack. A second PREPARE on the same connection is rejected (st=1).
  // Exception [own-before-add 2026-10-10]: when the dst may hold the only copy (relink EXPORT reply
  // lost, dst SETOWN(1) unacknowledged after one retry, or [rename fix 2026-10-10] a rename-mode
  // EXPORT answered st=2 = register state unknown) the coordinator keeps this connection open until
  // it exits (pin_hold_abort in userclient/client_main.cc), so the pin can outlive the migration by
  // the remainder of the run. A server-side reader must not assume the pin ends with the migration.
  // [rename fix 2026-10-11] The pin is the server-side ImportGuard of THIS connection: if the
  // connection itself died (the dst closed it, or the coordinator's SETOWN(1) failed because dfd
  // was dead and the retry went out on a fresh conn), the pin is already gone server-side and
  // keeping the coordinator's fd open restores nothing -- only an applied SETOWN(1) retains then.
  // [integrate 2026-10-09] 28 on the 09-25 branch; renumbered because origin/main
  // took 28 for OP_MIG_GETSEQ_RELINK. A server that dispatches 28 first would
  // otherwise treat PREPARE as a GSN-window reservation.
  OP_MIG_PREPARE = 29,
  // ── [ft 2026-11-04] failure-tolerance round 1. Spoken by the separate Migration Module
  //    (userclient/migcoord_main.cc) to the shards; a server built without --ft_mode=1 refuses them (st=1).
  //    PUT reply st=2 (OP_PUT_MOVED) under --ft_mode=1 = "this shard does not own the key" -> the client re-routes.
  OP_MIG_FENCE = 35,            // [35][on(1B)][group] -> [st]   src: on=1 parks the group's PUTs (live cutover), on=0 releases
                                //   them; a released PUT on a range this shard no longer owns is answered st=2 (moved).
  OP_MIG_WAL_SLICE = 36,        // [36][group][seq_lo 8][seq_hi 8][dhl 2][dhost][dport 2] -> [st][keys 8][bytes 8][last_seq 8]
                                //   src: every WAL record of the group with seq_lo <= seq <= seq_hi (DB::GetUpdatesSince,
                                //   last version per key wins) is sent to the dst as an OP_MIG_RECV_KV stream (dst applies
                                //   them as Puts = the live catch-up). seq_hi = 0 -> up to the DB's latest sequence.
  OP_MIG_WAL_REBUILD = 37,      // [37][group][seq_lo 8][seq_hi 8][gsn 8][dhl 2][dhost][dport 2] -> [st][keys 8][bytes 8]
                                //   src: the same records assembled into ONE sorted memtable block stamped gsn and shipped
                                //   with OP_MIG_MEMTABLE_BLOCK (tcp) = the destination's memtable copy rebuilt after its crash.
  OP_MIG_UNDO = 38,             // [38][group][n 4]{[pl 2][path]}*n -> [st][dropped 4][released 4]
                                //   dst: abort before the commit -- unregister the listed relinked files still in its
                                //   MANIFEST, release every listed reference it holds at the Storage-CP, drop the import pin.
  OP_MIG_MEMTABLE_PENDING = 39, // [39][group] -> [st][pending(1B)]   dst: 1 while the group's memtable copy is installed
                                //   but not yet flushed (the Migration Module writes DONE only after 0).
  OP_FT_OWNER = 40,             // [40][key 8] -> [st][owned(1B)]   any shard: does this shard own the key now (audit).
  OP_FT_LIST = 41,              // [41][group] -> [st][n 4]{[pl 2][path]}*n   the live files overlapping the group (undo superset).
};
constexpr uint8_t OP_PUT_MOVED = 2;   // [ft] OP_PUT reply status: not the owner (re-route); 0 = ok, 1 = error

constexpr uint32_t kCacheWarmupWireMagic = 0x50555743U;  // "CWUP" on little-endian peers
// [warmup insert 2026-09-23] 2: the rdma_push grant gained a mode byte (see section below). A peer
// still on version 1 now answers BAD_HEADER (explicit cold handoff) instead of hanging to the
// deadline on the mismatched grant length.
// [push gather 2026-09-23] 3: the rdma_push catalog carries the source's max_sge (u16) after the
// count and the zero-copy grant is mode 2 (runs of same-class slots) -- mode 1 (one address per
// record) is gone. Every transport shares this handshake byte; a version-2 peer answers
// BAD_HEADER = explicit cold handoff (both peers always run the same commit anyway).
// [sst access stats 2026-10-04] 4: spoken ONLY by an rdma_push source running MIG_CACHE_SELECT=file
// (the catalog carries a per-file access table and the mode-0 grant carries the destination's
// accept list, see the RdmaPush section). A destination with select=off keeps requiring 3 for
// every flag shape and answers BAD_HEADER to a 4 (explicit cold handoff, exactly the 2->3 rule); a
// destination with select=file requires 4 for the RdmaPush shape and 3 for every other shape (the
// tcp push, the pull and bulk never carry the table). With select=off the version byte stays 3 and
// every byte on the wire is unchanged.
constexpr uint16_t kCacheWarmupWireVersion = 3;
constexpr uint16_t kCacheWarmupWireVersionSelect = 5;   // [sst access stats 2026-10-04] rdma_push + MIG_CACHE_SELECT=file
                                                        // [2026-10-05] 5: the file records carry WINDOW counters (below)
// [block hit count 2026-10-06] 6: rdma_push + MIG_CACHE_SELECT=block. No file table; instead an
// ACCESS table follows the records: count x {hits u32, age_us u64} (12 B, same order as the
// records) = the block's lookup hits since it entered the source's block cache and its time there
// as of the catalog (age 0 = unknown: inserted before counting was on -> treated as cold). The
// grant carries the accept list exactly as under 5. A mismatched pair answers BAD_HEADER.
constexpr uint16_t kCacheWarmupWireVersionSelectBlock = 6;
constexpr size_t kCacheWarmupRdmaPushAccessRecordBytes = 4 + 8;   // hits u32, age_us u64
// [recency 2026-10-06] 7: rdma_push + MIG_CACHE_SELECT=age. Like 6, but a POOL SUMMARY precedes the
// records -- 3 x {bytes u64, oldest_age_us u64, newest_age_us u64} for HIGH, LOW, BOTTOM (the
// catalog's bytes per class, and the oldest / newest "time since last reference" among them; 0 =
// none) -- and the access table's age is the time since the block's LAST REFERENCE in the source
// cache, not since its insert, AS OF THE SEND (the source shifts every age and the summary by the
// time its stage/pin setup took after the catalog, so the destination's now - age is the real last
// reference). The destination merges the records into its own LRU order (a block is taken iff it
// would survive there: entries referenced before it, oldest first, give way) and answers the
// accept list exactly as under 5 / 6; it then admits each cache shard's blocks in the order it
// planned them, since under the recency rule a shard's outcome depends on that order.
constexpr uint16_t kCacheWarmupWireVersionSelectAge = 7;
constexpr size_t kCacheWarmupRdmaPushPoolSummaryBytes = 3 * (8 + 8 + 8);
constexpr uint16_t kCacheWarmupWireFlagPriority = 1U << 0;
// [rdma pull 2026-09-23] OP_MIG_CACHE_WARMUP with this flag ORed in switches the SAME opcode from
// the source-driven TCP push to a DESTINATION-driven one-sided RDMA READ pull (MIG_CACHE_TRANSPORT=
// rdma on both peers). Why a second transport at all: the push costs ~15 us of CPU per 4 KiB block
// on BOTH nodes (lookup/lease/copy/CRC/send + decode/insert) and tops out at 200-270 MB/s on the
// 100 GbE CN-CN link (2% utilisation) -- and the source is the node that is already overloaded.
// ib_read_bw between the two CNs does 4 KiB RDMA READ at 10.5 GB/s (2.7 M reads/s, one RC QP, 16
// outstanding) and 10.57 GB/s through an implicit-ODP region, so the pull moves the per-block work
// to the destination's NIC and leaves the source with a catalog and a lease. Version stays 1: a
// peer that does not understand the flag answers CACHE_WARMUP_ACK_BAD_HEADER (flags != Priority)
// and the pair simply runs cold, never crashes. Wire after the one-byte ack, same TCP connection,
// raw little-endian structs like every other op here:
//   src -> dst: [RdmaEndpoint src][count u32][payload_bytes u64]
//               [count x {key 16B, priority u8, len u32, addr u64}]   (29 B records, packed)
//   dst -> src: [RdmaEndpoint dst]  (qpn == 0 => the destination declined; the source must not
//                                    Connect and will read the failure ack next)
//   (both Connect)
//   src -> dst: [ready u8]  (only when count > 0 and the dst endpoint was non-null: 1 = source QP
//                            is in RTS, post away; 0 = source Connect failed, ack and log. Without
//                            it the first READ can hit a responder still in INIT, which drops it
//                            silently and costs a 67 ms ack-timeout retry -- the whole pull's worth)
//   (dst pulls; the source keeps the catalog leases meanwhile, bounded by MIG_CACHE_TOTAL_TIMEOUT_S)
//   dst -> src: [status u8][received u64][admitted u64][duplicate u64][rejected u64][bytes u64]
//               [secs f64]                                             (49 B)
//   src: Close() the QP/MR FIRST, then Release() the leases (order = the memory-safety argument:
//        a destination still reading after a source timeout must hit a dead QP, not recycled heap).
// RdmaEndpoint itself lives in common/rdma_peer.h (compiled only #ifdef HAVE_IBVERBS).
// [push gather 2026-09-23] The pull stays ONE READ per block: a READ's REMOTE side must be one
// contiguous range and the source's cached blocks are scattered across its arena, so only the
// WRITE direction (rdma_push below) can gather several blocks into one work request.
constexpr uint16_t kCacheWarmupWireFlagRdmaPull = 1U << 1;
constexpr size_t kCacheWarmupRdmaRecordBytes = 16 + 1 + 4 + 8;      // key, priority, len, addr
constexpr size_t kCacheWarmupRdmaAckBytes = 1 + 5 * 8 + 8;          // status, 5 x u64, f64 secs
// [rdma push / bulk 2026-09-23] Two more block-handoff variants for the paper's transport ablation
// (TCP selective push | RDMA selective pull | RDMA selective push | RDMA bulk). Measured 2026-09-23
// with the pull (YCSB-C hotspot 1 KiB, 2 GB cache, three relinks): 99k-140k blocks (393-554 MB)
// moved in 0.75-1.11 s with 0 read failures, of which the wire needs ~0.05 s -- the rest is the
// destination's per-block Block construction + InsertForCacheWarmup (~7.5 us/block, one thread).
// The TCP push moved the same blocks in 1.7-2.8 s at ~15 us CPU/block on BOTH nodes. The two
// variants below isolate (a) which side drives the NIC and (b) whether selecting at the source
// (a catalog + leases) is worth anything over shipping the whole region and filtering at the
// destination.
//
// RdmaPush (MIG_CACHE_TRANSPORT=rdma_push on both peers): SOURCE-driven one-sided RDMA WRITE. The
// source still selects (same catalog + arena filter as the pull) but pushes the payloads itself
// into memory the destination registered for REMOTE_WRITE; the destination admits once the source
// says it is done. Same OP 20 connection after the one-byte ack:
//   src -> dst: [RdmaEndpoint src][count u32][src_max_sge u16][payload_bytes u64]
//               [count x {key 16B, priority u8, len u32, off u64}]   (29 B records, packed)
//               [push gather 2026-09-23] records are SORTED by (arena class of len ascending,
//               then priority HIGH first) so that same-class records are consecutive; src_max_sge
//               = the gather width the source's QP can post = min(its device's
//               ibv_device_attr.max_sge, its MIG_WARMUP_GATHER_MAX).
//               off = byte offset of the block inside a mode-0 receive region; assigned
//               sequentially by the source BEFORE the sort, 64 B aligned, so region_len =
//               max(off + len) (order-independent). Unused under mode 2.
//   dst -> src: [RdmaEndpoint dst][mode u8] then
//               mode 0: [region_addr u64][region_rkey u32]   (one receive region; the source
//                       WRITEs block i to region_addr + off_i, one WRITE per block -- region
//                       offsets are dense, not class-aligned, so gather does not apply.
//                       region_addr == 0 => declined (limits / verbs setup / no run at all), the
//                       source must not Connect and reads the failure ack next. This is the
//                       destination's MIG_WARMUP_ZERO_COPY=0 path.)
//               mode 2: [nruns u32][run_max u16][nruns x {count u16, cls u32, addr u64}]
//                       (zero copy, MIG_WARMUP_ZERO_COPY=1, the default; [push gather
//                       2026-09-23], replaces the per-record mode 1). Runs are formed by walking
//                       the sorted records in order: a run = up to run_max consecutive records of
//                       the same class cls (= PinnedArena::ClassBytes(len), computed from the
//                       record's len on BOTH sides; run_max = min(MIG_WARMUP_GATHER_MAX, src
//                       max_sge, dst max_sge), further bounded per class by slots-per-chunk), for
//                       which the destination allocated count CONSECUTIVE arena slots
//                       (AllocateRun; slot k = addr + k*cls, the block's final home). A record
//                       whose class is 0 (above the max class) or that fails validation is its
//                       own run of count 1 with addr 0; addr 0 on any run = skipped, both sides
//                       count its records as no_slot. Sum of counts == the catalog's count; every
//                       count >= 1; nruns <= count. rkey = RdmaEndpoint.rkey = the destination's
//                       arena MR, registered REMOTE_WRITE under rdma_push.
//               mode 3: [recv ring 2026-10-11] the bounded receive ring (MIG_CACHE_RECV_RING_MB on
//                       both peers, flag RecvRing): see the RecvRing block below.
//               The destination Connects BEFORE sending this, so its QP is already RTS when the
//               first WRITE arrives (a WRITE to a responder still in INIT is dropped silently and
//               costs the requester a 67 ms ack-timeout retry).
//   [sst access stats 2026-10-04] MIG_CACHE_SELECT=file on both peers (version 4; rdma_push with
//   MIG_CACHE_PUSH_SRC=stage|pin, i.e. grant mode 0 only). Why: with a full destination cache
//   43-51 % of the pushed blocks were rejected at admission (fullcache_1003) and the BOTTOM rejects
//   alone walked the LRU for 2.7-4.3 s; the destination now chooses BEFORE the bytes move, per
//   source FILE, by comparing hit rates per resident byte (the only unit both nodes share).
//   src -> dst: [RdmaEndpoint src][count u32][src_max_sge u16][payload_bytes u64]
//               [nfiles u32][nfiles x {prefix 8B, fg_hits u64, fg_misses u64, age_micros u64,
//                                      resident_bytes u64}]            (40 B file records, packed)
//               [count x {key 16B, priority u8, len u32, off u64}]   (the 29 B records, as above)
//               One file record per relinked file (the catalog's prefix filter -- so the
//               destination can exclude exactly these just-relinked files from its own density);
//               prefix = bytes [0,8) of every block-cache key of the file; fg_hits / fg_misses =
//               the source TableReader's foreground data-block cache hits / misses OBSERVED OVER
//               THE SOURCE'S WINDOW (version 5: the source's last block-cache turnover, the same
//               kind of window the destination measures its own density over; a reader younger
//               than the window is counted since its open with the lookup that opened it
//               excluded), and age_micros = that window, both as of the snapshot the source takes
//               in ExportRelink BEFORE its src drop (after the drop the files go obsolete and
//               their readers are evicted); age_micros == 0 => no open reader at the source then
//               (hits = misses = 0 too: the destination treats the file as cold);
//               resident_bytes = sum of len over this catalog's records of the file.
//   dst -> src: [RdmaEndpoint dst][mode u8 = 0][region_addr u64][region_rkey u32]
//               [n_accept u32][n_accept x u32 record index]
//               The records the destination will take, in its EMISSION ORDER = admission order:
//               every HIGH record of the eligible files (files by hit density descending, catalog
//               order inside a file), then every other record in the same file order
//               (WarmupInserter::RunPhased admits HIGH first). The region covers EXACTLY
//               sum(len over accepted) bytes and accepted record k lands at the dense offset
//               off[k] = sum(len of accepted 0..k-1): push_src_plan::DenseOffsetsForAccepted, run
//               by BOTH sides over the same list (the record's own `off` field is ignored under
//               select=file). n_accept == 0 => nothing worth sending OR a decline: region_addr /
//               rkey are 0, the source neither Connects nor sends a done message and reads the
//               49 B ack next (status 0, received 0 = nothing accepted; status 1 = declined).
//               n_accept > 0 with region_addr == 0 is a protocol error: the source WRITEs nothing
//               and sends a status-1 done message, the destination admits nothing. The source's done
//               message counts ACCEPTED records (`written` == n_accept on success) and the
//               destination checks it against n_accept, admitting only the accepted records from
//               their dense offsets. Records not accepted are not copied, written or counted as
//               sent (src line: accepted= skipped_by_dst=; dst line: [warmup:select]). Leases are
//               released as before (teardown after the ack); nothing is released per record.
//               A decline after the destination has chosen records (receive region, verbs setup or
//               Connect failure) still carries n_accept 0: an accept list only rides a grant whose
//               region_addr != 0.
//   (src Connects, posts RDMA WRITEs local=block ptr (arena lkey): mode 0 one per block ->
//    region_addr+off; mode 2 ONE gather-WRITE per run (or ceil(count/max_sge) of them): nseg =
//    count, seg_len = cls, remote = addr (segment k lands at addr + k*cls). Reading cls bytes from
//    the source slot stays inside the source's own slot (UsableSize >= ClassBytes(len), class
//    table monotone) and the bytes past len are stale slot bytes the destination ignores (it
//    inserts with the record's len). Window 64 WRs, completions polled.)
//   src -> dst: [status u8][written u64][bytes u64][secs f64]        (25 B; status 0 = all
//               `count` (mode 0) / `count - no_slot` (mode 2) blocks written, a gather WR
//               completion counting as its nseg blocks; anything else = partially written and the
//               destination admits NOTHING: it frees every run / ignores the region)
//   dst: mode 0: every record becomes a copy-mode WarmupInserter item (region+off, len); mode 2:
//        every slot of every granted run becomes an owned item (InsertWarmupDataBlockOwned, no
//        copy). The inserter admits in two phases (HIGH, then LOW+BOTTOM under
//        MIG_WARMUP_BOTTOM_BUDGET_MS) on several threads and the dst line carries an insert(...)
//        token; then
//   dst -> src: [status u8][received u64][admitted u64][duplicate u64][rejected u64][bytes u64]
//               [secs f64]                                             (the same 49 B ack as the pull)
//   src: Close() the QP, then Release() the leases (the leases only pin the SOURCE's payloads
//        while the WRITEs read them; the destination owns its region outright).
//
// RdmaBulk (MIG_CACHE_RDMA_MODE=bulk, only ORed together with RdmaPull, transport rdma on both
// peers): the destination reads the source's WHOLE pinned arena with a handful of large
// contiguous READs and filters locally. The catalog is sent exactly as in the pull (it is the
// filter), plus the region right after the endpoint:
//   src -> dst: [RdmaEndpoint src][region_base u64][region_len u64][count u32][payload_bytes u64]
//               [count x {key 16B, priority u8, len u32, addr u64}]
//   dst -> src: [RdmaEndpoint dst]     (qpn == 0 => declined: region_len above the destination's
//                                       bound, or the staging allocation/registration failed)
//   src -> dst: [ready u8]             (as in the pull)
//   (dst READs [region_base, region_base+region_len) into a staging buffer in 64 MiB pieces,
//    8 outstanding, then inserts every cataloged block from staging at addr - region_base,
//    skipping records outside the region)
//   dst -> src: the 49 B ack, bytes = region_len actually read (not the catalog's payload)
// Bound: the destination refuses (declines + ack status 1) a region_len above
// MIG_BLOCK_CACHE_MAX_TOTAL_MB x 4 or one it cannot allocate/register.
constexpr uint16_t kCacheWarmupWireFlagRdmaPush = 1U << 2;
constexpr uint16_t kCacheWarmupWireFlagRdmaBulk = 1U << 3;
constexpr size_t kCacheWarmupRdmaPushRecordBytes = 16 + 1 + 4 + 8;  // key, priority, len, off
constexpr size_t kCacheWarmupRdmaPushRegionBytes = 8 + 4;           // grant mode 0 tuple: region_addr u64, region_rkey u32
                                                                    // (preceded on the wire by the mode u8 since 2026-09-23)
constexpr uint8_t kCacheWarmupRdmaPushGrantRegion = 0;              // grant mode byte: receive region
constexpr uint8_t kCacheWarmupRdmaPushGrantRuns = 2;                // grant mode byte: [push gather 2026-09-23] slot runs
constexpr size_t kCacheWarmupRdmaPushRunBytes = 2 + 4 + 8;          // grant mode 2 tuple: count u16, cls u32, addr u64
constexpr size_t kCacheWarmupRdmaPushDoneBytes = 1 + 8 + 8 + 8;     // status, written, bytes, f64 secs
constexpr size_t kCacheWarmupRdmaPushFileRecordBytes = 8 + 8 + 8 + 8 + 8;  // [sst access stats 2026-10-04] v5 file record:
                                                                           // prefix 8B, fg_hits, fg_misses, age_micros, resident_bytes
constexpr size_t kCacheWarmupRdmaPushAcceptIndexBytes = 4;                  // [sst access stats 2026-10-04] v5 grant: one accepted record index (u32)
constexpr size_t kCacheWarmupRdmaBulkRegionBytes = 8 + 8;           // region_base u64, region_len u64
constexpr size_t kCacheWarmupRdmaPushOffsetAlign = 64;
// [recv ring 2026-10-11] RdmaPush into a bounded RING (MIG_CACHE_RECV_RING_MB=N on BOTH peers; rdma_push
// with MIG_CACHE_PUSH_SRC=stage|pin only, i.e. the grant-mode-0 sources). Why: the mode-0 receive region
// must hold the whole accepted payload, so it is pinned at min(cache, MIG_BLOCK_CACHE_MAX_TOTAL_MB) on
// every CN -- and node 54's 7.8 GiB hard memlock (recv region + memtable pool slot + 256 MiB staging +
// 256 MiB reserve) caps that at ~4 GiB, while a larger catalog is truncated at the SOURCE in hash-bucket
// order (not hotness order), which biases a comparison of selection policies. The ring is N MiB =
// N/64 slots of one 64 MiB piece (kCopyRdmaPieceBytes == the stage piece) and the payload streams
// through it with per-piece credits, so the catalog ceiling no longer has to fit pinned memory.
// Negotiation: a ring-mode source ORs kCacheWarmupWireFlagRecvRing into the OP 20 flags (version
// unchanged: 3, or the select version); a ring-mode destination accepts the rdma_push shape ONLY with
// the flag and a non-ring destination never accepts it, so a mismatched pair answers BAD_HEADER =
// explicit cold handoff in both directions. With the env unset nothing below is ever sent. After the
// catalog (unchanged):
//   dst -> src: [RdmaEndpoint dst][mode u8 = 3][region_addr u64][region_rkey u32][region_len u64]
//               [slot_bytes u32][slots u32]   (+ under select: [n_accept u32][n_accept x u32] exactly as
//               mode 0). region_len = slots x slot_bytes; slot_bytes must equal the source's piece
//               (64 MiB). region_addr == 0 = declined / nothing to send, same meaning as mode 0 (the tuple
//               is all zeros then; no ring message follows, the 49 B ack does).
//   src: cuts the SEND POSITIONS (records in catalog order, or the accept list under select) into
//        pieces with push_src_plan::PlanStagePieces(max_span = slot_bytes): whole records only, a record
//        never straddles a piece (the piece just ends short), dense offsets inside the piece = the
//        positions' dense offsets minus the piece's first. Piece k is WRITTEN (stage: one WRITE from a
//        staging slot; pin: gather-WRITEs from the pinned heap spans) to region_addr + (k % slots) *
//        slot_bytes, and for k >= slots only after the credit of piece k - slots arrived.
//   src -> dst, once every WRITE of piece k has COMPLETED at the source (pieces in order):
//               [kind u8 = 1][piece u32][bytes u32][first u32][last u32]      ("piece ready")
//               bytes = the piece's byte length, [first, last) = its send positions.
//   dst -> src, after the piece's records went through the inserter (every copy out of the slot done):
//               [status u8][piece u32]   (credit; status 0 = slot free. Status 1 = the destination
//               refused the stream (malformed ready): no further credit follows, the source stops,
//               sends its done (status 1) and reads the ack.)
//   The source blocks on a credit only when the ready of that very piece is already on the wire, and
//   unread credits / readies never exceed `slots` messages, so neither side can block the other.
//   src -> dst at the end (also after a failure, as in mode 0):
//               [kind u8 = 0][status u8][written u64][bytes u64][secs f64][credit_wait_secs f64]
//               (the mode-0 done message + the source's total credit wait)
//   dst -> src: the credits still owed (one per announced piece), then the 49 B ack.
constexpr uint16_t kCacheWarmupWireFlagRecvRing = 1U << 4;
constexpr uint8_t kCacheWarmupRdmaPushGrantRing = 3;                // grant mode byte: [recv ring] ring
constexpr size_t kCacheWarmupRdmaPushRingGrantBytes = 8 + 4 + 8 + 4 + 4;   // addr, rkey, len, slot_bytes, slots
constexpr uint8_t kCacheWarmupRdmaPushRingMsgDone = 0;              // ring message kind: done
constexpr uint8_t kCacheWarmupRdmaPushRingMsgReady = 1;             // ring message kind: piece ready
constexpr size_t kCacheWarmupRdmaPushRingReadyBytes = 4 + 4 + 4 + 4;       // piece, bytes, first, last (after kind)
constexpr size_t kCacheWarmupRdmaPushRingDoneBytes = kCacheWarmupRdmaPushDoneBytes + 8;   // + credit_wait f64 (after kind)
constexpr size_t kCacheWarmupRdmaPushRingCreditBytes = 1 + 4;               // status u8, piece u32
#ifdef MIGAGENT_LIB
// [migagent select 2026-10-25] The library's tcp SELECT stream (MIG_CACHE_SELECT=file|block inside a host,
// which has no RDMA plane). OP 20 flags = Priority | TcpSelect, version 5 (file) / 6 (block) as on rdma_push;
// a destination that is not select=file|block (or not the library) answers BAD_HEADER = cold hand-off.
// Same catalog record (kCacheWarmupRdmaPushRecordBytes; the u64 field is the record's dense offset, unused)
// and the same file / access table as versions 5 / 6; only the carrier differs (the socket, no region):
//   src -> dst: [count u32][payload_bytes u64]  (file: [nfiles u32][nfiles x 40 B])  [count x 29 B records]
//               (block: [count x 12 B access records])
//   dst -> src: [status u8][n_accept u32][n_accept x u32 record index]   (emission order: HIGH pass first;
//               status 1 = declined, n_accept 0)
//   src -> dst: the accepted records' payloads back to back in accept-list order (len from the record)
//   dst -> src: the 49 B ack (kCacheWarmupRdmaAckBytes: status, received, admitted, duplicate, rejected,
//               bytes, secs) after the admission.
constexpr uint16_t kCacheWarmupWireFlagTcpSelect = 1U << 5;
#endif
constexpr uint32_t kTableCacheWarmupWireMagic = 0x55574354U;  // "TCWU" on little-endian peers
constexpr uint16_t kTableCacheWarmupWireVersion = 2;
// [sst access stats 2026-10-04] 3 (now 4): spoken ONLY when both peers run MIG_CACHE_SELECT=file.
// Every entry record gains the source's foreground counters of its file right after range_count:
//   [kind u8 = 1][path_len u32][file_size u64][uid_len u8][range_count u32]
//   [fg_hits u64][fg_misses u64][age_micros u64][path][uid][ranges...]
// [2026-10-05] 4: the counters are the lookups observed over the SOURCE'S WINDOW (its last
// block-cache turnover; a reader younger than that is counted since its open with the lookup that
// opened it excluded) and age_micros is that window (all 0 = no open reader then). The destination
// turns them into lookups per second per reader slot -- the Jeffreys posterior mean
// (hits + misses + 0.5) / age -- rates its own resident readers over ITS window the same way
// (SetResidentReaderRatesForWarmup) and DBImpl::InstallExternalTableCacheEntries ranks reader slots
// by that rate instead of by level: a shard with room admits every incoming reader, a full shard
// replaces only resident readers slower than the incoming one (slowest first), residents win ties.
// A version mismatch answers BAD_HEADER (explicit cold hand-off); with select=off the stream stays
// at version 2, byte-identical.
constexpr uint16_t kTableCacheWarmupWireVersionSelect = 4;
// version 4 handshake flags: bit 0 = the per-entry source counters are valid (the source's pre-drop
// snapshot was taken); without it the destination ignores them and keeps the level policy.
constexpr uint16_t kTableCacheWarmupFlagCountersValid = 1U << 0;
constexpr uint16_t kRelinkRegisterWireVersion = 1;
constexpr uint16_t kRelinkRegisterWireFlagTableStats = 1U << 0;
// [rename 2026-10-10] additive flag bit (version stays 1): the dst renames every record's path
// into its own DB dir and registers it without external_path / NotifyLink (see OP 21's note).
constexpr uint16_t kRelinkRegisterWireFlagRename = 1U << 1;
// [memtable block 2026-09-24] OP_MIG_MEMTABLE_BLOCK / OP_MIG_MEMTABLE_FLUSHED framing (see the opcode
// note). wire.h stays free of rdma_peer.h: the two RdmaEndpoints are memcpy'd as 40 raw bytes on
// both sides exactly as OP 20's rdma push does (static_assert(sizeof(RdmaEndpoint) == 40) guards it).
constexpr uint16_t kMemTableBlockWireVersion = 1;
constexpr uint16_t kMemTableBlockWireFlagRdma = 1U << 0;    // transport: RDMA WRITE into the dst pool slot
constexpr uint16_t kMemTableBlockWireFlagTcp = 1U << 1;     // transport: streamed over the export conn (T6)
constexpr uint16_t kMemTableBlockWireFlagVerify = 1U << 2;  // crc32c over data carried + checked
constexpr size_t kMemTableBlockEndpointBytes = 40;           // sizeof(rdma::RdmaEndpoint)
constexpr size_t kMemTableBlockHdrBytes = 2 + 2 + 2 + 8 * 7 + 4;   // + the 40 B src endpoint (Rdma only)
constexpr size_t kMemTableBlockReplyBytes = 1 + kMemTableBlockEndpointBytes + 8 + 4 + 8;   // Rdma reply
constexpr size_t kMemTableBlockTcpReplyBytes = 1;                                          // Tcp reply
constexpr size_t kMemTableBlockDoneBytes = 1 + 8;
constexpr size_t kMemTableBlockAckBytes = 1 + 8 + 8;
constexpr size_t kMemTableFlushedBytes = 8 * 4 + 8;
constexpr uint64_t kMemTableBlockMaxDataBytes = (1ull << 32) - 1;  // engine: data_size < 4 GiB
enum : uint8_t {
  MEMTABLE_BLOCK_OK = 0,
  MEMTABLE_BLOCK_BAD_HEADER = 1,
  MEMTABLE_BLOCK_NO_POOL = 2,     // dst built without verbs, or its landing pool is absent
  MEMTABLE_BLOCK_BUSY = 3,        // every landing slot is pending a flush
  MEMTABLE_BLOCK_OVERSIZE = 4,    // block does not fit one slot (raise MIG_MEMTABLE_POOL_MB)
  MEMTABLE_BLOCK_RDMA_SETUP = 5,  // dst peer Open/CreateQp/Connect failed
  MEMTABLE_BLOCK_DUP_SEQ = 6,     // [T3 2026-09-24] a block with this smallest seqno was already admitted here
};
// [copy rdma 2026-09-24] OP 25/26/27 framing (see the opcode notes). RdmaEndpoint memcpy'd as 40 raw
// bytes like OP 23; the piece size equals kRdmaBulkPieceBytes (server_main.cc static_asserts it).
constexpr uint16_t kCopyRdmaWireVersion = 1;
constexpr uint16_t kCopyRdmaFlagSst = 1U << 0;      // the session uses the SST ring (OP 26)
constexpr uint16_t kCopyRdmaFlagKv = 1U << 1;       // the session uses the KV ring (OP 27)
constexpr uint16_t kCopyRdmaFlagVerify = 1U << 2;   // crc32c per piece/batch rides in every frame
constexpr size_t kCopyRdmaEndpointBytes = 40;                                   // sizeof(rdma::RdmaEndpoint)
constexpr size_t kCopyRdmaOpenReqBytes = 2 + 2 + kCopyRdmaEndpointBytes;         // after the opcode (44)
constexpr size_t kCopyRdmaOpenReplyBytes = 1 + kCopyRdmaEndpointBytes + 4 + (2 + 4 + 8) + (2 + 4 + 8);  // 73
constexpr size_t kCopyRdmaFrameBytes = 2 + 4;                                     // [slot u16][len u32]
constexpr size_t kCopyRdmaFrameVerifyBytes = kCopyRdmaFrameBytes + 4;             // + [crc32c u32]
constexpr uint32_t kCopyRdmaPieceBytes = 64U << 20;                               // SST slot == piece
constexpr uint16_t kCopyRdmaEndSlot = 0xFFFF;                                     // OP 27 end frame
enum : uint8_t {
  COPY_RDMA_OK = 0,
  COPY_RDMA_BAD_HEADER = 1,
  COPY_RDMA_NO_RING = 2,     // dst not MIG_COPY_TRANSPORT=rdma, built without verbs, or no ring
  COPY_RDMA_BUSY = 3,        // another export holds this dst's ring
  COPY_RDMA_RDMA_SETUP = 4,  // dst peer Open/CreateQp/Connect failed
};
enum : uint8_t {
  CACHE_WARMUP_ACK_OK = 0,
  CACHE_WARMUP_ACK_BAD_HEADER = 1,
  CACHE_WARMUP_ACK_BUSY = 2,
};

// transfer mechanism byte carried by OP_MIG_EXPORT
//   ITER/SST = baselines (G1-G4) ; RELINK = G5 proposal (0-byte MANIFEST relink + GSN)
//   SST_ALL  = G6 "dumb sst": ship EACH overlapping SST's [lo,hi) portion as a SEPARATE file,
//             one-by-one, no merge/dedup (vs SST which scans the merged view into ONE clean SST).
// [write-once shipping 2026-08-19] the redundant-I/O-free shipping family. Both build chunks in a
// MemEnv (RAM — no src HDFS write, no readback) and install at dst with exactly ONE storage write
// + RegisterExternalFilesInPlace (no temp+ingest copy). Data touches storage exactly once.
//   SST_MERGED = ONE merged snapshot scan (dedup'd) cut into KEY-DISJOINT chunks of
//                <= mig_buffer_mb each (0 = unlimited = a single chunk, the write-once XFER_SST).
//                Disjoint chunks => no cross-chunk version order => ALL share gsn_base.
//   SST_ALL_1W = per-original-file slices like SST_ALL (no merge, duplicates travel) but
//                write-once installed; version order kept via INCREASING GSNs (oldest lowest),
//                registered at L0 (slices overlap each other, only L0 allows that).
// The client maps transfer=sst_all to SST_ALL_1W now; the old copy-based path stays reachable as
// transfer=sst_all_legacy (=XFER_SST_ALL) so published G6 numbers remain reproducible.
// [sst_copy 2026-10-12] SST_COPY = copy-and-register SST shipping (harness G8): every live SST overlapping
//   [lo,hi) is streamed BYTE-FOR-BYTE (same OP 16 wire as the write-once family) and registered at the dst at
//   its ORIGINAL level with relink's GSN layout (gsn_window.h; window self-provisioned with OP 28 on the data
//   conn) = the rename-mode relink baseline (mv-OMG) with the hdfsRename replaced by a copy. Only the memtable
//   tier, a straddling L0 set (rename mode's copy-extract) and a straddling L1+ boundary file (aligned=0 cells)
//   are re-encoded as [lo,hi) slices. tcp only (no OP 25/26 form). sst_all stays "snapshot-slice shipping".
enum : uint8_t { XFER_ITER = 0, XFER_SST = 1, XFER_RELINK = 2, XFER_SST_ALL = 3,
                 XFER_SST_MERGED = 4, XFER_SST_ALL_1W = 5, XFER_SST_COPY = 6,
                 // [double-read copies 2026-10-30] sst_copy whose EXPORT request carries [gsn_base(8B)][window_lo(8B)] after
                 // batch_kb exactly like relink's: the coordinator reserved the GSN window at the dst BEFORE the arm
                 // (OP 28/32), so every post-arm write at the dst sits above the window and the copied files (inside it)
                 // can never shadow one. The server runs ExportSstCopy with that window instead of reserving its own.
                 XFER_SST_COPY_DR = 7 };

// blocking full read/write (handle partial transfers). false on EOF/error.
inline bool ReadN(int fd, void* buf, size_t n) {
  char* p = static_cast<char*>(buf);
  size_t got = 0;
  while (got < n) {
    ssize_t r = ::read(fd, p + got, n - got);
    if (r <= 0) return false;
    got += (size_t)r;
  }
  return true;
}
inline bool WriteN(int fd, const void* buf, size_t n) {
  const char* p = static_cast<const char*>(buf);
  size_t put = 0;
  while (put < n) {
    ssize_t r = ::write(fd, p + put, n - put);
    if (r <= 0) return false;
    put += (size_t)r;
  }
  return true;
}
// gathered write: one syscall for header+payload instead of N WriteN calls. With TCP_NODELAY each
// separate write() can emit its own packet (the GET response was 3 writes = up to 3 packets +
// 3 syscalls + 3 DMA-map/unmap rounds); writev coalesces them. Mutates iov in place on partials.
inline bool WritevN(int fd, struct iovec* iov, int cnt) {
  while (cnt > 0) {
    ssize_t r = ::writev(fd, iov, cnt);
    if (r <= 0) return false;
    size_t n = (size_t)r;
    while (n > 0 && cnt > 0) {
      if (n >= iov[0].iov_len) { n -= iov[0].iov_len; ++iov; --cnt; }
      else { iov[0].iov_base = (char*)iov[0].iov_base + n; iov[0].iov_len -= n; n = 0; }
    }
    while (cnt > 0 && iov[0].iov_len == 0) { ++iov; --cnt; }
  }
  return true;
}

}  // namespace keygroup
