// harness/common/rdma_peer.h
//
// Minimal one-sided RDMA READ peer on raw libibverbs (no rdma_cm: node 54 does not ship
// librdmacm, so the endpoint exchange is done by the caller over its own TCP connection).
//
// WHY this exists (measured 2026-09-22/23 between the two CNs, node53 <-> node54, 100 GbE RoCE v2):
//   * the source-driven TCP block-cache handoff costs ~15 us of CPU per 4 KiB block on BOTH nodes
//     (lookup/lease/copy/CRC/send + decode/insert) and tops out at 200-270 MB/s, i.e. ~2% of the link,
//     while the SOURCE is the node that is overloaded (that is why the shard is moving);
//   * ib_read_bw with ONE RC QP and 16 outstanding 4 KiB READs reaches 10.5 GB/s (2.7 M reads/s),
//     10.57 GB/s with an on-demand-paging (ODP) memory region, 11.7 GB/s at 1 MiB.
// So the destination pulls the cached block payloads straight out of the source's memory with RDMA
// READ. The source only catalogs {addr,len} and holds leases; it never copies, checksums or sends a
// byte.
//
// Design points that the rest of the driver relies on:
//   * DEFAULT (2026-09-23, "arena"): the source's block-cache payloads live in a PinnedArena
//     (rdma_arena.h) — one mmap'd, THP-backed, pre-touched region — that the process registers
//     PINNED with LOCAL_WRITE|REMOTE_READ (+REMOTE_WRITE on an rdma_push peer, 2026-09-23: the
//     push lands blocks straight in the destination's arena slots) once at startup through the
//     process-wide RdmaDevice
//     (RegisterArena). Every handoff's RdmaPeer is built on that device and Local().rkey is the
//     arena's rkey: the destination's READs never fault and the source never prefetches. Measured
//     on 53<->54 with 200k scattered 4 KiB blocks (819 MB): registration 0.030-0.048 s for 3.3 GB
//     THP-backed (0.6 s with 4 KiB pages), pull 0.077 s = 10.7 GB/s (ib_read_bw: 10.5 GB/s).
//   * FALLBACK ("odp", MIG_CACHE_RDMA_MEMORY=odp): the source registers its WHOLE address space as
//     an IMPLICIT ODP MR (ibv_reg_mr(pd, nullptr, SIZE_MAX, ON_DEMAND|LOCAL_WRITE|REMOTE_READ)), so
//     any heap address is remotely readable with that rkey; pages are pinned by the NIC on first
//     touch and AdvisePrefetch() can pre-fault the catalog. This is what the same measurement
//     showed to be unusable for a handoff: PREFETCH|FLUSH 4.1-4.3 s (~22 us per block) before a
//     0.10 s pull, no prefetch 22 s (~110 us per block), async prefetch variants 2.9-3.2 s pull
//     (= the TCP push), and huge pages change nothing (the cost is per touched range). Kept only
//     as the A/B counterpart and for nodes where a pinned region cannot be registered.
//   * The destination registers an ordinary pinned receive pool (RegisterPinned) and posts READs into
//     it; the Block objects are built from the pool by the caller after each completion.
//   * One RC QP + one CQ per peer object; completions are polled (no completion channel) because the
//     pull is a tight bounded loop and the ib_read_bw number above was obtained polling.
//   * Two more one-sided shapes exist for the paper's ablation (2026-09-23), built from the same
//     primitives: a SOURCE-driven RDMA WRITE push (the source selects the blocks and PostWrite()s
//     them straight out of the arena into a receive region the destination registered with
//     RegisterPinnedRemoteWrite; the destination's QP must be created with remote_write=true) and a
//     BULK pull (the destination READs the whole arena region in 64 MiB pieces and filters by
//     catalog offset locally). Why the ablation is worth the code: the measured pull already
//     spends only ~0.05 s of a 0.75-1.11 s handoff on the wire (99k-140k 1 KiB blocks); the rest is
//     the destination's per-block Block construction + InsertForCacheWarmup (~7.5 us/block, one
//     thread). Push moves the WR posting (~0.3 us/block) back to the overloaded source and leaves
//     the destination only the insert; bulk trades per-block WRs for region_len bytes of wire at the
//     1 MiB-READ rate (11.7 GB/s) and lets the destination skip the catalog walk on the NIC side.
//   * [push src 2026-09-27] Arena-free push sources (the arena is out of the paper; the block cache
//     stays on the glibc heap): "stage" copies the blocks into a process-lifetime staging region
//     (RegisterExtraRegion) and PostWrite()s one 64 MiB piece at a time; "pin" RegisterPinned()s the
//     heap spans holding the blocks per handoff (after RaiseMemlockAtLeast) and PostWriteGatherV()s
//     them, one lkey per segment, into the destination's dense receive region.
//   * Everything is plain POSIX + ibverbs; the header compiles without ibverbs (HAVE_IBVERBS unset)
//     so server_main.cc can always include it — Available() then returns false and every call fails
//     with an explanatory err string. build.sh defines HAVE_IBVERBS when /usr/include/infiniband/verbs.h
//     exists and links -libverbs.
#pragma once
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace rdma {

// Exchanged raw over TCP by the caller (same arch both ends, little-endian memcpy like common/wire.h).
// rkey = the source's remotely readable MR (arena or implicit ODP; see RdmaPeer::Local), 0 on a peer
// that registered neither (e.g. the puller).
struct RdmaEndpoint {
  uint8_t gid[16];
  uint32_t qpn;
  uint32_t psn;
  uint32_t rkey;
  uint64_t reserved;
};
static_assert(sizeof(RdmaEndpoint) == 40, "RdmaEndpoint is sent raw; keep the layout stable");

// Process-wide verbs context + protection domain (+ the arena MR), shared by every RdmaPeer of this
// process. WHY a shared object: an MR is scoped to a PD, and the arena must be registered ONCE at
// startup (0.03-0.6 s, and it pins the cache's whole region) rather than per handoff; every
// handoff's QP must therefore live in the same PD. Opening/closing is not thread-safe; everything
// else (building peers on it, the accessors) is — verbs contexts and PDs are shareable across threads.
class RdmaDevice {
 public:
  ~RdmaDevice();
  RdmaDevice(const RdmaDevice&) = delete;
  RdmaDevice& operator=(const RdmaDevice&) = delete;

  // Same device/port/GID selection as RdmaPeer::Open (netdev of local_ip, else GID-table match,
  // RoCE v2 preferred). nullptr + err on failure.
  static std::shared_ptr<RdmaDevice> Open(const std::string& local_ip, std::string* err);
  // ibv_reg_mr(pd, base, len, LOCAL_WRITE|REMOTE_READ): pinned, fully mapped at return, so READs
  // never fault. Raises the soft RLIMIT_MEMLOCK to the hard limit first when the soft limit is
  // below len (node 54's soft limit is 7.8 GiB, node 53's unlimited); the error names which limit
  // blocked a refused registration. One arena per device; a second call fails. base should be the
  // PinnedArena's region (2 MiB aligned, pre-touched, THP-backed) so that registration is the
  // fast get_user_pages walk measured at 0.030-0.048 s for 3.3 GB.
  // [warmup insert 2026-09-23] remote_write adds REMOTE_WRITE: the rdma_push DESTINATION grants
  // per-block arena slots (AllocateBlock from the cache's allocator) and the source WRITEs each
  // block straight into its slot, which the block cache then owns (zero copy). The server passes
  // it only under MIG_CACHE_TRANSPORT=rdma_push; Local().rkey is then that MR's rkey on both sides.
  bool RegisterArena(const void* base, size_t len, std::string* err, bool remote_write = false);
  bool has_arena() const;
  // [recv region 2026-09-23] A second process-lifetime MR, LOCAL_WRITE|REMOTE_WRITE, over a
  // pre-touched region the DESTINATION side of rdma_push (source WRITEs into it) and bulk (this
  // side READs the source's arena into it) reuses across handoffs, so no per-handoff page
  // allocation + zeroing + ibv_reg_mr lands inside a timed handoff. Same RLIMIT_MEMLOCK handling
  // as the arena (arena + recv region must fit the hard limit). One per device; a second call fails.
  bool RegisterRecvRegion(void* base, size_t len, uint32_t* lkey, uint32_t* rkey, std::string* err);
  bool has_recv_region() const;
  // [memtable block 2026-09-24] Additional process-lifetime MRs (the relink memtable landing /
  // staging pool, see server_main.cc MemTablePool): LOCAL_WRITE, plus REMOTE_WRITE when
  // remote_write is set. Same RLIMIT_MEMLOCK handling as the arena; the error names every pinned
  // region (arena + recv region + earlier extras) so the operator can do the sum. Any number of
  // calls; all deregistered in the dtor before the recv region and the arena.
  // [push src 2026-09-27] Also the stage source's 256 MiB staging region (remote_write=false).
  bool RegisterExtraRegion(void* base, size_t len, bool remote_write, uint32_t* lkey, uint32_t* rkey,
                           std::string* err);
  uint32_t arena_rkey() const;  // 0 without an arena
  uint32_t arena_lkey() const;
  const void* arena_base() const;
  size_t arena_len() const;
  // [push src 2026-09-27] Bytes pinned by this device's process-lifetime MRs (arena + recv region +
  // extra regions). The pin source (MIG_CACHE_PUSH_SRC=pin) adds its per-handoff heap spans to it
  // before RaiseMemlockAtLeast(): RLIMIT_MEMLOCK is checked against the process's cumulative total.
  size_t pinned_bytes() const;
  // true iff [p, p+len) lies inside the registered arena (what the catalog builder asks per block).
  bool ArenaContains(const void* p, size_t len) const;
  const std::string& local_ip() const;
  // [push gather 2026-09-23] ibv_device_attr.max_sge of the opened device (>= 1; mlx5 reports 30):
  // the most scatter/gather elements one WR may carry, i.e. the ceiling for a gather-WRITE run.
  int max_sge() const;
  // "<ibdev>/port1/gid<idx> (<netdev>, rd_atomic N, sge M)[ arena=<MiB>MB rkey=0x.. reg=<s>s]".
  std::string Describe() const;

 private:
  RdmaDevice();
  friend class RdmaPeer;
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class RdmaPeer {
 public:
  RdmaPeer();
  // A peer that REUSES the device's context and PD (the process-wide one that holds the arena MR).
  // Open() on such a peer is a no-op success when the ip matches the device's local_ip (and an
  // error otherwise); Close() never closes the shared context/PD. The device must outlive the peer
  // (the shared_ptr guarantees it).
  explicit RdmaPeer(std::shared_ptr<RdmaDevice> dev);
  ~RdmaPeer();  // calls Close()
  RdmaPeer(const RdmaPeer&) = delete;
  RdmaPeer& operator=(const RdmaPeer&) = delete;

  // true iff built with HAVE_IBVERBS and ibv_get_device_list() returns at least one device.
  static bool Available();

  // Pick the device/port/GID whose netdev holds local_ip (the IP of the TCP socket used for the
  // bootstrap, so the RDMA path follows the same wire). Port 1 always. GID = the IPv4-mapped GID of
  // local_ip typed "RoCE v2" (sysfs gid_attrs/types), falling back to any matching GID.
  bool Open(const std::string& local_ip, std::string* err);
  // Source side, ODP fallback: whole address space, ON_DEMAND|LOCAL_WRITE|REMOTE_READ. Fails (err)
  // if the device lacks implicit ODP; the caller then falls back to the TCP push or aborts.
  bool RegisterImplicitOdp(std::string* err);
  // Destination side: pin an ordinary buffer (receive pool / one-off oversized-block buffer).
  // [push src 2026-09-27] Also the pin source's per-handoff heap spans (LOCAL_WRITE only: a WRITE's
  // source needs no remote access). Does NOT touch RLIMIT_MEMLOCK: call RaiseMemlockAtLeast first.
  bool RegisterPinned(void* addr, size_t len, uint32_t* lkey, std::string* err);
  // Pinned MR that a REMOTE peer may READ (LOCAL_WRITE|REMOTE_READ), owned by this peer (dropped
  // at Close). The selftest's --pin mode uses it; the server uses RdmaDevice::RegisterArena instead
  // so the MR outlives the handoff.
  bool RegisterPinnedRemote(void* addr, size_t len, uint32_t* lkey, uint32_t* rkey, std::string* err);
  // Pinned MR that a REMOTE peer may WRITE into (LOCAL_WRITE|REMOTE_WRITE): the destination's
  // receive region for the source-driven push (rdma_push). Owned by this peer, dropped at Close(),
  // so the source's WRITEs after a destination timeout hit a dead MR + dead QP, never recycled
  // memory. The region should be 2 MiB aligned and THP-backed for the same registration-cost
  // reason as the arena (0.03-0.05 s per 3.3 GB pre-touched vs 0.6 s with 4 KiB pages).
  bool RegisterPinnedRemoteWrite(void* addr, size_t len, uint32_t* lkey, uint32_t* rkey,
                                 std::string* err);
  // Extension (not in the base contract, harmless): drop a RegisterPinned() MR before Close() so the
  // destination's one-off buffers for oversized blocks do not accumulate for the whole handoff.
  bool UnregisterPinned(uint32_t lkey, std::string* err);
  // RC QP + CQ; the QP is moved to INIT here (port, pkey 0, access REMOTE_READ, plus REMOTE_WRITE
  // when remote_write is set -- required on the peer that RECEIVES rdma_push WRITEs; without it
  // every incoming WRITE completes at the requester with IBV_WC_REM_ACCESS_ERR and the QP dies).
  // max_outstanding bounds the READs/WRITEs in flight (CQ depth = 2x, SQ depth = 2x); rd_atomic
  // limits are 16 (device max) and only apply to READs -- WRITEs are bounded by the SQ alone.
  // Trailing defaults keep the existing pull call sites (CreateQp(n, &err)) source-identical.
  // [push gather 2026-09-23] max_send_sge = the requester-side gather width (cap.max_send_sge,
  // clamped to [1, device max_sge]); 1 = every QP as before. Only the rdma_push SOURCE passes
  // max_sge() so it may PostWriteGather(); a responder needs no SGEs, so the destination, the
  // pull, bulk and the selftest keep the default.
  bool CreateQp(int max_outstanding, std::string* err, bool remote_write = false,
                int max_send_sge = 1);
  // Local endpoint to ship to the peer: gid, qpn, psn, rkey. rkey rule: the implicit-ODP MR's rkey
  // if THIS peer registered one (RegisterImplicitOdp is only called in MIG_CACHE_RDMA_MEMORY=odp
  // mode, where the catalog holds heap addresses that only the ODP MR covers), else the shared
  // device's arena rkey when it has one (the default arena mode), else 0. odp_rkey()/the device's
  // arena_rkey() are exposed so a caller can pick explicitly.
  RdmaEndpoint Local() const;
  uint32_t odp_rkey() const;  // 0 without RegisterImplicitOdp
  // Extension (harmless): the implicit-ODP MR's lkey, so a source in odp mode can PostWrite()
  // straight from heap payloads (the selftest's push mode without --arena/--pin). 0 without it.
  uint32_t odp_lkey() const;
  std::shared_ptr<RdmaDevice> device() const;  // the shared device, or nullptr for a standalone peer
  int max_sge() const;   // [push gather 2026-09-23] device max_sge (>= 1); 1 before Open()
  // INIT -> RTR -> RTS against the peer's endpoint (mtu 4096, retry 7, timeout 14, rnr_retry 7).
  bool Connect(const RdmaEndpoint& remote, std::string* err);
  // One signaled IBV_WR_RDMA_READ of len bytes from remote_addr/rkey into local/lkey.
  bool PostRead(uint64_t wr_id, void* local, uint32_t lkey, uint64_t remote_addr, uint32_t rkey,
                uint32_t len, std::string* err);
  // One signaled IBV_WR_RDMA_WRITE of len bytes from local/lkey into remote_addr/rkey (the peer's
  // RegisterPinnedRemoteWrite region, or -- zero-copy rdma_push, 2026-09-23 -- an arena slot the
  // peer granted, rkey = the peer's arena rkey registered with remote_write). local may be a block
  // payload inside the arena: lkey = the device's arena_lkey() (an MR is always locally READable,
  // so LOCAL_WRITE|REMOTE_READ suffices as the WRITE's source). A completion at this end means the
  // bytes are visible in the peer's memory.
  bool PostWrite(uint64_t wr_id, const void* local, uint32_t lkey, uint64_t remote_addr, uint32_t rkey,
                 uint32_t len, std::string* err);
  // [push gather 2026-09-23] ONE signaled IBV_WR_RDMA_WRITE with nseg SGEs {local_addrs[k],
  // seg_len, lkey} that land back-to-back at remote_addr (segment k at remote_addr + k*seg_len):
  // a run of same-class arena blocks lands on a run of same-class destination slots in one WR,
  // so WR count, completions and grant size drop by nseg while the bytes stay zero-copy on both
  // sides. nseg in [1, max_sge()] and <= the QP's max_send_sge (CreateQp's 4th parameter). No
  // inline. Only the WRITE direction can gather: an RDMA READ's REMOTE side must be one
  // contiguous range, and a source's cached blocks are scattered across its arena, which is why
  // the pull (rdma) stays one READ per block and push is the gather transport.
  bool PostWriteGather(uint64_t wr_id, const void* const* local_addrs, uint32_t seg_len, int nseg,
                       uint32_t lkey, uint64_t remote_addr, uint32_t rkey, std::string* err);
  // [push src 2026-09-27] The variable-length form: ONE signaled IBV_WR_RDMA_WRITE with nseg SGEs
  // {addrs[k], lens[k], lkeys[k]} that land back-to-back at remote_addr (segment k at remote_addr
  // + lens[0] + ... + lens[k-1]). Used by MIG_CACHE_PUSH_SRC=pin: the source gathers heap blocks
  // of arbitrary length straight out of the per-handoff pinned heap spans (each block carries its
  // span's lkey) into a DENSE destination receive region, zero copy on the source. nseg in [1,
  // the QP's max_send_sge (CreateQp's 4th parameter, clamped to the device)]; the caller keeps
  // the WR's total below 2^31 B (the RC message limit). Same flags as PostWrite (signaled, no inline).
  bool PostWriteGatherV(uint64_t wr_id, const void* const* addrs, const uint32_t* lens,
                        const uint32_t* lkeys, int nseg, uint64_t remote_addr, uint32_t rkey,
                        std::string* err);
  // Non-blocking ibv_poll_cq. Returns the number of completions written to wr_ids/failed (both sized
  // >= max), 0 if none, -1 on a poll error. A failed[i] completion has its status text in *err.
  int PollCompletions(int max, uint64_t* wr_ids, bool* failed, std::string* err);
  // Source side, ODP fallback, best effort: ibv_advise_mr(PREFETCH|FLUSH) over the implicit-ODP MR
  // so the pages behind the catalog are faulted in before the peer READs them. Returns false (err)
  // when the rdma-core headers predate the advise API, the device refuses, or no ODP MR is
  // registered. Useless (and unnecessary) for arena payloads: they are pinned already.
  // mode: 0 = PREFETCH|FLUSH (synchronous, pages mapped when it returns), 1 = PREFETCH without
  // FLUSH (asynchronous hint), 2 = PREFETCH_NO_FAULT (only pages already present; newer rdma-core).
  // batch = sges per ibv_advise_mr call. Measured 2026-09-23 on 53<->54 with 200k scattered 4 KiB
  // heap blocks: mode 0 took 4.3 s (~22 us/page) and no prefetch at all made the pull take 22 s
  // (~110 us/page first-touch NIC faults) -- the page COUNT, not the bytes, is the cost.
  bool AdvisePrefetch(const std::vector<std::pair<uint64_t, uint32_t>>& ranges, std::string* err,
                      int mode = 0, size_t batch = 256);
  void Close();

  // Diagnostics for banners/logs: "<ibdev>/port1/gid<idx> (<netdev>)" after a successful Open().
  std::string Describe() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// [push src 2026-09-27] Make sure the soft RLIMIT_MEMLOCK admits `bytes` pinned in total (the
// kernel checks the process's cumulative pinned pages at every ibv_reg_mr, so pass everything that
// will be pinned, e.g. RdmaDevice::pinned_bytes() + the new registration): raises the soft limit to
// the hard limit when it is below `bytes` (the same rule the device's Register* calls apply; node
// 53 is unlimited, node 54's hard limit is 7.8 GiB). true iff the soft limit is now unlimited or
// >= bytes; *note (non-null) always names the limits and what was done, for the caller's error
// message. A false return does not forbid trying: a process with CAP_IPC_LOCK is not limited.
bool RaiseMemlockAtLeast(size_t bytes, std::string* note);

}  // namespace rdma
