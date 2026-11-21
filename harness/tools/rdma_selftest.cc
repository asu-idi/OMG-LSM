// the harness/tools/rdma_selftest.cc
//
// Acceptance test for common/rdma_peer.{h,cc}: the exact data paths the RDMA block-cache handoff
// uses, without RocksDB. Run between the two CNs (53 <-> 54):
//   node53$ build/rdma_selftest --role=src --listen=19900 [--mode=pull|push|bulk] [--blocks=N --size=B
//                               --spread=K --prefetch=1 --arena=1]
//   nodeB$ build/rdma_selftest --role=dst --connect=<node A address>:19900 [--mode=pull|push|bulk]
//                               [--outstanding=64 --verify=1]
//   (--verify=0 on the dst skips the software CRC check, which otherwise caps the printed MB/s at the
//    one-core CRC32C rate, ~1-2 GB/s, well below the 10.5 GB/s wire; run both to see each ceiling)
//   Both ends must be given the same --mode; the src sends it as the first wire byte and the dst
//   refuses a mismatch, so a stale command line fails loudly instead of decoding garbage.
//
// --mode=pull (default; the production transport MIG_CACHE_TRANSPORT=rdma):
//   src: mallocs N heap blocks of B bytes scattered over K*N allocations (the other K-1 of every K
//        stay allocated so the blocks are NOT contiguous — the block cache's payloads are wherever
//        jemalloc/glibc put them, and implicit ODP has to cover exactly that), fills block i with a
//        deterministic pattern + trailing CRC32C, registers its whole address space as an implicit
//        ODP MR, listens, ships [RdmaEndpoint][N][N x {addr,len}] over TCP, receives the dst endpoint,
//        Connects, optionally AdvisePrefetch()es the catalog, then waits for the dst's ack.
//   dst: connects, pins a pool of --outstanding slots, Connects, pulls every block with a sliding
//        window of --outstanding RDMA READs, verifies every CRC, prints blocks/s and MB/s, acks.
//   src --arena=1: the production shape (2026-09-23). The blocks AND the gaps are allocated through
//        a rdma::PinnedArena (common/rdma_arena.h — the rocksdb::MemoryAllocator the server hands to
//        its block cache; region = payload*1.25 + one 32 MiB chunk per size class the gaps touch),
//        the region is registered pinned via RdmaDevice::RegisterArena, the peer is built on that
//        shared device and Local().rkey is the arena rkey; no ODP, no prefetch. Proves allocator +
//        registration + pull end to end without RocksDB (excludes --thp/--pin). Measured reference
//        for the pinned path: 10.7 GB/s = 0.077 s for 200k x 4 KiB, registration 0.03-0.05 s / 3.3 GB.
//
// --mode=push (MIG_CACHE_TRANSPORT=rdma_push): SOURCE-driven one-sided RDMA WRITE. Same block
//   layout and registration choices on the src (--arena / --pin / implicit ODP), but the src
//   selects and moves the bytes itself: the catalog it ships carries a destination OFFSET per block
//   instead of a source address (sequential, 64 B aligned), the dst allocates one receive region of
//   max(off+len), registers it with RegisterPinnedRemoteWrite, creates its QP with remote_write=true,
//   Connects FIRST (a WRITE that reaches a responder still in INIT is silently dropped and costs a
//   67 ms ack-timeout retry) and only then sends [endpoint][region_addr][region_rkey]; the src
//   Connects and posts --outstanding RDMA WRITEs at a time (local = block pointer with the arena /
//   pinned / ODP lkey, remote = region_addr + off), polls completions, reports [status][written]
//   [bytes][secs]; the dst then verifies every block AT ITS OFFSET (CRC + pattern) and acks. The
//   transfer time is measured on the src (it is the one that knows when the last WRITE completed);
//   the dst prints the same rate from that number plus its own verify time.
//   Why this variant is in the ablation: the measured pull spends ~0.05 s of a 0.75-1.11 s handoff
//   on the wire; the rest is the destination's per-block work. Push moves the WR posting (~0.3 us
//   per block) back to the source that is being drained and leaves the destination nothing but the
//   final insert pass over a region it already owns.
//
// --mode=bulk (MIG_CACHE_TRANSPORT=rdma + MIG_CACHE_RDMA_MODE=bulk): the dst READs the src's WHOLE
//   registered region (the PinnedArena with --arena=1, or the pinned --thp region with --pin=1) in
//   --bulk_piece_mb (64) MiB contiguous READs with --bulk_window (8) outstanding into one staging
//   buffer, then verifies every cataloged block by (addr - region_base) offset. The catalog is sent
//   exactly as in pull (it is the filter), plus [region_base][region_len] right after the endpoint.
//   The dst refuses a region above --max_region_mb (default 16384) with a declined endpoint
//   (qpn == 0). Why: trades N per-block WRs for region_len bytes at the large-READ rate
//   (11.7 GB/s at 1 MiB in ib_read_bw); whether the extra bytes beat the per-WR cost depends on the
//   region's fill ratio, which is exactly what --blocks/--size/--spread let the operator sweep.
//
// Exit status is non-zero on any mismatch or transport error on either side, so the operator can
// gate the real handoff on "SELFTEST OK". Every OK/FAIL line ends with "mode=<pull|push|bulk>".
//
// Wire (raw little-endian structs over TCP, same convention as common/wire.h):
//   pull:
//     src -> dst : [mode u8][RdmaEndpoint][n u64][n x {addr u64, len u32}]  (12-byte packed records)
//     dst -> src : [RdmaEndpoint]
//     src -> dst : [ready u8]   (src QP is in RTS; dst posts its first READ only after this)
//     dst -> src : [ok u8][blocks u64][bytes u64][bad_crc u64][secs f64]
//   push:
//     src -> dst : [mode u8][RdmaEndpoint][n u64][n x {off u64, len u32}]
//     dst -> src : [RdmaEndpoint][region_addr u64][region_rkey u32]   (region_addr == 0 => declined)
//     src -> dst : [status u8][written u64][bytes u64][secs f64]       (25 B; status 0 = all written)
//     dst -> src : [ok u8][blocks u64][bytes u64][bad_crc u64][secs f64]  (secs = the src's transfer time)
//   bulk:
//     src -> dst : [mode u8][RdmaEndpoint][region_base u64][region_len u64][n u64][n x {addr u64, len u32}]
//     dst -> src : [RdmaEndpoint]   (qpn == 0 => declined: region too large or staging failed)
//     src -> dst : [ready u8]
//     dst -> src : [ok u8][blocks u64][bytes u64][bad_crc u64][secs f64]  (bytes = region_len read)
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/mman.h>
#ifndef MADV_HUGEPAGE
#define MADV_HUGEPAGE 14  // Linux value; only for non-Linux syntax checks
#endif
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "rdma_arena.h"
#include "rdma_peer.h"
#include "wire.h"

using keygroup::ReadN;
using keygroup::WriteN;

namespace {

// ---- CRC32C (Castagnoli, reflected poly 0x82F63B78), table-driven software version. Only used to
// verify the pulled bytes; the real handoff carries no CRC at all (RDMA is link-protected), which is
// one of the per-block CPU costs the transport removes.
uint32_t g_crc_table[256];
void InitCrc32c() {
  for (uint32_t i = 0; i < 256; ++i) {
    uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? (0x82F63B78U ^ (c >> 1)) : (c >> 1);
    g_crc_table[i] = c;
  }
}
uint32_t Crc32c(const uint8_t* p, size_t n) {
  uint32_t c = 0xFFFFFFFFU;
  for (size_t i = 0; i < n; ++i) c = g_crc_table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFU;
}

// Deterministic per-block pattern: byte j of block i. Cheap, non-repeating across blocks, so a READ
// that lands on the wrong address or the wrong length fails the CRC AND a spot check.
inline uint8_t PatternByte(uint64_t i, size_t j) {
  uint64_t x = (i + 1) * 0x9E3779B97F4A7C15ULL + j * 0xBF58476D1CE4E5B9ULL;
  x ^= x >> 29;
  return static_cast<uint8_t>(x ^ (x >> 17) ^ (x >> 41));
}
void FillBlock(uint8_t* p, size_t size, uint64_t i) {
  for (size_t j = 0; j + 4 < size; ++j) p[j] = PatternByte(i, j);
  uint32_t crc = Crc32c(p, size - 4);
  std::memcpy(p + size - 4, &crc, 4);
}
bool VerifyBlock(const uint8_t* p, size_t size, uint64_t i) {
  uint32_t got;
  std::memcpy(&got, p + size - 4, 4);
  if (got != Crc32c(p, size - 4)) return false;
  // spot-check that the CRC-consistent bytes are block i's (guards against reading block i' != i)
  return p[0] == PatternByte(i, 0) && p[(size - 4) / 2] == PatternByte(i, (size - 4) / 2);
}

// pull/bulk: addr = source address; push: addr = offset inside the destination's receive region.
struct __attribute__((packed)) BlockRec {
  uint64_t addr;
  uint32_t len;
};
static_assert(sizeof(BlockRec) == 12, "packed wire record");

struct __attribute__((packed)) Ack {
  uint8_t ok;
  uint64_t blocks;
  uint64_t bytes;
  uint64_t bad_crc;
  double secs;
};
static_assert(sizeof(Ack) == 33, "packed wire record");

// push: the src's "all WRITEs completed" message (same 25 B shape as the server's rdma_push done
// record in common/wire.h, kCacheWarmupRdmaPushDoneBytes).
struct __attribute__((packed)) PushDone {
  uint8_t status;   // 0 = every block written; else partial (the dst verifies nothing)
  uint64_t written;
  uint64_t bytes;
  double secs;
};
static_assert(sizeof(PushDone) == 25, "packed wire record");

// push: the dst's region grant, right after its endpoint (kCacheWarmupRdmaPushRegionBytes shape).
struct __attribute__((packed)) PushRegion {
  uint64_t addr;    // 0 => declined
  uint32_t rkey;
};
static_assert(sizeof(PushRegion) == 12, "packed wire record");

enum Mode : uint8_t { kPull = 0, kPush = 1, kBulk = 2 };
const char* ModeName(uint8_t m) { return m == kPush ? "push" : m == kBulk ? "bulk" : "pull"; }

struct Args {
  std::string role, connect;
  std::string mode_s = "pull";
  uint8_t mode = kPull;
  int listen = 0;
  uint64_t blocks = 65536;
  uint32_t size = 4096;
  int spread = 4;
  int outstanding = 64;
  int prefetch = 1;   // 0 none, 1 PREFETCH|FLUSH, 2 PREFETCH (no flush), 3 PREFETCH_NO_FAULT
  int pfbatch = 256;  // sges per ibv_advise_mr call
  int thp = 0;        // 1: carve the blocks out of one mmap'd region madvise'd MADV_HUGEPAGE; 2: same region, no advice
  int pin = 0;        // 1: register the region PINNED with REMOTE_READ and serve its rkey (no ODP)
  int arena = 0;      // 1: blocks+gaps via rdma::PinnedArena, registered through RdmaDevice::RegisterArena
  int timeout_s = 120;
  int verify = 1;        // dst: 0 skips the software CRC32C (~1-2 GB/s per core, i.e. it caps the
                         // printed rate below the wire; the real handoff verifies nothing)
  int bulk_window = 8;   // dst, bulk: READs in flight (the server uses 8)
  int bulk_piece_mb = 64;  // dst, bulk: bytes per READ (the server uses 64 MiB; mlx5 max_msg_sz is 1 GiB)
  uint64_t max_region_mb = 16384;  // dst, bulk: decline a source region above this (staging = region)
  std::string local_ip;  // optional override; default = the TCP socket's own address
};

bool ParseArgs(int argc, char** argv, Args* a) {
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto eq = s.find('=');
    if (s.rfind("--", 0) != 0 || eq == std::string::npos) {
      std::fprintf(stderr, "bad arg %s\n", argv[i]);
      return false;
    }
    std::string k = s.substr(2, eq - 2), v = s.substr(eq + 1);
    if (k == "role") a->role = v;
    else if (k == "mode") a->mode_s = v;
    else if (k == "listen") a->listen = std::atoi(v.c_str());
    else if (k == "connect") a->connect = v;
    else if (k == "blocks") a->blocks = std::strtoull(v.c_str(), nullptr, 10);
    else if (k == "size") a->size = static_cast<uint32_t>(std::strtoul(v.c_str(), nullptr, 10));
    else if (k == "spread") a->spread = std::atoi(v.c_str());
    else if (k == "outstanding") a->outstanding = std::atoi(v.c_str());
    else if (k == "prefetch") a->prefetch = std::atoi(v.c_str());
    else if (k == "pfbatch") a->pfbatch = std::atoi(v.c_str());
    else if (k == "thp") a->thp = std::atoi(v.c_str());
    else if (k == "pin") a->pin = std::atoi(v.c_str());
    else if (k == "arena") a->arena = std::atoi(v.c_str());
    else if (k == "timeout_s") a->timeout_s = std::atoi(v.c_str());
    else if (k == "verify") a->verify = std::atoi(v.c_str());
    else if (k == "bulk_window") a->bulk_window = std::atoi(v.c_str());
    else if (k == "bulk_piece_mb") a->bulk_piece_mb = std::atoi(v.c_str());
    else if (k == "max_region_mb") a->max_region_mb = std::strtoull(v.c_str(), nullptr, 10);
    else if (k == "local_ip") a->local_ip = v;
    else { std::fprintf(stderr, "unknown arg --%s\n", k.c_str()); return false; }
  }
  if (a->role != "src" && a->role != "dst") { std::fprintf(stderr, "--role=src|dst required\n"); return false; }
  if (a->mode_s == "pull") a->mode = kPull;
  else if (a->mode_s == "push") a->mode = kPush;
  else if (a->mode_s == "bulk") a->mode = kBulk;
  else { std::fprintf(stderr, "--mode=pull|push|bulk\n"); return false; }
  if (a->role == "src" && a->listen <= 0) { std::fprintf(stderr, "--listen=PORT required\n"); return false; }
  if (a->role == "dst" && a->connect.empty()) { std::fprintf(stderr, "--connect=IP:PORT required\n"); return false; }
  if (a->size < 8) { std::fprintf(stderr, "--size must be >= 8\n"); return false; }
  if (a->arena && (a->pin || a->thp)) { std::fprintf(stderr, "--arena=1 excludes --pin/--thp\n"); return false; }
  if (a->role == "src" && a->mode == kBulk && !a->arena && !a->pin) {
    std::fprintf(stderr, "--mode=bulk needs a contiguous registered region on the src: --arena=1 (or --thp=1 --pin=1)\n");
    return false;
  }
  if (a->spread < 1) a->spread = 1;
  if (a->outstanding < 1) a->outstanding = 1;
  if (a->bulk_window < 1) a->bulk_window = 1;
  if (a->bulk_piece_mb < 1) a->bulk_piece_mb = 1;
  if (a->bulk_piece_mb > 1024) a->bulk_piece_mb = 1024;  // one READ's len is u32 and mlx5 caps at 1 GiB
  return true;
}

std::string SockLocalIp(int fd) {
  sockaddr_in sin{};
  socklen_t sl = sizeof sin;
  if (getsockname(fd, reinterpret_cast<sockaddr*>(&sin), &sl) != 0) return "";
  char buf[INET_ADDRSTRLEN];
  return inet_ntop(AF_INET, &sin.sin_addr, buf, sizeof buf) ? buf : "";
}

// The mode is appended to every FAIL line too (the operator greps "SELFTEST OK.*mode=push").
uint8_t g_mode = kPull;

int Fail(const char* what, const std::string& err) {
  std::printf("SELFTEST FAIL %s: %s mode=%s\n", what, err.c_str(), ModeName(g_mode));
  std::fflush(stdout);
  return 2;
}

double Now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

// One 2 MiB-aligned, huge-page-advised, PRE-TOUCHED buffer for the dst's push receive region /
// bulk staging. Pre-touching is what makes the subsequent pinned registration the fast
// get_user_pages walk (0.03-0.05 s per 3.3 GB measured on the arena) instead of a page-allocating
// one, and it keeps the allocation cost visible as its own number rather than hidden inside
// ibv_reg_mr. Freed with std::free().
uint8_t* AllocRegion(size_t len, std::string* err) {
  const size_t huge = size_t(2) << 20;
  len = (len + huge - 1) & ~(huge - 1);
  void* p = nullptr;
  int rc = posix_memalign(&p, huge, len);
  if (rc != 0 || !p) { *err = std::string("posix_memalign: ") + std::strerror(rc ? rc : ENOMEM); return nullptr; }
  madvise(p, len, MADV_HUGEPAGE);  // best effort; the kernel's THP mode decides
  std::memset(p, 0, len);
  return static_cast<uint8_t*>(p);
}

// ---------------------------------------------------------------------------------------------
int RunSrc(const Args& a) {
  // Scattered heap: K*N mallocs, every K-th one is a test block, the rest are kept as gaps so the
  // blocks land on many different pages (the ODP MR has to fault each of them, like real payloads).
  std::vector<void*> keep;
  keep.reserve(a.blocks * a.spread);
  std::vector<uint8_t*> blocks(a.blocks);
  // --thp=1: the same layout (every K-th chunk is a test block, the rest are gaps) but carved by a
  // bump pointer out of ONE mmap'd region advised MADV_HUGEPAGE -- i.e. what a slab allocator
  // for the block cache would give the NIC: 512x fewer pages to fault/prefetch than 4 KiB pages.
  uint8_t* thp_base = nullptr;
  size_t thp_off = 0;
  size_t thp_len = 0;
  // --arena=1: the same layout, but every allocation (block or gap) goes through the PinnedArena,
  // exactly like the block cache's data blocks would. Blocks of one size land in that size class's
  // chunks (contiguous within a chunk) while the gaps spread over ~size/512 neighbouring classes;
  // the region gets one 32 MiB chunk of headroom per class those gaps can touch so no test block
  // ever falls back to malloc (a fallback block would sit outside the MR and fail its READ).
  std::shared_ptr<rdma::PinnedArena> arena;
  if (a.arena) {
    const double payload = a.blocks * (double)a.size * a.spread;
    const size_t gap_classes = (a.size + 512) / 512 + 2;
    const size_t region = (size_t)(payload * 1.25) + (gap_classes + 1) * rdma::PinnedArena::kChunkBytes;
    std::string aerr;
    double t0 = Now();
    arena = rdma::PinnedArena::Create(region, /*huge=*/true, &aerr);
    if (!arena) return Fail("PinnedArena::Create", aerr);
    std::printf("src: arena %s at %p created (mmap+madvise+pre-touch) in %.3fs\n", arena->Describe().c_str(),
                arena->base(), Now() - t0);
  }
  if (a.thp) {
    for (uint64_t i = 0; i < a.blocks; ++i)
      for (int k = 0; k < a.spread; ++k)
        thp_len += (((k == 0) ? a.size : (a.size / 2 + (i * 37 + k * 11) % a.size)) + 63) & ~size_t(63);
    thp_len = (thp_len + (2u << 20) - 1) & ~size_t((2u << 20) - 1);
    void* m = mmap(nullptr, thp_len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (m == MAP_FAILED) return Fail("mmap thp region", std::strerror(errno));
    int rc = (a.thp == 1) ? madvise(m, thp_len, MADV_HUGEPAGE) : -2;
    std::printf("src: region %.1f MB at %p madvise(MADV_HUGEPAGE) rc=%d%s\n", thp_len / 1e6, m, rc,
                a.thp == 1 ? "" : " (no huge-page advice)");
    thp_base = static_cast<uint8_t*>(m);
  }
  for (uint64_t i = 0; i < a.blocks; ++i) {
    for (int k = 0; k < a.spread; ++k) {
      // vary the gap sizes a little so the allocator does not lay everything out in one run
      size_t sz = (k == 0) ? a.size : (a.size / 2 + (i * 37 + k * 11) % a.size);
      void* p = nullptr;
      if (a.arena) {
        p = arena->Allocate(sz);
        if (!p) return Fail("PinnedArena::Allocate", "out of memory");
        if (k == 0 && !arena->Contains(p))
          return Fail("PinnedArena::Allocate", "test block fell back to malloc (region too small)");
      } else if (a.thp) {
        p = thp_base + thp_off;
        thp_off += (sz + 63) & ~size_t(63);
      } else {
        p = std::malloc(sz);
        if (!p) return Fail("malloc", "out of memory");
      }
      keep.push_back(p);
      if (k == 0) blocks[i] = static_cast<uint8_t*>(p);
    }
    FillBlock(blocks[i], a.size, i);
  }
  std::printf("src: %llu blocks x %u B (%.1f MB payload) over %zu allocations%s mode=%s\n",
              (unsigned long long)a.blocks, a.size, a.blocks * (double)a.size / 1e6, keep.size(),
              a.arena ? " (arena)" : a.thp ? " (thp region)" : "", ModeName(a.mode));
  if (arena) std::printf("src: arena after fill: %s\n", arena->Describe().c_str());
  {  // did THP actually back the payload? (kernel view, requires THP=madvise|always)
    FILE* sm = std::fopen("/proc/self/smaps_rollup", "r");
    if (sm) { char line[256]; while (std::fgets(line, sizeof line, sm)) if (std::strstr(line, "AnonHugePages")) std::printf("src: %s", line); std::fclose(sm); }
  }

  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_addr.s_addr = htonl(INADDR_ANY);
  sin.sin_port = htons(static_cast<uint16_t>(a.listen));
  if (bind(lfd, reinterpret_cast<sockaddr*>(&sin), sizeof sin) != 0 || listen(lfd, 1) != 0)
    return Fail("listen", std::strerror(errno));
  std::printf("src: listening on :%d\n", a.listen);
  std::fflush(stdout);
  int fd = accept(lfd, nullptr, nullptr);
  if (fd < 0) return Fail("accept", std::strerror(errno));
  close(lfd);
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  const std::string ip = a.local_ip.empty() ? SockLocalIp(fd) : a.local_ip;

  std::string err;
  // --arena=1: process-wide device (what serverclient opens once at startup), arena registered on
  // it, per-handoff peer built on the device. Otherwise a standalone peer that owns its context.
  std::shared_ptr<rdma::RdmaDevice> dev;
  std::unique_ptr<rdma::RdmaPeer> peer_p;
  if (a.arena) {
    dev = rdma::RdmaDevice::Open(ip, &err);
    if (!dev) return Fail("RdmaDevice::Open", err);
    double t0 = Now();
    if (!dev->RegisterArena(arena->base(), arena->size(), &err)) return Fail("RegisterArena", err);
    std::printf("src: RegisterArena %.1f MB in %.3fs -> %s\n", arena->size() / 1e6, Now() - t0,
                dev->Describe().c_str());
    peer_p.reset(new rdma::RdmaPeer(dev));
  } else {
    peer_p.reset(new rdma::RdmaPeer());
  }
  rdma::RdmaPeer& peer = *peer_p;
  if (!peer.Open(ip, &err)) return Fail("Open", err);  // no-op success on the shared device
  uint32_t pinned_rkey = 0;
  uint32_t pinned_lkey = 0;
  if (a.arena) {
    // nothing to register per peer: Local().rkey is the device's arena rkey
  } else if (a.pin) {
    if (!thp_base) return Fail("pin", "--pin=1 needs --thp=1|2 (a contiguous region to register)");
    double t0 = Now();
    if (!peer.RegisterPinnedRemote(thp_base, thp_len, &pinned_lkey, &pinned_rkey, &err))
      return Fail("RegisterPinnedRemote", err);
    std::printf("src: RegisterPinnedRemote %.1f MB in %.3fs (rkey 0x%x)\n", thp_len / 1e6, Now() - t0,
                pinned_rkey);
  } else {
    if (!peer.RegisterImplicitOdp(&err)) return Fail("RegisterImplicitOdp", err);
  }
  if (!peer.CreateQp(a.outstanding, &err)) return Fail("CreateQp", err);
  std::printf("src: rdma %s local_ip=%s\n", peer.Describe().c_str(), ip.c_str());

  rdma::RdmaEndpoint mine = peer.Local();
  if (a.pin) mine.rkey = pinned_rkey;
  if (a.arena && mine.rkey != dev->arena_rkey()) return Fail("Local", "rkey is not the arena rkey");
  // The whole registered region (bulk: what the dst READs; only --arena / --pin have one).
  const uint64_t region_base = a.arena ? reinterpret_cast<uint64_t>(arena->base())
                                       : a.pin ? reinterpret_cast<uint64_t>(thp_base) : 0;
  const uint64_t region_len = a.arena ? arena->size() : a.pin ? thp_len : 0;
  // push: the dst region offset of block i. Sequential and 64 B aligned like the server's source
  // worker (kCacheWarmupRdmaPushOffsetAlign), so the dst's region is exactly n x aligned(size).
  const uint64_t push_stride = (uint64_t(a.size) + 63) & ~uint64_t(63);
  uint64_t n = a.blocks;
  std::vector<BlockRec> recs(a.blocks);
  for (uint64_t i = 0; i < a.blocks; ++i)
    recs[i] = {a.mode == kPush ? i * push_stride : reinterpret_cast<uint64_t>(blocks[i]), a.size};
  const uint8_t mode_byte = a.mode;
  if (!WriteN(fd, &mode_byte, sizeof mode_byte) || !WriteN(fd, &mine, sizeof mine))
    return Fail("send endpoint", std::strerror(errno));
  if (a.mode == kBulk &&
      (!WriteN(fd, &region_base, sizeof region_base) || !WriteN(fd, &region_len, sizeof region_len)))
    return Fail("send region", std::strerror(errno));
  if (!WriteN(fd, &n, sizeof n) || !WriteN(fd, recs.data(), recs.size() * sizeof(BlockRec)))
    return Fail("send catalog", std::strerror(errno));
  rdma::RdmaEndpoint theirs{};
  if (!ReadN(fd, &theirs, sizeof theirs)) return Fail("recv dst endpoint", "EOF");
  PushRegion region{};
  if (a.mode == kPush) {
    if (!ReadN(fd, &region, sizeof region)) return Fail("recv dst region", "EOF");
    if (region.addr == 0) return Fail("dst region", "dst declined the push region (see its log)");
  } else if (a.mode == kBulk && theirs.qpn == 0) {
    return Fail("dst endpoint", "dst declined the bulk region (above its --max_region_mb, or staging failed)");
  }
  if (!peer.Connect(theirs, &err)) return Fail("Connect", err);
  if (a.prefetch && !a.pin && !a.arena) {  // pinned memory has nothing to prefetch
    // In push mode this pre-faults the pages the NIC will GATHER from (an RDMA WRITE's source
    // side is an ODP touch just like a remote READ's target); same cost model as the pull.
    std::vector<std::pair<uint64_t, uint32_t>> ranges;
    ranges.reserve(a.blocks);
    for (uint64_t i = 0; i < a.blocks; ++i) ranges.emplace_back(reinterpret_cast<uint64_t>(blocks[i]), a.size);
    double t0 = Now();
    bool ok = peer.AdvisePrefetch(ranges, &err, a.prefetch - 1, (size_t)a.pfbatch);
    std::printf("src: AdvisePrefetch(mode %d, batch %d) %s in %.3fs%s%s\n", a.prefetch - 1, a.pfbatch,
                ok ? "ok" : "REFUSED", Now() - t0, ok ? "" : ": ", ok ? "" : err.c_str());
  }
  std::fflush(stdout);
  Ack ack{};
  if (a.mode == kPush) {
    // The source drives: --outstanding RDMA WRITEs in flight, local = the block's own memory with
    // the lkey of whichever MR covers it (arena / pinned region / implicit ODP), remote = the
    // dst's region + the offset we assigned in the catalog. wr_id = block index; a completion means
    // the bytes are in the dst's memory. No CPU touches a payload byte on either side.
    const uint32_t lkey = a.arena ? dev->arena_lkey() : a.pin ? pinned_lkey : peer.odp_lkey();
    if (lkey == 0) return Fail("push lkey", "no local MR covers the blocks");
    std::printf("src: push %llu blocks into dst region 0x%llx rkey 0x%x (stride %llu B, lkey 0x%x, window %d)\n",
                (unsigned long long)n, (unsigned long long)region.addr, region.rkey,
                (unsigned long long)push_stride, lkey, a.outstanding);
    uint64_t next = 0, done = 0, bytes = 0;
    const int window = static_cast<int>(std::min<uint64_t>(a.outstanding, std::max<uint64_t>(n, 1)));
    const double t0 = Now();
    const double deadline = t0 + a.timeout_s;
    auto post = [&]() -> bool {
      const uint64_t i = next++;
      return peer.PostWrite(i, blocks[i], lkey, region.addr + recs[i].addr, region.rkey, recs[i].len, &err);
    };
    for (int s = 0; s < window && next < n; ++s)
      if (!post()) return Fail("PostWrite", err);
    std::vector<uint64_t> ids(window);
    std::unique_ptr<bool[]> failed(new bool[window]());
    PushDone pd{};
    while (done < n) {
      int c = peer.PollCompletions(window, ids.data(), failed.get(), &err);
      if (c < 0) return Fail("PollCompletions", err);
      if (c == 0) {
        if (Now() > deadline) {
          pd.status = 2;
          pd.written = done;
          pd.bytes = bytes;
          pd.secs = Now() - t0;
          WriteN(fd, &pd, sizeof pd);  // tell the dst to verify nothing, then fail here
          std::printf("SELFTEST FAIL src: push timeout after %ds with %llu/%llu written mode=push\n",
                      a.timeout_s, (unsigned long long)done, (unsigned long long)n);
          return 3;
        }
        continue;
      }
      for (int i = 0; i < c; ++i) {
        if (failed[i]) {
          pd.status = 1;
          pd.written = done;
          pd.bytes = bytes;
          pd.secs = Now() - t0;
          WriteN(fd, &pd, sizeof pd);
          return Fail("RDMA WRITE completion", err);
        }
        bytes += recs[ids[i]].len;
        ++done;
        if (next < n && !post()) return Fail("PostWrite", err);
      }
    }
    pd.status = 0;
    pd.written = done;
    pd.bytes = bytes;
    pd.secs = Now() - t0;
    if (!WriteN(fd, &pd, sizeof pd)) return Fail("send push done", std::strerror(errno));
    std::printf("src: push done written=%llu bytes=%llu secs=%.3f (blocks/s=%.0f MB/s=%.1f, wire view)\n",
                (unsigned long long)pd.written, (unsigned long long)pd.bytes, pd.secs, pd.written / pd.secs,
                pd.bytes / pd.secs / 1e6);
    std::fflush(stdout);
    if (!ReadN(fd, &ack, sizeof ack)) return Fail("recv ack", "EOF (dst died mid-verify?)");
  } else {
    // [ready] Same one-byte gate as the server handoff: the dst posts nothing until our QP is in
    // RTS (a READ at a responder still in INIT is dropped and costs a 67 ms ack-timeout retry).
    const uint8_t ready = 1;
    if (!WriteN(fd, &ready, sizeof ready)) return Fail("send ready", std::strerror(errno));
    // Blocks are readable from here on; the dst pulls while we just hold the memory (leases in the
    // real handoff). Nothing to do but wait for the ack.
    if (!ReadN(fd, &ack, sizeof ack)) return Fail("recv ack", "EOF (dst died mid-pull?)");
  }
  close(fd);
  std::printf("src: dst ack ok=%u blocks=%llu bytes=%llu bad_crc=%llu secs=%.3f\n", ack.ok,
              (unsigned long long)ack.blocks, (unsigned long long)ack.bytes,
              (unsigned long long)ack.bad_crc, ack.secs);
  if (ack.ok != 1 || ack.blocks != a.blocks || ack.bad_crc != 0) {
    std::printf("SELFTEST FAIL src: dst reported ok=%u blocks=%llu/%llu bad_crc=%llu mode=%s\n", ack.ok,
                (unsigned long long)ack.blocks, (unsigned long long)a.blocks,
                (unsigned long long)ack.bad_crc, ModeName(a.mode));
    return 1;
  }
  // bulk: ack.bytes is the region the dst read, so MB/s is the wire rate for the whole region;
  // the payload actually wanted is blocks x size (printed as payload_mb for the ratio).
  std::printf("SELFTEST OK blocks=%llu bytes=%llu secs=%.3f blocks/s=%.0f MB/s=%.1f payload_mb=%.1f (src view) mode=%s\n",
              (unsigned long long)ack.blocks, (unsigned long long)ack.bytes, ack.secs,
              ack.blocks / ack.secs, ack.bytes / ack.secs / 1e6, a.blocks * (double)a.size / 1e6,
              ModeName(a.mode));
  if (a.arena) {
    // Exercise Deallocate too (free-list push for every slot) and show the accounting closes.
    for (void* p : keep) arena->Deallocate(p);
    const rdma::ArenaStats st = arena->Stats();
    std::printf("src: arena after free: %s allocs=%llu frees=%llu in_use=%llu fallback_allocs=%llu\n",
                arena->Describe().c_str(), (unsigned long long)st.allocs, (unsigned long long)st.frees,
                (unsigned long long)st.bytes_in_use, (unsigned long long)st.fallback_allocs);
    if (st.bytes_in_use != 0 || st.allocs != st.frees) {
      std::printf("SELFTEST FAIL src: arena accounting did not close mode=%s\n", ModeName(a.mode));
      return 1;
    }
    peer.Close();  // before the device (shared_ptr order below would do it anyway)
  } else if (!a.thp) {
    for (void* p : keep) std::free(p);  // thp/arena pointers are not malloc's
  }
  return 0;
}

// ---------------------------------------------------------------------------------------------
// dst, pull: the production shape -- a sliding window of per-block READs into a small pinned pool.
int DstPull(const Args& a, int fd, rdma::RdmaPeer& peer, const std::string& ip, const rdma::RdmaEndpoint& theirs,
            const std::vector<BlockRec>& recs, uint32_t max_len) {
  std::string err;
  const uint64_t n = recs.size();
  // Receive pool: --outstanding slots of the largest block. Same shape as the server's pool
  // (128 x 256 KiB there); a slot is re-armed with the next block as soon as its READ completes.
  const int slots = static_cast<int>(std::min<uint64_t>(a.outstanding, std::max<uint64_t>(n, 1)));
  const size_t slot_len = max_len ? max_len : 8;
  std::vector<uint8_t> pool(static_cast<size_t>(slots) * slot_len);
  uint32_t lkey = 0;
  if (!peer.RegisterPinned(pool.data(), pool.size(), &lkey, &err)) return Fail("RegisterPinned", err);
  if (!peer.CreateQp(slots, &err)) return Fail("CreateQp", err);
  std::printf("dst: rdma %s local_ip=%s pool %d x %zu B\n", peer.Describe().c_str(), ip.c_str(), slots,
              slot_len);
  rdma::RdmaEndpoint mine = peer.Local();
  if (!WriteN(fd, &mine, sizeof mine)) return Fail("send dst endpoint", std::strerror(errno));
  if (!peer.Connect(theirs, &err)) return Fail("Connect", err);
  // [ready] Wait for the src to reach RTS before the first READ: it Connects right after reading
  // our endpoint (and prefetches), and a READ that arrives at a QP still in INIT is dropped and
  // retried only after the 67 ms ack timeout. The real handoff uses the same one-byte gate.
  uint8_t ready = 0;
  if (!ReadN(fd, &ready, sizeof ready) || ready != 1) return Fail("recv ready", "src did not reach RTS");

  // Sliding window: slot s holds block cur[s]; wr_id = slot index.
  std::vector<uint64_t> cur(slots, 0);
  uint64_t next = 0, done = 0, bad = 0, bytes = 0;
  const double t0 = Now();
  const double deadline = t0 + a.timeout_s;
  auto post = [&](int s) -> bool {
    cur[s] = next;
    const BlockRec& r = recs[next];
    ++next;
    return peer.PostRead(static_cast<uint64_t>(s), pool.data() + static_cast<size_t>(s) * slot_len, lkey,
                         r.addr, theirs.rkey, r.len, &err);
  };
  for (int s = 0; s < slots && next < n; ++s)
    if (!post(s)) return Fail("PostRead", err);
  std::vector<uint64_t> ids(slots);
  std::unique_ptr<bool[]> failed(new bool[slots]());
  while (done < n) {
    int c = peer.PollCompletions(slots, ids.data(), failed.get(), &err);
    if (c < 0) return Fail("PollCompletions", err);
    if (c == 0) {
      if (Now() > deadline) {
        std::printf("SELFTEST FAIL dst: timeout after %ds with %llu/%llu done mode=pull\n", a.timeout_s,
                    (unsigned long long)done, (unsigned long long)n);
        return 3;
      }
      continue;
    }
    for (int i = 0; i < c; ++i) {
      if (failed[i]) return Fail("RDMA READ completion", err);
      const int s = static_cast<int>(ids[i]);
      const uint64_t b = cur[s];
      const uint8_t* p = pool.data() + static_cast<size_t>(s) * slot_len;
      if (a.verify && !VerifyBlock(p, recs[b].len, b)) {
        ++bad;
        if (bad <= 5)
          std::printf("dst: CRC/pattern MISMATCH block %llu (addr 0x%llx len %u)\n",
                      (unsigned long long)b, (unsigned long long)recs[b].addr, recs[b].len);
      }
      bytes += recs[b].len;
      ++done;
      if (next < n && !post(s)) return Fail("PostRead", err);
    }
  }
  const double secs = Now() - t0;
  Ack ack{};
  ack.ok = (bad == 0 && done == n) ? 1 : 0;
  ack.blocks = done;
  ack.bytes = bytes;
  ack.bad_crc = bad;
  ack.secs = secs;
  if (!WriteN(fd, &ack, sizeof ack)) return Fail("send ack", std::strerror(errno));
  close(fd);
  if (ack.ok) {
    std::printf("SELFTEST OK blocks=%llu bytes=%llu secs=%.3f blocks/s=%.0f MB/s=%.1f (outstanding=%d verify=%d) mode=pull\n",
                (unsigned long long)done, (unsigned long long)bytes, secs, done / secs, bytes / secs / 1e6,
                slots, a.verify);
    return 0;
  }
  std::printf("SELFTEST FAIL dst: blocks=%llu/%llu bad_crc=%llu mode=pull\n", (unsigned long long)done,
              (unsigned long long)n, (unsigned long long)bad);
  return 1;
}

// dst, push: allocate + register the receive region for REMOTE_WRITE, grant it, wait for the src's
// done record, verify every block at the offset the src assigned. The dst never posts a WR.
int DstPush(const Args& a, int fd, rdma::RdmaPeer& peer, const std::string& ip, const rdma::RdmaEndpoint& theirs,
            const std::vector<BlockRec>& recs) {
  std::string err;
  const uint64_t n = recs.size();
  uint64_t region_len = 0;
  for (const auto& r : recs) region_len = std::max<uint64_t>(region_len, r.addr + r.len);
  if (region_len == 0) region_len = 64;
  // Decline (region_addr = 0) instead of dying on an allocation/registration failure so the src
  // prints the reason from its own side too; it must never Connect / WRITE into nothing.
  auto decline = [&](const char* what, const std::string& why) -> int {
    rdma::RdmaEndpoint none{};
    PushRegion none_region{};
    WriteN(fd, &none, sizeof none);
    WriteN(fd, &none_region, sizeof none_region);
    return Fail(what, why);
  };
  double t0 = Now();
  uint8_t* region = AllocRegion(region_len, &err);
  if (!region) return decline("AllocRegion", err);
  const double alloc_secs = Now() - t0;
  uint32_t lkey = 0, rkey = 0;
  t0 = Now();
  if (!peer.RegisterPinnedRemoteWrite(region, region_len, &lkey, &rkey, &err)) {
    std::free(region);
    return decline("RegisterPinnedRemoteWrite", err);
  }
  const double reg_secs = Now() - t0;
  // remote_write=true: without IBV_ACCESS_REMOTE_WRITE on OUR QP every incoming WRITE fails at
  // the requester with IBV_WC_REM_ACCESS_ERR even though the MR allows it.
  if (!peer.CreateQp(a.outstanding, &err, /*remote_write=*/true)) { peer.Close(); std::free(region); return decline("CreateQp", err); }
  std::printf("dst: rdma %s local_ip=%s region %.1f MB at %p rkey 0x%x (alloc+touch %.3fs, reg %.3fs)\n",
              peer.Describe().c_str(), ip.c_str(), region_len / 1e6, static_cast<void*>(region), rkey, alloc_secs, reg_secs);
  // Connect BEFORE granting the region: the src WRITEs as soon as it has the grant, and a WRITE
  // that reaches a responder still in INIT is dropped and retried only after the ack timeout.
  if (!peer.Connect(theirs, &err)) { peer.Close(); std::free(region); return decline("Connect", err); }
  rdma::RdmaEndpoint mine = peer.Local();
  PushRegion grant{reinterpret_cast<uint64_t>(region), rkey};
  if (!WriteN(fd, &mine, sizeof mine) || !WriteN(fd, &grant, sizeof grant))
    return Fail("send dst endpoint+region", std::strerror(errno));
  std::fflush(stdout);
  PushDone pd{};
  if (!ReadN(fd, &pd, sizeof pd)) return Fail("recv push done", "EOF (src died mid-push?)");
  std::printf("dst: src done status=%u written=%llu bytes=%llu secs=%.3f\n", pd.status,
              (unsigned long long)pd.written, (unsigned long long)pd.bytes, pd.secs);
  uint64_t bad = 0, bytes = 0, verified = 0;
  t0 = Now();
  if (pd.status == 0 && pd.written == n) {
    // The region is complete: verify in catalog order (this is the "insert pass" the server does).
    for (uint64_t b = 0; b < n; ++b) {
      const uint8_t* p = region + recs[b].addr;
      if (a.verify && !VerifyBlock(p, recs[b].len, b)) {
        ++bad;
        if (bad <= 5)
          std::printf("dst: CRC/pattern MISMATCH block %llu (off 0x%llx len %u)\n",
                      (unsigned long long)b, (unsigned long long)recs[b].addr, recs[b].len);
      }
      bytes += recs[b].len;
      ++verified;
    }
  }
  const double verify_secs = Now() - t0;
  Ack ack{};
  ack.ok = (pd.status == 0 && bad == 0 && verified == n) ? 1 : 0;
  ack.blocks = verified;
  ack.bytes = bytes;
  ack.bad_crc = bad;
  ack.secs = pd.secs;  // the transfer time is the src's; the dst only saw the end of it
  if (!WriteN(fd, &ack, sizeof ack)) return Fail("send ack", std::strerror(errno));
  close(fd);
  peer.Close();  // deregisters the region MR before the memory is freed
  std::free(region);
  if (ack.ok) {
    std::printf("SELFTEST OK blocks=%llu bytes=%llu secs=%.3f blocks/s=%.0f MB/s=%.1f (outstanding=%d verify=%d verify_secs=%.3f region_mb=%.1f) mode=push\n",
                (unsigned long long)verified, (unsigned long long)bytes, pd.secs, verified / pd.secs,
                bytes / pd.secs / 1e6, a.outstanding, a.verify, verify_secs, region_len / 1e6);
    return 0;
  }
  std::printf("SELFTEST FAIL dst: src status=%u written=%llu/%llu verified=%llu bad_crc=%llu mode=push\n",
              pd.status, (unsigned long long)pd.written, (unsigned long long)n, (unsigned long long)verified,
              (unsigned long long)bad);
  return 1;
}

// dst, bulk: READ the src's whole region in large pieces into one staging buffer, then verify every
// cataloged block at (addr - region_base). The per-block WR count of the pull becomes
// region_len / piece WRs; the price is reading the gaps too.
int DstBulk(const Args& a, int fd, rdma::RdmaPeer& peer, const std::string& ip, const rdma::RdmaEndpoint& theirs,
            const std::vector<BlockRec>& recs, uint64_t region_base, uint64_t region_len) {
  std::string err;
  const uint64_t n = recs.size();
  auto decline = [&](const char* what, const std::string& why) -> int {
    rdma::RdmaEndpoint none{};  // qpn == 0 => declined
    WriteN(fd, &none, sizeof none);
    return Fail(what, why);
  };
  if (region_len == 0 || region_base == 0) return decline("region", "src sent no region (needs --arena=1 or --pin=1)");
  if (region_len > (a.max_region_mb << 20))
    return decline("region bound", "src region " + std::to_string(region_len >> 20) + " MB above --max_region_mb=" +
                                       std::to_string((unsigned long long)a.max_region_mb));
  double t0 = Now();
  uint8_t* staging = AllocRegion(region_len, &err);
  if (!staging) return decline("AllocRegion(staging)", err);
  const double alloc_secs = Now() - t0;
  uint32_t lkey = 0;
  t0 = Now();
  if (!peer.RegisterPinned(staging, region_len, &lkey, &err)) { std::free(staging); return decline("RegisterPinned(staging)", err); }
  const double reg_secs = Now() - t0;
  const uint64_t piece = uint64_t(a.bulk_piece_mb) << 20;
  const uint64_t pieces = (region_len + piece - 1) / piece;
  const int window = static_cast<int>(std::min<uint64_t>(a.bulk_window, std::max<uint64_t>(pieces, 1)));
  if (!peer.CreateQp(window, &err)) { peer.Close(); std::free(staging); return decline("CreateQp", err); }
  std::printf("dst: rdma %s local_ip=%s staging %.1f MB at %p (alloc+touch %.3fs, reg %.3fs), %llu x %d MiB READs, window %d\n",
              peer.Describe().c_str(), ip.c_str(), region_len / 1e6, static_cast<void*>(staging), alloc_secs, reg_secs,
              (unsigned long long)pieces, a.bulk_piece_mb, window);
  rdma::RdmaEndpoint mine = peer.Local();
  if (!WriteN(fd, &mine, sizeof mine)) return Fail("send dst endpoint", std::strerror(errno));
  if (!peer.Connect(theirs, &err)) return Fail("Connect", err);
  uint8_t ready = 0;
  if (!ReadN(fd, &ready, sizeof ready) || ready != 1) return Fail("recv ready", "src did not reach RTS");

  // Contiguous pieces, wr_id = piece index, at most `window` in flight.
  uint64_t next = 0, done = 0;
  t0 = Now();
  const double deadline = t0 + a.timeout_s;
  auto post = [&]() -> bool {
    const uint64_t i = next++;
    const uint64_t off = i * piece;
    const uint32_t len = static_cast<uint32_t>(std::min<uint64_t>(piece, region_len - off));
    return peer.PostRead(i, staging + off, lkey, region_base + off, theirs.rkey, len, &err);
  };
  for (int s = 0; s < window && next < pieces; ++s)
    if (!post()) return Fail("PostRead", err);
  std::vector<uint64_t> ids(window);
  std::unique_ptr<bool[]> failed(new bool[window]());
  while (done < pieces) {
    int c = peer.PollCompletions(window, ids.data(), failed.get(), &err);
    if (c < 0) return Fail("PollCompletions", err);
    if (c == 0) {
      if (Now() > deadline) {
        std::printf("SELFTEST FAIL dst: timeout after %ds with %llu/%llu pieces done mode=bulk\n", a.timeout_s,
                    (unsigned long long)done, (unsigned long long)pieces);
        return 3;
      }
      continue;
    }
    for (int i = 0; i < c; ++i) {
      if (failed[i]) return Fail("RDMA READ completion", err);
      ++done;
      if (next < pieces && !post()) return Fail("PostRead", err);
    }
  }
  const double wire_secs = Now() - t0;
  // Filter pass: every cataloged block by offset. A record outside the region is what the server
  // would skip (a malloc-fallback block); here every block was checked to be inside at fill time,
  // so any skip is a failure.
  uint64_t bad = 0, skipped = 0, bytes = 0, verified = 0;
  t0 = Now();
  for (uint64_t b = 0; b < n; ++b) {
    const BlockRec& r = recs[b];
    if (r.addr < region_base || r.addr - region_base > region_len - r.len) { ++skipped; continue; }
    const uint8_t* p = staging + (r.addr - region_base);
    if (a.verify && !VerifyBlock(p, r.len, b)) {
      ++bad;
      if (bad <= 5)
        std::printf("dst: CRC/pattern MISMATCH block %llu (addr 0x%llx off 0x%llx len %u)\n",
                    (unsigned long long)b, (unsigned long long)r.addr, (unsigned long long)(r.addr - region_base), r.len);
    }
    bytes += r.len;
    ++verified;
  }
  const double verify_secs = Now() - t0;
  Ack ack{};
  ack.ok = (bad == 0 && skipped == 0 && verified == n) ? 1 : 0;
  ack.blocks = verified;
  ack.bytes = region_len;  // what actually crossed the wire
  ack.bad_crc = bad;
  ack.secs = wire_secs;
  if (!WriteN(fd, &ack, sizeof ack)) return Fail("send ack", std::strerror(errno));
  close(fd);
  peer.Close();  // deregisters staging before it is freed
  std::free(staging);
  if (ack.ok) {
    std::printf("SELFTEST OK blocks=%llu bytes=%llu secs=%.3f blocks/s=%.0f MB/s=%.1f (region_mb=%.1f payload_mb=%.1f pieces=%llu x %d MiB window=%d verify=%d verify_secs=%.3f) mode=bulk\n",
                (unsigned long long)verified, (unsigned long long)region_len, wire_secs, verified / wire_secs,
                region_len / wire_secs / 1e6, region_len / 1e6, bytes / 1e6, (unsigned long long)pieces,
                a.bulk_piece_mb, window, a.verify, verify_secs);
    return 0;
  }
  std::printf("SELFTEST FAIL dst: blocks=%llu/%llu skipped=%llu bad_crc=%llu mode=bulk\n", (unsigned long long)verified,
              (unsigned long long)n, (unsigned long long)skipped, (unsigned long long)bad);
  return 1;
}

int RunDst(const Args& a) {
  auto colon = a.connect.find(':');
  if (colon == std::string::npos) return Fail("args", "--connect=IP:PORT");
  std::string host = a.connect.substr(0, colon);
  int port = std::atoi(a.connect.c_str() + colon + 1);
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_port = htons(static_cast<uint16_t>(port));
  if (inet_pton(AF_INET, host.c_str(), &sin.sin_addr) != 1) return Fail("args", "bad ip " + host);
  if (connect(fd, reinterpret_cast<sockaddr*>(&sin), sizeof sin) != 0)
    return Fail("connect", std::strerror(errno));
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  const std::string ip = a.local_ip.empty() ? SockLocalIp(fd) : a.local_ip;

  uint8_t src_mode = 0;
  rdma::RdmaEndpoint theirs{};
  uint64_t n = 0, region_base = 0, region_len = 0;
  if (!ReadN(fd, &src_mode, sizeof src_mode) || !ReadN(fd, &theirs, sizeof theirs)) return Fail("recv endpoint", "EOF");
  if (src_mode != a.mode)
    return Fail("mode", std::string("src runs --mode=") + ModeName(src_mode) + ", this dst --mode=" + ModeName(a.mode));
  if (a.mode == kBulk && (!ReadN(fd, &region_base, sizeof region_base) || !ReadN(fd, &region_len, sizeof region_len)))
    return Fail("recv region", "EOF");
  if (!ReadN(fd, &n, sizeof n)) return Fail("recv catalog", "EOF");
  std::vector<BlockRec> recs(n);
  if (n && !ReadN(fd, recs.data(), n * sizeof(BlockRec))) return Fail("recv catalog", "EOF");
  uint32_t max_len = 0;
  uint64_t total_bytes = 0;
  for (const auto& r : recs) { max_len = std::max(max_len, r.len); total_bytes += r.len; }
  std::printf("dst: catalog %llu blocks, %.1f MB, max_len %u, src rkey 0x%x qpn %u mode=%s",
              (unsigned long long)n, total_bytes / 1e6, max_len, theirs.rkey, theirs.qpn, ModeName(a.mode));
  if (a.mode == kBulk)
    std::printf(", region 0x%llx + %.1f MB (fill %.1f%%)", (unsigned long long)region_base, region_len / 1e6,
                region_len ? 100.0 * total_bytes / region_len : 0.0);
  std::printf("\n");

  rdma::RdmaPeer peer;
  std::string err;
  if (!peer.Open(ip, &err)) return Fail("Open", err);
  if (a.mode == kPush) return DstPush(a, fd, peer, ip, theirs, recs);
  if (a.mode == kBulk) return DstBulk(a, fd, peer, ip, theirs, recs, region_base, region_len);
  return DstPull(a, fd, peer, ip, theirs, recs, max_len);
}

}  // namespace

int main(int argc, char** argv) {
  Args a;
  if (!ParseArgs(argc, argv, &a)) {
    std::fprintf(stderr,
                 "usage: rdma_selftest --role=src --listen=PORT [--mode=pull|push|bulk] [--blocks=N --size=B --spread=K --prefetch=0|1|2|3]\n"
                 "                     [--thp=0|1|2 --pin=0|1 | --arena=1]   (arena = PinnedArena + RdmaDevice::RegisterArena;\n"
                 "                                                            bulk needs --arena=1 or --thp=1 --pin=1)\n"
                 "       rdma_selftest --role=dst --connect=IP:PORT [--mode=pull|push|bulk] [--outstanding=64 --timeout_s=120 --verify=1]\n"
                 "                     [--bulk_window=8 --bulk_piece_mb=64 --max_region_mb=16384]   (bulk only)\n"
                 "       (both: --local_ip=A.B.C.D to override the RDMA device pick; both ends must use the same --mode)\n");
    return 64;
  }
  g_mode = a.mode;
  // A peer that failed and exited closes its socket; the other end's status write must return
  // EPIPE (-> its own SELFTEST FAIL line), not die on SIGPIPE without printing anything.
  std::signal(SIGPIPE, SIG_IGN);
  if (!rdma::RdmaPeer::Available()) return Fail("RdmaPeer::Available", "no verbs device (or built without HAVE_IBVERBS)");
  InitCrc32c();
  return a.role == "src" ? RunSrc(a) : RunDst(a);
}
