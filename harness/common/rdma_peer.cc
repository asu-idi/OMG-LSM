// harness/common/rdma_peer.cc — see rdma_peer.h for the why.
#include "rdma_peer.h"

#include <cerrno>
#include <cstdio>
#include <cstring>

#ifdef HAVE_IBVERBS
#include <arpa/inet.h>
#include <dirent.h>
#include <ifaddrs.h>
#include <infiniband/verbs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <fstream>
#include <random>
#endif

namespace rdma {

#ifdef HAVE_IBVERBS

namespace {

// The verbs context/PD and the device/port/GID pick, shared verbatim between a standalone RdmaPeer
// (which owns one) and an RdmaDevice (which owns one that many peers borrow).
struct DeviceState {
  ibv_context* ctx = nullptr;
  ibv_pd* pd = nullptr;
  ibv_device_attr dev_attr{};
  std::string ibdev, netdev, local_ip;
  uint8_t port = 1;
  int gid_index = -1;
  ibv_gid gid{};
  int max_rd_atomic = 16;
};

std::string Errno(const std::string& what, int e) {
  return what + ": " + std::strerror(e) + " (errno " + std::to_string(e) + ")";
}

// netdev name -> IPv4 dotted string(s) from getifaddrs(); returns the netdev holding `ip`, or "".
std::string NetdevHoldingIp(const std::string& ip) {
  struct ifaddrs* ifa = nullptr;
  if (getifaddrs(&ifa) != 0) return "";
  std::string found;
  for (struct ifaddrs* p = ifa; p; p = p->ifa_next) {
    if (!p->ifa_addr || p->ifa_addr->sa_family != AF_INET || !p->ifa_name) continue;
    char buf[INET_ADDRSTRLEN];
    const auto* sin = reinterpret_cast<const sockaddr_in*>(p->ifa_addr);
    if (!inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof buf)) continue;
    if (ip == buf) { found = p->ifa_name; break; }
  }
  freeifaddrs(ifa);
  return found;
}

// /sys/class/infiniband/<dev>/device/net/ lists the netdev(s) backing an RDMA device (mlx5: one per
// port). Missing directory (e.g. a virtual device) => empty list; the caller then falls back to a
// GID-table match, which is what ultimately matters for RoCE.
std::vector<std::string> NetdevsOf(const std::string& ibdev) {
  std::vector<std::string> out;
  std::string dir = "/sys/class/infiniband/" + ibdev + "/device/net";
  DIR* d = opendir(dir.c_str());
  if (!d) return out;
  while (struct dirent* e = readdir(d)) {
    if (e->d_name[0] == '.') continue;
    out.emplace_back(e->d_name);
  }
  closedir(d);
  return out;
}

// "RoCE v2" / "IB/RoCE v1" / "" (file absent on old kernels).
std::string GidTypeOf(const std::string& ibdev, uint8_t port, int idx) {
  std::string path = "/sys/class/infiniband/" + ibdev + "/ports/" + std::to_string(port) +
                     "/gid_attrs/types/" + std::to_string(idx);
  std::ifstream f(path);
  std::string s;
  if (!f) return s;
  std::getline(f, s);
  while (!s.empty() && (s.back() == '\n' || s.back() == '\r' || s.back() == ' ')) s.pop_back();
  return s;
}

bool Ipv4MappedGid(const std::string& ip, ibv_gid* g) {
  in_addr a{};
  if (inet_pton(AF_INET, ip.c_str(), &a) != 1) return false;
  std::memset(g, 0, sizeof *g);
  g->raw[10] = 0xff;
  g->raw[11] = 0xff;
  std::memcpy(&g->raw[12], &a, 4);
  return true;
}

// Scan port 1's GID table for the IPv4-mapped GID of `ip`; prefer the entry typed "RoCE v2" (v2 is
// routable UDP/4791 and is what both CNs run; v1 would silently fail to connect across the switch).
// Returns the index or -1.
int FindGidIndex(ibv_context* ctx, const std::string& ibdev, uint8_t port, const ibv_gid& want) {
  ibv_port_attr pattr{};
  if (ibv_query_port(ctx, port, &pattr) != 0) return -1;
  int fallback = -1;
  for (int i = 0; i < pattr.gid_tbl_len; ++i) {
    ibv_gid g{};
    if (ibv_query_gid(ctx, port, i, &g) != 0) continue;
    if (std::memcmp(g.raw, want.raw, 16) != 0) continue;
    std::string t = GidTypeOf(ibdev, port, i);
    if (t == "RoCE v2") return i;
    if (fallback < 0) fallback = i;
  }
  return fallback;
}

void CloseDevice(DeviceState* d) {
  if (d->pd) { ibv_dealloc_pd(d->pd); d->pd = nullptr; }
  if (d->ctx) { ibv_close_device(d->ctx); d->ctx = nullptr; }
  d->gid_index = -1;
}

// Device/port/GID pick + context + PD. On failure *d is left closed.
bool OpenDevice(const std::string& local_ip, DeviceState* d, std::string* err) {
  if (d->ctx) { *err = "already open"; return false; }
  ibv_gid want{};
  if (!Ipv4MappedGid(local_ip, &want)) { *err = "bad local ip '" + local_ip + "'"; return false; }
  const std::string netdev = NetdevHoldingIp(local_ip);
  int n = 0;
  ibv_device** list = ibv_get_device_list(&n);
  if (!list || n == 0) {
    if (list) ibv_free_device_list(list);
    *err = "no RDMA devices (ibv_get_device_list)";
    return false;
  }
  // Pass 1: the device whose sysfs netdev list contains the netdev that holds local_ip.
  // Pass 2: any device whose port-1 GID table contains local_ip's IPv4-mapped GID.
  std::string tried;
  for (int pass = 0; pass < 2 && !d->ctx; ++pass) {
    for (int i = 0; i < n; ++i) {
      const std::string name = ibv_get_device_name(list[i]);
      if (pass == 0) {
        if (netdev.empty()) break;
        auto nds = NetdevsOf(name);
        if (std::find(nds.begin(), nds.end(), netdev) == nds.end()) continue;
      }
      ibv_context* ctx = ibv_open_device(list[i]);
      if (!ctx) { tried += name + "(open failed) "; continue; }
      int gidx = FindGidIndex(ctx, name, 1, want);
      if (gidx < 0) { tried += name + "(no gid for " + local_ip + ") "; ibv_close_device(ctx); continue; }
      d->ctx = ctx;
      d->ibdev = name;
      d->netdev = netdev;
      d->local_ip = local_ip;
      d->gid_index = gidx;
      d->gid = want;
      break;
    }
  }
  ibv_free_device_list(list);
  if (!d->ctx) {
    *err = "no RDMA device carries " + local_ip + " (netdev='" + netdev + "'; tried: " + tried + ")";
    return false;
  }
  if (ibv_query_device(d->ctx, &d->dev_attr) != 0) {
    *err = Errno("ibv_query_device", errno);
    CloseDevice(d);
    return false;
  }
  // 16 is what ib_read_bw used for the 10.5 GB/s number; clamp to the device if it offers less.
  d->max_rd_atomic = std::max(1, std::min({16, d->dev_attr.max_qp_rd_atom,
                                              d->dev_attr.max_qp_init_rd_atom}));
  d->pd = ibv_alloc_pd(d->ctx);
  if (!d->pd) {
    *err = Errno("ibv_alloc_pd", errno);
    CloseDevice(d);
    return false;
  }
  return true;
}

std::string DescribeDevice(const DeviceState& d) {
  if (!d.ctx) return "(not open)";
  return d.ibdev + "/port" + std::to_string(d.port) + "/gid" + std::to_string(d.gid_index) + " (" +
         (d.netdev.empty() ? "?" : d.netdev) + ", rd_atomic " + std::to_string(d.max_rd_atomic) +
         ", sge " + std::to_string(std::max(1, d.dev_attr.max_sge)) + ")";
}

double NowSec() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

std::string RlimStr(rlim_t v) {
  return v == RLIM_INFINITY ? std::string("unlimited") : std::to_string((unsigned long long)v) + " B";
}

}  // namespace

// ---- RdmaDevice --------------------------------------------------------------------------------

struct RdmaDevice::Impl {
  DeviceState dev;
  ibv_mr* arena_mr = nullptr;
  const void* arena_base = nullptr;
  size_t arena_len = 0;
  double reg_secs = 0;
  ibv_mr* recv_mr = nullptr;     // [recv region] LOCAL_WRITE|REMOTE_WRITE, process lifetime
  size_t recv_len = 0;
  std::vector<ibv_mr*> extra_mrs;  // [memtable block 2026-09-24] RegisterExtraRegion(), process lifetime
  size_t extra_len = 0;            // bytes pinned by extra_mrs (for the memlock sum)
};

RdmaDevice::RdmaDevice() : impl_(new Impl) {}

RdmaDevice::~RdmaDevice() {
  for (ibv_mr* m : impl_->extra_mrs) ibv_dereg_mr(m);   // [memtable block] extras first
  impl_->extra_mrs.clear();
  if (impl_->recv_mr) { ibv_dereg_mr(impl_->recv_mr); impl_->recv_mr = nullptr; }
  if (impl_->arena_mr) { ibv_dereg_mr(impl_->arena_mr); impl_->arena_mr = nullptr; }
  CloseDevice(&impl_->dev);
}

// A pinned MR counts against RLIMIT_MEMLOCK (unless the process has CAP_IPC_LOCK). Node 53's soft
// limit is unlimited, node 54's is 7.8 GiB with the hard limit still being checked, so raise the
// soft limit as far as an unprivileged process may (= the hard limit) before registering, and
// say which limit blocked us if the registration is still refused. `len` = bytes about to be
// pinned by THIS registration (the kernel checks the cumulative pinned total, so an earlier
// arena MR still counts; the message names the limits so the operator can do that sum).
static std::string RaiseMemlockFor(size_t len, struct rlimit* rl_out) {
  struct rlimit rl{};
  std::string lim_note = "memlock limits unknown (getrlimit failed)";
  if (getrlimit(RLIMIT_MEMLOCK, &rl) == 0) {
    if (rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur < len) {
      struct rlimit want = rl;
      want.rlim_cur = rl.rlim_max;
      if (setrlimit(RLIMIT_MEMLOCK, &want) == 0) {
        lim_note = "raised soft RLIMIT_MEMLOCK " + RlimStr(rl.rlim_cur) + " -> " + RlimStr(want.rlim_cur) +
                   " (hard " + RlimStr(rl.rlim_max) + ")";
        rl = want;
      } else {
        lim_note = "setrlimit(RLIMIT_MEMLOCK soft=hard=" + RlimStr(rl.rlim_max) + ") failed: " +
                   std::strerror(errno);
      }
    } else {
      lim_note = "memlock soft " + RlimStr(rl.rlim_cur) + " hard " + RlimStr(rl.rlim_max);
    }
  }
  *rl_out = rl;
  return lim_note;
}

// [push src 2026-09-27] see rdma_peer.h. The pin source registers heap spans on a per-handoff peer
// (RegisterPinned never raises the limit itself), so it asks for the raise explicitly with the
// process-wide total it is about to reach.
bool RaiseMemlockAtLeast(size_t bytes, std::string* note) {
  struct rlimit rl{};
  *note = RaiseMemlockFor(bytes, &rl);
  return rl.rlim_cur == RLIM_INFINITY || rl.rlim_cur >= bytes;
}

bool RdmaDevice::RegisterRecvRegion(void* base, size_t len, uint32_t* lkey, uint32_t* rkey,
                                    std::string* err) {
  if (!impl_->dev.pd) { *err = "device not open"; return false; }
  if (impl_->recv_mr) { *err = "recv region already registered on this device"; return false; }
  if (!base || len == 0) { *err = "empty recv region"; return false; }
  struct rlimit rl{};
  const std::string lim_note = RaiseMemlockFor(len + impl_->arena_len + impl_->extra_len, &rl);
  // REMOTE_WRITE requires LOCAL_WRITE (verbs rule). The region is pre-touched by the caller, so
  // this is the fast get_user_pages walk; it is never remotely READable.
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, base, len, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  if (!mr) {
    const int e = errno;
    *err = Errno("ibv_reg_mr(recv region " + std::to_string(len) + " B pinned remote-write)", e) +
           " on " + impl_->dev.ibdev + ": arena (" + std::to_string(impl_->arena_len >> 20) +
           " MiB) + recv region (" + std::to_string(len >> 20) +
           " MiB) must fit RLIMIT_MEMLOCK [" + lim_note + "]";
    return false;
  }
  impl_->recv_mr = mr;
  impl_->recv_len = len;
  *lkey = mr->lkey;
  *rkey = mr->rkey;
  return true;
}

bool RdmaDevice::has_recv_region() const { return impl_->recv_mr != nullptr; }

// [memtable block 2026-09-24] Same shape as RegisterRecvRegion, but any number of them and the
// access flags are the caller's (the memtable pool is written by the peer on the destination and
// only read locally on the source, yet both sides register REMOTE_WRITE so one binary serves both
// roles). The memlock sum names every region already pinned on this device.
bool RdmaDevice::RegisterExtraRegion(void* base, size_t len, bool remote_write, uint32_t* lkey,
                                     uint32_t* rkey, std::string* err) {
  if (!impl_->dev.pd) { *err = "device not open"; return false; }
  if (!base || len == 0) { *err = "empty extra region"; return false; }
  struct rlimit rl{};
  const std::string lim_note =
      RaiseMemlockFor(len + impl_->arena_len + impl_->recv_len + impl_->extra_len, &rl);
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, base, len,
                          IBV_ACCESS_LOCAL_WRITE | (remote_write ? IBV_ACCESS_REMOTE_WRITE : 0));
  if (!mr) {
    const int e = errno;
    *err = Errno("ibv_reg_mr(extra region " + std::to_string(len) + " B pinned" +
                 (remote_write ? " remote-write" : "") + ")", e) +
           " on " + impl_->dev.ibdev + ": arena (" + std::to_string(impl_->arena_len >> 20) +
           " MiB) + recv region (" + std::to_string(impl_->recv_len >> 20) +
           " MiB) + earlier extra regions (" + std::to_string(impl_->extra_len >> 20) +
           " MiB) + this region (" + std::to_string(len >> 20) +
           " MiB) must fit RLIMIT_MEMLOCK [" + lim_note + "]";
    return false;
  }
  impl_->extra_mrs.push_back(mr);
  impl_->extra_len += len;
  *lkey = mr->lkey;
  *rkey = mr->rkey;
  return true;
}

std::shared_ptr<RdmaDevice> RdmaDevice::Open(const std::string& local_ip, std::string* err) {
  std::shared_ptr<RdmaDevice> d(new RdmaDevice());
  if (!OpenDevice(local_ip, &d->impl_->dev, err)) return nullptr;
  return d;
}

bool RdmaDevice::RegisterArena(const void* base, size_t len, std::string* err, bool remote_write) {
  if (!impl_->dev.pd) { *err = "device not open"; return false; }
  if (impl_->arena_mr) { *err = "arena already registered on this device"; return false; }
  if (!base || len == 0) { *err = "empty arena"; return false; }
  struct rlimit rl{};
  // see the helper above; + the extras so registration order does not matter for the sum
  const std::string lim_note = RaiseMemlockFor(len + impl_->extra_len, &rl);
  const double t0 = NowSec();
  // LOCAL_WRITE is required alongside REMOTE_READ by some providers and is harmless (the arena is
  // the cache's writable memory anyway). ibv_reg_mr pins with get_user_pages: with the arena
  // pre-touched and THP-backed this is the 0.030-0.048 s / 3.3 GB walk, with 4 KiB pages 0.6 s.
  // [warmup insert 2026-09-23] remote_write: rdma_push lands blocks directly in the DESTINATION's
  // arena slots (the block cache then owns them, no copy), so its arena MR must accept the peer's
  // WRITEs. Off by default (pull/bulk arms keep the source's live cache remotely read-only).
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, const_cast<void*>(base), len,
                          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
                              (remote_write ? IBV_ACCESS_REMOTE_WRITE : 0));
  if (!mr) {
    const int e = errno;
    std::string why;
    if (rl.rlim_max != RLIM_INFINITY && rl.rlim_max < len) {
      why = "the HARD RLIMIT_MEMLOCK (" + RlimStr(rl.rlim_max) + ") is below the arena; raise it in "
            "/etc/security/limits.conf (memlock unlimited) or run with CAP_IPC_LOCK";
    } else if (rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur < len) {
      why = "the SOFT RLIMIT_MEMLOCK (" + RlimStr(rl.rlim_cur) + ") is below the arena and could not be raised";
    } else {
      why = "memlock limits suffice; check dmesg (mlx5 pinning/ODP errors) and free memory";
    }
    *err = Errno("ibv_reg_mr(arena " + std::to_string(len) + " B pinned remote-read)", e) + " on " +
           impl_->dev.ibdev + ": " + why + " [" + lim_note + "]";
    return false;
  }
  impl_->reg_secs = NowSec() - t0;
  impl_->arena_mr = mr;
  impl_->arena_base = base;
  impl_->arena_len = len;
  return true;
}

bool RdmaDevice::has_arena() const { return impl_->arena_mr != nullptr; }
uint32_t RdmaDevice::arena_rkey() const { return impl_->arena_mr ? impl_->arena_mr->rkey : 0; }
uint32_t RdmaDevice::arena_lkey() const { return impl_->arena_mr ? impl_->arena_mr->lkey : 0; }
const void* RdmaDevice::arena_base() const { return impl_->arena_base; }
size_t RdmaDevice::arena_len() const { return impl_->arena_len; }
size_t RdmaDevice::pinned_bytes() const {   // [push src 2026-09-27] the memlock sum the Register* calls use
  return impl_->arena_len + impl_->recv_len + impl_->extra_len;
}
bool RdmaDevice::ArenaContains(const void* p, size_t len) const {
  if (!impl_->arena_mr) return false;
  const uintptr_t b = reinterpret_cast<uintptr_t>(impl_->arena_base);
  const uintptr_t u = reinterpret_cast<uintptr_t>(p);
  return u >= b && len <= impl_->arena_len && u - b <= impl_->arena_len - len;
}
const std::string& RdmaDevice::local_ip() const { return impl_->dev.local_ip; }
int RdmaDevice::max_sge() const { return std::max(1, impl_->dev.dev_attr.max_sge); }

std::string RdmaDevice::Describe() const {
  std::string s = DescribeDevice(impl_->dev);
  if (impl_->arena_mr) {
    char buf[96];
    std::snprintf(buf, sizeof buf, " arena=%lluMB rkey=0x%x reg=%.3fs",
                  (unsigned long long)(impl_->arena_len >> 20), impl_->arena_mr->rkey, impl_->reg_secs);
    s += buf;
  }
  return s;
}

// ---- RdmaPeer ----------------------------------------------------------------------------------

// Everything verbs-typed lives here so the public header stays dependency-free.
struct RdmaPeer::Impl {
  std::shared_ptr<RdmaDevice> shared;    // set => dev is a COPY of shared's state and is not ours to close
  DeviceState dev;
  ibv_cq* cq = nullptr;
  ibv_qp* qp = nullptr;
  ibv_mr* odp_mr = nullptr;              // source (odp fallback): whole address space (implicit ODP)
  std::vector<ibv_mr*> pinned;           // destination: receive pool + one-off buffers
  uint32_t psn = 0;
  int max_outstanding = 0;
  int max_send_sge = 1;                  // [push src 2026-09-27] the QP's gather width (PostWriteGatherV bound)
};

namespace {
uint32_t RandomPsn() {
  std::random_device rd;
  return rd() & 0xffffffU;  // 24-bit PSN
}
}  // namespace

RdmaPeer::RdmaPeer() : impl_(new Impl) {}

RdmaPeer::RdmaPeer(std::shared_ptr<RdmaDevice> dev) : impl_(new Impl) {
  impl_->shared = std::move(dev);
  if (impl_->shared) {
    impl_->dev = impl_->shared->impl_->dev;  // borrows ctx/pd; Close() leaves them alone
    impl_->psn = RandomPsn();
  }
}

RdmaPeer::~RdmaPeer() { Close(); }

bool RdmaPeer::Available() {
  int n = 0;
  ibv_device** list = ibv_get_device_list(&n);
  if (!list) return false;
  ibv_free_device_list(list);
  return n > 0;
}

bool RdmaPeer::Open(const std::string& local_ip, std::string* err) {
  if (impl_->shared) {
    // Built on the process-wide device: nothing to open, just refuse a mismatching wire (the RDMA
    // path must follow the TCP bootstrap's interface, and the arena MR lives in the device's PD).
    if (!impl_->dev.ctx) { *err = "shared device is closed"; return false; }
    if (local_ip != impl_->dev.local_ip) {
      *err = "peer is bound to the shared device on " + impl_->dev.local_ip + ", not " + local_ip;
      return false;
    }
    return true;
  }
  if (!OpenDevice(local_ip, &impl_->dev, err)) return false;
  impl_->psn = RandomPsn();
  return true;
}

bool RdmaPeer::RegisterImplicitOdp(std::string* err) {
  if (!impl_->dev.pd) { *err = "not open"; return false; }
  if (impl_->odp_mr) return true;
  // addr=nullptr + length=SIZE_MAX + ON_DEMAND = implicit ODP: the MR covers the whole process
  // address space and the NIC faults pages in on first access. The odp fallback's one registration:
  // block-cache payloads live wherever the allocator put them. (Default mode uses the arena MR of
  // the shared device instead; see rdma_peer.h for the 2026-09-23 numbers that made ODP the fallback.)
  impl_->odp_mr = ibv_reg_mr(impl_->dev.pd, nullptr, SIZE_MAX,
                             IBV_ACCESS_ON_DEMAND | IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
  if (!impl_->odp_mr) {
    *err = Errno("ibv_reg_mr(implicit ODP)", errno) + " on " + impl_->dev.ibdev +
           " (device lacks ODP_SUPPORT_IMPLICIT or kernel ODP disabled)";
    return false;
  }
  return true;
}

bool RdmaPeer::RegisterPinned(void* addr, size_t len, uint32_t* lkey, std::string* err) {
  if (!impl_->dev.pd) { *err = "not open"; return false; }
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, addr, len, IBV_ACCESS_LOCAL_WRITE);
  if (!mr) {
    *err = Errno("ibv_reg_mr(pinned " + std::to_string(len) + "B)", errno);
    return false;
  }
  impl_->pinned.push_back(mr);
  *lkey = mr->lkey;
  return true;
}

bool RdmaPeer::RegisterPinnedRemote(void* addr, size_t len, uint32_t* lkey, uint32_t* rkey,
                                    std::string* err) {
  if (!impl_->dev.pd) { *err = "not open"; return false; }
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, addr, len, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
  if (!mr) {
    *err = Errno("ibv_reg_mr(pinned remote-read " + std::to_string(len) + "B)", errno);
    return false;
  }
  impl_->pinned.push_back(mr);
  *lkey = mr->lkey;
  *rkey = mr->rkey;
  return true;
}

bool RdmaPeer::RegisterPinnedRemoteWrite(void* addr, size_t len, uint32_t* lkey, uint32_t* rkey,
                                         std::string* err) {
  if (!impl_->dev.pd) { *err = "not open"; return false; }
  // REMOTE_WRITE requires LOCAL_WRITE (verbs rule; ibv_reg_mr returns EINVAL otherwise). The region
  // is the destination's staging area for pushed blocks; it is never remotely READable.
  ibv_mr* mr = ibv_reg_mr(impl_->dev.pd, addr, len, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  if (!mr) {
    *err = Errno("ibv_reg_mr(pinned remote-write " + std::to_string(len) + "B)", errno);
    return false;
  }
  impl_->pinned.push_back(mr);
  *lkey = mr->lkey;
  *rkey = mr->rkey;
  return true;
}

bool RdmaPeer::UnregisterPinned(uint32_t lkey, std::string* err) {
  for (auto it = impl_->pinned.begin(); it != impl_->pinned.end(); ++it) {
    if ((*it)->lkey != lkey) continue;
    int rc = ibv_dereg_mr(*it);
    impl_->pinned.erase(it);
    if (rc != 0) { *err = Errno("ibv_dereg_mr", rc); return false; }
    return true;
  }
  *err = "lkey not registered here";
  return false;
}

bool RdmaPeer::CreateQp(int max_outstanding, std::string* err, bool remote_write,
                        int max_send_sge) {
  if (!impl_->dev.pd) { *err = "not open"; return false; }
  if (impl_->qp) { *err = "qp already created"; return false; }
  if (max_outstanding < 1) max_outstanding = 1;
  impl_->max_outstanding = max_outstanding;
  // 2x depth: the puller keeps max_outstanding READs posted and re-posts as soon as it polls a
  // completion, so up to 2x WRs may be resident between the post and the poll of the previous batch.
  const int depth = max_outstanding * 2;
  impl_->cq = ibv_create_cq(impl_->dev.ctx, depth, nullptr, nullptr, 0);
  if (!impl_->cq) { *err = Errno("ibv_create_cq", errno); return false; }
  ibv_qp_init_attr ia{};
  ia.send_cq = impl_->cq;
  ia.recv_cq = impl_->cq;
  ia.qp_type = IBV_QPT_RC;
  ia.sq_sig_all = 0;  // PostRead/PostWrite set IBV_SEND_SIGNALED themselves
  ia.cap.max_send_wr = depth;
  ia.cap.max_recv_wr = 1;  // never receives (one-sided only) but some providers reject 0
  // [push gather 2026-09-23] 1 everywhere except the rdma_push source (PostWriteGather runs).
  ia.cap.max_send_sge =
      static_cast<uint32_t>(std::max(1, std::min(max_send_sge, impl_->dev.dev_attr.max_sge)));
  ia.cap.max_recv_sge = 1;
  ia.cap.max_inline_data = 0;
  const int send_sge = static_cast<int>(ia.cap.max_send_sge);   // [push src] before create may rewrite cap
  impl_->qp = ibv_create_qp(impl_->dev.pd, &ia);
  if (!impl_->qp) { *err = Errno("ibv_create_qp", errno); return false; }
  impl_->max_send_sge = send_sge;
  ibv_qp_attr a{};
  a.qp_state = IBV_QPS_INIT;
  a.pkey_index = 0;
  a.port_num = impl_->dev.port;
  // REMOTE_READ on the QP is what lets the peer READ through our rkey (source side); the puller
  // gets it too — harmless, and keeps both ends symmetric. REMOTE_WRITE is opt-in (the rdma_push
  // destination only): a QP never meant to receive WRITEs stays closed to them, so a stray or
  // mis-addressed WRITE from a peer fails at the NIC instead of landing in our memory.
  a.qp_access_flags = IBV_ACCESS_REMOTE_READ | IBV_ACCESS_LOCAL_WRITE |
                      (remote_write ? IBV_ACCESS_REMOTE_WRITE : 0);
  int rc = ibv_modify_qp(impl_->qp, &a,
                         IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
  if (rc != 0) { *err = Errno("ibv_modify_qp(INIT)", rc); return false; }
  return true;
}

RdmaEndpoint RdmaPeer::Local() const {
  RdmaEndpoint e{};
  std::memcpy(e.gid, impl_->dev.gid.raw, 16);
  e.qpn = impl_->qp ? impl_->qp->qp_num : 0;
  e.psn = impl_->psn;
  // This peer's own ODP MR wins (only registered in odp mode, where the catalog holds heap
  // addresses); otherwise the shared device's arena rkey (default arena mode); otherwise 0.
  if (impl_->odp_mr) e.rkey = impl_->odp_mr->rkey;
  else if (impl_->shared && impl_->shared->has_arena()) e.rkey = impl_->shared->arena_rkey();
  else e.rkey = 0;
  e.reserved = 0;
  return e;
}

uint32_t RdmaPeer::odp_rkey() const { return impl_->odp_mr ? impl_->odp_mr->rkey : 0; }
uint32_t RdmaPeer::odp_lkey() const { return impl_->odp_mr ? impl_->odp_mr->lkey : 0; }
std::shared_ptr<RdmaDevice> RdmaPeer::device() const { return impl_->shared; }
int RdmaPeer::max_sge() const { return std::max(1, impl_->dev.dev_attr.max_sge); }

bool RdmaPeer::Connect(const RdmaEndpoint& remote, std::string* err) {
  if (!impl_->qp) { *err = "no qp"; return false; }
  ibv_qp_attr a{};
  a.qp_state = IBV_QPS_RTR;
  // Path MTU = this port's active MTU, capped at 4096. The lab ports (netdev MTU 9000) report active_mtu 4096, so
  // the lab path is unchanged. Chameleon's VLANs pass only 1500-byte frames (active_mtu 1024); a fixed 4096 there
  // makes every RDMA READ fail with "transport retry counter exceeded" (2026-10-19).
  ibv_port_attr pattr{};
  a.path_mtu = (ibv_query_port(impl_->dev.ctx, impl_->dev.port, &pattr) == 0 && pattr.active_mtu < IBV_MTU_4096)
                   ? pattr.active_mtu
                   : IBV_MTU_4096;
  a.dest_qp_num = remote.qpn;
  a.rq_psn = remote.psn;
  a.max_dest_rd_atomic = static_cast<uint8_t>(impl_->dev.max_rd_atomic);
  a.min_rnr_timer = 12;
  a.ah_attr.is_global = 1;  // RoCE always addresses by GID (GRH), never by LID
  std::memcpy(a.ah_attr.grh.dgid.raw, remote.gid, 16);
  a.ah_attr.grh.sgid_index = static_cast<uint8_t>(impl_->dev.gid_index);
  a.ah_attr.grh.hop_limit = 64;
  a.ah_attr.grh.traffic_class = 0;
  a.ah_attr.grh.flow_label = 0;
  a.ah_attr.dlid = 0;
  a.ah_attr.sl = 0;
  a.ah_attr.src_path_bits = 0;
  a.ah_attr.port_num = impl_->dev.port;
  int rc = ibv_modify_qp(impl_->qp, &a,
                         IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                             IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
  if (rc != 0) { *err = Errno("ibv_modify_qp(RTR)", rc); return false; }
  std::memset(&a, 0, sizeof a);
  a.qp_state = IBV_QPS_RTS;
  a.timeout = 14;   // ~0.27 s ack timeout: local link, generous
  a.retry_cnt = 7;
  a.rnr_retry = 7;  // infinite RNR retry; the responder never posts receives anyway
  a.sq_psn = impl_->psn;
  a.max_rd_atomic = static_cast<uint8_t>(impl_->dev.max_rd_atomic);
  rc = ibv_modify_qp(impl_->qp, &a,
                     IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY |
                         IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
  if (rc != 0) { *err = Errno("ibv_modify_qp(RTS)", rc); return false; }
  return true;
}

bool RdmaPeer::PostRead(uint64_t wr_id, void* local, uint32_t lkey, uint64_t remote_addr,
                        uint32_t rkey, uint32_t len, std::string* err) {
  if (!impl_->qp) { *err = "no qp"; return false; }
  ibv_sge sg{};
  sg.addr = reinterpret_cast<uintptr_t>(local);
  sg.length = len;
  sg.lkey = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = &sg;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_RDMA_READ;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = remote_addr;
  wr.wr.rdma.rkey = rkey;
  ibv_send_wr* bad = nullptr;
  int rc = ibv_post_send(impl_->qp, &wr, &bad);
  if (rc != 0) {
    *err = Errno("ibv_post_send(RDMA_READ)", rc) +
           (rc == ENOMEM ? " (send queue full: more than max_outstanding*2 in flight)" : "");
    return false;
  }
  return true;
}

bool RdmaPeer::PostWrite(uint64_t wr_id, const void* local, uint32_t lkey, uint64_t remote_addr,
                         uint32_t rkey, uint32_t len, std::string* err) {
  if (!impl_->qp) { *err = "no qp"; return false; }
  ibv_sge sg{};
  sg.addr = reinterpret_cast<uintptr_t>(local);
  sg.length = len;
  sg.lkey = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = &sg;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_RDMA_WRITE;
  // Signaled per WR (no IBV_SEND_INLINE even for small blocks: inline would make the CPU copy the
  // payload into the WQE, i.e. exactly the per-byte source work the push is meant to avoid; the NIC
  // gathers from the arena instead).
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = remote_addr;
  wr.wr.rdma.rkey = rkey;
  ibv_send_wr* bad = nullptr;
  int rc = ibv_post_send(impl_->qp, &wr, &bad);
  if (rc != 0) {
    *err = Errno("ibv_post_send(RDMA_WRITE)", rc) +
           (rc == ENOMEM ? " (send queue full: more than max_outstanding*2 in flight)" : "");
    return false;
  }
  return true;
}

// [push gather 2026-09-23] see rdma_peer.h. Same flags as PostWrite (signaled, no inline); the
// NIC concatenates the SGEs into one contiguous remote write of nseg*seg_len bytes.
bool RdmaPeer::PostWriteGather(uint64_t wr_id, const void* const* local_addrs, uint32_t seg_len,
                               int nseg, uint32_t lkey, uint64_t remote_addr, uint32_t rkey,
                               std::string* err) {
  if (!impl_->qp) { *err = "no qp"; return false; }
  constexpr int kMaxGatherSge = 64;   // == MIG_WARMUP_GATHER_MAX's upper bound in server_main
  if (nseg < 1 || nseg > kMaxGatherSge || nseg > max_sge()) {
    *err = "PostWriteGather: nseg " + std::to_string(nseg) + " outside [1, min(64, max_sge " +
           std::to_string(max_sge()) + ")]";
    return false;
  }
  ibv_sge sg[kMaxGatherSge];
  for (int k = 0; k < nseg; k++) {
    sg[k].addr = reinterpret_cast<uintptr_t>(local_addrs[k]);
    sg[k].length = seg_len;
    sg[k].lkey = lkey;
  }
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = sg;
  wr.num_sge = nseg;
  wr.opcode = IBV_WR_RDMA_WRITE;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = remote_addr;
  wr.wr.rdma.rkey = rkey;
  ibv_send_wr* bad = nullptr;
  int rc = ibv_post_send(impl_->qp, &wr, &bad);
  if (rc != 0) {
    *err = Errno("ibv_post_send(RDMA_WRITE gather x" + std::to_string(nseg) + ")", rc) +
           (rc == ENOMEM ? " (send queue full: more than max_outstanding*2 in flight)" : "") +
           (rc == EINVAL ? " (num_sge above the QP's max_send_sge?)" : "");
    return false;
  }
  return true;
}

// [push src 2026-09-27] see rdma_peer.h. PostWriteGather with a per-segment length and lkey: the
// pin source's blocks have arbitrary lengths (a dense destination region, no size classes) and
// sit in different per-VMA MRs. Bounded by the QP's own max_send_sge (what CreateQp requested),
// so a caller that sizes its runs by the device max_sge but built a narrower QP fails here with
// a readable error instead of an EINVAL from the provider.
bool RdmaPeer::PostWriteGatherV(uint64_t wr_id, const void* const* addrs, const uint32_t* lens,
                                const uint32_t* lkeys, int nseg, uint64_t remote_addr, uint32_t rkey,
                                std::string* err) {
  if (!impl_->qp) { *err = "no qp"; return false; }
  constexpr int kMaxGatherSge = 64;   // == PostWriteGather's bound
  if (nseg < 1 || nseg > kMaxGatherSge || nseg > impl_->max_send_sge) {
    *err = "PostWriteGatherV: nseg " + std::to_string(nseg) + " outside [1, min(64, qp max_send_sge " +
           std::to_string(impl_->max_send_sge) + ")]";
    return false;
  }
  ibv_sge sg[kMaxGatherSge];
  for (int k = 0; k < nseg; k++) {
    sg[k].addr = reinterpret_cast<uintptr_t>(addrs[k]);
    sg[k].length = lens[k];
    sg[k].lkey = lkeys[k];
  }
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = sg;
  wr.num_sge = nseg;
  wr.opcode = IBV_WR_RDMA_WRITE;
  wr.send_flags = IBV_SEND_SIGNALED;
  wr.wr.rdma.remote_addr = remote_addr;
  wr.wr.rdma.rkey = rkey;
  ibv_send_wr* bad = nullptr;
  int rc = ibv_post_send(impl_->qp, &wr, &bad);
  if (rc != 0) {
    *err = Errno("ibv_post_send(RDMA_WRITE gatherv x" + std::to_string(nseg) + ")", rc) +
           (rc == ENOMEM ? " (send queue full: more than max_outstanding*2 in flight)" : "") +
           (rc == EINVAL ? " (num_sge above the QP's max_send_sge?)" : "");
    return false;
  }
  return true;
}

int RdmaPeer::PollCompletions(int max, uint64_t* wr_ids, bool* failed, std::string* err) {
  if (!impl_->cq) { *err = "no cq"; return -1; }
  int total = 0;
  bool err_set = false;  // per call: the caller's *err may hold stale text from an earlier API
  while (total < max) {
    ibv_wc wc[32];
    int want = std::min(max - total, 32);
    int n = ibv_poll_cq(impl_->cq, want, wc);
    if (n < 0) { *err = "ibv_poll_cq failed"; return -1; }
    for (int i = 0; i < n; ++i) {
      wr_ids[total] = wc[i].wr_id;
      failed[total] = wc[i].status != IBV_WC_SUCCESS;
      if (failed[total]) {
        // The first error flushes every later WR with IBV_WC_WR_FLUSH_ERR; keep the FIRST (real)
        // status of this call so the log says why (e.g. IBV_WC_REM_ACCESS_ERR = rkey/ODP problem
        // on the source). The caller keeps the text of the first failing call across calls.
        if (!err_set || wc[i].status != IBV_WC_WR_FLUSH_ERR) {
          err_set = true;
          *err = std::string("wc status ") + ibv_wc_status_str(wc[i].status) + " (" +
                 std::to_string(static_cast<int>(wc[i].status)) + ", vendor_err " +
                 std::to_string(wc[i].vendor_err) + ") wr_id " + std::to_string(wc[i].wr_id);
        }
      }
      ++total;
    }
    if (n < want) break;
  }
  return total;
}

bool RdmaPeer::AdvisePrefetch(const std::vector<std::pair<uint64_t, uint32_t>>& ranges,
                              std::string* err, int mode, size_t batch) {
#ifdef IBV_ADVISE_MR_ADVICE_PREFETCH
  if (!impl_->odp_mr) { *err = "no implicit-ODP MR to advise"; return false; }
  if (ranges.empty()) return true;
  enum ibv_advise_mr_advice advice = IBV_ADVISE_MR_ADVICE_PREFETCH;
  uint32_t flags = IBV_ADVISE_MR_FLAG_FLUSH;
  if (mode == 1) {
    flags = 0;
  } else if (mode == 2) {
#ifdef IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT
    advice = IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT;
    flags = 0;
#else
    *err = "IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT not available in these headers";
    return false;
#endif
  }
  const size_t kBatch = batch == 0 ? 256 : batch;
  // Batched: the uverbs ioctl copies the sge array and mlx5 walks it synchronously under
  // IBV_ADVISE_MR_FLAG_FLUSH, so keep each call modest; a few hundred ranges per call is plenty
  // and the total cost is O(catalog) either way. Best effort — a refusal only costs first-touch
  // fault latency on the peer's READs, never correctness.
  std::vector<ibv_sge> sges;
  sges.reserve(kBatch);
  for (size_t i = 0; i < ranges.size(); i += kBatch) {
    sges.clear();
    const size_t end = std::min(ranges.size(), i + kBatch);
    for (size_t j = i; j < end; ++j) {
      ibv_sge s{};
      s.addr = ranges[j].first;
      s.length = ranges[j].second;
      s.lkey = impl_->odp_mr->lkey;
      sges.push_back(s);
    }
    int rc = ibv_advise_mr(impl_->dev.pd, advice, flags, sges.data(),
                           static_cast<uint32_t>(sges.size()));
    if (rc != 0) {
      *err = Errno("ibv_advise_mr(mode " + std::to_string(mode) + ")", rc) + " at range " +
             std::to_string(i) + "/" +
             std::to_string(ranges.size());
      return false;
    }
  }
  return true;
#else
  (void)ranges;
  *err = "ibv_advise_mr not available in these rdma-core headers";
  return false;
#endif
}

void RdmaPeer::Close() {
  if (!impl_) return;
  if (impl_->qp) { ibv_destroy_qp(impl_->qp); impl_->qp = nullptr; }
  if (impl_->cq) { ibv_destroy_cq(impl_->cq); impl_->cq = nullptr; }
  for (ibv_mr* mr : impl_->pinned) ibv_dereg_mr(mr);
  impl_->pinned.clear();
  if (impl_->odp_mr) { ibv_dereg_mr(impl_->odp_mr); impl_->odp_mr = nullptr; }
  // A peer on the shared device only borrowed ctx/pd: they (and the arena MR) stay open for the
  // next handoff and are released by the RdmaDevice destructor.
  if (!impl_->shared) CloseDevice(&impl_->dev);
}

std::string RdmaPeer::Describe() const { return DescribeDevice(impl_->dev); }

#else  // !HAVE_IBVERBS ---------------------------------------------------------------------------

// Stubs so a build without rdma-core (e.g. a client-only node) still links; every call fails with
// the same explanatory string and Available() is false, which server_main turns into a fatal at
// startup when MIG_CACHE_TRANSPORT=rdma is requested.
namespace {
bool NotBuilt(std::string* err) {
  *err = "built without HAVE_IBVERBS (no /usr/include/infiniband/verbs.h at build time)";
  return false;
}
const std::string kEmpty;
}  // namespace

struct RdmaDevice::Impl {};
RdmaDevice::RdmaDevice() : impl_(new Impl) {}
RdmaDevice::~RdmaDevice() {}
std::shared_ptr<RdmaDevice> RdmaDevice::Open(const std::string&, std::string* err) {
  NotBuilt(err);
  return nullptr;
}
bool RdmaDevice::RegisterArena(const void*, size_t, std::string* err, bool) { return NotBuilt(err); }
bool RdmaDevice::RegisterRecvRegion(void*, size_t, uint32_t*, uint32_t*, std::string* err) { return NotBuilt(err); }
bool RdmaDevice::RegisterExtraRegion(void*, size_t, bool, uint32_t*, uint32_t*, std::string* err) { return NotBuilt(err); }
bool RdmaDevice::has_recv_region() const { return false; }
bool RdmaDevice::has_arena() const { return false; }
uint32_t RdmaDevice::arena_rkey() const { return 0; }
uint32_t RdmaDevice::arena_lkey() const { return 0; }
const void* RdmaDevice::arena_base() const { return nullptr; }
size_t RdmaDevice::arena_len() const { return 0; }
size_t RdmaDevice::pinned_bytes() const { return 0; }
bool RdmaDevice::ArenaContains(const void*, size_t) const { return false; }
const std::string& RdmaDevice::local_ip() const { return kEmpty; }
int RdmaDevice::max_sge() const { return 1; }
std::string RdmaDevice::Describe() const { return "(built without ibverbs)"; }

struct RdmaPeer::Impl {};
RdmaPeer::RdmaPeer() : impl_(new Impl) {}
RdmaPeer::RdmaPeer(std::shared_ptr<RdmaDevice>) : impl_(new Impl) {}
RdmaPeer::~RdmaPeer() {}
bool RdmaPeer::Available() { return false; }
bool RdmaPeer::Open(const std::string&, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::RegisterImplicitOdp(std::string* err) { return NotBuilt(err); }
bool RdmaPeer::RegisterPinned(void*, size_t, uint32_t*, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::RegisterPinnedRemote(void*, size_t, uint32_t*, uint32_t*, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::RegisterPinnedRemoteWrite(void*, size_t, uint32_t*, uint32_t*, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::UnregisterPinned(uint32_t, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::CreateQp(int, std::string* err, bool, int) { return NotBuilt(err); }
RdmaEndpoint RdmaPeer::Local() const { return RdmaEndpoint{}; }
uint32_t RdmaPeer::odp_rkey() const { return 0; }
uint32_t RdmaPeer::odp_lkey() const { return 0; }
std::shared_ptr<RdmaDevice> RdmaPeer::device() const { return nullptr; }
int RdmaPeer::max_sge() const { return 1; }
bool RdmaPeer::Connect(const RdmaEndpoint&, std::string* err) { return NotBuilt(err); }
bool RdmaPeer::PostRead(uint64_t, void*, uint32_t, uint64_t, uint32_t, uint32_t, std::string* err) {
  return NotBuilt(err);
}
bool RdmaPeer::PostWrite(uint64_t, const void*, uint32_t, uint64_t, uint32_t, uint32_t, std::string* err) {
  return NotBuilt(err);
}
bool RdmaPeer::PostWriteGather(uint64_t, const void* const*, uint32_t, int, uint32_t, uint64_t, uint32_t,
                               std::string* err) {
  return NotBuilt(err);
}
bool RdmaPeer::PostWriteGatherV(uint64_t, const void* const*, const uint32_t*, const uint32_t*, int, uint64_t,
                                uint32_t, std::string* err) {
  return NotBuilt(err);
}
int RdmaPeer::PollCompletions(int, uint64_t*, bool*, std::string* err) { NotBuilt(err); return -1; }
bool RdmaPeer::AdvisePrefetch(const std::vector<std::pair<uint64_t, uint32_t>>&, std::string* err,
                              int, size_t) {
  return NotBuilt(err);
}
void RdmaPeer::Close() {}
std::string RdmaPeer::Describe() const { return "(built without ibverbs)"; }
bool RaiseMemlockAtLeast(size_t, std::string* note) { return NotBuilt(note); }

#endif  // HAVE_IBVERBS

}  // namespace rdma
