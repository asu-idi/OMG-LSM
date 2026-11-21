// tools/test_trace_workload.cc
//
// [trace-replay 2026-10-17] Standalone test of userclient/workload/trace.h (no cluster, no sockets):
//   * a synthetic RTRACE v1 (1,000 PUT / 5,000 GET / 300 SCAN / 2,000 LOAD) drawn from 64 threads
//     across 3 passes: every record returned exactly once per pass; each thread's own sequence
//     follows the shared cursor (pos strictly increases, dropping only at a wrap, at most
//     passes-1 drops per thread); the wrap counter fires exactly once per pass boundary; the
//     Stat accessors land where they must.
//   * header/record validation rejects (in a forked child, expecting the [trace] FATAL exit 2):
//     bad magic, wrong file size, nonzero flags, key_space mismatch, scan past key_space,
//     unsorted LOAD keys, zero value_size, decreasing pos.
//   * SplitRange edge cases: S=1, S >= length, exact multiples, remainder 1, S=0, empty range.
//   * [trace-order 2026-10-20] RTRACE v2: accept + rejects (bad op code, pad != 0, GET arg 2, PUT
//     value_size 0, scan past key_space, pos decrease, size mismatch); OrderedAt returns the file
//     order with the probe flag; EnablePoolStreams lets the pools draw a v2 file per type in file
//     order; a v1 file's ordered view is pos-merged with GET -> SCAN -> PUT at equal pos and
//     stream = hash(key) (same key => same worker); WorkerFor = stream % W.
// A watchdog hard-kills the process if the thread case deadlocks, so it fails instead of hanging.
//
// Build + run (both sanitizers, per the handoff brief):
//   g++ -std=c++17 -O1 -g -pthread -fsanitize=thread  tools/test_trace_workload.cc -o /tmp/ttw_tsan && /tmp/ttw_tsan
//   g++ -std=c++17 -O1 -g -pthread -fsanitize=address tools/test_trace_workload.cc -o /tmp/ttw_asan && /tmp/ttw_asan

#include "../userclient/workload/trace.h"

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using keygroup::Op;
using keygroup::SplitRange;
using keygroup::TraceData;
using keygroup::TraceOp;
using keygroup::TraceRec;
using keygroup::TraceWorkload;

namespace {

#define CHECK(c, ...)                                                                    \
  do {                                                                                   \
    if (!(c)) {                                                                          \
      std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #c);          \
      std::fprintf(stderr, "  " __VA_ARGS__);                                            \
      std::fprintf(stderr, "\n");                                                        \
      _exit(1);                                                                          \
    }                                                                                    \
  } while (0)

class Watchdog {
 public:
  Watchdog(const char* what, int seconds) : what_(what) {
    th_ = std::thread([this, seconds] {
      std::unique_lock<std::mutex> lk(mu_);
      if (!cv_.wait_for(lk, std::chrono::seconds(seconds), [this] { return done_; })) {
        std::fprintf(stderr, "WATCHDOG TIMEOUT (%s)\n", what_);
        _exit(2);
      }
    });
  }
  ~Watchdog() {
    { std::lock_guard<std::mutex> lk(mu_); done_ = true; }
    cv_.notify_all();
    th_.join();
  }

 private:
  const char* what_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool done_ = false;
  std::thread th_;
};

struct Spec {
  uint64_t key_space = 100000;
  std::vector<TraceRec> put, get, scan, load;
  uint64_t flags = 0, reserved = 0;
  long size_delta = 0;          // corrupt: bytes to add/strip from the file
  const char* magic = "RTRACE01";
};

std::string WriteTrace(const std::string& dir, const std::string& name, const Spec& s) {
  const std::string path = dir + "/" + name;
  FILE* f = fopen(path.c_str(), "wb");
  CHECK(f != nullptr, "fopen %s", path.c_str());
  char hdr[64] = {0};
  memcpy(hdr, s.magic, 8);
  uint64_t v;
  v = s.key_space; memcpy(hdr + 8, &v, 8);
  v = s.put.size(); memcpy(hdr + 16, &v, 8);
  v = s.get.size(); memcpy(hdr + 24, &v, 8);
  v = s.scan.size(); memcpy(hdr + 32, &v, 8);
  v = s.load.size(); memcpy(hdr + 40, &v, 8);
  v = s.flags; memcpy(hdr + 48, &v, 8);
  v = s.reserved; memcpy(hdr + 56, &v, 8);
  fwrite(hdr, 1, 64, f);
  for (const auto* arr : {&s.put, &s.get, &s.scan, &s.load})
    for (const auto& r : *arr) fwrite(&r, 1, sizeof(TraceRec), f);
  if (s.size_delta > 0) { std::vector<char> pad((size_t)s.size_delta, 0); fwrite(pad.data(), 1, pad.size(), f); }
  fclose(f);
  if (s.size_delta < 0) CHECK(truncate(path.c_str(), (off_t)(64 + 16 * (s.put.size() + s.get.size() + s.scan.size() + s.load.size()) + s.size_delta)) == 0, "truncate");
  return path;
}

// [trace-order 2026-10-20] RTRACE v2 writer for the tests
struct Spec2 {
  uint64_t key_space = 100000;
  std::vector<TraceOp> ops;
  std::vector<TraceRec> load;
  uint64_t flags = 0, reserved = 0;
  long size_delta = 0;
  const char* magic = "RTRACE02";
};

std::string WriteTrace2(const std::string& dir, const std::string& name, const Spec2& s) {
  const std::string path = dir + "/" + name;
  FILE* f = fopen(path.c_str(), "wb");
  CHECK(f != nullptr, "fopen %s", path.c_str());
  char hdr[48] = {0};
  memcpy(hdr, s.magic, 8);
  uint64_t v;
  v = s.key_space; memcpy(hdr + 8, &v, 8);
  v = s.ops.size(); memcpy(hdr + 16, &v, 8);
  v = s.load.size(); memcpy(hdr + 24, &v, 8);
  v = s.flags; memcpy(hdr + 32, &v, 8);
  v = s.reserved; memcpy(hdr + 40, &v, 8);
  fwrite(hdr, 1, 48, f);
  for (const auto& o : s.ops) fwrite(&o, 1, sizeof(TraceOp), f);
  for (const auto& r : s.load) fwrite(&r, 1, sizeof(TraceRec), f);
  if (s.size_delta > 0) { std::vector<char> pad((size_t)s.size_delta, 0); fwrite(pad.data(), 1, pad.size(), f); }
  fclose(f);
  if (s.size_delta < 0) CHECK(truncate(path.c_str(), (off_t)(48 + 24 * s.ops.size() + 16 * s.load.size() + s.size_delta)) == 0, "truncate");
  return path;
}

TraceOp MkOp(uint64_t key, uint32_t arg, uint32_t pos, uint32_t stream, uint8_t op) {
  TraceOp o{}; o.key = key; o.arg = arg; o.pos = pos; o.stream = stream; o.op = op; return o;
}

Spec2 GoodSpec2() {
  Spec2 s;
  // 300 requests: GET hit, GET probe, PUT, every 4th a SCAN; 7 streams
  for (uint32_t r = 0; r < 300; r++) {
    const uint32_t st = r % 7;
    s.ops.push_back(MkOp(r * 3 + 1, 0, r, st, keygroup::TOP_GET));
    s.ops.push_back(MkOp(90000 + r, 1, r, st, keygroup::TOP_GET));   // expected-miss probe
    s.ops.push_back(MkOp(r * 3 + 2, 32, r, st, keygroup::TOP_PUT));
    if (r % 4 == 0) s.ops.push_back(MkOp(r * 3, 5, r, st, keygroup::TOP_SCAN));
  }
  for (uint64_t i = 0; i < 500; i++) s.load.push_back({i * 7 + 1, 32, 0});
  return s;
}

Spec GoodSpec() {
  Spec s;
  for (uint64_t i = 0; i < 1000; i++) s.put.push_back({i * 7 + 13, (uint32_t)(1 + i % 2048), (uint32_t)i});
  for (uint64_t i = 0; i < 5000; i++) s.get.push_back({i * 11 + 5, 0, (uint32_t)i});
  for (uint64_t i = 0; i < 300; i++) s.scan.push_back({i * 97, (uint32_t)(1 + i % 50), (uint32_t)i});
  for (uint64_t i = 0; i < 2000; i++) s.load.push_back({i * 31 + 2, (uint32_t)(1 + i % 1024), 0});
  return s;
}

// TraceData::Get aborts the process on a bad file, so each reject case runs in a forked child:
// exit 2 = the [trace] FATAL path fired; exit 0 = it (wrongly) accepted the file.
int ChildGet(const std::string& path, uint64_t ks) {
  fflush(nullptr);
  pid_t pid = fork();
  CHECK(pid >= 0, "fork");
  if (pid == 0) {
    // silence the child's [trace] chatter so reject cases don't clutter the output
    FILE* ignored = freopen("/dev/null", "w", stderr);
    (void)ignored;
    TraceData::Get(path, ks);
    _exit(0);
  }
  int st = 0;
  CHECK(waitpid(pid, &st, 0) == pid, "waitpid");
  CHECK(WIFEXITED(st), "child did not exit normally");
  return WEXITSTATUS(st);
}

}  // namespace

int main() {
  const char* tmp = getenv("TMPDIR");
  std::string dirt = std::string(tmp && *tmp ? tmp : "/tmp") + "/rtrace_test_XXXXXX";
  std::vector<char> dbuf(dirt.begin(), dirt.end());
  dbuf.push_back('\0');
  CHECK(mkdtemp(dbuf.data()) != nullptr, "mkdtemp %s", dirt.c_str());
  const std::string dir = dbuf.data();

  // ---- SplitRange edges ----
  {
    auto eq = [](const std::vector<std::pair<uint64_t, uint64_t>>& v,
                 const std::vector<std::pair<uint64_t, uint64_t>>& w) { return v == w; };
    CHECK(eq(SplitRange(0, 5, 1), {{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 5}}), "S=1");
    CHECK(eq(SplitRange(10, 20, 10), {{10, 20}}), "S == length");
    CHECK(eq(SplitRange(10, 20, 100), {{10, 20}}), "S > length");
    CHECK(eq(SplitRange(0, 12, 4), {{0, 4}, {4, 8}, {8, 12}}), "exact multiple");
    CHECK(eq(SplitRange(0, 13, 4), {{0, 4}, {4, 8}, {8, 12}, {12, 13}}), "remainder 1");
    CHECK(eq(SplitRange(7, 7, 4), {}), "empty range");
    CHECK(eq(SplitRange(3, 9, 0), {{3, 9}}), "S=0 = no split");
    // contiguity + bounds on a bigger one
    auto v = SplitRange(100, 4861 + 100, 64);
    CHECK(v.front().first == 100 && v.back().second == 4961, "big: bounds");
    for (size_t i = 1; i < v.size(); i++) CHECK(v[i].first == v[i - 1].second, "big: contiguous");
    std::printf("SplitRange: OK\n");
  }

  // ---- validation rejects (forked children; the good file must pass) ----
  {
    Spec g = GoodSpec();
    CHECK(ChildGet(WriteTrace(dir, "good.rtrace", g), g.key_space) == 0, "good file rejected");
    { Spec s = g; s.magic = "RTRACEXX"; CHECK(ChildGet(WriteTrace(dir, "bad_magic.rtrace", s), s.key_space) == 2, "bad magic accepted"); }
    { Spec s = g; s.size_delta = -8; CHECK(ChildGet(WriteTrace(dir, "short.rtrace", s), s.key_space) == 2, "short file accepted"); }
    { Spec s = g; s.size_delta = 16; CHECK(ChildGet(WriteTrace(dir, "long.rtrace", s), s.key_space) == 2, "long file accepted"); }
    { Spec s = g; s.flags = 1; CHECK(ChildGet(WriteTrace(dir, "flags.rtrace", s), s.key_space) == 2, "nonzero flags accepted"); }
    { Spec s = g; CHECK(ChildGet(WriteTrace(dir, "ksmm.rtrace", s), s.key_space + 1) == 2, "key_space mismatch accepted"); }
    { Spec s = g; s.scan[5].key = s.key_space - 3; s.scan[5].a = 10; CHECK(ChildGet(WriteTrace(dir, "scanover.rtrace", s), s.key_space) == 2, "scan past key_space accepted"); }
    { Spec s = g; std::swap(s.load[10].key, s.load[11].key); CHECK(ChildGet(WriteTrace(dir, "unsorted.rtrace", s), s.key_space) == 2, "unsorted LOAD accepted"); }
    { Spec s = g; s.put[3].a = 0; CHECK(ChildGet(WriteTrace(dir, "vs0.rtrace", s), s.key_space) == 2, "value_size==0 accepted"); }
    { Spec s = g; s.get[7].b = 3; s.get[8].b = 2; CHECK(ChildGet(WriteTrace(dir, "posdec.rtrace", s), s.key_space) == 2, "decreasing pos accepted"); }
    std::printf("validation rejects: OK (9 rejects + 1 accept)\n");
  }

  // ---- field mapping: NextPut / NextGet / NextScan return the records in file order ----
  {
    Spec s = GoodSpec();
    TraceData* d = TraceData::Get(WriteTrace(dir, "map.rtrace", s), s.key_space);
    TraceWorkload w(d);
    keygroup::Rng rng(1);
    Op p = w.NextPut(&rng);
    CHECK(p.type == keygroup::OpType::kPut && p.key == s.put[0].key && p.value_size == s.put[0].a && p.scan_len == 0,
          "NextPut record 0");
    Op q = w.NextScan(&rng);
    CHECK(q.type == keygroup::OpType::kScan && q.key == s.scan[0].key && q.scan_len == s.scan[0].a,
          "NextScan record 0");
    Op r = w.NextGet(&rng);
    CHECK(r.key == s.get[0].key && r.scan_len == 1 && r.value_size == 0, "NextGet record 0");
    Op n2 = w.NextPut(&rng);
    CHECK(n2.key == s.put[1].key, "NextPut record 1 (cursor advanced)");
    std::printf("field mapping: OK\n");
  }

  // ---- 64 threads x 3 passes: exactly once per pass, per-thread cursor order, wrap count ----
  {
    Watchdog wd("64-thread draw", 240);
    Spec s = GoodSpec();
    const std::string path = WriteTrace(dir, "threads.rtrace", s);
    TraceData* d = TraceData::Get(path, s.key_space);
    const int kThreads = 64, kPasses = 3;
    std::vector<std::atomic<uint32_t>> cp(s.put.size()), cg(s.get.size()), cs(s.scan.size());
    for (auto* v : {&cp, &cg, &cs}) for (auto& a : *v) a.store(0);
    std::atomic<uint64_t> tick_p{0}, tick_g{0}, tick_s{0};
    auto worker = [&](int tid) {
      TraceWorkload w(TraceData::Get(path, s.key_space));  // per-thread instance, shared data
      keygroup::Rng rng((uint64_t)tid);
      struct PerStream { uint32_t prev_pos = 0; bool first = true; int drops = 0; };
      PerStream ps[3];
      auto step = [&](TraceData::Stream st, std::atomic<uint64_t>& tick, uint64_t n,
                      std::vector<std::atomic<uint32_t>>& counts) {
        if (tick.fetch_add(1) >= n * kPasses) return false;
        Op op = st == TraceData::kPutS ? w.NextPut(&rng)
                : st == TraceData::kGetS ? w.NextGet(&rng)
                                         : w.NextScan(&rng);
        // map the op back to its record index via the synthetic key formula
        uint64_t idx = st == TraceData::kPutS ? (op.key - 13) / 7
                       : st == TraceData::kGetS ? (op.key - 5) / 11
                                                : op.key / 97;
        CHECK(idx < n, "key %llu maps outside the %s stream", (unsigned long long)op.key, TraceData::StreamName(st));
        counts[idx].fetch_add(1);
        uint32_t pos = (uint32_t)idx;  // synthetic pos == index
        PerStream& p = ps[(int)st];
        if (!p.first) {
          if (pos <= p.prev_pos) p.drops++;  // a drop (or repeat) = this thread crossed a wrap
        }
        p.first = false; p.prev_pos = pos;
        return true;
      };
      bool any = true;
      while (any) {
        any = false;
        if (step(TraceData::kPutS, tick_p, s.put.size(), cp)) any = true;
        if (step(TraceData::kGetS, tick_g, s.get.size(), cg)) any = true;
        if (step(TraceData::kScanS, tick_s, s.scan.size(), cs)) any = true;
      }
      for (int i = 0; i < 3; i++)
        CHECK(ps[i].drops <= kPasses - 1, "thread %d stream %d: %d drops > passes-1 (cursor order broken)",
              tid, i, ps[i].drops);
    };
    std::vector<std::thread> th;
    for (int t = 0; t < kThreads; t++) th.emplace_back(worker, t);
    for (auto& t : th) t.join();
    for (size_t i = 0; i < cp.size(); i++) CHECK(cp[i].load() == kPasses, "put[%zu] drawn %u times", i, cp[i].load());
    for (size_t i = 0; i < cg.size(); i++) CHECK(cg[i].load() == kPasses, "get[%zu] drawn %u times", i, cg[i].load());
    for (size_t i = 0; i < cs.size(); i++) CHECK(cs[i].load() == kPasses, "scan[%zu] drawn %u times", i, cs[i].load());
    CHECK(d->Wraps(TraceData::kPutS) == kPasses - 1, "put wraps=%llu", (unsigned long long)d->Wraps(TraceData::kPutS));
    CHECK(d->Wraps(TraceData::kGetS) == kPasses - 1, "get wraps=%llu", (unsigned long long)d->Wraps(TraceData::kGetS));
    CHECK(d->Wraps(TraceData::kScanS) == kPasses - 1, "scan wraps=%llu", (unsigned long long)d->Wraps(TraceData::kScanS));
    for (auto st : {TraceData::kPutS, TraceData::kGetS, TraceData::kScanS}) {
      auto t = d->Stat(st);
      CHECK(t.cur == t.n * kPasses && t.idx == 0 && t.pass == kPasses + 1,
            "%s stat after 3 passes: cur=%llu idx=%llu pass=%llu", TraceData::StreamName(st),
            (unsigned long long)t.cur, (unsigned long long)t.idx, (unsigned long long)t.pass);
    }
    std::printf("64 threads x 3 passes: OK (exactly-once per pass, cursor order, wrap count)\n");
  }

  // ---- [trace-order 2026-10-20] RTRACE v2: accept, rejects, ordered view, pool view ----
  {
    Spec2 g = GoodSpec2();
    CHECK(ChildGet(WriteTrace2(dir, "good2.rtrace", g), g.key_space) == 0, "good v2 rejected");
    { Spec2 s = g; s.magic = "RTRACE03"; CHECK(ChildGet(WriteTrace2(dir, "v2_magic.rtrace", s), s.key_space) == 2, "bad v2 magic accepted"); }
    { Spec2 s = g; s.flags = 1; CHECK(ChildGet(WriteTrace2(dir, "v2_flags.rtrace", s), s.key_space) == 2, "v2 flags accepted"); }
    { Spec2 s = g; s.size_delta = 8; CHECK(ChildGet(WriteTrace2(dir, "v2_long.rtrace", s), s.key_space) == 2, "v2 long file accepted"); }
    { Spec2 s = g; s.size_delta = -24; CHECK(ChildGet(WriteTrace2(dir, "v2_short.rtrace", s), s.key_space) == 2, "v2 short file accepted"); }
    { Spec2 s = g; s.ops[5].op = 9; CHECK(ChildGet(WriteTrace2(dir, "v2_opcode.rtrace", s), s.key_space) == 2, "v2 op code 9 accepted"); }
    { Spec2 s = g; s.ops[5].pad[1] = 1; CHECK(ChildGet(WriteTrace2(dir, "v2_pad.rtrace", s), s.key_space) == 2, "v2 pad != 0 accepted"); }
    { Spec2 s = g; s.ops[0].arg = 2; CHECK(ChildGet(WriteTrace2(dir, "v2_getarg.rtrace", s), s.key_space) == 2, "v2 GET arg 2 accepted"); }
    { Spec2 s = g; s.ops[2].arg = 0; CHECK(ChildGet(WriteTrace2(dir, "v2_put0.rtrace", s), s.key_space) == 2, "v2 PUT value_size 0 accepted"); }
    { Spec2 s = g; s.ops[3].key = s.key_space - 2; CHECK(ChildGet(WriteTrace2(dir, "v2_scanover.rtrace", s), s.key_space) == 2, "v2 scan past key_space accepted"); }
    { Spec2 s = g; s.ops[7].pos = 0; CHECK(ChildGet(WriteTrace2(dir, "v2_posdec.rtrace", s), s.key_space) == 2, "v2 pos decrease accepted"); }  // op 6 has pos 1
    { Spec2 s = g; std::swap(s.load[3].key, s.load[4].key); CHECK(ChildGet(WriteTrace2(dir, "v2_load.rtrace", s), s.key_space) == 2, "v2 unsorted LOAD accepted"); }
    { Spec2 s = g; CHECK(ChildGet(WriteTrace2(dir, "v2_ks.rtrace", s), s.key_space + 1) == 2, "v2 key_space mismatch accepted"); }
    std::printf("v2 validation rejects: OK (12 rejects + 1 accept)\n");

    TraceData* d = TraceData::Get(WriteTrace2(dir, "ord2.rtrace", g), g.key_space);
    CHECK(d->Version() == 2, "version");
    CHECK(d->NPut() == 300 && d->NGet() == 600 && d->NProbe() == 300 && d->NScan() == 75 && d->NLoad() == 500,
          "v2 counts put=%llu get=%llu probe=%llu scan=%llu load=%llu", (unsigned long long)d->NPut(),
          (unsigned long long)d->NGet(), (unsigned long long)d->NProbe(), (unsigned long long)d->NScan(),
          (unsigned long long)d->NLoad());
    d->EnableOrdered();   // no-op for v2
    CHECK(d->NOrdered() == g.ops.size(), "NOrdered");
    for (uint64_t i = 0; i < d->NOrdered(); i++) {
      TraceOp o = d->OrderedAt(i);
      CHECK(o.key == g.ops[i].key && o.arg == g.ops[i].arg && o.pos == g.ops[i].pos && o.stream == g.ops[i].stream && o.op == g.ops[i].op,
            "OrderedAt(%llu) differs from the file", (unsigned long long)i);
      CHECK(TraceData::WorkerFor(o, 7) == (int)(o.stream % 7), "WorkerFor");
    }
    CHECK(TraceData::WorkerFor(g.ops[0], 1) == 0, "WorkerFor W=1");
    // pool view: per-type in file order, probe flag dropped
    d->EnablePoolStreams();
    TraceWorkload w(d);
    keygroup::Rng rng(1);
    Op g0 = w.NextGet(&rng), g1 = w.NextGet(&rng);
    CHECK(g0.key == 1 && g1.key == 90000 && g1.value_size == 0, "v2 pool GET order");
    Op p0 = w.NextPut(&rng);
    CHECK(p0.key == 2 && p0.value_size == 32, "v2 pool PUT");
    Op s0 = w.NextScan(&rng);
    CHECK(s0.key == 0 && s0.scan_len == 5, "v2 pool SCAN");
    auto st = d->Stat(TraceData::kGetS);
    CHECK(st.cur == 2 && st.n == 600 && st.pos == 1, "v2 pool Stat get: cur=%llu n=%llu pos=%u", (unsigned long long)st.cur, (unsigned long long)st.n, st.pos);
    std::printf("v2 ordered + pool views: OK\n");
  }

  // ---- [trace-order 2026-10-20] v1 ordered view: pos-merge, tie order GET -> SCAN -> PUT, stream = hash(key) ----
  {
    Spec s;
    s.put = {{10, 8, 0}, {11, 8, 2}, {12, 8, 2}, {13, 8, 5}};
    s.get = {{20, 0, 0}, {21, 0, 1}, {22, 0, 2}, {23, 0, 5}, {10, 0, 6}};
    s.scan = {{30, 3, 2}, {31, 3, 5}};
    for (uint64_t i = 0; i < 10; i++) s.load.push_back({i * 5 + 1, 8, 0});
    TraceData* d = TraceData::Get(WriteTrace(dir, "ord1.rtrace", s), s.key_space);
    d->EnableOrdered();
    CHECK(d->NOrdered() == 11, "v1 NOrdered");
    // expected: pos0: GET20, PUT10 | pos1: GET21 | pos2: GET22, SCAN30, PUT11, PUT12 | pos5: GET23, SCAN31, PUT13 | pos6: GET10
    const uint64_t want_key[11] = {20, 10, 21, 22, 30, 11, 12, 23, 31, 13, 10};
    const uint8_t want_op[11] = {2, 1, 2, 2, 3, 1, 1, 2, 3, 1, 2};
    for (uint64_t i = 0; i < 11; i++) {
      TraceOp o = d->OrderedAt(i);
      CHECK(o.key == want_key[i] && o.op == want_op[i], "v1 merged order at %llu: key=%llu op=%d", (unsigned long long)i, (unsigned long long)o.key, (int)o.op);
      CHECK(o.arg == (o.op == 2 ? 0u : (o.op == 1 ? 8u : 3u)), "v1 merged arg");
      CHECK(o.stream == (uint32_t)keygroup::TraceHash64(o.key), "v1 stream = hash(key)");
    }
    CHECK(d->OrderedAt(1).stream == d->OrderedAt(10).stream, "same key => same stream (PUT 10 / GET 10)");
    CHECK(d->OrderedAt(1).pos == 0 && d->OrderedAt(10).pos == 6, "v1 merged pos");
    // the pool view of the same v1 file is untouched by EnableOrdered
    TraceWorkload w(d);
    keygroup::Rng rng(1);
    CHECK(w.NextPut(&rng).key == 10 && w.NextGet(&rng).key == 20 && w.NextScan(&rng).key == 30, "v1 pools after EnableOrdered");
    std::printf("v1 ordered view: OK (pos-merge, tie order, hash stream)\n");
  }

  std::printf("test_trace_workload: PASS\n");
  return 0;
}
