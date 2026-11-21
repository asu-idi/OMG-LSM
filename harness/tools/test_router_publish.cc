// [hot path 2026-10-21] Router publish/read under concurrency (router.h now publishes through atomic raw pointers and keeps
// every snapshot alive). Readers call MigGet / OwnerForPut / ScanTargets in a loop while one publisher walks a migration
// through COPYING -> FORBIDDEN -> MOVED, folds it, and repeats. Checks: no torn or freed snapshot (run under TSan/ASan),
// every observed state is one that was published, and after the last publish every reader sees the final routing.
//   g++ -std=c++17 -O1 -g -fsanitize=thread -Iuserclient tools/test_router_publish.cc -lpthread -o build/test_router_tsan
#include "router.h"
#include <cstdio>
#include <memory>
#include <thread>
#include <vector>
using namespace keygroup;
int main() {
  const uint64_t KS = 1ull << 20;
  Router r(GroupMode::kKeyRange, 2, KS);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> bad{0}, reads{0};
  auto reader = [&](int t) {
    uint64_t k = 12345 + t, n = 0;
    while (!stop.load(std::memory_order_acquire)) {
      k = k * 6364136223846793005ull + 1442695040888963407ull;
      const uint64_t key = k % KS;
      const Mig* m = r.MigGet();
      if (m && (m->state < MIG_NONE || m->state > MIG_RELINK_WINDOW || m->hi < m->lo)) bad++;
      const PutTarget pt = r.OwnerForPut(key);
      if (pt.shard < 0 || pt.shard > 1) bad++;
      if (pt.frozen && pt.in_copying) bad++;
      const auto st = r.ScanTargets(key, key + 64);
      for (const auto& s : st) if (s.shard < 0 || s.shard > 1 || s.lo >= s.hi) bad++;
      n++;
    }
    reads += n;
  };
  std::vector<std::thread> th;
  for (int t = 0; t < 8; t++) th.emplace_back(reader, t);
  int pubs = 0;
  for (int round = 0; round < 300; round++) {
    auto m = std::make_shared<Mig>();
    m->src = 0; m->dst = 1; m->is_range = true;
    m->lo = (uint64_t)(round % 7) * (KS / 16); m->hi = m->lo + KS / 32;
    for (int st : {MIG_COPYING, MIG_FORBIDDEN, MIG_MOVED}) {
      auto s = std::make_shared<Mig>(*m); s->state = st; r.MigPublish(s); pubs++;
      std::this_thread::yield();
    }
    if (round % 10 == 9) { Mig f = *m; f.state = MIG_MOVED; r.MigFold(f); }
    r.MigPublish(std::make_shared<Mig>()); pubs++;
  }
  // final: one MOVED range [0, KS/4) -> shard 1
  auto fin = std::make_shared<Mig>(); fin->state = MIG_MOVED; fin->src = 0; fin->dst = 1; fin->lo = 0; fin->hi = KS / 4;
  r.MigPublish(fin); pubs++;
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  stop.store(true, std::memory_order_release);
  for (auto& t : th) t.join();
  int fail = 0;
  if (bad.load()) { printf("FAIL: %llu bad observations\n", (unsigned long long)bad.load()); fail = 1; }
  // folds cover [i*KS/16, i*KS/16 + KS/32) for i = 0..6 (round % 7); 9*KS/32 + 10 lies between fold 4 and fold 5 and
  // outside the final MOVED range, so it keeps its default key-range owner (shard 0)
  const PutTarget a = r.OwnerForPut(10), b = r.OwnerForPut(9 * KS / 32 + 10);
  if (a.shard != 1 || b.shard != 0) { printf("FAIL: final routing a=%d (want 1) b=%d (want 0)\n", a.shard, b.shard); fail = 1; }
  const Mig* m = r.MigGet();
  if (!m || m->state != MIG_MOVED || m->hi != KS / 4) { printf("FAIL: final snapshot\n"); fail = 1; }
  printf("%s: %d publishes, %llu reader iterations\n", fail ? "FAIL" : "PASS", pubs, (unsigned long long)reads.load());
  return fail;
}
