// tools/test_ordered_unit_pipe.cc
//
// [sst_copy pipeline readers 2026-10-16] Standalone test of common/ordered_unit_pipe.h -- the claim-in-order
// scheduling core of --mig_copy_pipe_readers=N > 1 -- with fake units (no HDFS, no rocksdb, no cluster):
//   * randomized cases: N = 1..8 readers, 1..300 units of random sizes, unit kinds whole / slice /
//     0-key slice (= skip), random reader and sender delays; asserts the sender sees every unit's
//     bytes in the original unit order, the slice slot is never held by two units at once, and every
//     thread joins.
//   * error injection at a random unit (before the header or mid-segments): the sender must stop at
//     exactly that unit, no LATER unit's header may have been handed to the sender, all threads join.
//   * early sender abort (simulated socket write failure mid-stream): Stop() must wake every blocked
//     reader (full queues, slice slot, claim gate) so all threads join.
//   * focused deterministic checks: the claim gate holds at most N units in flight; the slice slot is
//     granted strictly in unit order (a later slice cannot take a free slot ahead of an earlier one).
// A watchdog hard-kills the process if any case takes too long, so a deadlock FAILS instead of hanging.
//
// Build + run (both sanitizers, per the handoff brief):
//   g++ -std=c++17 -O1 -g -pthread -fsanitize=thread  tools/test_ordered_unit_pipe.cc -o /tmp/toup_tsan && /tmp/toup_tsan
//   g++ -std=c++17 -O1 -g -pthread -fsanitize=address tools/test_ordered_unit_pipe.cc -o /tmp/toup_asan && /tmp/toup_asan

#include "../common/ordered_unit_pipe.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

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

// Hard timeout: a deadlocked case must FAIL, not hang the harness. One watchdog per case.
class Watchdog {
 public:
  Watchdog(const char* what, int seconds) : what_(what) {
    th_ = std::thread([this, seconds] {
      std::unique_lock<std::mutex> lk(mu_);
      if (!cv_.wait_for(lk, std::chrono::seconds(seconds), [this] { return done_; })) {
        std::fprintf(stderr, "WATCHDOG TIMEOUT (%s): deadlock or livelock\n", what_);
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

// Mirrors the server's PipeRec shape: 1 header, 2 data segment, 3 end, 4 error, 6 skip (0-key slice).
struct Rec {
  int type = 0;
  size_t unit = 0;
  uint64_t seg = 0;      // data: segment index within the unit
  std::string data;      // data: payload (verified byte-for-byte at the sender)
};

enum UnitKind { kWhole = 0, kSlice = 1, kSkipSlice = 2 };  // kSkipSlice = 0-key slice: slot + skip record

struct UnitSpec {
  UnitKind kind = kWhole;
  int nseg = 1;          // data segments (>= 1 for shipped units; ignored for kSkipSlice)
  int seg_bytes = 8;     // bytes per segment
  bool err = false;      // error unit: push an error record instead of finishing
  bool err_pre_header = false;  // error before the header (open failure) vs mid-segments (read failure)
  int err_at_seg = 0;    // for mid-segment errors: segments pushed before the error
};

std::string PayloadOf(size_t unit, uint64_t seg, int seg_bytes) {
  std::string s;
  s.reserve((size_t)seg_bytes);
  for (int i = 0; i < seg_bytes; ++i) s.push_back((char)('a' + (unit * 31 + seg * 7 + (uint64_t)i) % 26));
  return s;
}

struct CaseResult {
  size_t headers_seen = 0;           // units whose header reached the sender
  size_t last_header_unit = 0;       // highest unit index whose header reached the sender
  bool aborted = false;              // sender stopped on an error record
  size_t abort_unit = 0;             // unit it stopped at
};

// One full scenario: n_readers reader threads over `units`, the calling thread as the sender.
// sender_abort_after >= 0: the sender simulates a socket write failure after consuming that many
// records in total (stops mid-stream without an error record). Returns what the sender observed.
CaseResult RunCase(const std::vector<UnitSpec>& units, size_t n_readers, size_t data_cap,
                   uint32_t seed, long sender_abort_after) {
  OrderedUnitPipe<Rec> pipe(units.size(), n_readers, data_cap);
  for (size_t ui = 0; ui < units.size(); ++ui)
    if (units[ui].kind != kWhole) pipe.AddSliceUnit(ui);

  std::atomic<int> slot_holders{0};        // "the slice slot is never held by two units"
  std::atomic<long> slot_owner{-1};        // which unit holds it (for the failure message)

  auto reader_fn = [&](size_t tid) {
    std::mt19937 rng(seed * 2654435761u + (uint32_t)tid);
    auto nap = [&] { if (rng() % 10 == 0) std::this_thread::sleep_for(std::chrono::microseconds(rng() % 120)); };
    size_t ui = 0;
    while (pipe.Claim(&ui)) {
      const UnitSpec& u = units[ui];
      bool hold_slot = false;
      auto done_slot = [&] {
        if (hold_slot) {
          slot_owner.store(-1);
          CHECK(slot_holders.fetch_sub(1) == 1, "slot released by unit %zu but holders != 1", ui);
          pipe.ReleaseSliceSlot();
          hold_slot = false;
        }
      };
      if (u.kind != kWhole) {   // slice: take the single slot before "extracting"
        if (!pipe.AcquireSliceSlot(ui)) return;
        CHECK(slot_holders.fetch_add(1) == 0, "slice slot already held by unit %ld when unit %zu acquired it",
              slot_owner.load(), ui);
        slot_owner.store((long)ui);
        hold_slot = true;
        nap();   // the "extract"
      }
      if (u.err && u.err_pre_header) {   // open failure: error record instead of a header
        // NO done_slot(): an error while holding the slot keeps it (server semantics) so no later
        // slice extracts while the sender drains to the error record; Stop() wakes the waiters.
        Rec e; e.type = 4; e.unit = ui;
        pipe.Push(ui, std::move(e), false);
        pipe.MarkFail();
        return;   // the N=1 reader reads nothing past an error
      }
      if (u.kind == kSkipSlice) {   // 0-key slice: skip record, nothing shipped
        done_slot();
        Rec sk; sk.type = 6; sk.unit = ui;
        if (!pipe.Push(ui, std::move(sk), false)) return;
        continue;
      }
      {
        Rec h; h.type = 1; h.unit = ui;
        if (!pipe.Push(ui, std::move(h), false)) { done_slot(); return; }
      }
      for (int sgi = 0; sgi < u.nseg; ++sgi) {
        if (u.err && !u.err_pre_header && sgi == u.err_at_seg) {   // read failure mid-file
          Rec e; e.type = 4; e.unit = ui;   // NO done_slot(): error keeps the slot, as above
          pipe.Push(ui, std::move(e), false);
          pipe.MarkFail();
          return;
        }
        nap();   // the "HDFS read"
        Rec d; d.type = 2; d.unit = ui; d.seg = (uint64_t)sgi; d.data = PayloadOf(ui, (uint64_t)sgi, u.seg_bytes);
        if (!pipe.Push(ui, std::move(d), true)) { done_slot(); return; }
      }
      done_slot();   // slice "read completely and deleted" before its end record, as in the server
      Rec e; e.type = 3; e.unit = ui;
      if (!pipe.Push(ui, std::move(e), false)) return;
    }
  };

  std::vector<std::thread> readers;
  for (size_t t = 0; t < n_readers; ++t) readers.emplace_back(reader_fn, t);

  // ---- the sender: walks unit queues strictly in order, verifying content ----
  CaseResult res;
  std::mt19937 srng(seed ^ 0x5eed5eedu);
  auto snap = [&] { if (srng() % 10 == 0) std::this_thread::sleep_for(std::chrono::microseconds(srng() % 120)); };
  long consumed = 0;
  bool sabort = false;
  for (size_t ui = 0; !res.aborted && !sabort && ui < units.size(); ++ui) {
    bool got_header = false;
    uint64_t next_seg = 0;
    for (;;) {
      Rec r;
      CHECK(pipe.Pop(ui, &r), "Pop(unit %zu) failed while the sender runs", ui);
      CHECK(r.unit == ui, "record for unit %zu surfaced while the sender is on unit %zu", r.unit, ui);
      consumed++;
      snap();   // the "socket write"
      if (sender_abort_after >= 0 && consumed >= sender_abort_after) { sabort = true; break; }
      if (r.type == 6) {
        CHECK(units[ui].kind == kSkipSlice, "skip record from non-skip unit %zu", ui);
        CHECK(!got_header, "skip record after a header in unit %zu", ui);
        pipe.FinishUnit();
        break;
      }
      if (r.type == 4) {
        res.aborted = true;
        res.abort_unit = ui;
        break;
      }
      if (r.type == 1) {
        CHECK(!got_header, "second header in unit %zu", ui);
        got_header = true;
        res.headers_seen++;
        res.last_header_unit = ui;
      } else if (r.type == 2) {
        CHECK(got_header, "data before header in unit %zu", ui);
        CHECK(r.seg == next_seg, "unit %zu segment %llu arrived, expected %llu", ui,
              (unsigned long long)r.seg, (unsigned long long)next_seg);
        CHECK(r.data == PayloadOf(ui, r.seg, units[ui].seg_bytes), "unit %zu segment %llu payload mismatch",
              ui, (unsigned long long)r.seg);
        next_seg++;
      } else if (r.type == 3) {
        CHECK(got_header, "end before header in unit %zu", ui);
        CHECK(next_seg == (uint64_t)units[ui].nseg, "unit %zu ended after %llu of %d segments", ui,
              (unsigned long long)next_seg, units[ui].nseg);
        pipe.FinishUnit();
        break;
      }
    }
  }
  pipe.Stop();   // finish or abort: wake everything; every reader must join below (watchdog catches a hang)
  for (auto& t : readers) t.join();
  // An injected error on a slice-kind unit exits holding the slot (by design); everything else releases.
  int expect_held = 0;
  for (const auto& u : units) if (u.err && u.kind != kWhole) expect_held = 1;
  CHECK(slot_holders.load() == expect_held, "slice slot holders after join = %d, expected %d",
        slot_holders.load(), expect_held);
  return res;
}

std::vector<UnitSpec> RandomUnits(std::mt19937& rng, size_t n) {
  std::vector<UnitSpec> units(n);
  for (auto& u : units) {
    const unsigned k = rng() % 10;
    u.kind = k < 7 ? kWhole : (k < 9 ? kSlice : kSkipSlice);
    u.nseg = 1 + (int)(rng() % 6);
    u.seg_bytes = 1 + (int)(rng() % 64);
  }
  return units;
}

}  // namespace

int main() {
  size_t ran = 0;

  // ---- focused: the claim gate holds at most N units in flight ----
  {
    Watchdog wd("claim gate", 60);
    OrderedUnitPipe<Rec> pipe(/*n_units=*/10, /*n_readers=*/2, /*data_cap=*/4);
    size_t idx = 0;
    CHECK(pipe.Claim(&idx) && idx == 0, "first claim");
    CHECK(pipe.Claim(&idx) && idx == 1, "second claim");
    std::atomic<bool> third_claimed{false};
    std::thread t([&] { size_t i3 = 0; if (pipe.Claim(&i3)) { CHECK(i3 == 2, "third claim index"); third_claimed.store(true); } });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    CHECK(!third_claimed.load(), "claim 3 of 10 proceeded with 2 readers and 2 units in flight");
    pipe.FinishUnit();   // the sender consumed unit 0
    t.join();
    CHECK(third_claimed.load(), "claim 3 did not proceed after FinishUnit");
    pipe.Stop();
    ran++;
  }

  // ---- focused: the slice slot is granted strictly in unit order ----
  {
    Watchdog wd("slot order", 60);
    OrderedUnitPipe<Rec> pipe(/*n_units=*/4, /*n_readers=*/4, /*data_cap=*/4);
    pipe.AddSliceUnit(0);
    pipe.AddSliceUnit(2);
    std::atomic<bool> got2{false};
    std::thread t([&] { if (pipe.AcquireSliceSlot(2)) got2.store(true); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    CHECK(!got2.load(), "slice unit 2 took the free slot ahead of slice unit 0");
    CHECK(pipe.AcquireSliceSlot(0), "slice unit 0 could not take the slot");
    pipe.ReleaseSliceSlot();
    t.join();
    CHECK(got2.load(), "slice unit 2 did not get the slot after unit 0 released it");
    pipe.ReleaseSliceSlot();
    pipe.Stop();
    ran++;
  }

  // ---- randomized: normal end-to-end, N = 1..8 x 3 seeds, 1..300 units ----
  for (size_t n_readers = 1; n_readers <= 8; ++n_readers) {
    for (uint32_t seed = 1; seed <= 3; ++seed) {
      Watchdog wd("normal case", 120);
      std::mt19937 rng(1000 * (uint32_t)n_readers + seed);
      const size_t n = 1 + rng() % 300;
      const size_t cap = 1 + rng() % 8;
      auto units = RandomUnits(rng, n);
      size_t shipped = 0;
      for (const auto& u : units) if (u.kind != kSkipSlice) shipped++;
      CaseResult r = RunCase(units, n_readers, cap, rng(), /*sender_abort_after=*/-1);
      CHECK(!r.aborted, "normal case aborted (N=%zu seed=%u)", n_readers, seed);
      CHECK(r.headers_seen == shipped, "N=%zu seed=%u: %zu headers for %zu shipped units", n_readers, seed,
            r.headers_seen, shipped);
      ran++;
    }
  }

  // ---- randomized: error injection at a random unit ----
  for (size_t n_readers = 1; n_readers <= 8; ++n_readers) {
    for (uint32_t seed = 11; seed <= 12; ++seed) {
      Watchdog wd("error case", 120);
      std::mt19937 rng(7000 * (uint32_t)n_readers + seed);
      const size_t n = 2 + rng() % 299;
      const size_t cap = 1 + rng() % 8;
      auto units = RandomUnits(rng, n);
      const size_t eu = rng() % n;
      units[eu].err = true;
      units[eu].err_pre_header = (units[eu].kind == kSkipSlice) || (rng() % 2 == 0);
      units[eu].err_at_seg = (int)(rng() % (uint32_t)units[eu].nseg);
      CaseResult r = RunCase(units, n_readers, cap, rng(), /*sender_abort_after=*/-1);
      CHECK(r.aborted, "N=%zu seed=%u: sender did not abort on the injected error", n_readers, seed);
      CHECK(r.abort_unit == eu, "N=%zu seed=%u: aborted at unit %zu, error injected at %zu", n_readers, seed,
            r.abort_unit, eu);
      // No LATER unit's header was handed to the sender: it walks units in order and stopped at eu.
      CHECK(r.headers_seen == 0 || r.last_header_unit <= eu,
            "N=%zu seed=%u: a header past the error unit %zu was sent (last=%zu)", n_readers, seed, eu,
            r.last_header_unit);
      ran++;
    }
  }

  // ---- randomized: early sender abort (simulated socket write failure) ----
  for (size_t n_readers = 1; n_readers <= 8; ++n_readers) {
    Watchdog wd("sender abort case", 120);
    std::mt19937 rng(90000 + 17 * (uint32_t)n_readers);
    const size_t n = 2 + rng() % 299;
    const size_t cap = 1 + rng() % 8;
    auto units = RandomUnits(rng, n);
    RunCase(units, n_readers, cap, rng(), /*sender_abort_after=*/(long)(1 + rng() % (2 * n)));
    ran++;   // the CHECKs inside RunCase + the join under the watchdog are the assertions here
  }

  std::printf("test_ordered_unit_pipe: PASS (%zu cases: 2 focused, 24 normal, 16 error-injection, 8 sender-abort)\n",
              ran);
  return 0;
}
