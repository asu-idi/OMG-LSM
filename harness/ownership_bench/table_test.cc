#include "table.h"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

using ownershipbench_impl::BatchResult;
using ownershipbench_impl::FileId;
using ownershipbench_impl::Mode;
using ownershipbench_impl::Mutation;
using ownershipbench_impl::Table;

constexpr const char* kFile = "/ownership_bench/run_9/shard_4/123.sst";

BatchResult Apply(Table* table, std::initializer_list<Mutation> mutations) {
  return table->ApplyBatch(std::vector<Mutation>(mutations));
}

void TestCanonicalIdentity() {
  FileId id;
  assert(ownershipbench_impl::ParseFileId(kFile, &id));
  assert(id.run == 9 && id.origin == 4 && id.file == 123);
  assert(ownershipbench_impl::ParseFileId(
      "/ownership_bench/run_18446744073709551615/shard_4294967295/"
      "18446744073709551615.sst", &id));
  assert(id.run == UINT64_MAX && id.origin == UINT32_MAX && id.file == UINT64_MAX);
  for (const char* bad : {
           "/ownership_bench/run_09/shard_4/123.sst",
           "/ownership_bench/run_9/shard_04/123.sst",
           "/ownership_bench/run_9/shard_4/0123.sst",
           "/ownership_bench/run_9/shard_4/123.sst.extra",
           "/ownership_bench/run_9/shard_4294967296/123.sst",
           "/ownership_bench/run_18446744073709551616/shard_4/123.sst",
           "/ownership_bench/run_9/shard_4/-1.sst",
           "/ownership_bench/run_9/shard_4/123.log",
       }) {
    assert(!ownershipbench_impl::ParseFileId(bad, &id));
  }
}

void TestLifecycle(Mode mode) {
  Table table(mode, 8);
  // The physical file belongs to origin shard 4 throughout this sequence;
  // source owner 4 and destination owner 7 are separate live references.
  BatchResult created = Apply(&table, {{kFile, 4, 1}});
  assert(created.applied == 1 && created.registered == 1);
  BatchResult duplicate = Apply(&table, {{kFile, 4, 1}});
  assert(duplicate.applied == 0 && duplicate.duplicates == 1);
  BatchResult linked = Apply(&table, {{kFile, 7, 1}});
  assert(linked.applied == 1 && linked.registered == 1);

  auto snap = table.Inspect({kFile});
  assert(snap.files == 1 && snap.refs == 2);
  assert(snap.states.size() == 1 && snap.states[0].owners.size() == 2);

  BatchResult source_release = Apply(&table, {{kFile, 4, 2}});
  assert(source_release.applied == 1 && source_release.gc_decisions == 0);
  snap = table.Inspect({kFile});
  assert(snap.files == 1 && snap.refs == 1);
  assert(snap.states[0].owners.size() == 1 && snap.states[0].owners[0] == 7);

  BatchResult repeated_source_release = Apply(&table, {{kFile, 4, 2}});
  assert(repeated_source_release.applied == 0 && repeated_source_release.missing == 1);
  BatchResult dest_release = Apply(&table, {{kFile, 7, 2}});
  assert(dest_release.applied == 1 && dest_release.gc_decisions == 1);
  snap = table.Inspect({kFile});
  assert(snap.files == 0 && snap.refs == 0 && snap.states[0].owners.empty());
  assert(snap.registered == 2 && snap.unregistered == 2);
  assert(snap.duplicates == 1 && snap.missing == 1);
  assert(snap.gc_decisions == 1);
}

void TestNumericIdentityAndBatchOrder() {
  Table table(Mode::kStripedId, 17);
  const std::string a = "/ownership_bench/run_1/shard_2/9.sst";
  const std::string b = "/ownership_bench/run_1/shard_3/9.sst";
  const std::string c = "/ownership_bench/run_2/shard_2/9.sst";
  const BatchResult first = Apply(&table, {
      {a, 2, 1}, {a, 3, 1}, {a, 2, 2},
      {b, 2, 1}, {c, 2, 1},
  });
  assert(first.applied == 5 && first.gc_decisions == 0);
  auto snap = table.Inspect({a, b, c});
  assert(snap.files == 3 && snap.refs == 3);
  assert(snap.states[0].owners.size() == 1 && snap.states[0].owners[0] == 3);
  assert(snap.states[1].owners.size() == 1 && snap.states[1].owners[0] == 2);
  assert(snap.states[2].owners.size() == 1 && snap.states[2].owners[0] == 2);
  const BatchResult last = Apply(&table, {{a, 3, 2}, {b, 2, 2}, {c, 2, 2}});
  assert(last.applied == 3 && last.gc_decisions == 3);
  snap = table.Inspect({a, b, c});
  assert(snap.files == 0 && snap.refs == 0 && snap.gc_decisions == 3);
  assert(Apply(&table, {{"/ownership_bench/run_01/shard_2/9.sst", 2, 1}})
             .invalid == 1);
}

void TestConcurrentSameFileAndIndependentFiles() {
  Table table(Mode::kStripedPath, 32, 1000);
  constexpr int kThreads = 16;
  std::atomic<int> ready{0};
  std::atomic<bool> start{false};
  std::atomic<uint64_t> applied{0}, duplicates{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (int i = 0; i < kThreads; ++i) {
    workers.emplace_back([&, i] {
      ready.fetch_add(1);
      while (!start.load()) std::this_thread::yield();
      const BatchResult same = Apply(&table, {{kFile, 4, 1}});
      applied.fetch_add(same.applied);
      duplicates.fetch_add(same.duplicates);
      for (int n = 0; n < 100; ++n) {
        const std::string path = "/ownership_bench/run_9/shard_" +
                                 std::to_string(i) + "/" + std::to_string(n) +
                                 ".sst";
        const BatchResult created = Apply(&table, {{path, static_cast<uint32_t>(i), 1}});
        assert(created.applied == 1);
      }
    });
  }
  while (ready.load() != kThreads) std::this_thread::yield();
  start.store(true);
  for (auto& worker : workers) worker.join();
  assert(applied.load() == 1 && duplicates.load() == kThreads - 1);
  const auto snap = table.Inspect({kFile});
  assert(snap.files == 1601 && snap.refs == 1601);
  assert(snap.states[0].owners.size() == 1 && snap.states[0].owners[0] == 4);

  workers.clear();
  std::atomic<uint64_t> released{0}, missing{0};
  for (int i = 0; i < kThreads; ++i) {
    workers.emplace_back([&] {
      const BatchResult result = Apply(&table, {{kFile, 4, 2}});
      released.fetch_add(result.applied);
      missing.fetch_add(result.missing);
    });
  }
  for (auto& worker : workers) worker.join();
  assert(released.load() == 1 && missing.load() == kThreads - 1);
  const auto after = table.Inspect({kFile});
  assert(after.files == 1600 && after.refs == 1600);
  assert(after.gc_decisions == 1);
}

void TestNoop() {
  Table table(Mode::kNoop, 64);
  const BatchResult result = Apply(&table, {{kFile, 4, 1}, {kFile, 4, 2},
                                            {"", 4, 1}, {kFile, 4, 99}});
  assert(result.applied == 2 && result.invalid == 2);
  assert(result.lock_wait_ns == 0 && result.lock_hold_ns == 0);
  table.RecordHandlerNs(123);
  const auto snap = table.Inspect({kFile});
  assert(snap.files == 0 && snap.refs == 0 && snap.gc_decisions == 0);
  assert(snap.batches == 1 && snap.mutations == 4 && snap.handler_ns == 123);
}

}  // namespace

int main() {
  TestCanonicalIdentity();
  TestLifecycle(Mode::kGlobalPath);
  TestLifecycle(Mode::kStripedPath);
  TestLifecycle(Mode::kStripedId);
  TestNumericIdentityAndBatchOrder();
  TestConcurrentSameFileAndIndependentFiles();
  TestNoop();
  std::cout << "table_test: PASS\n";
}
