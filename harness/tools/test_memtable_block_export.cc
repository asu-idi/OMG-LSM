// [parallel memtable block 2026-10-24] Real-engine regression for the driver
// helper. Run with tools/run_memtable_block_export_test.sh; no RDMA/HDFS needed.
#include "../common/memtable_block_export.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "rocksdb/env.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/utilities/stackable_db.h"

// Some local static development builds omit the remote service object. This
// opt-in shim supplies ONLY that service, explicitly asking RocksDB to compact
// locally. DB, iterator, builder, install, and flush are the actual engine.
#ifdef MEMTABLE_BLOCK_TEST_LOCAL_COMPACTION
#include "db/compaction/compaction_service.h"
namespace rocksdb {
CompactionServiceJobStatus MyTestCompactionService::StartV2(
    const CompactionServiceJobInfo&, const std::string&) {
  return CompactionServiceJobStatus::kUseLocal;
}
CompactionServiceJobStatus MyTestCompactionService::WaitForCompleteV2(
    const CompactionServiceJobInfo&, CompactionAdditionInfo*, std::string*) {
  return CompactionServiceJobStatus::kUseLocal;
}
}  // namespace rocksdb
#endif

namespace {
using keygroup::BuildMemTableBlock;
using keygroup::BuildMemTableBlockBalanced;
using keygroup::MemTableBlockBuildResult;
using keygroup::SplitMemTableRange;
using Expected = std::map<std::string, std::string>;
constexpr rocksdb::SequenceNumber kBlockSeq = 1000000;
constexpr uint64_t kCap = std::numeric_limits<uint32_t>::max();
constexpr uint64_t kTenantLo = 210453397504;   // original KVCache migration range
constexpr uint64_t kTenantHi = 6734508720128;
constexpr uint64_t kTenantBase = uint64_t{50} << 32;

void Check(bool ok, const std::string& why) {
  if (!ok) {
    std::fprintf(stderr, "FAIL: %s\n", why.c_str());
    std::exit(1);
  }
}
void Must(const rocksdb::Status& s) { Check(s.ok(), s.ToString()); }

std::string Key(uint64_t k) {
  std::string s(8, '\0');
  for (int i = 0; i < 8; ++i) s[7 - i] = static_cast<char>(k >> (8 * i));
  return s;
}
uint64_t KeyNumber(const std::string& s) {
  Check(s.size() == 8, "numeric boundary must be 8 bytes");
  uint64_t k = 0;
  for (unsigned char c : s) k = (k << 8) | c;
  return k;
}

class TestDB {
 public:
  explicit TestDB(const std::string& path, size_t write_buffer_bytes = 128ull << 20) {
    rocksdb::Options options;
    options.create_if_missing = true;
    options.error_if_exists = true;
    options.disable_auto_compactions = true;
    options.write_buffer_size = write_buffer_bytes;
    options.max_write_buffer_number = 8;
    options.compression = rocksdb::kNoCompression;
    // A total-order range walk must still work when prefix bloom is enabled.
    options.prefix_extractor.reset(rocksdb::NewFixedPrefixTransform(8));
    options.memtable_prefix_bloom_size_ratio = 0.1;
    rocksdb::DB* opened = nullptr;
    Must(rocksdb::DB::Open(options, path, &opened));
    db.reset(opened);
  }
  void Put(const std::string& k, const std::string& value) {
    rocksdb::WriteOptions wo;
    wo.disableWAL = true;
    Must(db->Put(wo, k, value));
  }
  void Delete(const std::string& k) {
    rocksdb::WriteOptions wo;
    wo.disableWAL = true;
    Must(db->Delete(wo, k));
  }
  std::unique_ptr<rocksdb::DB> db;
};

rocksdb::ReadOptions ReadAt(const rocksdb::Snapshot* snapshot) {
  rocksdb::ReadOptions ro;
  ro.snapshot = snapshot;
  ro.read_tier = rocksdb::kMemtableTier;
  ro.fill_cache = false;
  return ro;
}

MemTableBlockBuildResult Build(rocksdb::DB* db,
                              const rocksdb::Snapshot* snapshot,
                              uint64_t lo, uint64_t hi, size_t workers,
                              uint64_t cap = kCap) {
  MemTableBlockBuildResult out;
  Must(BuildMemTableBlock(db, ReadAt(snapshot), SplitMemTableRange(lo, hi, workers),
                         kBlockSeq, cap, 4096, &out));
  return out;
}

MemTableBlockBuildResult BuildBalanced(rocksdb::DB* db,
                                      const rocksdb::Snapshot* snapshot,
                                      uint64_t lo, uint64_t hi, size_t workers,
                                      uint64_t cap = kCap) {
  MemTableBlockBuildResult out;
  Must(BuildMemTableBlockBalanced(db, ReadAt(snapshot), lo, hi, workers,
                                 kBlockSeq, cap, 4096, &out));
  return out;
}

uint32_t Varint(const std::string& data, size_t* pos) {
  uint32_t n = 0;
  for (unsigned shift = 0; shift <= 28; shift += 7) {
    Check(*pos < data.size(), "truncated varint");
    const auto c = static_cast<unsigned char>(data[(*pos)++]);
    n |= static_cast<uint32_t>(c & 127) << shift;
    if (!(c & 128)) return n;
  }
  Check(false, "invalid varint");
  return 0;
}

// Independent decoder checks the destination's entry layout, sequence/type,
// every offset, order, and actual values (including the selected snapshot).
void CheckEntries(const MemTableBlockBuildResult& block, const Expected& expected) {
  Check(block.offsets.size() == expected.size(), "entry count");
  size_t pos = 0, index = 0;
  for (const auto& kv : expected) {
    Check(block.offsets[index++] == pos, "offset does not point to entry start");
    const uint32_t n = Varint(block.data, &pos);
    Check(n >= 8 && pos + n <= block.data.size(), "internal key length");
    Check(block.data.substr(pos, n - 8) == kv.first, "key/order mismatch");
    pos += n - 8;
    uint64_t tag = 0;
    for (unsigned i = 0; i < 8; ++i)
      tag |= static_cast<uint64_t>(static_cast<unsigned char>(block.data[pos++])) << (8 * i);
    Check(tag == ((kBlockSeq << 8) | 1), "sequence/type mismatch");
    const uint32_t vlen = Varint(block.data, &pos);
    Check(pos + vlen <= block.data.size(), "value length");
    Check(block.data.substr(pos, vlen) == kv.second, "snapshot/latest value mismatch");
    pos += vlen;
  }
  Check(pos == block.data.size(), "trailing encoded bytes");
}

void CheckSame(const MemTableBlockBuildResult& a, const MemTableBlockBuildResult& b) {
  Check(a.data == b.data, "serial/parallel data differs");
  Check(a.offsets == b.offsets, "serial/parallel offsets differ");
}

void TestSplits() {
  Check(SplitMemTableRange(7, 7, 16).empty(), "empty range");
  Check(SplitMemTableRange(8, 7, 16).empty(), "reversed range");
  for (auto range : {std::pair<uint64_t, uint64_t>{3, 8}, {16, 144},
                     {0, std::numeric_limits<uint64_t>::max()},
                     {std::numeric_limits<uint64_t>::max() - 3,
                      std::numeric_limits<uint64_t>::max()}}) {
    for (size_t workers : {size_t{1}, size_t{3}, size_t{16}, size_t{64}}) {
      auto bounds = SplitMemTableRange(range.first, range.second, workers);
      Check(bounds.front() == Key(range.first) && bounds.back() == Key(range.second),
            "split endpoints");
      Check(bounds.size() == std::min<uint64_t>(workers, range.second - range.first) + 1,
            "split worker count");
      uint64_t smallest = std::numeric_limits<uint64_t>::max(), largest = 0;
      for (size_t i = 1; i < bounds.size(); ++i) {
        Check(bounds[i - 1] < bounds[i], "split must strictly advance");
        const uint64_t width = KeyNumber(bounds[i]) - KeyNumber(bounds[i - 1]);
        smallest = std::min(smallest, width);
        largest = std::max(largest, width);
      }
      Check(largest - smallest <= 1, "split widths differ by more than one");
    }
  }
  std::puts("PASS split boundaries, small spans, UINT64 overflow");
}

void CheckDestination(const std::string& path,
                      const MemTableBlockBuildResult& source,
                      const Expected& expected) {
  TestDB dst(path);
  auto storage = std::make_shared<MemTableBlockBuildResult>(source);
  rocksdb::ExternalMemTableBlock block;
  block.data = storage->data.data();
  block.data_size = storage->data.size();
  block.offsets = storage->offsets.data();
  block.count = storage->offsets.size();
  block.smallest_seqno = block.largest_seqno = kBlockSeq;
  block.request_flush = false;
  std::atomic<size_t> released{0};
  block.release = [storage, &released] { ++released; };
  Must(dst.db->InstallExternalMemTable(dst.db->DefaultColumnFamily(), std::move(block)));
  auto verify = [&] {
    for (const auto& kv : expected) {
      std::string got;
      Must(dst.db->Get(rocksdb::ReadOptions(), kv.first, &got));
      Check(got == kv.second, "destination value differs");
    }
  };
  verify();
  // A post-install write must win over the exported single-sequence block.
  const auto& first = *expected.begin();
  dst.Put(first.first, "destination-newer");
  rocksdb::FlushOptions fo;
  fo.allow_write_stall = true;
  fo.wait = true;
  Must(dst.db->Flush(fo));
  std::string got;
  Must(dst.db->Get(rocksdb::ReadOptions(), first.first, &got));
  Check(got == "destination-newer", "post-install overwrite lost after flush");
  for (auto it = std::next(expected.begin()); it != expected.end(); ++it) {
    Must(dst.db->Get(rocksdb::ReadOptions(), it->first, &got));
    Check(got == it->second, "exported value lost after flush");
  }
  dst.db.reset();
  Check(released == 1, "block backing storage must be released once");
}

void TestSnapshotAndInstall(const std::string& root) {
  TestDB src(root + "/snapshot_source");
  Expected expected;
  for (uint64_t i = 0; i < 160; ++i) {
    const std::string value = "immutable-" + std::to_string(i);
    src.Put(Key(i), value);
    if (i >= 16 && i < 144) expected[Key(i)] = value;
  }
  Must(src.db->PauseBackgroundWork());
  rocksdb::FlushOptions fo;
  fo.wait = false;
  fo.allow_write_stall = true;
  Must(src.db->Flush(fo));
  uint64_t imm = 0;
  Check(src.db->GetIntProperty("rocksdb.num-immutable-mem-table", &imm) && imm > 0,
        "test must contain an immutable memtable");
  for (uint64_t i = 16; i < 144; i += 2) {
    const std::string value = "active-" + std::to_string(i);
    src.Put(Key(i), value);
    expected[Key(i)] = value;
  }
  for (uint64_t i = 21; i < 144; i += 7) {
    src.Delete(Key(i));
    expected.erase(Key(i));  // DBIter intentionally hides tombstones.
  }
  for (uint64_t i = 16; i < 144; i += 8) {
    const auto k = Key(i) + std::string("\0suffix", 7);
    src.Put(k, "suffix-at-boundary");
    expected[k] = "suffix-at-boundary";
  }
  const auto* snapshot = src.db->GetSnapshot();
  Check(snapshot != nullptr, "snapshot acquisition");
  for (uint64_t i = 16; i < 144; i += 3) src.Put(Key(i), "after-snapshot");
  for (uint64_t i = 17; i < 144; i += 5) src.Delete(Key(i));
  src.Put(Key(31) + "new", "created-after-snapshot");
  const auto serial = Build(src.db.get(), snapshot, 16, 144, 1);
  CheckEntries(serial, expected);
  for (size_t workers : {size_t{2}, size_t{3}, size_t{16}, size_t{64}}) {
    const auto parallel = Build(src.db.get(), snapshot, 16, 144, workers);
    CheckSame(serial, parallel);
    CheckEntries(parallel, expected);
    const auto balanced = BuildBalanced(src.db.get(), snapshot, 16, 144, workers);
    CheckSame(serial, balanced);
    CheckEntries(balanced, expected);
  }
  CheckDestination(root + "/snapshot_destination", serial, expected);
  src.db->ReleaseSnapshot(snapshot);
  Must(src.db->ContinueBackgroundWork());
  std::puts("PASS active+immutable versions, snapshot writes/deletes, boundaries, install+flush");
}

void TestEmptySkewAndBudget(const std::string& root) {
  TestDB src(root + "/budget_source");
  const auto* empty_snapshot = src.db->GetSnapshot();
  auto empty = Build(src.db.get(), empty_snapshot, 0, 1000000, 16, 0);
  Check(empty.data.empty() && empty.offsets.empty(), "empty range needs no pool");
  empty = Build(src.db.get(), empty_snapshot, 7, 7, 16, 0);
  Check(empty.data.empty(), "zero-width range");
  Check(BuildBalanced(src.db.get(), empty_snapshot, 0, 1000000, 16, 0).data.empty(),
        "balanced empty range needs no pool");
  Check(BuildBalanced(src.db.get(), empty_snapshot, 7, 7, 16, 0).data.empty(),
        "balanced zero-width range");
  src.db->ReleaseSnapshot(empty_snapshot);

  Expected expected;
  for (uint64_t i = 1000; i < 1128; ++i) {
    const std::string value(1500 + i % 17, static_cast<char>('a' + i % 26));
    src.Put(Key(i), value);
    expected[Key(i)] = value;
  }
  const auto* snapshot = src.db->GetSnapshot();
  auto serial = Build(src.db.get(), snapshot, 0, 1000000, 1);
  auto parallel = Build(src.db.get(), snapshot, 0, 1000000, 16, serial.data.size());
  CheckSame(serial, parallel);
  CheckEntries(parallel, expected);
  Check(parallel.stats.min_worker_keys == 0 && parallel.stats.max_worker_keys == 128,
        "skew case must leave other workers empty");
  CheckSame(serial, BuildBalanced(src.db.get(), snapshot, 0, 1000000, 16, serial.data.size()));
  for (size_t workers : {size_t{1}, size_t{16}}) {
    for (uint64_t cap : {uint64_t{0}, uint64_t{1}, uint64_t{65536},
                         static_cast<uint64_t>(serial.data.size() - 1)}) {
      MemTableBlockBuildResult out;
      // Rejecting a new build must not leave earlier successful output around.
      out.data = "stale";
      out.offsets.push_back(0);
      const auto s = BuildMemTableBlock(src.db.get(), ReadAt(snapshot),
          SplitMemTableRange(0, 1000000, workers), kBlockSeq, cap, 1024, &out);
      Check(s.IsIncomplete(), "over-budget must be Incomplete: " + s.ToString());
      Check(out.data.empty() && out.offsets.empty(), "oversize publishes partial output");
      Check(out.required_bytes > cap, "oversize must report required bytes");
      out.data = "stale";
      out.offsets.push_back(0);
      const auto balanced = BuildMemTableBlockBalanced(src.db.get(), ReadAt(snapshot),
          0, 1000000, workers, kBlockSeq, cap, 1024, &out);
      Check(balanced.IsIncomplete(), "balanced over-budget must be Incomplete: " + balanced.ToString());
      Check(out.data.empty() && out.offsets.empty(), "balanced oversize publishes partial output");
      Check(out.required_bytes > cap, "balanced oversize must report required bytes");
    }
  }
  src.db->ReleaseSnapshot(snapshot);

  // Aggregate cap, with every worker contributing less than the 64 KiB batch:
  // its final remainder must still count toward the global limit.
  TestDB spread(root + "/spread_source");
  for (uint64_t i = 0; i < 16; ++i) spread.Put(Key(i), std::string(100, 'v'));
  const auto* spread_snapshot = spread.db->GetSnapshot();
  auto all = Build(spread.db.get(), spread_snapshot, 0, 16, 16);
  CheckSame(all, Build(spread.db.get(), spread_snapshot, 0, 16, 16, all.data.size()));
  MemTableBlockBuildResult out;
  auto s = BuildMemTableBlock(spread.db.get(), ReadAt(spread_snapshot),
      SplitMemTableRange(0, 16, 16), kBlockSeq, all.data.size() - 1, 0, &out);
  Check(s.IsIncomplete() && out.data.empty() && out.offsets.empty(), "aggregate final-byte cap");
  spread.db->ReleaseSnapshot(spread_snapshot);
  std::puts("PASS empty/skewed shards, exact/zero/single-entry/aggregate byte budgets");
}

// The public estimates describe internal entries and may be zero or badly
// biased. Forward every actual read to RocksDB; alter only the planning hint.
class MisleadingStatsDB : public rocksdb::StackableDB {
 public:
  MisleadingStatsDB(rocksdb::DB* base, bool zero)
      : StackableDB(std::shared_ptr<rocksdb::DB>(base, [](rocksdb::DB*) {})), zero_(zero) {}
  using rocksdb::StackableDB::GetApproximateMemTableStats;
  void GetApproximateMemTableStats(rocksdb::ColumnFamilyHandle*, const rocksdb::Range& range,
                                  uint64_t* count, uint64_t* bytes) override {
    *count = zero_ ? 0 : (KeyNumber(range.start.ToString()) < kTenantBase + 32768 ? 10000000 : 1);
    *bytes = *count * 50;
  }
 private:
  bool zero_;
};

void TestSparseTenantSnapshot(const std::string& root) {
  TestDB src(root + "/tenant_snapshot_source");
  constexpr uint64_t keys = 65536;
  Expected expected;
  // KVCache keys use tenant.slot << 32 | pos. The numeric migration range is
  // enormous compared with the populated positions of this one active tenant.
  for (uint64_t i = 0; i < keys; ++i) {
    const auto key = Key(kTenantBase + i);
    const auto value = "tenant-immutable-" + std::to_string(i);
    src.Put(key, value);
    expected[key] = value;
  }
  src.Put(Key(kTenantLo - 1), "outside-low");
  src.Put(Key(kTenantHi), "outside-exclusive-high");
  Must(src.db->PauseBackgroundWork());
  rocksdb::FlushOptions fo;
  fo.wait = false;
  fo.allow_write_stall = true;
  Must(src.db->Flush(fo));
  uint64_t immutable = 0;
  Check(src.db->GetIntProperty("rocksdb.num-immutable-mem-table", &immutable) && immutable > 0,
        "tenant regression must retain immutable data");
  for (uint64_t i = 0; i < keys; i += 2) {
    const auto key = Key(kTenantBase + i);
    const auto value = "tenant-active-" + std::to_string(i);
    src.Put(key, value);
    expected[key] = value;
  }
  for (uint64_t i = 0; i < keys; i += 11) {
    src.Delete(Key(kTenantBase + i));
    expected.erase(Key(kTenantBase + i));
  }
  const auto* snapshot = src.db->GetSnapshot();
  for (uint64_t i = 0; i < keys; i += 3) src.Put(Key(kTenantBase + i), "newer-than-snapshot");
  for (uint64_t i = 0; i < keys; i += 7) src.Delete(Key(kTenantBase + i));
  // Planning estimates see these distant new keys, although this snapshot must
  // not export them. Approximate internal-entry counts are only planning hints.
  for (uint64_t i = 0; i < 256; ++i)
    src.Put(Key((uint64_t{1000} << 32) + i), "new-distant-tenant");
  const auto serial = Build(src.db.get(), snapshot, kTenantLo, kTenantHi, 1);
  const auto numeric = Build(src.db.get(), snapshot, kTenantLo, kTenantHi, 16);
  CheckEntries(serial, expected);
  CheckSame(serial, numeric);
  Check(numeric.stats.workers == 16 && numeric.stats.min_worker_keys == 0 &&
            numeric.stats.max_worker_keys == expected.size(),
        "tenant fixture must reproduce the original one-worker concentration");
  const auto balanced = BuildBalanced(src.db.get(), snapshot, kTenantLo, kTenantHi, 16);
  CheckSame(serial, balanced);
  CheckEntries(balanced, expected);
  Check(balanced.stats.workers == 16 && balanced.stats.partitions > 16 &&
            balanced.stats.partitions <= 128,
        "tenant planner must create bounded parallel work");
  Check(balanced.stats.max_partition_keys <= expected.size() / 4,
        "tenant planner left most visible keys in one indivisible partition");
  Check(balanced.stats.partition_probes > 0 && balanced.stats.partition_probes < 4096,
        "tenant planner must use bounded probes rather than a full preliminary scan");
  for (bool zero_hint : {false, true}) {
    MisleadingStatsDB misleading(src.db.get(), zero_hint);
    const auto hinted = BuildBalanced(&misleading, snapshot, kTenantLo, kTenantHi, 16);
    CheckSame(serial, hinted);
    Check(hinted.stats.max_partition_keys <= expected.size() / 8,
          "misleading estimates starved a large populated partition");
  }
  std::printf("TENANT_SNAPSHOT keys=%zu partitions=%zu max_partition=%llu worker_min=%llu worker_max=%llu\n",
              expected.size(), balanced.stats.partitions,
              static_cast<unsigned long long>(balanced.stats.max_partition_keys),
              static_cast<unsigned long long>(balanced.stats.min_worker_keys),
              static_cast<unsigned long long>(balanced.stats.max_worker_keys));
  src.db->ReleaseSnapshot(snapshot);
  Must(src.db->ContinueBackgroundWork());
  std::puts("PASS sparse tenant snapshot, immutable/active versions, tombstones, populated partitions, and misleading estimates");
}

void TestBalancedBoundaries(const std::string& root) {
  TestDB src(root + "/balanced_boundary_source");
  const uint64_t hi = std::numeric_limits<uint64_t>::max();
  const uint64_t lo = hi - 1024;
  Expected expected;
  src.Put(Key(lo - 1), "outside-low");
  src.Put(Key(hi), "outside-high");
  for (uint64_t i = 0; i < 33; ++i) {
    const auto key = Key(lo + i * 31);
    src.Put(key, "near-uint64-max");
    expected[key] = "near-uint64-max";
  }
  src.Put(Key(hi - 1) + "suffix", "last-numeric-position-suffix");
  expected[Key(hi - 1) + "suffix"] = "last-numeric-position-suffix";
  const auto* snapshot = src.db->GetSnapshot();
  const auto serial = Build(src.db.get(), snapshot, lo, hi, 1);
  const auto balanced = BuildBalanced(src.db.get(), snapshot, lo, hi, 64);
  CheckSame(serial, balanced);
  CheckEntries(balanced, expected);
  Check(balanced.stats.partitions <= expected.size(), "small range must not invent nonempty tasks");
  CheckSame(Build(src.db.get(), snapshot, lo, lo + 1, 1),
            BuildBalanced(src.db.get(), snapshot, lo, lo + 1, 64));
  Check(BuildBalanced(src.db.get(), snapshot, 0, lo - 1, 64).data.empty(),
        "nonempty DB can have an empty requested range");
  src.db->ReleaseSnapshot(snapshot);
  std::puts("PASS populated planner singleton/empty ranges, suffix keys, and UINT64 boundaries");
}

class MidReadFailureIterator : public rocksdb::Iterator {
 public:
  explicit MidReadFailureIterator(rocksdb::Iterator* base, bool reverse_failure = false)
      : base_(base), reverse_failure_(reverse_failure) {}
  bool Valid() const override { return !failed_ && base_->Valid(); }
  void SeekToFirst() override { base_->SeekToFirst(); }
  void SeekToLast() override { base_->SeekToLast(); }
  void Seek(const rocksdb::Slice& key) override { base_->Seek(key); }
  void SeekForPrev(const rocksdb::Slice& key) override {
    if (reverse_failure_) failed_ = true;
    else base_->SeekForPrev(key);
  }
  void Next() override {
    if (++steps_ == 3) failed_ = true;
    else base_->Next();
  }
  void Prev() override { base_->Prev(); }
  rocksdb::Slice key() const override { return base_->key(); }
  rocksdb::Slice value() const override { return base_->value(); }
  rocksdb::Status status() const override {
    return failed_ ? rocksdb::Status::IOError("injected mid-read failure") : base_->status();
  }
 private:
  std::unique_ptr<rocksdb::Iterator> base_;
  size_t steps_ = 0;
  bool failed_ = false;
  bool reverse_failure_;
};

class FailingDB : public rocksdb::StackableDB {
 public:
  FailingDB(rocksdb::DB* base, int mode)
      : StackableDB(std::shared_ptr<rocksdb::DB>(base, [](rocksdb::DB*) {})),
        mode_(mode) {}
  using rocksdb::StackableDB::NewIterator;
  rocksdb::Iterator* NewIterator(const rocksdb::ReadOptions& ro,
                                rocksdb::ColumnFamilyHandle* cf) override {
    if (mode_ == 1) throw std::runtime_error("injected iterator construction failure");
    if (mode_ == 2) return new MidReadFailureIterator(db_->NewIterator(ro, cf));
    if (mode_ == 3)
      return rocksdb::NewErrorIterator(rocksdb::Status::Incomplete("injected iterator incomplete"));
    if (mode_ == 4) return new MidReadFailureIterator(db_->NewIterator(ro, cf), true);
    return rocksdb::NewErrorIterator(rocksdb::Status::IOError("injected iterator status"));
  }
 private:
  int mode_;
};

void TestFailures(const std::string& root) {
  TestDB src(root + "/failure_source");
  for (uint64_t i = 0; i < 160; ++i) src.Put(Key(i), "value-before-failure");
  const auto* snapshot = src.db->GetSnapshot();
  for (int mode : {0, 1, 2, 3}) {
    FailingDB failing(src.db.get(), mode);
    MemTableBlockBuildResult out;
    const auto s = BuildMemTableBlock(&failing, ReadAt(snapshot),
        SplitMemTableRange(0, 160, 16), kBlockSeq, kCap, 0, &out);
    Check(!s.ok(), "iterator failure must fail the whole build");
    if (mode == 3) Check(s.IsIncomplete(), "iterator Incomplete status must be preserved");
    Check(out.data.empty() && out.offsets.empty(), "failed worker publishes output");
  }
  for (int mode : {0, 1, 3, 4}) {
    FailingDB failing(src.db.get(), mode);
    MemTableBlockBuildResult out;
    const auto s = BuildMemTableBlockBalanced(&failing, ReadAt(snapshot),
        0, 160, 16, kBlockSeq, kCap, 0, &out);
    Check(!s.ok(), "planning iterator failure must fail the whole build");
    if (mode == 3) Check(s.IsIncomplete(), "planning Incomplete status must be preserved");
    Check(out.data.empty() && out.offsets.empty(), "planning failure publishes output");
  }
  MemTableBlockBuildResult no_snapshot;
  const auto invalid = BuildMemTableBlock(src.db.get(), ReadAt(nullptr),
      SplitMemTableRange(0, 160, 16), kBlockSeq, kCap, 0, &no_snapshot);
  Check(invalid.IsInvalidArgument(), "parallel build must reject a missing snapshot");
  Check(no_snapshot.data.empty() && no_snapshot.offsets.empty(), "missing snapshot publishes output");
  const auto invalid_plan = BuildMemTableBlockBalanced(src.db.get(), ReadAt(nullptr),
      0, 160, 16, kBlockSeq, kCap, 0, &no_snapshot);
  Check(invalid_plan.IsInvalidArgument(), "balanced build must reject a missing snapshot");
  src.db->ReleaseSnapshot(snapshot);
  std::puts("PASS initial/mid-read iterator status and worker exception propagation");
}

void Benchmark(const std::string& root, uint64_t keys) {
  if (keys == 0) return;
  Check(keys >= 1024 && keys <= 4000000, "benchmark supports 1K..4M keys for bounded smoke");
  TestDB src(root + "/benchmark_source", 1ull << 30);
  for (uint64_t i = 0; i < keys; ++i) src.Put(Key(kTenantBase + i), std::string(32, 'v'));
  const auto* snapshot = src.db->GetSnapshot();
  uint64_t reserve = 0;
  Check(src.db->GetIntProperty("rocksdb.cur-size-all-mem-tables", &reserve), "benchmark reserve hint");
  MemTableBlockBuildResult serial, numeric, balanced;
  Must(BuildMemTableBlock(src.db.get(), ReadAt(snapshot), SplitMemTableRange(kTenantLo, kTenantHi, 1),
                         kBlockSeq, kCap, reserve, &serial));
  Check(serial.offsets.size() == keys, "benchmark data unexpectedly flushed out of the memtable");
  Must(BuildMemTableBlock(src.db.get(), ReadAt(snapshot), SplitMemTableRange(kTenantLo, kTenantHi, 16),
                         kBlockSeq, kCap, reserve, &numeric));
  Must(BuildMemTableBlockBalanced(src.db.get(), ReadAt(snapshot), kTenantLo, kTenantHi, 16,
                                 kBlockSeq, kCap, reserve, &balanced));
  CheckSame(serial, numeric);
  CheckSame(serial, balanced);
  // Scheduler fairness and elapsed times vary by machine/load. Only partition
  // size is a correctness gate; report worker totals and timings for diagnosis.
  std::printf("SYNTHETIC_SKEW keys=%llu bytes=%zu serial_build=%.6fs serial_merge=%.6fs "
              "numeric_build=%.6fs numeric_merge=%.6fs partition=%.6fs "
              "scan_build=%.6fs merge=%.6fs workers=%zu partitions=%zu partition_probes=%llu "
              "max_partition_keys=%llu worker_keys_min=%llu worker_keys_max=%llu (real engine, no RDMA)\n",
              static_cast<unsigned long long>(keys), serial.data.size(),
              serial.stats.scan_build_secs, serial.stats.merge_secs,
              numeric.stats.scan_build_secs, numeric.stats.merge_secs,
              balanced.stats.partition_secs, balanced.stats.scan_build_secs, balanced.stats.merge_secs,
              balanced.stats.workers, balanced.stats.partitions,
              static_cast<unsigned long long>(balanced.stats.partition_probes),
              static_cast<unsigned long long>(balanced.stats.max_partition_keys),
              static_cast<unsigned long long>(balanced.stats.min_worker_keys),
              static_cast<unsigned long long>(balanced.stats.max_worker_keys));
  Check(numeric.stats.max_worker_keys == keys, "benchmark must reproduce numeric partition concentration");
  Check(balanced.stats.workers == 16 && balanced.stats.partitions > 16 && balanced.stats.partitions <= 128,
        "benchmark must create bounded tasks for the full worker pool");
  Check(balanced.stats.max_partition_keys <= keys / 8,
        "benchmark planner failed to divide the sparse tenant population");
  src.db->ReleaseSnapshot(snapshot);
}
}  // namespace

int main(int argc, char** argv) {
  Check(argc == 2 || argc == 3, "usage: test_memtable_block_export DB_ROOT [benchmark_keys]");
  const std::string root = argv[1];
  Must(rocksdb::Env::Default()->CreateDirIfMissing(root));
  TestSplits();
  TestSnapshotAndInstall(root);
  TestEmptySkewAndBudget(root);
  TestSparseTenantSnapshot(root);
  TestBalancedBoundaries(root);
  TestFailures(root);
  Benchmark(root, argc == 3 ? std::stoull(argv[2]) : 0);
  std::puts("PASS all parallel memtable export tests");
}
