// Standalone state tests:
//   c++ -std=c++17 -O2 -pthread tools/migration_ownership_test.cc -o TEST
// Engine regression: additionally define MIGRATION_OWNERSHIP_WITH_ROCKSDB,
// include the matching CaaS-LSM headers, link librocksdb, and pass a fresh
// scratch path.
#include "../common/migration_ownership.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <string>
#include <thread>
#include <vector>

#ifdef MIGRATION_OWNERSHIP_WITH_ROCKSDB
#include <rocksdb/compaction_filter.h>
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/sst_file_writer.h>
#endif

namespace {
using keygroup::ImportGuard;
using keygroup::MigGroup;
using keygroup::MigrationOwnership;

void Check(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

MigGroup Range(uint64_t lo, uint64_t hi) {
  MigGroup group;
  group.lo = lo;
  group.hi = hi;
  return group;
}

void TestOwnershipAndPins() {
  MigrationOwnership ownership;
  const MigGroup group = Range(100, 200);
  Check(!ownership.NeedsReadFilter(), "initial state needs no read filter");
  Check(ownership.Owned(10, true), "default owner is preserved");
  Check(!ownership.Owned(100, false), "incoming group starts unowned");
  {
    ImportGuard guard(ownership);
    Check(guard.Begin(group), "first import begins");
    Check(!guard.Begin(Range(300, 400)), "second active BEGIN rejected");
    Check(ownership.NeedsReadFilter(), "import raises read filter gate");
    Check(!ownership.Owned(100, false), "pin does not expose unowned data");
    Check(ownership.Retained(100, false), "lower bound protected");
    Check(ownership.Retained(199, false), "last imported key protected");
    Check(!ownership.Retained(200, false), "upper bound excluded");
    Check(!ownership.Retained(99, false), "foreign key remains collectable");
    Check(!ownership.Retained(300, false), "rejected BEGIN adds no pin");
  }
  Check(!ownership.Retained(100, false), "disconnect releases import pin");
  Check(ownership.NeedsReadFilter(), "abort keeps read filtering active");

  ImportGuard committed(ownership);
  Check(committed.Begin(group), "guard starts");
  ownership.SetOwned(group, true);
  committed.Reset();
  committed.Reset();
  Check(ownership.NeedsReadFilter(), "ownership publication raises read gate");
  Check(ownership.Owned(100, false), "commit makes data readable");
  // This also models a SETOWN reply lost after commit: connection teardown must
  // release only the pin, without rolling back committed ownership.
  Check(ownership.Retained(100, false), "commit survives unpin or lost ack");
  ownership.SetOwned(Range(125, 175), false);
  Check(!ownership.Owned(150, true), "last matching delta overrides default");
  Check(ownership.Owned(120, false), "disjoint part stays owned");
  Check(ownership.NeedsReadFilter(),
        "read gate stays raised after giving up keys");

  MigrationOwnership overlap;
  const uint64_t first = overlap.BeginImport(Range(10, 30));
  const uint64_t second = overlap.BeginImport(Range(20, 40));
  Check(first != 0 && second != 0 && first != second, "unique import tokens");
  overlap.EndImport(first);
  Check(!overlap.Retained(15, false), "released exclusive portion unprotected");
  Check(overlap.Retained(25, false), "overlapping import keeps its protection");
  overlap.EndImport(first);
  Check(overlap.Retained(25, false),
        "repeated release cannot unpin another import");
  overlap.EndImport(second);
  Check(!overlap.Retained(25, false), "last abort releases overlap");

  MigGroup hash;
  hash.is_range = false;
  hash.B = 8;
  hash.buckets = {1, 5};
  ImportGuard hashed(overlap);
  Check(hashed.Begin(hash), "hash import begins");
  for (uint64_t key = 0; key < 1024; ++key) {
    uint64_t bucket = keygroup::MigrationHash64(key) % hash.B;
    Check(overlap.Retained(key, false) == (bucket == 1 || bucket == 5),
          "hash protection is limited to migrating buckets");
    Check(!overlap.Owned(key, false),
          "hash pin leaves read ownership unchanged");
  }
  hashed.Reset();
  hash.B = 0;
  Check(!hash.Has(5), "invalid zero-bucket group cannot divide by zero");
  std::puts(
      "PASS ownership, commit/abort, RAII, overlapping pins, hash groups");
}

void TestConcurrentUpdates() {
  MigrationOwnership ownership;
  constexpr int kThreads = 8;
  constexpr int kPerThread = 64;
  std::atomic<int> ready{0};
  std::atomic<bool> start{false};
  std::vector<std::thread> writers;
  for (int thread = 0; thread < kThreads; ++thread) {
    writers.emplace_back([&, thread] {
      ready.fetch_add(1);
      while (!start.load()) std::this_thread::yield();
      for (int n = 0; n < kPerThread; ++n) {
        const uint64_t key = thread * kPerThread + n;
        ownership.SetOwned(Range(key, key + 1), true);
      }
    });
  }
  while (ready.load() != kThreads) std::this_thread::yield();
  start.store(true);
  for (auto& writer : writers) writer.join();
  for (int key = 0; key < kThreads * kPerThread; ++key) {
    Check(ownership.Owned(key, false), "concurrent ownership update lost");
  }

  MigrationOwnership handoff;
  constexpr int kKeys = 128;
  std::vector<uint64_t> tokens;
  for (int key = 0; key < kKeys; ++key) {
    tokens.push_back(handoff.BeginImport(Range(key, key + 1)));
  }
  std::atomic<bool> done{false};
  std::atomic<bool> lost{false};
  std::atomic<int> checked{0};
  std::thread reader([&] {
    do {
      for (int key = 0; key < kKeys; ++key) {
        if (!handoff.Retained(key, false)) lost.store(true);
      }
      checked.fetch_add(1);
    } while (!done.load());
  });
  while (checked.load() == 0) std::this_thread::yield();
  for (int key = 0; key < kKeys; ++key) {
    handoff.SetOwned(Range(key, key + 1), true);
    handoff.EndImport(tokens[key]);
  }
  done.store(true);
  reader.join();
  Check(!lost.load(), "commit-to-unpin created a retention gap");
  std::puts(
      "PASS concurrent ownership updates and atomic commit/unpin retention");
}

#ifdef MIGRATION_OWNERSHIP_WITH_ROCKSDB
void Must(const rocksdb::Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

std::string Key(uint64_t key) {
  std::string encoded(8, '\0');
  for (int i = 7; i >= 0; --i) {
    encoded[i] = static_cast<char>(key & 255);
    key >>= 8;
  }
  return encoded;
}

// [cluster fix 2026-10-11] Every path a DB wrote is checked through the DB's
// own Env, never std::filesystem: this fork's DEFAULT Env routes bare paths
// through HDFS (CaaS-LSM env/env_posix.cc NewHdfsFileSystem), so on a CN the
// test DBs, their SSTs and MANIFESTs live in HDFS and the local directory stays
// empty -- the local-FS checks failed with "flushed source SST must exist"
// while the engine was fine. On a plain Linux box Env::Default() is posix and
// the same calls check the local tree, so both worlds use one code path.
bool Exists(rocksdb::Env* env, const std::string& path) {
  return env->FileExists(path).ok();
}
bool Gone(rocksdb::Env* env, const std::string& path) {
  return env->FileExists(path).IsNotFound();
}

uint64_t Decode(const rocksdb::Slice& key) {
  Check(key.size() == 8, "unexpected test key length");
  uint64_t decoded = 0;
  for (unsigned char byte : key.ToString()) decoded = (decoded << 8) | byte;
  return decoded;
}

class OwnershipFilter : public rocksdb::CompactionFilter {
 public:
  OwnershipFilter(MigrationOwnership& ownership, bool pin_aware)
      : ownership_(ownership), pin_aware_(pin_aware) {}
  const char* Name() const override { return "MigrationOwnershipRegression"; }
  bool Filter(int, const rocksdb::Slice& key, const rocksdb::Slice&,
              std::string*, bool*) const override {
    ++calls;
    const uint64_t decoded = Decode(key);
    const bool default_owned = decoded >= 1000;
    return !(pin_aware_ ? ownership_.Retained(decoded, default_owned)
                        : ownership_.Owned(decoded, default_owned));
  }
  mutable std::atomic<uint64_t> calls{0};

 private:
  MigrationOwnership& ownership_;
  bool pin_aware_;
};

class TestDB {
 public:
  TestDB(const std::string& path, bool pin_aware)
      : filter(ownership, pin_aware), path_(path) {
    // Refuse existing paths; no test run should delete another run's database.
    // (Env::Default() = the env the DB opens on: HDFS on a CN, posix elsewhere.)
    Check(Gone(rocksdb::Env::Default(), path_), "test DB path already exists");
    options.create_if_missing = true;
    options.error_if_exists = true;
    options.disable_auto_compactions = true;
    options.num_levels = 3;
    options.max_open_files =
        128;  // Required by in-place external registration.
    options.compression = rocksdb::kNoCompression;
    options.compaction_filter = &filter;
    rocksdb::DB* opened = nullptr;
    Must(rocksdb::DB::Open(options, path_, &opened));
    db.reset(opened);
  }

  void Register(const std::vector<uint64_t>& keys) {
    const std::string external = path_ + "/import.sst";
    rocksdb::SstFileWriter writer(rocksdb::EnvOptions(), options);
    Must(writer.Open(external));
    for (uint64_t key : keys) Must(writer.Put(Key(key), "shipped"));
    rocksdb::ExternalSstFileInfo info;
    Must(writer.Finish(&info));
    rocksdb::ExternalFileForRegister file;
    file.external_file = external;
    file.level = 0;
    file.global_seqno = db->GetLatestSequenceNumber() + 1;
    file.smallest_user = Key(keys.front());
    file.largest_user = Key(keys.back());
    file.file_size = info.file_size;
    Must(db->RegisterExternalFilesInPlace(db->DefaultColumnFamily(), {file}));
    std::string count;
    Check(
        db->GetProperty("rocksdb.num-files-at-level0", &count) && count == "1",
        "external SST must be registered at L0");
  }

  void CatchUp(uint64_t key) {
    Must(db->Put(rocksdb::WriteOptions(), Key(key), "catchup"));
    rocksdb::FlushOptions flush;
    flush.wait = true;
    Must(db->Flush(flush));
  }

  void Compact() {
    const uint64_t before = filter.calls.load();
    rocksdb::CompactRangeOptions compact;
    compact.exclusive_manual_compaction = true;
    compact.change_level = true;
    compact.target_level = 2;
    compact.bottommost_level_compaction =
        rocksdb::BottommostLevelCompaction::kForce;
    Must(db->CompactRange(compact, nullptr, nullptr));
    Check(filter.calls.load() > before, "forced compaction did not run filter");
  }

  bool Missing(uint64_t key) {
    std::string value;
    auto status = db->Get(rocksdb::ReadOptions(), Key(key), &value);
    if (status.IsNotFound()) return true;
    Must(status);
    return false;
  }

  void ExpectValue(uint64_t key, const char* expected) {
    std::string value;
    Must(db->Get(rocksdb::ReadOptions(), Key(key), &value));
    Check(value == expected, "incorrect latest value after compaction");
  }

  // [rename baseline 2026-10-10] The directory this DB was opened on; the
  // rename test checks that a moved SST lands directly under it.
  const std::string& Path() const { return path_; }

  MigrationOwnership ownership;
  OwnershipFilter filter;
  rocksdb::Options options;
  std::unique_ptr<rocksdb::DB> db;

 private:
  std::string path_;
};

std::vector<uint64_t> ShippedKeys() {
  std::vector<uint64_t> keys;
  for (uint64_t key = 100; key < 200; ++key) keys.push_back(key);
  keys.push_back(220);   // Foreign key: a pin must not suppress all filtering.
  keys.push_back(1100);  // Destination's original data remains protected.
  return keys;
}

bool HasMemtableKey(rocksdb::DB* db, uint64_t key) {
  rocksdb::ReadOptions read;
  read.read_tier = rocksdb::kMemtableTier;
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(read));
  it->Seek(Key(key));
  Must(it->status());
  return it->Valid() && it->key() == Key(key);
}

bool FilesCover(const rocksdb::ColumnFamilyMetaData& metadata, uint64_t key) {
  const std::string encoded = Key(key);
  for (const auto& level : metadata.levels) {
    for (const auto& file : level.files) {
      if (file.smallestkey <= encoded && encoded <= file.largestkey)
        return true;
    }
  }
  return false;
}

void TestSourceViewOrdering(const std::string& root) {
  {
    TestDB source(root + "/source_files_first", true);
    Must(source.db->Put(rocksdb::WriteOptions(), Key(120), "pending"));
    rocksdb::ColumnFamilyMetaData files;
    source.db->GetColumnFamilyMetaData(&files);
    // Deterministically force the previously racy interleaving: inventory,
    // completed background flush, then memtable-only extraction.
    rocksdb::FlushOptions flush;
    flush.wait = true;
    Must(source.db->Flush(flush));
    Check(!FilesCover(files, 120) && !HasMemtableKey(source.db.get(), 120),
          "old files-before-memtable ordering must reproduce missing coverage");
    source.ExpectValue(120, "pending");
  }
  {
    TestDB source(root + "/source_memtable_first", true);
    Must(source.db->Put(rocksdb::WriteOptions(), Key(120), "pending"));
    const bool captured_memtable = HasMemtableKey(source.db.get(), 120);
    rocksdb::FlushOptions flush;
    flush.wait = true;
    Must(source.db->Flush(flush));
    rocksdb::ColumnFamilyMetaData files;
    source.db->GetColumnFamilyMetaData(&files);
    Check(captured_memtable && FilesCover(files, 120),
          "memtable-before-files ordering must cover a concurrent flush");
    Check(!HasMemtableKey(source.db.get(), 120),
          "flush actually left memtable");
    source.ExpectValue(120, "pending");
  }
  std::puts(
      "PASS forced source flush: old view order loses coverage; fixed order "
      "covers key");
}

void TestSstCompaction(const std::string& root) {
  const MigGroup group = Range(100, 200);
  {
    TestDB old(root + "/old", false);
    ImportGuard guard(old.ownership);
    Check(guard.Begin(group), "old behavior reproduction begins import");
    old.Register(ShippedKeys());
    old.ExpectValue(120, "shipped");
    old.CatchUp(150);
    old.Compact();
    old.ownership.SetOwned(group, true);
    guard.Reset();
    unsigned lost = 0;
    for (uint64_t key = 100; key < 200; ++key) lost += old.Missing(key);
    Check(lost == 100, "old filter did not reproduce pre-ownership data loss");
    old.ExpectValue(1100, "shipped");
    std::printf("PASS old filter reproduces post-SETOWN loss: %u/100 missing\n",
                lost);
  }
  {
    TestDB fixed(root + "/fixed", true);
    ImportGuard guard(fixed.ownership);
    Check(guard.Begin(group), "fixed import begins");
    fixed.Register(ShippedKeys());
    fixed.CatchUp(150);
    Check(!fixed.ownership.Owned(120, false), "data not owned before commit");
    fixed.Compact();
    Check(fixed.Missing(220), "foreign key must still be collected");
    fixed.ExpectValue(1100, "shipped");
    fixed.ownership.SetOwned(group, true);
    guard.Reset();
    fixed.Compact();
    for (uint64_t key = 100; key < 200; ++key) {
      fixed.ExpectValue(key, key == 150 ? "catchup" : "shipped");
    }
    std::puts(
        "PASS registered L0 SST + flushed catch-up: 0/100 missing after "
        "commit/unpin");
    fixed.ownership.SetOwned(group, false);
    fixed.Compact();
    for (uint64_t key = 100; key < 200; ++key) {
      Check(fixed.Missing(key), "outgoing ownership drop was not collected");
    }
    fixed.ExpectValue(1100, "shipped");
    std::puts("PASS owned-to-unowned cleanup drops migrated keys only");
  }
  {
    TestDB aborted(root + "/abort", true);
    {
      ImportGuard guard(aborted.ownership);
      Check(guard.Begin(group), "abort import begins");
      aborted.Register(ShippedKeys());
      aborted.CatchUp(150);
      aborted.Compact();
      aborted.ExpectValue(120, "shipped");
      aborted.ExpectValue(150, "catchup");
    }  // Simulated disconnect before ownership commit.
    aborted.Compact();
    for (uint64_t key = 100; key < 200; ++key) {
      Check(aborted.Missing(key), "aborted import was not collected");
    }
    aborted.ExpectValue(1100, "shipped");
    std::puts(
        "PASS disconnect/abort releases pin; unowned imported data is "
        "collected");
  }
  {
    TestDB hashed(root + "/hash", true);
    MigGroup hash;
    hash.is_range = false;
    hash.B = 8;
    hash.buckets = {1, 5};
    ImportGuard guard(hashed.ownership);
    Check(guard.Begin(hash), "hash import begins");
    std::vector<uint64_t> keys;
    for (uint64_t key = 0; key < 128; ++key) keys.push_back(key);
    hashed.Register(keys);
    hashed.Compact();
    hashed.ownership.SetOwned(hash, true);
    guard.Reset();
    hashed.Compact();
    for (uint64_t key : keys) {
      Check(hashed.Missing(key) == !hash.Has(key),
            "hash compaction retained incorrect buckets");
    }
    std::puts(
        "PASS registered SST hash buckets survive only for imported group");
  }
}

// [rename baseline 2026-10-10] What the relink source ships for one of its
// flushed SSTs: the absolute path, its own file number (for the src drop) and
// the user-key bounds + size that let the destination register without an
// open.
struct SourceSst {
  std::string path;
  uint64_t file_number = 0;
  std::string smallest;
  std::string largest;
  uint64_t size = 0;
};

// Writes `keys` to `source` and flushes them into exactly one L0 SST (the
// source stays open, as ExportRelink's source does). Note the ordering: no
// other flush may have run, so the one L0 file is the one just written.
SourceSst FlushSourceSst(TestDB& source, const std::vector<uint64_t>& keys,
                         const char* value) {
  for (uint64_t key : keys) {
    Must(source.db->Put(rocksdb::WriteOptions(), Key(key), value));
  }
  rocksdb::FlushOptions flush;
  flush.wait = true;
  Must(source.db->Flush(flush));
  rocksdb::ColumnFamilyMetaData metadata;
  source.db->GetColumnFamilyMetaData(&metadata);
  Check(!metadata.levels.empty() && metadata.levels[0].files.size() == 1,
        "source flush must leave exactly one L0 SST");
  const rocksdb::SstFileMetaData& file = metadata.levels[0].files[0];
  SourceSst sst;
  sst.path = file.db_path + file.name;  // what ExportRelink ships (dir + /N.sst)
  sst.file_number = file.file_number;
  sst.smallest = file.smallestkey;
  sst.largest = file.largestkey;
  sst.size = file.size;
  Check(Exists(source.db->GetEnv(), sst.path),
        "flushed source SST must exist");
  return sst;
}

// Registers a source SST at `dest` the way the dst's OP_MIG_RELINK_REG_BATCH
// handler does: bounds + size supplied (no open at the destination), GSN = the
// destination's next seqno. `rename` selects the June rename baseline
// (ExternalFileForRegister::rename_into_db) over the in-place reference.
// Returns the GSN the file was registered at.
rocksdb::SequenceNumber RegisterSourceSst(TestDB& dest, const SourceSst& sst,
                                          bool rename) {
  rocksdb::ExternalFileForRegister file;
  file.external_file = sst.path;
  file.level = 0;
  file.global_seqno = dest.db->GetLatestSequenceNumber() + 1;
  file.smallest_user = sst.smallest;
  file.largest_user = sst.largest;
  file.file_size = sst.size;
  file.rename_into_db = rename;
  Must(dest.db->RegisterExternalFilesInPlace(dest.db->DefaultColumnFamily(),
                                             {file}));
  std::string count;
  Check(dest.db->GetProperty("rocksdb.num-files-at-level0", &count) &&
            count == "1",
        "source SST must be registered at the destination's L0");
  return file.global_seqno;
}

// [rename baseline 2026-10-10] Engine side of --relink_mode=rename: the
// destination MOVES the source's flushed SST into its own directory under a
// fresh number (FileSystem::RenameFile, no copy), registers it with an EMPTY
// external_path and the GSN, and serves the keys; the source then drops its
// MANIFEST entry and the new UnregisterFilesInPlace counters report the drop
// with nothing skipped.
void TestRenameRegister(const std::string& root) {
  TestDB source(root + "/rename_source", true);
  TestDB dest(root + "/rename_dest", true);
  std::vector<uint64_t> keys;
  for (uint64_t key = 100; key < 200; ++key) keys.push_back(key);
  const SourceSst sst = FlushSourceSst(source, keys, "moved");
  const rocksdb::SequenceNumber gsn =
      RegisterSourceSst(dest, sst, /*rename=*/true);

  rocksdb::ColumnFamilyMetaData metadata;
  dest.db->GetColumnFamilyMetaData(&metadata);
  Check(!metadata.levels.empty() && metadata.levels[0].files.size() == 1,
        "renamed SST must be the destination's only L0 file");
  const rocksdb::SstFileMetaData& moved = metadata.levels[0].files[0];
  const std::string moved_path = dest.Path() + moved.name;
  Check(Exists(dest.db->GetEnv(), moved_path),
        "renamed SST must exist at <dest>/<num>.sst");
  Check(Gone(source.db->GetEnv(), sst.path),
        "source path must be gone after the rename");
  Check(moved.external_path.empty(),
        "rename-registered file must carry no external_path");
  Check(moved.smallest_seqno == gsn && moved.largest_seqno == gsn,
        "GSN must be recorded as the renamed file's seqno bounds");
  Check(moved.size == sst.size, "renamed file keeps the shipped size");
  for (uint64_t key : keys) dest.ExpectValue(key, "moved");

  // Source side of the handoff: drop the entry whose bytes moved away. Nothing
  // is being compacted (auto compactions are off), so nothing may be skipped --
  // the rename-mode source gates on skipped_busy == 0.
  rocksdb::UnregisterInPlaceStats stats;
  Must(source.db->UnregisterFilesInPlace(source.db->DefaultColumnFamily(),
                                         {{0, sst.file_number}}, &stats));
  Check(stats.dropped == 1 && stats.skipped_busy == 0 &&
            stats.skipped_gone == 0,
        "source unregister must drop the renamed file with no skips");
  Must(source.db->UnregisterFilesInPlace(source.db->DefaultColumnFamily(),
                                         {{0, sst.file_number}}, &stats));
  Check(stats.dropped == 0 && stats.skipped_busy == 0 &&
            stats.skipped_gone == 1,
        "repeated unregister must report the entry as already gone");
  Check(source.Missing(100), "source no longer serves a handed-off key");
  for (uint64_t key : keys) dest.ExpectValue(key, "moved");
  std::printf(
      "PASS rename register: %s moved to %s, %zu keys read at GSN %llu, "
      "source drop dropped=1 busy=0 gone=0\n",
      sst.path.c_str(), moved_path.c_str(), keys.size(),
      static_cast<unsigned long long>(gsn));

  // [rename fix 2026-10-10] The undo path, without engine fault injection: a
  // batch of {valid file, nonexistent path}, both rename_into_db with bounds
  // and size supplied so the fallback open never sees the missing file and the
  // batch reaches the rename pass. The valid rename succeeds, the missing one
  // fails, and the engine must rename the valid file back, commit nothing,
  // leave no <num>.sst in its own directory and report renamed == 0 with no
  // rename-back failure (the pending-output reservation taken for the pass is
  // released on this return path too).
  {
    TestDB undo_source(root + "/rename_source_undo", true);
    TestDB undo_dest(root + "/rename_dest_undo", true);
    std::vector<uint64_t> undo_keys;
    for (uint64_t key = 300; key < 400; ++key) undo_keys.push_back(key);
    const SourceSst valid = FlushSourceSst(undo_source, undo_keys, "undone");
    rocksdb::ExternalFileForRegister good;
    good.external_file = valid.path;
    good.level = 0;
    good.global_seqno = undo_dest.db->GetLatestSequenceNumber() + 1;
    good.smallest_user = valid.smallest;
    good.largest_user = valid.largest;
    good.file_size = valid.size;
    good.rename_into_db = true;
    rocksdb::ExternalFileForRegister missing = good;
    missing.external_file = undo_source.Path() + "/does_not_exist.sst";
    missing.smallest_user = Key(500);  // disjoint bounds: a valid L0 pair
    missing.largest_user = Key(600);
    missing.file_size = 1;
    rocksdb::RegisterInPlaceStats stats;
    const rocksdb::Status failed = undo_dest.db->RegisterExternalFilesInPlace(
        undo_dest.db->DefaultColumnFamily(), {good, missing}, &stats);
    Check(!failed.ok(), "a batch with a nonexistent rename source must fail");
    Check(stats.renamed == 0 && stats.rename_back_failed == 0,
          "failed batch must report renamed=0 and no rename-back failure");
    std::string count;
    Check(undo_dest.db->GetProperty("rocksdb.num-files-at-level0", &count) &&
              count == "0",
          "failed batch must register nothing at the destination");
    Check(Exists(undo_source.db->GetEnv(), valid.path),
          "valid file must be back at its SOURCE path after the undo");
    {
      std::vector<std::string> children;
      Must(undo_dest.db->GetEnv()->GetChildren(undo_dest.Path(), &children));
      for (const std::string& child : children) {
        Check(child.size() < 4 || child.compare(child.size() - 4, 4, ".sst") != 0,
              "no <num>.sst may be left under the destination directory");
      }
    }
    for (uint64_t key : undo_keys) undo_source.ExpectValue(key, "undone");
    // The undone file is still a usable source: the same register, now with
    // only the valid file, succeeds and the destination serves the keys.
    good.global_seqno = undo_dest.db->GetLatestSequenceNumber() + 1;
    Must(undo_dest.db->RegisterExternalFilesInPlace(
        undo_dest.db->DefaultColumnFamily(), {good}, &stats));
    Check(stats.renamed == 1 && stats.rename_back_failed == 0,
          "retry after the undo must rename exactly the valid file");
    Check(Gone(undo_source.db->GetEnv(), valid.path),
          "retry must move the valid file away from the source path");
    for (uint64_t key : undo_keys) undo_dest.ExpectValue(key, "undone");
    std::printf(
        "PASS rename register undo: {valid, missing} failed with '%s', valid "
        "file restored at the source, dest L0 empty, retry renamed=1\n",
        failed.ToString().c_str());
  }
}

// Relink-shaped in-place register (the production route): the SST stays in
// the SOURCE DB's directory and the destination references it through
// external_path + GSN. With the import pin taken BEFORE the register
// (Feature A: OP_MIG_PREPARE precedes OP_MIG_EXPORT) the destination's own
// compaction keeps every group key; releasing the pin WITHOUT SetOwned (abort)
// lets the next compaction collect them.
void TestRelinkRegisterBeforeOwn(const std::string& root) {
  const MigGroup group = Range(100, 200);
  {
    SourceSst sst;
    {
      TestDB source(root + "/relink_source_pinned", true);
      sst = FlushSourceSst(source, ShippedKeys(), "relinked");
    }  // Source closed first: its live file is never purged by a close.
    TestDB pinned(root + "/relink_dest_pinned", true);
    ImportGuard guard(pinned.ownership);
    Check(guard.Begin(group), "relink import pin begins before the register");
    RegisterSourceSst(pinned, sst, /*rename=*/false);
    rocksdb::ColumnFamilyMetaData metadata;
    pinned.db->GetColumnFamilyMetaData(&metadata);
    Check(metadata.levels[0].files[0].external_path == sst.path,
          "in-place register must keep the source path as external_path");
    Check(Exists(pinned.db->GetEnv(), sst.path),
          "in-place register must not move the source file");
    Check(!pinned.ownership.Owned(120, false),
          "relinked data is not owned before SETOWN");
    pinned.Compact();
    unsigned lost = 0;
    for (uint64_t key = 100; key < 200; ++key) lost += pinned.Missing(key);
    Check(lost == 0,
          "pinned relink register lost keys to the destination's compaction");
    Check(pinned.Missing(220), "foreign key must still be collected");
    pinned.ExpectValue(1100, "relinked");
    pinned.ownership.SetOwned(group, true);
    guard.Reset();
    pinned.Compact();
    for (uint64_t key = 100; key < 200; ++key) {
      pinned.ExpectValue(key, "relinked");
    }
    std::puts(
        "PASS relink register under PREPARE pin: 0/100 missing before and "
        "after SETOWN");
  }
  {
    SourceSst sst;
    {
      TestDB source(root + "/relink_source_abort", true);
      sst = FlushSourceSst(source, ShippedKeys(), "relinked");
    }
    TestDB aborted(root + "/relink_dest_abort", true);
    {
      ImportGuard guard(aborted.ownership);
      Check(guard.Begin(group), "aborted relink import pin begins");
      RegisterSourceSst(aborted, sst, /*rename=*/false);
      aborted.ExpectValue(120, "relinked");
    }  // Pin released without SetOwned: the coordinator aborted.
    aborted.Compact();
    for (uint64_t key = 100; key < 200; ++key) {
      Check(aborted.Missing(key), "aborted relink import was not collected");
    }
    aborted.ExpectValue(1100, "relinked");
    std::puts(
        "PASS relink pin released without SETOWN: imported keys collected");
  }
}
#endif
}  // namespace

int main(int argc, char** argv) {
  try {
    TestOwnershipAndPins();
    TestConcurrentUpdates();
#ifdef MIGRATION_OWNERSHIP_WITH_ROCKSDB
    Check(argc == 2, "usage: migration_ownership_test NEW_SCRATCH_DIRECTORY");
    // [cluster fix 2026-10-11] the scratch root is created on the env the DBs
    // open on (HDFS on a CN), where DB::Open will put them anyway.
    Check(Gone(rocksdb::Env::Default(), argv[1]), "scratch directory must be new");
    Must(rocksdb::Env::Default()->CreateDirIfMissing(argv[1]));
    TestSourceViewOrdering(argv[1]);
    TestSstCompaction(argv[1]);
    TestRenameRegister(argv[1]);           // [rename baseline 2026-10-10]
    TestRelinkRegisterBeforeOwn(argv[1]);  // Feature A: pin before register
#else
    (void)argc;
    (void)argv;
    std::puts(
        "SKIP engine regression (build with MIGRATION_OWNERSHIP_WITH_ROCKSDB)");
#endif
    std::puts("ALL PASS");
    return 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "FAIL: %s\n", error.what());
    return 1;
  }
}
