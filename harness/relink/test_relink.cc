// [relink] PoC unit test for DBImpl::RegisterExternalFileInPlace + per-file GSN.
//
// Verifies (in-memory PoC — no restart):
//   (1) an existing external SST is registered into the MANIFEST and its keys are
//       readable via GET (0-copy: the file is renamed into the DB dir, not copied);
//   (2) the per-file GSN is actually applied at read time — a snapshot taken BEFORE
//       registering (at seqno S) does NOT see the registered keys, because they carry
//       seqno = gsn = S+10 > S. If the override were broken (keys at seqno 0 <= S),
//       the snapshot WOULD see them -> this test would fail. This is the GSN proof.
//   (3) a snapshot taken AFTER registering sees the keys;
//   (4) a newer write (seqno > gsn) wins over the registered version.
//
// Mirrors serverclient env handling: uses db->GetEnv() for the external SST so it
// behaves correctly whether the librocksdb default env is local or HDFS.
//
//   build/run: see relink/run_test.sh
#include <cstdio>
#include <string>

#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/options.h>
#include <rocksdb/sst_file_writer.h>

using namespace rocksdb;

static int fails = 0;
#define EXPECT(cond, msg)                                  \
  do {                                                     \
    if (!(cond)) {                                         \
      fprintf(stderr, "  [FAIL] %s\n", msg);               \
      fails++;                                             \
    } else {                                               \
      fprintf(stderr, "  [ok]   %s\n", msg);               \
    }                                                      \
  } while (0)
#define MUST(s)                                                              \
  do {                                                                       \
    Status _s = (s);                                                         \
    if (!_s.ok()) {                                                          \
      fprintf(stderr, "FATAL %s: %s\n", #s, _s.ToString().c_str());          \
      return 2;                                                              \
    }                                                                        \
  } while (0)

int main(int argc, char** argv) {
  std::string db_path = argc > 1 ? argv[1] : "/tmp/relink_test_db";
  std::string ext_path = argc > 2 ? argv[2] : "/tmp/relink_test_ext.sst";

  Options opt;
  opt.create_if_missing = true;

  DestroyDB(db_path, opt);
  DB* db = nullptr;
  MUST(DB::Open(opt, db_path, &db));

  // base data: kA in an SST (real seqno) establishes a baseline seqno S.
  MUST(db->Put(WriteOptions(), "kA", "vA"));
  MUST(db->Flush(FlushOptions()));
  SequenceNumber S = db->GetLatestSequenceNumber();
  fprintf(stderr, "base latest seqno S=%llu\n", (unsigned long long)S);

  // snapshot BEFORE registering -> must NOT see the registered keys (gsn > S).
  const Snapshot* snap_before = db->GetSnapshot();

  // external SST (disjoint keys k1,k2), written with the DB's env (HDFS or local).
  {
    Options sstopt;
    sstopt.env = db->GetEnv();
    SstFileWriter w(EnvOptions(), sstopt);
    MUST(w.Open(ext_path));
    MUST(w.Put("k1", "v_ext"));
    MUST(w.Put("k2", "v_ext"));
    MUST(w.Finish());
  }

  // register at level 2 with a per-file GSN well above S.
  SequenceNumber gsn = S + 10;
  Status rs = db->RegisterExternalFileInPlace(db->DefaultColumnFamily(), ext_path,
                                              /*level=*/2, gsn);
  fprintf(stderr, "RegisterExternalFileInPlace -> %s (gsn=%llu)\n",
          rs.ToString().c_str(), (unsigned long long)gsn);
  MUST(rs);

  std::string v;
  // (1) registered keys readable at latest.
  EXPECT(db->Get(ReadOptions(), "k1", &v).ok() && v == "v_ext",
         "GET k1 == v_ext (latest)");
  EXPECT(db->Get(ReadOptions(), "k2", &v).ok() && v == "v_ext",
         "GET k2 == v_ext (latest)");

  // (1b) 0-copy: external file was MOVED (renamed) into the DB dir, not copied.
  EXPECT(db->GetEnv()->FileExists(ext_path).IsNotFound(),
         "external path gone after register (renamed, not copied)");

  // (2) GSN proof: snapshot taken before register (seqno S) must NOT see k1
  //     (registered seqno = gsn = S+10 > S). Broken override (seqno 0) would see it.
  {
    ReadOptions ro;
    ro.snapshot = snap_before;
    Status g = db->Get(ro, "k1", &v);
    EXPECT(g.IsNotFound(),
           "GET k1 @ snapshot(before, seq=S) is NotFound (proves GSN=S+10 applied)");
  }

  // (3) a snapshot AFTER register sees it.
  const Snapshot* snap_after = db->GetSnapshot();
  {
    ReadOptions ro;
    ro.snapshot = snap_after;
    EXPECT(db->Get(ro, "k1", &v).ok() && v == "v_ext",
           "GET k1 @ snapshot(after) == v_ext");
  }

  // (4) a newer write (seqno > gsn) wins over the registered version.
  MUST(db->Put(WriteOptions(), "k1", "v_new"));
  EXPECT(db->Get(ReadOptions(), "k1", &v).ok() && v == "v_new",
         "GET k1 == v_new after newer put (newer beats GSN)");

  // (5) UnregisterFileInPlace (src-drop): remove the registered L2 file -> its
  //     only-in-file key (k2) disappears from this DB's view.
  {
    ColumnFamilyMetaData cfmeta;
    db->GetColumnFamilyMetaData(&cfmeta);
    int lvl = -1; uint64_t num = 0;
    for (const auto& L : cfmeta.levels)
      if (L.level == 2)
        for (const auto& f : L.files) { lvl = 2; num = f.file_number; }
    EXPECT(lvl == 2, "registered file present at level 2 (pre-unregister)");
    if (lvl == 2) {
      Status u = db->UnregisterFileInPlace(db->DefaultColumnFamily(), 2, num);
      EXPECT(u.ok(), "UnregisterFileInPlace ok");
      EXPECT(db->Get(ReadOptions(), "k2", &v).IsNotFound(),
             "GET k2 NotFound after unregister (file removed from MANIFEST)");
    }
  }

  db->ReleaseSnapshot(snap_before);
  db->ReleaseSnapshot(snap_after);
  db->Close();
  delete db;

  fprintf(stderr, "\n==== %s (fails=%d) ====\n", fails == 0 ? "ALL PASS" : "FAILURES",
          fails);
  return fails == 0 ? 0 : 1;
}
