// [relink §26] Round-trip smoke for NON-UNIFORM aligned-SST boundaries.
// Verifies the exact CN->CSA path: KeyGroupAlignedPartitionerFactory (with an explicit
// boundary list) -> GetStringFromColumnFamilyOptions -> GetColumnFamilyOptionsFromString
// -> reconstructed factory cuts at the list (and ONLY at the list — cold span uncut).
//
// Build/run on a node with the CaaS-LSM build (no HDFS/DB access needed; options code only):
//   g++ -std=c++17 -O2 -I$CAAS_SRC/include test_kgb_roundtrip.cc \
//       -L$CAAS_BUILD -lrocksdb -Wl,-rpath,$CAAS_BUILD -lpthread -ldl -o test_kgb_roundtrip
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <string>

#include "rocksdb/convenience.h"
#include "rocksdb/options.h"
#include "rocksdb/sst_partitioner.h"

using namespace rocksdb;

static std::string MkKey(uint64_t v) {  // big-endian fixed-width 8B key (engine convention)
  std::string k(8, '\0');
  for (int i = 7; i >= 0; i--) { k[i] = (char)(v & 0xff); v >>= 8; }
  return k;
}

static int g_fail = 0;
#define CHECK(cond, msg)                                            \
  do {                                                              \
    if (cond) printf("  PASS  %s\n", msg);                          \
    else { printf("  FAIL  %s\n", msg); g_fail = 1; }               \
  } while (0)

int main() {
  // h=0.03125 cell shape: hot [0, 250k) split 4-way, cold [250k, 8M) uncut.
  const std::string kBnd = "62500_125000_187500_250000";

  auto fac = NewKeyGroupAlignedPartitionerFactory(32000000ull, 128ull);
  static_cast<KeyGroupAlignedPartitionerFactory*>(fac.get())->boundaries_encoded_ = kBnd;

  ColumnFamilyOptions cf;
  cf.sst_partitioner_factory = fac;

  ConfigOptions cfg;
  cfg.ignore_unknown_options = true;  // mirror CompactionServiceInput::Read

  std::string s;
  Status st = GetStringFromColumnFamilyOptions(cfg, cf, &s);
  CHECK(st.ok(), "serialize CF options");
  size_t p = s.find("sst_partitioner_factory");
  printf("  serialized: %s\n",
         p == std::string::npos ? "(missing!)" : s.substr(p, 160).c_str());

  ColumnFamilyOptions cf2;
  st = GetColumnFamilyOptionsFromString(cfg, ColumnFamilyOptions(), s, &cf2);
  CHECK(st.ok(), "parse CF options string");
  CHECK(cf2.sst_partitioner_factory != nullptr, "factory reconstructed");
  auto* f2 = static_cast<KeyGroupAlignedPartitionerFactory*>(
      cf2.sst_partitioner_factory.get());
  CHECK(std::string(f2->Name()) == KeyGroupAlignedPartitionerFactory::kClassName(),
        "factory class name");
  printf("  boundaries after round-trip: '%s'\n", f2->boundaries_encoded_.c_str());
  CHECK(f2->boundaries_encoded_ == kBnd, "boundary list survived round-trip");
  CHECK(f2->key_space_ == 32000000ull && f2->num_groups_ == 128ull,
        "key_space/num_groups survived");

  SstPartitioner::Context ctx;
  ctx.is_full_compaction = false;
  ctx.is_manual_compaction = false;
  ctx.output_level = 1;
  auto part = f2->CreatePartitioner(ctx);
  CHECK(part != nullptr, "partitioner created for L1");

  auto cut = [&](uint64_t a, uint64_t b) {
    std::string ka = MkKey(a), kb = MkKey(b);
    Slice sa(ka), sb(kb);
    PartitionerRequest req(sa, sb, 0);
    return part->ShouldPartition(req) == kRequired;
  };
  CHECK(cut(62499, 62500), "cut at hot boundary 62500");
  CHECK(cut(187499, 187500), "cut at hot boundary 187500");
  CHECK(cut(249999, 250000), "cut at hot end 250000");
  CHECK(!cut(200000, 240000), "no cut inside hot chunk (187500,250000)");
  CHECK(!cut(250000, 7999999), "NO cut across entire cold span (the whole point)");
  CHECK(part->CanDoTrivialMove(Slice(MkKey(300000)), Slice(MkKey(7000000))),
        "trivial move allowed across cold span");
  CHECK(part->CanDoTrivialMove(Slice(MkKey(60000)), Slice(MkKey(70000))) == false,
        "trivial move vetoed across hot boundary");

  // L0 exclusion unchanged
  ctx.output_level = 0;
  CHECK(f2->CreatePartitioner(ctx) == nullptr, "L0 still excluded");

  // legacy mode untouched: empty boundaries => uniform arithmetic
  auto fac_u = NewKeyGroupAlignedPartitionerFactory(32000000ull, 128ull);
  ctx.output_level = 1;
  auto part_u = static_cast<KeyGroupAlignedPartitionerFactory*>(fac_u.get())
                    ->CreatePartitioner(ctx);
  {
    std::string ka = MkKey(249999), kb = MkKey(250000);
    Slice sa(ka), sb(kb);
    PartitionerRequest req(sa, sb, 0);
    // uniform grid over 32M/128 = 250k: 249999 -> group 0, 250000 -> group 1
    CHECK(part_u->ShouldPartition(req) == kRequired, "legacy uniform cut unchanged");
  }

  printf(g_fail ? "== KGB ROUNDTRIP: FAIL ==\n" : "== KGB ROUNDTRIP: ALL PASS ==\n");
  return g_fail;
}
