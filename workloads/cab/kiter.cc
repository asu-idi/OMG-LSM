// kiter: key-iteration emulation for MyRocks tenants on the CaaS-LSM fork (whose default Env is HDFS).
// Same data path as the KV panels' key-iteration baseline: the source iterates the live keys of the moved range
// and the destination re-PUTs them through its normal write path (memtable -> flush), WAL off.
//
//   kiter read  <src_db_dir> <index_ids_csv>   open the source DB read-only, iterate every 4-byte big-endian
//                                              index-id prefix in order, write records to stdout
//   kiter write <dst_db_dir>                   create a fresh DB, Put records from stdin, flush at EOF
//
// Record: [u32 klen][u32 vlen][key][value] (little endian). Summaries go to stderr as one "KITER ..." line.
// The read side never touches the source directory's LOG (own info_log) and does not fill the block cache.
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/write_batch.h"

using namespace ROCKSDB_NAMESPACE;

namespace {

class StderrLogger : public Logger {
 public:
  StderrLogger() : Logger(InfoLogLevel::WARN_LEVEL) {}
  using Logger::Logv;
  void Logv(const char* fmt, va_list ap) override {
    fputs("[rocksdb] ", stderr);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
  }
};

double now_s() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

std::string be32(uint32_t v) {
  std::string s(4, '\0');
  s[0] = static_cast<char>((v >> 24) & 0xff);
  s[1] = static_cast<char>((v >> 16) & 0xff);
  s[2] = static_cast<char>((v >> 8) & 0xff);
  s[3] = static_cast<char>(v & 0xff);
  return s;
}

int die(const std::string& what, const Status& s) {
  fprintf(stderr, "KITER ERROR %s: %s\n", what.c_str(), s.ToString().c_str());
  return 2;
}

int do_read(const std::string& dir, const std::string& ids_csv) {
  std::vector<uint32_t> ids;
  std::stringstream ss(ids_csv);
  for (std::string t; std::getline(ss, t, ',');)
    if (!t.empty()) ids.push_back(static_cast<uint32_t>(std::stoul(t)));
  if (ids.empty()) { fprintf(stderr, "KITER ERROR no index ids\n"); return 2; }

  DBOptions dbo;
  dbo.info_log = std::make_shared<StderrLogger>();
  dbo.max_open_files = 512;
  ColumnFamilyOptions cfo;
  BlockBasedTableOptions bbt;
  bbt.block_cache = NewLRUCache(256 << 20);
  bbt.block_size = 16384;
  bbt.filter_policy.reset(NewBloomFilterPolicy(10, false));
  bbt.format_version = 5;
  cfo.table_factory.reset(NewBlockBasedTableFactory(bbt));
  std::vector<std::string> cfs;
  Status s = DB::ListColumnFamilies(dbo, dir, &cfs);
  if (!s.ok()) return die("ListColumnFamilies " + dir, s);
  std::vector<ColumnFamilyDescriptor> descs;
  for (auto& n : cfs) descs.emplace_back(n, cfo);
  std::vector<ColumnFamilyHandle*> handles;
  DB* db = nullptr;
  double t0 = now_s();
  s = DB::OpenForReadOnly(dbo, dir, descs, &handles, &db, false);
  if (!s.ok()) return die("OpenForReadOnly " + dir, s);
  ColumnFamilyHandle* def = nullptr;
  for (size_t i = 0; i < cfs.size(); i++) if (cfs[i] == kDefaultColumnFamilyName) def = handles[i];

  static char obuf[16 << 20];
  setvbuf(stdout, obuf, _IOFBF, sizeof(obuf));
  uint64_t keys = 0, bytes = 0;
  double t1 = now_s();
  for (uint32_t id : ids) {
    std::string lo = be32(id), hi = be32(id + 1);
    Slice upper(hi);
    ReadOptions ro;
    ro.fill_cache = false;
    ro.readahead_size = 8 << 20;      // as the KV baseline's export iterator
    ro.iterate_upper_bound = &upper;
    ro.total_order_seek = true;
    std::unique_ptr<Iterator> it(db->NewIterator(ro, def));
    uint64_t k0 = keys;
    for (it->Seek(lo); it->Valid(); it->Next()) {
      Slice k = it->key(), v = it->value();
      uint32_t kl = static_cast<uint32_t>(k.size()), vl = static_cast<uint32_t>(v.size());
      if (fwrite(&kl, 4, 1, stdout) != 1 || fwrite(&vl, 4, 1, stdout) != 1 ||
          fwrite(k.data(), 1, kl, stdout) != kl || (vl && fwrite(v.data(), 1, vl, stdout) != vl)) {
        fprintf(stderr, "KITER ERROR stdout write failed (reader side)\n");
        return 3;
      }
      keys++;
      bytes += kl + vl;
    }
    if (!it->status().ok()) return die("iterate index " + std::to_string(id), it->status());
    fprintf(stderr, "kiter read: index %u keys %llu\n", id, static_cast<unsigned long long>(keys - k0));
  }
  if (fflush(stdout) != 0) { fprintf(stderr, "KITER ERROR stdout flush failed\n"); return 3; }
  double t2 = now_s();
  fprintf(stderr, "KITER read ids=%zu keys=%llu bytes=%llu open_s=%.1f iter_s=%.1f MBps=%.0f\n", ids.size(),
          static_cast<unsigned long long>(keys), static_cast<unsigned long long>(bytes), t1 - t0, t2 - t1,
          bytes / 1e6 / (t2 - t1 > 0 ? t2 - t1 : 1));
  for (auto* h : handles) db->DestroyColumnFamilyHandle(h);
  delete db;
  return 0;
}

bool read_full(char* p, size_t n) { return fread(p, 1, n, stdin) == n; }

int do_write(const std::string& dir) {
  Options o;
  o.create_if_missing = true;
  o.error_if_exists = true;
  o.write_buffer_size = 1ull << 30;   // MyRocks memtable on these CNs (my_hdfs.cnf)
  o.max_write_buffer_number = 2;     // <= 2 GB per writer (54 has 62 GB RAM, up to 4 writers)
  o.max_background_jobs = 8;
  o.compression = kNoCompression;     // as the source (kNoCompression)
  BlockBasedTableOptions bbt;
  bbt.block_size = 16384;
  bbt.filter_policy.reset(NewBloomFilterPolicy(10, false));
  bbt.format_version = 5;
  o.table_factory.reset(NewBlockBasedTableFactory(bbt));
  DB* db = nullptr;
  Status s = DB::Open(o, dir, &db);
  if (!s.ok()) return die("Open " + dir, s);
  static char ibuf[16 << 20];
  setvbuf(stdin, ibuf, _IOFBF, sizeof(ibuf));
  WriteOptions wo;
  wo.disableWAL = true;
  WriteBatch wb;
  std::string k, v;
  uint64_t keys = 0, bytes = 0;
  double t0 = now_s();
  for (;;) {
    uint32_t hdr[2];
    size_t got = fread(hdr, 4, 2, stdin);
    if (got == 0 && feof(stdin)) break;
    if (got != 2) { fprintf(stderr, "KITER ERROR truncated record header after %llu keys\n", static_cast<unsigned long long>(keys)); return 3; }
    k.resize(hdr[0]);
    v.resize(hdr[1]);
    if (!read_full(&k[0], hdr[0]) || (hdr[1] && !read_full(&v[0], hdr[1]))) {
      fprintf(stderr, "KITER ERROR truncated record after %llu keys\n", static_cast<unsigned long long>(keys));
      return 3;
    }
    wb.Put(k, v);
    keys++;
    bytes += hdr[0] + hdr[1];
    if (wb.GetDataSize() >= (4u << 20)) {
      s = db->Write(wo, &wb);
      if (!s.ok()) return die("Write", s);
      wb.Clear();
    }
  }
  if (wb.Count() > 0) {
    s = db->Write(wo, &wb);
    if (!s.ok()) return die("Write", s);
  }
  double t1 = now_s();
  FlushOptions fo;
  fo.wait = true;
  s = db->Flush(fo);
  if (!s.ok()) return die("Flush", s);
  double t2 = now_s();
  fprintf(stderr, "KITER write keys=%llu bytes=%llu put_s=%.1f flush_s=%.1f total_s=%.1f MBps=%.0f\n",
          static_cast<unsigned long long>(keys), static_cast<unsigned long long>(bytes), t1 - t0, t2 - t1, t2 - t0,
          bytes / 1e6 / (t2 - t0 > 0 ? t2 - t0 : 1));
  delete db;
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc >= 4 && !strcmp(argv[1], "read")) return do_read(argv[2], argv[3]);
  if (argc >= 3 && !strcmp(argv[1], "write")) return do_write(argv[2]);
  fprintf(stderr, "usage: kiter read <src_db_dir> <index_ids_csv> | kiter write <dst_db_dir>\n");
  return 1;
}
