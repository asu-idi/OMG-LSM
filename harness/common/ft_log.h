// [ft 2026-11-04] The migration log of the failure-tolerance protocol.
//
// One directory per migration under the log root on shared storage (HDFS): <root>/<id>/<seq>.<STATE>, one file per
// state transition, written by the Migration Module only, never rewritten. A file is complete when its last line is
// "end"; a torn file (crash during the write) is ignored, so the migration's state is the highest complete <seq>:
//   STARTED(1) -> COMMITTED(2) -> DONE(3)   |   STARTED(1) -> ABORTING(2) -> ABORTED(3)
// The COMMITTED file is the commit record of design step (5): it also carries everything a restarted participant
// needs without the dead process's memory (relinked SST paths, the GSN window, the memtable copy's sequence range).
//
// Readers: the Migration Module at start (undo / redo), every shard at start (ownership map from COMMITTED/DONE, its
// role in an in-flight migration), the audit scripts. Text format, key<space>value per line, 'sst' repeated.
#pragma once

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <vector>

namespace ftlog {

enum class State : int { None = 0, Started = 1, Committed = 2, Done = 3, Aborting = 12, Aborted = 13 };

inline const char* StateName(State s) {
  switch (s) {
    case State::Started: return "STARTED";
    case State::Committed: return "COMMITTED";
    case State::Done: return "DONE";
    case State::Aborting: return "ABORTING";
    case State::Aborted: return "ABORTED";
    default: return "NONE";
  }
}
inline State StateFromName(const std::string& n) {
  if (n == "STARTED") return State::Started;
  if (n == "COMMITTED") return State::Committed;
  if (n == "DONE") return State::Done;
  if (n == "ABORTING") return State::Aborting;
  if (n == "ABORTED") return State::Aborted;
  return State::None;
}
// file sequence of a state (the file name is <seq>.<STATE>)
inline int StateSeq(State s) {
  switch (s) {
    case State::Started: return 1;
    case State::Committed: case State::Aborting: return 2;
    case State::Done: case State::Aborted: return 3;
    default: return 0;
  }
}
inline bool IsFinal(State s) { return s == State::Done || s == State::Aborted; }
inline bool IsCommitted(State s) { return s == State::Committed || s == State::Done; }

struct Record {
  std::string id;                 // <epoch_ms>_<src>_<dst>_<lo>_<hi>
  State state = State::None;
  std::string mode = "stopgo";    // stopgo | live
  int src = -1, dst = -1;
  uint64_t lo = 0, hi = 0;        // key-range group [lo, hi)
  uint64_t gsn_base = 0, gsn_window_lo = 0;
  uint64_t memtable_keys = 0;     // the memtable copy sent in step (2)
  uint64_t memtable_bytes = 0;
  uint64_t seal_seq = 0;          // source sequence at the export snapshot (the copy holds X versions <= seal_seq)
  uint64_t wal_lo = 0;            // oldest source WAL sequence that may hold an unflushed X version at the export
  std::vector<std::string> sst;   // relinked SST paths (external_path at the destination)
  std::map<std::string, long long> ts;   // ts_<STATE> -> epoch ms
  std::string note;

  static std::string MakeId(long long epoch_ms, int src, int dst, uint64_t lo, uint64_t hi) {
    char b[160];
    snprintf(b, sizeof b, "%lld_%d_%d_%llu_%llu", epoch_ms, src, dst, (unsigned long long)lo, (unsigned long long)hi);
    return b;
  }
  std::string Encode() const {
    std::string o = "ftlog v1\n";
    o += "id " + id + "\n";
    o += std::string("state ") + StateName(state) + "\n";
    o += "mode " + mode + "\n";
    o += "src " + std::to_string(src) + "\ndst " + std::to_string(dst) + "\n";
    o += "lo " + std::to_string(lo) + "\nhi " + std::to_string(hi) + "\n";
    o += "gsn_base " + std::to_string(gsn_base) + "\ngsn_window_lo " + std::to_string(gsn_window_lo) + "\n";
    o += "memtable_keys " + std::to_string(memtable_keys) + "\nmemtable_bytes " + std::to_string(memtable_bytes) + "\n";
    o += "seal_seq " + std::to_string(seal_seq) + "\nwal_lo " + std::to_string(wal_lo) + "\n";
    for (const auto& p : sst) o += "sst " + p + "\n";
    for (const auto& kv : ts) o += kv.first + " " + std::to_string(kv.second) + "\n";
    if (!note.empty()) o += "note " + note + "\n";
    o += "end\n";
    return o;
  }
  // false = torn / unknown file (no "end" line or no header)
  bool Parse(const std::string& text) {
    if (text.compare(0, 9, "ftlog v1\n") != 0) return false;
    bool ended = false;
    size_t pos = 9;
    sst.clear(); ts.clear();
    while (pos < text.size()) {
      size_t nl = text.find('\n', pos);
      if (nl == std::string::npos) break;
      std::string line = text.substr(pos, nl - pos);
      pos = nl + 1;
      if (line == "end") { ended = true; break; }
      size_t sp = line.find(' ');
      std::string k = sp == std::string::npos ? line : line.substr(0, sp);
      std::string v = sp == std::string::npos ? "" : line.substr(sp + 1);
      if (k == "id") id = v;
      else if (k == "state") state = StateFromName(v);
      else if (k == "mode") mode = v;
      else if (k == "src") src = atoi(v.c_str());
      else if (k == "dst") dst = atoi(v.c_str());
      else if (k == "lo") lo = strtoull(v.c_str(), nullptr, 10);
      else if (k == "hi") hi = strtoull(v.c_str(), nullptr, 10);
      else if (k == "gsn_base") gsn_base = strtoull(v.c_str(), nullptr, 10);
      else if (k == "gsn_window_lo") gsn_window_lo = strtoull(v.c_str(), nullptr, 10);
      else if (k == "memtable_keys") memtable_keys = strtoull(v.c_str(), nullptr, 10);
      else if (k == "memtable_bytes") memtable_bytes = strtoull(v.c_str(), nullptr, 10);
      else if (k == "seal_seq") seal_seq = strtoull(v.c_str(), nullptr, 10);
      else if (k == "wal_lo") wal_lo = strtoull(v.c_str(), nullptr, 10);
      else if (k == "sst") sst.push_back(v);
      else if (k.compare(0, 3, "ts_") == 0) ts[k] = atoll(v.c_str());
      else if (k == "note") note = v;
    }
    return ended && !id.empty() && state != State::None;
  }
};

// A log back end: list a directory, read a whole file, write a whole file (create + write + sync + close).
class Store {
 public:
  virtual ~Store() = default;
  virtual bool List(const std::string& dir, std::vector<std::string>* names) = 0;   // names only, no path
  virtual bool Read(const std::string& path, std::string* out) = 0;
  virtual bool Write(const std::string& path, const std::string& data, std::string* err) = 0;
  virtual bool MkDirs(const std::string& path) = 0;
};

inline std::string StateFileName(State s) { return std::to_string(StateSeq(s)) + "." + StateName(s); }

// The current record of one migration = the highest complete state file in <root>/<id>/.
inline bool LoadMigration(Store& st, const std::string& root, const std::string& id, Record* out) {
  std::vector<std::string> names;
  if (!st.List(root + "/" + id, &names)) return false;
  int best = 0; Record best_rec;
  for (const auto& n : names) {
    size_t dot = n.find('.');
    if (dot == std::string::npos) continue;
    int seq = atoi(n.substr(0, dot).c_str());
    if (seq <= best) continue;
    std::string text;
    if (!st.Read(root + "/" + id + "/" + n, &text)) continue;
    Record r;
    if (!r.Parse(text)) continue;   // torn file: the previous state stands
    best = seq; best_rec = r;
  }
  if (best == 0) return false;
  *out = best_rec;
  return true;
}

// Every migration under the root, oldest first (ids start with the epoch ms).
inline bool LoadAll(Store& st, const std::string& root, std::vector<Record>* out) {
  std::vector<std::string> ids;
  if (!st.List(root, &ids)) return false;
  std::map<std::string, Record> by_id;
  for (const auto& id : ids) {
    Record r;
    if (LoadMigration(st, root, id, &r)) by_id[id] = r;
  }
  out->clear();
  for (auto& kv : by_id) out->push_back(kv.second);
  return true;
}

// Write a state file for r.state (creates <root>/<id>/). Returns false on any I/O error (the caller must treat the
// transition as NOT done; a torn file left behind is ignored by readers).
inline bool WriteState(Store& st, const std::string& root, const Record& r, std::string* err) {
  if (!st.MkDirs(root + "/" + r.id)) { if (err) *err = "mkdirs failed: " + root + "/" + r.id; return false; }
  return st.Write(root + "/" + r.id + "/" + StateFileName(r.state), r.Encode(), err);
}

// The ownership map implied by the log: for each committed migration, [lo,hi) is owned by dst. Later ids override
// earlier ones (ids sort by epoch ms, so a range moved back and forth resolves to its latest owner).
struct OwnerDelta { uint64_t lo, hi; int src, dst; std::string id; };
inline std::vector<OwnerDelta> CommittedDeltas(const std::vector<Record>& all) {
  std::vector<OwnerDelta> v;
  for (const auto& r : all)
    if (IsCommitted(r.state)) v.push_back({r.lo, r.hi, r.src, r.dst, r.id});
  return v;
}

}  // namespace ftlog

// ───────────────────────── back ends ─────────────────────────
// libhdfs (the Migration Module, the audit tools): built with -DMIGRATION_LOG_HDFS like common/migration_journal.h.
#ifdef MIGRATION_LOG_HDFS
#include <hdfs.h>
namespace ftlog {
class HdfsStore final : public Store {
 public:
  // uri = hdfs://host:port ; paths given to the methods are absolute HDFS paths
  explicit HdfsStore(const std::string& host, int port, const std::string& user = "") {
    fs_ = user.empty() ? hdfsConnect(host.c_str(), static_cast<tPort>(port))
                       : hdfsConnectAsUser(host.c_str(), static_cast<tPort>(port), user.c_str());
  }
  ~HdfsStore() override { if (fs_) hdfsDisconnect(fs_); }
  bool ok() const { return fs_ != nullptr; }
  bool List(const std::string& dir, std::vector<std::string>* names) override {
    names->clear();
    if (!fs_) return false;
    if (hdfsExists(fs_, dir.c_str()) != 0) return true;   // absent = empty
    int n = 0;
    hdfsFileInfo* info = hdfsListDirectory(fs_, dir.c_str(), &n);
    if (!info) return n == 0;
    for (int i = 0; i < n; i++) {
      std::string p = info[i].mName ? info[i].mName : "";
      size_t sl = p.find_last_of('/');
      names->push_back(sl == std::string::npos ? p : p.substr(sl + 1));
    }
    hdfsFreeFileInfo(info, n);
    return true;
  }
  bool Read(const std::string& path, std::string* out) override {
    out->clear();
    if (!fs_) return false;
    hdfsFile f = hdfsOpenFile(fs_, path.c_str(), O_RDONLY, 0, 0, 0);
    if (!f) return false;
    char buf[65536];
    for (;;) {
      tSize r = hdfsRead(fs_, f, buf, sizeof buf);
      if (r < 0) { hdfsCloseFile(fs_, f); return false; }
      if (r == 0) break;
      out->append(buf, static_cast<size_t>(r));
    }
    hdfsCloseFile(fs_, f);
    return true;
  }
  bool Write(const std::string& path, const std::string& data, std::string* err) override {
    if (!fs_) { if (err) *err = "no hdfs connection"; return false; }
    hdfsFile f = hdfsOpenFile(fs_, path.c_str(), O_WRONLY, 0, 0, 0);
    if (!f) { if (err) *err = "open failed: " + path; return false; }
    size_t off = 0;
    while (off < data.size()) {
      tSize w = hdfsWrite(fs_, f, data.data() + off, static_cast<tSize>(data.size() - off));
      if (w <= 0) { if (err) *err = "write failed: " + path; hdfsCloseFile(fs_, f); return false; }
      off += static_cast<size_t>(w);
    }
    if (hdfsHSync(fs_, f) != 0 && hdfsHFlush(fs_, f) != 0) { if (err) *err = "hsync failed: " + path; hdfsCloseFile(fs_, f); return false; }
    if (hdfsCloseFile(fs_, f) != 0) { if (err) *err = "close failed: " + path; return false; }
    return true;
  }
  bool MkDirs(const std::string& path) override { return fs_ && hdfsCreateDirectory(fs_, path.c_str()) == 0; }
 private:
  hdfsFS fs_ = nullptr;
};
}  // namespace ftlog
#endif  // MIGRATION_LOG_HDFS
