// Real-HDFS journal smoke: seven synthetic protocol records, four hsync calls,
// closed-file readback, independent frame/CRC checks, and non-overwrite check.
// No source/destination DBs, migration execution, WAL work, or recovery tests.
// Every created HDFS file is retained. This tool never deletes an HDFS path.
#include "../common/migration_journal.h"

#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#ifndef MIGRATION_LOG_HDFS
#error "Build this smoke tool with -DMIGRATION_LOG_HDFS=1 and link libhdfs"
#endif

namespace {
using Clock = std::chrono::steady_clock;
using migration::MigrationJournal;

uint64_t Micros(Clock::time_point start) {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      Clock::now() - start).count());
}

[[noreturn]] void Fail(const std::string& message) {
  throw std::runtime_error(message);
}

std::string HdfsError(const std::string& operation) {
  const int saved = errno;
  return operation + ": " + (saved ? std::strerror(saved) : "HDFS operation failed");
}

struct Location {
  std::string authority, path;
};

Location SplitUri(const std::string& uri) {
  const size_t slash = uri.find('/', 7);
  if (uri.compare(0, 7, "hdfs://") != 0 || slash == std::string::npos || slash == 7 ||
      uri.find_first_of("?#\r\n") != std::string::npos ||
      uri.find('\0') != std::string::npos) {
    Fail("--root must be an explicit hdfs://authority/absolute/root URI");
  }
  return {uri.substr(0, slash), uri.substr(slash)};
}

std::string UniqueRunId() {
  // Process-local clock label plus 128 random bits; no pre-existing run path is
  // used. MigrationJournal additionally rejects existing final file paths.
  std::random_device random;
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  std::ostringstream out;
  out << std::chrono::duration_cast<std::chrono::microseconds>(now).count() << '-'
      << std::hex << std::setfill('0');
  for (unsigned i = 0; i < 4; ++i) out << std::setw(8) << static_cast<uint32_t>(random());
  return out.str();
}

std::string Csv(const std::string& text) {
  std::string out = "\"";
  for (char ch : text) { if (ch == '"') out.push_back('"'); out.push_back(ch); }
  out.push_back('"');
  return out;
}

// Dedicated read-only libhdfs connection. Close/disconnect failures are checked
// in ReadBack; the destructor only supplies cleanup during an exception.
class Reader {
 public:
  ~Reader() {
    if (file_) hdfsCloseFile(fs_, file_);
    if (fs_) hdfsDisconnect(fs_);
  }
  std::string ReadBack(const std::string& uri, size_t expected_size) {
    const Location location = SplitUri(uri);
    hdfsBuilder* builder = hdfsNewBuilder();
    if (!builder) Fail(HdfsError("hdfsNewBuilder(readback)"));
    hdfsBuilderSetNameNode(builder, location.authority.c_str());
    hdfsBuilderSetForceNewInstance(builder);
    fs_ = hdfsBuilderConnect(builder);  // consumes builder on success/failure
    if (!fs_) Fail(HdfsError("hdfsBuilderConnect(readback)"));
    hdfsFileInfo* info = hdfsGetPathInfo(fs_, location.path.c_str());
    if (!info) Fail(HdfsError("hdfsGetPathInfo(readback)"));
    const bool expected_file = info->mKind == kObjectKindFile && info->mSize >= 0 &&
        static_cast<uint64_t>(info->mSize) == expected_size;
    const tOffset actual_size = info->mSize;
    hdfsFreeFileInfo(info, 1);
    if (!expected_file) {
      Fail("readback file type/length mismatch: expected " + std::to_string(expected_size) +
           " bytes, reported " + std::to_string(actual_size));
    }
    file_ = hdfsOpenFile(fs_, location.path.c_str(), O_RDONLY, 0, 0, 0);
    if (!file_) Fail(HdfsError("hdfsOpenFile(readback)"));
    std::string result;
    result.reserve(expected_size);
    std::array<char, 4096> buffer{};
    for (;;) {
      const tSize count = hdfsRead(fs_, file_, buffer.data(), static_cast<tSize>(buffer.size()));
      if (count < 0) Fail(HdfsError("hdfsRead(readback)"));
      if (count == 0) break;
      if (static_cast<size_t>(count) > buffer.size() ||
          result.size() + static_cast<size_t>(count) > expected_size) {
        Fail("readback returned more bytes than the seven expected frames");
      }
      result.append(buffer.data(), static_cast<size_t>(count));
    }
    if (result.size() != expected_size) Fail("readback reached EOF before all expected bytes");
    const hdfsFile file = file_;
    file_ = nullptr;  // libhdfs consumes this handle even on close failure
    const int close_rc = hdfsCloseFile(fs_, file);
    const std::string close_error = close_rc ? HdfsError("hdfsCloseFile(readback)") : "";
    const hdfsFS fs = fs_;
    fs_ = nullptr;
    const int disconnect_rc = hdfsDisconnect(fs);
    const std::string disconnect_error = disconnect_rc ? HdfsError("hdfsDisconnect(readback)") : "";
    if (close_rc || disconnect_rc) {
      Fail(close_error + (close_rc && disconnect_rc ? "; " : "") + disconnect_error);
    }
    return result;
  }
 private:
  hdfsFS fs_ = nullptr;
  hdfsFile file_ = nullptr;
};

uint64_t ReadLE(const std::string& bytes, size_t offset, size_t count) {
  if (offset > bytes.size() || count > bytes.size() - offset) Fail("short frame header");
  uint64_t value = 0;
  for (size_t i = 0; i < count; ++i)
    value |= uint64_t(static_cast<unsigned char>(bytes[offset + i])) << (8 * i);
  return value;
}

uint32_t IndependentCrc(const std::string& bytes, size_t offset, size_t length) {
  uint32_t crc = 0xffffffffu;
  for (size_t i = 0; i < length; ++i) {
    if (i >= 28 && i < 32) continue;
    crc ^= static_cast<unsigned char>(bytes[offset + i]);
    for (unsigned bit = 0; bit < 8; ++bit)
      crc = (crc & 1) ? (crc >> 1) ^ 0xedb88320u : crc >> 1;
  }
  return crc ^ 0xffffffffu;
}

struct Record {
  std::string phase, payload;
  bool sync;
};

std::vector<Record> SyntheticRecords(unsigned iteration) {
  // These file names are journal payload ONLY: no SST is accessed or migrated.
  const std::string common = "fixture=synthetic;iteration=" + std::to_string(iteration) +
      ";source=synthetic_s0;destination=synthetic_s1;group=[100,200)";
  return {
      {"BEGIN", common, true},
      {"EXPORT_REQUESTED", common + ";transport=synthetic", false},
      {"EXPORT_COMPLETED", common +
          ";sst_inventory=synthetic:///fixture/000101.sst|synthetic:///fixture/000102.sst"
          ";sst_count=2", true},
      {"CUTOVER_RECORDED", common + ";decision=synthetic_commit", true},
      {"ROUTE_PUBLISHED", common + ";route=synthetic_s1", false},
      {"SOURCE_OWNERSHIP_DROPPED", common + ";source_owned=false", false},
      {"END", common + ";result=synthetic_success", true},
  };
}

size_t ExpectedBytes(const std::vector<Record>& records) {
  size_t total = 0;
  for (const auto& record : records) total += 32 + record.phase.size() + record.payload.size();
  return total;
}

void Verify(const std::string& bytes, const std::vector<Record>& expected) {
  size_t offset = 0;
  for (size_t i = 0; i < expected.size(); ++i) {
    const auto& record = expected[i];
    if (bytes.substr(offset, 4) != "MJNL" || ReadLE(bytes, offset + 4, 2) != 1 ||
        ReadLE(bytes, offset + 6, 2) != 32) Fail("frame magic/version/header length mismatch");
    const uint64_t length = ReadLE(bytes, offset + 8, 4);
    const uint64_t seq = ReadLE(bytes, offset + 12, 8);
    const uint64_t phase_len = ReadLE(bytes, offset + 20, 4);
    const uint64_t payload_len = ReadLE(bytes, offset + 24, 4);
    if (length != 32 + record.phase.size() + record.payload.size() ||
        length > bytes.size() - offset || seq != i + 1 ||
        phase_len != record.phase.size() || payload_len != record.payload.size()) {
      Fail("frame lengths/sequence mismatch at record " + std::to_string(i + 1));
    }
    if (bytes.compare(offset + 32, record.phase.size(), record.phase) != 0 ||
        bytes.compare(offset + 32 + record.phase.size(), record.payload.size(), record.payload) != 0) {
      Fail("frame phase/payload mismatch at record " + std::to_string(i + 1));
    }
    if (ReadLE(bytes, offset + 28, 4) != IndependentCrc(bytes, offset, static_cast<size_t>(length))) {
      Fail("frame CRC mismatch at record " + std::to_string(i + 1));
    }
    offset += static_cast<size_t>(length);
  }
  if (offset != bytes.size()) Fail("unexpected bytes after the seventh journal record");
}

void Run(const std::string& uri, unsigned iteration) {
  const auto records = SyntheticRecords(iteration);
  const size_t expected_bytes = ExpectedBytes(records);
  std::cerr << "[journal-smoke] writing " << uri << " (retained after validation)\n";
  MigrationJournal journal;
  std::string error;
  const auto wall_begin = Clock::now();
  if (!journal.OpenHdfs(uri, &error)) Fail("journal open: " + error);
  for (const auto& record : records) {
    if (!journal.Record(record.phase, record.payload, record.sync, &error)) {
      const std::string write_error = error;
      journal.Close(&error);
      Fail("journal record " + record.phase + ": " + write_error + "; close: " + error);
    }
  }
  if (!journal.Close(&error)) Fail("journal close: " + error);
  const uint64_t wall_us = Micros(wall_begin);
  const auto& stats = journal.stats();
  if (stats.records != 7 || stats.sync_count != 4 || stats.bytes != expected_bytes ||
      journal.events().size() != records.size()) Fail("journal counters did not match 7 records / 4 syncs");
  for (size_t i = 0; i < records.size(); ++i) {
    const auto& event = journal.events()[i];
    if (!event.ok || event.phase != records[i].phase || event.sequence != i + 1 ||
        event.sync_requested != records[i].sync) Fail("journal event metadata mismatch");
    std::cerr << "[journal-smoke-event] iteration=" << iteration << " phase=" << event.phase
              << " sync=" << event.sync_requested << " bytes=" << event.bytes
              << " encode_us=" << event.encode_us << " append_us=" << event.append_us
              << " sync_us=" << event.sync_us << '\n';
  }
  const auto read_begin = Clock::now();
  Reader before_reader;
  const std::string before = before_reader.ReadBack(uri, expected_bytes);
  Verify(before, records);
  const uint64_t readback_us = Micros(read_begin);

  MigrationJournal existing;
  if (existing.OpenHdfs(uri, &error)) {
    existing.Close(&error);
    Fail("journal unexpectedly accepted the existing target path");
  }
  if (error.find("refusing existing HDFS journal path") == std::string::npos) {
    Fail("existing-path attempt failed for an unexpected reason: " + error);
  }
  if (existing.stats().records != 0 || existing.stats().bytes != 0 ||
      existing.stats().sync_count != 0) Fail("existing-path rejection unexpectedly wrote data");
  Reader after_reader;
  const std::string after = after_reader.ReadBack(uri, expected_bytes);
  if (after != before) Fail("existing-path attempt changed the original journal bytes");
  Verify(after, records);
  const uint64_t service_us = stats.open_us + stats.encode_us + stats.append_us +
                              stats.sync_us + stats.close_us;
  std::cout << iteration << ',' << (iteration == 1 ? "first_in_process" : "warm_process") << ','
            << Csv(uri) << ',' << stats.records << ',' << stats.sync_count << ',' << stats.bytes << ','
            << stats.open_us << ',' << stats.encode_us << ',' << stats.append_us << ','
            << stats.sync_us << ',' << stats.close_us << ',' << service_us << ',' << wall_us << ','
            << readback_us << ',' << existing.stats().open_us << ",1,1\n" << std::flush;
}

void Usage(const char* program) {
  std::cerr << "usage: " << program << " --root=hdfs://authority/absolute/root [--repeat=2]\n"
            << "Writes new unique files only; leaves all HDFS artifacts in place.\n"
            << "CSV stdout; detailed events and explicit synthetic-fixture notice on stderr.\n";
}
}  // namespace

int main(int argc, char** argv) {
  try {
    std::string root;
    unsigned repeat = 2;
    for (int i = 1; i < argc; ++i) {
      const std::string arg = argv[i];
      if (arg == "--help" || arg == "-h") { Usage(argv[0]); return 0; }
      if (arg.compare(0, 7, "--root=") == 0) root = arg.substr(7);
      else if (arg.compare(0, 9, "--repeat=") == 0) {
        const std::string value = arg.substr(9);
        if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos)
          Fail("--repeat must be an integer in [1,100]");
        const unsigned long parsed = std::stoul(value);
        if (parsed < 1 || parsed > 100) Fail("--repeat must be in [1,100]");
        repeat = static_cast<unsigned>(parsed);
      } else { Usage(argv[0]); Fail("unrecognized argument: " + arg); }
    }
    if (root.empty()) { Usage(argv[0]); Fail("--root is required; no default HDFS destination"); }
    SplitUri(root);
    while (!root.empty() && root.back() == '/') root.pop_back();
    const std::string run_root = root + "/journal_smoke_" + UniqueRunId();
    std::cerr << "[journal-smoke] SYNTHETIC SST INVENTORY; actual HDFS journal I/O only.\n"
              << "[journal-smoke] first_in_process includes initial JVM/HDFS setup; later rows reuse"
                 " the process/JVM but open a fresh HDFS connection and journal.\n"
              << "[journal-smoke] This does not run migration, WAL, recovery, or failure-recovery tests.\n"
              << "[journal-smoke] root=" << run_root << '\n';
    std::cout << "iteration,process_phase,uri,records,sync_count,bytes,open_us,encode_us,append_us,"
                 "sync_us,close_us,journal_service_us,write_wall_us,readback_us,existing_open_us,"
                 "readback_verified,existing_unchanged\n" << std::flush;
    for (unsigned i = 1; i <= repeat; ++i)
      Run(run_root + "/iteration_" + std::to_string(i) + ".mjnl", i);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "[journal-smoke] FAILED: " << error.what() << '\n';
    return 1;
  }
}
