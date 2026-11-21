#pragma once

// Migration-module-owned journal for measuring shared-storage logging latency.
// This is not a recovery implementation: no replay, WAL retention, or ownership
// recovery is provided. One instance is used by one thread for one migration.
// Call Close explicitly to observe close/disconnect errors; destruction only
// releases resources. A failed journal never accepts another record or reopen.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#ifdef MIGRATION_LOG_HDFS
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <random>
#include <hdfs.h>
#endif

namespace migration {

class MigrationJournal {
 public:
  struct Stats {
    uint64_t open_us = 0, encode_us = 0, append_us = 0, sync_us = 0,
             close_us = 0;
    // bytes = bytes accepted by Write, including a partial failed record.
    // records = completely appended records, even if their following sync fails.
    // sync_count = attempted durability barriers (including a failed barrier).
    uint64_t bytes = 0, records = 0, sync_count = 0;
  };
  struct Event {
    std::string phase;
    uint64_t sequence = 0, encode_us = 0, append_us = 0, sync_us = 0,
             bytes = 0;
    bool sync_requested = false, ok = false;
  };
  class Sink {
   public:
    virtual ~Sink() = default;
    // Returns accepted bytes; negative means failure. Zero progress and a
    // return larger than size are errors. Write may return a short count.
    virtual int64_t Write(const char* data, size_t size, std::string* error) = 0;
    virtual bool Sync(std::string* error) = 0;
    virtual bool Close(std::string* error) = 0;
  };

  static constexpr uint16_t kVersion = 1;
  static constexpr uint16_t kHeaderBytes = 32;
  static constexpr size_t kMaxFrameBytes = 64u * 1024u * 1024u;
  static bool HdfsSupported() {
#ifdef MIGRATION_LOG_HDFS
    return true;
#else
    return false;
#endif
  }

  MigrationJournal() = default;
  MigrationJournal(const MigrationJournal&) = delete;
  MigrationJournal& operator=(const MigrationJournal&) = delete;
  ~MigrationJournal() {
    if (sink_) {
      std::string ignored;
      Close(&ignored);
    }
  }

  bool OpenHdfs(const std::string& uri, std::string* error) {
    if (!CanOpen(error)) return false;
    opened_once_ = true;
    const auto begin = Clock::now();
    std::string detail;
#ifdef MIGRATION_LOG_HDFS
    sink_ = HdfsSink::Create(uri, &detail);
#else
    (void)uri;
    detail = "HDFS migration journal unavailable: rebuild with "
             "MIGRATION_LOG_HDFS=1 and libhdfs; local fallback is disabled";
#endif
    stats_.open_us += Elapsed(begin);
    if (!sink_) return Fail(detail.empty() ? "cannot open HDFS journal" : detail, error);
    Clear(error);
    return true;
  }

  // Dependency injection for focused format/I/O-boundary tests. The supplied
  // sink must already be open; this API does not select a local storage fallback.
  bool OpenSink(std::unique_ptr<Sink> sink, std::string* error) {
    if (!CanOpen(error)) return false;
    opened_once_ = true;
    if (!sink) return Fail("journal sink is null", error);
    sink_ = std::move(sink);
    Clear(error);
    return true;
  }

  bool Record(const std::string& phase, const std::string& payload, bool sync,
              std::string* error) {
    if (failed_) return Report(error);
    if (!sink_ || closed_) return Fail("journal is not open", error);
    Event event;
    event.phase = phase;
    event.sequence = stats_.records + 1;
    event.sync_requested = sync;
    const auto encode_begin = Clock::now();
    if (phase.empty() || phase.size() > 1024 ||
        payload.size() > kMaxFrameBytes - kHeaderBytes - phase.size()) {
      event.encode_us = Elapsed(encode_begin);
      stats_.encode_us += event.encode_us;
      events_.push_back(std::move(event));
      return Fail("invalid journal phase or record exceeds 64 MiB frame limit", error);
    }
    // Little-endian frame: magic[4], version:u16, header_bytes:u16,
    // frame_bytes:u32, sequence:u64, phase_bytes:u32, payload_bytes:u32,
    // crc32:u32, then phase and payload. CRC32 (IEEE) covers bytes [0,28)
    // followed by the body, excluding the checksum field itself.
    std::string frame;
    frame.reserve(kHeaderBytes + phase.size() + payload.size());
    frame.append("MJNL", 4);
    PutLE(frame, kVersion, 2);
    PutLE(frame, kHeaderBytes, 2);
    PutLE(frame, kHeaderBytes + phase.size() + payload.size(), 4);
    PutLE(frame, event.sequence, 8);
    PutLE(frame, phase.size(), 4);
    PutLE(frame, payload.size(), 4);
    PutLE(frame, 0, 4);
    frame.append(phase);
    frame.append(payload);
    uint32_t crc = Crc32(0xffffffffu, frame.data(), 28);
    crc = Crc32(crc, frame.data() + kHeaderBytes, frame.size() - kHeaderBytes) ^ 0xffffffffu;
    for (unsigned i = 0; i < 4; ++i) frame[28 + i] = static_cast<char>(crc >> (8 * i));
    event.encode_us = Elapsed(encode_begin);
    stats_.encode_us += event.encode_us;

    std::string detail;
    const auto append_begin = Clock::now();
    size_t offset = 0;
    size_t calls = 0;
    while (offset < frame.size()) {
      if (++calls > 65536) {
        detail = "journal write exceeded short-write call limit";
        break;
      }
      // Limit individual calls well below libhdfs' signed 32-bit tSize limit.
      const size_t count = std::min<size_t>(frame.size() - offset, 1024u * 1024u);
      detail.clear();
      const int64_t accepted = sink_->Write(frame.data() + offset, count, &detail);
      if (accepted <= 0 || static_cast<uint64_t>(accepted) > count) {
        if (detail.empty()) detail = accepted == 0 ? "journal write made no progress"
                                                  : "journal write failed or returned invalid count";
        break;
      }
      offset += static_cast<size_t>(accepted);
      event.bytes += static_cast<uint64_t>(accepted);
    }
    event.append_us = Elapsed(append_begin);
    stats_.append_us += event.append_us;
    stats_.bytes += event.bytes;
    if (offset != frame.size()) {
      events_.push_back(std::move(event));
      return Fail(detail, error);
    }
    ++stats_.records;
    if (sync) {
      ++stats_.sync_count;
      const auto sync_begin = Clock::now();
      detail.clear();
      const bool synced = sink_->Sync(&detail);
      event.sync_us = Elapsed(sync_begin);
      stats_.sync_us += event.sync_us;
      if (!synced) {
        events_.push_back(std::move(event));
        return Fail(detail.empty() ? "journal hsync failed" : detail, error);
      }
    }
    event.ok = true;
    events_.push_back(std::move(event));
    Clear(error);
    return true;
  }

  bool Close(std::string* error) {
    if (sink_) {
      std::string detail;
      const auto begin = Clock::now();
      const bool closed = sink_->Close(&detail);
      stats_.close_us += Elapsed(begin);
      sink_.reset();
      closed_ = true;
      if (!closed) {
        if (failed_) failure_ += "; close: " + (detail.empty() ? std::string("failed") : detail);
        else return Fail(detail.empty() ? "journal close failed" : detail, error);
      }
    }
    closed_ = true;
    if (failed_) return Report(error);
    Clear(error);
    return true;
  }

  const Stats& stats() const { return stats_; }
  const std::vector<Event>& events() const { return events_; }
  bool failed() const { return failed_; }

 private:
  using Clock = std::chrono::steady_clock;
  static uint64_t Elapsed(Clock::time_point begin) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
        Clock::now() - begin).count());
  }
  static void Clear(std::string* error) { if (error) error->clear(); }
  bool Report(std::string* error) const { if (error) *error = failure_; return false; }
  bool Fail(const std::string& error, std::string* out) {
    if (!failed_) { failed_ = true; failure_ = error; }
    return Report(out);
  }
  bool CanOpen(std::string* error) {
    if (failed_) return Report(error);
    if (opened_once_ || closed_) return Fail("journal instances cannot be reopened", error);
    return true;
  }
  static void PutLE(std::string& out, uint64_t value, unsigned count) {
    for (unsigned i = 0; i < count; ++i) out.push_back(static_cast<char>(value >> (8 * i)));
  }
  static uint32_t Crc32(uint32_t crc, const char* data, size_t size) {
    // Table initialization is counted in the first record's encode_us.
    static const std::vector<uint32_t> table = [] {
      std::vector<uint32_t> values(256);
      for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (unsigned bit = 0; bit < 8; ++bit) c = (c >> 1) ^ (0xedb88320u & (0u - (c & 1)));
        values[i] = c;
      }
      return values;
    }();
    for (size_t i = 0; i < size; ++i) crc = table[(crc ^ static_cast<unsigned char>(data[i])) & 255] ^ (crc >> 8);
    return crc;
  }

#ifdef MIGRATION_LOG_HDFS
  class HdfsSink final : public Sink {
   public:
    ~HdfsSink() override {
      std::string ignored;
      Close(&ignored);
    }
    static std::unique_ptr<Sink> Create(const std::string& uri, std::string* error) {
      const size_t slash = uri.find('/', 7);
      if (uri.compare(0, 7, "hdfs://") != 0 || slash == std::string::npos ||
          slash == 7 || slash + 1 == uri.size() || uri.back() == '/' ||
          uri.find_first_of("?#\r\n") != std::string::npos || uri.find('\0') != std::string::npos) {
        *error = "journal requires a full hdfs://authority/absolute/file URI";
        return nullptr;
      }
      const std::string authority = uri.substr(0, slash);
      const std::string path = uri.substr(slash);
      const std::string parent = path.substr(0, path.rfind('/'));
      auto sink = std::unique_ptr<HdfsSink>(new HdfsSink());
      hdfsBuilder* builder = hdfsNewBuilder();
      if (!builder) { *error = Error("hdfsNewBuilder"); return nullptr; }
      hdfsBuilderSetNameNode(builder, authority.c_str());
      hdfsBuilderSetForceNewInstance(builder);
      sink->fs_ = hdfsBuilderConnect(builder);  // consumes builder on both outcomes
      if (!sink->fs_) { *error = Error("hdfsBuilderConnect"); return nullptr; }
      if (!Missing(sink->fs_, path, error)) return Abort(std::move(sink), error);
      if (!parent.empty() && hdfsCreateDirectory(sink->fs_, parent.c_str()) != 0) {
        *error = Error("hdfsCreateDirectory");
        return Abort(std::move(sink), error);
      }

      // libhdfs 3.3.1 opens O_WRONLY with overwrite=true and ignores O_EXCL.
      // Never open the requested target that way: create a unique sibling and
      // publish via HDFS' no-file-overwrite rename while the stream is open.
      // A collision or failure keeps any partial temporary file for diagnosis.
      std::string temporary;
      try {
        std::random_device entropy;
        for (unsigned attempt = 0; attempt < 16; ++attempt) {
          temporary = path + ".creating." + std::to_string(entropy()) + "." +
                      std::to_string(entropy()) + "." + std::to_string(entropy()) + "." +
                      std::to_string(entropy());
          errno = 0;
          hdfsFileInfo* info = hdfsGetPathInfo(sink->fs_, temporary.c_str());
          if (info) { hdfsFreeFileInfo(info, 1); temporary.clear(); continue; }
          if (errno == ENOENT) break;
          *error = Error("hdfsGetPathInfo(temporary)");
          return Abort(std::move(sink), error);
        }
      } catch (const std::exception& e) {
        *error = std::string("journal temporary name: ") + e.what();
        return Abort(std::move(sink), error);
      }
      if (temporary.empty()) {
        *error = "unable to allocate a unique HDFS journal temporary path";
        return Abort(std::move(sink), error);
      }
      sink->file_ = hdfsOpenFile(sink->fs_, temporary.c_str(), O_WRONLY, 0, 0, 0);
      if (!sink->file_) {
        *error = Error("hdfsOpenFile(" + temporary + ")");
        return Abort(std::move(sink), error);
      }
      if (!Missing(sink->fs_, path, error)) return Abort(std::move(sink), error);
      if (hdfsRename(sink->fs_, temporary.c_str(), path.c_str()) != 0) {
        *error = Error("hdfsRename(journal publish)");
        return Abort(std::move(sink), error);
      }
      // HDFS rename-to-directory has move-inside semantics. Reject a directory
      // that raced publication; do not misreport an unintended path as success.
      hdfsFileInfo* published = hdfsGetPathInfo(sink->fs_, path.c_str());
      if (!published) {
        *error = Error("hdfsGetPathInfo(published journal)");
        return Abort(std::move(sink), error);
      }
      const bool regular = published->mKind == kObjectKindFile;
      hdfsFreeFileInfo(published, 1);
      if (!regular) {
        *error = "journal target became a directory during publication";
        return Abort(std::move(sink), error);
      }
      return std::unique_ptr<Sink>(sink.release());
    }
    int64_t Write(const char* data, size_t size, std::string* error) override {
      const tSize written = hdfsWrite(fs_, file_, data, static_cast<tSize>(size));
      if (written < 0) *error = Error("hdfsWrite");
      return written;
    }
    bool Sync(std::string* error) override {
      if (hdfsHSync(fs_, file_) != 0) { *error = Error("hdfsHSync"); return false; }
      return true;
    }
    bool Close(std::string* error) override {
      bool ok = true;
      if (file_) {
        const hdfsFile file = file_;
        file_ = nullptr;  // hdfsCloseFile consumes the handle even on error.
        if (hdfsCloseFile(fs_, file) != 0) { *error = Error("hdfsCloseFile"); ok = false; }
      }
      if (fs_) {
        const hdfsFS fs = fs_;
        fs_ = nullptr;
        if (hdfsDisconnect(fs) != 0) {
          const std::string detail = Error("hdfsDisconnect");
          if (!ok) *error += "; " + detail; else *error = detail;
          ok = false;
        }
      }
      return ok;
    }
   private:
    static std::string Error(const std::string& operation) {
      const int saved = errno;
      return operation + ": " + (saved ? std::strerror(saved) : "HDFS operation failed");
    }
    static bool Missing(hdfsFS fs, const std::string& path, std::string* error) {
      errno = 0;
      hdfsFileInfo* info = hdfsGetPathInfo(fs, path.c_str());
      if (info) {
        hdfsFreeFileInfo(info, 1);
        *error = "refusing existing HDFS journal path: " + path;
        return false;
      }
      if (errno != ENOENT) { *error = Error("hdfsGetPathInfo(" + path + ")"); return false; }
      return true;
    }
    static std::unique_ptr<Sink> Abort(std::unique_ptr<HdfsSink> sink, std::string* error) {
      std::string closing;
      if (!sink->Close(&closing)) *error += "; " + closing;
      return nullptr;
    }
    hdfsFS fs_ = nullptr;
    hdfsFile file_ = nullptr;
  };
#endif

  std::unique_ptr<Sink> sink_;
  Stats stats_;
  std::vector<Event> events_;
  bool opened_once_ = false, closed_ = false, failed_ = false;
  std::string failure_;
};

}  // namespace migration
