#pragma once

// Coordinator-side measurement only. The events describe the current normal
// migration path; they do not implement a recoverable migration protocol.
#include "migration_journal.h"

#include <fstream>
#include <functional>
#include <iomanip>
#include <random>
#include <sstream>
#include <unistd.h>

namespace migration {

using LogClock = std::chrono::steady_clock;
using LogTime = LogClock::time_point;

inline double LogMicros(LogTime a, LogTime b) {
  return std::chrono::duration<double, std::micro>(b - a).count();
}

inline std::string LogJsonString(const std::string& value) {
  std::ostringstream out;
  out << '"';
  for (unsigned char ch : value) {
    switch (ch) {
      case '"': out << "\\\""; break;
      case '\\': out << "\\\\"; break;
      case '\n': out << "\\n"; break;
      case '\r': out << "\\r"; break;
      case '\t': out << "\\t"; break;
      default:
        if (ch < 0x20) {
          const char* hex = "0123456789abcdef";
          out << "\\u00" << hex[ch >> 4] << hex[ch & 15];
        } else out << static_cast<char>(ch);
    }
  }
  out << '"';
  return out.str();
}

inline std::string LogCsvString(const std::string& value) {
  std::string out = "\"";
  for (char c : value) { if (c == '"') out += '"'; out += c; }
  return out + '"';
}

inline std::string NewMigrationLogId() {
  std::random_device random;
  std::ostringstream out;
  out << std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count() << '-'
      << getpid() << '-' << std::hex;
  for (int i = 0; i < 4; ++i) out << std::setw(8) << std::setfill('0') << random();
  return out.str();
}

struct LogInterval {
  std::string phase;
  LogTime begin, end;
  bool ok = true;
};

struct MigrationLogReport {
  std::string migration_id, mode, sync_policy, uri, error;
  LogTime begin{}, end{}, route{}, stop_begin{}, resume{}, cleanup{};
  bool success = false;
  MigrationJournal::Stats stats;
  std::vector<MigrationJournal::Event> events;
  std::vector<LogInterval> spans;  // disjoint, local monotonic clock
  std::vector<LogInterval> phases; // disjoint enclosing migration phases

  double OverlapUs(LogTime a, LogTime b) const {
    if (b <= a) return 0;
    double us = 0;
    for (const auto& span : spans) {
      const auto lo = std::max(a, span.begin), hi = std::min(b, span.end);
      if (hi > lo) us += LogMicros(lo, hi);
    }
    return us;
  }
  double TotalLogUs() const { return OverlapUs(begin, end); }
};

class MigrationLogMeasurement {
 public:
  // noop retains serialization/checksums/event count but explicitly performs
  // no storage I/O. It is a matched instrumentation control, never a fallback.
  class NoopSink final : public MigrationJournal::Sink {
   public:
    int64_t Write(const char*, size_t size, std::string*) override { return size; }
    bool Sync(std::string*) override { return true; }
    bool Close(std::string*) override { return true; }
  };

  MigrationLogMeasurement(std::string mode, std::string policy, std::string root,
                          int source, int destination, uint64_t lo, uint64_t hi,
                          LogTime begin, std::vector<MigrationLogReport>* reports)
      : reports_(reports) {
    const auto setup_begin = LogClock::now();
    report.begin = begin;
    report.mode = std::move(mode);
    report.sync_policy = std::move(policy);
    report.migration_id = NewMigrationLogId();
    while (!root.empty() && root.back() == '/') root.pop_back();
    if (report.mode == "hdfs") report.uri = root + "/" + report.migration_id + ".journal";
    metadata_ = "\"schema\":1,\"purpose\":\"latency_measurement\",\"migration_id\":" +
        LogJsonString(report.migration_id) + ",\"source\":" + std::to_string(source) +
        ",\"destination\":" + std::to_string(destination) + ",\"lo\":" +
        std::to_string(lo) + ",\"hi\":" + std::to_string(hi);
    report.spans.push_back({"SETUP", setup_begin, LogClock::now()});
  }
  ~MigrationLogMeasurement() {
    if (!finished_) Finish(false);
  }
  bool Open() {
    const auto start = LogClock::now();
    opened_ = report.mode == "hdfs"
        ? journal_.OpenHdfs(report.uri, &report.error)
        : journal_.OpenSink(std::make_unique<NoopSink>(), &report.error);
    report.spans.push_back({"OPEN", start, LogClock::now(), opened_});
    return opened_;
  }
  bool Record(const std::string& phase, bool barrier,
              const std::function<std::string()>& detail = {}) {
    const auto start = LogClock::now();
    std::string payload = "{" + metadata_;
    if (detail) payload += "," + detail();
    payload += '}';
    const bool ok = journal_.Record(phase, payload,
        barrier || report.sync_policy == "each", &report.error);
    report.spans.push_back({phase, start, LogClock::now(), ok});
    return ok;
  }
  bool Finish(bool success) {
    if (finished_) return report.success;
    const auto start = LogClock::now();
    std::string close_error;
    const bool closed = !opened_ || journal_.Close(&close_error);
    if (opened_) report.spans.push_back({"CLOSE", start, LogClock::now(), closed});
    if (!closed && report.error.empty()) report.error = close_error;
    report.end = LogClock::now();
    report.stats = journal_.stats();
    report.events = journal_.events();
    report.success = success && closed && !journal_.failed();
    if (!report.success && report.error.empty()) report.error = "migration did not complete";
    finished_ = true;
    return report.success;
  }
  void Publish() {
    if (!finished_) Finish(false);
    if (!published_) { reports_->push_back(report); published_ = true; }
  }
  MigrationLogReport report;

 private:
  MigrationJournal journal_;
  std::vector<MigrationLogReport>* reports_;
  std::string metadata_;
  bool opened_ = false, finished_ = false, published_ = false;
};

// Stack-owned guard also publishes a failed/partial measurement on any early
// return. Files are written after workers join, outside the measured interval.
struct MigrationLogPublishGuard {
  MigrationLogMeasurement* measurement;
  ~MigrationLogPublishGuard() { if (measurement) measurement->Publish(); }
};

inline bool WriteMigrationLogReports(const std::string& directory,
                                    const std::vector<MigrationLogReport>& reports,
                                    std::string* error) {
  std::ofstream events(directory + "/migration_log_events.csv"),
      summary(directory + "/migration_log_summary.csv"),
      breakdown(directory + "/migration_log_breakdown.csv");
  if (!events || !summary || !breakdown) {
    *error = "cannot open migration log measurement CSVs in " + directory;
    return false;
  }
  events << "migration_id,mode,sync_policy,phase,sequence,start_us,end_us,wall_us,"
            "encode_us,append_us,sync_us,bytes,sync_requested,ok\n";
  summary << "migration_id,mode,sync_policy,log_uri,success,records,sync_count,log_bytes,"
             "migration_log_total_us,setup_us,open_us,encode_us,append_us,sync_us,close_us,"
             "record_wall_us,log_before_route_us,log_in_stop_us,log_after_resume_us,"
             "migration_total_us,route_elapsed_us,stop_window_us,source_cleanup_elapsed_us,error\n";
  breakdown << "migration_id,mode,phase,seconds,success\n";
  events << std::fixed << std::setprecision(3);
  summary << std::fixed << std::setprecision(3);
  breakdown << std::fixed << std::setprecision(9);
  for (const auto& r : reports) {
    size_t index = 0;
    double record_wall_us = 0;
    double setup_us = 0;
    for (const auto& span : r.spans) {
      const bool record = span.phase != "SETUP" && span.phase != "OPEN" && span.phase != "CLOSE";
      MigrationJournal::Event e;
      if (record && index < r.events.size()) e = r.events[index++];
      const double wall = LogMicros(span.begin, span.end);
      if (record) record_wall_us += wall;
      if (span.phase == "SETUP") setup_us += wall;
      events << LogCsvString(r.migration_id) << ',' << r.mode << ',' << r.sync_policy << ','
             << span.phase << ',' << e.sequence << ',' << LogMicros(r.begin, span.begin) << ','
             << LogMicros(r.begin, span.end) << ',' << wall << ',' << e.encode_us << ','
             << e.append_us << ',' << e.sync_us << ',' << e.bytes << ',' << e.sync_requested
             << ',' << span.ok << '\n';
    }
    const auto& s = r.stats;
    const double total = LogMicros(r.begin, r.end);
    auto elapsed = [&](LogTime t) { return t == LogTime{} ? 0.0 : LogMicros(r.begin, t); };
    summary << LogCsvString(r.migration_id) << ',' << r.mode << ',' << r.sync_policy << ','
            << LogCsvString(r.uri) << ',' << r.success << ',' << s.records << ',' << s.sync_count
            << ',' << s.bytes << ',' << r.TotalLogUs() << ',' << setup_us << ',' << s.open_us << ',' << s.encode_us
            << ',' << s.append_us << ',' << s.sync_us << ',' << s.close_us << ',' << record_wall_us
            << ',' << r.OverlapUs(r.begin, r.route) << ',' << r.OverlapUs(r.stop_begin, r.resume)
            << ',' << (r.resume == LogTime{} ? 0 : r.OverlapUs(r.resume, r.end))
            << ',' << total << ',' << elapsed(r.route) << ','
            << (r.stop_begin == LogTime{} || r.resume == LogTime{} ? 0 : LogMicros(r.stop_begin, r.resume))
            << ',' << elapsed(r.cleanup) << ',' << LogCsvString(r.error) << '\n';
    // Success paths provide the exact original phase intervals plus finalization.
    // Failed paths cannot claim a completed migration partition.
    if (r.success) {
      for (const auto& phase : r.phases) {
        const double net = LogMicros(phase.begin, phase.end) - r.OverlapUs(phase.begin, phase.end);
        breakdown << LogCsvString(r.migration_id) << ',' << r.mode << ',' << phase.phase << ','
                  << std::max(0.0, net) / 1e6 << ",1\n";
      }
      breakdown << LogCsvString(r.migration_id) << ',' << r.mode << ",migration_log,"
                << r.TotalLogUs() / 1e6 << ",1\n";
    }
    breakdown << LogCsvString(r.migration_id) << ',' << r.mode << ",total," << total / 1e6
              << ',' << r.success << '\n';
  }
  events.close(); summary.close(); breakdown.close();
  if (!events || !summary || !breakdown) {
    *error = "failed writing migration log measurement CSVs";
    return false;
  }
  return true;
}

}  // namespace migration
