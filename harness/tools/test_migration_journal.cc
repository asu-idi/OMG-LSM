// Focused journal serialization, sync-boundary, and I/O-error tests.
// These do not exercise or claim migration/WAL recovery.
#include "../common/migration_journal.h"

#include <cstdlib>
#include <iostream>
#include <limits>

using migration::MigrationJournal;

#define CHECK(condition) do { if (!(condition)) { \
  std::cerr << __FILE__ << ':' << __LINE__ << ": " #condition "\n"; \
  std::exit(1); } } while (false)

struct State {
  std::string bytes;
  std::vector<size_t> barriers;
  size_t max_write = std::numeric_limits<size_t>::max();
  size_t write_calls = 0, close_calls = 0;
  size_t fail_write_at = 0, fail_sync_at = 0;
  bool zero_write = false, oversized_write = false, fail_close = false;
};

class FakeSink final : public MigrationJournal::Sink {
 public:
  explicit FakeSink(std::shared_ptr<State> state) : state_(std::move(state)) {}
  int64_t Write(const char* data, size_t size, std::string* error) override {
    ++state_->write_calls;
    if (state_->fail_write_at == state_->write_calls) {
      *error = "injected append failure";
      return -1;
    }
    if (state_->zero_write) return 0;
    if (state_->oversized_write) return static_cast<int64_t>(size) + 1;
    const size_t count = std::min(size, state_->max_write);
    state_->bytes.append(data, count);
    return static_cast<int64_t>(count);
  }
  bool Sync(std::string* error) override {
    state_->barriers.push_back(state_->bytes.size());
    if (state_->fail_sync_at == state_->barriers.size()) {
      *error = "injected sync failure";
      return false;
    }
    return true;
  }
  bool Close(std::string* error) override {
    ++state_->close_calls;
    if (state_->fail_close) { *error = "injected close failure"; return false; }
    return true;
  }
 private:
  std::shared_ptr<State> state_;
};

static uint64_t ReadLE(const std::string& data, size_t pos, size_t count) {
  CHECK(pos + count <= data.size());
  uint64_t value = 0;
  for (size_t i = 0; i < count; ++i)
    value |= uint64_t(static_cast<unsigned char>(data[pos + i])) << (8 * i);
  return value;
}

// Independent bit-at-a-time CRC reference, intentionally not the writer's LUT.
static uint32_t FrameCrc(const std::string& frame) {
  uint32_t crc = 0xffffffffu;
  for (size_t i = 0; i < frame.size(); ++i) {
    if (i >= 28 && i < 32) continue;
    crc ^= static_cast<unsigned char>(frame[i]);
    for (unsigned bit = 0; bit < 8; ++bit)
      crc = (crc & 1) ? (crc >> 1) ^ 0xedb88320u : crc >> 1;
  }
  return crc ^ 0xffffffffu;
}

static size_t CheckFrame(const std::string& bytes, size_t offset, uint64_t seq,
                         const std::string& phase, const std::string& payload) {
  CHECK(bytes.substr(offset, 4) == "MJNL");
  CHECK(ReadLE(bytes, offset + 4, 2) == 1);
  CHECK(ReadLE(bytes, offset + 6, 2) == 32);
  const size_t length = static_cast<size_t>(ReadLE(bytes, offset + 8, 4));
  CHECK(length == 32 + phase.size() + payload.size());
  CHECK(ReadLE(bytes, offset + 12, 8) == seq);
  CHECK(ReadLE(bytes, offset + 20, 4) == phase.size());
  CHECK(ReadLE(bytes, offset + 24, 4) == payload.size());
  CHECK(bytes.substr(offset + 32, phase.size()) == phase);
  CHECK(bytes.substr(offset + 32 + phase.size(), payload.size()) == payload);
  std::string frame = bytes.substr(offset, length);
  CHECK(ReadLE(frame, 28, 4) == FrameCrc(frame));
  frame.back() ^= 1;
  CHECK(ReadLE(frame, 28, 4) != FrameCrc(frame));
  return offset + length;
}

static void FramesAndBarriers() {
  MigrationJournal journal;
  auto state = std::make_shared<State>();
  state->max_write = 3;  // force multiple short writes per frame
  std::string error;
  CHECK(journal.OpenSink(std::make_unique<FakeSink>(state), &error));
  const std::string binary("a\0b\n", 4);
  CHECK(journal.Record("BEGIN", binary, false, &error));
  CHECK(state->barriers.empty());
  CHECK(journal.Record("EXPORT_COMPLETED", "", true, &error));
  CHECK(state->barriers.size() == 1);
  CHECK(state->barriers[0] == state->bytes.size());
  const size_t first_barrier = state->bytes.size();
  CHECK(journal.Record("END", "x", true, &error));
  CHECK(state->barriers.size() == 2 && state->barriers[1] > first_barrier);
  size_t pos = CheckFrame(state->bytes, 0, 1, "BEGIN", binary);
  pos = CheckFrame(state->bytes, pos, 2, "EXPORT_COMPLETED", "");
  pos = CheckFrame(state->bytes, pos, 3, "END", "x");
  CHECK(pos == state->bytes.size());
  CHECK(journal.stats().records == 3 && journal.stats().sync_count == 2);
  CHECK(journal.stats().bytes == state->bytes.size());
  CHECK(journal.events().size() == 3);
  CHECK(!journal.events()[0].sync_requested && journal.events()[0].ok);
  uint64_t encoded = 0, appended = 0, synced = 0, bytes = 0;
  for (const auto& event : journal.events()) {
    CHECK(event.ok);
    encoded += event.encode_us; appended += event.append_us;
    synced += event.sync_us; bytes += event.bytes;
  }
  CHECK(encoded == journal.stats().encode_us && appended == journal.stats().append_us);
  CHECK(synced == journal.stats().sync_us && bytes == journal.stats().bytes);
  CHECK(journal.Close(&error));
  CHECK(journal.Close(&error));
  CHECK(state->close_calls == 1);
  CHECK(!journal.OpenSink(std::make_unique<FakeSink>(state), &error));
  CHECK(error.find("reopened") != std::string::npos);
}

static void AppendFailures() {
  for (int mode = 0; mode < 3; ++mode) {
    MigrationJournal journal;
    auto state = std::make_shared<State>();
    if (mode == 0) { state->max_write = 5; state->fail_write_at = 2; }
    if (mode == 1) state->zero_write = true;
    if (mode == 2) state->oversized_write = true;
    std::string error;
    CHECK(journal.OpenSink(std::make_unique<FakeSink>(state), &error));
    CHECK(!journal.Record("BEGIN", "data", true, &error));
    CHECK(journal.failed() && !error.empty());
    CHECK(journal.stats().records == 0 && journal.stats().sync_count == 0);
    CHECK(journal.stats().bytes == (mode == 0 ? 5 : 0));
    CHECK(state->barriers.empty() && journal.events().size() == 1);
    CHECK(!journal.events()[0].ok);
    const size_t calls = state->write_calls;
    const std::string initial_error = error;
    CHECK(!journal.Record("END", "", true, &error));
    CHECK(state->write_calls == calls && error == initial_error);
    CHECK(!journal.Close(&error));
    CHECK(state->close_calls == 1);
  }
}

static void SyncAndCloseFailures() {
  MigrationJournal journal;
  auto state = std::make_shared<State>();
  state->fail_sync_at = 1;
  state->fail_close = true;
  std::string error;
  CHECK(journal.OpenSink(std::make_unique<FakeSink>(state), &error));
  CHECK(!journal.Record("COMMIT", "data", true, &error));
  CHECK(error == "injected sync failure");
  CHECK(journal.stats().records == 1 && journal.stats().sync_count == 1);
  CHECK(!journal.events().back().ok);
  CHECK(!journal.Close(&error));
  CHECK(error.find("injected sync failure") != std::string::npos);
  CHECK(error.find("injected close failure") != std::string::npos);
  CHECK(state->close_calls == 1);
  CHECK(!journal.Close(&error) && state->close_calls == 1);

  MigrationJournal close_only;
  auto second = std::make_shared<State>();
  second->fail_close = true;
  CHECK(close_only.OpenSink(std::make_unique<FakeSink>(second), &error));
  CHECK(!close_only.Close(&error) && close_only.failed());
  CHECK(error == "injected close failure");
}

static void InputAndBuildGuards() {
  for (const auto& phase : {std::string(), std::string(1025, 'x')}) {
    MigrationJournal journal;
    auto state = std::make_shared<State>();
    std::string error;
    CHECK(journal.OpenSink(std::make_unique<FakeSink>(state), &error));
    CHECK(!journal.Record(phase, "", true, &error));
    CHECK(state->write_calls == 0 && state->barriers.empty());
  }
  MigrationJournal unopened;
  std::string error;
  CHECK(!unopened.Record("BEGIN", "", true, &error));
  CHECK(error == "journal is not open");
#ifndef MIGRATION_LOG_HDFS
  CHECK(!MigrationJournal::HdfsSupported());
  MigrationJournal unsupported;
  CHECK(!unsupported.OpenHdfs("hdfs://host:9000/test/journal", &error));
  CHECK(error.find("local fallback is disabled") != std::string::npos);
  CHECK(unsupported.stats().bytes == 0 && unsupported.stats().records == 0);
#endif
}

int main() {
  FramesAndBarriers();
  AppendFailures();
  SyncAndCloseFailures();
  InputAndBuildGuards();
  std::cout << "migration journal tests passed (format, sync boundaries, checked I/O)\n";
}
