#include <grpc/grpc.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

#include <string>
#include <limits>
#include <chrono>
#include <vector>
#include <memory>
#include <algorithm>
#include <thread>
#include <atomic>  // [heartbeat] hb_done flag
#include <cstdlib>

#include "compaction_service.grpc.pb.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/compaction_filter.h"
#include "utils.h"

#ifdef HDFS
#include "plugin/hdfs/env_hdfs.h"
#endif

ROCKSDB_NAMESPACE::OpenAndCompactOptions compaction_service_options;
// [heartbeat 2026-06-29] Sentinel in CompactionReply.code() telling ProCP "this task is still
// progressing" (a ping, not a result). MUST match procp_server.cc's kHeartbeatCode.
static constexpr int kHeartbeatCode = 424242;
// [ft 2026-11-05] re-register with the ProCP after this long without a CheckCSAStatus poll (its poll period is seconds)
static constexpr int64_t kReregisterAfterSilenceMs = 15000;

// [ownership 2026-11-05] The requesting instance's OwnershipFilter, evaluated here: a key (8-byte big-endian) outside the
// retained ranges belongs to a key group this instance no longer owns (it migrated away) -> dropped. Keys of another size
// are kept. Ranges arrive as "lo:hi;lo:hi;..." (half-open) in CompactionArgs.retained_ranges; empty = keep all.
class RetainedRangesFilter : public ROCKSDB_NAMESPACE::CompactionFilter {
 public:
  explicit RetainedRangesFilter(const std::string& text) {
    size_t i = 0;
    while (i < text.size()) {
      size_t j = text.find(';', i);
      if (j == std::string::npos) j = text.size();
      const std::string item = text.substr(i, j - i);
      i = j + 1;
      const size_t c = item.find(':');
      if (c == std::string::npos) continue;
      ranges_.emplace_back(std::strtoull(item.substr(0, c).c_str(), nullptr, 10),
                           std::strtoull(item.substr(c + 1).c_str(), nullptr, 10));
    }
    std::sort(ranges_.begin(), ranges_.end());
  }
  const char* Name() const override { return "RetainedRangesFilter"; }
  bool Filter(int /*level*/, const ROCKSDB_NAMESPACE::Slice& key, const ROCKSDB_NAMESPACE::Slice& /*value*/,
              std::string* /*new_value*/, bool* /*value_changed*/) const override {
    if (key.size() != 8) return false;
    uint64_t k = 0;
    for (size_t i = 0; i < 8; i++) k = (k << 8) | static_cast<uint8_t>(key[i]);
    // the last range whose lo <= k
    auto it = std::upper_bound(ranges_.begin(), ranges_.end(),
                               std::pair<uint64_t, uint64_t>(k, std::numeric_limits<uint64_t>::max()));
    if (it != ranges_.begin()) {
      --it;
      if (k >= it->first && k < it->second) return false;
    }
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return true;
  }
  uint64_t dropped() const { return dropped_.load(); }
  size_t ranges() const { return ranges_.size(); }

 private:
  std::vector<std::pair<uint64_t, uint64_t>> ranges_;
  mutable std::atomic<uint64_t> dropped_{0};
};

class CSAImpl final : public compactionservice::CSAService::Service {
 public:
  grpc::Status ExecuteCompactionTask(
      grpc::ServerContext* context,
      const compactionservice::CompactionTaskArgs* request,
      google::protobuf::Empty* response) override {
    local_task_nums_ += 1;
    std::cout << GetTime() << "Receive compaction task (" << request->task_id()
              << ") success " << std::endl;
    compactionservice::CompactionTaskArgs compaction_task_args = *request;
    std::thread thd1([compaction_task_args, this] {
      while (local_task_nums_ > static_cast<int>(max_task_nums_)) {
        std::cout << "Wait" << std::endl;
        sleep(1);
      }
      std::string compaction_service_result;
      rocksdb::CompactionServiceOptionsOverride options_override;
      rocksdb::OpenAndCompactOptions open_and_compact_options;
      ROCKSDB_NAMESPACE::Options options_;
#ifdef HDFS
      std::unique_ptr<rocksdb::Env> hdfs;
      rocksdb::NewHdfsEnv(open_and_compact_options.hdfs_address, &hdfs);
      options_override.env = hdfs.get();
#endif
      options_override.file_checksum_gen_factory =
          options_.file_checksum_gen_factory;
      options_override.comparator = options_.comparator;
      options_override.merge_operator = options_.merge_operator;
      options_override.compaction_filter = options_.compaction_filter;
      options_override.compaction_filter_factory =
          options_.compaction_filter_factory;
      // [ownership 2026-11-05] per task: the requesting instance's retained ranges -> its ownership filter runs here
      std::unique_ptr<RetainedRangesFilter> ownership_filter;
      if (!compaction_task_args.compaction_args().retained_ranges().empty()) {
        ownership_filter.reset(new RetainedRangesFilter(compaction_task_args.compaction_args().retained_ranges()));
        options_override.compaction_filter = ownership_filter.get();
      }
      options_override.prefix_extractor = options_.prefix_extractor;
      options_override.table_factory = options_.table_factory;
      options_override.sst_partitioner_factory =
          options_.sst_partitioner_factory;
      options_override.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
      const compactionservice::CompactionArgs& compaction_args =
          compaction_task_args.compaction_args();
      uint64_t start_time;
      uint64_t open_db_latency;
      // [heartbeat 2026-06-29] Ping ProCP every 60s while this (possibly slow) compaction runs, so the
      // CN's CheckTask poll sees it is still PROGRESSING and does NOT abort+retry a slow-but-running
      // remote compaction (the retry-churn / src-freeze bug). Overhead: 1 RPC / 60s / running task.
      std::atomic<bool> hb_done(false);
      uint64_t hb_task_id = compaction_task_args.task_id();
      std::thread hb_thread([this, hb_task_id, &hb_done] {
        while (!hb_done.load()) {
          for (int i = 0; i < 60 && !hb_done.load(); ++i) sleep(1);
          if (hb_done.load()) break;
          grpc::ClientContext hb_ctx;
          compactionservice::SubmitTaskArgs hb_args;
          hb_args.set_task_id(hb_task_id);
          hb_args.mutable_compaction_reply()->set_code(kHeartbeatCode);
          google::protobuf::Empty hb_resp;
          stub_->SubmitTask(&hb_ctx, hb_args, &hb_resp);
        }
      });
      rocksdb::Status s = ROCKSDB_NAMESPACE::DB::OpenAndCompact(
          compaction_args.name(), compaction_args.output_directory(),
          compaction_args.input(), &compaction_service_result, &start_time,
          &open_db_latency, options_override);
      hb_done.store(true);
      hb_thread.join();
      if (ownership_filter) {
        std::cout << GetTime() << "Compaction task (" << compaction_task_args.task_id() << ") ownership filter: "
                  << ownership_filter->ranges() << " retained range(s), dropped " << ownership_filter->dropped()
                  << " un-owned key(s)" << std::endl;
      }
      compactionservice::CompactionReply compaction_reply;
      uint64_t process_latency =
          start_time - compaction_task_args.compaction_args().trigger_ms();
      compaction_reply.set_process_latency(process_latency);
      compaction_reply.set_code(s.code());
      compaction_reply.set_open_db_latency(open_db_latency);
      if (s.ok()) {
        std::cout << GetTime() << "Compaction task ("
                  << compaction_task_args.task_id() << ") finish" << std::endl;
      } else {
        std::cout << GetTime() << "Compaction task ("
                  << compaction_task_args.task_id()
                  << ") failed: " << s.ToString() << std::endl;
      }
      compaction_reply.set_result(std::move(compaction_service_result));
      local_task_nums_--;
      grpc::ClientContext context2;
      compactionservice::SubmitTaskArgs submit_task_args;
      submit_task_args.mutable_compaction_reply()->CopyFrom(compaction_reply);
      submit_task_args.set_task_id(compaction_task_args.task_id());
      google::protobuf::Empty response2;
      grpc::Status status =
          stub_->SubmitTask(&context2, submit_task_args, &response2);
      if (!status.ok()) {
        std::cout << GetTime() << "Submit compaction task ("
                  << submit_task_args.task_id() << ") failed" << std::endl;
      }
    });
    thd1.detach();
    return grpc::Status::OK;
  }

  grpc::Status CheckCSAStatus(
      grpc::ServerContext* context, const google::protobuf::Empty* request,
      compactionservice::CSAStatus* csa_status) override {
    last_status_poll_ms_.store(NowMs());   // [ft 2026-11-05] the ProCP polls only the CSAs it knows; silence => re-register
    csa_status->set_address(address_);
    csa_status->set_local_task_nums(local_task_nums_);
    csa_status->set_max_task_nums(max_task_nums_);
    csa_status->set_memory_usage(get_memoccupy());
    return ::grpc::Status::OK;
  }

  void RegisterCSA() {
    compactionservice::CSAStatus csa_status;
    csa_status.set_address(address_);
    csa_status.set_local_task_nums(local_task_nums_);
    csa_status.set_max_task_nums(max_task_nums_);
    csa_status.set_memory_usage(get_memoccupy());
    grpc::ClientContext context;
    google::protobuf::Empty response;
    grpc::Status status = stub_->RegisterCSA(&context, csa_status, &response);
    if (!status.ok()) {
      std::cout << GetTime() << "RegisterCSA failed" << std::endl;
    } else {
      std::cout << GetTime() << "RegisterCSA success" << std::endl;
    }
  }

  static int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
  }
  std::atomic<int64_t> last_status_poll_ms_{0};
  std::unique_ptr<compactionservice::ProCPService::Stub> stub_;

 private:
  std::atomic<int64_t> local_task_nums_ = std::atomic<int64_t>(0);
  int64_t max_task_nums_ = compaction_service_options.csa_max_concurrent_tasks;
  std::string address_ = compaction_service_options.csa_address;
};

int main(int argc, char** argv) {
  // Usage: ./csa_server [host | host:port | host-suffix]
  // The address this CSA listens on and registers with the ProCP, so the same binary runs on every storage node.
  // A bare numeric suffix is appended to CSA_SUBNET_PREFIX (e.g. CSA_SUBNET_PREFIX=10.0.0 and "87" -> 10.0.0.87:8010);
  // a host without a port gets :8010. CSA_ADDR (below) overrides all of them.
  if (argc > 1) {
    std::string arg(argv[1]);
    const char* prefix = getenv("CSA_SUBNET_PREFIX");
    const bool numeric = !arg.empty() && arg.find_first_not_of("0123456789") == std::string::npos;
    if (arg.find(':') != std::string::npos) {
      compaction_service_options.csa_address = arg;
    } else if (numeric && prefix != nullptr && *prefix) {
      compaction_service_options.csa_address = std::string(prefix) + "." + arg + ":8010";
    } else {
      compaction_service_options.csa_address = arg + ":8010";
    }
    std::cout << GetTime() << "csa_address overridden to "
              << compaction_service_options.csa_address << std::endl;
  }
  // Optional full address for isolated experiments sharing a CSA host.
  if (const char* address = getenv("CSA_ADDR")) {
    if (*address) {
      compaction_service_options.csa_address = address;
      std::cout << GetTime() << "csa_address overridden from CSA_ADDR to "
                << compaction_service_options.csa_address << std::endl;
    }
  }
  // [tuning] per-CSA concurrent compaction-task limit, overridable via env so we can
  // sweep it without recompiling. Default stays 5 (options.h). The CSA enforces this
  // (queues when over) and reports it to the CP, which schedules accordingly.
  if (const char* s = getenv("CSA_MAX_CONCURRENT_TASKS")) {
    int v = atoi(s);
    if (v > 0) {
      compaction_service_options.csa_max_concurrent_tasks = v;
      std::cout << GetTime() << "csa_max_concurrent_tasks overridden to " << v
                << std::endl;
    }
  }
  // CP (procp) address — env-overridable (PRO_CP_ADDR="host:port") so the CSA can
  // register with a CP on a different node. Unset/empty keeps the compiled default.
  bool pro_cp_addr_from_env = false;
  if (const char* s = getenv("PRO_CP_ADDR")) {
    if (*s) {
      compaction_service_options.pro_cp_address = s;
      pro_cp_addr_from_env = true;
    }
  }
  // 'CSA knobs:' prefix is the anchor run_group.sh greps: librocksdb.so (linked here) prints its
  // own '[procp-client] pro_cp_address=...' line, which must not satisfy the csa_server check.
  std::cout << GetTime() << "CSA knobs: pro_cp_address="
            << compaction_service_options.pro_cp_address
            << (pro_cp_addr_from_env ? " (from PRO_CP_ADDR)" : " (compiled default)")
            << std::endl;
  std::string server_address(compaction_service_options.csa_address);
  CSAImpl service;
  service.stub_ = compactionservice::ProCPService::NewStub(
      grpc::CreateChannel(compaction_service_options.pro_cp_address,
                          grpc::InsecureChannelCredentials()));

  grpc::ServerBuilder builder;
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  std::cout << GetTime() << "Server listening on " << server_address
            << std::endl;
  service.RegisterCSA();
  // [ft 2026-11-05] Re-register whenever the ProCP stops polling us. The ProCP keeps its CSA table in memory and polls every
  // registered CSA's CheckCSAStatus; after it restarts (Ownership Module crash, FT point OM3) the table is empty, the polls
  // stop, and every remote compaction falls back to local until the CSA registers again (fts_11: 245 of 246 compactions
  // after the OM restart ran locally; the destination wedged at the L0 stall). RegisterCSA on the ProCP replaces the stub for
  // an existing address, so a repeat is harmless; one attempt per silence window keeps the retired-stub list short.
  service.last_status_poll_ms_.store(CSAImpl::NowMs());
  std::thread rereg([&service] {
    for (;;) {
      sleep(1);
      if (CSAImpl::NowMs() - service.last_status_poll_ms_.load() > kReregisterAfterSilenceMs) {
        std::cout << GetTime() << "no status poll from the ProCP for " << kReregisterAfterSilenceMs / 1000
                  << " s -> re-registering" << std::endl;
        service.RegisterCSA();
        service.last_status_poll_ms_.store(CSAImpl::NowMs());
      }
    }
  });
  rereg.detach();
  server->Wait();
}
