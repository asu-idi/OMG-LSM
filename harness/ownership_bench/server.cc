#include "ownership.grpc.pb.h"
#include "table.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <pthread.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/resource.h>
#include <thread>
#include <unistd.h>
#include <vector>

#if defined(__APPLE__)
#include <mach/mach.h>
#endif

namespace {

using ownershipbench_impl::BatchResult;
using ownershipbench_impl::Mode;
using ownershipbench_impl::Mutation;
using ownershipbench_impl::Snapshot;
using ownershipbench_impl::Table;

struct Options {
  std::string listen = "127.0.0.1:50051";
  std::string api = "sync";
  Mode mode = Mode::kGlobalPath;
  uint32_t partitions = 64;
  size_t max_batch = 65536;
  size_t reserve_files = 0;
  int max_pollers = 0;  // 0 means gRPC's default.
  uint32_t cq_count = 16;
  uint32_t cq_threads = 32;
  uint32_t request_slots = 4096;
};

void PrintUsage(const char* program) {
  std::cerr << "Usage: " << program
            << " [--listen=HOST:PORT]"
            << " [--mode=noop|global_path|striped_path|striped_id]"
            << " [--partitions=64] [--max-batch=65536]"
            << " [--reserve-files=0] [--max-pollers=0]\n";
  std::cerr << "       [--api=sync|async] [--cq-count=16] [--cq-threads=32]"
            << " [--request-slots=4096]\n";
}

bool ParseUnsigned(std::string_view text, uint64_t* value) {
  if (text.empty()) return false;
  uint64_t parsed = 0;
  for (char c : text) {
    if (c < '0' || c > '9') return false;
    const uint64_t digit = static_cast<uint64_t>(c - '0');
    if (parsed > (std::numeric_limits<uint64_t>::max() - digit) / 10) return false;
    parsed = parsed * 10 + digit;
  }
  *value = parsed;
  return true;
}

bool ParseOptions(int argc, char** argv, Options* out) {
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    const size_t equal = arg.find('=');
    if (equal == std::string_view::npos) return false;
    const std::string_view key = arg.substr(0, equal);
    const std::string_view value = arg.substr(equal + 1);
    if (key == "--listen") {
      if (value.empty()) return false;
      out->listen.assign(value);
      continue;
    }
    if (key == "--mode") {
      if (value == "noop") out->mode = Mode::kNoop;
      else if (value == "global_path") out->mode = Mode::kGlobalPath;
      else if (value == "striped_path") out->mode = Mode::kStripedPath;
      else if (value == "striped_id") out->mode = Mode::kStripedId;
      else return false;
      continue;
    }
    if (key == "--api") {
      if (value != "sync" && value != "async") return false;
      out->api.assign(value);
      continue;
    }
    uint64_t number = 0;
    if (!ParseUnsigned(value, &number)) return false;
    if (key == "--partitions") {
      if (number == 0 || number > std::numeric_limits<uint32_t>::max()) return false;
      out->partitions = static_cast<uint32_t>(number);
    } else if (key == "--max-batch") {
      if (number == 0 || number > static_cast<uint64_t>(std::numeric_limits<int>::max()))
        return false;
      out->max_batch = static_cast<size_t>(number);
    } else if (key == "--reserve-files") {
      if (number > std::numeric_limits<size_t>::max()) return false;
      out->reserve_files = static_cast<size_t>(number);
    } else if (key == "--max-pollers") {
      if (number > static_cast<uint64_t>(std::numeric_limits<int>::max())) return false;
      out->max_pollers = static_cast<int>(number);
    } else if (key == "--cq-count" || key == "--cq-threads" ||
               key == "--request-slots") {
      if (number == 0 || number > std::numeric_limits<uint32_t>::max()) return false;
      if (key == "--cq-count") out->cq_count = static_cast<uint32_t>(number);
      else if (key == "--cq-threads") out->cq_threads = static_cast<uint32_t>(number);
      else out->request_slots = static_cast<uint32_t>(number);
    } else {
      return false;
    }
  }
  if (out->api == "async" &&
      (out->cq_threads < out->cq_count || out->request_slots < out->cq_count)) {
    return false;
  }
  return true;
}

uint64_t CurrentRssKb() {
#if defined(__APPLE__)
  mach_task_basic_info_data_t info{};
  mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                reinterpret_cast<task_info_t>(&info), &count) == KERN_SUCCESS) {
    return static_cast<uint64_t>(info.resident_size / 1024);
  }
#elif defined(__linux__)
  std::ifstream statm("/proc/self/statm");
  uint64_t total_pages = 0, resident_pages = 0;
  if (statm >> total_pages >> resident_pages) {
    const long page_bytes = sysconf(_SC_PAGESIZE);
    if (page_bytes > 0) {
      return resident_pages * static_cast<uint64_t>(page_bytes) / 1024;
    }
  }
#endif
  return 0;
}

double TimevalSeconds(const timeval& time) {
  return static_cast<double>(time.tv_sec) +
         static_cast<double>(time.tv_usec) / 1000000.0;
}

// Both transports use exactly the same conversion, table operation and timers.
class Handler {
 public:
  Handler(Table* table, size_t max_batch) : table_(table), max_batch_(max_batch) {}

  grpc::Status ApplyBatch(const ownershipbench::MutationBatch* request,
                         ownershipbench::BatchReply* reply) {
    const auto start = std::chrono::steady_clock::now();
    if (static_cast<size_t>(request->mutations_size()) > max_batch_) {
      return grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
                          "batch exceeds --max-batch");
    }
    std::vector<Mutation> mutations;
    mutations.reserve(static_cast<size_t>(request->mutations_size()));
    for (const ownershipbench::Mutation& mutation : request->mutations()) {
      mutations.push_back(Mutation{mutation.path(), mutation.owner(),
                                   static_cast<uint32_t>(mutation.action())});
    }
    const BatchResult result = table_->ApplyBatch(mutations);
    reply->set_applied(result.applied);
    reply->set_duplicates(result.duplicates);
    reply->set_missing(result.missing);
    reply->set_invalid(result.invalid);
    reply->set_lock_wait_ns(result.lock_wait_ns);
    reply->set_lock_hold_ns(result.lock_hold_ns);
    const auto end = std::chrono::steady_clock::now();
    const uint64_t handler_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count());
    reply->set_handler_ns(handler_ns);
    table_->RecordHandlerNs(handler_ns);
    return grpc::Status::OK;
  }

  grpc::Status Inspect(const ownershipbench::InspectRequest* request,
                       ownershipbench::InspectReply* reply) {
    std::vector<std::string> paths;
    paths.reserve(static_cast<size_t>(request->paths_size()));
    for (const std::string& path : request->paths()) paths.push_back(path);
    const Snapshot snapshot = table_->Inspect(paths);
    reply->set_files(snapshot.files);
    reply->set_refs(snapshot.refs);
    reply->set_batches(snapshot.batches);
    reply->set_mutations(snapshot.mutations);
    reply->set_registered(snapshot.registered);
    reply->set_unregistered(snapshot.unregistered);
    reply->set_duplicates(snapshot.duplicates);
    reply->set_missing(snapshot.missing);
    reply->set_invalid(snapshot.invalid);
    reply->set_lock_wait_ns(snapshot.lock_wait_ns);
    reply->set_lock_hold_ns(snapshot.lock_hold_ns);
    reply->set_handler_ns(snapshot.handler_ns);
    reply->set_gc_decisions(snapshot.gc_decisions);
    reply->set_rss_kb(CurrentRssKb());
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) == 0) {
      reply->set_user_cpu_s(TimevalSeconds(usage.ru_utime));
      reply->set_system_cpu_s(TimevalSeconds(usage.ru_stime));
    }
    reply->set_mode(ownershipbench_impl::ModeName(table_->mode()));
    reply->set_partitions(table_->partition_count());
    for (const ownershipbench_impl::FileState& state : snapshot.states) {
      ownershipbench::FileState* output = reply->add_states();
      output->set_path(state.path);
      for (uint32_t owner : state.owners) output->add_owners(owner);
    }
    return grpc::Status::OK;
  }

 private:
  Table* table_;
  size_t max_batch_;
};

class Service final : public ownershipbench::OwnershipBench::Service {
 public:
  explicit Service(Handler* handler) : handler_(handler) {}

  grpc::Status ApplyBatch(grpc::ServerContext*,
                         const ownershipbench::MutationBatch* request,
                         ownershipbench::BatchReply* reply) override {
    return handler_->ApplyBatch(request, reply);
  }

  grpc::Status Inspect(grpc::ServerContext*,
                       const ownershipbench::InspectRequest* request,
                       ownershipbench::InspectReply* reply) override {
    return handler_->Inspect(request, reply);
  }

 private:
  Handler* handler_;
};

using AsyncService = ownershipbench::OwnershipBench::AsyncService;

struct ApplyMethod {
  using Request = ownershipbench::MutationBatch;
  using Reply = ownershipbench::BatchReply;
  static void RequestCall(AsyncService* service, grpc::ServerContext* context,
                          Request* request,
                          grpc::ServerAsyncResponseWriter<Reply>* responder,
                          grpc::ServerCompletionQueue* cq, void* tag) {
    service->RequestApplyBatch(context, request, responder, cq, cq, tag);
  }
  static grpc::Status Handle(Handler* handler, const Request* request,
                             Reply* reply) {
    return handler->ApplyBatch(request, reply);
  }
};

struct InspectMethod {
  using Request = ownershipbench::InspectRequest;
  using Reply = ownershipbench::InspectReply;
  static void RequestCall(AsyncService* service, grpc::ServerContext* context,
                          Request* request,
                          grpc::ServerAsyncResponseWriter<Reply>* responder,
                          grpc::ServerCompletionQueue* cq, void* tag) {
    service->RequestInspect(context, request, responder, cq, cq, tag);
  }
  static grpc::Status Handle(Handler* handler, const Request* request,
                             Reply* reply) {
    return handler->Inspect(request, reply);
  }
};

struct CqTag {
  void* slot;
  bool finishing;
  void (*dispatch)(void*, bool, bool);
};

// There are exactly request_slots Apply slots and one Inspect slot per CQ.
// A slot is occupied through Finish completion: incoming RPCs never allocate
// another slot or enqueue an application work item. This bounds application
// call objects, not HTTP/2/core/client queues or the number of remote arrivals.
template <class Method>
class CallSlot {
 public:
  CallSlot(AsyncService* service, Handler* handler,
           grpc::ServerCompletionQueue* cq, std::atomic<bool>* stopping)
      : service_(service), handler_(handler), cq_(cq), stopping_(stopping),
        request_tag_{this, false, &Dispatch}, finish_tag_{this, true, &Dispatch} {}

  void Arm() {
    for (;;) {
      if (stopping_->load(std::memory_order_acquire)) {
        drained_.store(true, std::memory_order_release);
        return;
      }
      call_.emplace();
      // The REQUEST itself can complete before RequestCall returns, just as
      // FINISH can complete before Finish returns. All three must release the
      // context before it can be reconstructed: registration, Finish(), event.
      participants_.store(3, std::memory_order_relaxed);
      Method::RequestCall(service_, &call_->context, &call_->request,
                          &call_->responder, cq_, &request_tag_);
      if (participants_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
      const bool cancelled = call_->request_cancelled;
      call_.reset();
      if (cancelled) {
        drained_.store(true, std::memory_order_release);
        return;
      }
      // Registration happened to finish last. Loop instead of recursively
      // rearming if successive requests all finish before RequestCall returns.
    }
  }

  bool drained() const { return drained_.load(std::memory_order_acquire); }

 private:
  struct Call {
    grpc::ServerContext context;
    typename Method::Request request;
    typename Method::Reply reply;
    grpc::ServerAsyncResponseWriter<typename Method::Reply> responder{&context};
    bool request_cancelled = false;
  };

  static void Dispatch(void* slot, bool finishing, bool ok) {
    static_cast<CallSlot*>(slot)->Proceed(finishing, ok);
  }

  void Proceed(bool finishing, bool ok) {
    if (finishing) {
      // Even a cancelled/failed Finish CQ event releases its participation.
      ParticipantsDone(1);
      return;
    }
    if (!ok) {
      // A pending RequestCall receives ok=false during server shutdown. No
      // Finish was started, so no Finish CQ event will follow for this call.
      call_->request_cancelled = true;
      ParticipantsDone(2);
      return;
    }
    const grpc::Status status = Method::Handle(handler_, &call_->request,
                                               &call_->reply);
    call_->responder.Finish(call_->reply, status, &finish_tag_);
    ParticipantsDone(1);
    // Do not touch this call's context/reply after the participation release.
  }

  void ParticipantsDone(unsigned count) {
    if (participants_.fetch_sub(count, std::memory_order_acq_rel) != count) return;
    const bool cancelled = call_->request_cancelled;
    call_.reset();
    if (cancelled) {
      drained_.store(true, std::memory_order_release);
      return;
    }
    Arm();
    // A new REQUEST may already be handled by another CQ poller now. The slot
    // itself remains alive until every CQ has drained and every poller joined.
  }

  AsyncService* service_;
  Handler* handler_;
  grpc::ServerCompletionQueue* cq_;
  std::atomic<bool>* stopping_;
  CqTag request_tag_;
  CqTag finish_tag_;
  std::atomic<unsigned> participants_{0};
  // Once true, this slot never arms again. The stop fence needs no global
  // per-request counter and adds no atomic access to the normal data path.
  std::atomic<bool> drained_{false};
  std::optional<Call> call_;
};

class AsyncRuntime {
 public:
  AsyncRuntime(Handler* handler, const Options& options)
      : handler_(handler), options_(options) {}

  void Configure(grpc::ServerBuilder* builder) {
    builder->RegisterService(&service_);
    for (uint32_t i = 0; i < options_.cq_count; ++i) {
      queues_.push_back(builder->AddCompletionQueue());
    }
  }

  void Start() {
    apply_slots_.reserve(options_.request_slots);
    inspect_slots_.reserve(options_.cq_count);
    for (uint32_t i = 0; i < options_.request_slots; ++i) {
      auto slot = std::make_unique<CallSlot<ApplyMethod>>(
          &service_, handler_, queues_[i % queues_.size()].get(), &stopping_);
      slot->Arm();
      apply_slots_.push_back(std::move(slot));
    }
    for (auto& queue : queues_) {
      auto slot = std::make_unique<CallSlot<InspectMethod>>(
          &service_, handler_, queue.get(), &stopping_);
      slot->Arm();
      inspect_slots_.push_back(std::move(slot));
    }
    for (uint32_t i = 0; i < options_.cq_threads; ++i) {
      grpc::ServerCompletionQueue* queue = queues_[i % queues_.size()].get();
      pollers_.emplace_back([queue] {
        void* raw_tag = nullptr;
        bool ok = false;
        while (queue->Next(&raw_tag, &ok)) {
          CqTag* tag = static_cast<CqTag*>(raw_tag);
          tag->dispatch(tag->slot, tag->finishing, ok);
        }
      });
    }
  }

  void Stop(grpc::Server* server) {
    stopping_.store(true, std::memory_order_release);
    // Keep pollers running until Shutdown has returned; they must complete
    // accepted calls and consume the cancelled, still-pending Request tags.
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    // A REQUEST CQ event or an Arm that observed stopping=false may already be
    // in progress. Keep its CQ open until all slots finish their API calls and
    // consume every tag; otherwise a delayed Finish/Request could enqueue work
    // after CQ Shutdown. Slots publish drained only at their terminal state.
    for (;;) {
      bool drained = true;
      for (const auto& slot : apply_slots_) drained &= slot->drained();
      for (const auto& slot : inspect_slots_) drained &= slot->drained();
      if (drained) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (auto& queue : queues_) queue->Shutdown();
    for (auto& poller : pollers_) poller.join();
  }

 private:
  Handler* handler_;
  Options options_;
  AsyncService service_;
  std::atomic<bool> stopping_{false};
  std::vector<std::unique_ptr<grpc::ServerCompletionQueue>> queues_;
  std::vector<std::unique_ptr<CallSlot<ApplyMethod>>> apply_slots_;
  std::vector<std::unique_ptr<CallSlot<InspectMethod>>> inspect_slots_;
  std::vector<std::thread> pollers_;
};

}  // namespace

int main(int argc, char** argv) {
  Options options;
  if (!ParseOptions(argc, argv, &options)) {
    PrintUsage(argv[0]);
    return 2;
  }
  try {
    // Block before gRPC creates worker threads. sigwait handles termination in
    // ordinary thread context; no gRPC operation runs inside a signal handler.
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGINT);
    sigaddset(&stop_signals, SIGTERM);
    const int mask_error = pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);
    if (mask_error != 0) {
      throw std::runtime_error(std::string("pthread_sigmask: ") +
                               std::strerror(mask_error));
    }
    Table table(options.mode, options.partitions, options.reserve_files);
    Handler handler(&table, options.max_batch);
    Service service(&handler);
    AsyncRuntime async_runtime(&handler, options);
    grpc::ServerBuilder builder;
    // A second benchmark process must fail to bind rather than share the port.
    builder.AddChannelArgument("grpc.so_reuseport", 0);
    // A maximal canonical path is under 128 wire bytes per Mutation. Permit
    // the configured batch size above gRPC's usual 4 MiB receive default.
    const uint64_t receive_bytes = std::max<uint64_t>(
        4ULL * 1024 * 1024,
        std::min<uint64_t>(static_cast<uint64_t>(options.max_batch) * 128,
                           std::numeric_limits<int>::max()));
    builder.SetMaxReceiveMessageSize(static_cast<int>(receive_bytes));
    int selected_port = 0;
    builder.AddListeningPort(options.listen, grpc::InsecureServerCredentials(),
                             &selected_port);
    if (options.api == "async") async_runtime.Configure(&builder);
    else builder.RegisterService(&service);
    if (options.api == "sync" && options.max_pollers > 0) {
      builder.SetSyncServerOption(grpc::ServerBuilder::MAX_POLLERS,
                                  options.max_pollers);
    }
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    if (!server || selected_port == 0) {
      std::cerr << "Failed to listen on " << options.listen << '\n';
      return 1;
    }
    if (options.api == "async") async_runtime.Start();
    std::cout << "ownership_bench listening=" << options.listen
              << " selected_port=" << selected_port
              << " mode=" << ownershipbench_impl::ModeName(options.mode)
              << " partitions=" << table.partition_count()
              << " max_batch=" << options.max_batch
              << " max_pollers=" << options.max_pollers
              << " api=" << options.api
              << " cq_count=" << (options.api == "async" ? options.cq_count : 0)
              << " cq_threads=" << (options.api == "async" ? options.cq_threads : 0)
              << " request_slots=" << (options.api == "async" ? options.request_slots : 0)
              << " inspect_slots=" << (options.api == "async" ? options.cq_count : 0)
              << " pid=" << getpid() << std::endl;
    int stop_signal = 0;
    const int wait_error = sigwait(&stop_signals, &stop_signal);
    if (wait_error != 0) {
      std::cerr << "sigwait: " << std::strerror(wait_error) << '\n';
    }
    if (options.api == "async") async_runtime.Stop(server.get());
    else server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    std::cout << "ownership_bench stopped signal=" << stop_signal << std::endl;
    if (wait_error != 0) return 1;
  } catch (const std::exception& error) {
    std::cerr << "ownership_bench: " << error.what() << '\n';
    return 1;
  }
  return 0;
}
