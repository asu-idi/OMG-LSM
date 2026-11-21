// [parallel memtable block 2026-10-24] Source-only range partitioning and
// serialization. The result is the existing single OP 23 block: sorted raw
// memtable entries followed by a separate uint32_t offset array.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <rocksdb/db.h>
#include <rocksdb/external_memtable.h>
#include <rocksdb/iterator.h>

namespace keygroup {

struct MemTableBlockBuildStats {
  size_t workers = 0;
  size_t partitions = 0;
  double partition_secs = 0;
  uint64_t partition_probes = 0;
  uint64_t estimated_keys = 0;
  double scan_build_secs = 0;
  double merge_secs = 0;
  uint64_t min_worker_keys = 0;
  uint64_t max_worker_keys = 0;
  uint64_t max_partition_keys = 0;
};

struct MemTableBlockBuildResult {
  std::string data;
  std::vector<uint32_t> offsets;
  MemTableBlockBuildStats stats;
  // On Incomplete, a lower bound on the bytes needed, always above the cap.
  // The early stop means this is not necessarily the full range's size.
  uint64_t required_bytes = 0;
};

inline std::vector<std::string> SplitMemTableRange(
    uint64_t lo, uint64_t hi, size_t requested_workers) {
  if (lo >= hi) return {};
  const uint64_t width = hi - lo;
  const size_t workers = static_cast<size_t>(std::min<uint64_t>(
      width, std::max<size_t>(1, requested_workers)));
  const uint64_t step = width / workers;
  const uint64_t extra = width % workers;
  std::vector<std::string> bounds;
  uint64_t key = lo;
  // Incremental quotient/remainder partitioning never multiplies width by
  // a worker index, including when hi is UINT64_MAX.
  for (size_t i = 0;; ++i) {
    std::string encoded(8, '\0');
    for (size_t byte = 0; byte < 8; ++byte)
      encoded[7 - byte] = static_cast<char>((key >> (8 * byte)) & 0xff);
    bounds.push_back(std::move(encoded));
    if (i == workers) break;
    key += step + (i < extra ? 1 : 0);
  }
  return bounds;
}

namespace memtable_block_detail {

inline uint64_t VarintBytes(uint32_t value) {
  uint64_t bytes = 1;
  while (value >= 128) {
    value >>= 7;
    ++bytes;
  }
  return bytes;
}

inline rocksdb::Status ExceptionStatus(std::exception_ptr error) {
  try {
    std::rethrow_exception(error);
  } catch (const std::bad_alloc&) {
    return rocksdb::Status::MemoryLimit();
  } catch (const std::exception& e) {
    return rocksdb::Status::Aborted("memtable block build", e.what());
  } catch (...) {
    return rocksdb::Status::Aborted("memtable block build: unknown exception");
  }
}

struct Shard {
  std::string data;
  std::vector<uint32_t> offsets;
  rocksdb::Status status;
  std::exception_ptr exception;
};

inline std::string EncodeKey(uint64_t key) {
  std::string encoded(8, '\0');
  for (size_t byte = 0; byte < 8; ++byte)
    encoded[7 - byte] = static_cast<char>((key >> (8 * byte)) & 0xff);
  return encoded;
}

inline bool DecodeKey(const rocksdb::Slice& key, uint64_t* value) {
  // Existing serialization also accepts suffix keys. Partition only by their
  // first eight bytes, keeping every suffix of one numeric prefix together.
  if (key.size() < 8) return false;
  *value = 0;
  for (size_t i = 0; i < 8; ++i)
    *value = (*value << 8) | static_cast<unsigned char>(key[i]);
  return true;
}

// ApproximateStats counts internal records, including overwritten/deleted and
// post-snapshot records. It is ONLY a scheduling hint. Visible extent probes
// decide whether a range can split; no estimated-zero range is discarded.
struct Partition {
  uint64_t lo, hi, first, last, weight;
};

inline rocksdb::Status PlanPartitions(
    rocksdb::DB* db, const rocksdb::ReadOptions& ro, uint64_t lo, uint64_t hi,
    size_t requested_workers, std::vector<std::string>* bounds,
    MemTableBlockBuildStats* stats) {
  bounds->clear();
  if (lo >= hi) return rocksdb::Status::OK();
  const size_t workers = std::min<size_t>(64, std::max<size_t>(1, requested_workers));
  if (workers == 1) {
    *bounds = SplitMemTableRange(lo, hi, 1);
    return rocksdb::Status::OK();
  }
  rocksdb::ReadOptions options = ro;
  options.read_tier = rocksdb::kMemtableTier;
  options.fill_cache = false;
  options.total_order_seek = true;
  const std::string encoded_lo = EncodeKey(lo), encoded_hi = EncodeKey(hi);
  const rocksdb::Slice upper(encoded_hi);
  options.iterate_upper_bound = &upper;
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(options));
  if (!it) return rocksdb::Status::Aborted("memtable partition: null iterator");
  ++stats->partition_probes;
  it->Seek(encoded_lo);
  if (!it->Valid()) {
    if (!it->status().ok()) return it->status();
    *bounds = {encoded_lo, encoded_hi};
    return rocksdb::Status::OK();
  }
  uint64_t first = 0, last = 0;
  if (!DecodeKey(it->key(), &first) || first < lo || first >= hi)
    return rocksdb::Status::InvalidArgument("memtable partition: expected an 8-byte numeric key prefix in range");
  ++stats->partition_probes;
  it->SeekForPrev(encoded_hi);
  if (it->Valid() && it->key().compare(upper) >= 0) {
    ++stats->partition_probes;
    it->Prev();
  }
  if (!it->status().ok()) return it->status();
  if (!it->Valid() || !DecodeKey(it->key(), &last) || last < first || last >= hi)
    return rocksdb::Status::Corruption("memtable partition: inconsistent visible extent");

  auto estimate = [&](uint64_t begin, uint64_t end, uint64_t fallback) {
    const std::string a = EncodeKey(begin), b = EncodeKey(end);
    const rocksdb::Range range(a, b);
    uint64_t count = 0, bytes = 0;
    db->GetApproximateMemTableStats(range, &count, &bytes);
    return count == 0 ? std::max<uint64_t>(1, fallback) : count;
  };
  const uint64_t initial_weight = estimate(lo, hi, 1);
  stats->estimated_keys = initial_weight;
  std::vector<Partition> leaves{{lo, hi, first, last, initial_weight}};
  const size_t target = workers * 8;
  while (leaves.size() < target) {
    size_t chosen = leaves.size();
    // Skiplist rank differences are noisy and can overestimate a very small
    // region. Alternate the count hint with occupied-extent refinement so
    // such a region cannot consume the whole bounded partition budget.
    const bool by_extent = leaves.size() % 2 == 0;
    for (size_t i = 0; i < leaves.size(); ++i) {
      const auto& p = leaves[i];
      if (p.first == p.last) continue;
      const uint64_t span = p.last - p.first;
      if (chosen == leaves.size()) {
        chosen = i;
      } else {
        const auto& previous = leaves[chosen];
        const uint64_t previous_span = previous.last - previous.first;
        if (by_extent ? (span > previous_span ||
                         (span == previous_span && p.weight > previous.weight)) :
                        (p.weight > previous.weight ||
                         (p.weight == previous.weight && span > previous_span)))
          chosen = i;
      }
    }
    if (chosen == leaves.size()) break;  // all remaining ranges are singletons
    const Partition parent = leaves[chosen];
    const uint64_t middle = parent.first + (parent.last - parent.first) / 2 + 1;
    ++stats->partition_probes;
    it->Seek(EncodeKey(middle));
    uint64_t cut = 0, left_last = 0;
    if (!it->status().ok()) return it->status();
    if (!it->Valid() || !DecodeKey(it->key(), &cut) ||
        cut <= parent.first || cut > parent.last)
      return rocksdb::Status::Corruption("memtable partition: invalid split probe");
    ++stats->partition_probes;
    const std::string encoded_cut = EncodeKey(cut);
    it->SeekForPrev(encoded_cut);
    if (it->Valid() && it->key().compare(encoded_cut) >= 0) {
      ++stats->partition_probes;
      it->Prev();
    }
    if (!it->status().ok()) return it->status();
    if (!it->Valid() || !DecodeKey(it->key(), &left_last) ||
        left_last < parent.first || left_last >= cut)
      return rocksdb::Status::Corruption("memtable partition: invalid predecessor probe");
    const uint64_t fallback = std::max<uint64_t>(1, parent.weight / 2);
    Partition left{parent.lo, cut, parent.first, left_last,
                   estimate(parent.lo, cut, fallback)};
    Partition right{cut, parent.hi, cut, parent.last,
                    estimate(cut, parent.hi, fallback)};
    leaves[chosen] = left;
    leaves.insert(leaves.begin() + chosen + 1, right);
  }
  bounds->reserve(leaves.size() + 1);
  bounds->push_back(encoded_lo);
  for (const auto& leaf : leaves) bounds->push_back(EncodeKey(leaf.hi));
  return rocksdb::Status::OK();
}

}  // namespace memtable_block_detail

// ro.snapshot is shared, read-only, and must remain alive until this function
// returns. Each worker owns its iterator and builder. All launched threads are
// joined, including after thread-creation or worker exceptions. This helper is
// the ordinary DBIter path (values only), not the typed MIGAGENT export path.
//
// max_data_bytes == 0 means no nonempty block can fit. The format independently
// requires data.size() < 4 GiB. Reservations are reported once per 64 KiB, not
// once per entry, to avoid a shared atomic increment in the hot loop. A worker
// reports a crossing entry BEFORE adding it. Other workers can each have less
// than 64 KiB unreported, so temporary encoded payload can exceed the cap by
// less than workers * 64 KiB (excluding allocator capacity and offsets). An
// oversize block is never returned, and no partial data is published on error.
inline rocksdb::Status BuildMemTableBlock(
    rocksdb::DB* db, const rocksdb::ReadOptions& ro,
    const std::vector<std::string>& bounds, rocksdb::SequenceNumber seq,
    uint64_t max_data_bytes, size_t reserve_bytes,
    MemTableBlockBuildResult* out, size_t max_workers = 0) {
  using Clock = std::chrono::steady_clock;
  using memtable_block_detail::Shard;
  if (out == nullptr)
    return rocksdb::Status::InvalidArgument("memtable block build: null output");
  out->data.clear();
  out->offsets.clear();
  out->stats = MemTableBlockBuildStats{};
  out->required_bytes = 0;
  if (db == nullptr)
    return rocksdb::Status::InvalidArgument("memtable block build: null DB");
  if (bounds.empty()) return rocksdb::Status::OK();
  if (bounds.size() < 2)
    return rocksdb::Status::InvalidArgument("memtable block build: missing range end");
  if (ro.snapshot == nullptr)
    return rocksdb::Status::InvalidArgument("memtable block build: snapshot required");
  if (seq == 0 || seq > ((uint64_t{1} << 56) - 1))
    return rocksdb::Status::InvalidArgument("memtable block build: invalid sequence");
  for (size_t i = 1; i < bounds.size(); ++i) {
    if (rocksdb::Slice(bounds[i - 1]).compare(bounds[i]) >= 0)
      return rocksdb::Status::InvalidArgument("memtable block build: unordered bounds");
  }

  try {
    const uint64_t cap = std::min<uint64_t>(
        max_data_bytes, std::numeric_limits<uint32_t>::max());
    const size_t partitions = bounds.size() - 1;
    const size_t workers = max_workers == 0 ? partitions :
        std::min(partitions, std::max<size_t>(1, max_workers));
    out->stats.workers = workers;
    out->stats.partitions = partitions;
    const size_t total_reserve = static_cast<size_t>(
        std::min<uint64_t>(reserve_bytes, cap));
    std::vector<Shard> shards(partitions);
    std::vector<uint64_t> worker_keys(workers, 0);
    std::vector<std::thread> threads;
    threads.reserve(workers - 1);
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> accounted{0};
    std::atomic<uint64_t> required{0};
    std::atomic<size_t> next_partition{0};
    constexpr uint64_t kReportBytes = 64 * 1024;
    auto record_oversize = [&](uint64_t need) {
      uint64_t old = required.load(std::memory_order_relaxed);
      while (old < need && !required.compare_exchange_weak(
                               old, need, std::memory_order_relaxed)) {}
      stop.store(true, std::memory_order_relaxed);
    };

    auto build = [&](size_t index) {
      Shard& shard = shards[index];
      try {
        if (stop.load(std::memory_order_relaxed)) return;
        rocksdb::ReadOptions options = ro;
        options.read_tier = rocksdb::kMemtableTier;
        options.fill_cache = false;
        options.total_order_seek = true;
        const rocksdb::Slice upper(bounds[index + 1]);
        options.iterate_upper_bound = &upper;
        std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(options));
        if (!it) {
          shard.status = rocksdb::Status::Aborted("memtable block build: null iterator");
          stop.store(true, std::memory_order_relaxed);
          return;
        }
        rocksdb::ExternalMemTableBlockBuilder builder(
            total_reserve / partitions + (index < total_reserve % partitions ? 1 : 0));
        uint64_t pending = 0;
        auto charge = [&](uint64_t bytes) {
          const uint64_t before = accounted.fetch_add(bytes, std::memory_order_relaxed);
          if (before > cap || bytes > cap - before) {
            record_oversize(before + bytes);
            return false;
          }
          return true;
        };
        for (it->Seek(bounds[index]); it->Valid() && it->key().compare(upper) < 0;
             it->Next()) {
          if (stop.load(std::memory_order_relaxed)) break;
          const rocksdb::Slice key = it->key();
          const rocksdb::Slice value = it->value();
          if (key.size() > std::numeric_limits<uint32_t>::max() - 8u ||
              value.size() > std::numeric_limits<uint32_t>::max()) {
            shard.status = rocksdb::Status::InvalidArgument(
                "memtable block build: entry length exceeds uint32 encoding");
            stop.store(true, std::memory_order_relaxed);
            break;
          }
          const uint32_t key_bytes = static_cast<uint32_t>(key.size()) + 8;
          const uint32_t value_bytes = static_cast<uint32_t>(value.size());
          const uint64_t encoded = memtable_block_detail::VarintBytes(key_bytes) +
                                   key_bytes +
                                   memtable_block_detail::VarintBytes(value_bytes) +
                                   value_bytes;
          const uint64_t local_need = builder.data_size() + encoded;
          if (encoded > cap || local_need > cap) {
            record_oversize(local_need);
            break;
          }
          if (pending + encoded >= kReportBytes) {
            const uint64_t report = pending + encoded;
            pending = 0;
            if (!charge(report)) break;
          } else {
            pending += encoded;
          }
          builder.Add(key, seq, rocksdb::kExternalMemTableTypeValue, value);
          if (builder.data_size() != local_need) {
            // Older experiment engines expose errors only through Finish().
            // Add must append exactly this entry's encoded bytes; a dropped
            // entry therefore fails immediately without relying on the newer
            // inline status() accessor or changing the engine ABI.
            rocksdb::SequenceNumber smallest = 0, largest = 0;
            uint64_t count = 0;
            shard.status = builder.Finish(&shard.data, &shard.offsets, &smallest,
                                          &largest, &count);
            if (shard.status.ok()) {
              shard.status = rocksdb::Status::Corruption(
                  "memtable block build: Add encoded an unexpected number of bytes");
            }
            stop.store(true, std::memory_order_relaxed);
            break;
          }
        }
        const rocksdb::Status iterator_status = it->status();
        if (!iterator_status.ok()) {
          if (shard.status.ok()) shard.status = iterator_status;
          stop.store(true, std::memory_order_relaxed);
        }
        if (pending != 0 && !charge(pending)) return;
        if (stop.load(std::memory_order_relaxed) || !shard.status.ok()) return;
        if (builder.count() == 0) return;  // Finish rejects an empty builder.
        rocksdb::SequenceNumber smallest = 0, largest = 0;
        uint64_t count = 0;
        shard.status = builder.Finish(&shard.data, &shard.offsets, &smallest,
                                      &largest, &count);
        if (!shard.status.ok()) stop.store(true, std::memory_order_relaxed);
      } catch (...) {
        // Capture without allocating; convert to a Status after every worker
        // has stopped, so an exception cannot escape a std::thread entrypoint.
        shard.exception = std::current_exception();
        stop.store(true, std::memory_order_relaxed);
      }
    };

    auto work = [&](size_t worker) {
      while (!stop.load(std::memory_order_relaxed)) {
        const size_t task = next_partition.fetch_add(1, std::memory_order_relaxed);
        if (task >= partitions) break;
        build(task);
        worker_keys[worker] += shards[task].offsets.size();
      }
    };

    const auto scan_start = Clock::now();
    std::exception_ptr launch_exception;
    try {
      for (size_t i = 1; i < workers; ++i) threads.emplace_back(work, i);
    } catch (...) {
      launch_exception = std::current_exception();
      stop.store(true, std::memory_order_relaxed);
    }
    if (!launch_exception) work(0);
    // Each handle is joinable and owned by this calling thread. Do not detach:
    // iterators and the caller's snapshot must outlive all reads on every path.
    for (auto& thread : threads) thread.join();
    out->stats.scan_build_secs =
        std::chrono::duration<double>(Clock::now() - scan_start).count();
    out->required_bytes = required.load(std::memory_order_relaxed);

    rocksdb::Status status;
    std::exception_ptr worker_exception;
    uint64_t total_bytes = 0, total_keys = 0;
    size_t nonempty = 0, only_nonempty = 0;
    out->stats.min_worker_keys = std::numeric_limits<uint64_t>::max();
    for (uint64_t keys : worker_keys) {
      out->stats.min_worker_keys = std::min(out->stats.min_worker_keys, keys);
      out->stats.max_worker_keys = std::max(out->stats.max_worker_keys, keys);
    }
    for (size_t i = 0; i < partitions; ++i) {
      Shard& shard = shards[i];
      // Inspect all statuses, including those after the first error.
      if (!shard.status.ok() && status.ok()) status = shard.status;
      if (shard.exception && !worker_exception) worker_exception = shard.exception;
      total_bytes += shard.data.size();
      total_keys += shard.offsets.size();
      out->stats.max_partition_keys = std::max<uint64_t>(
          out->stats.max_partition_keys, shard.offsets.size());
      if (!shard.offsets.empty()) {
        ++nonempty;
        only_nonempty = i;
      }
    }
    if (launch_exception || worker_exception) {
      status.PermitUncheckedError();
      return memtable_block_detail::ExceptionStatus(
          launch_exception ? launch_exception : worker_exception);
    }
    if (!status.ok()) return status;
    if (out->required_bytes > cap || total_bytes > cap) {
      out->required_bytes = std::max(out->required_bytes, total_bytes);
      return rocksdb::Status::Incomplete("memtable block build: data byte cap exceeded");
    }
    if (total_bytes != accounted.load(std::memory_order_relaxed))
      return rocksdb::Status::Corruption("memtable block build: byte accounting mismatch");

    const auto merge_start = Clock::now();
    std::string data;
    std::vector<uint32_t> offsets;
    if (nonempty == 1) {
      data = std::move(shards[only_nonempty].data);
      offsets = std::move(shards[only_nonempty].offsets);
    } else if (nonempty > 1) {
      data.reserve(static_cast<size_t>(total_bytes));
      offsets.reserve(static_cast<size_t>(total_keys));
      for (auto& shard : shards) {
        const uint32_t base = static_cast<uint32_t>(data.size());
        data.append(shard.data);
        for (uint32_t offset : shard.offsets) offsets.push_back(base + offset);
        // Limit simultaneous retention while assembling the final block.
        std::string().swap(shard.data);
        std::vector<uint32_t>().swap(shard.offsets);
      }
    }
    out->stats.merge_secs =
        std::chrono::duration<double>(Clock::now() - merge_start).count();
    out->data = std::move(data);
    out->offsets = std::move(offsets);
    return rocksdb::Status::OK();
  } catch (...) {
    return memtable_block_detail::ExceptionStatus(std::current_exception());
  }
}

// Choose populated subranges without a full preliminary iterator walk, then
// dynamically distribute them over the requested worker pool. Planning uses
// the same snapshot as serialization; original outer bounds remain unchanged.
inline rocksdb::Status BuildMemTableBlockBalanced(
    rocksdb::DB* db, const rocksdb::ReadOptions& ro, uint64_t lo, uint64_t hi,
    size_t requested_workers, rocksdb::SequenceNumber seq,
    uint64_t max_data_bytes, size_t reserve_bytes, MemTableBlockBuildResult* out) {
  if (!out) return rocksdb::Status::InvalidArgument("memtable block build: null output");
  *out = MemTableBlockBuildResult{};
  if (!db || !ro.snapshot)
    return rocksdb::Status::InvalidArgument("memtable partition: DB and snapshot required");
  try {
    MemTableBlockBuildStats plan;
    std::vector<std::string> bounds;
    const auto start = std::chrono::steady_clock::now();
    const auto status = memtable_block_detail::PlanPartitions(
        db, ro, lo, hi, requested_workers, &bounds, &plan);
    plan.partition_secs = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    if (!status.ok()) return status;
    const auto result = BuildMemTableBlock(db, ro, bounds, seq, max_data_bytes,
        reserve_bytes, out, std::min<size_t>(64, std::max<size_t>(1, requested_workers)));
    out->stats.partition_secs = plan.partition_secs;
    out->stats.partition_probes = plan.partition_probes;
    out->stats.estimated_keys = plan.estimated_keys;
    return result;
  } catch (...) {
    return memtable_block_detail::ExceptionStatus(std::current_exception());
  }
}

}  // namespace keygroup
