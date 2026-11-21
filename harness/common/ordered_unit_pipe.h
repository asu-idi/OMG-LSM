// common/ordered_unit_pipe.h
//
// [sst_copy pipeline readers 2026-10-16] Claim-in-order unit scheduler for the multi-reader pipelined
// SST copy (--mig_copy_pipe_readers=N > 1): N producers ("readers") claim unit indices strictly in
// ascending order and each fills ITS unit's own bounded queue; ONE consumer (the "sender") drains the
// unit queues strictly in unit order, so the records reach the single data stream in exactly the order
// the N=1 single-reader path produces. Why N readers at all: the 2026-10-16 W=16 pipe-writers cell
// (47 GB move, 79.7 GB of SST bytes, ~700 files) left the destination idle (writers busy 3.04 of 16 on
// average, receive-buffer wait 0 s) while the source's ONE reader thread was busy 235 s of the 318 s
// stream (~340 MB/s per HDFS read stream, sender ~91 % busy incl. waiting on the reader) -- the single
// source HDFS read stream was the bound, and only concurrent reads of the NEXT few files remove it.
//
// Bounds and ordering guarantees (the whole point of this header being separate + testable):
//   * Claim(): unit k is handed out only when k < done + n_readers (done = units the sender fully
//     consumed). "A reader claims its next unit only after finishing its current one" alone does NOT
//     bound memory -- small finished units would pile up in their queues while the sender is still on
//     an earlier big one -- so the claim gate holds CLAIMED-BUT-NOT-CONSUMED units at <= n_readers.
//     Memory <= n_readers x data_cap x segment size (+ one resident slice, below).
//   * Push(): a unit's queue holds at most data_cap records flagged is_data (the 64 MiB segments);
//     the producer blocks while its own unit queue is full. Non-data records (header/end/error/skip)
//     never block on the cap.
//   * Slice slot: at most ONE extracted slice resident at a time (menvs[0] memory), granted strictly
//     in unit order over the indices registered with AddSliceUnit (ascending, before readers start).
//     Index order matters: a free-for-all slot could go to a LATER slice while the sender still waits
//     for an EARLIER one whose reader then waits for the slot behind a full later-unit queue =>
//     deadlock. Grant order == unit order == sender order makes the holder always drainable. A producer
//     that FAILS while holding the slot exits WITHOUT releasing it: a release would admit a second
//     resident slice (a doomed extract) while the sender drains toward the error record; held, the
//     waiters stay blocked until Stop() wakes them to exit, keeping the one-resident bound on abort.
//   * Stop(): wakes every blocked producer (claim, full-queue wait, slice-slot wait) and makes all
//     producer calls return false, so no reader ever stays blocked after the sender finishes or
//     aborts FOR ANY REASON (socket write failure included). MarkFail() (a reader hit an error and
//     queued an error record) only stops NEW claims: readers already past Claim finish their units so
//     the sender can reach the error record in order, exactly like the N=1 reader stopping at it.
//
// Dependency-free (std:: only) so tools/test_ordered_unit_pipe.cc exercises claim order, queue bounds,
// slot exclusivity, error injection and shutdown under TSan/ASan with fake units -- no HDFS, no rocksdb.
#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>
#include <vector>

template <typename Rec>
class OrderedUnitPipe {
 public:
  // n_units  = total units (known upfront; the sender walks 0..n_units-1).
  // n_readers = producer count N: at most N units in flight (claimed, not yet fully consumed).
  // data_cap = per-unit bound on queued is_data records (the 64 MiB read segments).
  OrderedUnitPipe(size_t n_units, size_t n_readers, size_t data_cap)
      : n_units_(n_units), n_readers_(n_readers ? n_readers : 1), data_cap_(data_cap ? data_cap : 1),
        q_(n_units) {}

  // Register a slice unit index. Must be called before any reader runs, in ascending index order
  // (the server walks its `units` vector once); the slot is granted in exactly this order.
  void AddSliceUnit(size_t idx) { slice_order_.push_back(idx); }

  // ---- producer (reader) side -------------------------------------------------------------------
  // Claim the next unit index (strictly increasing across all readers). Blocks while n_readers units
  // are in flight. False => stopped, failed, or no units left: the reader exits.
  bool Claim(size_t* idx) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_claim_.wait(lk, [&] {
      return stop_ || fail_ || next_claim_ >= n_units_ || next_claim_ - done_ < n_readers_;
    });
    if (stop_ || fail_ || next_claim_ >= n_units_) return false;
    *idx = next_claim_++;
    return true;
  }

  // Push a record into unit idx's queue; is_data records block while the queue holds data_cap of
  // them. False => stopped (record dropped): the reader exits without touching anything else.
  bool Push(size_t idx, Rec&& r, bool is_data) {
    std::unique_lock<std::mutex> lk(mu_);
    if (is_data) cv_room_.wait(lk, [&] { return stop_ || q_[idx].ndata < data_cap_; });
    if (stop_) return false;
    if (is_data) q_[idx].ndata++;
    q_[idx].recs.emplace_back(std::move(r), is_data);
    lk.unlock();
    cv_pop_.notify_all();
    return true;
  }

  // A reader hit an error (and queued an error record): stop handing out NEW units. Units already
  // claimed keep going so the sender can reach the error record in unit order.
  void MarkFail() {
    { std::lock_guard<std::mutex> lk(mu_); fail_ = true; }
    cv_claim_.notify_all();
  }

  // Take the single slice slot for slice unit idx (blocks until every earlier slice unit released it
  // and the slot is free). False => stopped. Caller must Release exactly once per successful Acquire.
  bool AcquireSliceSlot(size_t idx) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_slot_.wait(lk, [&] {
      return stop_ || (!slot_held_ && !slice_order_.empty() && slice_order_.front() == idx);
    });
    if (stop_) return false;
    slice_order_.pop_front();
    slot_held_ = true;
    return true;
  }
  void ReleaseSliceSlot() {
    { std::lock_guard<std::mutex> lk(mu_); slot_held_ = false; }
    cv_slot_.notify_all();
  }

  // ---- consumer (sender) side -------------------------------------------------------------------
  // Pop the next record of unit idx (blocks until one arrives). False only after Stop() with the
  // queue empty -- the sender is the one who stops, so in the server this is a defensive branch.
  bool Pop(size_t idx, Rec* out) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_pop_.wait(lk, [&] { return stop_ || !q_[idx].recs.empty(); });
    if (q_[idx].recs.empty()) return false;
    *out = std::move(q_[idx].recs.front().first);
    const bool was_data = q_[idx].recs.front().second;
    q_[idx].recs.pop_front();
    if (was_data) q_[idx].ndata--;
    lk.unlock();
    if (was_data) cv_room_.notify_all();
    return true;
  }

  // The sender fully consumed a unit (its end/skip record): frees one claim slot.
  void FinishUnit() {
    { std::lock_guard<std::mutex> lk(mu_); done_++; }
    cv_claim_.notify_all();
  }

  // Sender finished or aborted (any reason): wake and fail every blocked producer call so all reader
  // threads can be joined. Idempotent.
  void Stop() {
    { std::lock_guard<std::mutex> lk(mu_); stop_ = true; }
    cv_claim_.notify_all();
    cv_room_.notify_all();
    cv_pop_.notify_all();
    cv_slot_.notify_all();
  }

 private:
  struct UnitQ {
    std::deque<std::pair<Rec, bool>> recs;  // (record, counts against data_cap)
    size_t ndata = 0;
  };
  const size_t n_units_, n_readers_, data_cap_;
  std::mutex mu_;
  std::condition_variable cv_claim_, cv_room_, cv_pop_, cv_slot_;
  std::vector<UnitQ> q_;
  std::deque<size_t> slice_order_;  // slice unit indices, ascending; front = next slot owner
  size_t next_claim_ = 0, done_ = 0;
  bool slot_held_ = false, stop_ = false, fail_ = false;
};
