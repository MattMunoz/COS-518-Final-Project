#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <mutex>
#include <condition_variable>
#include <deque>
#include <utility>
#include <vector>
#include <atomic>

namespace deneva::concurrency {

// One FIFO lock request, with admission state for deterministic scheduling.
struct LockRequest {
    uint64_t txn_id{0};
    bool is_write{false};
    bool granted{false};
};

// Per-row lock queue metadata for the Calvin-style manager.
struct RowHeaderCALVIN : public storage::RowHeader {
    std::mutex latch;
    std::condition_variable cv;
    std::deque<LockRequest> lock_queue;
};

// Concurrency manager that records accesses and serializes them with deterministic row lock queues.
class CalvinManager : public TxnManager {
public:
    CalvinManager() = default;

    // Attach Calvin lock-queue metadata to a row.
    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeaderCALVIN>();
    }

    // Transaction lifecycle and access operations.
    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;

    // Enqueues and, when compatible, grants a row lock (non-blocking).
    bool lock_row(storage::TxnContext* txn, storage::Row* row, bool is_write);

    // Blocks until this transaction's queued lock request on `row` is granted.
    void wait_row(storage::TxnContext* txn, storage::Row* row);

    // Enqueues deduplicated lock requests for a pre-declared transaction batch entry.
    void enqueue_txn_locks(storage::TxnContext* txn, const std::vector<std::pair<storage::Row*, bool>>& row_ops);

    // Waits until all pre-enqueued lock requests for `txn` are granted.
    void acquire_enqueued_locks(storage::TxnContext* txn, const std::vector<std::pair<storage::Row*, bool>>& row_ops);

    // Removes a transaction's requests and promotes the next compatible request(s).
    void unlock_row(storage::TxnContext* txn, storage::Row* row);

private:
    std::atomic<uint64_t> global_seq_{0};
};

} // namespace deneva::concurrency
