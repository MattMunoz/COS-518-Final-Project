#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>
#include <algorithm>

namespace deneva::concurrency {

// Per-row 64-bit TID word: bit 63 is the lock bit, bits 62..32 epoch, bits 31..0 version.
struct RowHeaderSilo : public storage::RowHeader {
    static constexpr uint64_t kLockBit = (1ULL << 63);
    std::atomic<uint64_t> tid_word{0};
};

// Silo-style optimistic concurrency manager with lock-free reads and epoch tracking.
class SiloManager : public TxnManager {
public:
    SiloManager();
    ~SiloManager();

    // Attach Silo metadata to a row.
    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeaderSilo>();
    }

    // Transaction lifecycle and access operations.
    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;

    // Returns the epoch used to derive commit timestamps.
    uint64_t current_epoch() const { return global_epoch_.load(std::memory_order_relaxed); }

private:
    // Coarse-grained global epoch counter (incremented every 40ms) packed into commit TIDs.
    std::atomic<uint64_t> global_epoch_{1};
    // Shutdown flag and synchronization primitives for waking/joining the epoch thread cleanly.
    std::atomic<bool> epoch_running_{true};
    std::mutex epoch_mutex_;
    std::condition_variable epoch_cv_;
    std::thread epoch_thread_;

    // Background loop that periodically advances global_epoch_.
    void epoch_loop();
};

} // namespace deneva::concurrency
