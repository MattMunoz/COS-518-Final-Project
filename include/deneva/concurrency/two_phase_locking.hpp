#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <mutex>
#include <condition_variable>
#include <cstdint>
#include <utility>
#include <vector>

namespace deneva::concurrency {

// Deadlock-prevention policy controlling whether a conflicting lock request waits or aborts:
// - NO_WAIT:  Abort immediately on any lock conflict (zero blocking, impossible to deadlock).
// - WAIT_DIE: Older transactions (smaller timestamp) wait for younger holders; younger
//             transactions abort ("die") when colliding with an older holder.
enum class LockPolicy {
    NO_WAIT,
    WAIT_DIE
};

// Per-row 2PL lock table entry supporting multiple concurrent shared readers or one exclusive writer.
struct RowHeader2PL : public storage::RowHeader {
    std::mutex latch;
    std::condition_variable cv;
    // Exclusive lock owner (0 when no writer holds the row) and its timestamp for Wait-Die ordering.
    uint64_t lock_owner{0};
    uint64_t owner_timestamp{0};
    bool is_locked{false};
    // Active shared read-lock holders stored as (txn_id, timestamp) pairs.
    std::vector<std::pair<uint64_t, uint64_t>> readers;
};

class TwoPhaseLockingManager : public TxnManager {
public:
    explicit TwoPhaseLockingManager(LockPolicy policy = LockPolicy::NO_WAIT) : policy_(policy) {}

    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeader2PL>();
    }

    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;

private:
    LockPolicy policy_;
};

} // namespace deneva::concurrency
