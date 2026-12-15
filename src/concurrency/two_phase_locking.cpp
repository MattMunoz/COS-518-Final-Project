#include "deneva/concurrency/two_phase_locking.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>

namespace deneva::concurrency {

namespace {

// Shared reader locks and exclusive write locks are released and waiters notified.
void release_2pl_locks(storage::TxnContext* txn) {

    // Release any exclusive or shared lock held by this txn on a single row and wake waiters.
    auto release_lock = [&](storage::Row* row_ptr) {

        // Acquire the row's mutex latch to inspect and clear lock ownership safely.
        auto* header = static_cast<RowHeader2PL*>(row_ptr->manager_header.get());
        std::unique_lock<std::mutex> lock(header->latch);
        bool released = false;

        // If the row is exclusively locked by this transaction, clear ownership.
        if (header->is_locked && header->lock_owner == txn->txn_id()) {
            header->is_locked = false;
            header->lock_owner = 0;
            header->owner_timestamp = 0;
            released = true;
        }

        // Remove this transaction from the shared reader list if present.
        auto it = std::remove_if(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        });
        if (it != header->readers.end()) {
            header->readers.erase(it, header->readers.end());
            released = true;
        }

        // Notify all transactions waiting on this row
        if (released) {
            header->cv.notify_all();
        }
    };

    // Release locks for all rows in the write set and read set
    for (const auto& access : txn->write_set()) {
        release_lock(access.row_ptr);
    }
    for (const auto& access : txn->read_set()) {
        release_lock(access.row_ptr);
    }
}

} // namespace

// Acquires a read lock, waiting or aborting according to LockPolicy.
storage::TxnStatus TwoPhaseLockingManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeader2PL*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Ensure the row is not currently locked exclusively by another transaction.
    while (header->is_locked && header->lock_owner != txn->txn_id()) {

        // Check which lock policy is being used under 2-phase locking.
        // If it is NO_WAIT and the lock is already held, immediately abort.
        if (policy_ == LockPolicy::NO_WAIT) {
            return storage::TxnStatus::ABORTED;

        // If the lock is held and the policy is WAIT_DIE, check the timestamp of the current transaction.
        // If it is older than the transaction holding the lock, wait; otherwise, abort the transaction.
        } else if (txn->timestamp() < header->owner_timestamp) {
            auto wait_start = std::chrono::steady_clock::now();
            header->cv.wait(lock);
            auto wait_end = std::chrono::steady_clock::now();
            txn->add_blocking_ns(static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(wait_end - wait_start).count()));
        } else {
            return storage::TxnStatus::ABORTED;
        }
    }

    // If no exclusive lock is held, record this transaction in the shared readers list,
    // add the row to the read set, and return RUNNING.
    // The shared lock, not exclusive lock, notifies the readers that there have been no updates to the row, 
    // and since read will not modify the row, it is safe to allow multiple reads at the same time
    if (header->lock_owner != txn->txn_id()) {
        bool already_reader = std::any_of(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        });
        if (!already_reader) {
            header->readers.emplace_back(txn->txn_id(), txn->timestamp());
        }
    }

    txn->add_read(row);
    return storage::TxnStatus::RUNNING;
}

// Acquires a write lock, then stages the payload for commit.
storage::TxnStatus TwoPhaseLockingManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    auto* header = static_cast<RowHeader2PL*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Check if any lock is being held by the row, either exclusive or shared
    auto has_other_holders = [&]() {
        // if the lock is held return
        if (header->is_locked && header->lock_owner != txn->txn_id()) {
            return true;
        }
        return std::any_of(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first != txn->txn_id();
        });
    };

    // Ensure the lock is not being held by another transaction; 
    // if it is, check the policy under 2-phase locking.
    while (has_other_holders()) {

        // If the lock is taken and the policy is NO_WAIT, abort immediately.
        if (policy_ == LockPolicy::NO_WAIT) {
            return storage::TxnStatus::ABORTED;
        }


        // Otherwise, check if the current transaction is older than the oldest running transaction holding the lock;
        // if it is, wait; otherwise, abort the transaction.
        uint64_t oldest_holder_ts = std::numeric_limits<uint64_t>::max();
        if (header->is_locked && header->lock_owner != txn->txn_id()) {
            oldest_holder_ts = std::min(oldest_holder_ts, header->owner_timestamp);
        }
        for (const auto& r : header->readers) {
            if (r.first != txn->txn_id()) {
                oldest_holder_ts = std::min(oldest_holder_ts, r.second);
            }
        }

        if (txn->timestamp() < oldest_holder_ts) {
            auto wait_start = std::chrono::steady_clock::now();
            header->cv.wait(lock);
            auto wait_end = std::chrono::steady_clock::now();
            txn->add_blocking_ns(static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(wait_end - wait_start).count()));
        } else {
            return storage::TxnStatus::ABORTED;
        }
    }

    // Lock upgrade: remove any shared read lock this transaction already held on this row
    // (e.g., from the read half of a Read-Modify-Write) before claiming the exclusive write lock.
    header->readers.erase(
        std::remove_if(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        }),
        header->readers.end()
    );

    // If the lock is free, take the lock, set the transaction ID and timestamp to that of the current transaction,
    // and add the row to the write set before returning RUNNING.
    header->is_locked = true;
    header->lock_owner = txn->txn_id();
    header->owner_timestamp = txn->timestamp();

    txn->add_write(row, data, size);
    return storage::TxnStatus::RUNNING;
}

// Strict 2PL acquires all read/write locks eagerly during execution, so no commit-time
// validation check is needed — reaching validate() guarantees serializability.
storage::TxnStatus TwoPhaseLockingManager::validate(storage::TxnContext* txn) {
    (void)txn;
    return storage::TxnStatus::RUNNING;
}

// Applies staged writes, releases all transaction locks, and marks committed.
void TwoPhaseLockingManager::commit(storage::TxnContext* txn) {
    // Apply all staged writes to the rows.
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr && access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }
    }

    // Release all locks held by the transaction across the write and read sets.
    release_2pl_locks(txn);

    // Set the status to COMMITTED after all rows in the read and write sets have committed and released their locks.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

// Releases all transaction locks without applying staged writes.
void TwoPhaseLockingManager::abort(storage::TxnContext* txn) {
    // Release all locks held by the transaction across the write and read sets.
    release_2pl_locks(txn);

    // Set the status to ABORTED after all rows in the read and write sets have released their locks.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
