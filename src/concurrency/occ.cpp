#include "deneva/concurrency/occ.hpp"
#include <cstring>
#include <algorithm>
#include <vector>

namespace deneva::concurrency {

// Records the row's current write timestamp for later OCC validation.
storage::TxnStatus OCCManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeaderOCC*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Record the row and its current write timestamp in the read set for later commit-time validation.
    txn->add_read(row, header->wts);

    // set to running
    return storage::TxnStatus::RUNNING;
}

// Stages a private payload copy for later commit without acquiring row locks yet.
storage::TxnStatus OCCManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    // Buffer the write locally in the transaction's write set; latches are deferred until validate().
    txn->add_write(row, data, size);

    // set to running
    return storage::TxnStatus::RUNNING;
}

// Aborts if any row read has since changed.
storage::TxnStatus OCCManager::validate(storage::TxnContext* txn) {

    // obtain the write set and sort in address order to avoid deadlocks
    const auto& write_set = txn->write_set();
    std::vector<storage::Row*> sorted_rows;
    sorted_rows.reserve(write_set.size());

    // Collect all non-null row pointers from the write set so we can sort and deduplicate them.
    for (const auto& access : write_set) {
        if (access.row_ptr) sorted_rows.push_back(access.row_ptr);
    }

    // Sort write-set rows by memory address and remove duplicates so concurrent validators
    // always lock rows in the same global order (preventing circular-wait deadlocks).
    std::sort(sorted_rows.begin(), sorted_rows.end());
    sorted_rows.erase(std::unique(sorted_rows.begin(), sorted_rows.end()), sorted_rows.end());

    // Acquire per-row latches for the entire write set; these stay held until commit() or abort().
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderOCC*>(row->manager_header.get());
        header->latch.lock();
    }

    // Validate the read set: check that every row we read still has the exact same write timestamp
    // observed during execution (no concurrent transaction committed an update to it in between).
    for (const auto& access : txn->read_set()) {
        if (!access.row_ptr) continue;
        auto* header = static_cast<RowHeaderOCC*>(access.row_ptr->manager_header.get());

        // If the write timestamp changed, abort (caller invokes abort() to release write-set latches).
        if (header->wts != access.version) {
            return storage::TxnStatus::ABORTED;
        }
    }

    // Validation succeeded: keep write-set latches held until commit() applies writes and unlocks them.
    return storage::TxnStatus::RUNNING;
}

// Applies writes and increments write timestamps, then releases latches.
void OCCManager::commit(storage::TxnContext* txn) {

     // obtain the write set and sort in address order to avoid deadlocks
    std::vector<storage::Row*> sorted_rows;
    sorted_rows.reserve(txn->write_set().size());

    // Loop through staged writes and copy each valid payload into the locked row.
    for (const auto& access : txn->write_set()) {

        // Copy staged bytes into the row buffer and track the row for unlocking below.
        if (access.row_ptr) {
            if (access.local_data && access.data_size > 0) {
                std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
            }

            // add the row to the sorted rows for later unlocking
            sorted_rows.push_back(access.row_ptr);
        }
    }

    // sort the rows by memory address and remove non-unique rows
    std::sort(sorted_rows.begin(), sorted_rows.end());
    sorted_rows.erase(std::unique(sorted_rows.begin(), sorted_rows.end()), sorted_rows.end());

    // Advance each written row's write timestamp (invalidating stale readers) and release its latch.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderOCC*>(row->manager_header.get());
        header->wts++;
        header->latch.unlock();
    }

    // Mark the transaction committed.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

// Releases write-row latches without applying staged writes.
void OCCManager::abort(storage::TxnContext* txn) {
    std::vector<storage::Row*> sorted_rows;
    sorted_rows.reserve(txn->write_set().size());

    // Collect every unique row locked during validate() so we can release its latch.
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr) sorted_rows.push_back(access.row_ptr);
    }

    // Sort by memory address and deduplicate so each held latch is unlocked exactly once.
    std::sort(sorted_rows.begin(), sorted_rows.end());
    sorted_rows.erase(std::unique(sorted_rows.begin(), sorted_rows.end()), sorted_rows.end());

    // Unlock every write-set row latch.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderOCC*>(row->manager_header.get());
        header->latch.unlock();
    }

    // Mark the transaction aborted.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
