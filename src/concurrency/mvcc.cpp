#include "deneva/concurrency/mvcc.hpp"
#include <cstring>
#include <algorithm>
#include <vector>

namespace deneva::concurrency {

namespace {

// Collects unique write-set rows sorted by address so validate() acquires latches deadlock-free.
std::vector<storage::Row*> sorted_unique_write_rows(const storage::TxnContext* txn) {
    std::vector<storage::Row*> sorted_rows;
    sorted_rows.reserve(txn->write_set().size());
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr) sorted_rows.push_back(access.row_ptr);
    }
    std::sort(sorted_rows.begin(), sorted_rows.end());
    sorted_rows.erase(std::unique(sorted_rows.begin(), sorted_rows.end()), sorted_rows.end());
    return sorted_rows;
}

} // namespace

// Updates the row read timestamp and records the read in the transaction.
storage::TxnStatus MVCCManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeaderMVCC*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Defensive fallback: seed an initial version at wts=0 if the version chain is empty.
    if (header->versions.empty()) {
        RowVersion initial;

        if (row->data && row->tuple_size > 0) {
            initial.data.assign(row->data.get(), row->data.get() + row->tuple_size);
        }
        header->versions.push_back(std::move(initial));
    }

    // Walk backwards (newest to oldest) to find the latest committed version with wts <= txn->timestamp(),
    // giving this transaction a consistent historical snapshot without blocking writers.
    RowVersion* visible = &header->versions.front();
    for (auto it = header->versions.rbegin(); it != header->versions.rend(); ++it) {
        if (it->wts <= txn->timestamp()) {
            visible = &(*it);
            break;
        }
    }

    // If the selected version's read timestamp is less than the one for the current transaction,
    // set the version's read timestamp to that of the current transaction.
    if (visible->rts < txn->timestamp()) {
        visible->rts = txn->timestamp();
    }

    // Add the row (and observed version wts) to the read set for the current transaction and return RUNNING.
    txn->add_read(row, visible->wts);
    return storage::TxnStatus::RUNNING;
}

// Stages a private payload copy for later commit.
storage::TxnStatus MVCCManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {

    // Add the write to the write set for later timestamp validation at commit.
    txn->add_write(row, data, size);
    return storage::TxnStatus::RUNNING;
}

// Aborts if the transaction timestamp predates a newer read or write.
storage::TxnStatus MVCCManager::validate(storage::TxnContext* txn) {
    // Obtain the write set, sort by memory address to avoid deadlocks, and remove non-unique rows.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Loop through the sorted rows and lock them for validation.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderMVCC*>(row->manager_header.get());
        header->latch.lock();
    }


    // Enforce MVTO (Multi-Version Timestamp Ordering) write rules on each row's latest version:
    // - txn->timestamp() < latest.rts: a younger txn already read the latest version, so installing
    //   an older write now would invalidate what that younger reader should have observed -> abort.
    // - txn->timestamp() < latest.wts: a younger txn already wrote a newer version -> abort to
    //   preserve strict timestamp write ordering.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderMVCC*>(row->manager_header.get());
        if (!header->versions.empty()) {
            const auto& latest = header->versions.back();
            if (txn->timestamp() < latest.rts || txn->timestamp() < latest.wts) {
                return storage::TxnStatus::ABORTED;
            }
        }
    }

    // If there are no errors, leave the rows locked and return RUNNING.
    return storage::TxnStatus::RUNNING;
}

// Applies staged writes and advances per-row timestamps before releasing latches.
void MVCCManager::commit(storage::TxnContext* txn) {
    // Obtain the write set, sort in address order to avoid deadlocks, and remove non-unique rows.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Loop through transactions in the write set and apply the staged writes when valid local data exists.
    for (const auto& access : txn->write_set()) {
        if (!access.row_ptr) continue;
        auto* header = static_cast<RowHeaderMVCC*>(access.row_ptr->manager_header.get());

        if (access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }

        // If this txn already appended a version with its timestamp (e.g., multiple writes to the
        // same row within one txn), update it in place; otherwise append a new version and prune
        // the oldest entry if the chain exceeds kMaxVersionsPerRow.
        if (!header->versions.empty() && header->versions.back().wts == txn->timestamp()) {
            auto& ver = header->versions.back();
            if (access.local_data && access.data_size > 0) {
                ver.data.assign(access.local_data.get(), access.local_data.get() + access.data_size);
            }
        } else {
            RowVersion next_ver;
            next_ver.wts = txn->timestamp();
            next_ver.rts = txn->timestamp();
            if (access.local_data && access.data_size > 0) {
                next_ver.data.assign(access.local_data.get(), access.local_data.get() + access.data_size);
            } else if (access.row_ptr->data && access.row_ptr->tuple_size > 0) {
                next_ver.data.assign(
                    access.row_ptr->data.get(),
                    access.row_ptr->data.get() + access.row_ptr->tuple_size
                );
            }
            header->versions.push_back(std::move(next_ver));
            if (header->versions.size() > kMaxVersionsPerRow) {
                header->versions.erase(header->versions.begin());
            }
        }
    }

    // Unlock all sorted write-set rows after publishing their new versions.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderMVCC*>(row->manager_header.get());
        header->latch.unlock();
    }

    // Set the transaction status to COMMITTED after all rows have been updated and unlocked.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

// Releases validation latches without applying staged writes.
void MVCCManager::abort(storage::TxnContext* txn) {
    // Obtain the write set, sort in address order to avoid deadlocks, and remove non-unique rows.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Loop through the sorted rows and unlock them.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderMVCC*>(row->manager_header.get());
        header->latch.unlock();
    }

    // Set the transaction status to ABORTED after all rows have been unlocked.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
