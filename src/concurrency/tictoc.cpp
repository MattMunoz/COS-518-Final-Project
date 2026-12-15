#include "deneva/concurrency/tictoc.hpp"
#include <cstring>
#include <algorithm>
#include <thread>
#include <vector>

namespace deneva::concurrency {

namespace {

// Seqlock helpers built on lock_seq: even values mean unlocked, odd values mean locked by a writer.
// - try_lock_tictoc: fails immediately if lock_seq is odd; otherwise CAS-increments it to odd
//   (acquire) so it can be used non-blockingly during rts extension without risking deadlock.
// - lock_tictoc: spins/yields on try_lock_tictoc until exclusive ownership is acquired.
// - unlock_tictoc: increments lock_seq from odd to the next even number (release) so optimistic
//   readers detect that a modification occurred while they were reading.
bool try_lock_tictoc(RowHeaderTicToc* header) {
    uint64_t seq = header->lock_seq.load(std::memory_order_relaxed);
    if (seq & 1ULL) return false;
    return header->lock_seq.compare_exchange_strong(
        seq,
        seq + 1ULL,
        std::memory_order_acquire,
        std::memory_order_relaxed);
}

void lock_tictoc(RowHeaderTicToc* header) {
    while (!try_lock_tictoc(header)) {
        std::this_thread::yield();
    }
}

void unlock_tictoc(RowHeaderTicToc* header) {
    // Advance sequence from odd (locked) to even (unlocked).
    header->lock_seq.fetch_add(1ULL, std::memory_order_release);
}

// Deduplicates and sorts write-set rows by address so validate() locks rows in canonical order.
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

// Lock-free seqlock read: samples lock_seq (s1), yields if odd (writer active), reads (wts, rts)
// and tuple data, then re-checks lock_seq (s2). When s1 == s2, no writer modified the row mid-read,
// guaranteeing a consistent (wts, rts) snapshot to record in the read set.
storage::TxnStatus TicTocManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeaderTicToc*>(row->manager_header.get());

    while (true) {
        uint64_t s1 = header->lock_seq.load(std::memory_order_acquire);
        if (s1 & 1ULL) {
            std::this_thread::yield();
            continue;
        }

        uint64_t cur_wts = header->wts.load(std::memory_order_acquire);
        uint64_t cur_rts = header->rts.load(std::memory_order_acquire);
        volatile char sample = (row->data && row->tuple_size > 0) ? row->data[0] : 0;
        (void)sample;
        std::atomic_thread_fence(std::memory_order_acquire);

        uint64_t s2 = header->lock_seq.load(std::memory_order_acquire);
        if (s1 == s2) {
            txn->add_read(row, cur_wts, cur_rts);
            return storage::TxnStatus::RUNNING;
        }
    }
}

storage::TxnStatus TicTocManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    // Record the write in the write set with its staged payload.
    txn->add_write(row, data, size);
    return storage::TxnStatus::RUNNING;
}

// Assigns a local validation timestamp and validates/extends read timestamp ranges.
storage::TxnStatus TicTocManager::validate(storage::TxnContext* txn) {
    // Loop through the write set, sort in address order, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Loop through the sorted list of write rows and lock each row to prevent concurrent modification during validation.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderTicToc*>(row->manager_header.get());
        lock_tictoc(header);
    }

    // Compute a valid local commit_ts without any centralized timestamp allocator:
    // - Must be >= read.wts for every read row so we serialize at or after every version we read.
    // - Must be >= write.rts + 1 for every written row (already locked above) so our new version
    //   serializes strictly after every transaction whose read depended on the previous version.
    uint64_t commit_ts = 0;
    for (const auto& access : txn->read_set()) {
        commit_ts = std::max(commit_ts, access.version);
    }
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderTicToc*>(row->manager_header.get());
        commit_ts = std::max(commit_ts, header->rts.load(std::memory_order_acquire) + uint64_t{1});
    }

    // Validate every row in the read set so that each observed version is valid at commit_ts:
    // 1. Read-Modify-Write rows (is_written_by_us): we already hold the write lock, so just verify
    //    wts still equals the version observed at read time (no intervening writer committed).
    // 2. Lock-free fast path: if wts matches, the row is unlocked, cur_rts >= commit_ts (validity
    //    interval already covers commit_ts), and lock_seq didn't change, validation succeeds with
    //    zero lock writes.
    // 3. Lease extension path: if cur_rts < commit_ts, extend rts to commit_ts so future writers
    //    won't overwrite the version at a timestamp <= commit_ts. Uses non-blocking try_lock_tictoc
    //    (aborting if contended) to prevent deadlocks with other transactions holding write locks.
    for (const auto& access : txn->read_set()) {
        if (!access.row_ptr) continue;
        auto* header = static_cast<RowHeaderTicToc*>(access.row_ptr->manager_header.get());
        bool is_written_by_us = std::binary_search(sorted_rows.begin(), sorted_rows.end(), access.row_ptr);

        if (is_written_by_us) {
            if (header->wts.load(std::memory_order_relaxed) != access.version) {
                return storage::TxnStatus::ABORTED;
            }
            continue;
        }

        uint64_t s1 = header->lock_seq.load(std::memory_order_acquire);
        uint64_t cur_wts = header->wts.load(std::memory_order_acquire);
        uint64_t cur_rts = header->rts.load(std::memory_order_acquire);
        if (cur_wts != access.version) {
            return storage::TxnStatus::ABORTED;
        }
        if (!(s1 & 1ULL) && cur_rts >= commit_ts && header->lock_seq.load(std::memory_order_acquire) == s1) {
            continue;
        }

        if (!try_lock_tictoc(header)) {
            return storage::TxnStatus::ABORTED;
        }
        cur_wts = header->wts.load(std::memory_order_relaxed);
        cur_rts = header->rts.load(std::memory_order_relaxed);
        if (cur_wts != access.version) {
            unlock_tictoc(header);
            return storage::TxnStatus::ABORTED;
        }
        if (cur_rts < commit_ts) {
            header->rts.store(commit_ts, std::memory_order_release);
        }
        unlock_tictoc(header);
    }

    // Validation was successful; save commit_ts and return RUNNING so the transaction can commit.
    txn->set_commit_ts(commit_ts);
    return storage::TxnStatus::RUNNING;
}

// Applies staged payloads and publishes the final commit timestamp.
void TicTocManager::commit(storage::TxnContext* txn) {
    // Loop through the write set, sort in address order, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);
    uint64_t commit_ts = txn->commit_ts();

    // If there is a row pointer and data to copy, copy that data into the row.
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr && access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }
    }

    // Loop through the sorted list of write rows, update the row's write and read timestamps to commit_ts,
    // and then unlock the row to allow concurrent access.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderTicToc*>(row->manager_header.get());
        header->wts.store(commit_ts, std::memory_order_release);
        header->rts.store(commit_ts, std::memory_order_release);
        unlock_tictoc(header);
    }

    // Set status to COMMITTED.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

// Releases write-row latches without applying staged writes.
void TicTocManager::abort(storage::TxnContext* txn) {

    // Loop through the write set, sort in address order, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Loop through the sorted list of write rows and unlock each row to allow concurrent access.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderTicToc*>(row->manager_header.get());
        if (header->lock_seq.load(std::memory_order_relaxed) & 1ULL) {
            unlock_tictoc(header);
        }
    }

    // Set status to ABORTED.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
