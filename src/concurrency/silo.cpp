#include "deneva/concurrency/silo.hpp"
#include <cstring>
#include <algorithm>
#include <chrono>
#include <vector>

namespace deneva::concurrency {

namespace {

// Acquires a row's embedded spinlock by atomically setting bit 63 (kLockBit) of tid_word.
// If another writer currently holds the bit, yields to reduce bus contention and retries until
// compare_exchange_weak succeeds with acquire ordering (ensuring visibility of prior writes).
void lock_silo_row(RowHeaderSilo* header) {
    while (true) {
        uint64_t cur = header->tid_word.load(std::memory_order_relaxed);
        if (cur & RowHeaderSilo::kLockBit) {
            std::this_thread::yield();
            continue;
        }
        if (header->tid_word.compare_exchange_weak(
                cur,
                cur | RowHeaderSilo::kLockBit,
                std::memory_order_acquire,
                std::memory_order_relaxed)) {
            return;
        }
    }
}

// Deduplicates and sorts write-set rows by memory address so validate() acquires row
// spinlocks in a globally consistent order, preventing circular wait deadlocks.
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

// Starts the background epoch thread on construction and stops/joins it cleanly on destruction.
// Setting epoch_running_ = false under epoch_mutex_ and notifying epoch_cv_ wakes the sleeping
// thread immediately instead of waiting for the full 40ms epoch interval to expire.
SiloManager::SiloManager() {
    epoch_thread_ = std::thread(&SiloManager::epoch_loop, this);
}

SiloManager::~SiloManager() {
    {
        std::lock_guard<std::mutex> lock(epoch_mutex_);
        epoch_running_.store(false, std::memory_order_release);
    }
    epoch_cv_.notify_all();
    if (epoch_thread_.joinable()) {
        epoch_thread_.join();
    }
}

// Background loop that wakes every 40ms (or immediately on shutdown) and increments global_epoch_.
// Advancing epochs coarsely off the critical path lets commits build monotonically increasing
// TIDs without a contended global atomic counter per transaction.
void SiloManager::epoch_loop() {
    std::unique_lock<std::mutex> lock(epoch_mutex_);
    while (epoch_running_.load(std::memory_order_acquire)) {
        if (epoch_cv_.wait_for(lock, std::chrono::milliseconds(40), [this]() {
                return !epoch_running_.load(std::memory_order_acquire);
            })) {
            break;
        }
        global_epoch_.fetch_add(1, std::memory_order_release);
    }
}

storage::TxnStatus SiloManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeaderSilo*>(row->manager_header.get());

    // Lock-free optimistic read loop:
    // 1. Load tid_word (w1); if kLockBit is set, a writer is mid-commit so yield and retry.
    // 2. Read the row payload between acquire fences so the CPU/compiler cannot reorder the data
    //    access outside the two TID reads.
    // 3. Re-load tid_word (w2); if w1 == w2 and unlocked, no writer modified the row during our
    //    read, so we captured a consistent snapshot and record w1 in the read set.
    while (true) {
        uint64_t w1 = header->tid_word.load(std::memory_order_acquire);
        if (w1 & RowHeaderSilo::kLockBit) {
            std::this_thread::yield();
            continue;
        }

        std::atomic_thread_fence(std::memory_order_acquire);
        volatile char sample = (row->data && row->tuple_size > 0) ? row->data[0] : 0;
        (void)sample;
        std::atomic_thread_fence(std::memory_order_acquire);

        uint64_t w2 = header->tid_word.load(std::memory_order_acquire);
        if (w1 == w2 && !(w2 & RowHeaderSilo::kLockBit)) {
            // Log the row pointer and current TID at read time.
            txn->add_read(row, w1);
            return storage::TxnStatus::RUNNING;
        }
    }
}

storage::TxnStatus SiloManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    // Stage a private copy of the data for later validation and commit.
    txn->add_write(row, data, size);
    return storage::TxnStatus::RUNNING;
}

// Validates read TIDs and chooses a commit TID.
storage::TxnStatus SiloManager::validate(storage::TxnContext* txn) {
    // Loop through the write set, sort in address order, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Lock all rows in the write set to prevent concurrent modification during validation.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderSilo*>(row->manager_header.get());
        lock_silo_row(header);
    }

    // Loop through the read set, ensure its current TID matches its observed TID (and isn't locked by another writer),
    // aborting if it does not match; otherwise, keep track of the maximum TID observed.
    uint64_t max_tid = 0;
    for (const auto& access : txn->read_set()) {
        if (!access.row_ptr) continue;
        auto* header = static_cast<RowHeaderSilo*>(access.row_ptr->manager_header.get());
        uint64_t cur_word = header->tid_word.load(std::memory_order_acquire);
        bool is_written_by_us = std::binary_search(sorted_rows.begin(), sorted_rows.end(), access.row_ptr);

        // A row also in our write set is already locked by us (kLockBit set), so only abort on
        // kLockBit if this is a read-only row currently locked by a *different* committing writer.
        if (!is_written_by_us && (cur_word & RowHeaderSilo::kLockBit)) {
            return storage::TxnStatus::ABORTED;
        }

        // Mask off kLockBit to compare the pure (epoch | version) TID against our read snapshot.
        uint64_t cur_tid = cur_word & ~RowHeaderSilo::kLockBit;
        if (cur_tid != access.version) {
            return storage::TxnStatus::ABORTED;
        }
        max_tid = std::max(max_tid, cur_tid);
    }

    // Loop through the write set and keep track of the maximum TID for later commit timestamp selection.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderSilo*>(row->manager_header.get());
        uint64_t cur_tid = header->tid_word.load(std::memory_order_relaxed) & ~RowHeaderSilo::kLockBit;
        max_tid = std::max(max_tid, cur_tid);
    }

    // Choose a commit TID strictly greater than every observed read/write TID and at least the
    // current global epoch (packed into bits 62..32). Keeping bit 63 clear ensures storing
    // commit_tid in commit() atomically publishes the new version and releases the spinlock.
    uint64_t epoch_base = global_epoch_.load(std::memory_order_acquire) << 32;
    uint64_t commit_tid = std::max(max_tid + 1, epoch_base) & ~RowHeaderSilo::kLockBit;
    txn->set_commit_ts(commit_tid);

    return storage::TxnStatus::RUNNING;
}

void SiloManager::commit(storage::TxnContext* txn) {
    // Loop through the write set, sort, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);
    uint64_t commit_tid = txn->commit_ts();

    // Loop through the write set and copy the staged data into each row.
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr && access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }
    }


    // Publish commit_tid (which has kLockBit = 0) with release ordering so the new payload
    // becomes visible and the spinlock is released in a single atomic store.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderSilo*>(row->manager_header.get());
        header->tid_word.store(commit_tid, std::memory_order_release);
    }

    // Set status to COMMITTED.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

void SiloManager::abort(storage::TxnContext* txn) {
    // Loop through the write set, sort, and remove duplicates.
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Unlock all rows in the write set to allow concurrent access.
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderSilo*>(row->manager_header.get());
        uint64_t cur = header->tid_word.load(std::memory_order_relaxed);
        if (cur & RowHeaderSilo::kLockBit) {
            header->tid_word.store(cur & ~RowHeaderSilo::kLockBit, std::memory_order_release);
        }
    }

    // Set status to ABORTED.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
