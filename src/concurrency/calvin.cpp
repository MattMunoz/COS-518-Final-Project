#include "deneva/concurrency/calvin.hpp"
#include <cstring>
#include <algorithm>
#include <chrono>
#include <unordered_map>

namespace deneva::concurrency {

// Calvin records reads without immediate row locking at access time.
storage::TxnStatus CalvinManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    // Add the read to the read set and return RUNNING.
    txn->add_read(row);
    return storage::TxnStatus::RUNNING;
}

// Calvin stages writes locally until commit.
storage::TxnStatus CalvinManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    // Add the write to the write set and return RUNNING.
    txn->add_write(row, data, size);
    return storage::TxnStatus::RUNNING;
}

// Queues a lock request and grants it when compatible with the queue head.
bool CalvinManager::lock_row(storage::TxnContext* txn, storage::Row* row, bool is_write) {
    if (!row) return true;
    // Acquire the row latch.
    auto* header = static_cast<RowHeaderCALVIN*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // If this transaction already has an entry in the row's lock queue (e.g., an RMW upgrading
    // an earlier read to a write), promote it to a write request; it remains granted only if it
    // is the sole granted holder at the very front of the queue.
    for (auto& existing : header->lock_queue) {
        if (existing.txn_id == txn->txn_id()) {
            if (is_write && !existing.is_write) {
                existing.is_write = true;
                existing.granted = (&existing == &header->lock_queue.front()) &&
                                   (header->lock_queue.size() == 1 || !header->lock_queue[1].granted);
            }
            return existing.granted;
        }
    }

    // FIFO admission rule: a write lock is granted only if the queue is empty; a read lock can
    // also share the row immediately if every entry already in the queue is a granted read
    // (never jumping ahead of a queued writer, preserving deterministic serial order).
    bool can_grant = header->lock_queue.empty();

    if (!can_grant && !is_write) {
        can_grant = std::all_of(header->lock_queue.begin(), header->lock_queue.end(), [](const LockRequest& req) {
            return !req.is_write && req.granted;
        });
    }

    // Add the request to the queue and return whether it was granted.
    header->lock_queue.push_back(LockRequest{txn->txn_id(), is_write, can_grant});
    return can_grant;
}

// Wait on the row condition variable until this transaction's lock request is granted.
void CalvinManager::wait_row(storage::TxnContext* txn, storage::Row* row) {
    if (!row) return;
    auto* header = static_cast<RowHeaderCALVIN*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Record wait start time to measure CC Blocking latency (Fig. 8).
    auto wait_start = std::chrono::steady_clock::now();

    // Sleep until this transaction's queued lock request reaches granted=true (or is absent).
    header->cv.wait(lock, [&]() {
        for (const auto& req : header->lock_queue) {
            if (req.txn_id == txn->txn_id()) {
                return req.granted;
            }
        }
        return true;
    });

    // Stop timer and accumulate blocking duration on the transaction context.
    auto wait_end = std::chrono::steady_clock::now();
    txn->add_blocking_ns(static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(wait_end - wait_start).count()));
}

// Enqueues all pre-declared row locks for a transaction in canonical row-address order.
// Called single-threaded by the Calvin sequencer in strict txn_id order so every row's FIFO
// lock queue matches the global serial schedule (making deadlocks structurally impossible).
void CalvinManager::enqueue_txn_locks(storage::TxnContext* txn, const std::vector<std::pair<storage::Row*, bool>>& row_ops) {

    // Sort by row pointer address, placing WRITE (true) before READ (false) on ties so that
    // deduplicating below keeps a single exclusive write lock whenever a row is both read and written.
    std::vector<std::pair<storage::Row*, bool>> deduped = row_ops;
    std::sort(deduped.begin(), deduped.end(), [](const auto& a, const auto& b) {
        if (a.first != b.first) return a.first < b.first;
        return a.second > b.second; // WRITE (true) before READ (false)
    });

    // Enqueue one lock request per unique row (skipping duplicate accesses to the same row).
    storage::Row* prev = nullptr;
    for (const auto& op : deduped) {
        if (!op.first || op.first == prev) continue;
        prev = op.first;
        lock_row(txn, op.first, op.second);
    }
}

// Blocks the worker thread until all pre-enqueued row locks for this transaction are granted.
void CalvinManager::acquire_enqueued_locks(storage::TxnContext* txn, const std::vector<std::pair<storage::Row*, bool>>& row_ops) {
    std::vector<storage::Row*> rows;

    // Collect, sort by row address, and deduplicate all rows in this transaction's lock plan.
    rows.reserve(row_ops.size());
    for (const auto& op : row_ops) {
        if (op.first) rows.push_back(op.first);
    }
    std::sort(rows.begin(), rows.end());
    rows.erase(std::unique(rows.begin(), rows.end()), rows.end());

    // Wait on each row's condition variable until our FIFO queue entry is promoted to granted.
    for (auto* row : rows) {
        wait_row(txn, row);
    }
}

// Releases this transaction's queued requests and promotes the queue head.
void CalvinManager::unlock_row(storage::TxnContext* txn, storage::Row* row) {
    if (!row) return;
    auto* header = static_cast<RowHeaderCALVIN*>(row->manager_header.get());
    std::unique_lock<std::mutex> lock(header->latch);

    // Loop through the lock queue and remove requests that match the transaction ID.
    auto& q = header->lock_queue;
    size_t before = q.size();
    q.erase(std::remove_if(q.begin(), q.end(), [&](const LockRequest& req) {
        return req.txn_id == txn->txn_id();
    }), q.end());

    // Promote the next compatible head-of-queue request(s) and wake waiting workers:
    // if the new head is a writer, grant only that writer; if it is a reader, grant the entire
    // contiguous prefix of readers up to the first waiting writer so readers run concurrently.
    if (q.size() != before && !q.empty()) {
        if (q.front().is_write) {
            q.front().granted = true;
        } else {
            for (auto& req : q) {
                if (req.is_write) break;
                req.granted = true;
            }
        }
        header->cv.notify_all();
    }
}

// Calvin performs validation as part of its deterministic scheduling; no extra check is needed.
storage::TxnStatus CalvinManager::validate(storage::TxnContext* txn) {
    (void)txn;
    return storage::TxnStatus::RUNNING;
}

// Applies staged payloads, then releases read and write locks.
void CalvinManager::commit(storage::TxnContext* txn) {
    // Loop through the write set and copy the local data to the row if there is valid payload.
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr && access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }
    }

    // Release the write and read locks.
    for (const auto& access : txn->write_set()) {
        unlock_row(txn, access.row_ptr);
    }
    for (const auto& access : txn->read_set()) {
        unlock_row(txn, access.row_ptr);
    }

    // Set the transaction status to COMMITTED.
    txn->set_status(storage::TxnStatus::COMMITTED);
}

// Discards staged writes and releases every acquired row lock.
void CalvinManager::abort(storage::TxnContext* txn) {
    // Release the write and read locks.
    for (const auto& access : txn->write_set()) {
        unlock_row(txn, access.row_ptr);
    }
    for (const auto& access : txn->read_set()) {
        unlock_row(txn, access.row_ptr);
    }

    // Set the transaction status to ABORTED.
    txn->set_status(storage::TxnStatus::ABORTED);
}

} // namespace deneva::concurrency
