#include "deneva/concurrency/polyjuice.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <vector>

namespace deneva::concurrency {

namespace {

// Collects unique write-set rows in canonical memory-address order so multi-row latch
// acquisition in validate() follows a global order and cannot deadlock.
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

// Deduplicates every row touched by this transaction (reads and writes) in address order,
// then releases any exclusive write lock or shared reader entry owned by this transaction
// and wakes any blocked Wait-Die waiters on that row.
void release_polyjuice_locks(storage::TxnContext* txn) {
    std::vector<storage::Row*> all_rows;
    all_rows.reserve(txn->write_set().size() + txn->read_set().size());
    for (const auto& access : txn->write_set()) {
        if (access.row_ptr) all_rows.push_back(access.row_ptr);
    }
    for (const auto& access : txn->read_set()) {
        if (access.row_ptr) all_rows.push_back(access.row_ptr);
    }
    std::sort(all_rows.begin(), all_rows.end());
    all_rows.erase(std::unique(all_rows.begin(), all_rows.end()), all_rows.end());

    for (auto* row : all_rows) {
        auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
        std::unique_lock<std::mutex> lock(header->latch);
        bool released = false;

        if (header->write_locked && header->lock_owner == txn->txn_id()) {
            header->write_locked = false;
            header->lock_owner = 0;
            header->owner_ts = 0;
            released = true;
        }

        auto it = std::remove_if(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        });
        if (it != header->readers.end()) {
            header->readers.erase(it, header->readers.end());
            released = true;
        }

        if (released) {
            header->cv.notify_all();
        }
    }
}

// Increments a row's contention heat counter (capped at 64 so hot rows quickly cross
// hot_threshold_ without overflowing or taking too long to cool back down).
void bump_conflict(RowHeaderPolyjuice* header) {
    uint32_t cur = header->conflict_count.load(std::memory_order_relaxed);
    if (cur < 64) {
        header->conflict_count.fetch_add(1, std::memory_order_relaxed);
    }
}

} // namespace

// Decides whether an access to this row should acquire a pessimistic Wait-Die lock or run
// optimistically: always pessimistic in PESSIMISTIC_2PL, always optimistic in OPTIMISTIC_OCC,
// and pessimistic only for hot rows (conflict_count >= hot_threshold_) in HYBRID_ADAPTIVE.
bool PolyjuiceManager::should_lock_pessimistically(const RowHeaderPolyjuice* header) const {
    PolyjuiceMode mode = mode_.load(std::memory_order_relaxed);
    if (mode == PolyjuiceMode::PESSIMISTIC_2PL) return true;
    if (mode == PolyjuiceMode::OPTIMISTIC_OCC) return false;
    return header->conflict_count.load(std::memory_order_relaxed) >= hot_threshold_.load(std::memory_order_relaxed);
}

// Executes a read under either the optimistic or pessimistic path:
// - Optimistic: checks that no other transaction currently write-locks the row (aborting and
//   bumping conflict heat if one does), then snapshots header->version with locked=false for
//   commit-time validation.
// - Pessimistic: acquires a Wait-Die shared lock (older txns block on cv while tracking wait
//   time; younger txns abort), registers in header->readers unless we already own the write
//   lock, and marks locked=true so validate() skips re-checking this read.
storage::TxnStatus PolyjuiceManager::access_read(storage::TxnContext* txn, storage::Row* row) {
    auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
    bool pessimistic = should_lock_pessimistically(header);

    std::unique_lock<std::mutex> lock(header->latch);

    if (!pessimistic) {
        if (header->write_locked && header->lock_owner != txn->txn_id()) {
            bump_conflict(header);
            return storage::TxnStatus::ABORTED;
        }
        txn->add_read(row, header->version, 0, /*locked=*/false);
        return storage::TxnStatus::RUNNING;
    }

    // Pessimistic Wait-Die shared lock.
    while (header->write_locked && header->lock_owner != txn->txn_id()) {
        if (txn->timestamp() < header->owner_ts) {
            auto wait_start = std::chrono::steady_clock::now();
            header->cv.wait(lock);
            auto wait_end = std::chrono::steady_clock::now();
            txn->add_blocking_ns(static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(wait_end - wait_start).count()));
        } else {
            bump_conflict(header);
            return storage::TxnStatus::ABORTED;
        }
    }

    if (header->lock_owner != txn->txn_id()) {
        bool already_reader = std::any_of(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        });
        if (!already_reader) {
            header->readers.emplace_back(txn->txn_id(), txn->timestamp());
        }
    }

    txn->add_read(row, header->version, 0, /*locked=*/true);
    return storage::TxnStatus::RUNNING;
}

// Executes a write under either the optimistic or pessimistic path:
// - Optimistic: stages a private local copy of the payload (locked=false) without taking a
//   row lock yet; exclusive lock acquisition is deferred until validate().
// - Pessimistic: eagerly acquires a Wait-Die exclusive lock under header->latch. If another
//   writer or shared reader holds the row, compares this txn's timestamp against the oldest
//   conflicting holder (older waits on cv; younger aborts and bumps conflict_count). Once
//   clear, upgrades any own shared reader entry to an exclusive write lock and stages the write.
storage::TxnStatus PolyjuiceManager::access_write(storage::TxnContext* txn, storage::Row* row, const char* data, uint32_t size) {
    auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
    bool pessimistic = should_lock_pessimistically(header);

    if (!pessimistic) {
        txn->add_write(row, data, size, 0, 0, /*locked=*/false);
        return storage::TxnStatus::RUNNING;
    }

    std::unique_lock<std::mutex> lock(header->latch);
    auto has_other_holders = [&]() {
        if (header->write_locked && header->lock_owner != txn->txn_id()) {
            return true;
        }
        return std::any_of(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first != txn->txn_id();
        });
    };

    while (has_other_holders()) {
        uint64_t oldest_holder_ts = std::numeric_limits<uint64_t>::max();
        if (header->write_locked && header->lock_owner != txn->txn_id()) {
            oldest_holder_ts = std::min(oldest_holder_ts, header->owner_ts);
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
            bump_conflict(header);
            return storage::TxnStatus::ABORTED;
        }
    }

    header->readers.erase(
        std::remove_if(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first == txn->txn_id();
        }),
        header->readers.end()
    );
    header->write_locked = true;
    header->lock_owner = txn->txn_id();
    header->owner_ts = txn->timestamp();

    txn->add_write(row, data, size, 0, 0, /*locked=*/true);
    return storage::TxnStatus::RUNNING;
}

// Validates the transaction in two phases before commit:
// 1. Acquire mutex latches for all unique write-set rows in address order and claim their
//    logical exclusive write locks using a no-wait check (if any other txn holds a write or
//    read lock, bump conflict_count and abort). Using no-wait here prevents deadlocks that
//    could arise if this txn already holds pessimistic locks while waiting on another writer.
//    Mutex latches are released right after claiming logical locks (keeping locks logical).
// 2. Verify every optimistic (non-locked) read still sees the exact version observed during
//    execution and is not write-locked by another txn; pessimistic reads already hold locks.
storage::TxnStatus PolyjuiceManager::validate(storage::TxnContext* txn) {
    auto sorted_rows = sorted_unique_write_rows(txn);

    // Acquire per-row latches in address order, claim logical write locks (no-wait to prevent deadlocks).
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
        header->latch.lock();
    }

    bool lock_conflict = false;
    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
        bool other_writer = header->write_locked && header->lock_owner != txn->txn_id();
        bool other_reader = std::any_of(header->readers.begin(), header->readers.end(), [&](const auto& r) {
            return r.first != txn->txn_id();
        });
        if (other_writer || other_reader) {
            bump_conflict(header);
            lock_conflict = true;
            break;
        }
        header->readers.erase(
            std::remove_if(header->readers.begin(), header->readers.end(), [&](const auto& r) {
                return r.first == txn->txn_id();
            }),
            header->readers.end()
        );
        header->write_locked = true;
        header->lock_owner = txn->txn_id();
        header->owner_ts = txn->timestamp();
    }

    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
        header->latch.unlock();
    }

    if (lock_conflict) {
        return storage::TxnStatus::ABORTED;
    }

    // Validate optimistic (non-locked) reads against current row version and lock state.
    for (const auto& access : txn->read_set()) {
        if (!access.row_ptr || access.locked) continue;
        auto* header = static_cast<RowHeaderPolyjuice*>(access.row_ptr->manager_header.get());
        std::unique_lock<std::mutex> lock(header->latch);
        if ((header->write_locked && header->lock_owner != txn->txn_id()) ||
            header->version != access.version) {
            bump_conflict(header);
            return storage::TxnStatus::ABORTED;
        }
    }

    return storage::TxnStatus::RUNNING;
}

// Applies all staged writes (safe because every written row holds an exclusive logical lock),
// increments each written row's version to invalidate concurrent optimistic readers, decays
// per-row conflict_count by 1 so cooled rows can return to optimistic reads, releases all
// held read/write locks, marks the transaction COMMITTED, and reports success to the adaptive loop.
void PolyjuiceManager::commit(storage::TxnContext* txn) {
    auto sorted_rows = sorted_unique_write_rows(txn);

    for (const auto& access : txn->write_set()) {
        if (access.row_ptr && access.local_data && access.data_size > 0) {
            std::memcpy(access.row_ptr->data.get(), access.local_data.get(), access.data_size);
        }
    }

    for (auto* row : sorted_rows) {
        auto* header = static_cast<RowHeaderPolyjuice*>(row->manager_header.get());
        std::unique_lock<std::mutex> lock(header->latch);
        header->version++;
        // Decay hotness slowly on clean commits.
        uint32_t cnt = header->conflict_count.load(std::memory_order_relaxed);
        if (cnt > 0) {
            header->conflict_count.store(cnt - 1, std::memory_order_relaxed);
        }
    }

    release_polyjuice_locks(txn);
    txn->set_status(storage::TxnStatus::COMMITTED);
    record_outcome(true);
}

// Discards staged writes, releases any locks acquired so far, and reports the abort for adaptation.
void PolyjuiceManager::abort(storage::TxnContext* txn) {
    release_polyjuice_locks(txn);
    txn->set_status(storage::TxnStatus::ABORTED);
    record_outcome(false);
}

// Periodic throughput/abort-rate feedback loop that steers Polyjuice across its 3 policies:
// - Counts commits and aborts atomically; once kAdaptWindowTxns completions occur, one thread
//   acquires adapt_mutex_ via try_to_lock (non-blocking) and resets the window counters.
// - Computes window throughput (commits/sec) and abort rate, blending throughput into an
//   exponential moving average (0.6 new + 0.4 old) for the currently active policy.
// - During warmup windows (w == 1, 2), escalates from OPTIMISTIC_OCC -> HYBRID_ADAPTIVE ->
//   PESSIMISTIC_2PL when abort rates exceed 15% / 30% so higher-contention regimes get sampled.
// - Every 16th window rotates to the next policy to detect workload shifts; on all other
//   windows, exploits whichever policy has the highest measured EMA throughput.
void PolyjuiceManager::record_outcome(bool success) {
    if (success) {
        window_committed_.fetch_add(1, std::memory_order_relaxed);
    } else {
        window_aborted_.fetch_add(1, std::memory_order_relaxed);
    }

    uint64_t total = window_committed_.load(std::memory_order_relaxed) +
                     window_aborted_.load(std::memory_order_relaxed);
    if (total < kAdaptWindowTxns) return;

    std::unique_lock<std::mutex> lock(adapt_mutex_, std::try_to_lock);
    if (!lock.owns_lock()) return;

    uint64_t committed = window_committed_.exchange(0, std::memory_order_relaxed);
    uint64_t aborted = window_aborted_.exchange(0, std::memory_order_relaxed);
    uint64_t window_total = committed + aborted;
    if (window_total == 0) return;

    auto now = std::chrono::steady_clock::now();
    double elapsed_sec = std::chrono::duration<double>(now - last_window_time_).count();
    last_window_time_ = now;

    double throughput = elapsed_sec > 0.0 ? static_cast<double>(committed) / elapsed_sec : 0.0;
    double abort_rate = static_cast<double>(aborted) / static_cast<double>(window_total);
    uint8_t cur_idx = static_cast<uint8_t>(mode_.load(std::memory_order_relaxed));

    // Exponential moving average of throughput for the active policy.
    if (mode_throughput_[cur_idx] == 0.0) {
        mode_throughput_[cur_idx] = throughput;
    } else {
        mode_throughput_[cur_idx] = 0.6 * throughput + 0.4 * mode_throughput_[cur_idx];
    }

    uint64_t w = ++window_count_;
    PolyjuiceMode next_mode = static_cast<PolyjuiceMode>(cur_idx);

    // Warmup/explore all 3 policies across early windows, then pick the highest-throughput policy
    // with periodic re-exploration every 16 windows.
    if (w == 1 && abort_rate > 0.15) {
        next_mode = PolyjuiceMode::HYBRID_ADAPTIVE;
        hot_threshold_.store(4, std::memory_order_relaxed);
    } else if (w == 2 && mode_throughput_[1] > 0.0 && abort_rate > 0.30) {
        next_mode = PolyjuiceMode::PESSIMISTIC_2PL;
    } else if (w % 16 == 0) {
        // Explore an adjacent policy to adapt to workload phase shifts.
        next_mode = static_cast<PolyjuiceMode>((cur_idx + 1) % 3);
    } else {
        // Exploit the policy with the best observed throughput among tried policies.
        uint8_t best_idx = cur_idx;
        for (uint8_t i = 0; i < 3; ++i) {
            if (mode_throughput_[i] > mode_throughput_[best_idx]) {
                best_idx = i;
            }
        }
        next_mode = static_cast<PolyjuiceMode>(best_idx);
    }

    mode_.store(next_mode, std::memory_order_relaxed);
}

} // namespace deneva::concurrency
