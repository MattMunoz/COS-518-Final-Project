#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <utility>
#include <vector>

namespace deneva::concurrency {

// Policy regimes that Polyjuice can switch between at runtime based on workload contention:
// - OPTIMISTIC_OCC:  All accesses run optimistically (lock-free version checks, deferred writes).
//                    Lowest overhead when contention is low.
// - HYBRID_ADAPTIVE: Decides per row using conflict_count vs. hot_threshold_ — cold rows run
//                    optimistically while hot/contended rows use Wait-Die pessimistic locking.
// - PESSIMISTIC_2PL: All accesses eagerly acquire Wait-Die shared/exclusive locks during execution.
//                    Avoids wasted optimistic work when contention is uniformly high.
enum class PolyjuiceMode : uint8_t {
    OPTIMISTIC_OCC = 0,
    HYBRID_ADAPTIVE = 1,
    PESSIMISTIC_2PL = 2
};

// Unified hybrid row header combining optimistic and pessimistic metadata under one latch.
// Polyjuice cannot simply swap OCC and 2PL header types at runtime because mode_ can change
// while transactions are mid-flight, and HYBRID_ADAPTIVE runs both policies concurrently on
// different rows. Keeping version, Wait-Die lock state, and conflict_count together guarantees
// cross-mode safety (e.g., an optimistic reader detects an active pessimistic writer and vice versa).
struct RowHeaderPolyjuice : public storage::RowHeader {
    std::mutex latch;
    std::condition_variable cv;
    // Monotonic commit counter checked by optimistic readers during validation.
    uint64_t version{0};
    // Exclusive Wait-Die write-lock state (used by pessimistic writes and at validate time).
    bool write_locked{false};
    uint64_t lock_owner{0};
    uint64_t owner_ts{0};
    // Active pessimistic shared readers stored as (txn_id, timestamp) pairs.
    std::vector<std::pair<uint64_t, uint64_t>> readers;
    // Per-row contention heat score (incremented on conflicts, decayed on clean commits).
    std::atomic<uint32_t> conflict_count{0};
};

// Adaptive hybrid concurrency manager inspired by Polyjuice.
class PolyjuiceManager : public TxnManager {
public:
    static constexpr uint64_t kAdaptWindowTxns = 256;

    PolyjuiceManager()
        : last_window_time_(std::chrono::steady_clock::now()) {}

    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeaderPolyjuice>();
    }

    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;

    PolyjuiceMode current_mode() const { return mode_.load(std::memory_order_relaxed); }

private:
    void record_outcome(bool success);
    bool should_lock_pessimistically(const RowHeaderPolyjuice* header) const;

    // Active global policy and per-row hotness threshold (used in HYBRID_ADAPTIVE mode).
    std::atomic<PolyjuiceMode> mode_{PolyjuiceMode::OPTIMISTIC_OCC};
    std::atomic<uint32_t> hot_threshold_{4};
    // Completion counters accumulated over the current kAdaptWindowTxns feedback window.
    std::atomic<uint64_t> window_committed_{0};
    std::atomic<uint64_t> window_aborted_{0};

    // Guards periodic throughput evaluation and policy transitions.
    std::mutex adapt_mutex_;
    std::chrono::steady_clock::time_point last_window_time_;
    // Exponential moving average of committed txns/sec observed for each PolyjuiceMode index.
    double mode_throughput_[3]{0.0, 0.0, 0.0};
    uint64_t window_count_{0};
};

} // namespace deneva::concurrency
