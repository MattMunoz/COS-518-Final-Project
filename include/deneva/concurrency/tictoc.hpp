#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <atomic>
#include <cstdint>

namespace deneva::concurrency {

// Per-row seqlock + [wts, rts] validity interval for decentralized TicToc validation.
// A row's current tuple value is logically valid at every timestamp t in [wts, rts].
struct RowHeaderTicToc : public storage::RowHeader {
    // Bit 0 indicates active writer lock (odd = locked, even = unlocked); upper bits count
    // lock/unlock transitions so optimistic readers can detect concurrent writes without locking.
    std::atomic<uint64_t> lock_seq{0};
    // Write timestamp: commit_ts of the transaction that wrote the current version.
    std::atomic<uint64_t> wts{0};
    // Read timestamp: upper bound of the current version's validity window (extended by readers).
    std::atomic<uint64_t> rts{0};
};

// TicToc-style decentralized timestamp-range concurrency manager.
class TicTocManager : public TxnManager {
public:
    TicTocManager() = default;

    // Attach TicToc metadata to a row.
    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeaderTicToc>();
    }

    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;
};

} // namespace deneva::concurrency
