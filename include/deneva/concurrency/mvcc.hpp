#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <mutex>
#include <vector>

namespace deneva::concurrency {

// One committed tuple version in an MVCC (Multi-Version Timestamp Ordering) version chain.
struct RowVersion {
    // Write timestamp of the transaction that created this version.
    uint64_t wts{0};
    // Highest read timestamp of any transaction that has read this version.
    uint64_t rts{0};
    // Snapshot of the row's payload bytes at wts.
    std::vector<char> data;
};

// Per-row multi-version chain (ordered oldest-to-newest by wts) protected by a latch.
struct RowHeaderMVCC : public storage::RowHeader {
    std::mutex latch;
    std::vector<RowVersion> versions;
};

class MVCCManager : public TxnManager {
public:
    // Caps version-chain growth by pruning the oldest version once a row exceeds 32 versions.
    static constexpr size_t kMaxVersionsPerRow = 32;

    MVCCManager() = default;

    void init_row(storage::Row* row) override {
        auto header = std::make_unique<RowHeaderMVCC>();
        RowVersion initial;
        initial.wts = 0;
        initial.rts = 0;
        if (row->data && row->tuple_size > 0) {
            initial.data.assign(row->data.get(), row->data.get() + row->tuple_size);
        }
        header->versions.push_back(std::move(initial));
        row->manager_header = std::move(header);
    }

    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;
};

} // namespace deneva::concurrency
