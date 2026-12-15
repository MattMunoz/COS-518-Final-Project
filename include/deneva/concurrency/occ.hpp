#pragma once

#include "deneva/concurrency/txn_manager.hpp"
#include <mutex>

namespace deneva::concurrency {

// Per-row write timestamp used to detect OCC read conflicts.
struct RowHeaderOCC : public storage::RowHeader {
    std::mutex latch;
    uint64_t wts{0};
};

class OCCManager : public TxnManager {
public:
    OCCManager() = default;

    void init_row(storage::Row* row) override {
        row->manager_header = std::make_unique<RowHeaderOCC>();
    }

    storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) override;
    storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) override;
    storage::TxnStatus validate(storage::TxnContext* txn) override;
    void commit(storage::TxnContext* txn) override;
    void abort(storage::TxnContext* txn) override;
};

} // namespace deneva::concurrency
