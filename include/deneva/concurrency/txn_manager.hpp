#pragma once

#include "deneva/storage/row.hpp"
#include "deneva/storage/txn_context.hpp"

namespace deneva::concurrency {

// Common interface implemented by every concurrency-control protocol.
// Typical transaction lifecycle:
//   1. Execution:  access_read() / access_write() on each row touched by the transaction.
//                  (Pessimistic protocols acquire locks here; optimistic ones record metadata.)
//   2. Validation: validate() checks serializability / acquires commit locks if deferred.
//   3. Completion: commit() installs staged writes and releases locks, OR abort() discards
//                  staged writes and releases any locks acquired so far.
class TxnManager {
public:
    virtual ~TxnManager() = default;

    // Attaches algorithm-specific metadata to a database row.
    virtual void init_row(storage::Row* row) = 0;

    // Records or processes a read access.
    virtual storage::TxnStatus access_read(storage::TxnContext* txn, storage::Row* row) = 0;

    // Records or processes a write access.
    virtual storage::TxnStatus access_write(storage::TxnContext* txn, storage::Row* row, const char* data = nullptr, uint32_t size = 0) = 0;

    // Validates the transaction before commit.
    virtual storage::TxnStatus validate(storage::TxnContext* txn) = 0;

    // Commits the transaction by applying staged writes and releasing locks.
    virtual void commit(storage::TxnContext* txn) = 0;

    // Aborts the transaction by discarding staged changes and releasing locks.
    virtual void abort(storage::TxnContext* txn) = 0;
};

} // namespace deneva::concurrency
