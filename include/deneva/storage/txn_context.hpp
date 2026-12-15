#pragma once

#include "deneva/storage/row.hpp"
#include <vector>
#include <memory>
#include <cstring>
#include <cstdint>

namespace deneva::storage {

// Lifecycle state of a transaction.
enum class TxnStatus {
    RUNNING,
    COMMITTED,
    ABORTED
};

// Whether an access records a read or a write.
enum class AccessType {
    READ,
    WRITE
};

// One row access recorded by a transaction.
struct Access {
    // The row accessed by this transaction.
    Row* row_ptr{nullptr};
    // A private copy of data for write accesses.
    std::unique_ptr<char[]> local_data{nullptr};
    uint32_t data_size{0};
    // Row version (or wts) observed at access time.
    uint64_t version{0};
    // Row read timestamp (rts) observed at access time (used by TicToc).
    uint64_t rts{0};
    // Whether this access holds a pessimistic lock (used by hybrid/Polyjuice).
    bool locked{false};
    AccessType type{AccessType::READ};
};

// Per-transaction metadata and the rows it reads or writes.
class TxnContext {
public:
    TxnContext(uint64_t txn_id, uint64_t timestamp)
        : txn_id_(txn_id), timestamp_(timestamp), status_(TxnStatus::RUNNING) {}

    uint64_t txn_id() const { return txn_id_; }
    uint64_t timestamp() const { return timestamp_; }

    uint64_t commit_ts() const { return commit_ts_; }
    void set_commit_ts(uint64_t commit_ts) { commit_ts_ = commit_ts; }

    // Accumulated nanoseconds spent blocked waiting for locks or spinlocks.
    uint64_t blocking_ns() const { return blocking_ns_; }
    void add_blocking_ns(uint64_t ns) { blocking_ns_ += ns; }

    TxnStatus status() const { return status_; }
    void set_status(TxnStatus status) { status_ = status; }

    // Record a read and, when supplied, the version/rts observed.
    void add_read(Row* row, uint64_t version = 0, uint64_t rts = 0, bool locked = false) {
        read_set_.push_back(Access{row, nullptr, 0, version, rts, locked, AccessType::READ});
    }

    // Record a write, copying the payload so it remains transaction-local.
    void add_write(Row* row, const char* data = nullptr, uint32_t size = 0,
                   uint64_t version = 0, uint64_t rts = 0, bool locked = false) {
        Access access;
        access.row_ptr = row;
        access.data_size = size;
        access.version = version;
        access.rts = rts;
        access.locked = locked;
        access.type = AccessType::WRITE;
        if (data && size > 0) {
            access.local_data = std::make_unique<char[]>(size);
            std::memcpy(access.local_data.get(), data, size);
        }
        write_set_.push_back(std::move(access));
    }

    const std::vector<Access>& read_set() const { return read_set_; }
    std::vector<Access>& read_set() { return read_set_; }
    const std::vector<Access>& write_set() const { return write_set_; }
    std::vector<Access>& write_set() { return write_set_; }

private:
    uint64_t txn_id_;
    uint64_t timestamp_;
    uint64_t commit_ts_{0};
    uint64_t blocking_ns_{0};
    TxnStatus status_;
    std::vector<Access> read_set_;
    std::vector<Access> write_set_;
};

} // namespace deneva::storage
