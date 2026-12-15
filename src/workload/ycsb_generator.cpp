#include "deneva/workload/ycsb_generator.hpp"
#include <cmath>
#include <algorithm>

namespace deneva::workload {

// Computes the Zipfian normalization sum over the record range.
double YCSBGenerator::calculate_zeta(uint64_t n, double theta) {
    double sum = 0.0;
    // theta=0 behaves uniformly; higher values increase low-key frequency.
    for (uint64_t i = 1; i <= n; ++i) {
        sum += 1.0 / std::pow(static_cast<double>(i), theta);
    }
    return sum;
}

// Precomputes Zipfian constants and seeds the generator deterministically.
YCSBGenerator::YCSBGenerator(uint64_t num_records, double theta, double read_ratio, uint64_t seed)
    : num_records_(num_records), theta_(theta), read_ratio_(read_ratio), rng_(seed) {
    zeta_n_ = calculate_zeta(num_records_, theta_);
    double zeta_2 = calculate_zeta(2, theta_);
    eta_ = (1.0 - std::pow(2.0 / static_cast<double>(num_records_), 1.0 - theta_)) / (1.0 - zeta_2 / zeta_n_);
}

// Samples the next key; theta=0 uses a uniform distribution.
uint64_t YCSBGenerator::next_key() {
    // Uniform mode avoids the skew transformation entirely.
    if (theta_ == 0.0) {
        std::uniform_int_distribution<uint64_t> uniform_dist(0, num_records_ - 1);
        return uniform_dist(rng_);
    }

    // Map a uniform sample through the inverse Zipfian distribution.
    double u = dist_0_1_(rng_);
    double uz = u * zeta_n_;

    if (uz < 1.0) return 0;
    if (uz < 1.0 + std::pow(0.5, theta_)) return 1;

    // Clamp the transformed key into the valid record range.
    uint64_t key = static_cast<uint64_t>(static_cast<double>(num_records_) * std::pow(eta_ * u - eta_ + 1.0, 1.0 / (1.0 - theta_)));
    return std::min(key, num_records_ - 1);
}

// Generates a transaction by independently sampling each operation.
std::vector<YCSBRequest> YCSBGenerator::generate_txn(uint32_t req_per_txn) {
    std::vector<YCSBRequest> reqs;
    reqs.reserve(req_per_txn);

    // Independently choose a key and operation type for each request.
    for (uint32_t i = 0; i < req_per_txn; ++i) {
        YCSBRequest req;
        req.key = next_key();
        req.type = (dist_0_1_(rng_) < read_ratio_) ? storage::AccessType::READ : storage::AccessType::WRITE;
        reqs.push_back(req);
    }

    return reqs;
}

// Executes one YCSB transaction through the selected concurrency manager.
storage::TxnStatus execute_ycsb_txn(
    concurrency::TxnManager* cc_manager,
    storage::Table* table,
    storage::TxnContext* txn,
    const std::vector<YCSBRequest>& requests
) {
    // Apply each request to its table row.
    for (const auto& req : requests) {
        // Missing rows are skipped; YCSB in this implementation does not insert them.
        storage::Row* row = table->get_row(req.key);
        if (!row) continue;

        storage::TxnStatus status = storage::TxnStatus::RUNNING;
        // Dispatch reads and writes to the configured concurrency algorithm.
        if (req.type == storage::AccessType::READ) {
            status = cc_manager->access_read(txn, row);
        } else {
            // Writes use a fixed payload because YCSB requests carry no value data.
            const char dummy_data[] = "ycsb_update_payload";
            status = cc_manager->access_write(txn, row, dummy_data, sizeof(dummy_data));
        }

        // Access-time conflicts abort immediately instead of reaching validation.
        if (status == storage::TxnStatus::ABORTED) {
            cc_manager->abort(txn);
            return storage::TxnStatus::ABORTED;
        }
    }

    // Validation is the final check before staged writes become visible.
    storage::TxnStatus val_status = cc_manager->validate(txn);
    if (val_status == storage::TxnStatus::ABORTED) {
        cc_manager->abort(txn);
        return storage::TxnStatus::ABORTED;
    }

    cc_manager->commit(txn);
    return storage::TxnStatus::COMMITTED;
}

} // namespace deneva::workload
