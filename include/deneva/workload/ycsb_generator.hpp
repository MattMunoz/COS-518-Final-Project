#pragma once

#include "deneva/storage/table.hpp"
#include "deneva/storage/txn_context.hpp"
#include "deneva/concurrency/txn_manager.hpp"
#include <random>
#include <vector>
#include <cstdint>

namespace deneva::workload {

// One YCSB read or write request.
struct YCSBRequest {
    storage::AccessType type;
    uint64_t key;
};

// Generates repeatable skewed YCSB transactions.
class YCSBGenerator {
public:
    // Configures record count, Zipf skew, read proportion, and optional RNG seed.
    YCSBGenerator(uint64_t num_records, double theta, double read_ratio, uint64_t seed = 1337);

    // Builds a transaction containing the requested operation count.
    std::vector<YCSBRequest> generate_txn(uint32_t req_per_txn);

    // Samples the next primary key from the configured distribution.
    uint64_t next_key();

private:
    uint64_t num_records_{0};
    double theta_{0.0};
    double read_ratio_{0.0};
    
    std::mt19937_64 rng_;
    std::uniform_real_distribution<double> dist_0_1_{0.0, 1.0};
    
    // Cached Zipfian distribution parameters.
    double zeta_n_{0.0};
    double eta_{0.0};

    // Computes the normalized harmonic sum used to initialize Zipf skew.
    double calculate_zeta(uint64_t n, double theta);
};

// Executes generated requests through the selected concurrency-control algorithm.
storage::TxnStatus execute_ycsb_txn(
    concurrency::TxnManager* cc_manager,
    storage::Table* table,
    storage::TxnContext* txn,
    const std::vector<YCSBRequest>& requests
);

} // namespace deneva::workload
