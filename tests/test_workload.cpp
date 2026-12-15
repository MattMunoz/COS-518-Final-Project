#include <gtest/gtest.h>
#include "deneva/storage/table.hpp"
#include "deneva/concurrency/two_phase_locking.hpp"
#include "deneva/workload/ycsb_generator.hpp"

namespace deneva::workload {

// Test YCSB request generation and execution against 2PL
TEST(WorkloadTest, YCSBExecution) {
    storage::Table table("ycsb_table", 64);
    concurrency::TwoPhaseLockingManager cc_manager;

    // Populate table records
    for (uint64_t i = 0; i < 100; ++i) {
        storage::Row* row = table.insert_row(i);
        cc_manager.init_row(row);
    }

    // Generate YCSB transactions with 50% read ratio & theta=0.5
    YCSBGenerator generator(100, 0.5, 0.5);
    auto requests = generator.generate_txn(10);
    EXPECT_EQ(requests.size(), 10);

    // Execute single transaction
    storage::TxnContext txn(1, 1000);
    storage::TxnStatus status = execute_ycsb_txn(&cc_manager, &table, &txn, requests);
    EXPECT_TRUE(status == storage::TxnStatus::COMMITTED || status == storage::TxnStatus::ABORTED);
}

} // namespace deneva::workload
