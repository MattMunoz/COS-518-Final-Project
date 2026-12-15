#include <gtest/gtest.h>
#include "deneva/concurrency/two_phase_locking.hpp"
#include "deneva/concurrency/occ.hpp"
#include "deneva/concurrency/mvcc.hpp"
#include "deneva/concurrency/calvin.hpp"
#include "deneva/concurrency/silo.hpp"
#include "deneva/concurrency/tictoc.hpp"
#include "deneva/concurrency/polyjuice.hpp"
#include "deneva/storage/row.hpp"
#include "deneva/storage/txn_context.hpp"

namespace deneva::concurrency {

// // [2PL No-Wait policy test]
TEST(ConcurrencyTest, TwoPhaseLockingNoWait) {
    TwoPhaseLockingManager cc_manager(LockPolicy::NO_WAIT);

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn1(101, 1);
    storage::TxnContext txn2(102, 2);

    EXPECT_EQ(cc_manager.access_write(&txn1, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&txn2, &row), storage::TxnStatus::ABORTED);

    cc_manager.commit(&txn1);
    EXPECT_EQ(txn1.status(), storage::TxnStatus::COMMITTED);
}

// // [2PL Wait-Die policy test]
TEST(ConcurrencyTest, TwoPhaseLockingWaitDie) {
    TwoPhaseLockingManager cc_manager(LockPolicy::WAIT_DIE);

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn_old(101, 1);
    storage::TxnContext txn_young(102, 2);

    EXPECT_EQ(cc_manager.access_write(&txn_old, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&txn_young, &row), storage::TxnStatus::ABORTED);

    cc_manager.abort(&txn_young);
    cc_manager.commit(&txn_old);
    EXPECT_EQ(txn_old.status(), storage::TxnStatus::COMMITTED);
}

// // [OCC validation & payload writeback test]
TEST(ConcurrencyTest, OptimisticConcurrencyControl) {
    OCCManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn(101, 1);

    std::string data = "occ_payload";
    EXPECT_EQ(cc_manager.access_write(&txn, &row, data.c_str(), data.size()), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&txn), storage::TxnStatus::RUNNING);

    cc_manager.commit(&txn);
    EXPECT_EQ(txn.status(), storage::TxnStatus::COMMITTED);
    EXPECT_EQ(std::string(row.data.get()), data);
}

// // [MVCC multi-version visibility test]
TEST(ConcurrencyTest, MultiVersionConcurrencyControl) {
    MVCCManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn_write(101, 2);
    std::string data = "mvcc_v1";
    EXPECT_EQ(cc_manager.access_write(&txn_write, &row, data.c_str(), data.size()), storage::TxnStatus::RUNNING);
    cc_manager.commit(&txn_write);

    storage::TxnContext txn_read(102, 3);
    EXPECT_EQ(cc_manager.access_read(&txn_read, &row), storage::TxnStatus::RUNNING);
    cc_manager.commit(&txn_read);

    EXPECT_EQ(std::string(row.data.get()), data);
}

// // [CALVIN deterministic lock queue test]
TEST(ConcurrencyTest, CalvinDeterministicLocking) {
    CalvinManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn1(101, 1);
    storage::TxnContext txn2(102, 2);

    EXPECT_TRUE(cc_manager.lock_row(&txn1, &row, true));
    EXPECT_FALSE(cc_manager.lock_row(&txn2, &row, true));

    std::string data = "calvin_payload";
    EXPECT_EQ(cc_manager.access_write(&txn1, &row, data.c_str(), data.size()), storage::TxnStatus::RUNNING);
    cc_manager.commit(&txn1);

    EXPECT_EQ(std::string(row.data.get()), data);
}

// // [Silo epoch-based commit test]
TEST(ConcurrencyTest, SiloEpochCommit) {
    SiloManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn(101, 1);
    std::string data = "silo_payload";

    EXPECT_EQ(cc_manager.access_write(&txn, &row, data.c_str(), data.size()), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&txn), storage::TxnStatus::RUNNING);

    cc_manager.commit(&txn);
    EXPECT_EQ(txn.status(), storage::TxnStatus::COMMITTED);
    EXPECT_EQ(std::string(row.data.get()), data);
}

// // [TicToc dynamic timestamp validation test]
TEST(ConcurrencyTest, TicTocDynamicTimestamping) {
    TicTocManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext txn(101, 1);
    std::string data = "tictoc_payload";

    EXPECT_EQ(cc_manager.access_read(&txn, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&txn, &row, data.c_str(), data.size()), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&txn), storage::TxnStatus::RUNNING);

    cc_manager.commit(&txn);
    EXPECT_EQ(txn.status(), storage::TxnStatus::COMMITTED);
    EXPECT_EQ(std::string(row.data.get()), data);
}

// Shared read locks in 2PL allow concurrent readers while blocking writers.
TEST(ConcurrencyTest, TwoPhaseLockingSharedReads) {
    TwoPhaseLockingManager cc_manager(LockPolicy::NO_WAIT);

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext r1(101, 1);
    storage::TxnContext r2(102, 2);
    storage::TxnContext w1(103, 3);

    EXPECT_EQ(cc_manager.access_read(&r1, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_read(&r2, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&w1, &row), storage::TxnStatus::ABORTED);
    cc_manager.abort(&w1);

    cc_manager.commit(&r1);
    cc_manager.commit(&r2);

    storage::TxnContext w2(104, 4);
    EXPECT_EQ(cc_manager.access_write(&w2, &row), storage::TxnStatus::RUNNING);
    cc_manager.commit(&w2);
}

// MVCC allows older readers to read prior committed versions while rejecting late writes.
TEST(ConcurrencyTest, MVCCVersionChainAndWriteConflict) {
    MVCCManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext t_write_v10(101, 10);
    std::string v10 = "mvcc_ts10";
    EXPECT_EQ(cc_manager.access_write(&t_write_v10, &row, v10.c_str(), v10.size() + 1), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&t_write_v10), storage::TxnStatus::RUNNING);
    cc_manager.commit(&t_write_v10);

    // Older reader at ts=5 reads version 0 (< 10) without aborting.
    storage::TxnContext t_read_old(102, 5);
    EXPECT_EQ(cc_manager.access_read(&t_read_old, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(t_read_old.read_set()[0].version, 0ULL);
    cc_manager.commit(&t_read_old);

    // Writer at ts=8 is older than latest wts=10 and must abort on validation.
    storage::TxnContext t_write_late(103, 8);
    EXPECT_EQ(cc_manager.access_write(&t_write_late, &row, "stale", 6), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&t_write_late), storage::TxnStatus::ABORTED);
    cc_manager.abort(&t_write_late);
}

// Silo detects concurrent modification of a read row before validation.
TEST(ConcurrencyTest, SiloConflictDetection) {
    SiloManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext t1(101, 1);
    storage::TxnContext t2(102, 2);

    EXPECT_EQ(cc_manager.access_read(&t1, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&t2, &row, "t2_val", 7), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&t2), storage::TxnStatus::RUNNING);
    cc_manager.commit(&t2);

    // t1 read before t2 committed, so t1 validation must abort.
    EXPECT_EQ(cc_manager.validate(&t1), storage::TxnStatus::ABORTED);
    cc_manager.abort(&t1);
}

// TicToc detects stale reads after a concurrent commit and computes commit_ts locally.
TEST(ConcurrencyTest, TicTocConflictDetection) {
    TicTocManager cc_manager;

    storage::Row row_r(1, 64);
    storage::Row row_w(2, 64);
    cc_manager.init_row(&row_r);
    cc_manager.init_row(&row_w);

    storage::TxnContext t1(101, 1);
    EXPECT_EQ(cc_manager.access_read(&t1, &row_r), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&t1, &row_w, "w_val", 6), storage::TxnStatus::RUNNING);

    // Concurrent transaction updates row_r and commits.
    storage::TxnContext t2(102, 2);
    EXPECT_EQ(cc_manager.access_write(&t2, &row_r, "r_new", 6), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&t2), storage::TxnStatus::RUNNING);
    cc_manager.commit(&t2);

    // t1 must abort because row_r's wts changed after t1 read it.
    EXPECT_EQ(cc_manager.validate(&t1), storage::TxnStatus::ABORTED);
    cc_manager.abort(&t1);
}

// Polyjuice commits valid transactions and aborts conflicting read-after-write cycles.
TEST(ConcurrencyTest, PolyjuiceExecutionAndConflict) {
    PolyjuiceManager cc_manager;

    storage::Row row(1, 64);
    cc_manager.init_row(&row);

    storage::TxnContext t1(101, 1);
    storage::TxnContext t2(102, 2);

    EXPECT_EQ(cc_manager.access_read(&t1, &row), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.access_write(&t2, &row, "pj_v1", 6), storage::TxnStatus::RUNNING);
    EXPECT_EQ(cc_manager.validate(&t2), storage::TxnStatus::RUNNING);
    cc_manager.commit(&t2);
    EXPECT_EQ(std::string(row.data.get()), "pj_v1");

    EXPECT_EQ(cc_manager.validate(&t1), storage::TxnStatus::ABORTED);
    cc_manager.abort(&t1);
}

} // namespace deneva::concurrency
