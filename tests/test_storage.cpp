#include <gtest/gtest.h>
#include "deneva/storage/row.hpp"
#include "deneva/storage/table.hpp"
#include "deneva/storage/txn_context.hpp"

namespace deneva::storage {

// Test row allocation and key assignment
TEST(StorageTest, RowCreation) {
    Row row(101, 128);
    EXPECT_EQ(row.primary_key, 101);
    EXPECT_EQ(row.tuple_size, 128);
    EXPECT_NE(row.data.get(), nullptr);
}

// Test table insertion and lookup
TEST(StorageTest, TableInsertAndGet) {
    Table table("users", 64);
    Row* inserted = table.insert_row(1);
    ASSERT_NE(inserted, nullptr);
    EXPECT_EQ(inserted->primary_key, 1);

    Row* fetched = table.get_row(1);
    EXPECT_EQ(fetched, inserted);

    Row* missing = table.get_row(999);
    EXPECT_EQ(missing, nullptr);
}

// Test transaction workspace read/write buffer
TEST(StorageTest, TxnContextReadWriteSets) {
    TxnContext txn(42, 1000);
    EXPECT_EQ(txn.txn_id(), 42);
    EXPECT_EQ(txn.status(), TxnStatus::RUNNING);

    Row row(1, 64);
    txn.add_read(&row);
    EXPECT_EQ(txn.read_set().size(), 1);

    const char sample_payload[] = "test_payload";
    txn.add_write(&row, sample_payload, sizeof(sample_payload));
    EXPECT_EQ(txn.write_set().size(), 1);
    EXPECT_STREQ(txn.write_set()[0].local_data.get(), sample_payload);
}

} // namespace deneva::storage
