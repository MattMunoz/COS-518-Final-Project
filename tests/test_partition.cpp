#include <gtest/gtest.h>
#include "deneva/transport/partition_manager.hpp"

namespace deneva::transport {

// // [Test key mapping and partition distribution]
TEST(PartitionTest, KeyRouting) {
    PartitionManager part_mgr(4, 1, 1000);

    // // [Verify range mapping]
    EXPECT_EQ(part_mgr.get_node_id(0), 0);
    EXPECT_EQ(part_mgr.get_node_id(250), 1);
    EXPECT_TRUE(part_mgr.is_local_key(250));
    EXPECT_FALSE(part_mgr.is_local_key(0));
}

} // namespace deneva::transport
