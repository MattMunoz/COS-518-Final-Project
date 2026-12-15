#pragma once

#include <cstdint>
#include <vector>

namespace deneva::transport {

// Maps record keys onto nodes and partitions.
class PartitionManager {
public:
    PartitionManager(uint32_t num_nodes, uint32_t local_node_id, uint64_t total_records);

    // Checks whether a key belongs to this node.
    bool is_local_key(uint64_t key) const;

    // Resolves a key to its owning node.
    uint32_t get_node_id(uint64_t key) const;

    // Resolves a key to a contiguous partition index.
    uint32_t get_partition_id(uint64_t key) const;

private:
    uint32_t num_nodes_{1};
    uint32_t local_node_id_{0};
    uint64_t total_records_{0};
    uint64_t records_per_partition_{0};
};

} // namespace deneva::transport
