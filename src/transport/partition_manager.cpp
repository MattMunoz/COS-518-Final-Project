#include "deneva/transport/partition_manager.hpp"

namespace deneva::transport {

// Computes a fixed record range per partition using ceiling division.
PartitionManager::PartitionManager(uint32_t num_nodes, uint32_t local_node_id, uint64_t total_records)
    : num_nodes_(num_nodes), local_node_id_(local_node_id), total_records_(total_records) {
    records_per_partition_ = (total_records + num_nodes - 1) / num_nodes;
}

// Maps the key into a contiguous partition range.
uint32_t PartitionManager::get_partition_id(uint64_t key) const {
    if (records_per_partition_ == 0) return 0;
    return static_cast<uint32_t>(key / records_per_partition_);
}

// Assigns partitions round-robin across nodes.
uint32_t PartitionManager::get_node_id(uint64_t key) const {
    return get_partition_id(key) % num_nodes_;
}

bool PartitionManager::is_local_key(uint64_t key) const {
    return get_node_id(key) == local_node_id_;
}

} // namespace deneva::transport
