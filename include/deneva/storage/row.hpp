#pragma once

#include <cstdint>
#include <cstddef>
#include <memory>

namespace deneva::storage {

// Base type for algorithm-specific metadata attached to a row.
struct RowHeader {
    virtual ~RowHeader() = default;
};

// Database record aligned to a cache line for concurrent access.
struct alignas(64) Row {
    uint64_t primary_key{0};
    uint32_t tuple_size{0};
    std::unique_ptr<char[]> data;
    
    // Optional metadata owned by the selected concurrency-control algorithm.
    std::unique_ptr<RowHeader> manager_header;

    Row() = default;
    Row(uint64_t key, uint32_t size)
        : primary_key(key),
          tuple_size(size),
          data(std::make_unique<char[]>(size)) {}
};

} // namespace deneva::storage
