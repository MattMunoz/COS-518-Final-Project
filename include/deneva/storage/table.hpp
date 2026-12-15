#pragma once

#include "deneva/storage/row.hpp"
#include <unordered_map>
#include <shared_mutex>
#include <memory>
#include <string>
#include <mutex>

namespace deneva::storage {

// Row container keyed by primary key with concurrent readers and exclusive writers.
class Table {
public:
    // Creates a table with a fixed row-payload size.
    explicit Table(std::string table_name, uint32_t schema_size)
        : name_(std::move(table_name)), schema_size_(schema_size) {}

    // Inserts a row under exclusive access and returns its stable raw pointer.
    Row* insert_row(uint64_t primary_key) {
        std::unique_lock lock(latch_);
        auto row = std::make_unique<Row>(primary_key, schema_size_);
        Row* raw_ptr = row.get();
        rows_map_[primary_key] = std::move(row);
        return raw_ptr;
    }

    // Finds a row while allowing concurrent table reads.
    Row* get_row(uint64_t primary_key) {
        std::shared_lock lock(latch_);
        auto it = rows_map_.find(primary_key);
        if (it != rows_map_.end()) {
            return it->second.get();
        }
        return nullptr;
    }

    uint32_t schema_size() const { return schema_size_; }
    const std::string& name() const { return name_; }

private:
    std::string name_;
    uint32_t schema_size_{0};
    
    // Protects row-map insertion and lookup.
    mutable std::shared_mutex latch_;
    
    // Owns rows by primary key.
    std::unordered_map<uint64_t, std::unique_ptr<Row>> rows_map_;
};

} // namespace deneva::storage
