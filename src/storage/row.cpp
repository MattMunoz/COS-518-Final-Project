#include "deneva/storage/row.hpp"
#include <cstring>

#include "deneva/storage/row.hpp"
#include <cstring>

namespace deneva::storage {

// Copies a bounded payload into a row when destination and source are valid.
void copy_row_data(Row* destination, const char* source_bytes, uint32_t size) {
    if (destination && source_bytes && size <= destination->tuple_size) {
        std::memcpy(destination->data.get(), source_bytes, size);
    }
}

} // namespace deneva::storage