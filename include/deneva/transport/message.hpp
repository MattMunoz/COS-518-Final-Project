#pragma once

#include <cstdint>
#include <vector>

namespace deneva::transport {

// Message operation or two-phase-commit phase.
// forwarded in the fixed header to identify the payload type.
enum class MessageType : uint8_t {
    READ_REQ,
    READ_RESP,
    WRITE_REQ,
    WRITE_RESP,
    TWO_PHASE_PREPARE,
    TWO_PHASE_PREPARE_ACK,
    TWO_PHASE_COMMIT,
    TWO_PHASE_ABORT
};

// Fixed header used for socket framing before the payload.
// header is aligned to 8 bytes to avoid padding and ensure consistent size accross platforms
struct alignas(8) MessageHeader {
    uint32_t magic_num{0x444E5641};
    MessageType type{MessageType::READ_REQ};
    uint32_t src_node_id{0};
    uint32_t dest_node_id{0};
    uint64_t txn_id{0};
    uint32_t payload_size{0};
};

// Network packet wrapper
struct Packet {
    MessageHeader header;
    std::vector<char> payload;
};

} // namespace deneva::transport
