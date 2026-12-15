#include <gtest/gtest.h>
#include "deneva/transport/socket_manager.hpp"
#include <thread>
#include <chrono>

namespace deneva::transport {

// // [test loopback tcp transport with dynamic ephemeral ports]
TEST(TransportTest, LoopbackPacketSendReceive) {
    SocketManager node1(1, 0);
    SocketManager node2(2, 0);

    ASSERT_TRUE(node1.start_listener());
    ASSERT_TRUE(node2.start_listener());

    ASSERT_TRUE(node2.connect_to_node(1, "127.0.0.1", node1.port()));

    Packet pkt;
    pkt.header.magic_num = 0x444E5641;
    pkt.header.type = MessageType::READ_REQ;
    pkt.header.src_node_id = 2;
    pkt.header.dest_node_id = 1;
    pkt.header.txn_id = 999;
    
    std::string test_str = "ping_payload";
    pkt.header.payload_size = static_cast<uint32_t>(test_str.size());
    pkt.payload.assign(test_str.begin(), test_str.end());

    ASSERT_TRUE(node2.send_packet(1, pkt));

    Packet received_pkt;
    bool received = false;
    for (int i = 0; i < 50; ++i) {
        if (node1.poll_packet(received_pkt)) {
            received = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    EXPECT_TRUE(received);
    EXPECT_EQ(received_pkt.header.magic_num, 0x444E5641);
    EXPECT_EQ(received_pkt.header.txn_id, 999);
    EXPECT_EQ(received_pkt.header.src_node_id, 2);
    
    std::string received_str(received_pkt.payload.begin(), received_pkt.payload.end());
    EXPECT_EQ(received_str, test_str);

    node2.stop();
    node1.stop();
}

} // namespace deneva::transport
