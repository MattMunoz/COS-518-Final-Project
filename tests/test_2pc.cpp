#include <gtest/gtest.h>
#include "deneva/transport/socket_manager.hpp"
#include "deneva/transport/two_phase_commit.hpp"
#include <thread>
#include <chrono>

namespace deneva::transport {

// // [Test 2PC coordinator global commit workflow over loopback]
TEST(TwoPhaseCommitTest, GlobalCommitWorkflow) {
    SocketManager coord_socket(1, 0);
    SocketManager part_socket(2, 0);

    ASSERT_TRUE(coord_socket.start_listener());
    ASSERT_TRUE(part_socket.start_listener());

    ASSERT_TRUE(coord_socket.connect_to_node(2, "127.0.0.1", part_socket.port()));

    TwoPhaseCommitCoordinator coordinator(1001, &coord_socket);
    coordinator.add_participant(2);

    // // [Broadcast prepare message to participant]
    EXPECT_TRUE(coordinator.send_prepare_all());
    EXPECT_EQ(coordinator.state(), TwoPhaseState::PREPARING);

    // // [Poll prepare packet on participant node]
    Packet rx_pkt;
    bool got_prepare = false;
    for (int i = 0; i < 50; ++i) {
        if (part_socket.poll_packet(rx_pkt)) {
            if (rx_pkt.header.type == MessageType::TWO_PHASE_PREPARE) {
                got_prepare = true;
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(got_prepare);

    // // [Simulate positive vote ACK from participant]
    coordinator.receive_prepare_ack(2, true);

    // // [Execute global commit decision]
    coordinator.execute_decision();
    EXPECT_EQ(coordinator.state(), TwoPhaseState::COMMITTED);

    coord_socket.stop();
    part_socket.stop();
}

} // namespace deneva::transport
