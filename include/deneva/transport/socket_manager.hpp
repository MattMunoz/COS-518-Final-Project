#pragma once

#include "deneva/transport/message.hpp"
#include <string>
#include <unordered_map>
#include <mutex>
#include <atomic>
#include <queue>
#include <thread>

namespace deneva::transport {

// One established remote-node connection.
struct Connection {
    int socket_fd{-1};
    uint32_t node_id{0};
    std::string ip_address;
    uint16_t port{0};
};

// Owns listener and outbound sockets plus the inbound packet queue.
class SocketManager {
public:
    explicit SocketManager(uint32_t local_node_id, uint16_t port);
    ~SocketManager();

    // Opens and starts the TCP listener.
    bool start_listener();

    // Opens and records an outbound connection.
    bool connect_to_node(uint32_t node_id, const std::string& ip, uint16_t port);

    // Sends a framed packet to an established node.
    bool send_packet(uint32_t dest_node_id, const Packet& packet);

    // Moves the next inbound packet to the caller if available.
    bool poll_packet(Packet& out_packet);

    uint16_t port() const { return port_; }

    void stop();

private:
    uint32_t local_node_id_{0};
    uint16_t port_{0};
    int listen_fd_{-1};
    std::atomic<bool> running_{false};

    std::thread listen_thread_;

    std::mutex conn_mutex_;
    std::unordered_map<uint32_t, Connection> connections_;

    std::mutex queue_mutex_;
    std::queue<Packet> inbound_queue_;

    // Accept loop for new remote connections.
    void listen_loop();

    // Reads and queues one remote connection's packets.
    void receive_loop(int client_fd);
};

} // namespace deneva::transport
