#include "deneva/transport/socket_manager.hpp"
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <poll.h>
#include <cstring>
#include <iostream>

namespace deneva::transport {

// Initializes node identity and the listener port.
SocketManager::SocketManager(uint32_t local_node_id, uint16_t port)
    : local_node_id_(local_node_id), port_(port) {}

// Stop the listener and close all tracked sockets.
SocketManager::~SocketManager() {
    stop();
}

// Creates, binds, and starts the listener socket.
bool SocketManager::start_listener() {
    // A TCP socket is required before binding or listening.
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        std::cerr << "[SocketManager] socket creation failed: " << strerror(errno) << std::endl;
        return false;
    }

    // Permit quick listener reuse after restart.
    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // Bind to all interfaces on the configured port.
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port_);

    // Binding fails if the address is unavailable.
    if (bind(listen_fd_, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    // Recover the actual port when the OS assigned one.
    socklen_t len = sizeof(addr);
    if (getsockname(listen_fd_, (struct sockaddr*)&addr, &len) == 0) {
        port_ = ntohs(addr.sin_port);
    }

    // Enter listening mode and report any setup failure.
    if (listen(listen_fd_, 128) < 0) {
        std::cerr << "[SocketManager] listen failed: " << strerror(errno) << std::endl;
        close(listen_fd_);
        listen_fd_ = -1;
        return false;
    }

    // Start the accept loop only after every listener setup step succeeds.
    running_ = true;
    listen_thread_ = std::thread(&SocketManager::listen_loop, this);
    return true;
}

// Polls for accepted connections while the manager remains running.
void SocketManager::listen_loop() {
    pollfd pfd{};
    pfd.fd = listen_fd_;
    pfd.events = POLLIN;

    // Accept periodically to keep shutdown responsive.
    while (running_) {
        int ret = poll(&pfd, 1, 100);
        if (ret <= 0) continue;

        if (pfd.revents & POLLIN) {
            sockaddr_in client_addr{};
            socklen_t addr_len = sizeof(client_addr);
            int client_fd = accept(listen_fd_, (struct sockaddr*)&client_addr, &addr_len);
            if (client_fd >= 0) {
                std::thread(&SocketManager::receive_loop, this, client_fd).detach();
            }
        }
    }
}

// Reads one complete header/payload pair per received packet.
void SocketManager::receive_loop(int client_fd) {
    pollfd pfd{};
    pfd.fd = client_fd;
    pfd.events = POLLIN;

    while (running_) {
        int ret = poll(&pfd, 1, 100);
        if (ret < 0) break;
        if (ret == 0) continue;

        if (pfd.revents & (POLLIN | POLLERR | POLLHUP)) {
            Packet pkt;
            ssize_t bytes_read = recv(client_fd, &pkt.header, sizeof(MessageHeader), MSG_WAITALL);
            if (bytes_read <= 0) break;

            if (pkt.header.payload_size > 0) {
                pkt.payload.resize(pkt.header.payload_size);
                ssize_t payload_bytes = recv(client_fd, pkt.payload.data(), pkt.header.payload_size, MSG_WAITALL);
                if (payload_bytes <= 0) break;
            }

            {
                std::unique_lock<std::mutex> lock(queue_mutex_);
                inbound_queue_.push(std::move(pkt));
            }
        }
    }
    close(client_fd);
}

// Opens an outbound TCP connection and stores it by node ID.
bool SocketManager::connect_to_node(uint32_t node_id, const std::string& ip, uint16_t port) {
    // Socket creation is the first step for a remote connection.
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return false;

    // Convert the text address and configured port to socket address fields.
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, ip.c_str(), &addr.sin_addr);

    // A failed connect must close the newly allocated descriptor.
    if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        close(sock);
        return false;
    }

    // Register the successful connection under a stable node identifier.
    std::unique_lock<std::mutex> lock(conn_mutex_);
    connections_[node_id] = Connection{sock, node_id, ip, port};
    return true;
}

// Sends the fixed header followed by any payload bytes.
bool SocketManager::send_packet(uint32_t dest_node_id, const Packet& packet) {
    // Serialize writes to a connection while holding the connection map lock.
    std::unique_lock<std::mutex> lock(conn_mutex_);
    auto it = connections_.find(dest_node_id);
    if (it == connections_.end()) return false;

    // Send header first so the receiver can determine the payload size.
    int fd = it->second.socket_fd;
    send(fd, &packet.header, sizeof(MessageHeader), 0);
    if (packet.header.payload_size > 0) {
        send(fd, packet.payload.data(), packet.header.payload_size, 0);
    }
    return true;
}

// Removes the oldest inbound packet under the queue lock.
bool SocketManager::poll_packet(Packet& out_packet) {
    std::unique_lock<std::mutex> lock(queue_mutex_);
    if (inbound_queue_.empty()) return false;
    out_packet = std::move(inbound_queue_.front());
    inbound_queue_.pop();
    return true;
}

// Stops listener activity and closes both listener and outbound sockets.
void SocketManager::stop() {
    // Stop is idempotent while running remains false.
    if (!running_) return;
    running_ = false;

    // Join the listener before closing listener-owned resources.
    if (listen_thread_.joinable()) {
        listen_thread_.join();
    }

    // Close every outbound connection while holding the connection lock.
    std::unique_lock<std::mutex> lock(conn_mutex_);
    for (auto& [id, conn] : connections_) {
        if (conn.socket_fd >= 0) close(conn.socket_fd);
    }
    connections_.clear();

    if (listen_fd_ >= 0) {
        close(listen_fd_);
        listen_fd_ = -1;
    }
}

} // namespace deneva::transport
