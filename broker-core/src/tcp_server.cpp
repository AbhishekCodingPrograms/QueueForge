#include "queueforge/broker/networking/tcp_server.hpp"
#include "queueforge/broker/broker_node.hpp"
#include "queueforge/protocol.hpp"

#include <iostream>

namespace queueforge::broker::networking {

TcpBrokerServer::TcpBrokerServer(int port, BrokerNode& broker)
    : port_(port), broker_(broker) {}

TcpBrokerServer::~TcpBrokerServer() {
    stop();
}

bool TcpBrokerServer::start() {
    listen_sock_ = net::listen_tcp(port_, 256);
    if (listen_sock_ == INVALID_SOCK) {
        return false;
    }
    if (port_ == 0) {
        sockaddr_in addr{};
#ifdef _WIN32
        int len = sizeof(addr);
#else
        socklen_t len = sizeof(addr);
#endif
        if (getsockname(listen_sock_, reinterpret_cast<sockaddr*>(&addr), &len) == 0) {
            port_ = ntohs(addr.sin_port);
        }
    }
    running_.store(true);
    accept_thread_ = std::thread(&TcpBrokerServer::accept_loop, this);
    return true;
}

void TcpBrokerServer::stop() {
    if (running_.exchange(false)) {
        if (listen_sock_ != INVALID_SOCK) {
#ifdef _WIN32
            ::shutdown(listen_sock_, SD_BOTH);
#else
            ::shutdown(listen_sock_, SHUT_RDWR);
#endif
            net::close_socket(listen_sock_);
            listen_sock_ = INVALID_SOCK;
        }
        if (accept_thread_.joinable()) {
            accept_thread_.join();
        }
    }
}

void TcpBrokerServer::accept_loop() {
    while (running_.load()) {
        sockaddr_in client_addr{};
#ifdef _WIN32
        int addr_len = sizeof(client_addr);
#else
        socklen_t addr_len = sizeof(client_addr);
#endif
        socket_t client_sock = ::accept(listen_sock_, reinterpret_cast<sockaddr*>(&client_addr), &addr_len);
        if (client_sock == INVALID_SOCK) {
            continue;
        }
        net::set_nodelay(client_sock);
        char ip_buf[64] = "client";
        inet_ntop(AF_INET, &client_addr.sin_addr, ip_buf, sizeof(ip_buf));
        std::string client_id = std::string(ip_buf) + ":" + std::to_string(ntohs(client_addr.sin_port));

        // Spawn detached worker thread per client connection
        std::thread([this, client_sock, client_id]() {
            handle_client(client_sock, client_id);
        }).detach();
    }
}

void TcpBrokerServer::handle_client(socket_t client_sock, std::string client_id) {
    active_connections_.fetch_add(1);
    bool authenticated = !broker_.auth_manager().is_auth_required();

    protocol::Frame frame;
    while (running_.load() && protocol::FrameCodec::read_frame(static_cast<uintptr_t>(client_sock), frame)) {
        if (!broker_.handle_frame(frame, client_sock, authenticated, client_id)) {
            break;
        }
    }
    net::close_socket(client_sock);
    active_connections_.fetch_sub(1);
}

} // namespace queueforge::broker::networking
