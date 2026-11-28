#pragma once

#include "queueforge/net_compat.hpp"

#include <atomic>
#include <functional>
#include <thread>
#include <vector>

namespace queueforge::broker {
class BrokerNode;
}

namespace queueforge::broker::networking {

/**
 * Multi-threaded TCP socket server handling concurrent producer, consumer, and peer connections.
 */
class TcpBrokerServer {
public:
    TcpBrokerServer(int port, BrokerNode& broker);
    ~TcpBrokerServer();

    bool start();
    void stop();

    int local_port() const { return port_; }
    int active_connections() const { return active_connections_.load(); }

private:
    void accept_loop();
    void handle_client(socket_t client_sock, std::string client_id);

    int port_;
    BrokerNode& broker_;
    socket_t listen_sock_ = INVALID_SOCK;
    std::atomic<bool> running_{false};
    std::atomic<int> active_connections_{0};
    std::thread accept_thread_;
};

} // namespace queueforge::broker::networking
