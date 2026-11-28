#pragma once

#include "queueforge/broker/broker_node.hpp"
#include "queueforge/net_compat.hpp"

#include <atomic>
#include <thread>

namespace queueforge::management {

/**
 * Scratch-built HTTP/1.1 Management & Prometheus Metrics Server.
 * Exposes:
 * - GET /api/overview        -> JSON cluster/broker metrics
 * - GET /api/topics          -> JSON topic list & partition counts
 * - POST /api/topics?name=X&partitions=3 -> Create topic
 * - GET /metrics             -> Prometheus text exposition format
 */
class HttpManagementServer {
public:
    HttpManagementServer(int port, broker::BrokerNode& broker);
    ~HttpManagementServer();

    bool start();
    void stop();

private:
    void accept_loop();
    void handle_http(socket_t client_sock);
    static void send_http(socket_t sock, int status, const std::string& content_type, const std::string& body);

    int port_;
    broker::BrokerNode& broker_;
    socket_t listen_sock_ = INVALID_SOCK;
    std::atomic<bool> running_{false};
    std::thread accept_thread_;
};

} // namespace queueforge::management
