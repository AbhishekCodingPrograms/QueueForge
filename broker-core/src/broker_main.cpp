#include "queueforge/broker/broker_node.hpp"
#include "queueforge/management/http_server.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <thread>

static std::string env_or(const char* key, const std::string& def) {
    const char* val = std::getenv(key);
    return val ? std::string(val) : def;
}

static std::vector<queueforge::broker::consensus::PeerAddress> parse_peers(const std::string& raw) {
    std::vector<queueforge::broker::consensus::PeerAddress> peers;
    if (raw.empty()) return peers;
    std::istringstream ss(raw);
    std::string item;
    while (std::getline(ss, item, ',')) {
        auto at = item.find('@');
        auto colon = item.find(':');
        if (at != std::string::npos && colon != std::string::npos && colon > at) {
            peers.push_back({
                item.substr(0, at),
                item.substr(at + 1, colon - at - 1),
                std::stoi(item.substr(colon + 1))
            });
        }
    }
    return peers;
}

int main() {
    std::string node_id = env_or("BROKER_NODE_ID", "broker-1");
    int tcp_port = std::stoi(env_or("BROKER_PORT", "9092"));
    int http_port = std::stoi(env_or("HTTP_PORT", "8080"));
    std::string data_dir = env_or("BROKER_DATA_DIR", "data/" + node_id);
    bool fsync = env_or("BROKER_FSYNC", "false") == "true";
    bool auth_req = env_or("BROKER_AUTH_REQUIRED", "false") == "true";
    auto peers = parse_peers(env_or("BROKER_PEERS", ""));

    queueforge::broker::BrokerNode broker(node_id, tcp_port, data_dir, peers, fsync, auth_req);
    if (!broker.start()) {
        std::cerr << "Failed to start QueueForge TCP Broker on port " << tcp_port << std::endl;
        return 1;
    }

    queueforge::management::HttpManagementServer http(http_port, broker);
    if (!http.start()) {
        std::cerr << "Warning: HTTP Management Server failed to bind port " << http_port << std::endl;
    } else {
        std::cout << "QueueForge HTTP Management & Prometheus API on http://localhost:" << http_port << std::endl;
    }

    std::cout << "QueueForge C++ Broker '" << node_id << "' listening on TCP port " << broker.port() << std::endl;
    while (true) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    return 0;
}
