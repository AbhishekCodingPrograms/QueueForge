#pragma once

#include "queueforge/net_compat.hpp"
#include "queueforge/protocol.hpp"

#include <atomic>
#include <mutex>
#include <string>

namespace queueforge::sdk {

struct ProduceResult {
    bool ok = false;
    std::string message_id;
    int32_t partition = 0;
    int64_t offset = -1;
    std::string error;
};

/**
 * C++ Producer SDK communicating with QueueForge brokers over TCP.
 */
class QueueForgeProducer {
public:
    QueueForgeProducer(std::string host, int port, std::string auth_token = "");
    ~QueueForgeProducer();

    bool connect();
    void disconnect();

    bool create_topic(const std::string& topic, int32_t partitions = 3, int32_t replication_factor = 1);
    ProduceResult send(const std::string& topic, const std::string& partition_key,
                       const std::string& payload, bool require_ack = true, int32_t max_retries = 3);

private:
    bool ensure_connected();

    std::string host_;
    int port_;
    std::string auth_token_;
    socket_t sock_ = INVALID_SOCK;
    std::mutex mtx_;
    std::atomic<uint64_t> corr_id_{1};
};

} // namespace queueforge::sdk
