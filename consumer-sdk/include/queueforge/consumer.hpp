#pragma once

#include "queueforge/net_compat.hpp"
#include "queueforge/protocol.hpp"

#include <atomic>
#include <mutex>
#include <string>
#include <vector>

namespace queueforge::sdk {

/**
 * C++ Consumer SDK supporting consumer groups, polling, manual ACK/NACK,
 * offset commit, and offset seek/replay.
 */
class QueueForgeConsumer {
public:
    QueueForgeConsumer(std::string host, int port, std::string group_id,
                       std::string consumer_id, std::string auth_token = "");
    ~QueueForgeConsumer();

    bool connect();
    void disconnect();

    bool subscribe(const std::string& topic);
    std::vector<protocol::Message> poll(const std::string& topic, int32_t max_messages = 10);
    bool ack(const protocol::Message& msg);
    bool nack(const protocol::Message& msg, const std::string& reason = "processing_failed");
    bool commit_offset(const std::string& topic, int32_t partition, int64_t offset);
    bool seek_offset(const std::string& topic, int32_t partition, int64_t offset);

private:
    bool ensure_connected();

    std::string host_;
    int port_;
    std::string group_id_;
    std::string consumer_id_;
    std::string auth_token_;
    socket_t sock_ = INVALID_SOCK;
    std::mutex mtx_;
    std::atomic<uint64_t> corr_id_{1};
};

} // namespace queueforge::sdk
