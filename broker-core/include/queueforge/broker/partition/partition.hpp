#pragma once

#include "queueforge/broker/storage/write_ahead_log.hpp"
#include "queueforge/protocol.hpp"

#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace queueforge::broker::partition {

/**
 * Ordered, durable partition backed by a WriteAheadLog, consumer-group offsets,
 * and in-flight unacknowledged message tracking.
 */
class Partition {
public:
    Partition(const std::string& topic, int32_t partition_id,
              const std::filesystem::path& data_dir, bool fsync_on_write);

    int64_t append(protocol::Message& msg);
    std::vector<protocol::Message> poll(const std::string& group_id, int32_t max_messages);
    void ack(const std::string& group_id, const std::string& message_id, int64_t offset);
    bool nack(const std::string& group_id, const std::string& message_id, protocol::Message& out_msg);
    void commit_offset(const std::string& group_id, int64_t offset);
    void seek_offset(const std::string& group_id, int64_t offset);

    int64_t high_watermark() const;
    int64_t lag(const std::string& group_id) const;
    void close();
    int32_t partition_id() const { return partition_id_; }
    const std::string& topic() const { return topic_; }

private:
    static std::string inflight_key(const std::string& group_id, const std::string& message_id);

    std::string topic_;
    int32_t partition_id_;
    std::unique_ptr<storage::WriteAheadLog> wal_;
    mutable std::mutex mtx_;
    std::unordered_map<std::string, int64_t> group_next_fetch_offset_;
    std::unordered_map<std::string, int64_t> group_committed_offset_;
    std::unordered_map<std::string, protocol::Message> inflight_messages_;
};

} // namespace queueforge::broker::partition
