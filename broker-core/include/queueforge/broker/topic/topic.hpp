#pragma once

#include "queueforge/broker/partition/partition.hpp"

#include <atomic>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace queueforge::broker::topic {

/**
 * Partitioned topic with Consistent-Hash key routing and consumer-group rebalancing.
 */
class Topic {
public:
    Topic(const std::string& name, int32_t num_partitions, int32_t replication_factor,
          const std::filesystem::path& data_dir, bool fsync_on_write);

    int32_t resolve_partition(const std::string& partition_key);
    int64_t publish(protocol::Message& msg);
    void register_consumer(const std::string& group_id, const std::string& consumer_id);
    std::vector<partition::Partition*> assigned_partitions(const std::string& group_id,
                                                           const std::string& consumer_id);
    std::vector<protocol::Message> poll(const std::string& group_id,
                                        const std::string& consumer_id, int32_t max_messages);

    partition::Partition& get_partition(int32_t partition_id);
    int64_t total_messages() const;
    std::map<std::string, int64_t> consumer_group_lags() const;
    void close();

    const std::string& name() const { return name_; }
    int32_t partition_count() const { return static_cast<int32_t>(partitions_.size()); }
    int32_t replication_factor() const { return replication_factor_; }

private:
    std::string name_;
    int32_t replication_factor_;
    std::vector<std::unique_ptr<partition::Partition>> partitions_;
    std::atomic<uint32_t> round_robin_{0};
    mutable std::mutex group_mtx_;
    std::unordered_map<std::string, std::vector<std::string>> consumer_groups_;
};

/**
 * Thread-safe Topic Registry managing topic creation, DLQ companion topics, and WAL recovery.
 */
class TopicManager {
public:
    TopicManager(const std::filesystem::path& data_dir, bool fsync_on_write);

    Topic& create_or_get_topic(const std::string& name, int32_t partitions = 3, int32_t replication_factor = 1);
    Topic* get_topic(const std::string& name);
    std::vector<Topic*> all_topics();
    void close();

private:
    void recover_existing_topics();

    std::filesystem::path data_dir_;
    bool fsync_on_write_;
    mutable std::shared_mutex rw_mtx_;
    std::unordered_map<std::string, std::unique_ptr<Topic>> topics_;
};

} // namespace queueforge::broker::topic
