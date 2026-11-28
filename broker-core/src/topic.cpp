#include "queueforge/broker/topic/topic.hpp"
#include "queueforge/broker/partition/consistent_hash.hpp"

#include <algorithm>
#include <stdexcept>

namespace queueforge::broker::topic {

Topic::Topic(const std::string& name, int32_t num_partitions, int32_t replication_factor,
             const std::filesystem::path& data_dir, bool fsync_on_write)
    : name_(name), replication_factor_(replication_factor) {
    int32_t count = std::max(1, num_partitions);
    partitions_.reserve(count);
    for (int32_t i = 0; i < count; ++i) {
        partitions_.push_back(std::make_unique<partition::Partition>(name, i, data_dir, fsync_on_write));
    }
}

int32_t Topic::resolve_partition(const std::string& partition_key) {
    if (partition_key.empty()) {
        return static_cast<int32_t>(round_robin_.fetch_add(1) % partitions_.size());
    }
    return partition::ConsistentHashRouter::partition_for_key(
        partition_key, static_cast<int32_t>(partitions_.size()));
}

int64_t Topic::publish(protocol::Message& msg) {
    int32_t pid = resolve_partition(msg.partition_key);
    return partitions_[pid]->append(msg);
}

void Topic::register_consumer(const std::string& group_id, const std::string& consumer_id) {
    std::lock_guard<std::mutex> lock(group_mtx_);
    auto& members = consumer_groups_[group_id];
    if (std::find(members.begin(), members.end(), consumer_id) == members.end()) {
        members.push_back(consumer_id);
        std::sort(members.begin(), members.end());
    }
}

std::vector<partition::Partition*> Topic::assigned_partitions(const std::string& group_id,
                                                              const std::string& consumer_id) {
    register_consumer(group_id, consumer_id);
    std::lock_guard<std::mutex> lock(group_mtx_);
    const auto& members = consumer_groups_[group_id];
    auto it = std::find(members.begin(), members.end(), consumer_id);
    size_t idx = (it != members.end()) ? static_cast<size_t>(std::distance(members.begin(), it)) : 0;

    std::vector<partition::Partition*> assigned;
    for (size_t p = 0; p < partitions_.size(); ++p) {
        if (members.empty() || (p % members.size() == idx)) {
            assigned.push_back(partitions_[p].get());
        }
    }
    return assigned;
}

std::vector<protocol::Message> Topic::poll(const std::string& group_id,
                                           const std::string& consumer_id, int32_t max_messages) {
    auto assigned = assigned_partitions(group_id, consumer_id);
    std::vector<protocol::Message> result;
    for (auto* p : assigned) {
        if (static_cast<int32_t>(result.size()) >= max_messages) break;
        int32_t remaining = max_messages - static_cast<int32_t>(result.size());
        auto batch = p->poll(group_id, remaining);
        result.insert(result.end(), std::make_move_iterator(batch.begin()), std::make_move_iterator(batch.end()));
    }
    return result;
}

partition::Partition& Topic::get_partition(int32_t partition_id) {
    if (partition_id < 0 || partition_id >= static_cast<int32_t>(partitions_.size())) {
        throw std::out_of_range("Invalid partition id for topic " + name_);
    }
    return *partitions_[partition_id];
}

int64_t Topic::total_messages() const {
    int64_t total = 0;
    for (const auto& p : partitions_) {
        total += p->high_watermark();
    }
    return total;
}

std::map<std::string, int64_t> Topic::consumer_group_lags() const {
    std::lock_guard<std::mutex> lock(group_mtx_);
    std::map<std::string, int64_t> lags;
    for (const auto& [group_id, _] : consumer_groups_) {
        int64_t lag = 0;
        for (const auto& p : partitions_) {
            lag += p->lag(group_id);
        }
        lags[name_ + ":" + group_id] = lag;
    }
    return lags;
}

void Topic::close() {
    for (auto& p : partitions_) {
        p->close();
    }
}

TopicManager::TopicManager(const std::filesystem::path& data_dir, bool fsync_on_write)
    : data_dir_(data_dir), fsync_on_write_(fsync_on_write) {
    std::filesystem::create_directories(data_dir_);
    recover_existing_topics();
}

void TopicManager::recover_existing_topics() {
    std::unique_lock<std::shared_mutex> lock(rw_mtx_);
    if (!std::filesystem::exists(data_dir_)) return;
    for (const auto& entry : std::filesystem::directory_iterator(data_dir_)) {
        if (!entry.is_directory()) continue;
        std::string topic_name = entry.path().filename().string();
        int32_t partition_count = 0;
        for (const auto& f : std::filesystem::directory_iterator(entry.path())) {
            auto fname = f.path().filename().string();
            if (fname.rfind("partition-", 0) == 0 && f.path().extension() == ".log") {
                partition_count++;
            }
        }
        if (partition_count > 0) {
            topics_[topic_name] = std::make_unique<Topic>(
                topic_name, partition_count, 1, data_dir_, fsync_on_write_);
        }
    }
}

Topic& TopicManager::create_or_get_topic(const std::string& name, int32_t partitions, int32_t replication_factor) {
    {
        std::shared_lock<std::shared_mutex> rlock(rw_mtx_);
        if (auto it = topics_.find(name); it != topics_.end()) {
            return *it->second;
        }
    }
    std::unique_lock<std::shared_mutex> wlock(rw_mtx_);
    if (auto it = topics_.find(name); it != topics_.end()) {
        return *it->second;
    }
    auto topic = std::make_unique<Topic>(name, std::max(1, partitions), std::max(1, replication_factor),
                                         data_dir_, fsync_on_write_);
    Topic& ref = *topic;
    topics_[name] = std::move(topic);

    // Automatically provision companion Dead-Letter Queue topic
    if (name.size() < 4 || name.compare(name.size() - 4, 4, ".dlq") != 0) {
        std::string dlq_name = name + ".dlq";
        if (topics_.find(dlq_name) == topics_.end()) {
            topics_[dlq_name] = std::make_unique<Topic>(dlq_name, 1, 1, data_dir_, fsync_on_write_);
        }
    }
    return ref;
}

Topic* TopicManager::get_topic(const std::string& name) {
    std::shared_lock<std::shared_mutex> lock(rw_mtx_);
    auto it = topics_.find(name);
    return (it != topics_.end()) ? it->second.get() : nullptr;
}

std::vector<Topic*> TopicManager::all_topics() {
    std::shared_lock<std::shared_mutex> lock(rw_mtx_);
    std::vector<Topic*> out;
    out.reserve(topics_.size());
    for (const auto& [_, t] : topics_) {
        out.push_back(t.get());
    }
    return out;
}

void TopicManager::close() {
    std::unique_lock<std::shared_mutex> lock(rw_mtx_);
    for (auto& [_, t] : topics_) {
        t->close();
    }
}

} // namespace queueforge::broker::topic
