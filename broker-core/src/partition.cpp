#include "queueforge/broker/partition/partition.hpp"

#include <algorithm>

namespace queueforge::broker::partition {

Partition::Partition(const std::string& topic, int32_t partition_id,
                     const std::filesystem::path& data_dir, bool fsync_on_write)
    : topic_(topic), partition_id_(partition_id) {
    auto wal_path = data_dir / topic / ("partition-" + std::to_string(partition_id) + ".log");
    wal_ = std::make_unique<storage::WriteAheadLog>(wal_path, fsync_on_write);
}

int64_t Partition::append(protocol::Message& msg) {
    msg.topic = topic_;
    msg.partition = partition_id_;
    return wal_->append(msg);
}

std::vector<protocol::Message> Partition::poll(const std::string& group_id, int32_t max_messages) {
    std::lock_guard<std::mutex> lock(mtx_);
    int64_t start_offset = 0;
    if (auto it = group_next_fetch_offset_.find(group_id); it != group_next_fetch_offset_.end()) {
        start_offset = it->second;
    }

    auto batch = wal_->read_from(start_offset, max_messages);
    if (!batch.empty()) {
        group_next_fetch_offset_[group_id] = batch.back().offset + 1;
        for (const auto& msg : batch) {
            inflight_messages_[inflight_key(group_id, msg.id)] = msg;
        }
    }
    return batch;
}

void Partition::ack(const std::string& group_id, const std::string& message_id, int64_t offset) {
    std::lock_guard<std::mutex> lock(mtx_);
    inflight_messages_.erase(inflight_key(group_id, message_id));
    auto& committed = group_committed_offset_[group_id];
    committed = std::max(committed, offset + 1);
}

bool Partition::nack(const std::string& group_id, const std::string& message_id, protocol::Message& out_msg) {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = inflight_messages_.find(inflight_key(group_id, message_id));
    if (it == inflight_messages_.end()) {
        return false;
    }
    out_msg = it->second;
    inflight_messages_.erase(it);
    return true;
}

void Partition::commit_offset(const std::string& group_id, int64_t offset) {
    std::lock_guard<std::mutex> lock(mtx_);
    group_committed_offset_[group_id] = offset;
}

void Partition::seek_offset(const std::string& group_id, int64_t offset) {
    std::lock_guard<std::mutex> lock(mtx_);
    int64_t clamped = std::max<int64_t>(0, std::min(offset, wal_->next_offset()));
    group_next_fetch_offset_[group_id] = clamped;
    group_committed_offset_[group_id] = clamped;
}

int64_t Partition::high_watermark() const {
    return wal_->next_offset();
}

int64_t Partition::lag(const std::string& group_id) const {
    std::lock_guard<std::mutex> lock(mtx_);
    int64_t committed = 0;
    if (auto it = group_committed_offset_.find(group_id); it != group_committed_offset_.end()) {
        committed = it->second;
    }
    return std::max<int64_t>(0, wal_->next_offset() - committed);
}

std::string Partition::inflight_key(const std::string& group_id, const std::string& message_id) {
    return group_id + ":" + message_id;
}

void Partition::close() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (wal_) {
        wal_->close();
    }
}

} // namespace queueforge::broker::partition
