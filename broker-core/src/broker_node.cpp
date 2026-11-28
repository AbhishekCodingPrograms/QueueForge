#include "queueforge/broker/broker_node.hpp"

#include <algorithm>
#include <sstream>

namespace queueforge::broker {

using protocol::ByteReader;
using protocol::ByteWriter;
using protocol::CommandType;
using protocol::FrameCodec;
using protocol::Message;

std::string BrokerMetricsSnapshot::to_json() const {
    std::ostringstream oss;
    oss << "{"
        << "\"nodeId\":\"" << node_id << "\","
        << "\"role\":\"" << role << "\","
        << "\"term\":" << term << ","
        << "\"totalProduced\":" << total_produced << ","
        << "\"totalConsumed\":" << total_consumed << ","
        << "\"totalAcked\":" << total_acked << ","
        << "\"totalNacked\":" << total_nacked << ","
        << "\"totalDlq\":" << total_dlq << ","
        << "\"activeConnections\":" << active_connections << ","
        << "\"topicCount\":" << topic_count << ","
        << "\"topics\":{";
    bool first = true;
    for (const auto& [k, v] : topic_message_counts) {
        if (!first) oss << ",";
        oss << "\"" << k << "\":" << v;
        first = false;
    }
    oss << "},\"consumerLag\":{";
    first = true;
    for (const auto& [k, v] : consumer_group_lag) {
        if (!first) oss << ",";
        oss << "\"" << k << "\":" << v;
        first = false;
    }
    oss << "}}";
    return oss.str();
}

BrokerNode::BrokerNode(std::string node_id, int port, std::filesystem::path data_dir,
                       std::vector<consensus::PeerAddress> peers,
                       bool fsync_on_write, bool auth_required, int64_t rate_limit_per_sec)
    : node_id_(std::move(node_id)),
      topic_manager_(std::move(data_dir), fsync_on_write),
      consensus_manager_(node_id_, peers),
      replication_manager_(peers),
      auth_manager_(auth_required),
      rate_limiter_(rate_limit_per_sec),
      retry_scheduler_(
          150,
          [this](const Message& m) { requeue_retry(m); },
          [this](const Message& m) { route_to_dlq(m); }),
      server_(port, *this) {}

BrokerNode::~BrokerNode() {
    stop();
}

bool BrokerNode::start() {
    consensus_manager_.start();
    return server_.start();
}

void BrokerNode::stop() {
    retry_scheduler_.stop();
    consensus_manager_.stop();
    server_.stop();
    topic_manager_.close();
}

bool BrokerNode::handle_frame(const protocol::Frame& frame, socket_t client_sock,
                              bool& authenticated, const std::string& client_id) {
    uintptr_t fd = static_cast<uintptr_t>(client_sock);
    const auto& data = frame.payload;

    if (frame.command == CommandType::AUTH) {
        ByteReader r(data.data(), data.size());
        std::string token = r.read_str();
        std::string role = auth_manager_.authenticate(token);
        authenticated = !role.empty();
        ByteWriter w;
        w.write_u8(authenticated ? 1 : 0);
        w.write_str(role);
        return FrameCodec::write_frame(fd, CommandType::AUTH_RESPONSE, frame.correlation_id, w.data());
    }

    if (!authenticated && frame.command != CommandType::HEARTBEAT &&
        frame.command != CommandType::LEADER_ELECTION &&
        frame.command != CommandType::REPLICATE &&
        frame.command != CommandType::METRICS_REQUEST) {
        return FrameCodec::write_string(fd, CommandType::ERR, frame.correlation_id, "UNAUTHORIZED");
    }

    switch (frame.command) {
        case CommandType::CREATE_TOPIC: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t partitions = r.read_i32();
            int32_t repl = r.read_i32();
            topic_manager_.create_or_get_topic(topic_name, partitions, repl);
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "CREATED");
        }
        case CommandType::PRODUCE: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            std::string key = r.read_str();
            std::string payload = r.read_str();
            uint8_t require_ack = r.read_u8();
            int32_t max_retries = r.has_more() ? r.read_i32() : 3;

            if (!rate_limiter_.allow(client_id + ":" + topic_name)) {
                return FrameCodec::write_string(fd, CommandType::ERR, frame.correlation_id, "RATE_LIMITED");
            }

            auto& topic = topic_manager_.create_or_get_topic(topic_name, 3, 1);
            Message msg;
            msg.id = protocol::generate_uuid();
            msg.topic = topic_name;
            msg.partition_key = key;
            msg.payload = payload;
            msg.timestamp_ms = protocol::current_time_ms();
            msg.max_retries = max_retries;

            int64_t offset = topic.publish(msg);
            total_produced_.fetch_add(1);

            if (consensus_manager_.is_leader() && topic.replication_factor() > 1) {
                replication_manager_.replicate(topic_name, msg.partition, msg, consensus_manager_.current_term());
            }

            if (require_ack) {
                ByteWriter w;
                w.write_str(msg.id);
                w.write_i32(msg.partition);
                w.write_i64(offset);
                return FrameCodec::write_frame(fd, CommandType::PRODUCE_ACK, frame.correlation_id, w.data());
            }
            return true;
        }
        case CommandType::CONSUME: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            std::string group_id = r.read_str();
            std::string consumer_id = r.read_str();
            int32_t max_msgs = r.read_i32();

            auto* topic = topic_manager_.get_topic(topic_name);
            ByteWriter w;
            if (!topic) {
                w.write_i32(0);
                return FrameCodec::write_frame(fd, CommandType::CONSUME_RESPONSE, frame.correlation_id, w.data());
            }
            auto batch = topic->poll(group_id, consumer_id, std::max(1, max_msgs));
            total_consumed_.fetch_add(static_cast<int64_t>(batch.size()));
            w.write_i32(static_cast<int32_t>(batch.size()));
            for (const auto& m : batch) {
                auto bytes = m.serialize();
                w.write_i32(static_cast<int32_t>(bytes.size()));
                for (uint8_t b : bytes) w.write_u8(b);
            }
            return FrameCodec::write_frame(fd, CommandType::CONSUME_RESPONSE, frame.correlation_id, w.data());
        }
        case CommandType::ACK: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t pid = r.read_i32();
            std::string group_id = r.read_str();
            int64_t offset = r.read_i64();
            std::string msg_id = r.read_str();

            if (auto* topic = topic_manager_.get_topic(topic_name)) {
                topic->get_partition(pid).ack(group_id, msg_id, offset);
                total_acked_.fetch_add(1);
            }
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "ACKED");
        }
        case CommandType::NACK: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t pid = r.read_i32();
            std::string group_id = r.read_str();
            std::string msg_id = r.read_str();
            std::string reason = r.read_str();

            if (auto* topic = topic_manager_.get_topic(topic_name)) {
                Message failed;
                if (topic->get_partition(pid).nack(group_id, msg_id, failed)) {
                    total_nacked_.fetch_add(1);
                    failed.headers["nack_reason"] = reason;
                    retry_scheduler_.schedule_retry_or_dlq(std::move(failed));
                }
            }
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "NACKED");
        }
        case CommandType::COMMIT_OFFSET: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t pid = r.read_i32();
            std::string group_id = r.read_str();
            int64_t offset = r.read_i64();
            if (auto* topic = topic_manager_.get_topic(topic_name)) {
                topic->get_partition(pid).commit_offset(group_id, offset);
            }
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "COMMITTED");
        }
        case CommandType::SEEK_OFFSET: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t pid = r.read_i32();
            std::string group_id = r.read_str();
            int64_t offset = r.read_i64();
            if (auto* topic = topic_manager_.get_topic(topic_name)) {
                topic->get_partition(pid).seek_offset(group_id, offset);
            }
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "SEEKED");
        }
        case CommandType::JOIN_GROUP: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            std::string group_id = r.read_str();
            std::string consumer_id = r.read_str();
            auto& topic = topic_manager_.create_or_get_topic(topic_name, 3, 1);
            topic.register_consumer(group_id, consumer_id);
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, "JOINED");
        }
        case CommandType::REPLICATE: {
            ByteReader r(data.data(), data.size());
            std::string topic_name = r.read_str();
            int32_t pid = r.read_i32();
            r.read_i64(); // leader_term
            int32_t msg_len = r.read_i32();
            Message msg = Message::deserialize(data.data() + (data.size() - msg_len), msg_len);
            auto& topic = topic_manager_.create_or_get_topic(topic_name, std::max(3, pid + 1), 1);
            int64_t offset = topic.get_partition(pid).append(msg);
            ByteWriter w;
            w.write_i64(offset);
            return FrameCodec::write_frame(fd, CommandType::REPLICATE_ACK, frame.correlation_id, w.data());
        }
        case CommandType::HEARTBEAT: {
            ByteReader r(data.data(), data.size());
            std::string leader_id = r.read_str();
            int64_t term = r.read_i64();
            consensus_manager_.on_heartbeat(leader_id, term);
            return true;
        }
        case CommandType::LEADER_ELECTION: {
            ByteReader r(data.data(), data.size());
            std::string candidate_id = r.read_str();
            int64_t term = r.read_i64();
            std::string type = r.read_str();
            consensus_manager_.on_election_message(candidate_id, term, type);
            return FrameCodec::write_string(fd, CommandType::OK, frame.correlation_id, node_id_);
        }
        case CommandType::METRICS_REQUEST: {
            return FrameCodec::write_string(fd, CommandType::METRICS_RESPONSE, frame.correlation_id,
                                            metrics_snapshot().to_json());
        }
        default:
            return FrameCodec::write_string(fd, CommandType::ERR, frame.correlation_id, "UNSUPPORTED_CMD");
    }
}

void BrokerNode::requeue_retry(const Message& msg) {
    if (auto* topic = topic_manager_.get_topic(msg.topic)) {
        Message copy = msg;
        topic->get_partition(msg.partition).append(copy);
    }
}

void BrokerNode::route_to_dlq(const Message& msg) {
    std::string dlq_name = msg.topic + ".dlq";
    auto& dlq = topic_manager_.create_or_get_topic(dlq_name, 1, 1);
    Message copy = msg;
    dlq.publish(copy);
    total_dlq_.fetch_add(1);
}

BrokerMetricsSnapshot BrokerNode::metrics_snapshot() const {
    BrokerMetricsSnapshot snap;
    snap.node_id = node_id_;
    snap.role = consensus_manager_.role_name();
    snap.term = consensus_manager_.current_term();
    snap.total_produced = total_produced_.load();
    snap.total_consumed = total_consumed_.load();
    snap.total_acked = total_acked_.load();
    snap.total_nacked = total_nacked_.load();
    snap.total_dlq = total_dlq_.load();
    snap.active_connections = server_.active_connections();

    auto topics = const_cast<topic::TopicManager&>(topic_manager_).all_topics();
    snap.topic_count = static_cast<int32_t>(topics.size());
    for (const auto* t : topics) {
        snap.topic_message_counts[t->name()] = t->total_messages();
        for (const auto& [k, v] : t->consumer_group_lags()) {
            snap.consumer_group_lag[k] = v;
        }
    }
    return snap;
}

} // namespace queueforge::broker
