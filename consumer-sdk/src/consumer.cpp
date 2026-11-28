#include "queueforge/consumer.hpp"

namespace queueforge::sdk {

using protocol::ByteReader;
using protocol::ByteWriter;
using protocol::CommandType;
using protocol::FrameCodec;

QueueForgeConsumer::QueueForgeConsumer(std::string host, int port, std::string group_id,
                                       std::string consumer_id, std::string auth_token)
    : host_(std::move(host)),
      port_(port),
      group_id_(std::move(group_id)),
      consumer_id_(std::move(consumer_id)),
      auth_token_(std::move(auth_token)) {}

QueueForgeConsumer::~QueueForgeConsumer() {
    disconnect();
}

bool QueueForgeConsumer::connect() {
    std::lock_guard<std::mutex> lock(mtx_);
    return ensure_connected();
}

void QueueForgeConsumer::disconnect() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (sock_ != INVALID_SOCK) {
        net::close_socket(sock_);
        sock_ = INVALID_SOCK;
    }
}

bool QueueForgeConsumer::ensure_connected() {
    if (sock_ != INVALID_SOCK) return true;
    sock_ = net::connect_tcp(host_, port_, 3000);
    if (sock_ == INVALID_SOCK) return false;

    if (!auth_token_.empty()) {
        ByteWriter w;
        w.write_str(auth_token_);
        uint64_t cid = corr_id_.fetch_add(1);
        if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::AUTH, cid, w.data())) {
            net::close_socket(sock_);
            sock_ = INVALID_SOCK;
            return false;
        }
        protocol::Frame resp;
        if (!FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) ||
            resp.command != CommandType::AUTH_RESPONSE || resp.payload.empty() || resp.payload[0] == 0) {
            net::close_socket(sock_);
            sock_ = INVALID_SOCK;
            return false;
        }
    }
    return true;
}

bool QueueForgeConsumer::subscribe(const std::string& topic) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;

    ByteWriter w;
    w.write_str(topic);
    w.write_str(group_id_);
    w.write_str(consumer_id_);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::JOIN_GROUP, cid, w.data())) {
        return false;
    }
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

std::vector<protocol::Message> QueueForgeConsumer::poll(const std::string& topic, int32_t max_messages) {
    std::lock_guard<std::mutex> lock(mtx_);
    std::vector<protocol::Message> out;
    if (!ensure_connected()) return out;

    ByteWriter w;
    w.write_str(topic);
    w.write_str(group_id_);
    w.write_str(consumer_id_);
    w.write_i32(max_messages);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::CONSUME, cid, w.data())) {
        return out;
    }

    protocol::Frame resp;
    if (!FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) ||
        resp.command != CommandType::CONSUME_RESPONSE) {
        return out;
    }

    ByteReader r(resp.payload.data(), resp.payload.size());
    int32_t count = r.read_i32();
    // Each serialized message is length-prefixed inside CONSUME_RESPONSE
    size_t cursor = 4;
    for (int32_t i = 0; i < count; ++i) {
        ByteReader len_reader(resp.payload.data() + cursor, 4);
        int32_t msg_len = len_reader.read_i32();
        cursor += 4;
        out.push_back(protocol::Message::deserialize(resp.payload.data() + cursor, static_cast<size_t>(msg_len)));
        cursor += static_cast<size_t>(msg_len);
    }
    return out;
}

bool QueueForgeConsumer::ack(const protocol::Message& msg) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;
    ByteWriter w;
    w.write_str(msg.topic);
    w.write_i32(msg.partition);
    w.write_str(group_id_);
    w.write_i64(msg.offset);
    w.write_str(msg.id);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::ACK, cid, w.data())) return false;
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

bool QueueForgeConsumer::nack(const protocol::Message& msg, const std::string& reason) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;
    ByteWriter w;
    w.write_str(msg.topic);
    w.write_i32(msg.partition);
    w.write_str(group_id_);
    w.write_str(msg.id);
    w.write_str(reason);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::NACK, cid, w.data())) return false;
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

bool QueueForgeConsumer::commit_offset(const std::string& topic, int32_t partition, int64_t offset) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;
    ByteWriter w;
    w.write_str(topic);
    w.write_i32(partition);
    w.write_str(group_id_);
    w.write_i64(offset);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::COMMIT_OFFSET, cid, w.data())) {
        return false;
    }
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

bool QueueForgeConsumer::seek_offset(const std::string& topic, int32_t partition, int64_t offset) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;
    ByteWriter w;
    w.write_str(topic);
    w.write_i32(partition);
    w.write_str(group_id_);
    w.write_i64(offset);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::SEEK_OFFSET, cid, w.data())) {
        return false;
    }
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

} // namespace queueforge::sdk
