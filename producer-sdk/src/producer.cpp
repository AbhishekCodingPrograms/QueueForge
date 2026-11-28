#include "queueforge/producer.hpp"

namespace queueforge::sdk {

using protocol::ByteReader;
using protocol::ByteWriter;
using protocol::CommandType;
using protocol::FrameCodec;

QueueForgeProducer::QueueForgeProducer(std::string host, int port, std::string auth_token)
    : host_(std::move(host)), port_(port), auth_token_(std::move(auth_token)) {}

QueueForgeProducer::~QueueForgeProducer() {
    disconnect();
}

bool QueueForgeProducer::connect() {
    std::lock_guard<std::mutex> lock(mtx_);
    return ensure_connected();
}

void QueueForgeProducer::disconnect() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (sock_ != INVALID_SOCK) {
        net::close_socket(sock_);
        sock_ = INVALID_SOCK;
    }
}

bool QueueForgeProducer::ensure_connected() {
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

bool QueueForgeProducer::create_topic(const std::string& topic, int32_t partitions, int32_t replication_factor) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!ensure_connected()) return false;

    ByteWriter w;
    w.write_str(topic);
    w.write_i32(partitions);
    w.write_i32(replication_factor);
    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::CREATE_TOPIC, cid, w.data())) {
        return false;
    }
    protocol::Frame resp;
    return FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp) && resp.command == CommandType::OK;
}

ProduceResult QueueForgeProducer::send(const std::string& topic, const std::string& partition_key,
                                         const std::string& payload, bool require_ack, int32_t max_retries) {
    std::lock_guard<std::mutex> lock(mtx_);
    ProduceResult result;
    if (!ensure_connected()) {
        result.error = "CONNECTION_FAILED";
        return result;
    }

    ByteWriter w;
    w.write_str(topic);
    w.write_str(partition_key);
    w.write_str(payload);
    w.write_u8(require_ack ? 1 : 0);
    w.write_i32(max_retries);

    uint64_t cid = corr_id_.fetch_add(1);
    if (!FrameCodec::write_frame(static_cast<uintptr_t>(sock_), CommandType::PRODUCE, cid, w.data())) {
        net::close_socket(sock_);
        sock_ = INVALID_SOCK;
        result.error = "WRITE_FAILED";
        return result;
    }

    if (!require_ack) {
        result.ok = true;
        return result;
    }

    protocol::Frame resp;
    if (!FrameCodec::read_frame(static_cast<uintptr_t>(sock_), resp)) {
        net::close_socket(sock_);
        sock_ = INVALID_SOCK;
        result.error = "READ_FAILED";
        return result;
    }

    if (resp.command == CommandType::ERR) {
        result.error = std::string(resp.payload.begin(), resp.payload.end());
        return result;
    }

    if (resp.command == CommandType::PRODUCE_ACK) {
        ByteReader r(resp.payload.data(), resp.payload.size());
        result.ok = true;
        result.message_id = r.read_str();
        result.partition = r.read_i32();
        result.offset = r.read_i64();
    }
    return result;
}

} // namespace queueforge::sdk
