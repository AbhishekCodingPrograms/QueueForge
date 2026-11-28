#include "queueforge/broker/replication/replication_manager.hpp"
#include "queueforge/net_compat.hpp"

namespace queueforge::broker::replication {

ReplicationManager::ReplicationManager(std::vector<consensus::PeerAddress> peers)
    : peers_(std::move(peers)) {}

int ReplicationManager::replicate(const std::string& topic, int32_t partition,
                                  const protocol::Message& msg, int64_t leader_term) const {
    if (peers_.empty()) return 0;

    protocol::ByteWriter w;
    w.write_str(topic);
    w.write_i32(partition);
    w.write_i64(leader_term);
    auto msg_bytes = msg.serialize();
    w.write_i32(static_cast<int32_t>(msg_bytes.size()));
    std::vector<uint8_t> frame_payload = w.take();
    frame_payload.insert(frame_payload.end(), msg_bytes.begin(), msg_bytes.end());

    int acks = 0;
    for (const auto& peer : peers_) {
        socket_t sock = net::connect_tcp(peer.host, peer.port, 800);
        if (sock == INVALID_SOCK) continue;

        if (protocol::FrameCodec::write_frame(static_cast<uintptr_t>(sock),
                                              protocol::CommandType::REPLICATE, 0, frame_payload)) {
            protocol::Frame resp;
            if (protocol::FrameCodec::read_frame(static_cast<uintptr_t>(sock), resp) &&
                resp.command == protocol::CommandType::REPLICATE_ACK) {
                acks++;
            }
        }
        net::close_socket(sock);
    }
    return acks;
}

} // namespace queueforge::broker::replication
