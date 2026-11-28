#include "queueforge/broker/consensus/leader_election.hpp"
#include "queueforge/net_compat.hpp"
#include "queueforge/protocol.hpp"

#include <chrono>

namespace queueforge::broker::consensus {

LeaderElectionManager::LeaderElectionManager(std::string node_id, std::vector<PeerAddress> peers)
    : node_id_(std::move(node_id)), peers_(std::move(peers)) {
    last_heartbeat_ms_.store(protocol::current_time_ms());
    if (peers_.empty()) {
        role_.store(NodeRole::LEADER);
        current_leader_id_ = node_id_;
    } else {
        std::string min_id = node_id_;
        for (const auto& p : peers_) {
            if (p.node_id < min_id) min_id = p.node_id;
        }
        current_leader_id_ = min_id;
        role_.store(min_id == node_id_ ? NodeRole::LEADER : NodeRole::FOLLOWER);
    }
}

LeaderElectionManager::~LeaderElectionManager() {
    stop();
}

void LeaderElectionManager::start() {
    if (peers_.empty() || running_.exchange(true)) return;
    last_heartbeat_ms_.store(protocol::current_time_ms());
    worker_ = std::thread(&LeaderElectionManager::tick_loop, this);
}

void LeaderElectionManager::stop() {
    if (running_.exchange(false) && worker_.joinable()) {
        worker_.join();
    }
}

void LeaderElectionManager::tick_loop() {
    while (running_.load()) {
        if (role_.load() == NodeRole::LEADER) {
            send_heartbeats();
        } else {
            int64_t elapsed = protocol::current_time_ms() - last_heartbeat_ms_.load();
            if (elapsed > election_timeout_ms_) {
                start_election();
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
}

void LeaderElectionManager::send_heartbeats() {
    protocol::ByteWriter w;
    w.write_str(node_id_);
    w.write_i64(current_term_.load());
    auto payload = w.take();

    for (const auto& peer : peers_) {
        socket_t sock = net::connect_tcp(peer.host, peer.port, 400);
        if (sock != INVALID_SOCK) {
            protocol::FrameCodec::write_frame(static_cast<uintptr_t>(sock),
                                              protocol::CommandType::HEARTBEAT, 0, payload);
            net::close_socket(sock);
        }
    }
}

void LeaderElectionManager::start_election() {
    role_.store(NodeRole::CANDIDATE);
    int64_t new_term = current_term_.fetch_add(1) + 1;

    protocol::ByteWriter w;
    w.write_str(node_id_);
    w.write_i64(new_term);
    w.write_str("ELECTION");
    auto payload = w.take();

    bool higher_alive = false;
    for (const auto& peer : peers_) {
        if (peer.node_id > node_id_) {
            socket_t sock = net::connect_tcp(peer.host, peer.port, 400);
            if (sock != INVALID_SOCK) {
                if (protocol::FrameCodec::write_frame(static_cast<uintptr_t>(sock),
                                                      protocol::CommandType::LEADER_ELECTION, 0, payload)) {
                    protocol::Frame resp;
                    if (protocol::FrameCodec::read_frame(static_cast<uintptr_t>(sock), resp) &&
                        resp.command == protocol::CommandType::OK) {
                        higher_alive = true;
                    }
                }
                net::close_socket(sock);
            }
        }
    }

    if (!higher_alive) {
        become_leader(new_term);
    }
}

void LeaderElectionManager::become_leader(int64_t term) {
    role_.store(NodeRole::LEADER);
    {
        std::lock_guard<std::mutex> lock(state_mtx_);
        current_leader_id_ = node_id_;
    }
    last_heartbeat_ms_.store(protocol::current_time_ms());

    protocol::ByteWriter w;
    w.write_str(node_id_);
    w.write_i64(term);
    w.write_str("COORDINATOR");
    auto payload = w.take();

    for (const auto& peer : peers_) {
        socket_t sock = net::connect_tcp(peer.host, peer.port, 400);
        if (sock != INVALID_SOCK) {
            protocol::FrameCodec::write_frame(static_cast<uintptr_t>(sock),
                                              protocol::CommandType::LEADER_ELECTION, 0, payload);
            net::close_socket(sock);
        }
    }
}

void LeaderElectionManager::on_heartbeat(const std::string& leader_id, int64_t term) {
    if (term >= current_term_.load()) {
        current_term_.store(term);
        {
            std::lock_guard<std::mutex> lock(state_mtx_);
            current_leader_id_ = leader_id;
        }
        role_.store(NodeRole::FOLLOWER);
        last_heartbeat_ms_.store(protocol::current_time_ms());
    }
}

void LeaderElectionManager::on_election_message(const std::string& candidate_id, int64_t term,
                                                const std::string& type) {
    if (type == "COORDINATOR" && term >= current_term_.load()) {
        current_term_.store(term);
        {
            std::lock_guard<std::mutex> lock(state_mtx_);
            current_leader_id_ = candidate_id;
        }
        role_.store(NodeRole::FOLLOWER);
        last_heartbeat_ms_.store(protocol::current_time_ms());
    } else if (type == "ELECTION" && node_id_ > candidate_id) {
        start_election();
    }
}

std::string LeaderElectionManager::current_leader_id() const {
    std::lock_guard<std::mutex> lock(state_mtx_);
    return current_leader_id_;
}

std::string LeaderElectionManager::role_name() const {
    switch (role_.load()) {
        case NodeRole::LEADER: return "LEADER";
        case NodeRole::FOLLOWER: return "FOLLOWER";
        case NodeRole::CANDIDATE: return "CANDIDATE";
    }
    return "UNKNOWN";
}

} // namespace queueforge::broker::consensus
