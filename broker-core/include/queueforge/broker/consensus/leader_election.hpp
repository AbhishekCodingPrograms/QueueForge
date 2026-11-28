#pragma once

#include <atomic>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace queueforge::broker::consensus {

enum class NodeRole { LEADER, FOLLOWER, CANDIDATE };

struct PeerAddress {
    std::string node_id;
    std::string host;
    int port;
};

/**
 * Term-based Leader Election & Heartbeat Failover Manager (Bully/Raft-inspired).
 * - Leader sends periodic HEARTBEAT frames to followers.
 * - If a follower misses heartbeats beyond election_timeout_ms, it increments term
 *   and initiates a LEADER_ELECTION round.
 */
class LeaderElectionManager {
public:
    LeaderElectionManager(std::string node_id, std::vector<PeerAddress> peers);
    ~LeaderElectionManager();

    void start();
    void stop();

    void on_heartbeat(const std::string& leader_id, int64_t term);
    void on_election_message(const std::string& candidate_id, int64_t term, const std::string& type);
    void start_election();

    NodeRole role() const { return role_.load(); }
    bool is_leader() const { return role_.load() == NodeRole::LEADER; }
    std::string current_leader_id() const;
    int64_t current_term() const { return current_term_.load(); }
    std::string role_name() const;

private:
    void tick_loop();
    void send_heartbeats();
    void become_leader(int64_t term);

    std::string node_id_;
    std::vector<PeerAddress> peers_;
    std::atomic<NodeRole> role_{NodeRole::LEADER};
    mutable std::mutex state_mtx_;
    std::string current_leader_id_;
    std::atomic<int64_t> current_term_{1};
    std::atomic<int64_t> last_heartbeat_ms_{0};
    int64_t election_timeout_ms_ = 3000;
    std::atomic<bool> running_{false};
    std::thread worker_;
};

} // namespace queueforge::broker::consensus
