#pragma once

#include "queueforge/broker/consensus/leader_election.hpp"
#include "queueforge/broker/networking/tcp_server.hpp"
#include "queueforge/broker/queue/message_queue.hpp"
#include "queueforge/broker/replication/replication_manager.hpp"
#include "queueforge/broker/security/security.hpp"
#include "queueforge/broker/topic/topic.hpp"
#include "queueforge/protocol.hpp"

#include <atomic>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace queueforge::broker {

struct BrokerMetricsSnapshot {
    std::string node_id;
    std::string role;
    int64_t term = 1;
    int64_t total_produced = 0;
    int64_t total_consumed = 0;
    int64_t total_acked = 0;
    int64_t total_nacked = 0;
    int64_t total_dlq = 0;
    int32_t active_connections = 0;
    int32_t topic_count = 0;
    std::map<std::string, int64_t> topic_message_counts;
    std::map<std::string, int64_t> consumer_group_lag;

    std::string to_json() const;
};

/**
 * Central QueueForge Broker Node orchestrating TCP networking, WAL storage,
 * partitioning, consumer groups, retries/DLQ, replication, consensus, and security.
 */
class BrokerNode {
public:
    BrokerNode(std::string node_id, int port, std::filesystem::path data_dir,
               std::vector<consensus::PeerAddress> peers = {},
               bool fsync_on_write = false, bool auth_required = false,
               int64_t rate_limit_per_sec = 100000);
    ~BrokerNode();

    bool start();
    void stop();

    bool handle_frame(const protocol::Frame& frame, socket_t client_sock,
                      bool& authenticated, const std::string& client_id);

    BrokerMetricsSnapshot metrics_snapshot() const;
    topic::TopicManager& topic_manager() { return topic_manager_; }
    const security::AuthManager& auth_manager() const { return auth_manager_; }
    const consensus::LeaderElectionManager& consensus_manager() const { return consensus_manager_; }
    int port() const { return server_.local_port(); }

private:
    void requeue_retry(const protocol::Message& msg);
    void route_to_dlq(const protocol::Message& msg);

    std::string node_id_;
    topic::TopicManager topic_manager_;
    consensus::LeaderElectionManager consensus_manager_;
    replication::ReplicationManager replication_manager_;
    security::AuthManager auth_manager_;
    security::RateLimiter rate_limiter_;
    queue::RetryScheduler retry_scheduler_;
    networking::TcpBrokerServer server_;

    std::atomic<int64_t> total_produced_{0};
    std::atomic<int64_t> total_consumed_{0};
    std::atomic<int64_t> total_acked_{0};
    std::atomic<int64_t> total_nacked_{0};
    std::atomic<int64_t> total_dlq_{0};
};

} // namespace queueforge::broker
