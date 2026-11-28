#pragma once

#include "queueforge/broker/consensus/leader_election.hpp"
#include "queueforge/protocol.hpp"

#include <vector>

namespace queueforge::broker::replication {

/**
 * Replicates leader-committed messages to follower brokers over TCP.
 */
class ReplicationManager {
public:
    explicit ReplicationManager(std::vector<consensus::PeerAddress> peers);

    int replicate(const std::string& topic, int32_t partition,
                  const protocol::Message& msg, int64_t leader_term) const;

private:
    std::vector<consensus::PeerAddress> peers_;
};

} // namespace queueforge::broker::replication
