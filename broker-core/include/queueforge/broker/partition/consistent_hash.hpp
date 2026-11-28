#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace queueforge::broker::partition {

/**
 * Consistent Hashing ring with virtual nodes for balanced broker & partition routing.
 */
class ConsistentHashRouter {
public:
    ConsistentHashRouter(int virtual_nodes, const std::vector<std::string>& nodes);

    void add_node(const std::string& node);
    void remove_node(const std::string& node);
    std::string get_node(const std::string& key) const;

    static int32_t partition_for_key(const std::string& key, int32_t num_partitions);
    static uint64_t fnv1a_hash(const std::string& key);

private:
    int virtual_nodes_;
    std::map<uint64_t, std::string> ring_;
    mutable std::mutex mtx_;
};

} // namespace queueforge::broker::partition
