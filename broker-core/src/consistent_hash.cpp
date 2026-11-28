#include "queueforge/broker/partition/consistent_hash.hpp"

#include <algorithm>

namespace queueforge::broker::partition {

ConsistentHashRouter::ConsistentHashRouter(int virtual_nodes, const std::vector<std::string>& nodes)
    : virtual_nodes_(virtual_nodes) {
    for (const auto& node : nodes) {
        add_node(node);
    }
}

uint64_t ConsistentHashRouter::fnv1a_hash(const std::string& key) {
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char c : key) {
        hash ^= c;
        hash *= 1099511628211ULL;
    }
    return hash;
}

void ConsistentHashRouter::add_node(const std::string& node) {
    std::lock_guard<std::mutex> lock(mtx_);
    for (int i = 0; i < virtual_nodes_; ++i) {
        ring_[fnv1a_hash(node + "#" + std::to_string(i))] = node;
    }
}

void ConsistentHashRouter::remove_node(const std::string& node) {
    std::lock_guard<std::mutex> lock(mtx_);
    for (int i = 0; i < virtual_nodes_; ++i) {
        ring_.erase(fnv1a_hash(node + "#" + std::to_string(i)));
    }
}

std::string ConsistentHashRouter::get_node(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mtx_);
    if (ring_.empty()) return "";
    uint64_t h = fnv1a_hash(key);
    auto it = ring_.lower_bound(h);
    if (it == ring_.end()) {
        it = ring_.begin(); // Wrap around the hash ring
    }
    return it->second;
}

int32_t ConsistentHashRouter::partition_for_key(const std::string& key, int32_t num_partitions) {
    if (num_partitions <= 1) return 0;
    return static_cast<int32_t>(fnv1a_hash(key) % static_cast<uint64_t>(num_partitions));
}

} // namespace queueforge::broker::partition
