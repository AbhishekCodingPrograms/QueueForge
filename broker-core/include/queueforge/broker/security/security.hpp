#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace queueforge::broker::security {

/**
 * Token-based authentication and role-based access control (ADMIN, PRODUCER, CONSUMER).
 */
class AuthManager {
public:
    explicit AuthManager(bool auth_required);

    void register_token(const std::string& token, const std::string& role);
    std::string authenticate(const std::string& token) const;
    bool is_auth_required() const { return auth_required_; }

private:
    bool auth_required_;
    mutable std::mutex mtx_;
    std::unordered_map<std::string, std::string> token_roles_;
};

/**
 * Token-Bucket Rate Limiter per client/topic to enforce backpressure.
 */
class RateLimiter {
public:
    explicit RateLimiter(int64_t max_tokens_per_sec);

    bool allow(const std::string& key);

private:
    struct Bucket {
        int64_t capacity;
        int64_t tokens;
        int64_t last_refill_ns;
        std::mutex mtx;
        explicit Bucket(int64_t cap);
        bool try_consume();
    };

    int64_t max_tokens_per_sec_;
    std::mutex map_mtx_;
    std::unordered_map<std::string, std::unique_ptr<Bucket>> buckets_;
};

} // namespace queueforge::broker::security
