#include "queueforge/broker/security/security.hpp"

#include <algorithm>
#include <chrono>

namespace queueforge::broker::security {

AuthManager::AuthManager(bool auth_required) : auth_required_(auth_required) {
    token_roles_["qf-admin-secret"] = "ADMIN";
    token_roles_["qf-producer-token"] = "PRODUCER";
    token_roles_["qf-consumer-token"] = "CONSUMER";
}

void AuthManager::register_token(const std::string& token, const std::string& role) {
    std::lock_guard<std::mutex> lock(mtx_);
    token_roles_[token] = role;
}

std::string AuthManager::authenticate(const std::string& token) const {
    if (!auth_required_) return "ADMIN";
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = token_roles_.find(token);
    return (it != token_roles_.end()) ? it->second : "";
}

static int64_t steady_now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

RateLimiter::Bucket::Bucket(int64_t cap)
    : capacity(cap), tokens(cap), last_refill_ns(steady_now_ns()) {}

bool RateLimiter::Bucket::try_consume() {
    std::lock_guard<std::mutex> lock(mtx);
    int64_t now = steady_now_ns();
    int64_t elapsed = now - last_refill_ns;
    int64_t refill = (elapsed * capacity) / 1000000000LL;
    if (refill > 0) {
        tokens = std::min(capacity, tokens + refill);
        last_refill_ns = now;
    }
    if (tokens > 0) {
        tokens--;
        return true;
    }
    return false;
}

RateLimiter::RateLimiter(int64_t max_tokens_per_sec) : max_tokens_per_sec_(max_tokens_per_sec) {}

bool RateLimiter::allow(const std::string& key) {
    if (max_tokens_per_sec_ <= 0) return true;
    Bucket* bucket_ptr = nullptr;
    {
        std::lock_guard<std::mutex> lock(map_mtx_);
        auto& ptr = buckets_[key];
        if (!ptr) {
            ptr = std::make_unique<Bucket>(max_tokens_per_sec_);
        }
        bucket_ptr = ptr.get();
    }
    return bucket_ptr->try_consume();
}

} // namespace queueforge::broker::security
