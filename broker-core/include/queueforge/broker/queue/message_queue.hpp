#pragma once

#include "queueforge/protocol.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace queueforge::broker::queue {

/**
 * Thread-safe bounded FIFO message queue using std::mutex and std::condition_variable.
 */
class InMemoryMessageQueue {
public:
    explicit InMemoryMessageQueue(size_t capacity);

    bool offer(const protocol::Message& msg, int64_t timeout_ms);
    bool poll(protocol::Message& out_msg, int64_t timeout_ms);
    size_t size() const;

private:
    size_t capacity_;
    std::deque<protocol::Message> queue_;
    mutable std::mutex mtx_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
};

/**
 * PriorityQueue-backed exponential-backoff retry scheduler.
 * Routes messages exceeding max_retries to the Dead-Letter Queue (DLQ) handler.
 */
class RetryScheduler {
public:
    using Handler = std::function<void(const protocol::Message&)>;

    RetryScheduler(int64_t base_delay_ms, Handler retry_handler, Handler dlq_handler);
    ~RetryScheduler();

    void schedule_retry_or_dlq(protocol::Message msg);
    size_t pending_count() const;
    void stop();

private:
    struct CompareRetry {
        bool operator()(const protocol::Message& a, const protocol::Message& b) const {
            return a.next_retry_at_ms > b.next_retry_at_ms; // min-heap by next_retry_at_ms
        }
    };

    void run_loop();

    int64_t base_delay_ms_;
    Handler retry_handler_;
    Handler dlq_handler_;
    std::priority_queue<protocol::Message, std::vector<protocol::Message>, CompareRetry> pq_;
    mutable std::mutex mtx_;
    std::condition_variable cv_;
    std::atomic<bool> running_{true};
    std::thread worker_;
};

} // namespace queueforge::broker::queue
