#include "queueforge/broker/queue/message_queue.hpp"

#include <stdexcept>

namespace queueforge::broker::queue {

InMemoryMessageQueue::InMemoryMessageQueue(size_t capacity) : capacity_(capacity) {
    if (capacity == 0) {
        throw std::invalid_argument("Queue capacity must be greater than 0");
    }
}

bool InMemoryMessageQueue::offer(const protocol::Message& msg, int64_t timeout_ms) {
    std::unique_lock<std::mutex> lock(mtx_);
    // Wait until there is space in the bounded FIFO queue or timeout expires (backpressure)
    if (!not_full_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                            [this] { return queue_.size() < capacity_; })) {
        return false;
    }
    queue_.push_back(msg);
    not_empty_.notify_one();
    return true;
}

bool InMemoryMessageQueue::poll(protocol::Message& out_msg, int64_t timeout_ms) {
    std::unique_lock<std::mutex> lock(mtx_);
    if (!not_empty_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                             [this] { return !queue_.empty(); })) {
        return false;
    }
    out_msg = std::move(queue_.front());
    queue_.pop_front();
    not_full_.notify_one();
    return true;
}

size_t InMemoryMessageQueue::size() const {
    std::lock_guard<std::mutex> lock(mtx_);
    return queue_.size();
}

RetryScheduler::RetryScheduler(int64_t base_delay_ms, Handler retry_handler, Handler dlq_handler)
    : base_delay_ms_(base_delay_ms),
      retry_handler_(std::move(retry_handler)),
      dlq_handler_(std::move(dlq_handler)),
      worker_(&RetryScheduler::run_loop, this) {}

RetryScheduler::~RetryScheduler() {
    stop();
}

void RetryScheduler::stop() {
    if (running_.exchange(false)) {
        cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
    }
}

void RetryScheduler::schedule_retry_or_dlq(protocol::Message msg) {
    int32_t next_attempt = msg.retry_count + 1;
    if (next_attempt > msg.max_retries) {
        // Exhausted all retries: route permanently failed message to Dead-Letter Queue
        if (dlq_handler_) {
            dlq_handler_(msg);
        }
        return;
    }
    // Exponential backoff: base_delay * 2^(attempt - 1)
    int64_t delay_ms = base_delay_ms_ * (1LL << (next_attempt - 1));
    msg.retry_count = next_attempt;
    msg.next_retry_at_ms = protocol::current_time_ms() + delay_ms;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        pq_.push(std::move(msg));
    }
    cv_.notify_one();
}

size_t RetryScheduler::pending_count() const {
    std::lock_guard<std::mutex> lock(mtx_);
    return pq_.size();
}

void RetryScheduler::run_loop() {
    while (running_.load()) {
        std::vector<protocol::Message> due_messages;
        {
            std::unique_lock<std::mutex> lock(mtx_);
            cv_.wait_for(lock, std::chrono::milliseconds(30), [this] {
                return !running_.load() || !pq_.empty();
            });
            int64_t now = protocol::current_time_ms();
            while (!pq_.empty() && pq_.top().next_retry_at_ms <= now) {
                due_messages.push_back(pq_.top());
                pq_.pop();
            }
        }
        for (const auto& msg : due_messages) {
            if (retry_handler_) {
                retry_handler_(msg);
            }
        }
    }
}

} // namespace queueforge::broker::queue
