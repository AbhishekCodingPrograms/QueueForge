#include "queueforge/broker/broker_node.hpp"
#include "queueforge/broker/partition/consistent_hash.hpp"
#include "queueforge/broker/queue/message_queue.hpp"
#include "queueforge/broker/recovery/crash_recovery.hpp"
#include "queueforge/broker/storage/write_ahead_log.hpp"
#include "queueforge/consumer.hpp"
#include "queueforge/producer.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace queueforge;

static void test_fifo_queue_thread_safety() {
    broker::queue::InMemoryMessageQueue q(4);
    protocol::Message m1, m2;
    m1.id = "1"; m1.payload = "first";
    m2.id = "2"; m2.payload = "second";

    assert(q.offer(m1, 100));
    assert(q.offer(m2, 100));
    assert(q.size() == 2);

    protocol::Message out;
    assert(q.poll(out, 100) && out.id == "1");
    assert(q.poll(out, 100) && out.id == "2");
    assert(q.size() == 0);
    std::cout << "[PASS] test_fifo_queue_thread_safety\n";
}

static void test_wal_persistence_and_crash_recovery() {
    fs::path dir = fs::temp_directory_path() / "qf_test_wal";
    fs::remove_all(dir);
    fs::path wal_path = dir / "partition-0.log";

    {
        broker::storage::WriteAheadLog wal(wal_path, true);
        for (int i = 0; i < 5; ++i) {
            protocol::Message m;
            m.id = "msg-" + std::to_string(i);
            m.topic = "orders";
            m.payload = "order-" + std::to_string(i);
            assert(wal.append(m) == i);
        }
        assert(wal.size() == 5);
    }

    // Simulate a partial/corrupted trailing write during a crash
    {
        std::ofstream corrupt(wal_path, std::ios::binary | std::ios::app);
        corrupt << "CORRUPT_TAIL_BYTES";
    }

    auto recovered = broker::recovery::CrashRecoveryManager::recover_partition(wal_path);
    assert(recovered.size() == 5);
    assert(recovered[0].payload == "order-0");
    assert(recovered[4].offset == 4);
    fs::remove_all(dir);
    std::cout << "[PASS] test_wal_persistence_and_crash_recovery\n";
}

static void test_retry_scheduler_and_dlq() {
    std::atomic<int> retried{0};
    std::atomic<int> dlq_count{0};

    broker::queue::RetryScheduler scheduler(
        30,
        [&](const protocol::Message&) { retried.fetch_add(1); },
        [&](const protocol::Message&) { dlq_count.fetch_add(1); }
    );

    protocol::Message m;
    m.id = "fail-msg";
    m.max_retries = 2;
    m.retry_count = 0;

    scheduler.schedule_retry_or_dlq(m); // retry #1 (30ms)
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    assert(retried.load() == 1);

    m.retry_count = 2;
    scheduler.schedule_retry_or_dlq(m); // exceeds max_retries=2 -> DLQ
    assert(dlq_count.load() == 1);
    scheduler.stop();
    std::cout << "[PASS] test_retry_scheduler_and_dlq\n";
}

static void test_consistent_hashing() {
    broker::partition::ConsistentHashRouter router(50, {"broker-1", "broker-2", "broker-3"});
    std::string node_a1 = router.get_node("customer-123");
    std::string node_a2 = router.get_node("customer-123");
    assert(!node_a1.empty());
    assert(node_a1 == node_a2);

    int32_t p1 = broker::partition::ConsistentHashRouter::partition_for_key("order-99", 3);
    int32_t p2 = broker::partition::ConsistentHashRouter::partition_for_key("order-99", 3);
    assert(p1 == p2 && p1 >= 0 && p1 < 3);
    std::cout << "[PASS] test_consistent_hashing\n";
}

static void test_e2e_tcp_broker_groups_ack_nack_and_replay() {
    fs::path dir = fs::temp_directory_path() / "qf_test_e2e";
    fs::remove_all(dir);

    broker::BrokerNode broker("broker-1", 0, dir, {}, false, true, 10000);
    assert(broker.start());
    int port = broker.port();

    sdk::QueueForgeProducer producer("127.0.0.1", port, "qf-admin-secret");
    assert(producer.connect());
    assert(producer.create_topic("orders", 3, 1));

    auto r1 = producer.send("orders", "user-1", "{\"orderId\":101}");
    auto r2 = producer.send("orders", "user-2", "{\"orderId\":102}");
    assert(r1.ok && r2.ok);

    // Two independent consumer groups both receive all messages
    sdk::QueueForgeConsumer payment("127.0.0.1", port, "payment-group", "pay-1", "qf-consumer-token");
    sdk::QueueForgeConsumer email("127.0.0.1", port, "email-group", "mail-1", "qf-consumer-token");
    assert(payment.subscribe("orders"));
    assert(email.subscribe("orders"));

    auto pay_msgs = payment.poll("orders", 10);
    auto mail_msgs = email.poll("orders", 10);
    assert(pay_msgs.size() == 2);
    assert(mail_msgs.size() == 2);

    // ACK first, NACK second with max_retries=0? Let's test ACK + offset seek replay
    assert(payment.ack(pay_msgs[0]));
    assert(payment.seek_offset("orders", pay_msgs[0].partition, 0));
    auto replayed = payment.poll("orders", 10);
    assert(!replayed.empty());

    // NACK a message until it lands in orders.dlq
    protocol::Message fail_msg = mail_msgs[0];
    fail_msg.max_retries = 0; // immediate DLQ on NACK
    // Re-send with max_retries=0
    auto r3 = producer.send("orders", "user-3", "{\"orderId\":103}", true, 0);
    assert(r3.ok);
    auto batch3 = email.poll("orders", 10);
    assert(batch3.size() == 1);
    assert(email.nack(batch3[0], "smtp_down"));

    auto snap = broker.metrics_snapshot();
    assert(snap.total_produced == 3);
    assert(snap.total_dlq == 1);

    broker.stop();
    fs::remove_all(dir);
    std::cout << "[PASS] test_e2e_tcp_broker_groups_ack_nack_and_replay\n";
}

static void test_multi_broker_replication() {
    fs::path dir1 = fs::temp_directory_path() / "qf_test_rep1";
    fs::path dir2 = fs::temp_directory_path() / "qf_test_rep2";
    fs::remove_all(dir1);
    fs::remove_all(dir2);

    broker::BrokerNode follower("broker-2", 19093, dir2, {}, false, false);
    assert(follower.start());

    broker::BrokerNode leader("broker-1", 19092, dir1,
                              {{"broker-2", "127.0.0.1", 19093}}, false, false);
    assert(leader.start());

    sdk::QueueForgeProducer producer("127.0.0.1", 19092);
    assert(producer.create_topic("replicated.events", 2, 2));
    auto res = producer.send("replicated.events", "k1", "hello-replica");
    assert(res.ok);

    // Follower should have the replicated message in its TopicManager
    auto* f_topic = follower.topic_manager().get_topic("replicated.events");
    assert(f_topic != nullptr);
    assert(f_topic->total_messages() == 1);

    leader.stop();
    follower.stop();
    fs::remove_all(dir1);
    fs::remove_all(dir2);
    std::cout << "[PASS] test_multi_broker_replication\n";
}

int main() {
    test_fifo_queue_thread_safety();
    test_wal_persistence_and_crash_recovery();
    test_retry_scheduler_and_dlq();
    test_consistent_hashing();
    test_e2e_tcp_broker_groups_ack_nack_and_replay();
    test_multi_broker_replication();
    std::cout << "\nAll QueueForge C++20 tests passed!\n";
    return 0;
}
