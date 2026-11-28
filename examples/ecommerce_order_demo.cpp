#include "queueforge/broker/broker_node.hpp"
#include "queueforge/consumer.hpp"
#include "queueforge/producer.hpp"

#include <chrono>
#include <filesystem>
#include <iostream>
#include <thread>
#include <vector>

using namespace queueforge;

int main() {
    std::filesystem::path data_dir = "data/ecommerce-demo";
    std::filesystem::remove_all(data_dir);

    broker::BrokerNode broker("ecommerce-broker", 0, data_dir);
    broker.start();
    int port = broker.port();

    sdk::QueueForgeProducer order_api("127.0.0.1", port);
    order_api.create_topic("order.created", 3, 1);

    std::cout << "=== QueueForge E-Commerce Async Order Pipeline ===\n";
    for (int i = 1; i <= 5; ++i) {
        std::string key = "customer-" + std::to_string(i);
        std::string payload = "{\"orderId\":" + std::to_string(1000 + i) + ",\"amount\":49.99}";
        auto ack = order_api.send("order.created", key, payload, true, 1);
        std::cout << "[OrderAPI] Published order #" << (1000 + i)
                  << " -> partition=" << ack.partition << " offset=" << ack.offset << "\n";
    }

    std::vector<std::string> services = {
        "payment-service", "inventory-service", "email-service", "invoice-service", "delivery-service"
    };

    for (const auto& svc : services) {
        sdk::QueueForgeConsumer consumer("127.0.0.1", port, svc, svc + "-1");
        consumer.subscribe("order.created");
        auto msgs = consumer.poll("order.created", 10);
        std::cout << "[" << svc << "] Received " << msgs.size() << " events independently.\n";
        for (const auto& m : msgs) {
            if (svc == "payment-service" && m.payload.find("1003") != std::string::npos) {
                std::cout << "  -> Simulating payment gateway timeout on order 1003 -> NACK (retry)\n";
                consumer.nack(m, "gateway_timeout");
            } else {
                consumer.ack(m);
            }
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    auto snap = broker.metrics_snapshot();
    std::cout << "\nBroker Metrics Snapshot:\n" << snap.to_json() << "\n";

    broker.stop();
    std::filesystem::remove_all(data_dir);
    return 0;
}
