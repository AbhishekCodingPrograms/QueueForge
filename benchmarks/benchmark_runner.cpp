#include "queueforge/broker/broker_node.hpp"
#include "queueforge/producer.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

using namespace queueforge;

int main() {
    std::filesystem::path data_dir = "data/benchmark";
    std::filesystem::remove_all(data_dir);

    broker::BrokerNode broker("bench-broker", 0, data_dir, {}, false, false, 1000000);
    broker.start();
    int port = broker.port();

    {
        sdk::QueueForgeProducer setup("127.0.0.1", port);
        setup.create_topic("bench.events", 4, 1);
    }

    const int num_threads = 4;
    const int msgs_per_thread = 2500;
    const int total_msgs = num_threads * msgs_per_thread;

    std::vector<std::vector<double>> thread_latencies(num_threads);
    auto t_start = std::chrono::steady_clock::now();

    std::vector<std::thread> workers;
    for (int t = 0; t < num_threads; ++t) {
        workers.emplace_back([&, t]() {
            sdk::QueueForgeProducer prod("127.0.0.1", port);
            prod.connect();
            thread_latencies[t].reserve(msgs_per_thread);
            for (int i = 0; i < msgs_per_thread; ++i) {
                auto s = std::chrono::steady_clock::now();
                auto res = prod.send("bench.events", "k-" + std::to_string(i % 16),
                                     "{\"seq\":" + std::to_string(i) + "}", true);
                auto e = std::chrono::steady_clock::now();
                if (res.ok) {
                    double ms = std::chrono::duration<double, std::milli>(e - s).count();
                    thread_latencies[t].push_back(ms);
                }
            }
        });
    }
    for (auto& w : workers) w.join();

    auto t_end = std::chrono::steady_clock::now();
    double elapsed_sec = std::chrono::duration<double>(t_end - t_start).count();

    std::vector<double> all_lat;
    for (const auto& v : thread_latencies) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    double throughput = static_cast<double>(all_lat.size()) / elapsed_sec;
    double p50 = all_lat[all_lat.size() * 50 / 100];
    double p95 = all_lat[all_lat.size() * 95 / 100];
    double p99 = all_lat[all_lat.size() * 99 / 100];

    std::cout << "=== QueueForge C++20 Benchmark Results ===\n"
              << "Messages Sent : " << all_lat.size() << " / " << total_msgs << "\n"
              << "Threads       : " << num_threads << "\n"
              << "Elapsed       : " << elapsed_sec << " s\n"
              << "Throughput    : " << static_cast<int64_t>(throughput) << " msgs/sec\n"
              << "Latency p50   : " << p50 << " ms\n"
              << "Latency p95   : " << p95 << " ms\n"
              << "Latency p99   : " << p99 << " ms\n";

    broker.stop();
    std::filesystem::remove_all(data_dir);
    return 0;
}
