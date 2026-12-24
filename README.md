# QueueForge | Distributed Message Queue & Event Streaming Platform (C++20)

A from-scratch **distributed message broker and event streaming platform** built in **C++20** (TCP sockets, binary wire protocol, append-only Write-Ahead Log, consistent hashing, consumer groups, priority-queue retries, Dead-Letter Queues, leader election, and replication) with a **React + Tailwind CSS** Control Center.

## System Architecture

[![QueueForge system architecture: producer and consumer workflows, partitioned WAL storage, retries, replication, and monitoring](docs/queueforge-system-architecture.svg)](docs/queueforge-system-architecture.svg)

### End-to-end message flow

1. **Produce:** The Producer SDK sends a binary TCP request to the broker. The broker authenticates the client when enabled, applies producer rate limiting, selects a topic and partition, and appends the message to the partition WAL. If requested, the broker returns a `PRODUCE_ACK`.
2. **Consume:** The Consumer SDK joins a group and sends `CONSUME` requests. The broker reads the assigned partition WALs and returns a `CONSUME_RESPONSE` with a batch of messages.
3. **Acknowledge or retry:** The consumer sends `ACK` or `NACK` back to the broker. ACK updates the group's committed offset. NACK schedules an exponential-backoff retry in the original partition or routes the message to its companion `.dlq` topic when retries are exhausted.
4. **Replicate and recover:** A leader with replication enabled sends message copies to peers and receives replication acknowledgements. The election manager exchanges heartbeat and election messages. On restart, the broker scans WAL records, validates checksums and rebuilds its offset index.
5. **Monitor:** The React Control Center polls broker 1's HTTP API. Prometheus scrapes the three broker metrics endpoints, and Grafana visualizes the collected metrics.

The diagram describes the current prototype. Replication acknowledgements are not quorum-enforced, and consumer offsets and pending retries are in memory. The dashboard does not aggregate all brokers.

## Quick Start (Windows / MSYS2 g++ or Linux CMake)

### Build & Run Tests
```bash
mingw32-make -j4
./build/queueforge_tests.exe
./build/queueforge_ecommerce_demo.exe
./build/queueforge_benchmark.exe
```

### Start Broker + Admin Dashboard
```bash
# Terminal 1: Start C++ Broker (TCP :9092, HTTP API & Prometheus /metrics :8080)
./build/queueforge_broker.exe

# Terminal 2: Start React Admin Dashboard
cd admin-dashboard && npm install && npm run dev
```

### Docker 3-Node Cluster + Prometheus + Grafana
```bash
docker compose up --build
```

## Architecture Components
- `shared-protocol/`: Cross-platform Winsock2/POSIX TCP sockets, CRC32, binary `FrameCodec`
- `broker-core/`:
  - `networking/`: Multi-threaded TCP server
  - `storage/`: Append-only `WriteAheadLog` with CRC32 & crash tail truncation
  - `queue/`: Bounded FIFO `InMemoryMessageQueue` + `RetryScheduler` (min-heap exponential backoff)
  - `partition/`: `ConsistentHashRouter` (FNV-1a ring) & `Partition` (per-group offsets, ACK/NACK, seek/replay)
  - `topic/`: `Topic` & `TopicManager` (auto `.dlq` companion topics & consumer group rebalancing)
  - `consensus/` & `replication/`: Term-based `LeaderElectionManager` & `ReplicationManager`
  - `security/`: Token `AuthManager` & Token-Bucket `RateLimiter`
- `producer-sdk/` & `consumer-sdk/`: C++ client libraries
- `management-api/`: Scratch-built HTTP/1.1 REST & Prometheus `/metrics` server
- `admin-dashboard/`: React + Tailwind CSS live monitoring UI
- `docs/CODE_WALKTHROUGH.md`: Line-by-line explanation for interview prep
