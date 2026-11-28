# QueueForge | Distributed Message Queue & Event Streaming Platform (C++20)

A from-scratch **distributed message broker and event streaming platform** built in **C++20** (TCP sockets, binary wire protocol, append-only Write-Ahead Log, consistent hashing, consumer groups, priority-queue retries, Dead-Letter Queues, leader election, and replication) with a **React + Tailwind CSS** Control Center.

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

## Architecture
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
