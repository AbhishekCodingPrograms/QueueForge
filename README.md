# QueueForge

### Distributed Message Queue & Event Streaming Platform

[![QueueForge CI](https://github.com/AbhishekCodingPrograms/QueueForge/actions/workflows/ci.yml/badge.svg)](https://github.com/AbhishekCodingPrograms/QueueForge/actions/workflows/ci.yml)
![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white)
![React](https://img.shields.io/badge/React-18-087EA4?logo=react&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

QueueForge is a from-scratch distributed message broker and event streaming prototype built in **C++20**. It combines a custom TCP binary protocol, partitioned append-only storage, independent consumer groups, acknowledgement-based retries, leader election, peer replication and a React-based management dashboard.

It demonstrates how event-driven systems work internally, from socket communication and persistent logs to message routing, failure recovery and observability, without relying on an external message broker.

**Author:** [Abhishek Maurya](https://github.com/AbhishekCodingPrograms) · **License:** MIT · **Project status:** Educational / systems-engineering prototype

## Contents

- [Features](#features)
- [System architecture](#system-architecture)
- [Message workflow](#message-workflow)
- [Technology stack](#technology-stack)
- [Installation and quick start](#installation-and-quick-start)
- [Configuration](#configuration)
- [C++ SDK documentation](#c-sdk-documentation)
- [HTTP management API](#http-management-api)
- [Binary TCP protocol](#binary-tcp-protocol)
- [Storage and delivery semantics](#storage-and-delivery-semantics)
- [Cluster and monitoring](#cluster-and-monitoring)
- [Benchmark](#benchmark)
- [Testing and CI](#testing-and-ci)
- [Project structure](#project-structure)
- [Limitations and roadmap](#limitations-and-roadmap)
- [Contributing](#contributing)
- [License](#license)

## Features

| Area | Implemented capabilities |
| --- | --- |
| Networking | Cross-platform TCP sockets (Winsock2 / POSIX), multithreaded broker and a custom length-prefixed binary protocol |
| Publishing | Producer SDK, explicit or automatic topic creation, optional producer acknowledgement and configurable retry count |
| Partitions | FNV-1a hash-modulo routing for keyed messages, round-robin routing without keys, independent partition offsets |
| Storage | Append-only write-ahead logs (WAL), CRC32 record checks, indexed reads and startup recovery |
| Consumers | Pull-based batch consumption, independent consumer groups, deterministic partition assignment and per-group in-memory offsets |
| Failure handling | Manual ACK/NACK, exponential-backoff retry scheduling, dead-letter topics and replay using offset seek |
| Clustering | Custom term-based leader election, node heartbeats and conditional peer replication |
| Security | Optional token authentication and token-bucket rate limiting on produce requests |
| Observability | HTTP/1.1 management API, React control center, Prometheus metrics and Grafana-compatible monitoring |
| Engineering | CMake and Makefile builds, Docker Compose, unit and integration tests, benchmark executable and GitHub Actions CI |

The project also includes a virtual-node consistent hashing ring and a bounded blocking FIFO queue utility. Normal topic publishing uses hash-modulo partition selection and WAL storage, not the separate FIFO utility or the ring for broker placement.

## System architecture

[![QueueForge system architecture: client SDKs, broker, partition WALs, consumer groups, retries, cluster replication and observability](docs/queueforge-system-architecture.svg)](docs/queueforge-system-architecture.svg)

*Click the diagram to open the full-resolution, scalable SVG.*

### Architecture layers

| Layer | Responsibility |
| --- | --- |
| Client SDKs | Encode producer and consumer commands, manage TCP connections and decode responses |
| Shared protocol | FrameCodec, binary serialization, socket compatibility and CRC32 |
| Broker core | Dispatch requests, manage topics and partitions, coordinate replication, retries and authentication |
| Persistence | Store messages, assign offsets, rebuild the index after restart |
| Management | Expose broker status, topic statistics, consumer lag and Prometheus counters |
| Deployment | Run three broker containers with persistent volumes, Prometheus and Grafana |

## Message workflow

1. **Connect and publish:** The Producer SDK connects to the broker, optionally authenticates, and sends a `PRODUCE` command containing a topic, key and payload.
2. **Route and persist:** The broker checks the producer rate limit, creates or locates the topic, selects a partition and writes the serialized message to its WAL.
3. **Replicate and acknowledge:** If the receiving broker is the leader and the topic replication factor is greater than one, the broker attempts to copy the message to configured peers. The producer receives `PRODUCE_ACK` when requested. This acknowledgement is not contingent on a replica quorum.
4. **Consume:** A Consumer SDK registers with a group, polls assigned partitions and receives a batch of serialized messages. Other groups can independently read the same stream.
5. **Acknowledge:** The consumer sends `ACK` after processing. The broker removes the corresponding in-flight entry and advances the group's committed offset.
6. **Retry or isolate:** A `NACK` schedules a retry with exponential backoff. Due retries append to the original partition. Once the configured retry budget is exhausted, the message is published to the companion `<topic>.dlq`.
7. **Replay and recover:** Consumers may seek to an earlier offset. On broker restart, existing WAL files are scanned to restore the record index and next offsets.
8. **Observe:** The management API exposes broker metrics and topic details to the dashboard and monitoring tools.

### Example: asynchronous e-commerce order processing

```mermaid
flowchart LR
    A[Order API] --> B[Producer SDK]
    B --> C[order.created topic]
    C --> D[Payment group]
    C --> E[Inventory group]
    C --> F[Email group]
    C --> G[Invoice group]
    C --> H[Delivery group]
    D -->|Failed processing| I[Retry scheduler]
    I -->|Retry| C
    I -->|Exhausted| J[order.created.dlq]
```

The [e-commerce demo](examples/ecommerce_order_demo.cpp) publishes five order events and demonstrates five independent consumer groups, successful acknowledgements and a simulated payment failure.

## Technology stack

| Technology | Usage |
| --- | --- |
| C++20 / STL | Broker, SDKs, binary protocol and concurrency |
| POSIX sockets / Winsock2 | TCP and HTTP communication |
| Standard C++ filesystem and streams | File-based message persistence |
| React 18, Vite 5 | Management dashboard and frontend build |
| Tailwind CSS 3, Lucide React | Dashboard styling and icons |
| CMake 3.20+, GNU Make | Native builds and test targets |
| Docker, Docker Compose | Multi-node container deployment |
| Prometheus, Grafana | Metrics collection and visualization |
| GitHub Actions, CTest | Continuous integration and test execution |

## Installation and quick start

### Prerequisites

- Git
- C++ compiler with C++20 support (GCC, Clang or a compatible toolchain)
- CMake 3.20+ **or** GNU Make
- Node.js 20 and npm for the dashboard
- Docker and Docker Compose v2 for the cluster option

### 1. Clone the repository

```bash
git clone https://github.com/AbhishekCodingPrograms/QueueForge.git
cd QueueForge
```

### 2. Build on Linux with CMake

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

Or use GNU Make:

```bash
make -j4
make test
```

### 3. Build on Windows using MSYS2 / MinGW

Open an MSYS2 UCRT64 or MinGW64 terminal with a matching C++20 compiler and make tool installed.

```bash
mingw32-make -j4
./build/queueforge_tests.exe
```

For the CMake route, adapt the executable path to your chosen generator; multi-configuration generators may put executables under `build/Release/`.

### 4. Run a standalone broker

Linux:

```bash
./build/queueforge_broker
```

Windows (Makefile build):

```bash
./build/queueforge_broker.exe
```

The default TCP broker listens on port `9092` and the HTTP management server listens on port `8080`.

### 5. Start the dashboard

In a separate terminal, from the repository root:

```bash
cd admin-dashboard
npm ci
npm run dev
```

Open the local URL printed by Vite (normally [http://localhost:5173](http://localhost:5173)). The dashboard polls `http://localhost:8080` every two seconds. To build the static dashboard:

```bash
npm run build
```

### 6. Run the included demo

From the repository root:

```bash
./build/queueforge_ecommerce_demo
```

On Windows, append `.exe` to the executable name. The demo starts its own temporary broker on a dynamically selected port, publishes messages and prints a metrics snapshot. It resets and removes its dedicated `data/ecommerce-demo` directory.

### 7. Run the Docker cluster

```bash
docker compose up --build -d
docker compose ps
docker compose logs -f broker-1
```

Use the dashboard start instructions above; the React frontend is not packaged as a Compose service. View the service ports in [Cluster and monitoring](#cluster-and-monitoring).

Stop the cluster without deleting its volumes:

```bash
docker compose down
```

> The Makefile's `clean` target removes both the build directory and local `data/` directory. Do not use it if you need to keep existing broker logs. Docker container volumes are also lost if you explicitly remove them.

## Configuration

The broker reads the following environment variables at startup.

| Variable | Default | Description |
| --- | --- | --- |
| `BROKER_NODE_ID` | `broker-1` | Node identifier |
| `BROKER_PORT` | `9092` | Binary TCP listener |
| `HTTP_PORT` | `8080` | REST and metrics listener |
| `BROKER_DATA_DIR` | `data/<node-id>` | Per-node WAL directory |
| `BROKER_PEERS` | Empty | Comma-separated peer entries in `node-id@host:port` format |
| `BROKER_FSYNC` | `false` | Enable stream flushing after writes (despite the name, not an OS-level fsync guarantee) |
| `BROKER_AUTH_REQUIRED` | `false` | Enable the TCP token-authentication handshake |

Example on Linux:

```bash
BROKER_NODE_ID=broker-local \
BROKER_PORT=9092 \
HTTP_PORT=8080 \
BROKER_DATA_DIR=data/broker-local \
./build/queueforge_broker
```

The current executable uses the BrokerNode constructor's default token-bucket capacity of 100,000 tokens per second. Programmatic broker instances can supply a different rate limit through the constructor; there is no rate-limit environment variable.

Authentication is a development feature. The [authentication implementation](broker-core/src/security.cpp) includes demo tokens, and token roles are not enforced as per-command access controls.

## C++ SDK documentation

The broker's messaging interface is a binary TCP protocol, not HTTP. Use the provided C++20 SDKs for publishing and consuming.

### Producer example

```cpp
#include "queueforge/producer.hpp"
#include <iostream>

int main() {
    queueforge::sdk::QueueForgeProducer producer("127.0.0.1", 9092);

    if (!producer.connect()) return 1;
    if (!producer.create_topic("orders", 3, 1)) return 1;

    auto result = producer.send(
        "orders",
        "customer-42",
        R"({"orderId":1001})",
        true,   // require acknowledgement
        3       // maximum retries after NACK
    );

    if (!result.ok) {
        std::cerr << result.error << '\n';
        return 1;
    }
    std::cout << result.message_id << " partition="
              << result.partition << " offset=" << result.offset << '\n';
}
```

| Method | Description |
| --- | --- |
| `connect()` / `disconnect()` | Open or close a broker connection |
| `create_topic(topic, partitions=3, replication_factor=1)` | Create or obtain a topic |
| `send(topic, partition_key, payload, require_ack=true, max_retries=3)` | Publish a message; returns `ProduceResult` |

`ProduceResult` contains `ok`, `message_id`, `partition`, `offset` and `error`. With acknowledgements disabled, success indicates that the SDK sent the request; it does not prove that the broker accepted or durably stored the event.

### Consumer example

```cpp
#include "queueforge/consumer.hpp"
#include <iostream>

int main() {
    queueforge::sdk::QueueForgeConsumer consumer(
        "127.0.0.1", 9092, "payment-group", "payment-1"
    );

    if (!consumer.connect()) return 1;
    if (!consumer.subscribe("orders")) return 1;

    for (const auto& message : consumer.poll("orders", 10)) {
        std::cout << message.payload << '\n';
        if (!consumer.ack(message)) return 1;
        // For a processing failure, use consumer.nack(message, "reason").
    }
}
```

| Method | Description |
| --- | --- |
| `connect()` / `disconnect()` | Open or close the connection |
| `subscribe(topic)` | Join the consumer group for a topic |
| `poll(topic, max_messages=10)` | Fetch a batch of messages |
| `ack(message)` | Acknowledge a processed message |
| `nack(message, reason="processing_failed")` | Mark a message as failed and request retry or DLQ handling |
| `commit_offset(topic, partition, offset)` | Set the group's committed offset |
| `seek_offset(topic, partition, offset)` | Set the fetch and committed offsets; permits replay |

SDK constructors accept an optional authentication token as their last argument. Create a consumer with a distinct group ID to independently process the same topic. Use distinct consumer IDs inside a shared group to divide partitions.

To integrate external C++ applications, link the CMake static library target `queueforge_core` and include the relevant SDK and shared-protocol headers. See the [producer header](producer-sdk/include/queueforge/producer.hpp), [consumer header](consumer-sdk/include/queueforge/consumer.hpp) and [working demo](examples/ecommerce_order_demo.cpp).

## HTTP management API

**Base URL:** `http://localhost:8080` (standalone broker or broker 1).

| Method | Path | Status | Purpose |
| --- | --- | --- | --- |
| GET | `/api/overview` | 200 | Node role, term, counters, topic totals and consumer lag |
| GET | `/api/topics` | 200 | List topics, partitions and stored-message counts |
| POST | `/api/topics?name=orders&partitions=3` | 201 | Create or obtain a topic with replication factor 1 |
| GET | `/metrics` | 200 | Prometheus text exposition |
| OPTIONS | Any path | 204 | CORS preflight |
| Other routes | Unrecognized path | 404 | Not found |

### Example requests

```bash
curl http://localhost:8080/api/overview
curl http://localhost:8080/api/topics
curl -X POST "http://localhost:8080/api/topics?name=orders&partitions=3"
curl http://localhost:8080/metrics
```

Example topic creation response:

```json
{
  "status": "created",
  "topic": "orders"
}
```

Example topics response (illustrative values):

```json
[
  {"name": "orders", "partitions": 3, "messages": 10},
  {"name": "orders.dlq", "partitions": 1, "messages": 0}
]
```

Example overview response (illustrative values):

```json
{
  "nodeId": "broker-1",
  "role": "LEADER",
  "term": 1,
  "totalProduced": 10,
  "totalConsumed": 10,
  "totalAcked": 9,
  "totalNacked": 1,
  "totalDlq": 0,
  "activeConnections": 2,
  "topicCount": 2,
  "topics": {"orders": 10, "orders.dlq": 0},
  "consumerLag": {"orders:payment-group": 1}
}
```

The server has no HTTP authentication or full URL-decoding implementation. Keep management access within a trusted development environment and use simple topic names. There is no HTTP message publish or consume endpoint.

## Binary TCP protocol

QueueForge implements its own framed protocol over TCP. The fixed 16-byte header prevents relying on TCP packet boundaries as message boundaries.

| Field | Size | Value / purpose |
| --- | ---: | --- |
| Magic | 2 bytes | `0x5146` (ASCII `QF`) |
| Version | 1 byte | `0x01` |
| Command | 1 byte | Command type |
| Correlation ID | 8 bytes | Request / response identifier |
| Payload length | 4 bytes | Number of payload bytes, up to 16 MiB |
| Payload | Variable | Command-specific encoded data |

Integer fields use big-endian encoding. Strings are prefixed with a signed 32-bit byte length; serialized maps begin with a 32-bit entry count. `OK` and `ERR` payloads use raw text rather than length-prefixed strings.

### Command reference

`str` = length-prefixed string; `i32` / `i64` = signed integers; `u8` = one byte. Payload fields are listed in wire order.

| Code | Request | Payload | Response |
| --- | --- | --- | --- |
| `0x01` | `AUTH` | token: str | `AUTH_RESPONSE` (0x02) |
| `0x03` | `CREATE_TOPIC` | topic: str, partitions: i32, replication: i32 | `OK` |
| `0x04` | `PRODUCE` | topic: str, key: str, payload: str, requireAck: u8, maxRetries: i32 (optional) | `PRODUCE_ACK` (0x05) if requested |
| `0x06` | `CONSUME` | topic: str, group: str, consumer: str, maxMessages: i32 | `CONSUME_RESPONSE` (0x07) |
| `0x08` | `ACK` | topic: str, partition: i32, group: str, offset: i64, messageId: str | `OK` |
| `0x09` | `NACK` | topic: str, partition: i32, group: str, messageId: str, reason: str | `OK` |
| `0x0A` | `COMMIT_OFFSET` | topic: str, partition: i32, group: str, offset: i64 | `OK` |
| `0x0B` | `SEEK_OFFSET` | topic: str, partition: i32, group: str, offset: i64 | `OK` |
| `0x0C` | `JOIN_GROUP` | topic: str, group: str, consumer: str | `OK` |
| `0x0D` | `HEARTBEAT` | leaderId: str, term: i64 | None |
| `0x0E` | `REPLICATE` | topic: str, partition: i32, term: i64, message length: i32, serialized message | `REPLICATE_ACK` (0x0F) |
| `0x10` | `LEADER_ELECTION` | candidateId: str, term: i64, type: str | `OK` |
| `0x11` | `METRICS_REQUEST` | Empty | `METRICS_RESPONSE` (0x12), raw JSON |
| `0x1E` | `OK` | Response only | Raw text |
| `0x1F` | `ERR` | Response only | Raw error text |

Response payload details:

- `AUTH_RESPONSE`: success (u8), role (str).
- `PRODUCE_ACK`: message ID (str), partition (i32), offset (i64).
- `CONSUME_RESPONSE`: message count (i32), followed by each message's byte length (i32) and serialized bytes.
- `REPLICATE_ACK`: follower-assigned offset (i64).

Message serialization order: ID, topic, partition key, partition ID, offset, payload, headers map, timestamp (ms), retry count, maximum retries, next retry time (ms).

Source: [protocol.hpp](shared-protocol/include/queueforge/protocol.hpp), [protocol.cpp](shared-protocol/src/protocol.cpp) and [broker_node.cpp](broker-core/src/broker_node.cpp).

## Storage and delivery semantics

### Topic routing

For a fixed partition count `N`, keyed messages select `FNV1a(key) % N`. Messages without a key are assigned using round robin. Each topic owns independent partitions, and each partition has its own monotonically assigned log offsets.

Topic creation also provisions a single-partition dead-letter companion topic (unless the name already ends with `.dlq`). Automatically created normal topics use three partitions and replication factor one.

### Write-ahead log

```text
Record:
+----------------+--------------+----------------+-------------------+
| Offset (8 B)   | CRC32 (4 B)  | Length (4 B)   | Message (N bytes) |
+----------------+--------------+----------------+-------------------+
```

The broker appends serialized records and tracks their byte positions in an in-memory offset index. At startup, the recovery routine scans existing logs, checks lengths and CRC32 checksums, and truncates detected invalid records/tails before reconstructing the index.

```text
data/
└── broker-1/
    ├── orders/
    │   ├── partition-0.log
    │   ├── partition-1.log
    │   └── partition-2.log
    └── orders.dlq/
        └── partition-0.log
```

### Consumer groups and retries

Consumers in a group are sorted by ID and assigned partition `p` according to `p % member_count`. Separate groups maintain separate fetch and committed offsets. Consumer lag is the difference between the partition's next offset and its group's committed offset, summed across partitions.

A failed in-flight message is scheduled using a min-heap ordered by the next retry time. Default delay is `150 × 2^(attempt - 1)` milliseconds, giving 150, 300 and 600 ms for the default three retries. The broker appends retries to the original shared partition; other groups can see those records too. Exhausted messages are routed to `<topic>.dlq`.

The current implementation supports explicit ACK/NACK and offset replay, but does not guarantee exactly-once delivery, durable at-least-once redelivery or globally ordered messages. Group offsets and scheduled retries are in memory.

## Cluster and monitoring

| Service | Host address |
| --- | --- |
| Broker 1 TCP / HTTP | `localhost:9092` / `localhost:8080` |
| Broker 2 TCP / HTTP | `localhost:9093` / `localhost:8081` |
| Broker 3 TCP / HTTP | `localhost:9094` / `localhost:8082` |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Grafana | [http://localhost:3001](http://localhost:3001) |
| React dashboard (separate process) | [http://localhost:5173](http://localhost:5173) |

### Leader election and replication

- The lowest node ID is the initial leader in the configured cluster.
- The leader attempts heartbeat broadcasts on a 500 ms interval. Followers initiate an election after the configured 3-second timeout.
- The election mechanism is Bully/Raft-inspired and term-based, not a complete Raft implementation.
- Create a new topic via the Producer SDK with a replication factor greater than one and publish to the current leader to exercise peer replication (e.g., `producer.create_topic("replicated.events", 3, 3)`).
- The leader attempts to send a copy to each configured peer and receives peer acknowledgements. The producer ACK is not dependent on a majority or the requested replica count.

### Prometheus metrics

| Metric | Meaning |
| --- | --- |
| `queueforge_messages_produced_total` | Produce operations |
| `queueforge_messages_consumed_total` | Messages returned to consumers |
| `queueforge_messages_acked_total` | Acknowledgements counted by broker |
| `queueforge_messages_nacked_total` | Failed in-flight messages |
| `queueforge_messages_dlq_total` | Messages routed to dead-letter topics |
| `queueforge_active_connections` | Current TCP connection count |

Prometheus scrapes all three broker management ports every five seconds. In Grafana, configure a Prometheus data source with URL `http://prometheus:9090` (within the Compose network), then create dashboards for the above metrics. The repository supplies the scrape configuration, not a pre-provisioned Grafana dashboard.

Example PromQL queries:

```promql
sum(rate(queueforge_messages_produced_total[1m]))
sum(rate(queueforge_messages_consumed_total[1m]))
sum(queueforge_active_connections)
```

The separate React Control Center shows broker 1's role, term, counts, topics, partitions, dead-letter topics and consumer group lag. It can create topics through the HTTP API.

## Benchmark

The [benchmark runner](benchmarks/benchmark_runner.cpp) creates its own single broker and sends acknowledged messages from four concurrent producer threads over local TCP.

### Workload

| Parameter | Value |
| --- | --- |
| Producer threads | 4 |
| Messages per thread | 2,500 |
| Total attempted messages | 10,000 |
| Topic partitions | 4 |
| Partition keys | 16 repeating keys |
| Payload | Small JSON sequence object |
| Acknowledgements | Enabled |
| Replication factor | 1 (no peers) |
| Authentication | Disabled |
| Stream flush on write | Disabled |
| Execution | Single local broker with loopback TCP |

Run the benchmark from the repository root:

```bash
./build/queueforge_benchmark
# Or build and run through the Makefile:
make benchmark
```

On Windows use `./build/queueforge_benchmark.exe` or `mingw32-make benchmark`. The benchmark resets and removes its dedicated `data/benchmark` directory.

### Measured results

Three consecutive local runs against source commit [`5e19818`](https://github.com/AbhishekCodingPrograms/QueueForge/commit/5e1981846c4599847ce8c90ff4d42be96325824a), using GCC 14.2.0, C++20, `-O2`, Debian Linux 13 (x86_64), on a shared virtual execution environment.

| Run | Successful / attempted | Elapsed (s) | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10,000 / 10,000 | 0.160611 | 62,262 | 0.034512 | 0.145069 | 0.483671 |
| 2 | 10,000 / 10,000 | 0.135133 | 74,001 | 0.033100 | 0.105819 | 0.278741 |
| 3 | 10,000 / 10,000 | 0.108401 | 92,249 | 0.031938 | 0.068233 | 0.166241 |

**Median observed throughput: 74,001 messages/second.** All 30,000 attempted publishes were acknowledged across these runs. Latency is measured around each acknowledged SDK send, not end-to-end consumer processing.

These are reproducible workload settings, not guaranteed performance numbers. Results vary with CPU scheduling, disk, operating system, payload size, flush mode and network conditions. The benchmark does not measure replicated writes, consumer throughput, disk-sync durability or failover performance.

## Testing and CI

```bash
make test
# Or after configuring/building with CMake:
ctest --test-dir build --output-on-failure
```

The test suite covers:

- Bounded FIFO operations
- WAL persistence and corrupted-tail recovery
- Retry scheduler and dead-letter dispatch
- Consistent hashing and partition mapping
- TCP broker, independent consumer groups, ACK/NACK and replay
- Two-broker message replication

All six scenarios passed in a local GCC build of the source commit used for the benchmark. See [test_main.cpp](tests/test_main.cpp).

[GitHub Actions CI](.github/workflows/ci.yml) builds the C++20 project and runs CTest on Ubuntu, and independently runs `npm ci` and `npm run build` for the dashboard on Node.js 20. It does not currently deploy the cluster.

## Project structure

```text
QueueForge/
├── shared-protocol/           # Frame codec, serialization, socket compatibility
├── broker-core/               # Message broker engine
│   ├── include/queueforge/broker/
│   │   ├── networking/       # TCP server
│   │   ├── storage/          # Write-ahead log
│   │   ├── partition/        # Partition routing and offsets
│   │   ├── topic/            # Topic lifecycle and consumer groups
│   │   ├── queue/            # FIFO utility and retry scheduler
│   │   ├── consensus/        # Leader election
│   │   ├── replication/      # Peer message replication
│   │   ├── recovery/         # Crash recovery utility
│   │   └── security/         # Authentication and rate limiting
│   └── src/
├── producer-sdk/              # Producer client library
├── consumer-sdk/              # Consumer client library
├── management-api/            # HTTP management server
├── admin-dashboard/           # React and Tailwind frontend
├── monitoring/                # Prometheus configuration
├── examples/                  # E-commerce event pipeline
├── benchmarks/                # Concurrent producer benchmark
├── tests/                     # Unit and integration scenarios
├── docs/                      # Architecture SVG and code walkthrough
├── .github/workflows/         # CI
├── CMakeLists.txt
├── Makefile
├── Dockerfile
└── docker-compose.yml
```

For implementation details, read the [function-by-function code walkthrough](docs/CODE_WALKTHROUGH.md).

## Limitations and roadmap

QueueForge is a prototype for learning how message brokers and distributed systems work. It is not a production-grade replacement for established brokers.

- [ ] Persist consumer group offsets, in-flight state and scheduled retries.
- [ ] Add group-specific retry handling, consumer leases and membership expiry.
- [ ] Implement quorum-based commits, replica catch-up and stronger leader fencing.
- [ ] Add leader discovery and automatic client failover.
- [ ] Add OS-level durable synchronization, log segments and retention policies.
- [ ] Enforce role-based command authorization, TLS and secure secret management.
- [ ] Harden management endpoints, input validation and shutdown handling.
- [ ] Aggregate cluster telemetry in the admin dashboard and provision Grafana panels.
- [ ] Add distributed failure-injection, sustained-load and consumer benchmarks.

## Contributing

Contributions and technical feedback are welcome. Open an [issue](https://github.com/AbhishekCodingPrograms/QueueForge/issues) to discuss improvements, submit focused pull requests and run the tests before submitting changes. Please follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## License

QueueForge is released under the [MIT License](LICENSE).

Copyright © 2026 Abhishek Maurya.
