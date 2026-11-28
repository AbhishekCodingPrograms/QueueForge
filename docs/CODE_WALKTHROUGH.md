# QueueForge C++20 — Function-by-Function & Line-by-Line Walkthrough

This guide explains how **every component** in QueueForge works from scratch—zero hidden frameworks.

---

## 1. Wire Protocol (`shared-protocol/`)
- **Files**: `protocol.hpp`, `protocol.cpp`, `net_compat.hpp`, `net_compat.cpp`
- **How TCP Framing works (`FrameCodec::write_frame` / `read_frame`)**:
  TCP is a raw byte stream, not message-delimited. To prevent partial reads or merged packets:
  1. Write a **16-byte fixed header**:
     - `2 bytes` Magic (`0x5146` = `"QF"`) to reject invalid traffic
     - `1 byte` Version (`0x01`)
     - `1 byte` `CommandType` (`PRODUCE`, `CONSUME`, `ACK`, `NACK`, `REPLICATE`, `HEARTBEAT`, etc.)
     - `8 bytes` `correlation_id` to match requests & responses
     - `4 bytes` `payload_length`
  2. Write `payload_length` bytes encoded via `ByteWriter` (`write_str`, `write_i32`, `write_i64`).
  3. On the receiver side, `recv_all()` loops until all `N` bytes arrive.

---

## 2. Append-Only Write-Ahead Log (`broker-core/src/write_ahead_log.cpp`)
- **Record Layout on Disk**:
  `[8B Offset][4B CRC32][4B Payload Length][N bytes Serialized Message]`
- **`append(Message& msg)`**:
  1. Acquires `std::unique_lock<std::shared_mutex>` (exclusive writer lock).
  2. Assigns monotonic `next_offset_++`.
  3. Serializes `Message` to bytes and computes `crc32()`.
  4. Appends header + payload to `partition-<id>.log` and records the file byte offset in `offset_positions_` (an $O(1)$ in-memory offset index!).
- **`recover_index()` (Crash Recovery)**:
  1. On broker restart, scans `partition-<id>.log` from byte `0`.
  2. For each record, recomputes `crc32()` and compares with stored CRC.
  3. If the broker crashed mid-write (incomplete tail or CRC mismatch), `std::filesystem::resize_file()` truncates the corrupted tail cleanly.

---

## 3. Thread-Safe Queues & Exponential Backoff Retries (`broker-core/src/message_queue.cpp`)
- **`InMemoryMessageQueue`**:
  - Uses `std::mutex` + `std::condition_variable` (`not_full_`, `not_empty_`) to implement bounded FIFO backpressure.
- **`RetryScheduler`**:
  - Uses `std::priority_queue` (min-heap ordered by `next_retry_at_ms`).
  - When a consumer calls `NACK`, `schedule_retry_or_dlq()` checks `retry_count + 1 > max_retries`.
  - If retries remain: schedules `delay = base_delay_ms * 2^(attempt - 1)` and pushes onto the heap.
  - If exhausted: invokes `dlq_handler_` which publishes the message to `<topic>.dlq`.

---

## 4. Partitioning & Consistent Hashing (`consistent_hash.cpp`, `partition.cpp`, `topic.cpp`)
- **`ConsistentHashRouter`**:
  - Uses 64-bit **FNV-1a** hashing and a `std::map<uint64_t, std::string>` ring with virtual nodes (`node#0`, `node#1`, ...).
  - `get_node(key)` calls `ring_.lower_bound(hash)` and wraps to `ring_.begin()` if at the end.
- **`Topic::assigned_partitions(group_id, consumer_id)`**:
  - Sorts active consumers in a group and assigns partition `p` to consumer `p % num_consumers`, ensuring each partition is read by at most one consumer per group.

---

## 5. Leader Election & Replication (`leader_election.cpp`, `replication_manager.cpp`)
- **`LeaderElectionManager`**:
  - Leader broadcasts `HEARTBEAT` every `500ms`.
  - If a follower hears nothing for `3000ms` (`election_timeout_ms_`), it increments `current_term_`, transitions to `CANDIDATE`, and runs an election round.
- **`ReplicationManager`**:
  - On `PRODUCE`, if `replication_factor > 1` and the node is `LEADER`, it sends `REPLICATE` frames to follower peers and waits for `REPLICATE_ACK`.

---

## 6. Security & Backpressure (`security.cpp`)
- **`AuthManager`**: Validates client tokens (`ADMIN`, `PRODUCER`, `CONSUMER`) on `AUTH` handshake.
- **`RateLimiter`**: Lock-protected **Token Bucket** refilling at `max_tokens_per_sec` nanoseconds-granularity; returns `RATE_LIMITED` when exhausted.
