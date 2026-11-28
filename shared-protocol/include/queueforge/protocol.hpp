#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace queueforge::protocol {

enum class CommandType : uint8_t {
    AUTH             = 0x01,
    AUTH_RESPONSE    = 0x02,
    CREATE_TOPIC     = 0x03,
    PRODUCE          = 0x04,
    PRODUCE_ACK      = 0x05,
    CONSUME          = 0x06,
    CONSUME_RESPONSE = 0x07,
    ACK              = 0x08,
    NACK             = 0x09,
    COMMIT_OFFSET    = 0x0A,
    SEEK_OFFSET      = 0x0B,
    JOIN_GROUP       = 0x0C,
    HEARTBEAT        = 0x0D,
    REPLICATE        = 0x0E,
    REPLICATE_ACK    = 0x0F,
    LEADER_ELECTION  = 0x10,
    METRICS_REQUEST  = 0x11,
    METRICS_RESPONSE = 0x12,
    OK               = 0x1E,
    ERR              = 0x1F
};

struct Message {
    std::string id;
    std::string topic;
    std::string partition_key;
    int32_t partition = 0;
    int64_t offset = 0;
    std::string payload;
    std::map<std::string, std::string> headers;
    int64_t timestamp_ms = 0;
    int32_t retry_count = 0;
    int32_t max_retries = 3;
    int64_t next_retry_at_ms = 0;

    std::vector<uint8_t> serialize() const;
    static Message deserialize(const uint8_t* data, size_t len);
};

struct Frame {
    CommandType command = CommandType::OK;
    uint64_t correlation_id = 0;
    std::vector<uint8_t> payload;
};

/**
 * Binary wire-protocol framing:
 * [Magic: 2B (0x51 0x46 "QF")][Version: 1B][Command: 1B][CorrelationId: 8B][Length: 4B][Payload: N bytes]
 */
class FrameCodec {
public:
    static constexpr uint16_t MAGIC = 0x5146;
    static constexpr uint8_t VERSION = 0x01;
    static constexpr uint32_t MAX_FRAME_SIZE = 16 * 1024 * 1024;

    static bool write_frame(uintptr_t sock_fd, CommandType cmd, uint64_t correlation_id,
                            const std::vector<uint8_t>& payload);
    static bool write_string(uintptr_t sock_fd, CommandType cmd, uint64_t correlation_id,
                             const std::string& text);
    static bool read_frame(uintptr_t sock_fd, Frame& out_frame);
};

// Lightweight binary encoding helpers
class ByteWriter {
public:
    void write_u8(uint8_t v);
    void write_i32(int32_t v);
    void write_i64(int64_t v);
    void write_u64(uint64_t v);
    void write_str(const std::string& s);
    void write_map(const std::map<std::string, std::string>& m);
    const std::vector<uint8_t>& data() const { return buf_; }
    std::vector<uint8_t> take() { return std::move(buf_); }

private:
    std::vector<uint8_t> buf_;
};

class ByteReader {
public:
    ByteReader(const uint8_t* data, size_t len) : data_(data), len_(len), pos_(0) {}
    uint8_t read_u8();
    int32_t read_i32();
    int64_t read_i64();
    uint64_t read_u64();
    std::string read_str();
    std::map<std::string, std::string> read_map();
    bool has_more() const { return pos_ < len_; }

private:
    const uint8_t* data_;
    size_t len_;
    size_t pos_;
};

uint32_t crc32(const uint8_t* data, size_t len);
int64_t current_time_ms();
std::string generate_uuid();

} // namespace queueforge::protocol
