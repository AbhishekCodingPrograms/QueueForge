#include "queueforge/protocol.hpp"
#include "queueforge/net_compat.hpp"

#include <chrono>
#include <cstring>
#include <random>
#include <sstream>
#include <stdexcept>

namespace queueforge::protocol {

void ByteWriter::write_u8(uint8_t v) { buf_.push_back(v); }

void ByteWriter::write_i32(int32_t v) {
    uint32_t u = static_cast<uint32_t>(v);
    for (int i = 3; i >= 0; --i) buf_.push_back(static_cast<uint8_t>((u >> (i * 8)) & 0xFF));
}

void ByteWriter::write_i64(int64_t v) {
    write_u64(static_cast<uint64_t>(v));
}

void ByteWriter::write_u64(uint64_t v) {
    for (int i = 7; i >= 0; --i) buf_.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xFF));
}

void ByteWriter::write_str(const std::string& s) {
    write_i32(static_cast<int32_t>(s.size()));
    buf_.insert(buf_.end(), s.begin(), s.end());
}

void ByteWriter::write_map(const std::map<std::string, std::string>& m) {
    write_i32(static_cast<int32_t>(m.size()));
    for (const auto& [k, v] : m) {
        write_str(k);
        write_str(v);
    }
}

uint8_t ByteReader::read_u8() {
    if (pos_ + 1 > len_) throw std::runtime_error("ByteReader underflow u8");
    return data_[pos_++];
}

int32_t ByteReader::read_i32() {
    if (pos_ + 4 > len_) throw std::runtime_error("ByteReader underflow i32");
    uint32_t u = 0;
    for (int i = 0; i < 4; ++i) u = (u << 8) | data_[pos_++];
    return static_cast<int32_t>(u);
}

int64_t ByteReader::read_i64() {
    return static_cast<int64_t>(read_u64());
}

uint64_t ByteReader::read_u64() {
    if (pos_ + 8 > len_) throw std::runtime_error("ByteReader underflow u64");
    uint64_t u = 0;
    for (int i = 0; i < 8; ++i) u = (u << 8) | data_[pos_++];
    return u;
}

std::string ByteReader::read_str() {
    int32_t sz = read_i32();
    if (sz < 0 || pos_ + static_cast<size_t>(sz) > len_) {
        throw std::runtime_error("ByteReader underflow str");
    }
    std::string s(reinterpret_cast<const char*>(data_ + pos_), static_cast<size_t>(sz));
    pos_ += static_cast<size_t>(sz);
    return s;
}

std::map<std::string, std::string> ByteReader::read_map() {
    int32_t count = read_i32();
    std::map<std::string, std::string> m;
    for (int32_t i = 0; i < count; ++i) {
        std::string k = read_str();
        std::string v = read_str();
        m.emplace(std::move(k), std::move(v));
    }
    return m;
}

std::vector<uint8_t> Message::serialize() const {
    ByteWriter w;
    w.write_str(id);
    w.write_str(topic);
    w.write_str(partition_key);
    w.write_i32(partition);
    w.write_i64(offset);
    w.write_str(payload);
    w.write_map(headers);
    w.write_i64(timestamp_ms);
    w.write_i32(retry_count);
    w.write_i32(max_retries);
    w.write_i64(next_retry_at_ms);
    return w.take();
}

Message Message::deserialize(const uint8_t* data, size_t len) {
    ByteReader r(data, len);
    Message m;
    m.id = r.read_str();
    m.topic = r.read_str();
    m.partition_key = r.read_str();
    m.partition = r.read_i32();
    m.offset = r.read_i64();
    m.payload = r.read_str();
    m.headers = r.read_map();
    m.timestamp_ms = r.read_i64();
    m.retry_count = r.read_i32();
    m.max_retries = r.read_i32();
    m.next_retry_at_ms = r.read_i64();
    return m;
}

bool FrameCodec::write_frame(uintptr_t sock_fd, CommandType cmd, uint64_t correlation_id,
                             const std::vector<uint8_t>& payload) {
    if (payload.size() > MAX_FRAME_SIZE) return false;
    ByteWriter header;
    header.write_u8(static_cast<uint8_t>((MAGIC >> 8) & 0xFF));
    header.write_u8(static_cast<uint8_t>(MAGIC & 0xFF));
    header.write_u8(VERSION);
    header.write_u8(static_cast<uint8_t>(cmd));
    header.write_u64(correlation_id);
    header.write_i32(static_cast<int32_t>(payload.size()));

    socket_t sock = static_cast<socket_t>(sock_fd);
    if (!net::send_all(sock, header.data().data(), header.data().size())) return false;
    if (!payload.empty() && !net::send_all(sock, payload.data(), payload.size())) return false;
    return true;
}

bool FrameCodec::write_string(uintptr_t sock_fd, CommandType cmd, uint64_t correlation_id,
                              const std::string& text) {
    std::vector<uint8_t> bytes(text.begin(), text.end());
    return write_frame(sock_fd, cmd, correlation_id, bytes);
}

bool FrameCodec::read_frame(uintptr_t sock_fd, Frame& out_frame) {
    uint8_t hdr[16];
    socket_t sock = static_cast<socket_t>(sock_fd);
    if (!net::recv_all(sock, hdr, sizeof(hdr))) return false;

    ByteReader r(hdr, sizeof(hdr));
    uint16_t magic = (static_cast<uint16_t>(r.read_u8()) << 8) | r.read_u8();
    if (magic != MAGIC) return false;
    uint8_t ver = r.read_u8();
    if (ver != VERSION) return false;
    out_frame.command = static_cast<CommandType>(r.read_u8());
    out_frame.correlation_id = r.read_u64();
    int32_t len = r.read_i32();
    if (len < 0 || static_cast<uint32_t>(len) > MAX_FRAME_SIZE) return false;

    out_frame.payload.resize(static_cast<size_t>(len));
    if (len > 0 && !net::recv_all(sock, out_frame.payload.data(), static_cast<size_t>(len))) {
        return false;
    }
    return true;
}

uint32_t crc32(const uint8_t* data, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        crc ^= data[i];
        for (int b = 0; b < 8; ++b) {
            crc = (crc >> 1) ^ (0xEDB88320u & (-(crc & 1u)));
        }
    }
    return ~crc;
}

int64_t current_time_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

std::string generate_uuid() {
    static thread_local std::mt19937_64 rng(std::random_device{}());
    uint64_t a = rng();
    uint64_t b = rng();
    std::ostringstream oss;
    oss << std::hex;
    oss << ((a >> 32) & 0xFFFFFFFF) << "-"
        << ((a >> 16) & 0xFFFF) << "-"
        << (0x4000 | (a & 0x0FFF)) << "-"
        << (0x8000 | ((b >> 48) & 0x3FFF)) << "-"
        << (b & 0xFFFFFFFFFFFFULL);
    return oss.str();
}

} // namespace queueforge::protocol
