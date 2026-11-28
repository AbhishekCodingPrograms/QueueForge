#include "queueforge/broker/storage/write_ahead_log.hpp"

#include <algorithm>
#include <cstring>
#include <iostream>
#include <mutex>
#include <stdexcept>

namespace queueforge::broker::storage {

namespace {
constexpr size_t RECORD_HEADER_SIZE = 16; // 8B offset + 4B crc32 + 4B payload length

void encode_u32(uint8_t* dst, uint32_t v) {
    for (int i = 3; i >= 0; --i) dst[3 - i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFF);
}

void encode_i64(uint8_t* dst, int64_t v) {
    uint64_t u = static_cast<uint64_t>(v);
    for (int i = 7; i >= 0; --i) dst[7 - i] = static_cast<uint8_t>((u >> (i * 8)) & 0xFF);
}

uint32_t decode_u32(const uint8_t* src) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v = (v << 8) | src[i];
    return v;
}

int64_t decode_i64(const uint8_t* src) {
    uint64_t u = 0;
    for (int i = 0; i < 8; ++i) u = (u << 8) | src[i];
    return static_cast<int64_t>(u);
}
} // namespace

WriteAheadLog::WriteAheadLog(const std::filesystem::path& log_path, bool fsync_on_write)
    : log_path_(log_path), fsync_on_write_(fsync_on_write) {
    std::filesystem::create_directories(log_path_.parent_path());
    if (!std::filesystem::exists(log_path_)) {
        std::ofstream create_file(log_path_, std::ios::binary);
    }
    file_.open(log_path_, std::ios::in | std::ios::out | std::ios::binary);
    if (!file_.is_open()) {
        throw std::runtime_error("Failed to open WAL file: " + log_path_.string());
    }
    recover_index();
}

WriteAheadLog::~WriteAheadLog() {
    close();
}

void WriteAheadLog::recover_index() {
    std::unique_lock<std::shared_mutex> lock(rw_mtx_);
    offset_positions_.clear();
    next_offset_ = 0;

    file_.seekg(0, std::ios::end);
    uint64_t file_size = static_cast<uint64_t>(file_.tellg());
    uint64_t pos = 0;

    while (pos + RECORD_HEADER_SIZE <= file_size) {
        uint8_t hdr[RECORD_HEADER_SIZE];
        file_.seekg(static_cast<std::streamoff>(pos), std::ios::beg);
        file_.read(reinterpret_cast<char*>(hdr), RECORD_HEADER_SIZE);
        if (!file_) break;

        int64_t offset = decode_i64(hdr);
        uint32_t expected_crc = decode_u32(hdr + 8);
        uint32_t length = decode_u32(hdr + 12);

        // If the tail record was partially written during a crash, truncate cleanly
        if (length == 0 || pos + RECORD_HEADER_SIZE + length > file_size) {
            file_.close();
            std::filesystem::resize_file(log_path_, pos);
            file_.open(log_path_, std::ios::in | std::ios::out | std::ios::binary);
            break;
        }

        std::vector<uint8_t> payload(length);
        file_.read(reinterpret_cast<char*>(payload.data()), length);
        if (!file_ || protocol::crc32(payload.data(), payload.size()) != expected_crc) {
            file_.close();
            std::filesystem::resize_file(log_path_, pos);
            file_.open(log_path_, std::ios::in | std::ios::out | std::ios::binary);
            break;
        }

        offset_positions_.push_back(pos);
        next_offset_ = offset + 1;
        pos += RECORD_HEADER_SIZE + length;
    }
    file_.clear();
}

int64_t WriteAheadLog::append(protocol::Message& msg) {
    std::unique_lock<std::shared_mutex> lock(rw_mtx_);
    int64_t offset = next_offset_++;
    msg.offset = offset;

    std::vector<uint8_t> payload = msg.serialize();
    uint32_t checksum = protocol::crc32(payload.data(), payload.size());

    uint8_t hdr[RECORD_HEADER_SIZE];
    encode_i64(hdr, offset);
    encode_u32(hdr + 8, checksum);
    encode_u32(hdr + 12, static_cast<uint32_t>(payload.size()));

    file_.clear();
    file_.seekp(0, std::ios::end);
    uint64_t write_pos = static_cast<uint64_t>(file_.tellp());

    file_.write(reinterpret_cast<const char*>(hdr), RECORD_HEADER_SIZE);
    file_.write(reinterpret_cast<const char*>(payload.data()), static_cast<std::streamsize>(payload.size()));
    if (fsync_on_write_) {
        file_.flush();
    }
    offset_positions_.push_back(write_pos);
    return offset;
}

std::vector<protocol::Message> WriteAheadLog::read_from(int64_t start_offset, int32_t max_messages) const {
    std::shared_lock<std::shared_mutex> lock(rw_mtx_);
    std::vector<protocol::Message> result;
    if (start_offset < 0) start_offset = 0;
    if (static_cast<size_t>(start_offset) >= offset_positions_.size() || max_messages <= 0) {
        return result;
    }

    size_t end_idx = std::min(offset_positions_.size(),
                              static_cast<size_t>(start_offset) + static_cast<size_t>(max_messages));
    file_.clear();
    for (size_t i = static_cast<size_t>(start_offset); i < end_idx; ++i) {
        uint64_t pos = offset_positions_[i];
        uint8_t hdr[RECORD_HEADER_SIZE];
        file_.seekg(static_cast<std::streamoff>(pos), std::ios::beg);
        file_.read(reinterpret_cast<char*>(hdr), RECORD_HEADER_SIZE);
        uint32_t length = decode_u32(hdr + 12);

        std::vector<uint8_t> payload(length);
        file_.read(reinterpret_cast<char*>(payload.data()), length);
        result.push_back(protocol::Message::deserialize(payload.data(), payload.size()));
    }
    return result;
}

int64_t WriteAheadLog::next_offset() const {
    std::shared_lock<std::shared_mutex> lock(rw_mtx_);
    return next_offset_;
}

size_t WriteAheadLog::size() const {
    std::shared_lock<std::shared_mutex> lock(rw_mtx_);
    return offset_positions_.size();
}

void WriteAheadLog::close() {
    std::unique_lock<std::shared_mutex> lock(rw_mtx_);
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
}

} // namespace queueforge::broker::storage
