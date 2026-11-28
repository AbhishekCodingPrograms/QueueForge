#pragma once

#include "queueforge/protocol.hpp"

#include <filesystem>
#include <fstream>
#include <shared_mutex>
#include <vector>

namespace queueforge::broker::storage {

/**
 * Append-only Write-Ahead Log (WAL) with CRC32 integrity verification.
 * Record format: [Offset: 8B][CRC32: 4B][Length: 4B][Serialized Message: N bytes]
 */
class WriteAheadLog {
public:
    WriteAheadLog(const std::filesystem::path& log_path, bool fsync_on_write = false);
    ~WriteAheadLog();

    int64_t append(protocol::Message& msg);
    std::vector<protocol::Message> read_from(int64_t start_offset, int32_t max_messages) const;
    int64_t next_offset() const;
    size_t size() const;
    void close();

private:
    void recover_index();

    std::filesystem::path log_path_;
    bool fsync_on_write_;
    mutable std::shared_mutex rw_mtx_;
    mutable std::fstream file_;
    std::vector<uint64_t> offset_positions_;
    int64_t next_offset_ = 0;
};

} // namespace queueforge::broker::storage
