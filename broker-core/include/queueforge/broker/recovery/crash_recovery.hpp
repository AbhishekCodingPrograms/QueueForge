#pragma once

#include "queueforge/protocol.hpp"

#include <filesystem>
#include <vector>

namespace queueforge::broker::recovery {

class CrashRecoveryManager {
public:
    static std::vector<protocol::Message> recover_partition(
        const std::filesystem::path& wal_path, bool fsync_on_write = false);
};

} // namespace queueforge::broker::recovery
