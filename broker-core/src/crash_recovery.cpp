#include "queueforge/broker/recovery/crash_recovery.hpp"
#include "queueforge/broker/storage/write_ahead_log.hpp"

namespace queueforge::broker::recovery {

std::vector<protocol::Message> CrashRecoveryManager::recover_partition(
    const std::filesystem::path& wal_path, bool fsync_on_write) {
    if (!std::filesystem::exists(wal_path)) {
        return {};
    }
    storage::WriteAheadLog wal(wal_path, fsync_on_write);
    size_t total = wal.size();
    if (total == 0) {
        return {};
    }
    return wal.read_from(0, static_cast<int32_t>(total));
}

} // namespace queueforge::broker::recovery
