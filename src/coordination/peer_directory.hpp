#pragma once
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace coordination {

struct PeerRecord {
    std::string node_id;
    int shard_id = 0;
};

// Fixed membership snapshot (local file or etcd-backed). Not a DHT.
class PeerDirectory {
public:
    virtual ~PeerDirectory() = default;

    [[nodiscard]] virtual std::uint64_t membership_epoch() const noexcept = 0;
    [[nodiscard]] virtual std::vector<PeerRecord> members() const = 0;
    [[nodiscard]] virtual std::optional<PeerRecord> self() const = 0;
    [[nodiscard]] virtual int total_shards() const = 0;

    // Reload membership (no-op for static file after first load unless forced).
    virtual bool refresh() = 0;

    virtual void start_background_refresh(std::chrono::seconds interval) {
        (void)interval;
    }
    virtual void stop_background_refresh() {}
};

} // namespace coordination