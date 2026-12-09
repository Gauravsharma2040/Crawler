#pragma once
#include "core/stable_hash.hpp"
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace frontier {

// Maps normalized hostnames to shard membership and logical node ownership.
class OwnershipRouter {
public:
    virtual ~OwnershipRouter() = default;

    [[nodiscard]] virtual bool shard_owns(std::uint64_t site_hash) const noexcept = 0;

    [[nodiscard]] virtual std::size_t node_for_hostname(
        std::string_view hostname, std::size_t num_nodes) const noexcept = 0;

    [[nodiscard]] virtual int shard_for_hostname(std::string_view hostname) const noexcept = 0;

    [[nodiscard]] std::uint64_t hostname_hash(std::string_view hostname) const noexcept {
        return core::fnv1a_64(hostname);
    }
};

class FixedShardOwnershipRouter final : public OwnershipRouter {
public:
    FixedShardOwnershipRouter(int shard_id, int total_shards) noexcept
        : shard_id_(shard_id), total_shards_(total_shards > 0 ? total_shards : 1) {}

    [[nodiscard]] bool shard_owns(std::uint64_t site_hash) const noexcept override {
        return site_hash % static_cast<std::uint64_t>(total_shards_) ==
               static_cast<std::uint64_t>(shard_id_);
    }

    [[nodiscard]] std::size_t node_for_hostname(
        std::string_view hostname, std::size_t num_nodes) const noexcept override {
        if (num_nodes == 0) return 0;
        const std::uint64_t site_hash = core::fnv1a_64(hostname);
        return static_cast<std::size_t>(
            (site_hash / static_cast<std::uint64_t>(total_shards_)) % num_nodes);
    }

    [[nodiscard]] int shard_for_hostname(std::string_view hostname) const noexcept override {
        const std::uint64_t site_hash = core::fnv1a_64(hostname);
        return static_cast<int>(site_hash % static_cast<std::uint64_t>(total_shards_));
    }

    [[nodiscard]] int total_shards() const noexcept { return total_shards_; }
    [[nodiscard]] int shard_id() const noexcept { return shard_id_; }

private:
    int shard_id_;
    int total_shards_;
};

} // namespace frontier