#pragma once
#include "coordination/instance_identity.hpp"
#include "coordination/peer_directory.hpp"
#include <stdexcept>
#include <string>

namespace coordination {

// Validates fixed-membership multi-process cluster settings on one or many machines.
class ClusterCoordinator {
public:
    ClusterCoordinator(PeerDirectory& directory, InstanceIdentity identity, bool cluster_mode)
        : directory_(directory), identity_(std::move(identity)), cluster_mode_(cluster_mode) {}

    void validate_or_throw() const {
        if (!cluster_mode_) return;
        if (directory_.total_shards() < 1) {
            throw std::runtime_error("cluster mode requires at least one membership shard");
        }
        if (directory_.members().size() < 2) {
            throw std::runtime_error(
                "cluster mode expects >= 2 membership entries for multi-process crawl");
        }
        if (identity_.instance_id.empty()) {
            throw std::runtime_error(
                "cluster mode requires --node-id matching a shard line in --member-file");
        }
        if (!directory_.self()) {
            throw std::runtime_error(
                "cluster mode: --node-id must match a shard/node line in membership");
        }
    }

    [[nodiscard]] bool is_cluster_owner(const std::string& declared_owner_id) const {
        if (declared_owner_id.empty()) return false;
        return declared_owner_id == identity_.instance_id;
    }

    [[nodiscard]] const InstanceIdentity& identity() const noexcept { return identity_; }
    [[nodiscard]] bool cluster_mode() const noexcept { return cluster_mode_; }

private:
    PeerDirectory& directory_;
    InstanceIdentity identity_;
    bool cluster_mode_;
};

} // namespace coordination