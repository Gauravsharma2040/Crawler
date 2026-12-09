#pragma once
#include "coordination/membership_text.hpp"
#include "coordination/peer_directory.hpp"
#include <algorithm>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace coordination {

class FixedPeerDirectory final : public PeerDirectory {
public:
    FixedPeerDirectory(std::string member_file, std::string self_node_id, int fallback_shard_id,
                       int fallback_total_shards)
        : member_file_(std::move(member_file)),
          self_node_id_(std::move(self_node_id)),
          fallback_shard_id_(fallback_shard_id),
          fallback_total_shards_(fallback_total_shards) {
        refresh();
    }

    [[nodiscard]] std::string cluster_owner_id() const {
        std::lock_guard lock(mutex_);
        return cluster_owner_id_;
    }

    [[nodiscard]] std::uint64_t membership_epoch() const noexcept override { return epoch_; }

    [[nodiscard]] std::vector<PeerRecord> members() const override {
        std::lock_guard lock(mutex_);
        return members_;
    }

    [[nodiscard]] std::optional<PeerRecord> self() const override {
        std::lock_guard lock(mutex_);
        for (const PeerRecord& peer : members_) {
            if (!self_node_id_.empty() && peer.node_id == self_node_id_) return peer;
        }
        if (!members_.empty() && fallback_shard_id_ >= 0 &&
            fallback_shard_id_ < static_cast<int>(members_.size())) {
            return members_[static_cast<std::size_t>(fallback_shard_id_)];
        }
        return std::nullopt;
    }

    [[nodiscard]] int total_shards() const override {
        std::lock_guard lock(mutex_);
        if (members_.empty()) return std::max(1, fallback_total_shards_);
        int max_shard = 0;
        for (const PeerRecord& peer : members_) max_shard = std::max(max_shard, peer.shard_id);
        return std::max(max_shard + 1, static_cast<int>(members_.size()));
    }

    bool refresh() override {
        if (member_file_.empty()) {
            std::lock_guard lock(mutex_);
            members_.clear();
            if (fallback_total_shards_ > 0) {
                members_.reserve(static_cast<std::size_t>(fallback_total_shards_));
                for (int shard = 0; shard < fallback_total_shards_; ++shard) {
                    members_.push_back(
                        PeerRecord{"shard-" + std::to_string(shard), shard});
                }
            }
            epoch_ = 0;
            return true;
        }

        std::uint64_t epoch = 0;
        std::vector<PeerRecord> loaded;
        std::string file_self_id;
        std::string* self_from_file = self_node_id_.empty() ? &file_self_id : nullptr;
        std::string owner_id;
        if (!load_membership_file(member_file_, epoch, loaded, self_from_file, &owner_id))
            return false;

        std::lock_guard lock(mutex_);
        epoch_ = epoch;
        members_ = std::move(loaded);
        if (self_node_id_.empty() && !file_self_id.empty()) self_node_id_ = std::move(file_self_id);
        if (!owner_id.empty()) cluster_owner_id_ = std::move(owner_id);
        return true;
    }

private:
    std::string member_file_;
    std::string self_node_id_;
    int fallback_shard_id_;
    int fallback_total_shards_;
    mutable std::mutex mutex_;
    std::uint64_t epoch_ = 0;
    std::vector<PeerRecord> members_;
    std::string cluster_owner_id_;
};

} // namespace coordination