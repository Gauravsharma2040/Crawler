#pragma once
#include "coordination/peer_directory.hpp"
#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace coordination {

class EtcdPeerDirectory final : public PeerDirectory {
public:
    EtcdPeerDirectory(std::string endpoint, std::string membership_key, std::string self_node_id,
                      int fallback_shard_id, int fallback_total_shards);
    ~EtcdPeerDirectory() override;

    [[nodiscard]] std::uint64_t membership_epoch() const noexcept override;
    [[nodiscard]] std::vector<PeerRecord> members() const override;
    [[nodiscard]] std::optional<PeerRecord> self() const override;
    [[nodiscard]] int total_shards() const override;

    bool refresh() override;
    void start_background_refresh(std::chrono::seconds interval) override;
    void stop_background_refresh() override;

private:
    bool fetch_membership_text(std::string& text_out) const;
    void refresh_loop(std::chrono::seconds interval);

    std::string endpoint_;
    std::string membership_key_;
    std::string self_node_id_;
    int fallback_shard_id_;
    int fallback_total_shards_;

    mutable std::mutex mutex_;
    std::uint64_t epoch_ = 0;
    std::vector<PeerRecord> members_;

    std::atomic<bool> stop_refresh_{true};
    std::thread refresh_thread_;
};

} // namespace coordination