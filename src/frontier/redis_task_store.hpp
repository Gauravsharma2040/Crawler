#pragma once
#include "frontier/task_store.hpp"
#include <hiredis/hiredis.h>
#include <chrono>
#include <cstddef>
#include <mutex>
#include <optional>
#include <string>

namespace metrics {
struct CrawlMetrics;
}

namespace frontier {

class RedisTaskStore final : public TaskStore {
public:
    RedisTaskStore(std::string redis_url, int shard_id, OwnershipRouter& router, std::size_t num_nodes,
                   std::chrono::seconds lease_ttl, metrics::CrawlMetrics* metrics,
                   bool cluster_mode = false);
    ~RedisTaskStore() override;

    RedisTaskStore(const RedisTaskStore&) = delete;
    RedisTaskStore& operator=(const RedisTaskStore&) = delete;

    [[nodiscard]] EnqueueStatus enqueue(std::string_view canonical_url,
                                        std::string_view hostname) override;

    [[nodiscard]] std::optional<std::string> claim_url(std::size_t node_id);
    void mark_fetched(std::string_view canonical_url);
    void requeue_failed_fetch(std::string_view canonical_url);
    std::size_t reclaim_expired_leases();

    [[nodiscard]] const std::string& key_prefix() const noexcept { return key_prefix_; }
    [[nodiscard]] const std::string& redis_url() const noexcept { return redis_url_; }

    std::string pending_list_key(std::size_t node_id) const;
    std::string task_hash_key(std::string_view fingerprint) const;
    std::string leases_zset_key() const;
    std::string global_seen_key() const;

    EnqueueStatus enqueue_local(std::string_view canonical_url, std::string_view hostname,
                                std::size_t node_id);
    EnqueueStatus enqueue_on_shard(int target_shard, std::string_view canonical_url,
                                   std::string_view hostname);

private:
    redisContext* connection();
    void reconnect();
    static std::int64_t now_ms();

    std::string redis_url_;
    std::string key_prefix_;
    OwnershipRouter& router_;
    std::size_t num_nodes_;
    std::chrono::milliseconds lease_ttl_;
    metrics::CrawlMetrics* metrics_;
    bool cluster_mode_ = false;
    redisContext* ctx_ = nullptr;
    std::mutex redis_mutex_;
};

} // namespace frontier