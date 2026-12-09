#include "frontier/redis_task_store.hpp"
#include "core/canonical_fingerprint.hpp"
#include "core/stable_hash.hpp"
#include "metrics/crawl_metrics.hpp"
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <utility>
#include <vector>

namespace frontier {

namespace {

const char* kClaimScript = R"lua(
local pending = KEYS[1]
local leases = KEYS[2]
local task_prefix = ARGV[1]
local now_ms = tonumber(ARGV[2])
local lease_ms = tonumber(ARGV[3])
local fp = redis.call('RPOP', pending)
if not fp then return nil end
local task_key = task_prefix .. fp
local url = redis.call('HGET', task_key, 'url')
if not url then return nil end
local lease_until = now_ms + lease_ms
redis.call('HSET', task_key, 'state', 'leased', 'lease_until', tostring(lease_until))
redis.call('ZADD', leases, lease_until, fp)
return url
)lua";

} // namespace

RedisTaskStore::RedisTaskStore(std::string redis_url, int shard_id, OwnershipRouter& router,
                               std::size_t num_nodes, std::chrono::seconds lease_ttl,
                               metrics::CrawlMetrics* metrics, bool cluster_mode)
    : redis_url_(std::move(redis_url)),
      key_prefix_("crawl:s" + std::to_string(shard_id)),
      router_(router),
      num_nodes_(num_nodes),
      lease_ttl_(std::chrono::duration_cast<std::chrono::milliseconds>(lease_ttl)),
      metrics_(metrics),
      cluster_mode_(cluster_mode) {
    reconnect();
    if (!ctx_) throw std::runtime_error("Redis connection failed for TaskStore");
}

RedisTaskStore::~RedisTaskStore() {
    if (ctx_) redisFree(ctx_);
}

std::string RedisTaskStore::pending_list_key(std::size_t node_id) const {
    return key_prefix_ + ":n" + std::to_string(node_id) + ":pending";
}

std::string RedisTaskStore::task_hash_key(std::string_view fingerprint) const {
    return key_prefix_ + ":task:" + std::string(fingerprint);
}

std::string RedisTaskStore::leases_zset_key() const { return key_prefix_ + ":leases"; }

std::string RedisTaskStore::global_seen_key() const { return "crawl:global:seen"; }

namespace {

std::string shard_prefix(int shard_id) { return "crawl:s" + std::to_string(shard_id); }

std::string pending_list_for(int shard_id, std::size_t node_id) {
    return shard_prefix(shard_id) + ":n" + std::to_string(node_id) + ":pending";
}

std::string task_hash_for(int shard_id, std::string_view fingerprint) {
    return shard_prefix(shard_id) + ":task:" + std::string(fingerprint);
}

} // namespace

std::int64_t RedisTaskStore::now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

redisContext* RedisTaskStore::connection() {
    if (!ctx_ || ctx_->err) reconnect();
    return ctx_;
}

void RedisTaskStore::reconnect() {
    if (ctx_) {
        redisFree(ctx_);
        ctx_ = nullptr;
    }
    const std::size_t scheme = redis_url_.find("://");
    const std::string host_port = scheme == std::string::npos
        ? redis_url_
        : redis_url_.substr(scheme + 3);
    const std::size_t colon = host_port.rfind(':');
    if (colon == std::string::npos) {
        ctx_ = redisConnect(host_port.c_str(), 6379);
    } else {
        const int port = std::stoi(host_port.substr(colon + 1));
        ctx_ = redisConnect(host_port.substr(0, colon).c_str(), port);
    }
}

EnqueueStatus RedisTaskStore::enqueue(std::string_view canonical_url, std::string_view hostname) {
    const int target_shard = router_.shard_for_hostname(hostname);
    const std::uint64_t site_hash = core::fnv1a_64(hostname);

    if (cluster_mode_ && !router_.shard_owns(site_hash)) {
        return enqueue_on_shard(target_shard, canonical_url, hostname);
    }
    if (!router_.shard_owns(site_hash)) return EnqueueStatus::NotOwned;

    const std::size_t node_id = router_.node_for_hostname(hostname, num_nodes_);
    return enqueue_local(canonical_url, hostname, node_id);
}

EnqueueStatus RedisTaskStore::enqueue_local(std::string_view canonical_url,
                                            std::string_view hostname, std::size_t node_id) {
    const std::string fp = core::canonical_fingerprint(canonical_url);
    const std::string seen_key =
        cluster_mode_ ? global_seen_key() : (key_prefix_ + ":seen");
    const std::string task_key = task_hash_key(fp);
    const std::string list_key = pending_list_key(node_id);

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) {
        if (metrics_) metrics_->enqueue_queue_full.fetch_add(1, std::memory_order_relaxed);
        return EnqueueStatus::QueueFull;
    }

    redisReply* sadd =
        static_cast<redisReply*>(redisCommand(ctx, "SADD %s %s", seen_key.c_str(), fp.c_str()));
    if (!sadd) return EnqueueStatus::QueueFull;
    const bool is_new = sadd->type == REDIS_REPLY_INTEGER && sadd->integer == 1;
    freeReplyObject(sadd);
    if (!is_new) {
        if (metrics_) metrics_->redis_duplicates.fetch_add(1, std::memory_order_relaxed);
        return EnqueueStatus::Duplicate;
    }

    redisReply* hset = static_cast<redisReply*>(redisCommand(
        ctx,
        "HSET %s url %b hostname %b state %s node %llu",
        task_key.c_str(), canonical_url.data(), static_cast<size_t>(canonical_url.size()),
        hostname.data(), static_cast<size_t>(hostname.size()), "queued",
        static_cast<unsigned long long>(node_id)));
    freeReplyObject(hset);

    redisReply* rpush = static_cast<redisReply*>(
        redisCommand(ctx, "RPUSH %s %s", list_key.c_str(), fp.c_str()));
    if (!rpush) return EnqueueStatus::QueueFull;
    freeReplyObject(rpush);

    if (metrics_) metrics_->redis_enqueued.fetch_add(1, std::memory_order_relaxed);
    return EnqueueStatus::Accepted;
}

EnqueueStatus RedisTaskStore::enqueue_on_shard(int target_shard, std::string_view canonical_url,
                                               std::string_view hostname) {
    const std::size_t node_id = router_.node_for_hostname(hostname, num_nodes_);
    const std::string fp = core::canonical_fingerprint(canonical_url);
    const std::string task_key = task_hash_for(target_shard, fp);
    const std::string list_key = pending_list_for(target_shard, node_id);

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) return EnqueueStatus::QueueFull;

    redisReply* sadd = static_cast<redisReply*>(
        redisCommand(ctx, "SADD %s %s", global_seen_key().c_str(), fp.c_str()));
    if (!sadd) return EnqueueStatus::QueueFull;
    const bool is_new = sadd->type == REDIS_REPLY_INTEGER && sadd->integer == 1;
    freeReplyObject(sadd);
    if (!is_new) return EnqueueStatus::Duplicate;

    redisReply* hset = static_cast<redisReply*>(redisCommand(
        ctx,
        "HSET %s url %b hostname %b state %s node %llu",
        task_key.c_str(), canonical_url.data(), static_cast<size_t>(canonical_url.size()),
        hostname.data(), static_cast<size_t>(hostname.size()), "queued",
        static_cast<unsigned long long>(node_id)));
    freeReplyObject(hset);

    redisReply* rpush = static_cast<redisReply*>(
        redisCommand(ctx, "RPUSH %s %s", list_key.c_str(), fp.c_str()));
    if (!rpush) return EnqueueStatus::QueueFull;
    freeReplyObject(rpush);

    if (metrics_) {
        metrics_->redis_remote_enqueued.fetch_add(1, std::memory_order_relaxed);
        metrics_->redis_enqueued.fetch_add(1, std::memory_order_relaxed);
    }
    return EnqueueStatus::Accepted;
}

std::optional<std::string> RedisTaskStore::claim_url(std::size_t node_id) {
    const std::string pending = pending_list_key(node_id);
    const std::string leases = leases_zset_key();
    const std::string task_prefix = key_prefix_ + ":task:";
    const std::int64_t now = now_ms();
    const std::int64_t lease_ms = lease_ttl_.count();

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) return std::nullopt;

    redisReply* reply = static_cast<redisReply*>(redisCommand(
        ctx, "EVAL %s 2 %s %s %s %lld %lld", kClaimScript, pending.c_str(), leases.c_str(),
        task_prefix.c_str(), static_cast<long long>(now), static_cast<long long>(lease_ms)));
    if (!reply) return std::nullopt;
    std::optional<std::string> url;
    if (reply->type == REDIS_REPLY_STRING) {
        url = std::string(reply->str, reply->len);
        if (metrics_) metrics_->redis_claimed.fetch_add(1, std::memory_order_relaxed);
    }
    freeReplyObject(reply);
    return url;
}

void RedisTaskStore::mark_fetched(std::string_view canonical_url) {
    const std::string fp = core::canonical_fingerprint(canonical_url);
    const std::string task_key = task_hash_key(fp);
    const std::string leases = leases_zset_key();

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) return;

    redisReply* hset = static_cast<redisReply*>(
        redisCommand(ctx, "HSET %s state fetched", task_key.c_str()));
    freeReplyObject(hset);
    redisReply* zrem =
        static_cast<redisReply*>(redisCommand(ctx, "ZREM %s %s", leases.c_str(), fp.c_str()));
    freeReplyObject(zrem);
    if (metrics_) metrics_->redis_completed.fetch_add(1, std::memory_order_relaxed);
}

void RedisTaskStore::requeue_failed_fetch(std::string_view canonical_url) {
    const std::string fp = core::canonical_fingerprint(canonical_url);
    const std::string task_key = task_hash_key(fp);
    const std::string leases = leases_zset_key();

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) return;

    redisReply* node_reply = static_cast<redisReply*>(
        redisCommand(ctx, "HGET %s node", task_key.c_str()));
    if (!node_reply || node_reply->type != REDIS_REPLY_STRING) {
        freeReplyObject(node_reply);
        return;
    }
    const std::string node_str(node_reply->str, node_reply->len);
    freeReplyObject(node_reply);

    const std::size_t node_id = static_cast<std::size_t>(std::stoull(node_str));
    const std::string pending = pending_list_key(node_id);

    redisReply* hset = static_cast<redisReply*>(
        redisCommand(ctx, "HSET %s state queued", task_key.c_str()));
    freeReplyObject(hset);
    redisReply* zrem =
        static_cast<redisReply*>(redisCommand(ctx, "ZREM %s %s", leases.c_str(), fp.c_str()));
    freeReplyObject(zrem);
    redisReply* rpush =
        static_cast<redisReply*>(redisCommand(ctx, "RPUSH %s %s", pending.c_str(), fp.c_str()));
    freeReplyObject(rpush);

    if (metrics_) metrics_->redis_failed_requeue.fetch_add(1, std::memory_order_relaxed);
}

std::size_t RedisTaskStore::reclaim_expired_leases() {
    const std::string leases = leases_zset_key();
    const std::int64_t now = now_ms();
    std::size_t reclaimed = 0;

    std::lock_guard lock(redis_mutex_);
    redisContext* ctx = connection();
    if (!ctx || ctx->err) return 0;

    redisReply* expired = static_cast<redisReply*>(redisCommand(
        ctx, "ZRANGEBYSCORE %s -inf %lld", leases.c_str(), static_cast<long long>(now)));
    if (!expired || expired->type != REDIS_REPLY_ARRAY) {
        freeReplyObject(expired);
        return 0;
    }

    for (std::size_t i = 0; i < expired->elements; ++i) {
        const redisReply* fp_reply = expired->element[i];
        if (fp_reply->type != REDIS_REPLY_STRING) continue;
        const std::string fp(fp_reply->str, fp_reply->len);
        const std::string task_key = task_hash_key(fp);

        redisReply* node_reply = static_cast<redisReply*>(
            redisCommand(ctx, "HGET %s node", task_key.c_str()));
        if (!node_reply || node_reply->type != REDIS_REPLY_STRING) {
            freeReplyObject(node_reply);
            continue;
        }
        const std::size_t node_id = static_cast<std::size_t>(
            std::stoull(std::string(node_reply->str, node_reply->len)));
        freeReplyObject(node_reply);

        const std::string pending = pending_list_key(node_id);
        redisReply* hset = static_cast<redisReply*>(
            redisCommand(ctx, "HSET %s state queued", task_key.c_str()));
        freeReplyObject(hset);
        redisReply* zrem = static_cast<redisReply*>(
            redisCommand(ctx, "ZREM %s %s", leases.c_str(), fp.c_str()));
        freeReplyObject(zrem);
        redisReply* rpush = static_cast<redisReply*>(
            redisCommand(ctx, "RPUSH %s %s", pending.c_str(), fp.c_str()));
        freeReplyObject(rpush);
        ++reclaimed;
    }
    freeReplyObject(expired);

    if (metrics_ && reclaimed > 0) {
        metrics_->redis_leases_reclaimed.fetch_add(reclaimed, std::memory_order_relaxed);
    }
    return reclaimed;
}

} // namespace frontier