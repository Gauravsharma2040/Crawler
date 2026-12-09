#pragma once
#include <atomic>
#include <cstdint>

namespace metrics {

struct CrawlMetrics {
    std::atomic<std::uint64_t> redis_enqueued{0};
    std::atomic<std::uint64_t> redis_duplicates{0};
    std::atomic<std::uint64_t> redis_claimed{0};
    std::atomic<std::uint64_t> redis_completed{0};
    std::atomic<std::uint64_t> redis_failed_requeue{0};
    std::atomic<std::uint64_t> redis_leases_reclaimed{0};
    std::atomic<std::uint64_t> candidate_duplicates{0};
    std::atomic<std::uint64_t> enqueue_queue_full{0};
    std::atomic<std::uint64_t> generator_urls_emitted{0};
    std::atomic<std::uint64_t> redis_remote_enqueued{0};
};

} // namespace metrics