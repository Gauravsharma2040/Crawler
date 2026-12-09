#include "frontier/redis_lease_reaper.hpp"

namespace frontier {

RedisLeaseReaper::RedisLeaseReaper(RedisTaskStore& store, std::chrono::milliseconds interval)
    : store_(store), interval_(interval) {}

RedisLeaseReaper::~RedisLeaseReaper() { stop(); }

void RedisLeaseReaper::start() {
    stop_.store(false, std::memory_order_release);
    worker_ = std::thread([this] { run(); });
}

void RedisLeaseReaper::stop() {
    stop_.store(true, std::memory_order_release);
    if (worker_.joinable()) worker_.join();
}

void RedisLeaseReaper::run() {
    while (!stop_.load(std::memory_order_acquire)) {
        store_.reclaim_expired_leases();
        std::this_thread::sleep_for(interval_);
    }
}

} // namespace frontier