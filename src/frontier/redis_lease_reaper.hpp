#pragma once
#include "frontier/redis_task_store.hpp"
#include <atomic>
#include <chrono>
#include <thread>

namespace frontier {

class RedisLeaseReaper {
public:
    RedisLeaseReaper(RedisTaskStore& store, std::chrono::milliseconds interval);
    ~RedisLeaseReaper();

    void start();
    void stop();

private:
    void run();

    RedisTaskStore& store_;
    std::chrono::milliseconds interval_;
    std::atomic<bool> stop_{true};
    std::thread worker_;
};

} // namespace frontier