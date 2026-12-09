#pragma once
#include "frontier/local_node_frontier.hpp"
#include "frontier/redis_task_store.hpp"
#include <atomic>
#include <cstddef>
#include <thread>
#include <vector>

namespace frontier {

// Claims leased tasks from Redis and refills the in-process ready frontier.
class RedisFrontierDrainer {
public:
    RedisFrontierDrainer(RedisTaskStore& store, LocalNodeFrontier& frontier, std::size_t num_nodes);
    ~RedisFrontierDrainer();

    void start();
    void stop();

private:
    void run_node(std::size_t node_id);

    RedisTaskStore& store_;
    LocalNodeFrontier& frontier_;
    std::size_t num_nodes_;
    std::atomic<bool> stop_{true};
    std::vector<std::thread> workers_;
};

} // namespace frontier