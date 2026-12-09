#include "frontier/redis_frontier_drainer.hpp"
#include <chrono>
#include <thread>

namespace frontier {

RedisFrontierDrainer::RedisFrontierDrainer(RedisTaskStore& store, LocalNodeFrontier& frontier,
                                           std::size_t num_nodes)
    : store_(store), frontier_(frontier), num_nodes_(num_nodes) {}

RedisFrontierDrainer::~RedisFrontierDrainer() { stop(); }

void RedisFrontierDrainer::start() {
    stop_.store(false, std::memory_order_release);
    workers_.reserve(num_nodes_);
    for (std::size_t node = 0; node < num_nodes_; ++node) {
        workers_.emplace_back([this, node] { run_node(node); });
    }
}

void RedisFrontierDrainer::stop() {
    stop_.store(true, std::memory_order_release);
    for (auto& worker : workers_) {
        if (worker.joinable()) worker.join();
    }
    workers_.clear();
}

void RedisFrontierDrainer::run_node(std::size_t node_id) {
    while (!stop_.load(std::memory_order_acquire)) {
        const auto url = store_.claim_url(node_id);
        if (!url) {
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
            continue;
        }

        for (;;) {
            const auto status = frontier_.try_enqueue(node_id, *url);
            if (status == frontier::EnqueueStatus::Accepted ||
                status == frontier::EnqueueStatus::Duplicate) {
                break;
            }
            if (stop_.load(std::memory_order_acquire)) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
}

} // namespace frontier