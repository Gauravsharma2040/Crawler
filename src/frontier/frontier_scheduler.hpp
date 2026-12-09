#pragma once
#include "frontier/host_governor.hpp"
#include "frontier/local_node_frontier.hpp"
#include <atomic>
#include <chrono>
#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace frontier {

// Per logical node: move host-blocked deferred URLs back to the ready queue when politeness allows.
class NodeFrontierScheduler {
public:
    NodeFrontierScheduler(LocalNodeFrontier& frontier, HostGovernor& governor,
                          const std::function<std::string(const std::string&)>& hostname_of)
        : frontier_(frontier), governor_(governor), hostname_of_(hostname_of) {}

    void start() {
        stop_.store(false, std::memory_order_release);
        workers_.reserve(frontier_.size());
        for (std::size_t node = 0; node < frontier_.size(); ++node) {
            workers_.emplace_back([this, node] { run_node(node); });
        }
    }

    void stop() {
        stop_.store(true, std::memory_order_release);
        governor_.wake_all();
        for (auto& worker : workers_) {
            if (worker.joinable()) worker.join();
        }
        workers_.clear();
    }

    ~NodeFrontierScheduler() { stop(); }

private:
    void run_node(std::size_t node_id) {
        while (!stop_.load(std::memory_order_acquire)) {
            const std::size_t promoted = frontier_.promote_deferred(node_id, governor_, hostname_of_);
            if (promoted == 0) {
                governor_.wait_for_change(std::chrono::milliseconds(5));
            }
        }
    }

    LocalNodeFrontier& frontier_;
    HostGovernor& governor_;
    std::function<std::string(const std::string&)> hostname_of_;
    std::atomic<bool> stop_{true};
    std::vector<std::thread> workers_;
};

} // namespace frontier