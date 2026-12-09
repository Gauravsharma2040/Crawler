#pragma once
#include "core/lock_free_queue.hpp"
#include "core/sharded_set.hpp"
#include "frontier/host_governor.hpp"
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

namespace frontier {

enum class EnqueueStatus { Accepted, Duplicate, QueueFull, NotOwned };

constexpr std::size_t DefaultNodeQueueCapacity = 65536;

struct NodeFrontierShard {
    core::RingBufferQueue<std::string, DefaultNodeQueueCapacity> ready_queue;
    core::ShardedSet<std::string> seen_urls;
    std::deque<std::string> deferred;
    std::mutex deferred_mutex;
};

// In-memory per-node frontier: dedupe, bounded enqueue, host-aware dispatch.
class LocalNodeFrontier {
public:
    explicit LocalNodeFrontier(std::size_t num_nodes) : nodes_(num_nodes) {}

    [[nodiscard]] std::size_t size() const noexcept { return nodes_.size(); }

    EnqueueStatus try_enqueue(std::size_t node_id, const std::string& url) {
        if (node_id >= nodes_.size()) return EnqueueStatus::QueueFull;
        NodeFrontierShard& node = nodes_[node_id];
        if (!node.seen_urls.insert(url)) return EnqueueStatus::Duplicate;
        if (!node.ready_queue.push(url)) {
            node.seen_urls.erase(url);
            return EnqueueStatus::QueueFull;
        }
        return EnqueueStatus::Accepted;
    }

    // Returns URLs moved from deferred → ready because the host can accept work.
    std::size_t promote_deferred(std::size_t node_id, HostGovernor& governor,
                                 const std::function<std::string(const std::string&)>& hostname_of) {
        if (node_id >= nodes_.size()) return 0;
        NodeFrontierShard& node = nodes_[node_id];
        std::size_t promoted = 0;

        std::lock_guard lock(node.deferred_mutex);
        std::deque<std::string> still_deferred;
        still_deferred.swap(node.deferred);

        for (std::string& url : still_deferred) {
            const std::string host = hostname_of(url);
            if (!host.empty() && governor.can_dispatch(host) && node.ready_queue.push(url)) {
                ++promoted;
                continue;
            }
            node.deferred.push_back(std::move(url));
        }
        return promoted;
    }

    bool pop_for_fetch(std::size_t node_id, HostGovernor& governor,
                       const std::function<std::string(const std::string&)>& hostname_of,
                       std::string& url_out) {
        if (node_id >= nodes_.size()) return false;
        NodeFrontierShard& node = nodes_[node_id];

        std::string url;
        if (!node.ready_queue.pop(url)) return false;

        const std::string host = hostname_of(url);
        if (host.empty()) return false;
        if (governor.try_dispatch(host)) {
            url_out = std::move(url);
            return true;
        }

        std::lock_guard lock(node.deferred_mutex);
        node.deferred.push_back(std::move(url));
        return false;
    }

private:
    std::vector<NodeFrontierShard> nodes_;
};

} // namespace frontier