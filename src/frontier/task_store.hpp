#pragma once
#include "frontier/local_node_frontier.hpp"
#include "frontier/ownership_router.hpp"
#include <string>
#include <string_view>

namespace frontier {

class TaskStore {
public:
    virtual ~TaskStore() = default;

    // Queue a canonical URL for fetch on this shard. Returns false if duplicate,
    // wrong shard, or bounded queue is full.
    [[nodiscard]] virtual EnqueueStatus enqueue(std::string_view canonical_url,
                                                std::string_view hostname) = 0;
};

class LocalNodeTaskStore final : public TaskStore {
public:
    LocalNodeTaskStore(OwnershipRouter& router, LocalNodeFrontier& frontier, std::size_t num_nodes)
        : router_(router), frontier_(frontier), num_nodes_(num_nodes) {}

    [[nodiscard]] EnqueueStatus enqueue(std::string_view canonical_url,
                                        std::string_view hostname) override {
        const std::uint64_t site_hash = core::fnv1a_64(hostname);
        if (!router_.shard_owns(site_hash)) return EnqueueStatus::NotOwned;
        const std::size_t node = router_.node_for_hostname(hostname, num_nodes_);
        return frontier_.try_enqueue(node, std::string{canonical_url});
    }

private:
    OwnershipRouter& router_;
    LocalNodeFrontier& frontier_;
    std::size_t num_nodes_;
};

} // namespace frontier