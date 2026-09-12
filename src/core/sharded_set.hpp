#pragma once
#include <unordered_set>
#include <vector>
#include <mutex>
#include <functional>

namespace core {

template <typename T, size_t NumShards = 64>
class ShardedSet {
public:
    ShardedSet() : shards_(NumShards) {}

    // Returns true if inserted, false if it already existed
    bool insert(const T& value) {
        size_t hash_val = std::hash<T>{}(value);
        size_t shard_idx = hash_val % NumShards;
        
        std::lock_guard<std::mutex> lock(shards_[shard_idx].mtx);
        return shards_[shard_idx].set.insert(value).second;
    }

private:
    struct alignas(64) Shard {
        mutable std::mutex mtx;
        std::unordered_set<T> set;
    };

    std::vector<Shard> shards_;
};

} // namespace core
