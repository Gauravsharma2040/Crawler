#pragma once
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>

namespace frontier {

// Per-host concurrency and minimum request spacing (process-wide).
class HostGovernor {
public:
    HostGovernor(int max_in_flight_per_host, std::chrono::milliseconds min_interval)
        : max_in_flight_(max_in_flight_per_host > 0 ? max_in_flight_per_host : 1),
          min_interval_(min_interval.count() >= 0 ? min_interval : std::chrono::milliseconds{0}) {}

    bool try_dispatch(const std::string& hostname) {
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard lock(mutex_);
        HostState& state = hosts_[hostname];
        if (state.in_flight >= max_in_flight_) return false;
        if (now < state.next_ready) return false;
        ++state.in_flight;
        state.next_ready = now + min_interval_;
        return true;
    }

    void on_complete(const std::string& hostname) {
        {
            std::lock_guard lock(mutex_);
            auto it = hosts_.find(hostname);
            if (it != hosts_.end() && it->second.in_flight > 0) --it->second.in_flight;
        }
        wake_all();
    }

    [[nodiscard]] bool can_dispatch(const std::string& hostname) const {
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard lock(mutex_);
        const auto it = hosts_.find(hostname);
        if (it == hosts_.end()) return true;
        const HostState& state = it->second;
        return state.in_flight < max_in_flight_ && now >= state.next_ready;
    }

    void wait_for_change(std::chrono::milliseconds timeout) const {
        std::unique_lock lock(mutex_);
        cv_.wait_for(lock, timeout);
    }

    void wake_all() const { cv_.notify_all(); }

    [[nodiscard]] int max_in_flight() const noexcept { return max_in_flight_; }

private:
    struct HostState {
        int in_flight = 0;
        std::chrono::steady_clock::time_point next_ready{};
    };

    int max_in_flight_;
    std::chrono::milliseconds min_interval_;
    mutable std::mutex mutex_;
    mutable std::condition_variable cv_;
    std::unordered_map<std::string, HostState> hosts_;
};

} // namespace frontier