#pragma once
#include <chrono>
#include <cstdint>
#include <string>

namespace frontier {

enum class TaskState : std::uint8_t {
    Queued,
    Leased,
    Fetched,
    Failed,
};

struct CrawlTask {
    std::string canonical_url;
    std::string hostname;
    TaskState state = TaskState::Queued;
    int attempts = 0;
    std::chrono::steady_clock::time_point lease_expires{};
};

} // namespace frontier