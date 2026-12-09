#pragma once
#include "core/lock_free_queue.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>

namespace output {

constexpr std::size_t JsonlSinkCapacity = 8192;

// Dedicated writer thread; producers only push preformatted JSON lines.
class AsyncJsonlSink {
public:
    AsyncJsonlSink() {
        writer_ = std::thread([this] { run(); });
    }

    ~AsyncJsonlSink() { shutdown(); }

    AsyncJsonlSink(const AsyncJsonlSink&) = delete;
    AsyncJsonlSink& operator=(const AsyncJsonlSink&) = delete;

    bool emit(std::string line) {
        line.push_back('\n');
        while (!queue_.push(std::move(line))) {
            if (stop_.load(std::memory_order_acquire)) return false;
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        return true;
    }

    void shutdown() {
        stop_.store(true, std::memory_order_release);
        if (writer_.joinable()) writer_.join();
    }

private:
    void run() {
        std::string line;
        while (!stop_.load(std::memory_order_acquire)) {
            if (queue_.pop(line)) {
                std::cout << line;
                continue;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        while (queue_.pop(line)) std::cout << line;
        std::cout.flush();
    }

    core::RingBufferQueue<std::string, JsonlSinkCapacity> queue_;
    std::atomic<bool> stop_{false};
    std::thread writer_;
};

} // namespace output