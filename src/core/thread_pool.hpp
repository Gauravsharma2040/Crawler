#pragma once
#include <atomic>
#include <functional>
#include <thread>
#include <vector>
#include "lock_free_queue.hpp"

namespace core {

class ThreadPool {
public:
  explicit ThreadPool(size_t num_threads) : stop_(false) {
    for (size_t i = 0; i < num_threads; ++i) {
      workers_.emplace_back([this] {
        while (!this->stop_.load(std::memory_order_relaxed)) {
          std::function<void()> task;
          
          if (high_q_.pop(task)) {
              task();
          } else if (med_q_.pop(task)) {
              task();
          } else if (low_q_.pop(task)) {
              task();
          } else {
              // Yield to prevent 100% CPU burn when totally idle
              std::this_thread::sleep_for(std::chrono::milliseconds(1));
          }
        }
      });
    }
  }

  ~ThreadPool() {
    stop_.store(true, std::memory_order_relaxed);
    for (std::thread &worker : workers_) {
      if (worker.joinable()) {
        worker.join();
      }
    }
  }

  template <class F> void enqueue(F &&f, int priority = 0) {
    // 3-Bucket Priority System (Lock-Free)
    if (priority > 5) {
        while (!high_q_.push(std::forward<F>(f))) { std::this_thread::yield(); }
    } else if (priority > 0) {
        while (!med_q_.push(std::forward<F>(f))) { std::this_thread::yield(); }
    } else {
        while (!low_q_.push(std::forward<F>(f))) { std::this_thread::yield(); }
    }
  }

private:
  std::vector<std::thread> workers_;
  RingBufferQueue<std::function<void()>> high_q_;
  RingBufferQueue<std::function<void()>> med_q_;
  RingBufferQueue<std::function<void()>> low_q_;

  std::atomic<bool> stop_;
};

} // namespace core
