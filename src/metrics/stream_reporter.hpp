#pragma once
#include "metrics/crawl_metrics.hpp"
#include "output/async_log_sink.hpp"
#include <atomic>
#include <chrono>
#include <functional>
#include <sstream>
#include <thread>

namespace metrics {

class StreamMetricsReporter {
public:
    using Snapshot = std::function<void(std::ostringstream&)>;

    void start(Snapshot extra_fields, CrawlMetrics& metrics,
               output::AsyncLogSink& log_sink, std::chrono::milliseconds interval) {
        stop();
        if (interval.count() <= 0) return;
        stop_.store(false, std::memory_order_release);
        worker_ = std::thread([this, extra_fields, &metrics, &log_sink, interval] {
            while (!stop_.load(std::memory_order_acquire)) {
                std::ostringstream line;
                const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
                line << "{\"type\":\"metric\",\"ts_ms\":" << now_ms
                     << ",\"redis_enqueued\":" << metrics.redis_enqueued.load()
                     << ",\"redis_duplicates\":" << metrics.redis_duplicates.load()
                     << ",\"redis_claimed\":" << metrics.redis_claimed.load()
                     << ",\"redis_completed\":" << metrics.redis_completed.load()
                     << ",\"redis_failed_requeue\":" << metrics.redis_failed_requeue.load()
                     << ",\"redis_leases_reclaimed\":" << metrics.redis_leases_reclaimed.load()
                     << ",\"candidate_duplicates\":" << metrics.candidate_duplicates.load()
                     << ",\"enqueue_queue_full\":" << metrics.enqueue_queue_full.load()
                     << ",\"generator_urls_emitted\":" << metrics.generator_urls_emitted.load()
                     << ",\"redis_remote_enqueued\":" << metrics.redis_remote_enqueued.load();
                if (extra_fields) extra_fields(line);
                line << '}';
                log_sink.emit(line.str());
                std::this_thread::sleep_for(interval);
            }
        });
    }

    void stop() {
        stop_.store(true, std::memory_order_release);
        if (worker_.joinable()) worker_.join();
    }

    ~StreamMetricsReporter() { stop(); }

private:
    std::atomic<bool> stop_{true};
    std::thread worker_;
};

} // namespace metrics