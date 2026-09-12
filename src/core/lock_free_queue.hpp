#pragma once
#include <atomic>
#include <vector>
#include <immintrin.h> // For _mm_pause()

namespace core {

// A high-performance, bounded Multi-Producer Multi-Consumer (MPMC) lock-free ring buffer
template <typename T, size_t Capacity = 1048576>
class RingBufferQueue {
private:
    struct alignas(64) Slot {
        std::atomic<size_t> turn;
        T data;
    };

    // alignas(64) prevents False Sharing by padding the atomics to fill an entire CPU cache line
    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};
    std::vector<Slot> buffer_;

public:
    RingBufferQueue() : buffer_(Capacity) {
        for (size_t i = 0; i < Capacity; ++i) {
            buffer_[i].turn.store(i, std::memory_order_relaxed);
        }
    }

    bool push(const T& item) {
        size_t head, turn;
        while (true) {
            head = head_.load(std::memory_order_acquire);
            Slot& slot = buffer_[head % Capacity];
            turn = slot.turn.load(std::memory_order_acquire);

            if (turn == head) {
                if (head_.compare_exchange_weak(head, head + 1, std::memory_order_acq_rel)) {
                    slot.data = item;
                    slot.turn.store(head + 1, std::memory_order_release);
                    return true;
                }
            } else if (turn == head - Capacity + 1) {
                return false; // Queue full
            } else {
                _mm_pause(); // Politely backoff without OS thread suspension
            }
        }
    }

    bool pop(T& out_item) {
        size_t tail, turn;
        while (true) {
            tail = tail_.load(std::memory_order_acquire);
            Slot& slot = buffer_[tail % Capacity];
            turn = slot.turn.load(std::memory_order_acquire);

            if (turn == tail + 1) {
                if (tail_.compare_exchange_weak(tail, tail + 1, std::memory_order_acq_rel)) {
                    out_item = std::move(slot.data);
                    slot.turn.store(tail + Capacity, std::memory_order_release);
                    return true;
                }
            } else if (turn == tail) {
                return false; // Queue empty
            } else {
                _mm_pause();
            }
        }
    }
};

} // namespace core
