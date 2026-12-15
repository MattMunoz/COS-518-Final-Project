#pragma once

#include <atomic>
#include <vector>
#include <cstddef>
#include <utility>

namespace deneva::transport {

// Bounded multi-producer/multi-consumer ring queue.
template <typename T>
class MPMCQueue {
private:
    // Per-slot sequence number distinguishes occupied and free positions.
    struct Node {
        std::atomic<size_t> sequence{0};
        T data;
    };

    // Align the ring buffer and sequence numbers to cache lines to avoid false sharing.
    static constexpr size_t kCacheLineSize = 64;

    // Ring buffer of nodes with a power-of-two capacity.
    alignas(kCacheLineSize) std::vector<Node> buffer_;
    alignas(kCacheLineSize) const size_t buffer_mask_;
    alignas(kCacheLineSize) std::atomic<size_t> enqueue_pos_{0};
    alignas(kCacheLineSize) std::atomic<size_t> dequeue_pos_{0};

public:
    // Initializes sequence numbers so the ring starts empty.
    explicit MPMCQueue(size_t capacity)
        : buffer_(capacity), buffer_mask_(capacity - 1) {

        // ensure capacity is a power of two for the mask to work correctly
        for (size_t i = 0; i < capacity; ++i) {
            buffer_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    // Atomically claims and publishes a slot, or fails when full.
    bool enqueue(T const& data) {
        Node* node;
        size_t pos = enqueue_pos_.load(std::memory_order_relaxed);

        // Claim the next enqueue position after confirming slot availability.
        for (;;) {

            // Obtain the node corresponding to the current enqueue position with power-of-two wraparound.
            node = &buffer_[pos & buffer_mask_];
            size_t seq = node->sequence.load(std::memory_order_acquire);
            intptr_t dif = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);

            // If the slot is free, attempt to claim it by incrementing the enqueue position.
            if (dif == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            // If the slot is occupied, the queue is full and we cannot enqueue.
            } else if (dif < 0) {
                return false;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }

        // Publish the payload through the release sequence store.
        node->data = data;
        node->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Atomically claims and consumes a slot, or fails when empty.
    bool dequeue(T& data) {
        Node* node;
        size_t pos = dequeue_pos_.load(std::memory_order_relaxed);

        // Claim the next dequeue position after confirming slot availability.
        for (;;) {
            // Obtain the node corresponding to the current dequeue position with power-of-two wraparound.
            node = &buffer_[pos & buffer_mask_];
            size_t seq = node->sequence.load(std::memory_order_acquire);
            intptr_t dif = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);

            // if the slot is occupied, attempt to claim it by incrementing the dequeue position.
            if (dif == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            // if the slot is free, the queue is empty and we cannot dequeue.
            } else if (dif < 0) {
                return false;
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }

        // Move out the payload and release the slot for a future enqueue.
        data = std::move(node->data);
        node->sequence.store(pos + buffer_mask_ + 1, std::memory_order_release);
        return true;
    }
};

} // namespace deneva::transport
