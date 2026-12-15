#include <gtest/gtest.h>
#include "deneva/transport/mpmc_queue.hpp"
#include <thread>
#include <vector>
#include <atomic>

namespace deneva::transport {

// // [single-threaded enqueue dequeue test]
TEST(MPMCQueueTest, BasicEnqueueDequeue) {
    MPMCQueue<int> queue(16);

    EXPECT_TRUE(queue.enqueue(42));
    EXPECT_TRUE(queue.enqueue(100));

    int val = 0;
    EXPECT_TRUE(queue.dequeue(val));
    EXPECT_EQ(val, 42);

    EXPECT_TRUE(queue.dequeue(val));
    EXPECT_EQ(val, 100);
}

// // [multi-threaded concurrent producer consumer test]
TEST(MPMCQueueTest, ConcurrentProducersConsumers) {
    constexpr size_t capacity = 1024;
    constexpr int items_per_thread = 5000;
    constexpr int num_threads = 4;

    MPMCQueue<int> queue(capacity);
    std::atomic<int> total_consumed{0};

    auto producer = [&]() {
        for (int i = 0; i < items_per_thread; ++i) {
            while (!queue.enqueue(i)) {
                std::this_thread::yield();
            }
        }
    };

    auto consumer = [&]() {
        for (int i = 0; i < items_per_thread; ++i) {
            int val = 0;
            while (!queue.dequeue(val)) {
                std::this_thread::yield();
            }
            total_consumed.fetch_add(1);
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < num_threads; ++i) threads.emplace_back(producer);
    for (int i = 0; i < num_threads; ++i) threads.emplace_back(consumer);

    for (auto& t : threads) t.join();

    EXPECT_EQ(total_consumed.load(), num_threads * items_per_thread);
}

} // namespace deneva::transport
