#include <gtest/gtest.h>
#include "deneva/common/thread_pool.hpp"
#include <atomic>

namespace deneva::common {

// Test async task execution and return futures
TEST(ThreadPoolTest, ConcurrentTaskExecution) {
    ThreadPool pool(4);
    std::atomic<int> counter{0};

    std::vector<std::future<int>> futures;
    for (int i = 0; i < 10; ++i) {
        futures.push_back(pool.enqueue([&counter, i]() {
            counter.fetch_add(1);
            return i * i;
        }));
    }

    for (int i = 0; i < 10; ++i) {
        EXPECT_EQ(futures[i].get(), i * i);
    }
    EXPECT_EQ(counter.load(), 10);
}

} // namespace deneva::common
