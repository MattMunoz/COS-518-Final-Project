add_executable(test_storage
    test_storage.cpp
)
target_link_libraries(test_storage PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_concurrency
    test_concurrency.cpp
)
target_link_libraries(test_concurrency PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_thread_pool
    test_thread_pool.cpp
)
target_link_libraries(test_thread_pool PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_workload
    test_workload.cpp
)
target_link_libraries(test_workload PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_transport
    test_transport.cpp
)
target_link_libraries(test_transport PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_2pc
    test_2pc.cpp
)
target_link_libraries(test_2pc PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_partition
    test_partition.cpp
)
target_link_libraries(test_partition PRIVATE
    deneva_core
    gtest_main
)

add_executable(test_mpmc_queue
    test_mpmc_queue.cpp
)
target_link_libraries(test_mpmc_queue PRIVATE
    deneva_core
    gtest_main
)

include(GoogleTest)
gtest_discover_tests(test_storage)
gtest_discover_tests(test_concurrency)
gtest_discover_tests(test_thread_pool)
gtest_discover_tests(test_workload)
gtest_discover_tests(test_transport)
gtest_discover_tests(test_2pc)
gtest_discover_tests(test_partition)
gtest_discover_tests(test_mpmc_queue)
