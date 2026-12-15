add_library(deneva_core STATIC
    storage/row.cpp
    storage/txn_context.cpp
    concurrency/txn_manager.cpp
    concurrency/two_phase_locking.cpp
    concurrency/occ.cpp
    concurrency/mvcc.cpp
    concurrency/calvin.cpp
    concurrency/silo.cpp
    concurrency/tictoc.cpp
    concurrency/polyjuice.cpp
    common/thread_pool.cpp
    workload/ycsb_generator.cpp
    transport/socket_manager.cpp
    transport/two_phase_commit.cpp
    transport/partition_manager.cpp
)

target_include_directories(deneva_core PUBLIC
    ${CMAKE_SOURCE_DIR}/include
)

target_link_libraries(deneva_core PRIVATE
    Threads::Threads
    ${JEMALLOC_LIB}
)
