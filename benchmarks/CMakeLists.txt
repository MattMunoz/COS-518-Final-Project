add_executable(main_benchmark
    main_benchmark.cpp
)

target_include_directories(main_benchmark PUBLIC
    ${CMAKE_SOURCE_DIR}/include
)

target_link_libraries(main_benchmark PRIVATE
    deneva_core
    Threads::Threads
)
