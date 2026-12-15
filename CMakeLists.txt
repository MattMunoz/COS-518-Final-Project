cmake_minimum_required(VERSION 3.20)
project(deneva LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Optimization & warning flags
add_compile_options(-O3 -Wall -Wextra -Wpedantic)

# Dependencies
include(FetchContent)

# Find POSIX threads package target (Threads::Threads)
find_package(Threads REQUIRED)

# jemalloc
find_package(PkgConfig REQUIRED)
pkg_check_modules(JEMALLOC quiet jemalloc)
if(NOT JEMALLOC_FOUND)
    message(STATUS "jemalloc not found via pkg-config, attempting standard library search")
    find_library(JEMALLOC_LIB jemalloc)
else()
    set(JEMALLOC_LIB ${JEMALLOC_LIBRARIES})
endif()

# GoogleTest
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG        v1.14.0
)
FetchContent_MakeAvailable(googletest)

enable_testing()

add_subdirectory(src)
add_subdirectory(tests)
add_subdirectory(benchmarks)
