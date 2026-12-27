cmake_minimum_required(VERSION 3.25.0)
project(flow-unit-tests LANGUAGES CXX)

# ------------------------------------------------------------------------------
# dependencies
# ------------------------------------------------------------------------------

find_package(GTest REQUIRED)

if(PROJECT_IS_TOP_LEVEL)
  find_package(flow REQUIRED)
endif()

include(CTest)
include(GoogleTest)

# ------------------------------------------------------------------------------
# general settings and options
# ------------------------------------------------------------------------------

add_executable(flow-unit-tests)

# ------------------------------------------------------------------------------
# sources
# ------------------------------------------------------------------------------

set(SOURCES
    backoff_policy_test.cpp
    msgbuf_test.cpp
    msgbufs/mpsc_msgbuf_test.cpp
    msgbufs/spsc_msgbuf_test.cpp
    msgbufs/unsafe_msgbuf_test.cpp
    queue_test.cpp
    queues/locked_ring_buffer_test.cpp
    queues/mpmc_queue_test.cpp
    queues/mpsc_queue_test.cpp
    queues/spmc_queue_test.cpp
    queues/spsc_queue_test.cpp
    queues/unbounded_spsc_queue_test.cpp
    queues/unsafe_queue_test.cpp
    stream_test.cpp
    streams/spsc_stream_test.cpp
    streams/unsafe_stream_test.cpp
    templates/msgbuf.hpp
    templates/queue.hpp
    templates/stream.hpp
    templates/templates.hpp
    wait_policy_test.cpp)

# ------------------------------------------------------------------------------
# target
# ------------------------------------------------------------------------------

target_sources(flow-unit-tests PRIVATE ${SOURCES})

target_link_libraries(flow-unit-tests PRIVATE flow::flow GTest::gtest_main)

gtest_discover_tests(flow-unit-tests)
