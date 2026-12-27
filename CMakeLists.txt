cmake_minimum_required(VERSION 3.25.0)
project(
  flow
  VERSION 0.0.1
  LANGUAGES CXX)

# ------------------------------------------------------------------------------
# dependencies
# ------------------------------------------------------------------------------

find_package(swiss REQUIRED)

# ------------------------------------------------------------------------------
# general settings and options
# ------------------------------------------------------------------------------

option(BUILD_BENCHMARKS "Build the benchmarks tree." OFF)

add_library(flow INTERFACE)
add_library(flow::flow ALIAS flow)

# ------------------------------------------------------------------------------
# sources
# ------------------------------------------------------------------------------

set(HEADERS
    include/flow/backoff_policies/exponential_backoff_policy.hpp
    include/flow/backoff_policies/noop_backoff_policy.hpp
    include/flow/backoff_policy.hpp
    include/flow/msgbuf.hpp
    include/flow/msgbufs/mpsc_msgbuf.hpp
    include/flow/msgbufs/spsc_msgbuf.hpp
    include/flow/msgbufs/unsafe_msgbuf.hpp
    include/flow/queue.hpp
    include/flow/queues/locked_ring_buffer.hpp
    include/flow/queues/mpmc_queue.hpp
    include/flow/queues/mpsc_queue.hpp
    include/flow/queues/spmc_queue.hpp
    include/flow/queues/spsc_queue.hpp
    include/flow/queues/unbounded_spsc_queue.hpp
    include/flow/queues/unsafe_queue.hpp
    include/flow/stream.hpp
    include/flow/streams/spsc_stream.hpp
    include/flow/streams/unsafe_stream.hpp
    include/flow/wait_policies/noop_wait_policy.hpp
    include/flow/wait_policies/yield_wait_policy.hpp
    include/flow/wait_policy.hpp)

# ------------------------------------------------------------------------------
# target
# ------------------------------------------------------------------------------

target_sources(
  flow INTERFACE FILE_SET HEADERS BASE_DIRS
                 "${CMAKE_CURRENT_SOURCE_DIR}/include" FILES ${HEADERS})

target_compile_features(flow INTERFACE cxx_std_23)

target_link_libraries(flow INTERFACE swiss::swiss)

# ------------------------------------------------------------------------------
# install
# ------------------------------------------------------------------------------

if(PROJECT_IS_TOP_LEVEL)
  include(GNUInstallDirs)
  include(CMakePackageConfigHelpers)

  configure_package_config_file(
    cmake/flow-config.cmake.in flow-config.cmake
    INSTALL_DESTINATION "${CMAKE_INSTALL_DATADIR}/cmake/flow")

  write_basic_package_version_file(flow-config-version.cmake
                                   COMPATIBILITY SameMajorVersion)

  install(
    TARGETS flow
    EXPORT flow_export
    FILE_SET HEADERS)

  install(
    EXPORT flow_export
    FILE "flow-targets.cmake"
    DESTINATION "${CMAKE_INSTALL_DATADIR}/cmake/flow"
    NAMESPACE flow::)

  install(FILES "${CMAKE_CURRENT_BINARY_DIR}/flow-config.cmake"
                "${CMAKE_CURRENT_BINARY_DIR}/flow-config-version.cmake"
          DESTINATION "${CMAKE_INSTALL_DATADIR}/cmake/flow")
endif()

# ------------------------------------------------------------------------------
# benchmarks
# ------------------------------------------------------------------------------

if(PROJECT_IS_TOP_LEVEL)
  if(BUILD_BENCHMARKS)
    add_subdirectory(benchmarks)
  endif()
endif()

# ------------------------------------------------------------------------------
# tests
# ------------------------------------------------------------------------------

if(PROJECT_IS_TOP_LEVEL)
  include(CTest)

  if(BUILD_TESTING)
    add_subdirectory(tests/unit)
  endif()
endif()
