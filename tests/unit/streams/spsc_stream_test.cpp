#include <flow/streams/spsc_stream.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/stream.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::streams {

TEST(spsc_stream, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::streams::spsc_stream<std::size_t, 10>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::streams::spsc_stream<std::size_t, 10>) ==
                std::hardware_destructive_interference_size);
  static_assert(sizeof(flow::streams::spsc_stream<std::uint8_t>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::streams::spsc_stream<std::uint8_t>) ==
                std::hardware_destructive_interference_size);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(spsc_stream, capacity) {
  EXPECT_EQ((flow::streams::spsc_stream<std::size_t, 128>().capacity()), 128);
  EXPECT_EQ((flow::streams::spsc_stream<std::size_t, 64>().capacity()), 64);
  using stream_type = flow::streams::spsc_stream<>;
  EXPECT_EQ(stream_type(*stream_type::refined_capacity_type::construct(128))
                .capacity(),
            128);
  EXPECT_EQ(stream_type(*stream_type::refined_capacity_type::construct(64))
                .capacity(),
            64);
}

TEST_T(spsc_stream, minimal_capacity, flow::streams::spsc_stream<>, 1);

TEST_T(spsc_stream, size_capacity, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, nonblocking_smoke, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, blocking_smoke, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, mixed_smoke, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, blocking_push, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, blocking_pop, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, stop_token_noop, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, blocking_push_stop_token, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, blocking_pop_stop_token, flow::streams::spsc_stream<>);

using allocator_stream_type =
    flow::streams::spsc_stream<std::size_t, swiss::kDynamicExtent<std::size_t>,
                               swiss::leak_detector_allocator<std::byte, true>>;
TEST_T(spsc_stream, allocator, allocator_stream_type);

class spsc_stream_workload
    : public ::testing::TestWithParam<std::tuple<
          std::size_t /* items_size */, std::size_t /* stream_capacity */,
          std::size_t /* producers */, std::size_t /* consumers */>> {};

TEST_P_T(spsc_stream_workload, nonblocking, flow::streams::spsc_stream<>);

TEST_P_T(spsc_stream_workload, blocking, flow::streams::spsc_stream<>);

INSTANTIATE_TEST_SUITE_P(spsc_stream_workload, spsc_stream_workload,
                         ::testing::Values(std::make_tuple(1000, 4, 1, 1),
                                           std::make_tuple(1000, 16, 1, 1),
                                           std::make_tuple(1000, 32, 1, 1),
                                           std::make_tuple(1000, 64, 1, 1),
                                           std::make_tuple(1000, 128, 1, 1)));

TEST_T(spsc_stream, rollover, flow::streams::spsc_stream<std::uint8_t>);

TEST_T(spsc_stream, nonblocking_callback, flow::streams::spsc_stream<>);

TEST_T(unsafe_stream, blocking_callback, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, exception_callback, flow::streams::spsc_stream<>);

TEST_T(spsc_stream, input_validation, flow::streams::spsc_stream<>);

}  // namespace tests::unit::streams
