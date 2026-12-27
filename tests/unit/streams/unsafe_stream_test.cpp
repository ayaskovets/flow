#include <flow/streams/unsafe_stream.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/stream.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::streams {

TEST(unsafe_stream, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::streams::unsafe_stream<std::size_t, 10>) == 24);
  static_assert(alignof(flow::streams::unsafe_stream<std::size_t, 10>) == 8);
  static_assert(sizeof(flow::streams::unsafe_stream<std::uint16_t>) == 16);
  static_assert(alignof(flow::streams::unsafe_stream<std::uint16_t>) == 8);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(unsafe_stream, capacity) {
  EXPECT_EQ((flow::streams::unsafe_stream<std::size_t, 128>().capacity()), 128);
  EXPECT_EQ((flow::streams::unsafe_stream<std::size_t, 64>().capacity()), 64);
  EXPECT_EQ(flow::streams::unsafe_stream<>(128).capacity(), 128);
  EXPECT_EQ(flow::streams::unsafe_stream<>(64).capacity(), 64);
}

TEST_T(unsafe_stream, minimal_capacity, flow::streams::unsafe_stream<>, 1);

TEST_T(unsafe_stream, size_capacity, flow::streams::unsafe_stream<>);

TEST_T(unsafe_stream, nonblocking_smoke, flow::streams::unsafe_stream<>);

TEST_T(unsafe_stream, blocking_smoke, flow::streams::unsafe_stream<>);

TEST_T(unsafe_stream, mixed_smoke, flow::streams::unsafe_stream<>);

TEST(unsafe_stream, blocking_push) { GTEST_SKIP(); }

TEST(unsafe_stream, blocking_pop) { GTEST_SKIP(); }

TEST(unsafe_stream, stop_token_noop) { GTEST_SKIP(); }

TEST(unsafe_stream, blocking_push_stop_token) { GTEST_SKIP(); }

TEST(unsafe_stream, blocking_pop_stop_token) { GTEST_SKIP(); }

using allocator_stream_type = flow::streams::unsafe_stream<
    std::size_t, swiss::kDynamicExtent<std::size_t>,
    swiss::leak_detector_allocator<std::byte, true>>;
TEST_T(unsafe_stream, allocator, allocator_stream_type);

TEST(unsafe_stream, nonblocking) { GTEST_SKIP(); }

TEST(unsafe_stream, blocking) { GTEST_SKIP(); }

TEST_T(unsafe_stream, rollover, flow::streams::unsafe_stream<std::uint8_t>);

TEST_T(unsafe_stream, nonblocking_callback, flow::streams::unsafe_stream<>);

TEST_T(unsafe_stream, blocking_callback, flow::streams::unsafe_stream<>);

TEST_T(unsafe_stream, exception_callback, flow::streams::unsafe_stream<>);

TEST(unsafe_stream, input_validation) { GTEST_SKIP(); }

}  // namespace tests::unit::streams
