#include <flow/msgbufs/unsafe_msgbuf.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/msgbuf.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::msgbufs {

TEST(unsafe_msgbuf, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::msgbufs::unsafe_msgbuf<std::size_t, 10>) == 24);
  static_assert(alignof(flow::msgbufs::unsafe_msgbuf<std::size_t, 10>) == 8);
  static_assert(sizeof(flow::msgbufs::unsafe_msgbuf<std::uint16_t>) == 16);
  static_assert(alignof(flow::msgbufs::unsafe_msgbuf<std::uint16_t>) == 8);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(unsafe_msgbuf, capacity) {
  EXPECT_EQ((flow::msgbufs::unsafe_msgbuf<std::size_t, 128>().capacity()), 128);
  EXPECT_EQ((flow::msgbufs::unsafe_msgbuf<std::size_t, 64>().capacity()), 64);
  EXPECT_EQ(flow::msgbufs::unsafe_msgbuf<>(128).capacity(), 128);
  EXPECT_EQ(flow::msgbufs::unsafe_msgbuf<>(64).capacity(), 64);
}

TEST_T(unsafe_msgbuf, minimal_capacity, flow::msgbufs::unsafe_msgbuf<>, 8);

TEST_T(unsafe_msgbuf, size_capacity, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, nonblocking_smoke, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, blocking_smoke, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, mixed_smoke, flow::msgbufs::unsafe_msgbuf<>);

TEST(unsafe_msgbuf, blocking_push) { GTEST_SKIP(); }

TEST(unsafe_msgbuf, blocking_pop) { GTEST_SKIP(); }

TEST(unsafe_msgbuf, stop_token_noop) { GTEST_SKIP(); }

TEST(unsafe_msgbuf, blocking_push_stop_token) { GTEST_SKIP(); }

TEST(unsafe_msgbuf, blocking_pop_stop_token) { GTEST_SKIP(); }

using allocator_msgbuf_type = flow::msgbufs::unsafe_msgbuf<
    std::size_t, swiss::kDynamicExtent<std::size_t>,
    swiss::leak_detector_allocator<std::byte, true>>;
TEST_T(unsafe_msgbuf, allocator, allocator_msgbuf_type);

TEST(unsafe_msgbuf, nonblocking) { GTEST_SKIP(); }

TEST(unsafe_msgbuf, blocking) { GTEST_SKIP(); }

TEST_T(unsafe_msgbuf, rollover, flow::msgbufs::unsafe_msgbuf<std::uint8_t>);

TEST_T(unsafe_msgbuf, nonblocking_callback, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, blocking_callback, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, padding, flow::msgbufs::unsafe_msgbuf<>);

TEST_T(unsafe_msgbuf, exception_callback, flow::msgbufs::unsafe_msgbuf<>);

TEST(unsafe_msgbuf, input_validation) { GTEST_SKIP(); }

}  // namespace tests::unit::msgbufs
