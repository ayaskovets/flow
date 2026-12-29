#include <flow/msgbufs/spsc_msgbuf.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/msgbuf.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::msgbufs {

TEST(spsc_msgbuf, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::msgbufs::spsc_msgbuf<std::size_t, 10>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::msgbufs::spsc_msgbuf<std::size_t, 10>) ==
                std::hardware_destructive_interference_size);
  static_assert(sizeof(flow::msgbufs::spsc_msgbuf<std::uint8_t>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::msgbufs::spsc_msgbuf<std::uint8_t>) ==
                std::hardware_destructive_interference_size);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(spsc_msgbuf, capacity) {
  EXPECT_EQ((flow::msgbufs::spsc_msgbuf<std::size_t, 128>().capacity()), 128);
  EXPECT_EQ((flow::msgbufs::spsc_msgbuf<std::size_t, 64>().capacity()), 64);
  using msgbuf_type = flow::msgbufs::spsc_msgbuf<>;
  EXPECT_EQ(msgbuf_type(*msgbuf_type::refined_capacity_type::construct(128))
                .capacity(),
            128);
  EXPECT_EQ(msgbuf_type(*msgbuf_type::refined_capacity_type::construct(64))
                .capacity(),
            64);
}

TEST_T(spsc_msgbuf, minimal_capacity, flow::msgbufs::spsc_msgbuf<>, 8);

TEST_T(spsc_msgbuf, size_capacity, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, nonblocking_smoke, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_smoke, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, mixed_smoke, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_push, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_pop, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, stop_token_noop, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_push_stop_token, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_pop_stop_token, flow::msgbufs::spsc_msgbuf<>);

using allocator_msgbuf_type =
    flow::msgbufs::spsc_msgbuf<std::size_t, swiss::kDynamicExtent<std::size_t>,
                               swiss::leak_detector_allocator<std::byte, true>>;
TEST_T(spsc_msgbuf, allocator, allocator_msgbuf_type);

class spsc_msgbuf_workload
    : public ::testing::TestWithParam<std::tuple<
          std::size_t /* msg_count */, std::size_t /* msgbuf_capacity */,
          std::size_t /* producers */, std::size_t /* consumers */>> {};

TEST_P_T(spsc_msgbuf_workload, nonblocking, flow::msgbufs::spsc_msgbuf<>);

TEST_P_T(spsc_msgbuf_workload, blocking, flow::msgbufs::spsc_msgbuf<>);

INSTANTIATE_TEST_SUITE_P(spsc_msgbuf_workload, spsc_msgbuf_workload,
                         ::testing::Values(std::make_tuple(1000, 16, 1, 1),
                                           std::make_tuple(1000, 32, 1, 1),
                                           std::make_tuple(1000, 64, 1, 1),
                                           std::make_tuple(1000, 128, 1, 1)));

TEST_T(spsc_msgbuf, rollover, flow::msgbufs::spsc_msgbuf<std::uint8_t>);

TEST_T(spsc_msgbuf, nonblocking_callback, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, blocking_callback, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, padding, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, exception_callback, flow::msgbufs::spsc_msgbuf<>);

TEST_T(spsc_msgbuf, input_validation, flow::msgbufs::spsc_msgbuf<>);

}  // namespace tests::unit::msgbufs
