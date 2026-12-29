#include <flow/queues/unsafe_queue.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/queue.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::queues {

TEST(unsafe_queue, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::queues::unsafe_queue<int, std::size_t, 10>) == 24);
  static_assert(alignof(flow::queues::unsafe_queue<int, std::size_t, 10>) == 8);
  static_assert(sizeof(flow::queues::unsafe_queue<int>) == 32);
  static_assert(alignof(flow::queues::unsafe_queue<int>) == 8);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(unsafe_queue, capacity) {
  EXPECT_EQ(
      (flow::queues::unsafe_queue<std::string, std::size_t, 128>().capacity()),
      128);
  EXPECT_EQ(
      (flow::queues::unsafe_queue<std::string, std::size_t, 64>().capacity()),
      64);
  using queue_type = flow::queues::unsafe_queue<std::string>;
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(128)).capacity(),
      128);
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(64)).capacity(),
      64);
}

TEST_T(unsafe_queue, minimal_capacity, flow::queues::unsafe_queue<int>, 1);

TEST(unsafe_queue, size_capacity) { GTEST_SKIP(); }

TEST_T(unsafe_queue, nonblocking_smoke, flow::queues::unsafe_queue<int>);

TEST(unsafe_queue, blocking_smoke) { GTEST_SKIP(); }

TEST(unsafe_queue, mixed_smoke) { GTEST_SKIP(); }

TEST(unsafe_queue, blocking_push) { GTEST_SKIP(); }

TEST(unsafe_queue, blocking_pop) { GTEST_SKIP(); }

TEST(unsafe_queue, stop_token_noop) { GTEST_SKIP(); }

TEST(unsafe_queue, blocking_push_stop_token) { GTEST_SKIP(); }

TEST(unsafe_queue, blocking_pop_stop_token) { GTEST_SKIP(); }

TEST(unsafe_queue, capacity_one) { GTEST_SKIP(); }

TEST(unsafe_queue, queue_destructor) { GTEST_SKIP(); }

TEST(unsafe_queue, item_destructor) { GTEST_SKIP(); }

TEST(unsafe_queue, non_copyable_item_type) { GTEST_SKIP(); }

TEST(unsafe_queue, non_default_constructible_type) { GTEST_SKIP(); }

TEST(unsafe_queue, pop_assignable_type) { GTEST_SKIP(); }

TEST(unsafe_queue, allocator) { GTEST_SKIP(); }

TEST(unsafe_queue, nonblocking) { GTEST_SKIP(); }

TEST(unsafe_queue, blocking) { GTEST_SKIP(); }

TEST(unsafe_queue, queued_producers_nonblocking) { GTEST_SKIP(); }

TEST(unsafe_queue, queued_producers_blocking) { GTEST_SKIP(); }

TEST(unsafe_queue, queued_consumers_nonblocking) { GTEST_SKIP(); }

TEST(unsafe_queue, queued_consumers_blocking) { GTEST_SKIP(); }

using uint8_index_queue_type = flow::queues::unsafe_queue<int, std::uint8_t>;
TEST_T(unsafe_queue, rollover, uint8_index_queue_type);

}  // namespace tests::unit::queues
