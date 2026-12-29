#include <flow/queues/spsc_queue.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/queue.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::queues {

TEST(spsc_queue, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(sizeof(flow::queues::spsc_queue<int, std::size_t, 10>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::queues::spsc_queue<int, std::size_t, 10>) ==
                std::hardware_destructive_interference_size);
  static_assert(sizeof(flow::queues::spsc_queue<int, std::uint8_t>) ==
                std::hardware_destructive_interference_size * 2);
  static_assert(alignof(flow::queues::spsc_queue<int, std::uint8_t>) ==
                std::hardware_destructive_interference_size);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(spsc_queue, capacity) {
  EXPECT_EQ(
      (flow::queues::spsc_queue<std::string, std::size_t, 128>().capacity()),
      128);
  EXPECT_EQ(
      (flow::queues::spsc_queue<std::string, std::size_t, 64>().capacity()),
      64);
  using queue_type = flow::queues::spsc_queue<std::string>;
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(128)).capacity(),
      128);
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(64)).capacity(),
      64);
}

TEST_T(spsc_queue, minimal_capacity, flow::queues::spsc_queue<int>, 1);

TEST_T(spsc_queue, size_capacity, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, nonblocking_smoke, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, blocking_smoke, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, mixed_smoke, flow::queues::spsc_queue<int>);

using alignment_queue_type = flow::queues::spsc_queue<
    int, std::size_t, swiss::kDynamicExtent<std::size_t>, alignof(int) * 2,
    swiss::leak_detector_allocator<int, true>>;
TEST_T(spsc_queue, mixed_smoke, alignment_queue_type);

TEST_T(spsc_queue, blocking_push, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, blocking_pop, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, stop_token_noop, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, blocking_push_stop_token, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, blocking_pop_stop_token, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, capacity_one, flow::queues::spsc_queue<int>);

TEST_T(spsc_queue, queue_destructor,
       flow::queues::spsc_queue<std::shared_ptr<int>>);

TEST_T(spsc_queue, item_destructor,
       flow::queues::spsc_queue<std::shared_ptr<int>>);

TEST_T(spsc_queue, non_copyable_item_type,
       flow::queues::spsc_queue<std::unique_ptr<int>>);

TEST_T(spsc_queue, non_default_constructible_type,
       flow::queues::spsc_queue<std::reference_wrapper<int>>);

TEST_T(spsc_queue, pop_assignable_type, flow::queues::spsc_queue<int>);

using allocator_queue_type =
    flow::queues::spsc_queue<int, std::size_t,
                             swiss::kDynamicExtent<std::size_t>, alignof(int),
                             swiss::leak_detector_allocator<int, true>>;
TEST_T(spsc_queue, allocator, allocator_queue_type);

class spsc_queue_workload
    : public ::testing::TestWithParam<std::tuple<
          std::size_t /* items_size */, std::size_t /* queue_capacity */,
          std::size_t /* producers */, std::size_t /* consumers */>> {};

TEST_P_T(spsc_queue_workload, nonblocking, flow::queues::spsc_queue<int>);

TEST_P_T(spsc_queue_workload, blocking, flow::queues::spsc_queue<int>);

INSTANTIATE_TEST_SUITE_P(spsc_queue_workload, spsc_queue_workload,
                         ::testing::Values(std::make_tuple(1000, 4, 1, 1),
                                           std::make_tuple(1000, 16, 1, 1),
                                           std::make_tuple(1000, 32, 1, 1),
                                           std::make_tuple(1000, 64, 1, 1),
                                           std::make_tuple(1000, 128, 1, 1)));

TEST(spsc_queue, queued_producers_nonblocking) { GTEST_SKIP(); }

TEST(spsc_queue, queued_producers_blocking) { GTEST_SKIP(); }

TEST(spsc_queue, queued_consumers_nonblocking) { GTEST_SKIP(); }

TEST(spsc_queue, queued_consumers_blocking) { GTEST_SKIP(); }

using uint8_index_queue_type = flow::queues::spsc_queue<int, std::uint8_t>;
TEST_T(spsc_queue, rollover, uint8_index_queue_type);

}  // namespace tests::unit::queues
