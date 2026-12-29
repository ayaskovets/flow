#include <flow/queues/locked_ring_buffer.hpp>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

#include "../templates/queue.hpp"
#include "../templates/templates.hpp"

namespace tests::unit::queues {

TEST(locked_ring_buffer, size) {
  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)
  static_assert(
      sizeof(flow::queues::locked_ring_buffer<int, std::size_t, 10>) == 216);
  static_assert(
      alignof(flow::queues::locked_ring_buffer<int, std::size_t, 10>) == 8);
  static_assert(sizeof(flow::queues::locked_ring_buffer<int, std::uint8_t>) ==
                224);
  static_assert(alignof(flow::queues::locked_ring_buffer<int, std::uint8_t>) ==
                8);
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}

TEST(locked_ring_buffer, capacity) {
  EXPECT_EQ((flow::queues::locked_ring_buffer<std::string, std::size_t, 128>()
                 .capacity()),
            128);
  EXPECT_EQ((flow::queues::locked_ring_buffer<std::string, std::size_t, 64>()
                 .capacity()),
            64);
  using queue_type = flow::queues::locked_ring_buffer<std::string>;
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(128)).capacity(),
      128);
  EXPECT_EQ(
      queue_type(*queue_type::refined_capacity_type::construct(64)).capacity(),
      64);
}

TEST_T(locked_ring_buffer, minimal_capacity,
       flow::queues::locked_ring_buffer<int>, 1);

TEST_T(locked_ring_buffer, size_capacity,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, nonblocking_smoke,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, blocking_smoke,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, mixed_smoke, flow::queues::locked_ring_buffer<int>);

using alignment_queue_type = flow::queues::locked_ring_buffer<
    int, std::size_t, swiss::kDynamicExtent<std::size_t>, alignof(int) * 2,
    swiss::leak_detector_allocator<int, true>>;
TEST_T(locked_ring_buffer, mixed_smoke, alignment_queue_type);

TEST_T(locked_ring_buffer, blocking_push,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, blocking_pop, flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, stop_token_noop,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, blocking_push_stop_token,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, blocking_pop_stop_token,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, capacity_one, flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, queue_destructor,
       flow::queues::locked_ring_buffer<std::shared_ptr<int>>);

TEST_T(locked_ring_buffer, item_destructor,
       flow::queues::locked_ring_buffer<std::shared_ptr<int>>);

TEST_T(locked_ring_buffer, non_copyable_item_type,
       flow::queues::locked_ring_buffer<std::unique_ptr<int>>);

TEST_T(locked_ring_buffer, non_default_constructible_type,
       flow::queues::locked_ring_buffer<std::reference_wrapper<int>>);

TEST_T(locked_ring_buffer, pop_assignable_type,
       flow::queues::locked_ring_buffer<int>);

using allocator_queue_type = flow::queues::locked_ring_buffer<
    int, std::size_t, swiss::kDynamicExtent<std::size_t>, alignof(int),
    swiss::leak_detector_allocator<int, true>>;
TEST_T(locked_ring_buffer, allocator, allocator_queue_type);

class locked_ring_buffer_workload
    : public ::testing::TestWithParam<std::tuple<
          std::size_t /* items_size */, std::size_t /* queue_capacity */,
          std::size_t /* producers */, std::size_t /* consumers */>> {};

TEST_P_T(locked_ring_buffer_workload, nonblocking,
         flow::queues::locked_ring_buffer<int>);

TEST_P_T(locked_ring_buffer_workload, blocking,
         flow::queues::locked_ring_buffer<int>);

INSTANTIATE_TEST_SUITE_P(locked_ring_buffer_workload,
                         locked_ring_buffer_workload,
                         ::testing::Values(std::make_tuple(1000, 4, 1, 1),
                                           std::make_tuple(1000, 16, 2, 2),
                                           std::make_tuple(1000, 32, 4, 1),
                                           std::make_tuple(1000, 64, 1, 4),
                                           std::make_tuple(1000, 128, 4, 4)));

TEST_T(locked_ring_buffer, queued_producers_nonblocking,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, queued_producers_blocking,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, queued_consumers_nonblocking,
       flow::queues::locked_ring_buffer<int>);

TEST_T(locked_ring_buffer, queued_consumers_blocking,
       flow::queues::locked_ring_buffer<int>);

using uint8_index_queue_type =
    flow::queues::locked_ring_buffer<int, std::uint8_t>;
TEST_T(locked_ring_buffer, rollover, uint8_index_queue_type);

}  // namespace tests::unit::queues
