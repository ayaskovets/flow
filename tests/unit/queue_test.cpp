#include <flow/queue.hpp>
#include <flow/queues/locked_ring_buffer.hpp>
#include <flow/queues/mpmc_queue.hpp>
#include <flow/queues/mpsc_queue.hpp>
#include <flow/queues/spmc_queue.hpp>
#include <flow/queues/spsc_queue.hpp>
#include <flow/queues/unbounded_spsc_queue.hpp>
#include <flow/queues/unsafe_queue.hpp>

#include <gtest/gtest.h>

namespace tests::unit {

TEST(queue, locked_ring_buffer) {
  using queue_type = flow::queues::locked_ring_buffer<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(!flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(!flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type, int>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

TEST(queue, mpmc_queue) {
  using queue_type = flow::queues::mpmc_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

TEST(queue, mpsc_queue) {
  using queue_type = flow::queues::mpsc_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

TEST(queue, spmc_queue) {
  using queue_type = flow::queues::spmc_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
}

TEST(queue, spsc_queue) {
  using queue_type = flow::queues::spsc_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

TEST(queue, unbounded_spsc_queue) {
  using queue_type = flow::queues::unbounded_spsc_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(!flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(!flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::blocking_queue<queue_type>);
  static_assert(flow::concepts::blocking_queue<queue_type, int>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

TEST(queue, unsafe_queue) {
  using queue_type = flow::queues::unsafe_queue<int>;

  static_assert(flow::concepts::queue<queue_type>);
  static_assert(flow::concepts::queue<queue_type, int>);
  static_assert(flow::concepts::nonblocking_queue<queue_type>);
  static_assert(flow::concepts::nonblocking_queue<queue_type, int>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type>);
  static_assert(flow::concepts::noexcept_nonblocking_queue<queue_type, int>);
  static_assert(!flow::concepts::blocking_queue<queue_type>);
  static_assert(!flow::concepts::blocking_queue<queue_type, int>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type>);
  static_assert(!flow::concepts::noexcept_blocking_queue<queue_type, int>);
  static_assert(!flow::concepts::cancellable_blocking_queue<queue_type>);
  static_assert(!flow::concepts::cancellable_blocking_queue<queue_type, int>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_queue<queue_type, int>);
}

}  // namespace tests::unit
