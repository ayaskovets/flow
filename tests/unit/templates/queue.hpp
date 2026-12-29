#pragma once

#include <flow/queue.hpp>

#include <algorithm>
#include <atomic>
#include <latch>
#include <limits>
#include <ranges>
#include <stop_token>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

namespace tests::unit::templates {
// NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)

template <flow::concepts::queue T>
constexpr void minimal_capacity(std::size_t capacity) {
  for (std::size_t i = 0; i < capacity; ++i) {
    auto const value = T::refined_capacity_type::construct(
        static_cast<typename T::index_type>(i));
    EXPECT_FALSE(value.has_value());
  }
  auto const value = T::refined_capacity_type::construct(
      static_cast<typename T::index_type>(capacity));
  ASSERT_TRUE(value.has_value());
  T const object(*value);
  EXPECT_EQ(object.capacity(), capacity);
}

template <flow::concepts::blocking_queue Queue>
constexpr void size_capacity() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(8);

  typename Queue::value_type value{};
  Queue queue(kCapacity);

  EXPECT_EQ(queue.size(), 0);
  EXPECT_EQ(queue.capacity(), *kCapacity);

  queue.push(value);
  queue.emplace();
  EXPECT_EQ(queue.size(), 2);
  EXPECT_EQ(queue.capacity(), *kCapacity);

  for (std::size_t i = 0; i < *kCapacity * *kCapacity * 2; ++i) {
    queue.emplace();
    EXPECT_EQ(queue.size(), 3);
    EXPECT_EQ(queue.capacity(), *kCapacity);

    queue.pop(value);
    EXPECT_EQ(queue.size(), 2);
    EXPECT_EQ(queue.capacity(), *kCapacity);
  }

  queue.clear();
  EXPECT_EQ(queue.size(), 0);
  EXPECT_TRUE(queue.empty());
}

template <flow::concepts::nonblocking_queue Queue>
constexpr void nonblocking_smoke()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(4);

  int value{};
  Queue queue(kCapacity);

  EXPECT_FALSE(queue.try_pop(value));

  EXPECT_TRUE(queue.try_push(0));
  EXPECT_TRUE(queue.try_push(1));
  EXPECT_TRUE(queue.try_push(2));
  EXPECT_TRUE(queue.try_push(3));

  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 0);
  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 1);
  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 2);
  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 3);

  EXPECT_FALSE(queue.try_pop(value));

  EXPECT_TRUE(queue.try_push(4));
  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 4);
}

template <flow::concepts::blocking_queue Queue>
constexpr void blocking_smoke()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(4);

  int value{};
  Queue queue(kCapacity);

  queue.push(0);
  queue.push(1);
  queue.push(2);
  queue.push(3);

  queue.pop(value);
  EXPECT_EQ(value, 0);
  queue.pop(value);
  EXPECT_EQ(value, 1);
  queue.pop(value);
  EXPECT_EQ(value, 2);
  queue.pop(value);
  EXPECT_EQ(value, 3);

  queue.push(4);
  queue.pop(value);
  EXPECT_EQ(value, 4);
}

template <typename Queue>
constexpr void mixed_smoke()
  requires(flow::concepts::blocking_queue<Queue> &&
           flow::concepts::nonblocking_queue<Queue> &&
           std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  int value{};
  Queue queue(kCapacity);

  EXPECT_EQ(queue.size(), 0);
  EXPECT_FALSE(queue.try_pop(value));
  EXPECT_EQ(queue.size(), 0);

  queue.push(1);
  EXPECT_EQ(queue.size(), 1);

  queue.push(2);
  EXPECT_EQ(queue.size(), 2);
  EXPECT_FALSE(queue.try_emplace(3));
  EXPECT_EQ(queue.size(), 2);

  queue.pop(value);
  EXPECT_EQ(value, 1);
  EXPECT_EQ(queue.size(), 1);

  queue.emplace(4);
  EXPECT_EQ(queue.size(), 2);
  EXPECT_FALSE(queue.try_push(5));
  EXPECT_EQ(queue.size(), 2);

  queue.pop(value);
  EXPECT_EQ(value, 2);
  EXPECT_EQ(queue.size(), 1);

  queue.pop(value);
  EXPECT_EQ(value, 4);
  EXPECT_EQ(queue.size(), 0);
  EXPECT_FALSE(queue.try_pop(value));
  EXPECT_EQ(queue.size(), 0);
}

template <flow::concepts::blocking_queue Queue>
constexpr void blocking_push()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  Queue queue(kCapacity);

  queue.push(1);
  queue.push(2);

  std::jthread const consumer([&] -> void {
    int value{};
    EXPECT_TRUE(queue.try_pop(value));
    EXPECT_EQ(value, 1);
  });

  queue.push(3);

  int value{};
  queue.pop(value);
  EXPECT_EQ(value, 2);
}

template <flow::concepts::blocking_queue Queue>
constexpr void blocking_pop()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  Queue queue(kCapacity);

  std::jthread const producer([&] -> void { EXPECT_TRUE(queue.try_push(2)); });

  int value{};
  queue.pop(value);
  EXPECT_EQ(value, 2);
}

template <flow::concepts::cancellable_blocking_queue Queue>
constexpr void stop_token_noop() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  typename Queue::value_type value{};
  Queue queue(kCapacity);

  EXPECT_TRUE(queue.push(std::stop_token{}, typename Queue::value_type{}));
  EXPECT_TRUE(queue.push(std::stop_token{}, typename Queue::value_type{}));

  std::stop_source stop_source;
  EXPECT_TRUE(stop_source.request_stop());

  EXPECT_FALSE(
      queue.push(stop_source.get_token(), typename Queue::value_type{}));

  EXPECT_TRUE(queue.pop(std::stop_token{}, value));
  EXPECT_TRUE(queue.pop(std::stop_token{}, value));

  EXPECT_FALSE(queue.pop(stop_source.get_token(), value));
}

template <flow::concepts::cancellable_blocking_queue Queue>
constexpr void blocking_push_stop_token() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  Queue queue(kCapacity);

  EXPECT_TRUE(queue.push(std::stop_token{}, typename Queue::value_type{}));
  EXPECT_TRUE(queue.emplace(std::stop_token{}));

  std::jthread const consumer([&](std::stop_token stop_token) -> void {
    EXPECT_FALSE(queue.push(stop_token, typename Queue::value_type{}));
    EXPECT_FALSE(queue.emplace(stop_token));
  });
}

template <flow::concepts::cancellable_blocking_queue Queue>
constexpr void blocking_pop_stop_token() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  typename Queue::value_type value{};
  Queue queue(kCapacity);

  EXPECT_TRUE(queue.emplace(std::stop_token{}));
  EXPECT_TRUE(queue.pop(std::stop_token{}, value));

  std::jthread const producer([&](std::stop_token stop_token) -> void {
    EXPECT_FALSE(queue.pop(stop_token, value));
  });
}

template <flow::concepts::queue Queue>
constexpr void capacity_one()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(1);

  int value{};
  Queue queue(kCapacity);

  EXPECT_FALSE(queue.try_pop(value));
  queue.push(1);
  EXPECT_FALSE(queue.try_push(3));

  queue.pop(value);
  EXPECT_EQ(value, 1);

  queue.push(4);
  EXPECT_FALSE(queue.try_push(5));

  queue.pop(value);
  EXPECT_EQ(value, 4);

  EXPECT_FALSE(queue.try_pop(value));
}

template <flow::concepts::blocking_queue Queue>
constexpr void queue_destructor()
  requires(std::same_as<typename Queue::value_type, std::shared_ptr<int>>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  std::shared_ptr<int> const value = std::make_shared<int>();

  {
    Queue queue(kCapacity);

    EXPECT_EQ(value.use_count(), 1);
    queue.push(value);
    EXPECT_EQ(value.use_count(), 2);
    queue.push(value);
    EXPECT_EQ(value.use_count(), 3);
  }

  EXPECT_EQ(value.use_count(), 1);
}

template <flow::concepts::blocking_queue Queue>
constexpr void item_destructor()
  requires(std::same_as<typename Queue::value_type, std::shared_ptr<int>>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  std::shared_ptr<int> value = std::make_shared<int>();
  Queue queue(kCapacity);

  EXPECT_EQ(value.use_count(), 1);

  queue.push(value);
  EXPECT_EQ(value.use_count(), 2);
  queue.push(value);
  EXPECT_EQ(value.use_count(), 3);
  queue.pop(value);
  EXPECT_EQ(value.use_count(), 2);
  queue.push(value);
  EXPECT_EQ(value.use_count(), 3);
  queue.pop(value);
  EXPECT_EQ(value.use_count(), 2);
  queue.pop(value);
  EXPECT_EQ(value.use_count(), 1);
}

template <flow::concepts::queue Queue>
constexpr void non_copyable_item_type()
  requires(std::same_as<typename Queue::value_type, std::unique_ptr<int>>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  std::unique_ptr<int> value{};
  Queue queue(kCapacity);

  queue.push(std::move(value));
  queue.pop(value);

  EXPECT_TRUE(queue.try_push(std::move(value)));
  EXPECT_TRUE(queue.try_pop(value));
}

template <flow::concepts::queue Queue>
constexpr void non_default_constructible_type()
  requires(
      std::same_as<typename Queue::value_type, std::reference_wrapper<int>>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  int value{};
  std::reference_wrapper<int> ref(value);
  Queue queue(kCapacity);

  queue.push(ref);
  queue.pop(ref);

  EXPECT_TRUE(queue.try_push(ref));
  EXPECT_TRUE(queue.try_pop(ref));
}

template <flow::concepts::queue Queue>
constexpr void pop_assignable_type()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  std::int64_t value{};
  Queue queue(kCapacity);

  queue.push(42);
  queue.pop(value);
  EXPECT_EQ(value, 42);

  value = {};

  EXPECT_TRUE(queue.try_push(42));
  EXPECT_TRUE(queue.try_pop(value));
  EXPECT_EQ(value, 42);
}

template <flow::concepts::blocking_queue Queue>
constexpr void allocator()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);

  swiss::leak_detector_allocator<typename Queue::allocator_type::value_type,
                                 true>
      allocator;
  allocator.clear();

  EXPECT_TRUE(allocator.empty());

  {
    int value{};
    Queue queue(kCapacity, allocator);
    EXPECT_EQ(queue.get_allocator(), allocator);

    queue.push(1);
    EXPECT_FALSE(allocator.empty());

    queue.push(2);
    EXPECT_FALSE(allocator.empty());

    queue.pop(value);
    EXPECT_EQ(value, 1);
    EXPECT_FALSE(allocator.empty());

    queue.pop(value);
    EXPECT_EQ(value, 2);
    EXPECT_FALSE(allocator.empty());
  }

  EXPECT_TRUE(allocator.empty());
}

template <flow::concepts::nonblocking_queue Queue>
constexpr void nonblocking(auto const & param)
  requires(std::same_as<typename Queue::value_type, int>)
{
  auto const & [items_size, queue_capacity, producers, consumers] = param;

  Queue queue(*Queue::refined_capacity_type::construct(
      static_cast<typename Queue::index_type>(queue_capacity)));
  std::latch latch(static_cast<std::ptrdiff_t>(producers + consumers));

  std::vector<int> const pushed_items =
      std::ranges::views::iota(0ZU, items_size) |
      std::ranges::to<std::vector<int>>();
  std::vector<int> popped_items(items_size);
  std::atomic<std::size_t> push_index = 0;
  std::atomic<std::size_t> pop_index  = 0;

  {
    std::vector<std::jthread> threads;
    threads.reserve(producers + consumers);
    for (std::size_t i = 0; i < producers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        while (true) {
          std::size_t const index = push_index++;
          if (index >= items_size) {
            return;
          }
          while (!queue.try_push(pushed_items[index])) {
          }
        }
      });
    }
    for (std::size_t i = 0; i < consumers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        while (true) {
          std::size_t const index = pop_index++;
          if (index >= items_size) {
            return;
          }
          while (!queue.try_pop(popped_items[index])) {
          }
        }
      });
    }
  }

  std::ranges::sort(popped_items);
  EXPECT_EQ(pushed_items, popped_items);
}

template <flow::concepts::blocking_queue Queue>
constexpr void blocking(auto const & param)
  requires(std::same_as<typename Queue::value_type, int>)
{
  auto const & [items_size, queue_capacity, producers, consumers] = param;

  Queue queue(*Queue::refined_capacity_type::construct(
      static_cast<typename Queue::index_type>(queue_capacity)));
  std::latch latch(static_cast<std::ptrdiff_t>(producers + consumers));

  std::vector<int> const pushed_items =
      std::ranges::views::iota(0ZU, items_size) |
      std::ranges::to<std::vector<int>>();
  std::vector<int> popped_items(items_size);
  std::atomic<std::size_t> push_index = 0;
  std::atomic<std::size_t> pop_index  = 0;

  {
    std::vector<std::jthread> threads;
    threads.reserve(producers + consumers);
    for (std::size_t i = 0; i < producers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        while (true) {
          std::size_t const index = push_index++;
          if (index >= items_size) {
            return;
          }
          queue.push(pushed_items[index]);
        }
      });
    }
    for (std::size_t i = 0; i < consumers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        while (true) {
          std::size_t const index = pop_index++;
          if (index >= items_size) {
            return;
          }
          queue.pop(popped_items[index]);
        }
      });
    }
  }

  std::ranges::sort(popped_items);
  EXPECT_EQ(pushed_items, popped_items);
}

template <flow::concepts::queue Queue>
constexpr void queued_producers_nonblocking() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);
  constexpr std::size_t kProducers = 16;

  Queue queue(kCapacity);
  std::latch latch(static_cast<std::ptrdiff_t>(kProducers + 1));

  queue.emplace();
  queue.emplace();

  std::vector<std::jthread> producers;
  producers.reserve(kProducers);
  for (std::size_t i = 0; i < kProducers; ++i) {
    producers.emplace_back([&] -> void {
      latch.count_down();
      queue.emplace();
    });
  }

  latch.arrive_and_wait();
  for (std::size_t i = 0; i < kProducers;) {
    typename Queue::value_type value{};
    i += queue.try_pop(value);
  }
}

template <flow::concepts::blocking_queue Queue>
constexpr void queued_producers_blocking() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);
  constexpr std::size_t kProducers = 16;

  Queue queue(kCapacity);
  std::latch latch(static_cast<std::ptrdiff_t>(kProducers + 1));

  queue.emplace();
  queue.emplace();

  std::vector<std::jthread> producers;
  producers.reserve(kProducers);
  for (std::size_t i = 0; i < kProducers; ++i) {
    producers.emplace_back([&] -> void {
      latch.count_down();
      queue.emplace();
    });
  }

  latch.arrive_and_wait();
  for (std::size_t i = 0; i < kProducers; ++i) {
    typename Queue::value_type value{};
    queue.pop(value);
  }
}

template <flow::concepts::nonblocking_queue Queue>
constexpr void queued_consumers_nonblocking() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);
  constexpr std::size_t kConsumers = 16;

  Queue queue(kCapacity);
  std::latch latch(static_cast<std::ptrdiff_t>(kConsumers + 1));

  std::vector<std::jthread> consumers;
  consumers.reserve(kConsumers);
  for (std::size_t i = 0; i < kConsumers; ++i) {
    consumers.emplace_back([&] -> void {
      typename Queue::value_type value{};
      latch.count_down();
      queue.pop(value);
    });
  }

  latch.arrive_and_wait();
  for (std::size_t i = 0; i < kConsumers;) {
    i += queue.try_emplace();
  }
}

template <flow::concepts::queue Queue>
constexpr void queued_consumers_blocking() {
  constexpr auto kCapacity = *Queue::refined_capacity_type::construct(2);
  constexpr std::size_t kConsumers = 16;

  Queue queue(kCapacity);
  std::latch latch(static_cast<std::ptrdiff_t>(kConsumers + 1));

  std::vector<std::jthread> consumers;
  consumers.reserve(kConsumers);
  for (std::size_t i = 0; i < kConsumers; ++i) {
    consumers.emplace_back([&] -> void {
      typename Queue::value_type value{};
      latch.count_down();
      queue.pop(value);
    });
  }

  latch.arrive_and_wait();
  for (std::size_t i = 0; i < kConsumers; ++i) {
    queue.emplace();
  }
}

template <flow::concepts::nonblocking_queue Queue>
constexpr void rollover()
  requires(std::same_as<typename Queue::value_type, int>)
{
  constexpr auto kCapacity        = *Queue::refined_capacity_type::construct(8);
  constexpr std::size_t kRepeats  = 3;

  int value{};
  Queue queue(kCapacity);

  for (std::size_t repeat = 0; repeat < kRepeats; ++repeat) {
    for (std::size_t i = 0;
         i < std::numeric_limits<typename Queue::index_type>::max(); ++i) {
      EXPECT_TRUE(queue.try_push(static_cast<int>(i)));
      EXPECT_TRUE(queue.try_pop(value));
      EXPECT_EQ(value, static_cast<int>(i));
    }
  }
}

// NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}  // namespace tests::unit::templates
