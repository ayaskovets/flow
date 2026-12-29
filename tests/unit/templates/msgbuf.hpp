#pragma once

#include <flow/msgbuf.hpp>

#include <algorithm>
#include <atomic>
#include <latch>
#include <limits>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <swiss/leak_detector_allocator.hpp>

namespace tests::unit::templates {
// NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers)

template <flow::concepts::msgbuf T>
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

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void size_capacity()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);

  std::vector<std::byte> msg(8);
  Msgbuf msgbuf(kCapacity);

  EXPECT_EQ(msgbuf.size(), 0);
  EXPECT_EQ(msgbuf.capacity(), *kCapacity);
  EXPECT_EQ(msgbuf.try_pop(
                [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); }),
            0);

  msgbuf.push(std::vector(8, std::byte(0)));
  EXPECT_EQ(msgbuf.size(), 16);
  EXPECT_EQ(msgbuf.capacity(), *kCapacity);

  for (std::size_t i = 0; i < *kCapacity * *kCapacity * 2; ++i) {
    msgbuf.push(std::vector(8, std::byte(0)));
    EXPECT_EQ(msgbuf.size(), 32);
    EXPECT_EQ(msgbuf.capacity(), *kCapacity);

    EXPECT_EQ(msgbuf.pop(msg), 8);
    EXPECT_EQ(msgbuf.size(), 16);
    EXPECT_EQ(msgbuf.capacity(), *kCapacity);
  }

  msgbuf.clear();
  EXPECT_EQ(msgbuf.size(), 0);
  EXPECT_TRUE(msgbuf.empty());
}

template <flow::concepts::nonblocking_msgbuf Msgbuf>
constexpr void nonblocking_smoke()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(64);

  std::vector<std::byte> msg(16);
  Msgbuf msgbuf(kCapacity);

  EXPECT_EQ(msgbuf.try_pop(msg), 0);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(0))));
  EXPECT_TRUE(msgbuf.try_push(std::vector(16, std::byte(1))));
  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(2))));
  EXPECT_FALSE(msgbuf.try_push(std::vector(1, std::byte(3))));

  EXPECT_EQ(msgbuf.try_pop(msg), 8);
  msg.resize(8);
  EXPECT_EQ(msg, std::vector(8, std::byte(0)));

  msg.resize(16);
  EXPECT_EQ(msgbuf.try_pop(msg), 16);
  EXPECT_EQ(msg, std::vector(16, std::byte(1)));

  EXPECT_EQ(msgbuf.try_pop(msg), 8);
  msg.resize(8);
  EXPECT_EQ(msg, std::vector(8, std::byte(2)));

  EXPECT_TRUE(msgbuf.try_push(std::vector(1, std::byte(4))));
  EXPECT_EQ(msgbuf.try_pop(std::span<std::byte>(msg.data(), 1)), 1);
  msg.resize(1);
  EXPECT_EQ(msg, std::vector(1, std::byte(4)));

  EXPECT_EQ(msgbuf.try_pop(msg), 0);
}

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void blocking_smoke()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(64);

  std::vector<std::byte> msg(16);
  Msgbuf msgbuf(kCapacity);

  msgbuf.push(std::vector(8, std::byte(0)));
  msgbuf.push(std::vector(16, std::byte(1)));
  msgbuf.push(std::vector(8, std::byte(2)));

  EXPECT_EQ(msgbuf.pop(msg), 8);
  msg.resize(8);
  EXPECT_EQ(msg, std::vector(8, std::byte(0)));

  msg.resize(16);
  EXPECT_EQ(msgbuf.pop(msg), 16);
  EXPECT_EQ(msg, std::vector(16, std::byte(1)));

  EXPECT_EQ(msgbuf.pop(msg), 8);
  msg.resize(8);
  EXPECT_EQ(msg, std::vector(8, std::byte(2)));

  msgbuf.push(std::vector(1, std::byte(4)));
  EXPECT_EQ(msgbuf.pop(std::span<std::byte>(msg.data(), 1)), 1);
  msg.resize(1);
  EXPECT_EQ(msg, std::vector(1, std::byte(4)));
}

template <typename Msgbuf>
constexpr void mixed_smoke()
  requires(flow::concepts::blocking_msgbuf<Msgbuf> &&
           flow::concepts::nonblocking_msgbuf<Msgbuf> &&
           Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(64);

  std::vector<std::byte> msg(8);
  Msgbuf msgbuf(kCapacity);

  EXPECT_EQ(msgbuf.size(), 0);
  EXPECT_EQ(msgbuf.try_pop(msg), 0);
  EXPECT_EQ(msgbuf.size(), 0);

  msgbuf.push(std::vector(8, std::byte(0)));
  EXPECT_EQ(msgbuf.size(), 16);

  msgbuf.push(std::vector(8, std::byte(1)));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(2))));
  EXPECT_EQ(msgbuf.size(), 48);

  EXPECT_EQ(msgbuf.pop(msg), 8);
  EXPECT_EQ(msg, std::vector(8, std::byte(0)));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(3))));
  EXPECT_EQ(msgbuf.size(), 48);

  EXPECT_EQ(msgbuf.pop(msg), 8);
  EXPECT_EQ(msg, std::vector(8, std::byte(1)));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.pop(msg), 8);
  EXPECT_EQ(msg, std::vector(8, std::byte(2)));
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_EQ(msgbuf.try_pop(msg), 8);
  EXPECT_EQ(msg, std::vector(8, std::byte(3)));
  EXPECT_EQ(msgbuf.size(), 0);
}

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void blocking_push()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  Msgbuf msgbuf(kCapacity);

  msgbuf.push(std::vector(8, std::byte(0)));

  std::jthread const consumer([&] -> void {
    std::array<std::byte, 8> msg{};
    EXPECT_EQ(msgbuf.try_pop(msg), 8);
    EXPECT_EQ(msg, (std::array{std::byte(0), std::byte(0), std::byte(0),
                               std::byte(0), std::byte(0), std::byte(0),
                               std::byte(0), std::byte(0)}));
  });

  std::array<std::byte, 3> msg{};
  msgbuf.push(std::vector(2, std::byte(1)));
  EXPECT_EQ(msgbuf.pop(msg), 2);
  EXPECT_EQ(msg, (std::array{std::byte(1), std::byte(1), std::byte(0)}));
}

template <typename Msgbuf>
constexpr void blocking_pop()
  requires(flow::concepts::blocking_msgbuf<Msgbuf> &&
           flow::concepts::nonblocking_msgbuf<Msgbuf> &&
           Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  Msgbuf msgbuf(kCapacity);

  std::jthread const producer([&] -> void {
    EXPECT_TRUE(msgbuf.try_push(std::vector(2, std::byte(1))));
  });

  std::array<std::byte, 3> msg{};
  EXPECT_EQ(msgbuf.pop(msg), 2);
  EXPECT_EQ(msg, (std::array{std::byte(1), std::byte(1), std::byte(0)}));
}

template <flow::concepts::cancellable_blocking_msgbuf Msgbuf>
constexpr void stop_token_noop()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);

  std::array<std::byte, 1> msg{};
  Msgbuf msgbuf(kCapacity);

  EXPECT_TRUE(msgbuf.push(std::stop_token{}, std::array<std::byte, 1>{}));
  EXPECT_TRUE(msgbuf.push(std::stop_token{}, std::array<std::byte, 1>{}));

  std::stop_source stop_source;
  EXPECT_TRUE(stop_source.request_stop());

  EXPECT_FALSE(
      msgbuf.push(stop_source.get_token(), std::array<std::byte, 1>{}));

  EXPECT_TRUE(msgbuf.pop(std::stop_token{}, msg));
  EXPECT_TRUE(msgbuf.pop(std::stop_token{}, msg));

  EXPECT_FALSE(msgbuf.pop(stop_source.get_token(), msg));
}

template <flow::concepts::cancellable_blocking_msgbuf Msgbuf>
constexpr void blocking_push_stop_token()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  Msgbuf msgbuf(kCapacity);

  EXPECT_TRUE(msgbuf.push(std::stop_token{}, std::vector(2, std::byte(0))));

  std::jthread const consumer([&](std::stop_token stop_token) -> void {
    EXPECT_FALSE(msgbuf.push(stop_token, std::vector(2, std::byte(0))));
  });
}

template <flow::concepts::cancellable_blocking_msgbuf Msgbuf>
constexpr void blocking_pop_stop_token()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  std::array<std::byte, 2> msg{};
  Msgbuf msgbuf(kCapacity);

  EXPECT_TRUE(msgbuf.push(std::stop_token{}, std::vector(2, std::byte(0))));
  EXPECT_TRUE(msgbuf.pop(std::stop_token{}, msg));

  std::jthread const producer([&](std::stop_token stop_token) -> void {
    EXPECT_FALSE(msgbuf.pop(stop_token, msg));
  });
}

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void allocator()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  swiss::leak_detector_allocator<typename Msgbuf::allocator_type::value_type,
                                 true>
      allocator;
  allocator.clear();

  EXPECT_TRUE(allocator.empty());
  {
    Msgbuf const msgbuf(kCapacity, allocator);
    EXPECT_FALSE(allocator.empty());
  }
  EXPECT_TRUE(allocator.empty());
}

template <flow::concepts::nonblocking_msgbuf Msgbuf>
constexpr void nonblocking(auto const & param)
  requires(Msgbuf::header_size() == 8)
{
  auto const & [msg_count, msgbuf_capacity, producers, consumers] = param;

  std::size_t const msg_size = std::max<std::size_t>(1, msgbuf_capacity / 7);

  Msgbuf msgbuf(*Msgbuf::refined_capacity_type::construct(
      static_cast<typename Msgbuf::index_type>(msgbuf_capacity)));
  std::latch latch(static_cast<std::ptrdiff_t>(producers + consumers));

  std::vector<std::atomic<std::size_t>> pushed_byte_counts(
      std::numeric_limits<std::uint8_t>::max());
  std::vector<std::atomic<std::size_t>> popped_byte_counts(
      std::numeric_limits<std::uint8_t>::max());
  std::atomic<std::size_t> push_index = 0;
  std::atomic<std::size_t> pop_index  = 0;

  {
    std::vector<std::jthread> threads;
    threads.reserve(producers + consumers);
    for (std::size_t i = 0; i < producers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        std::vector<std::byte> msg(msg_size);
        while (true) {
          std::size_t const index = push_index.fetch_add(msg_size);
          if (index >= msg_count) {
            return;
          }
          for (std::byte & byte : msg) {
            byte = std::byte(index % std::numeric_limits<std::uint8_t>::max());
            ++pushed_byte_counts[static_cast<std::size_t>(byte)];
          }
          while (!msgbuf.try_push(msg)) {
          }
        }
      });
    }
    for (std::size_t i = 0; i < consumers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        std::vector<std::byte> msg(msg_size);
        while (true) {
          std::size_t const index = pop_index.fetch_add(msg_size);
          if (index >= msg_count) {
            return;
          }
          while (msgbuf.try_pop(msg) == 0) {
          }
          for (std::byte const byte : msg) {
            ++popped_byte_counts[static_cast<std::size_t>(byte)];
          }
        }
      });
    }
  }

  EXPECT_EQ(pushed_byte_counts, popped_byte_counts);
}

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void blocking(auto const & param)
  requires(Msgbuf::header_size() == 8)
{
  auto const & [msg_count, msgbuf_capacity, producers, consumers] = param;

  std::size_t const msg_size = std::max<std::size_t>(1, msgbuf_capacity / 7);

  Msgbuf msgbuf(*Msgbuf::refined_capacity_type::construct(
      static_cast<typename Msgbuf::index_type>(msgbuf_capacity)));
  std::latch latch(static_cast<std::ptrdiff_t>(producers + consumers));

  std::vector<std::atomic<std::size_t>> pushed_byte_counts(
      std::numeric_limits<std::uint8_t>::max());
  std::vector<std::atomic<std::size_t>> popped_byte_counts(
      std::numeric_limits<std::uint8_t>::max());
  std::atomic<std::size_t> push_index = 0;
  std::atomic<std::size_t> pop_index  = 0;

  {
    std::vector<std::jthread> threads;
    threads.reserve(producers + consumers);
    for (std::size_t i = 0; i < producers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        std::vector<std::byte> msg(msg_size);
        while (true) {
          std::size_t const index = push_index.fetch_add(msg_size);
          if (index >= msg_count) {
            return;
          }
          for (std::byte & byte : msg) {
            byte = std::byte(index % std::numeric_limits<std::uint8_t>::max());
            ++pushed_byte_counts[static_cast<std::size_t>(byte)];
          }
          msgbuf.push(msg);
        }
      });
    }
    for (std::size_t i = 0; i < consumers; ++i) {
      threads.emplace_back([&] -> void {
        latch.arrive_and_wait();

        std::vector<std::byte> msg(msg_size);
        while (true) {
          std::size_t const index = pop_index.fetch_add(msg_size);
          if (index >= msg_count) {
            return;
          }
          EXPECT_EQ(msgbuf.pop(msg), msg_size);
          for (std::byte const byte : msg) {
            ++popped_byte_counts[static_cast<std::size_t>(byte)];
          }
        }
      });
    }
  }

  EXPECT_EQ(pushed_byte_counts, popped_byte_counts);
}

template <flow::concepts::nonblocking_msgbuf Msgbuf>
constexpr void rollover()
  requires(std::is_same_v<typename Msgbuf::index_type, std::uint8_t>)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);
  constexpr std::size_t kRepeats  = 3;

  std::vector<std::byte> msg(8);
  Msgbuf msgbuf(kCapacity);

  for (std::size_t repeat = 0; repeat < kRepeats; ++repeat) {
    for (std::size_t i = 0;
         i < std::numeric_limits<typename Msgbuf::index_type>::max(); ++i) {
      EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(1))));
      EXPECT_EQ(msgbuf.try_pop(msg), 8);
      EXPECT_EQ(msg, std::vector(8, std::byte(1)));
    }
  }
}

template <flow::concepts::nonblocking_msgbuf Msgbuf>
constexpr void nonblocking_callback()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);

  Msgbuf msgbuf(kCapacity);

  EXPECT_TRUE(
      msgbuf.try_push(8, [](std::span<std::byte> chunk) noexcept -> void {
        EXPECT_EQ(chunk.size(), 8);
      }));
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_TRUE(
      msgbuf.try_push(8, [](std::span<std::byte> chunk) noexcept -> void {
        EXPECT_EQ(chunk.size(), 8);
      }));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 0);
}

template <flow::concepts::blocking_msgbuf Msgbuf>
constexpr void blocking_callback()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);

  Msgbuf msgbuf(kCapacity);

  msgbuf.push(8, [](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  });
  EXPECT_EQ(msgbuf.size(), 16);

  msgbuf.push(8, [](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  });
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_EQ(msgbuf.pop([](std::span<std::byte> chunk) noexcept -> void {
    EXPECT_EQ(chunk.size(), 8);
  }),
            8);
  EXPECT_EQ(msgbuf.size(), 0);
}

template <flow::concepts::nonblocking_msgbuf Msgbuf>
constexpr void padding()
  requires(Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(64);

  Msgbuf msgbuf(kCapacity);

  EXPECT_TRUE(msgbuf.try_push(std::vector(16, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 24);

  EXPECT_TRUE(msgbuf.try_push(std::vector(24, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 56);

  EXPECT_FALSE(msgbuf.try_push(std::vector(1, std::byte(0))));

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 16);
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_TRUE(msgbuf.try_push(std::vector(24, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 64);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 24);
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 24);
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_FALSE(msgbuf.try_push(std::vector(33, std::byte(0))));

  EXPECT_TRUE(msgbuf.try_push(std::vector(24, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 48);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 24);
  EXPECT_EQ(msgbuf.size(), 16);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 8);
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_TRUE(msgbuf.try_push(std::vector(16, std::byte(0))));
  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 16);
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_TRUE(msgbuf.try_push(std::vector(24, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 32);

  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 24);
  EXPECT_EQ(msgbuf.size(), 0);
}

template <typename Msgbuf>
constexpr void exception_callback()
  requires(flow::concepts::blocking_msgbuf<Msgbuf> &&
           flow::concepts::nonblocking_msgbuf<Msgbuf> &&
           Msgbuf::header_size() == 8)
{
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(32);

  Msgbuf msgbuf(kCapacity);

  EXPECT_ANY_THROW(msgbuf.try_push(
      4, [](std::span<std::byte>) -> void { throw std::runtime_error(""); }));
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_EQ(msgbuf.try_pop(
                [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); }),
            0);
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_ANY_THROW(msgbuf.push(
      4, [](std::span<std::byte>) -> void { throw std::runtime_error(""); }));
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_EQ(msgbuf.try_pop(
                [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); }),
            0);
  EXPECT_EQ(msgbuf.size(), 0);

  EXPECT_TRUE(msgbuf.try_push(std::vector(8, std::byte(0))));
  EXPECT_EQ(msgbuf.size(), 16);
  EXPECT_EQ(msgbuf.try_pop([](std::span<std::byte>) noexcept -> void {}), 8);
  EXPECT_EQ(msgbuf.size(), 0);
}

template <typename Msgbuf>
constexpr void input_validation() {
  constexpr auto kCapacity = *Msgbuf::refined_capacity_type::construct(16);

  std::array<std::byte, 0> empty_bytes{};
  std::array<std::byte, *kCapacity + 1> overflow_bytes{};
  Msgbuf msgbuf(kCapacity);

  if constexpr (flow::concepts::nonblocking_msgbuf<Msgbuf>) {
    EXPECT_FALSE(msgbuf.try_push(overflow_bytes));
    EXPECT_FALSE(msgbuf.try_pop(overflow_bytes));

    EXPECT_EQ(msgbuf.try_push(empty_bytes), 0);
    EXPECT_EQ(msgbuf.try_pop(empty_bytes), 0);
  }

  if constexpr (flow::concepts::blocking_msgbuf<Msgbuf>) {
    msgbuf.push(overflow_bytes.size(),
                [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); });

    msgbuf.push(empty_bytes.size(),
                [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); });
  }

  if constexpr (flow::concepts::cancellable_blocking_msgbuf<Msgbuf>) {
    EXPECT_FALSE(msgbuf.push(std::stop_token{}, overflow_bytes));
    EXPECT_FALSE(msgbuf.push(
        std::stop_token{}, overflow_bytes.size(),
        [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); }));

    EXPECT_FALSE(msgbuf.push(std::stop_token{}, empty_bytes));
    EXPECT_FALSE(msgbuf.pop(std::stop_token{}, empty_bytes));

    EXPECT_FALSE(msgbuf.push(
        std::stop_token{}, empty_bytes.size(),
        [](std::span<std::byte>) noexcept -> void { GTEST_FAIL(); }));
  }
}

// NOLINTEND(cppcoreguidelines-avoid-magic-numbers)
}  // namespace tests::unit::templates
