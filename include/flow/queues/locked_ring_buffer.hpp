#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <stop_token>
#include <type_traits>

#include <swiss/aligned.hpp>
#include <swiss/dynamic_extent.hpp>
#include <swiss/ebo.hpp>
#include <swiss/manual_lifetime.hpp>
#include <swiss/mixins.hpp>
#include <swiss/predicates.hpp>
#include <swiss/scope_exit.hpp>
#include <swiss/throw_or_abort.hpp>

namespace flow::queues {

/**
 * @brief Locked ring buffer for many producers and many consumers
 * @note Implemented as a ring buffer
 * @note Serves as a naive baseline implementation of an MPMC queue
 * @note Capacity must be a power of 2 for efficient division
 * @warning Uses standard locking privitives (i.e. std::mutex and
 * std::condition_variable) and thus not safe to use in any coroutine
 * environment
 */
template <std::destructible Value, std::unsigned_integral Index = std::size_t,
          Index Capacity     = swiss::kDynamicExtent<Index>,
          Index Alignment    = alignof(swiss::manual_lifetime<Value>),
          typename Allocator = std::allocator<Value>>
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
class locked_ring_buffer : public swiss::non_copyable,
                           public swiss::non_movable {
  /**
   * @section Private type aliases
   */
 private:
  using entry_type         = swiss::manual_lifetime<Value>;
  using aligned_entry_type = swiss::aligned<entry_type, Alignment>;

  /**
   * @section Public type aliases
   */
 public:
  using value_type      = Value;
  using reference       = Value &;
  using const_reference = Value const &;
  using pointer         = Value *;
  using const_pointer   = Value const *;
  using index_type      = Index;
  using allocator_type  = std::allocator_traits<
       Allocator>::template rebind_alloc<aligned_entry_type>;

  /**
   * @section Special member function helpers
   */
 private:
  [[nodiscard]] static constexpr auto valid(index_type capacity) noexcept
      -> bool {
    return swiss::is_power_of_two(capacity);
  }

  constexpr void initialize() noexcept {
    for (index_type index = 0; index < *capacity_; ++index) {
      std::allocator_traits<allocator_type>::construct(allocator_,
                                                       aligned_at(index));
    }
  }

  constexpr void deinitialize() noexcept {
    for (index_type index = 0; index < *capacity_; ++index) {
      std::allocator_traits<allocator_type>::destroy(allocator_,
                                                     aligned_at(index));
    }
  }

  /**
   * @section Special member functions
   */
 public:
  explicit constexpr locked_ring_buffer(
      allocator_type allocator = allocator_type())
    requires(Capacity != swiss::kDynamicExtent<index_type>)
      : allocator_(std::move(allocator)),
        ring_buffer_(std::allocator_traits<allocator_type>::allocate(
            allocator_, Capacity)) {
    static_assert(valid(Capacity),
                  "locked_ring_buffer::locked_ring_buffer(): invalid capacity");
    initialize();
  }

  explicit constexpr locked_ring_buffer(
      index_type capacity, allocator_type allocator = allocator_type())
    requires(Capacity == swiss::kDynamicExtent<index_type>)
      : allocator_(std::move(allocator)),
        capacity_(capacity),
        ring_buffer_([&] -> aligned_entry_type * {
          if (!valid(capacity)) {
            swiss::throw_or_abort<std::invalid_argument>(
                "locked_ring_buffer::locked_ring_buffer(): invalid capacity");
          }
          return std::allocator_traits<allocator_type>::allocate(allocator_,
                                                                 capacity);
        }()) {
    initialize();
  }

  constexpr ~locked_ring_buffer() noexcept {
    clear();
    deinitialize();
    std::allocator_traits<allocator_type>::deallocate(allocator_, ring_buffer_,
                                                      *capacity_);
  }

  /**
   * @section Nonblocking public interface
   */
 public:
  template <typename... Args>
  constexpr auto try_emplace(Args &&... args) -> bool
    requires(std::constructible_from<value_type, Args...>)
  {
    return try_push([&](pointer front) -> void {
      std::allocator_traits<allocator_type>::construct(
          allocator_, front, std::forward<Args>(args)...);
    });
  }

  constexpr auto try_push(const_reference value) -> bool {
    return try_emplace<const_reference>(value);
  }

  constexpr auto try_push(value_type && value) -> bool {
    return try_emplace<value_type &&>(std::move(value));
  }

  template <typename Arg>
  constexpr auto try_pop(Arg & value) -> bool
    requires(std::is_assignable_v<Arg &, value_type>)
  {
    return try_pop([&](pointer front) -> void {
      swiss::scope_exit const scope_exit([&] noexcept -> void {
        std::allocator_traits<allocator_type>::destroy(allocator_, front);
      });
      value = std::move(*front);
    });
  }

  /**
   * @section Cancellable blocking public interface
   */
 public:
  template <typename... Args>
  constexpr auto emplace(std::stop_token const & stop_token, Args &&... args)
      -> bool
    requires(std::constructible_from<value_type, Args...>)
  {
    return push(stop_token, [&](pointer front) -> void {
      std::allocator_traits<allocator_type>::construct(
          allocator_, front, std::forward<Args>(args)...);
    });
  }

  constexpr auto push(std::stop_token const & stop_token, const_reference value)
      -> bool {
    return emplace(stop_token, value);
  }

  constexpr auto push(std::stop_token const & stop_token, value_type && value)
      -> bool {
    return emplace(stop_token, std::move(value));
  }

  template <typename Arg>
  constexpr auto pop(std::stop_token const & stop_token, Arg & value) -> bool
    requires(std::is_assignable_v<Arg &, value_type>)
  {
    return pop(stop_token, [&](pointer front) -> void {
      swiss::scope_exit const scope_exit([&] noexcept -> void {
        std::allocator_traits<allocator_type>::destroy(allocator_, front);
      });
      value = std::move(*front);
    });
  }

  /**
   * @section Blocking public interface
   */
 public:
  template <typename... Args>
  constexpr void emplace(Args &&... args)
    requires(std::constructible_from<value_type, Args...>)
  {
    emplace(std::stop_token{}, std::forward<Args>(args)...);
  }

  constexpr void push(const_reference value) { push(std::stop_token{}, value); }

  constexpr void push(value_type && value) {
    push(std::stop_token{}, std::move(value));
  }

  template <typename Arg>
  constexpr void pop(Arg & value)
    requires(std::is_assignable_v<Arg &, value_type>)
  {
    pop(std::stop_token{}, value);
  }

  /**
   * @section Additional public interface
   */
 public:
  [[nodiscard]] constexpr auto capacity() const noexcept -> std::size_t {
    return *capacity_;
  }

  [[nodiscard]] constexpr auto size() const -> std::size_t {
    std::lock_guard const lock(mutex_);
    return size(push_to_, pop_from_);
  }

  [[nodiscard]] constexpr auto empty() const -> bool {
    std::lock_guard const lock(mutex_);
    return empty(push_to_, pop_from_);
  }

  constexpr void clear() {
    std::lock_guard const lock(mutex_);
    while (!empty(push_to_, pop_from_)) {
      std::allocator_traits<allocator_type>::destroy(allocator_, at(pop_from_));
      ++pop_from_;
    }
    push_available_cv_.notify_all();
  }

  [[nodiscard]] constexpr auto get_allocator() const
      noexcept(std::is_nothrow_copy_constructible_v<allocator_type>)
          -> allocator_type {
    return allocator_;
  }

  /**
   * @section Class layout
   */
 private:
  [[no_unique_address]] allocator_type allocator_;

  [[no_unique_address]] swiss::ebo<
      index_type, Capacity == swiss::kDynamicExtent<index_type>, Capacity> const
      capacity_;
  aligned_entry_type * const ring_buffer_;

  mutable std::mutex mutex_;

  std::condition_variable_any pop_available_cv_;
  index_type push_to_ = 0;
  std::condition_variable_any push_available_cv_;
  index_type pop_from_ = 0;

  /**
   * @section Private utility methods
   */
 private:
  [[nodiscard]] constexpr auto size(index_type push_to,
                                    index_type pop_from) const noexcept
      -> index_type {
    return push_to - pop_from;
  }

  [[nodiscard]] constexpr auto full(index_type push_to,
                                    index_type pop_from) const noexcept
      -> bool {
    return *capacity_ == size(push_to, pop_from);
  }

  [[nodiscard]] constexpr auto empty(index_type push_to,
                                     index_type pop_from) const noexcept
      -> bool {
    return push_to == pop_from;
  }

  [[nodiscard]] constexpr auto aligned_at(index_type index) const noexcept
      -> aligned_entry_type * {
    index_type const slot = index & static_cast<index_type>(*capacity_ - 1);
    return ring_buffer_ + slot;
  }

  [[nodiscard]] constexpr auto at(index_type index) const noexcept -> pointer {
    return &***aligned_at(index);
  }

  /**
   * @section Private callback-based implementation helpers
   */
 private:
  template <typename Callback>
  static constexpr bool is_callback = std::invocable<Callback, pointer>;

  /**
   * @section Private callback-based implementation
   */
 private:
  template <typename Callback>
  constexpr auto try_push(Callback && callback) -> bool
    requires(is_callback<Callback>)
  {
    std::lock_guard const lock(mutex_);
    if (full(push_to_, pop_from_)) {
      return false;
    }

    std::invoke(std::forward<Callback>(callback), at(push_to_));

    ++push_to_;
    pop_available_cv_.notify_one();

    return true;
  }

  template <typename Callback>
  constexpr auto try_pop(Callback && callback) -> bool
    requires(is_callback<Callback>)
  {
    std::lock_guard const lock(mutex_);
    if (empty(push_to_, pop_from_)) {
      return false;
    }

    swiss::scope_exit const scope_exit([&] noexcept -> void {
      ++pop_from_;
      push_available_cv_.notify_one();
    });

    std::invoke(std::forward<Callback>(callback), at(pop_from_));

    return true;
  }

 private:
  template <typename Callback>
  constexpr auto push(std::stop_token const & stop_token, Callback && callback)
      -> bool
    requires(is_callback<Callback>)
  {
    std::unique_lock lock(mutex_);
    if (!push_available_cv_.wait(lock, stop_token, [&] noexcept -> bool {
          return !full(push_to_, pop_from_);
        })) {
      return false;
    }

    std::invoke(std::forward<Callback>(callback), at(push_to_));

    ++push_to_;
    pop_available_cv_.notify_one();

    return true;
  }

  template <typename Callback>
  constexpr auto pop(std::stop_token const & stop_token, Callback && callback)
      -> bool
    requires(is_callback<Callback>)
  {
    std::unique_lock lock(mutex_);
    if (!pop_available_cv_.wait(lock, stop_token, [&] noexcept -> bool {
          return !empty(push_to_, pop_from_);
        })) {
      return false;
    }

    swiss::scope_exit const scope_exit([&] noexcept -> void {
      ++pop_from_;
      push_available_cv_.notify_one();
    });

    std::invoke(std::forward<Callback>(callback), at(pop_from_));

    return true;
  }
};

}  // namespace flow::queues
