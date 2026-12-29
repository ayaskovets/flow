#include <flow/msgbuf.hpp>
#include <flow/msgbufs/mpsc_msgbuf.hpp>
#include <flow/msgbufs/spsc_msgbuf.hpp>
#include <flow/msgbufs/unsafe_msgbuf.hpp>

#include <gtest/gtest.h>

namespace tests::unit {

TEST(msgbuf, mpsc_msgbuf) {
  using msgbuf_type = flow::msgbufs::mpsc_msgbuf<>;

  static_assert(flow::concepts::msgbuf<msgbuf_type>);
  static_assert(flow::concepts::nonblocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::noexcept_nonblocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::blocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::noexcept_blocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::cancellable_blocking_msgbuf<msgbuf_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_msgbuf<msgbuf_type>);
}

TEST(msgbuf, spsc_msgbuf) {
  using msgbuf_type = flow::msgbufs::spsc_msgbuf<>;

  static_assert(flow::concepts::msgbuf<msgbuf_type>);
  static_assert(flow::concepts::nonblocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::noexcept_nonblocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::blocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::noexcept_blocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::cancellable_blocking_msgbuf<msgbuf_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_msgbuf<msgbuf_type>);
}

TEST(msgbuf, unsafe_msgbuf) {
  using msgbuf_type = flow::msgbufs::unsafe_msgbuf<>;

  static_assert(flow::concepts::msgbuf<msgbuf_type>);
  static_assert(flow::concepts::nonblocking_msgbuf<msgbuf_type>);
  static_assert(flow::concepts::noexcept_nonblocking_msgbuf<msgbuf_type>);
  static_assert(!flow::concepts::blocking_msgbuf<msgbuf_type>);
  static_assert(!flow::concepts::noexcept_blocking_msgbuf<msgbuf_type>);
  static_assert(!flow::concepts::cancellable_blocking_msgbuf<msgbuf_type>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_msgbuf<msgbuf_type>);
}

}  // namespace tests::unit
