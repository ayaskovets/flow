#include <flow/stream.hpp>
#include <flow/streams/spsc_stream.hpp>
#include <flow/streams/unsafe_stream.hpp>

#include <gtest/gtest.h>

namespace tests::unit {

TEST(stream, spsc_stream) {
  using stream_type = flow::streams::spsc_stream<>;

  static_assert(flow::concepts::stream<stream_type>);
  static_assert(flow::concepts::nonblocking_stream<stream_type>);
  static_assert(flow::concepts::noexcept_nonblocking_stream<stream_type>);
  static_assert(flow::concepts::blocking_stream<stream_type>);
  static_assert(flow::concepts::noexcept_blocking_stream<stream_type>);
  static_assert(flow::concepts::cancellable_blocking_stream<stream_type>);
  static_assert(
      flow::concepts::noexcept_cancellable_blocking_stream<stream_type>);
}

TEST(stream, unsafe_stream) {
  using stream_type = flow::streams::unsafe_stream<>;

  static_assert(flow::concepts::stream<stream_type>);
  static_assert(flow::concepts::nonblocking_stream<stream_type>);
  static_assert(flow::concepts::noexcept_nonblocking_stream<stream_type>);
  static_assert(!flow::concepts::blocking_stream<stream_type>);
  static_assert(!flow::concepts::noexcept_blocking_stream<stream_type>);
  static_assert(!flow::concepts::cancellable_blocking_stream<stream_type>);
  static_assert(
      !flow::concepts::noexcept_cancellable_blocking_stream<stream_type>);
}

}  // namespace tests::unit
