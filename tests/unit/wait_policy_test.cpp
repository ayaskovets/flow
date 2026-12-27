#include <flow/wait_policies/noop_wait_policy.hpp>
#include <flow/wait_policies/yield_wait_policy.hpp>
#include <flow/wait_policy.hpp>

#include <gtest/gtest.h>

namespace tests::unit {

TEST(wait_policy, noop_wait_policy) {
  static_assert(
      flow::concepts::wait_policy<flow::wait_policies::noop_wait_policy>);
}

TEST(wait_policy, yield_wait_policy) {
  static_assert(
      flow::concepts::wait_policy<flow::wait_policies::yield_wait_policy>);
}

}  // namespace tests::unit
