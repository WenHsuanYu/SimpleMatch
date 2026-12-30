#include <gtest/gtest.h>
#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

#include "matching_test_support.hpp"

namespace simplematch::matching {
namespace {
const std::atomic<bool> kNoShutdownRequested{false};
constexpr int kTransientFailureAttempts = 3;
constexpr int kFixtureCommittedOffset = 2;
constexpr auto kResolvedCommittedOffset = 42;
constexpr auto kConsumerPollTimeoutMs = 100;
constexpr std::int32_t kFirstOutOfRangeLocalPartition = 5;

TEST(RdkafkaRuntimeAdapterTest, GivesRecoveryMetadataQueriesAtLeastOneSecond) {
  EXPECT_EQ(detail::kafka_offset_query_timeout(std::chrono::milliseconds(100)),
            std::chrono::seconds(1));
  EXPECT_EQ(detail::kafka_offset_query_timeout(std::chrono::milliseconds(1500)),
            std::chrono::milliseconds(1500));
}

TEST(RdkafkaRuntimeAdapterTest, RejectsLocalOutOfRangeConsumerPartitionBeforeAssign) {
  RdkafkaDirectPartitionKafkaConsumer consumer(
      "127.0.0.1:1", "local-partition-check",
      std::chrono::milliseconds(kConsumerPollTimeoutMs));
  EXPECT_THROW(consumer.assign({.topic = "matching.commands",
                                .partition = kFirstOutOfRangeLocalPartition,
                                .profile = MatchingTopologyProfile::kFivePartitions}),
               std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest, AtomicRuntimeCancellationDeniesBrokerInitialization) {
  RdkafkaDirectPartitionKafkaConsumer source(
      "127.0.0.1:1", "atomic-runtime-cancel",
      std::chrono::milliseconds(kConsumerPollTimeoutMs));
  source.assign({.topic = "matching.commands", .partition = 0});
  RdkafkaAtomicCommandPublisher publisher("127.0.0.1:1", "matching.events", source);
  publisher.set_runtime_permitted([] { return false; });
  EXPECT_FALSE(publisher.initialize(std::chrono::steady_clock::now() +
                                    std::chrono::seconds(2), kNoShutdownRequested));
  EXPECT_EQ(publisher.failure_reason(), "MATCHING_TRANSACTION_RUNTIME_STOPPED stage=init");
  EXPECT_FALSE(publisher.initialize(std::chrono::steady_clock::now() +
                                    std::chrono::seconds(2), kNoShutdownRequested));
  EXPECT_EQ(publisher.failure_reason(), "MATCHING_TRANSACTION_RUNTIME_STOPPED stage=init");
  EXPECT_THROW(publisher.set_runtime_permitted([] { return true; }), std::logic_error);
}

TEST(RdkafkaRuntimeAdapterTest, ShutdownCancelsInitializationBeforeMetadata) {
  RdkafkaDirectPartitionKafkaConsumer source(
      "127.0.0.1:1", "atomic-shutdown",
      std::chrono::milliseconds(kConsumerPollTimeoutMs));
  source.assign({.topic = "matching.commands", .partition = 0});
  RdkafkaAtomicCommandPublisher publisher("127.0.0.1:1", "matching.events", source);
  const std::atomic<bool> stop{true};
  EXPECT_FALSE(publisher.initialize(std::chrono::steady_clock::now() +
                                    std::chrono::seconds(2), stop));
  EXPECT_TRUE(publisher.failure_reason().empty());
  EXPECT_FALSE(publisher.initialize(std::chrono::steady_clock::now() +
                                    std::chrono::seconds(2), kNoShutdownRequested));
  EXPECT_EQ(publisher.failure_reason(), "MATCHING_TRANSACTION_LIFECYCLE_INVALID stage=init");
}

TEST(RdkafkaRuntimeAdapterTest,
     RejectsConsumerTimeoutBeyondLibrdkafkaIntRange) {
  const auto timeout =
      std::chrono::milliseconds(std::numeric_limits<int>::max()) +
      std::chrono::milliseconds(1);

  EXPECT_THROW(RdkafkaDirectPartitionKafkaConsumer(
                   "127.0.0.1:1", "timeout-boundary-test", timeout),
               std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest, RetriesOnlyCoordinatorTransitionsAndUnstableOffsets) {
  EXPECT_TRUE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR_NOT_COORDINATOR));
  EXPECT_TRUE(detail::kafka_offset_query_should_retry(
      RdKafka::ERR_UNSTABLE_OFFSET_COMMIT));
  EXPECT_FALSE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR__TIMED_OUT));
  EXPECT_FALSE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR__TRANSPORT));
}

TEST(RdkafkaRuntimeAdapterTest, UsesBoundedExponentialCoordinatorBackoff) {
  EXPECT_EQ(detail::kafka_offset_query_max_attempts(), 5U);
  EXPECT_EQ(detail::kafka_offset_query_backoff(0), std::chrono::milliseconds(100));
  EXPECT_EQ(detail::kafka_offset_query_backoff(1), std::chrono::milliseconds(200));
  EXPECT_EQ(detail::kafka_offset_query_backoff(2), std::chrono::milliseconds(400));
  EXPECT_EQ(detail::kafka_offset_query_backoff(3), std::chrono::milliseconds(800));
  EXPECT_EQ(detail::kafka_offset_query_backoff(99), std::chrono::milliseconds(800));
}

TEST(RdkafkaRuntimeAdapterTest, RetriesACoordinatorTransitionBeforeReturningTheOffset) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    if (attempts < kTransientFailureAttempts) {
      return detail::KafkaOffsetQueryAttempt{
          .error = RdKafka::ERR_NOT_COORDINATOR,
          .committed_offset = std::nullopt,
          .error_from_query = true};
    }
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_NO_ERROR,
        .committed_offset = kResolvedCommittedOffset,
        .error_from_query = false};
  });

  EXPECT_EQ(attempts, 3U);
  EXPECT_EQ(result.error, RdKafka::ERR_NO_ERROR);
  ASSERT_TRUE(result.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(result.committed_offset), 42);
}

TEST(RdkafkaRuntimeAdapterTest,
     RetriesAnUnstableTransactionalOffsetUntilItIsResolved) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    if (attempts == 1) {
      return detail::KafkaOffsetQueryAttempt{
          .error = RdKafka::ERR_UNSTABLE_OFFSET_COMMIT,
          .committed_offset = std::nullopt,
          .error_from_query = false};
    }
    return detail::KafkaOffsetQueryAttempt{.error = RdKafka::ERR_NO_ERROR,
                                           .committed_offset = kFixtureCommittedOffset,
                                           .error_from_query = false};
  });

  EXPECT_EQ(attempts, 2U);
  EXPECT_EQ(result.error, RdKafka::ERR_NO_ERROR);
  ASSERT_TRUE(result.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(result.committed_offset), 2);
}

TEST(RdkafkaRuntimeAdapterTest, StopsImmediatelyOnANonRetryableOffsetError) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{.error = RdKafka::ERR__TIMED_OUT,
                                           .committed_offset = std::nullopt,
                                           .error_from_query = true};
  });

  EXPECT_EQ(attempts, 1U);
  EXPECT_EQ(result.error, RdKafka::ERR__TIMED_OUT);
}

TEST(RdkafkaRuntimeAdapterTest, FailsClosedAfterTheCoordinatorRetryBudgetIsExhausted) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_NOT_COORDINATOR,
        .committed_offset = std::nullopt,
        .error_from_query = true};
  });

  EXPECT_EQ(attempts, detail::kafka_offset_query_max_attempts());
  EXPECT_EQ(result.error, RdKafka::ERR_NOT_COORDINATOR);
  EXPECT_TRUE(result.error_from_query);
}

TEST(RdkafkaRuntimeAdapterTest,
     FailsClosedAfterAnUnstableOffsetRetryBudgetIsExhausted) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_UNSTABLE_OFFSET_COMMIT,
        .committed_offset = std::nullopt,
        .error_from_query = false};
  });

  EXPECT_EQ(attempts, detail::kafka_offset_query_max_attempts());
  EXPECT_EQ(result.error, RdKafka::ERR_UNSTABLE_OFFSET_COMMIT);
  EXPECT_FALSE(result.committed_offset.has_value());
}

}  // namespace
}  // namespace simplematch::matching
