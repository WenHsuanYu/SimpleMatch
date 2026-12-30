#pragma once

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

namespace simplematch::matching {

namespace detail {

/** Keeps Kafka recovery metadata requests from inheriting the hot-path poll timeout. */
std::chrono::milliseconds kafka_offset_query_timeout(std::chrono::milliseconds poll_timeout);

/** Returns the bounded number of committed-offset attempts allowed during startup. */
std::size_t kafka_offset_query_max_attempts() noexcept;

/** Retries coordinator transitions or unstable transaction offsets; other
 * errors fail closed. */
bool kafka_offset_query_should_retry(RdKafka::ErrorCode error) noexcept;

/** Returns the bounded exponential delay before a retry, indexed from zero. */
std::chrono::milliseconds kafka_offset_query_backoff(std::size_t retry_index) noexcept;

/** One committed-offset attempt, retaining whether its error came from the request or entry. */
struct KafkaOffsetQueryAttempt {
  RdKafka::ErrorCode error{RdKafka::ERR_NO_ERROR};
  std::optional<std::int64_t> committed_offset;
  bool error_from_query{};
};

/** Retries coordinator and unstable-offset errors within a bounded budget. */
KafkaOffsetQueryAttempt kafka_offset_query_with_retry(
    const std::function<KafkaOffsetQueryAttempt()> &attempt);

} // namespace detail

/** Direct-assignment Kafka consumer used by one Matching partition process. */
class RdkafkaDirectPartitionKafkaConsumer final : public DirectPartitionKafkaConsumer {
public:
  RdkafkaDirectPartitionKafkaConsumer(
      const std::string& bootstrap_servers,
      const std::string& consumer_group,
      std::chrono::milliseconds poll_timeout);
  ~RdkafkaDirectPartitionKafkaConsumer() override;

  RdkafkaDirectPartitionKafkaConsumer(const RdkafkaDirectPartitionKafkaConsumer &) = delete;
  RdkafkaDirectPartitionKafkaConsumer &operator=(const RdkafkaDirectPartitionKafkaConsumer &) = delete;
  RdkafkaDirectPartitionKafkaConsumer(RdkafkaDirectPartitionKafkaConsumer&&) = delete;
  RdkafkaDirectPartitionKafkaConsumer& operator=(RdkafkaDirectPartitionKafkaConsumer&&) = delete;

  /** Verify a required topic against the selected fixed topology before readiness. */
  void validate_topic_topology(const std::string& topic, MatchingTopologyProfile profile,
                               std::chrono::milliseconds timeout);
  /** Pins the partition; seek starts native fetching at an explicit offset. */
  void assign(const DirectKafkaPartitionAssignment &assignment) override;
  [[nodiscard]] std::optional<AssignedCommandRecord> poll() override;
  [[nodiscard]] DirectKafkaPartitionOffsets offsets() override;
  [[nodiscard]] std::vector<AssignedCommandRecord> read_retained_batch(
      RecordOffset first,
      RecoveryNextOffset end,
      std::size_t maximum_records) override;
  void seek(std::int64_t next_offset) override;


private:
  friend class RdkafkaAtomicCommandPublisher;
  struct Implementation;

  std::unique_ptr<Implementation> implementation_;
  std::chrono::milliseconds poll_timeout_;
  std::optional<DirectKafkaPartitionAssignment> assignment_;
};

/** Production fixed-partition transactional producer, used by the live Driver.
 * The assigned source and Driver-owned runtime guard must outlive all active
 * calls; the Driver revokes its guard before destruction. */
class RdkafkaAtomicCommandPublisher final : public AtomicCommandPublisher {
 public:
  RdkafkaAtomicCommandPublisher(
      std::string bootstrap_servers, std::string events_topic,
      RdkafkaDirectPartitionKafkaConsumer& source);
  ~RdkafkaAtomicCommandPublisher() override;

  RdkafkaAtomicCommandPublisher(const RdkafkaAtomicCommandPublisher&) = delete;
  RdkafkaAtomicCommandPublisher& operator=(const RdkafkaAtomicCommandPublisher&) = delete;
  RdkafkaAtomicCommandPublisher(RdkafkaAtomicCommandPublisher&&) = delete;
  RdkafkaAtomicCommandPublisher& operator=(RdkafkaAtomicCommandPublisher&&) = delete;

  void set_runtime_permitted(std::function<bool()> permitted) override;
  void revoke_runtime_permission() noexcept override;

  /** Resolve a predecessor with the fixed transactional identity. An expired
   * deadline, lost permission, or failed initialization is terminal. */
  [[nodiscard]] bool initialize(std::chrono::steady_clock::time_point deadline,
                                const std::atomic<bool>& shutdown_requested) override;

  /** Commits one complete command's ordered outputs and source offset + 1.
   * The coordinator owns the first stable Recovery Boundary; subsequent
   * calls must be contiguous. False is terminal, never a batch retry. */
  [[nodiscard]] bool publish_command(std::int64_t source_offset,
      std::span<MatchingEventRecord> records,
      std::chrono::steady_clock::time_point deadline) override;


  [[nodiscard]] const std::string& failure_reason() const noexcept override;

 private:
  struct Implementation;
  std::unique_ptr<Implementation> implementation_;
};

/** Read-only read_committed reader for retained matching.events, used only in strict monotonic mode. */
class RdkafkaCommittedEventHistoryReader final : public CommittedEventHistoryReader {
 public:
  RdkafkaCommittedEventHistoryReader(
      std::string bootstrap_servers,
      std::string events_topic,
      MatchingTopologyProfile profile,
      std::chrono::milliseconds poll_timeout);
  ~RdkafkaCommittedEventHistoryReader() override;

  RdkafkaCommittedEventHistoryReader(const RdkafkaCommittedEventHistoryReader&) = delete;
  RdkafkaCommittedEventHistoryReader& operator=(const RdkafkaCommittedEventHistoryReader&) = delete;
  RdkafkaCommittedEventHistoryReader(RdkafkaCommittedEventHistoryReader&&) = delete;
  RdkafkaCommittedEventHistoryReader& operator=(RdkafkaCommittedEventHistoryReader&&) = delete;

  [[nodiscard]] RetainedMatchingEventHistory read_committed_history(
      std::int32_t partition,
      const std::atomic<bool>& shutdown_requested) override;

 private:
  std::string bootstrap_servers_;
  std::string events_topic_;
  MatchingTopologyProfile profile_;
  std::chrono::milliseconds poll_timeout_;
};

} // namespace simplematch::matching
