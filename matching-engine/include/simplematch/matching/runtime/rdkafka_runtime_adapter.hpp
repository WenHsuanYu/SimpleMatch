#pragma once

#include <librdkafka/rdkafkacpp.h>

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
      std::string bootstrap_servers,
      std::string consumer_group,
      std::chrono::milliseconds poll_timeout);
  ~RdkafkaDirectPartitionKafkaConsumer() override;

  RdkafkaDirectPartitionKafkaConsumer(const RdkafkaDirectPartitionKafkaConsumer &) = delete;
  RdkafkaDirectPartitionKafkaConsumer &operator=(const RdkafkaDirectPartitionKafkaConsumer &) = delete;
  RdkafkaDirectPartitionKafkaConsumer(RdkafkaDirectPartitionKafkaConsumer&&) = delete;
  RdkafkaDirectPartitionKafkaConsumer& operator=(RdkafkaDirectPartitionKafkaConsumer&&) = delete;

  void assign(const DirectKafkaPartitionAssignment &assignment) override;
  [[nodiscard]] std::optional<AssignedCommandRecord> poll() override;
  void commit_synchronously(std::int64_t next_offset) override;
  [[nodiscard]] DirectKafkaPartitionOffsets offsets() override;
  [[nodiscard]] std::vector<AssignedCommandRecord> read_retained_batch(
      std::int64_t first_offset,
      std::int64_t end_offset,
      std::size_t maximum_records) override;
  void seek(std::int64_t next_offset) override;

  /** Finish a controlled handover: close the direct consumer and forbid
   * further offset commits before the old Owner releases its Lease. */
  [[nodiscard]] bool finish_for_handover();

private:
  friend class RdkafkaAtomicCommandPublisher;
  struct Implementation;

  std::unique_ptr<Implementation> implementation_;
  std::chrono::milliseconds poll_timeout_;
  std::optional<DirectKafkaPartitionAssignment> assignment_;
};

/** Idempotent Kafka producer for the deterministic matching.events record value. */
class RdkafkaMatchingEventPublisher final : public MatchingEventPublisher {
  static constexpr std::size_t kDefaultMaximumInFlight = 1024;

public:
  RdkafkaMatchingEventPublisher(
      const std::string &bootstrap_servers,
      std::string topic,
      std::chrono::milliseconds flush_timeout,
      MatchingTopologyProfile profile);
  RdkafkaMatchingEventPublisher(
      std::string bootstrap_servers,
      std::string topic,
      std::chrono::milliseconds flush_timeout,
      std::size_t maximum_in_flight = kDefaultMaximumInFlight);
  RdkafkaMatchingEventPublisher(
      const std::string &bootstrap_servers,
      std::string topic,
      std::chrono::milliseconds flush_timeout,
      std::size_t maximum_in_flight,
      MatchingTopologyProfile profile);
  ~RdkafkaMatchingEventPublisher() override;

  RdkafkaMatchingEventPublisher(const RdkafkaMatchingEventPublisher &) = delete;
  RdkafkaMatchingEventPublisher &operator=(const RdkafkaMatchingEventPublisher &) = delete;
  RdkafkaMatchingEventPublisher(RdkafkaMatchingEventPublisher&&) = delete;
  RdkafkaMatchingEventPublisher& operator=(RdkafkaMatchingEventPublisher&&) = delete;

  [[nodiscard]] bool publish(const MatchingEventRecord &record) override;
  [[nodiscard]] bool supports_async() const noexcept override { return true; }
  [[nodiscard]] MatchingPublicationSubmitResult submit_async(
      const MatchingEventRecord &record, std::uint64_t publication_id) override;
  void service() override;
  [[nodiscard]] std::optional<MatchingPublicationCompletion> next_completion() override;

  /** One-shot graceful handover. Require every delivery callback to have been
   * consumed, flush and destroy the producer before releasing owner authority.
   * A timeout or unconsumed callback denies release. */
  [[nodiscard]] bool finish_for_handover();

private:
  struct Implementation;

  std::unique_ptr<Implementation> implementation_;
  std::string topic_;
  std::chrono::milliseconds flush_timeout_;
  std::size_t maximum_in_flight_;
  MatchingTopologyProfile profile_;
};

/** Production fixed-partition transactional producer, used by the live Driver.
 * The assigned source and Driver-owned runtime guard must outlive all active
 * calls; the Driver revokes its guard before destruction. */
class RdkafkaAtomicCommandPublisher final : public AtomicCommandPublisher {
 public:
  RdkafkaAtomicCommandPublisher(
      std::string bootstrap_servers, std::string events_topic,
      RdkafkaDirectPartitionKafkaConsumer& source,
      std::shared_ptr<const PartitionOwnershipPermit> permit);
  ~RdkafkaAtomicCommandPublisher() override;

  RdkafkaAtomicCommandPublisher(const RdkafkaAtomicCommandPublisher&) = delete;
  RdkafkaAtomicCommandPublisher& operator=(const RdkafkaAtomicCommandPublisher&) = delete;
  RdkafkaAtomicCommandPublisher(RdkafkaAtomicCommandPublisher&&) = delete;
  RdkafkaAtomicCommandPublisher& operator=(RdkafkaAtomicCommandPublisher&&) = delete;

  void set_runtime_permitted(std::function<bool()> permitted) override;
  void revoke_runtime_permission() noexcept override;

  /** Resolve a predecessor with the fixed transactional identity. An expired
   * deadline, lost permission, or failed initialization is terminal. */
  [[nodiscard]] bool initialize(std::chrono::steady_clock::time_point deadline) override;

  /** Commits one complete command's ordered outputs and source offset + 1.
   * The coordinator owns the first stable Recovery Boundary; subsequent
   * calls must be contiguous. False is terminal, never a batch retry. */
  [[nodiscard]] bool publish_command(std::int64_t source_offset,
      std::span<const MatchingEventRecord> records,
      std::chrono::steady_clock::time_point deadline) override;

  /** Only a successfully initialized idle producer can certify handover. */
  [[nodiscard]] bool finish_for_handover() override;

  [[nodiscard]] const std::string& failure_reason() const noexcept override;

 private:
  struct Implementation;
  std::unique_ptr<Implementation> implementation_;
};

} // namespace simplematch::matching
