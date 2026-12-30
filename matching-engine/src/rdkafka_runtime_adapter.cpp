#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

#include <librdkafka/rdkafkacpp.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {

using KafkaConfiguration = std::unique_ptr<RdKafka::Conf>;
using KafkaConsumer = std::unique_ptr<RdKafka::KafkaConsumer>;
using KafkaProducer = std::unique_ptr<RdKafka::Producer>;
using KafkaTopic = std::unique_ptr<RdKafka::Topic>;
using KafkaPartition = std::unique_ptr<RdKafka::TopicPartition>;
using KafkaMessage = std::unique_ptr<RdKafka::Message>;
constexpr auto kMinimumOffsetQueryTimeout = std::chrono::milliseconds(1000);
constexpr auto kTopicMetadataTimeout = std::chrono::milliseconds(10'000);
constexpr std::size_t kMaximumOffsetQueryAttempts = 5;
constexpr std::size_t kMaximumRetainedBatchIdlePolls = 1000;

KafkaConfiguration new_configuration() {
  KafkaConfiguration configuration(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (configuration == nullptr) {
    throw std::runtime_error("librdkafka could not allocate a Kafka configuration");
  }
  return configuration;
}

KafkaConsumer new_consumer(const KafkaConfiguration& configuration,
                           std::string_view failure_prefix) {
  std::string error;
  KafkaConsumer handle(
      RdKafka::KafkaConsumer::create(configuration.get(), error));
  if (handle == nullptr) {
    throw std::runtime_error(std::string(failure_prefix) + error);
  }
  return handle;
}

KafkaProducer new_producer(const KafkaConfiguration& configuration,
                           std::string_view failure_prefix) {
  std::string error;
  KafkaProducer handle(RdKafka::Producer::create(configuration.get(), error));
  if (handle == nullptr) {
    throw std::runtime_error(std::string(failure_prefix) + error);
  }
  return handle;
}

KafkaPartition new_partition(const std::string& topic, std::int32_t partition,
                             std::int64_t offset) {
  KafkaPartition entry(
      RdKafka::TopicPartition::create(topic, partition, offset));
  if (entry == nullptr) {
    throw std::runtime_error("librdkafka could not create the Matching Kafka partition");
  }
  return entry;
}

void set_required_configuration(RdKafka::Conf* configuration, const char* name,
                                const std::string& value) {
  std::string error;
  if (configuration->set(name, value, error) != RdKafka::Conf::CONF_OK) {
    throw std::invalid_argument(std::string("invalid Kafka configuration ") +
                                name + ": " + error);
  }
}

std::string kafka_error(RdKafka::ErrorCode error) {
  return RdKafka::err2str(error);
}

std::int32_t checked_partition(std::int32_t partition,
                               MatchingTopologyProfile profile) {
  if (!valid_matching_partition(profile, partition)) {
    throw std::invalid_argument(
        "Matching Kafka partition is outside the configured topology");
  }
  return partition;
}

std::int64_t checked_offset(std::int64_t offset) {
  if (offset < 0) {
    throw std::invalid_argument("Matching Kafka offset must not be negative");
  }
  return offset;
}

bool valid_librdkafka_timeout(std::chrono::milliseconds timeout) {
  return timeout > std::chrono::milliseconds::zero() &&
         timeout <= std::chrono::milliseconds(std::numeric_limits<int>::max());
}

} // namespace

namespace detail {

std::chrono::milliseconds kafka_offset_query_timeout(std::chrono::milliseconds poll_timeout) {
  return std::max(poll_timeout, kMinimumOffsetQueryTimeout);
}

std::size_t kafka_offset_query_max_attempts() noexcept {
  return kMaximumOffsetQueryAttempts;
}

bool kafka_offset_query_should_retry(RdKafka::ErrorCode error) noexcept {
  return error == RdKafka::ERR_NOT_COORDINATOR ||
         error == RdKafka::ERR_UNSTABLE_OFFSET_COMMIT;
}

std::chrono::milliseconds kafka_offset_query_backoff(std::size_t retry_index) noexcept {
  constexpr auto initial_backoff = std::chrono::milliseconds(100);
  constexpr auto maximum_backoff = std::chrono::milliseconds(800);
  const auto multiplier = retry_index < 3 ? (std::size_t{1} << retry_index) : std::size_t{8};
  const auto backoff = initial_backoff * static_cast<std::int64_t>(multiplier);
  return std::min(backoff, maximum_backoff);
}

KafkaOffsetQueryAttempt kafka_offset_query_with_retry(
    const std::function<KafkaOffsetQueryAttempt()> &attempt) {
  if (!attempt) {
    throw std::invalid_argument("Matching Kafka offset query attempt is required");
  }
  const auto max_attempts = kafka_offset_query_max_attempts();
  for (std::size_t retry_index = 0; retry_index < max_attempts; ++retry_index) {
    KafkaOffsetQueryAttempt result = attempt();
    if (result.error == RdKafka::ERR_NO_ERROR ||
        !kafka_offset_query_should_retry(result.error) ||
        retry_index + 1 >= max_attempts) {
      return result;
    }
    std::this_thread::sleep_for(kafka_offset_query_backoff(retry_index));
  }
  throw std::logic_error("Matching Kafka committed offset retry policy did not terminate");
}

} // namespace detail

struct RdkafkaDirectPartitionKafkaConsumer::Implementation {
  KafkaConsumer consumer;
};

RdkafkaDirectPartitionKafkaConsumer::RdkafkaDirectPartitionKafkaConsumer(
    const std::string& bootstrap_servers,
    const std::string& consumer_group,
    std::chrono::milliseconds poll_timeout)
    : implementation_(std::make_unique<Implementation>()), poll_timeout_(poll_timeout) {
  if (bootstrap_servers.empty() || consumer_group.empty() ||
      !valid_librdkafka_timeout(poll_timeout_)) {
    throw std::invalid_argument(
        "Kafka consumer requires brokers, group, and poll timeout between 1 "
        "and INT_MAX milliseconds");
  }
  auto configuration = new_configuration();
  set_required_configuration(configuration.get(), "bootstrap.servers", bootstrap_servers);
  set_required_configuration(configuration.get(), "group.id", consumer_group);
  set_required_configuration(configuration.get(), "enable.auto.commit", "false");
  set_required_configuration(configuration.get(), "enable.auto.offset.store", "false");
  set_required_configuration(configuration.get(), "auto.offset.reset", "error");
  set_required_configuration(configuration.get(), "isolation.level",
                             "read_committed");
  set_required_configuration(configuration.get(), "allow.auto.create.topics", "false");

  implementation_->consumer =
      new_consumer(configuration, "librdkafka could not create a Kafka consumer: ");
}

RdkafkaDirectPartitionKafkaConsumer::~RdkafkaDirectPartitionKafkaConsumer() {
  if (implementation_ != nullptr && implementation_->consumer != nullptr) {
    static_cast<void>(implementation_->consumer->close());
    implementation_->consumer.reset();
  }
}

void RdkafkaDirectPartitionKafkaConsumer::validate_topic_topology(
    const std::string& topic, MatchingTopologyProfile profile,
    std::chrono::milliseconds timeout) {
  const auto count = matching_partition_count(profile);
  if (implementation_->consumer == nullptr || topic.empty() || count == 0 ||
      !valid_librdkafka_timeout(timeout)) {
    throw std::invalid_argument("Matching topic metadata requires a consumer and topology");
  }
  std::string error;
  const KafkaTopic handle(
      RdKafka::Topic::create(implementation_->consumer.get(), topic, nullptr, error));
  if (handle == nullptr) {
    throw std::runtime_error("Cannot inspect Matching Kafka topic " + topic + ": " + error);
  }
  RdKafka::Metadata* raw = nullptr;
  const auto result = implementation_->consumer->metadata(
      false, handle.get(), &raw, static_cast<int>(timeout.count()));
  const std::unique_ptr<RdKafka::Metadata> metadata(raw);
  if (result != RdKafka::ERR_NO_ERROR || metadata == nullptr || metadata->topics() == nullptr) {
    throw std::runtime_error("Cannot read Matching Kafka topic metadata: " + kafka_error(result));
  }
  const auto& topics = *metadata->topics();
  if (topics.size() != 1 || topics.front() == nullptr ||
      topics.front()->topic() != topic || topics.front()->err() != RdKafka::ERR_NO_ERROR ||
      topics.front()->partitions() == nullptr ||
      topics.front()->partitions()->size() != static_cast<std::size_t>(count)) {
    throw std::runtime_error("Matching Kafka partition count mismatch: " + topic);
  }
  std::array<bool, kFifteenPartitionCount> observed{};
  for (const auto* partition : *topics.front()->partitions()) {
    if (partition == nullptr || partition->err() != RdKafka::ERR_NO_ERROR ||
        partition->id() < 0 || partition->id() >= count ||
        std::exchange(observed.at(static_cast<std::size_t>(partition->id())), true)) {
      throw std::runtime_error("Matching Kafka partition metadata invalid: " + topic);
    }
  }
}

void RdkafkaDirectPartitionKafkaConsumer::assign(
    const DirectKafkaPartitionAssignment &assignment) {
  if (implementation_->consumer == nullptr) {
    throw std::logic_error("Matching Kafka consumer is unavailable");
  }
  checked_partition(assignment.partition, assignment.profile);
  if (assignment.topic.empty()) {
    throw std::invalid_argument("Matching Kafka assignment topic must not be empty");
  }
  if (assignment_.has_value()) {
    const auto error = implementation_->consumer->unassign();
    if (error != RdKafka::ERR_NO_ERROR) {
      throw std::runtime_error("Kafka consumer could not unassign the Matching partition: " +
                               kafka_error(error));
    }
  }
  // Pin the logical partition before querying its stable committed boundary.
  // Fetching begins only when seek explicitly assigns the validated offset.
  assignment_ = assignment;
}

std::optional<AssignedCommandRecord> RdkafkaDirectPartitionKafkaConsumer::poll() {
  if (implementation_->consumer == nullptr) {
    throw std::logic_error("Matching Kafka consumer is unavailable");
  }
  const auto timeout = static_cast<int>(poll_timeout_.count());
  KafkaMessage message(implementation_->consumer->consume(timeout));
  if (message == nullptr) {
    return std::nullopt;
  }
  if (message->err() == RdKafka::ERR__TIMED_OUT ||
      message->err() == RdKafka::ERR__PARTITION_EOF) {
    return std::nullopt;
  }
  if (message->err() != RdKafka::ERR_NO_ERROR ||
      message->topic_name().empty() || message->payload() == nullptr) {
    const auto error = message->err() == RdKafka::ERR_NO_ERROR
                           ? RdKafka::ERR__FAIL
                           : message->err();
    throw std::runtime_error("Kafka consumer returned an error or invalid record: " +
                             kafka_error(error));
  }
  if (!assignment_.has_value() || message->topic_name() != assignment_->topic ||
      message->partition() != assignment_->partition) {
    throw std::runtime_error("Kafka consumer returned a record outside its Matching assignment");
  }
  AssignedCommandRecord record{
      .assignment = {.topic = message->topic_name(),
                     .partition = message->partition(),
                     .profile = assignment_->profile},
      .offset = message->offset(),
      .key = message->key_pointer() == nullptr
                 ? std::string{}
                 : std::string(static_cast<const char*>(message->key_pointer()),
                               message->key_len()),
      .value = std::string(static_cast<const char*>(message->payload()),
                           message->len())};
  return record;
}

DirectKafkaPartitionOffsets RdkafkaDirectPartitionKafkaConsumer::offsets() {
  if (implementation_->consumer == nullptr || !assignment_.has_value()) {
    throw std::logic_error("Assign the Matching Kafka partition before querying offsets");
  }
  std::int64_t earliest = -1;
  std::int64_t end = -1;
  const int query_timeout_millis = static_cast<int>(
      detail::kafka_offset_query_timeout(poll_timeout_).count());
  const auto watermark_error =
      implementation_->consumer->query_watermark_offsets(
          assignment_->topic,
          checked_partition(assignment_->partition, assignment_->profile),
          &earliest, &end, query_timeout_millis);
  if (watermark_error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(
        "Kafka consumer could not query retained offsets: " + kafka_error(watermark_error));
  }

  const auto result = detail::kafka_offset_query_with_retry([&] {
    auto partition = new_partition(assignment_->topic,
                                   checked_partition(assignment_->partition,
                                                     assignment_->profile),
                                   RdKafka::Topic::OFFSET_INVALID);
    std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
    const auto committed_error =
        implementation_->consumer->committed(partitions, query_timeout_millis);
    const bool query_failed = committed_error != RdKafka::ERR_NO_ERROR;
    const auto entry_error = partition->err();
    const bool entry_failed = !query_failed &&
                              entry_error != RdKafka::ERR_NO_ERROR &&
                              entry_error != RdKafka::ERR__NO_OFFSET;
    detail::KafkaOffsetQueryAttempt result;
    if (query_failed) {
      result.error = committed_error;
      result.error_from_query = true;
    } else if (entry_failed) {
      result.error = entry_error;
    } else if (partition->offset() != RdKafka::Topic::OFFSET_INVALID &&
               partition->offset() >= 0) {
      result.committed_offset = partition->offset();
    }
    return result;
  });
  if (result.error != RdKafka::ERR_NO_ERROR) {
    if (result.error_from_query) {
      throw std::runtime_error(
          "unable to query Matching Kafka committed offset: " +
          kafka_error(result.error));
    }
    throw std::runtime_error(
        "Kafka consumer could not read the committed offset: " +
            kafka_error(result.error));
  }
  return {.earliest_retained_offset = earliest,
          .end_offset = end,
          .committed_offset = result.committed_offset};
}

std::vector<AssignedCommandRecord> RdkafkaDirectPartitionKafkaConsumer::read_retained_batch(
    RecordOffset first,
    RecoveryNextOffset end,
    std::size_t maximum_records) {
  const auto first_offset = first.value;
  const auto end_offset = end.value;
  if (first_offset < 0 || end_offset < first_offset || maximum_records == 0) {
    throw std::invalid_argument("invalid Matching Kafka retained range");
  }
  const auto range = offsets();
  if (first_offset < range.earliest_retained_offset || end_offset > range.end_offset) {
    throw std::runtime_error("Requested Matching Kafka offsets are outside the retained range");
  }
  seek(first_offset);
  std::vector<AssignedCommandRecord> records;
  const auto available = static_cast<std::uintmax_t>(end_offset - first_offset);
  const auto batch_width =
      std::min(available, static_cast<std::uintmax_t>(maximum_records));
  const auto batch_end = first_offset + static_cast<std::int64_t>(batch_width);
  records.reserve(static_cast<std::size_t>(batch_width));
  std::int64_t next_offset = first_offset;
  std::size_t idle_polls = 0;
  while (next_offset < batch_end) {
    const auto record = poll();
    if (!record.has_value()) {
      if (++idle_polls >= kMaximumRetainedBatchIdlePolls) {
        throw std::runtime_error(
            "Kafka consumer reached the idle-poll limit before reading the retained range");
      }
      continue;
    }
    idle_polls = 0;
    if (record->offset < next_offset) {
      continue;
    }
    if (record->offset != next_offset) {
      throw std::runtime_error("Kafka consumer returned an offset gap in the retained range");
    }
    records.push_back(*record);
    ++next_offset;
  }
  return records;
}

void RdkafkaDirectPartitionKafkaConsumer::seek(std::int64_t next_offset) {
  if (implementation_->consumer == nullptr || !assignment_.has_value()) {
    throw std::logic_error("Assign the Matching Kafka partition before seeking an offset");
  }
  auto partition = new_partition(assignment_->topic,
                                 checked_partition(assignment_->partition,
                                                   assignment_->profile),
                                 checked_offset(next_offset));
  // Native manual assignment starts fetching at the caller-authorized offset.
  std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
  const auto error = implementation_->consumer->assign(partitions);
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error("Kafka consumer could not seek to the Matching offset: " +
                             kafka_error(error));
  }
}

struct RdkafkaAtomicCommandPublisher::Implementation final : RdKafka::DeliveryReportCb {
  enum class State { kNew, kReady, kActive, kFailed };
  using Deadline = std::chrono::steady_clock::time_point;
  static constexpr auto kMaximumOperationWait = std::chrono::milliseconds(1000);
  static constexpr auto kRetryBackoff = std::chrono::milliseconds(10);
  static constexpr std::size_t kMaximumInFlight = 1024;

  Implementation(std::string bootstrap_servers, std::string events_topic,
                 RdkafkaDirectPartitionKafkaConsumer& source_consumer)
      : brokers(std::move(bootstrap_servers)), events(std::move(events_topic)),
        source(source_consumer) {}

  [[nodiscard]] static int timeout(Deadline deadline) {
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    return static_cast<int>(std::max(std::chrono::milliseconds::zero(),
                                    std::min(remaining, kMaximumOperationWait)).count());
  }

  [[nodiscard]] bool fail(std::string_view reason, std::string_view stage) noexcept {
    state = State::kFailed;
    if (failure.empty()) {
      try {
        failure.assign(reason);
        failure += " stage=";
        failure += stage;
      } catch (...) {
        // The terminal state and any already captured reason remain primary.
        return false;
      }
    }
    return false;
  }

  void append_native_code(std::string_view operation, RdKafka::ErrorCode code) noexcept {
    try {
      failure += fmt::format(" native_operation={} code={} native_reason={}",
                             operation, static_cast<int>(code), kafka_error(code));
    } catch (...) {
      // Native detail is best effort after the terminal failure.
      return;
    }
  }

  void append_transaction_result(std::string_view stage, const RdKafka::Error* error,
                                 bool attempted) noexcept {
    try {
      if (stage == "commit") {
        if (!attempted) {
          failure += " native_commit=not_attempted";
        } else {
          failure += error == nullptr ? " native_commit=confirmed"
                                      : " native_commit=unconfirmed";
        }
      } else if (attempted && error == nullptr) {
        failure += " native_result=success";
      }
      if (error != nullptr) {
        append_native_code(stage, error->code());
        failure += fmt::format(" fatal={} retriable={} requires_abort={}",
                               error->is_fatal(), error->is_retriable(),
                               error->txn_requires_abort());
      }
    } catch (...) {
      // Do not replace the already latched terminal failure.
      return;
    }
  }

  [[nodiscard]] int admit(Deadline deadline, std::string_view stage) {
    if (runtime_revoked || (runtime_permitted && !runtime_permitted())) {
      static_cast<void>(fail("MATCHING_TRANSACTION_RUNTIME_STOPPED", stage));
      return 0;
    }
    const int wait = timeout(deadline);
    if (wait == 0) {
      static_cast<void>(fail("MATCHING_TRANSACTION_DEADLINE_EXPIRED", stage));
      return 0;
    }
    return wait;
  }

  [[nodiscard]] bool continuing(Deadline deadline, std::string_view stage) {
    if (runtime_revoked || (runtime_permitted && !runtime_permitted())) {
      static_cast<void>(fail("MATCHING_TRANSACTION_RUNTIME_STOPPED", stage));

    } else if (timeout(deadline) == 0) {
      static_cast<void>(fail("MATCHING_TRANSACTION_DEADLINE_EXPIRED", stage));
    } else if (delivery_error) {
      static_cast<void>(fail("MATCHING_TRANSACTION_DELIVERY_FAILED", "delivery"));
    } else {
      return true;
    }
    if (delivery_error) {
      append_native_code("delivery_report", *delivery_error);
    }
    return false;
  }

  template <typename Operation>
  [[nodiscard]] bool transaction_operation(Deadline deadline, std::string_view stage,
                                           const Operation& operation,
                                           const std::atomic<bool>* shutdown_requested = nullptr) {
    std::unique_ptr<RdKafka::Error> error;
    while (const int wait = admit(deadline, stage)) {
      if (shutdown_requested && shutdown_requested->load(std::memory_order_relaxed)) {
        if (error) {
          static_cast<void>(fail("MATCHING_TRANSACTION_INITIALIZATION_INTERRUPTED", stage));
          append_transaction_result(stage, error.get(), true);
        }
        return false;
      }
      error.reset(operation(wait));
      if (!continuing(deadline, stage)) {
        append_transaction_result(stage, error.get(), true);
        return false;
      }
      if (!error) {
        return true;
      }
      if (error->is_fatal() || error->txn_requires_abort() || !error->is_retriable()) {
        static_cast<void>(fail("MATCHING_TRANSACTION_NATIVE_FAILED", stage));
        append_transaction_result(stage, error.get(), true);
        return false;
      }
      // Retry only this same client operation. Never retry a complete command.
      std::this_thread::sleep_for(std::min(kRetryBackoff,
          std::chrono::milliseconds(timeout(deadline))));
    }
    append_transaction_result(stage, error.get(), error != nullptr);
    return false;
  }

  void dr_cb(RdKafka::Message& message) override {
    // Poll/flush dispatch reports on the single publishing caller. There is
    // only one active command, and all reports are consumed before commit.
    if (message.err() == RdKafka::ERR_NO_ERROR) {
      ++delivered;
    } else if (!delivery_error) {
      delivery_error = message.err();
    }
  }

  [[nodiscard]] const DirectKafkaPartitionAssignment* pinned_assignment() const noexcept {
    return assignment ? std::addressof(*assignment) : nullptr;
  }

  [[nodiscard]] bool valid_command(const DirectKafkaPartitionAssignment& pinned,
                                   std::int64_t source_offset,
                                   std::span<const MatchingEventRecord> records) const {
    if (source_offset < 0 || source_offset == std::numeric_limits<std::int64_t>::max() ||
        (next_source_offset && *next_source_offset != source_offset) ||
        std::cmp_greater(records.size(), std::numeric_limits<std::int32_t>::max())) {
      return false;
    }
    for (std::size_t index = 0; index < records.size(); ++index) {
      const auto& record = records[index];
      if (record.partition_id != pinned.partition ||
          record.source_input_offset != source_offset ||
          !std::cmp_equal(record.output_index, index) || record.key.empty() || record.value.empty()) {
        return false;
      }
    }
    return true;
  }

  [[nodiscard]] bool produce_record(MatchingEventRecord& record, Deadline deadline) {
    auto error = RdKafka::ERR_NO_ERROR;
    while (admit(deadline, "produce")) {
      // RK_MSG_COPY owns the bytes after successful enqueue; no whole-batch
      // copy or per-event opaque context is required.
      error = producer->produce(events, record.partition_id,
          RdKafka::Producer::RK_MSG_COPY, record.value.data(),
          record.value.size(), record.key.data(), record.key.size(), 0, nullptr);
      if (!continuing(deadline, "produce")) {
        break;
      }
      if (error == RdKafka::ERR_NO_ERROR) {
        return true;
      }
      // QUEUE_FULL is a definitive local non-enqueue; no broker-ambiguous
      // delivery may be resubmitted by this application.
      if (error != RdKafka::ERR__QUEUE_FULL) {
        static_cast<void>(fail("MATCHING_TRANSACTION_NATIVE_FAILED", "produce"));
        break;
      }
      const int wait = admit(deadline, "produce");
      if (wait == 0) {
        break;
      }
      static_cast<void>(producer->poll(wait));
      if (!continuing(deadline, "delivery")) {
        break;
      }
    }
    if (error != RdKafka::ERR_NO_ERROR) {
      append_native_code("produce", error);
    }
    return false;
  }

  [[nodiscard]] bool stage_events(std::span<MatchingEventRecord> records,
                                  Deadline deadline) {
    delivered = 0;
    delivery_error.reset();
    if (!transaction_operation(deadline, "begin",
                               [this](int) { return producer->begin_transaction(); })) {
      return false;
    }
    for (auto& record : records) {
      if (!produce_record(record, deadline)) {
        return false;
      }
    }
    auto error = RdKafka::ERR_NO_ERROR;
    while (const int wait = admit(deadline, "delivery")) {
      error = producer->flush(wait);
      if (!continuing(deadline, "delivery")) {
        break;
      }
      if (error == RdKafka::ERR_NO_ERROR) {
        if (delivered == records.size()) {
          return true;
        }
        static_cast<void>(fail("MATCHING_TRANSACTION_DELIVERY_INCOMPLETE", "delivery"));
        try {
          failure += fmt::format(" delivered={} expected={}", delivered, records.size());
        } catch (...) {
          // The missing delivery remains terminal.
          return false;
        }
        return false;
      }
      if (error != RdKafka::ERR__TIMED_OUT) {
        static_cast<void>(fail("MATCHING_TRANSACTION_NATIVE_FAILED", "delivery"));
        break;
      }
    }
    if (error != RdKafka::ERR_NO_ERROR) {
      append_native_code("flush", error);
    }
    return false;
  }

  std::string brokers;
  std::string events;
  RdkafkaDirectPartitionKafkaConsumer& source;
  std::optional<DirectKafkaPartitionAssignment> assignment;
  std::optional<std::int64_t> next_source_offset;
  std::size_t delivered{};
  std::optional<RdKafka::ErrorCode> delivery_error;
  std::function<bool()> runtime_permitted;
  bool runtime_revoked{};
  State state{State::kNew};
  std::string failure;
  KafkaProducer producer;
};

RdkafkaAtomicCommandPublisher::RdkafkaAtomicCommandPublisher(
    std::string bootstrap_servers, std::string events_topic,
    RdkafkaDirectPartitionKafkaConsumer& source)
    : implementation_(std::make_unique<Implementation>(
          std::move(bootstrap_servers), std::move(events_topic), source)) {
  if (implementation_->brokers.empty() || implementation_->events.empty()) {
    throw std::invalid_argument("Atomic Matching publication requires brokers and events");
  }
}

// Destroying a failed/uncertain producer does not commit, abort, or flush a
// transaction. Only a later permitted same-ID initializer resolves it.
RdkafkaAtomicCommandPublisher::~RdkafkaAtomicCommandPublisher() = default;

void RdkafkaAtomicCommandPublisher::set_runtime_permitted(
    std::function<bool()> permitted) {
  if (!permitted || implementation_->state != Implementation::State::kNew) {
    throw std::logic_error("Atomic Matching runtime guard must be set before initialization");
  }
  implementation_->runtime_permitted = std::move(permitted);
}

void RdkafkaAtomicCommandPublisher::revoke_runtime_permission() noexcept {
  // The single publication thread must be quiescent when its owner is destroyed.
  // Keep the closure but never invoke it after its Driver has been destroyed.
  implementation_->runtime_revoked = true;
}

bool RdkafkaAtomicCommandPublisher::initialize(
    std::chrono::steady_clock::time_point deadline,
    const std::atomic<bool>& shutdown_requested) {
  auto& publication = *implementation_;
  if (publication.state != Implementation::State::kNew) {
    return publication.fail("MATCHING_TRANSACTION_LIFECYCLE_INVALID", "init");
  }
  publication.state = Implementation::State::kFailed;  // Also on exception.
  publication.assignment = publication.source.assignment_;
  const auto* assignment = publication.pinned_assignment();
  if (!assignment ||
      !publication.source.implementation_->consumer ||
      assignment->topic == publication.events ||
      !publication.admit(deadline, "init")) {
    return publication.fail("MATCHING_TRANSACTION_INITIALIZATION_DENIED", "init");
  }
  // Validate both actual topic topologies before initialization.
  // This consumes the existing initialization deadline and creates no topics.
  const std::array<const std::string*, 2> topics{&assignment->topic, &publication.events};
  for (const auto* topic : topics) {
    if (!publication.admit(deadline, "metadata") ||
        shutdown_requested.load(std::memory_order_relaxed)) {
      return false;
    }
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    publication.source.validate_topic_topology(
        *topic, assignment->profile, std::min(remaining, kTopicMetadataTimeout));
    if (!publication.continuing(deadline, "metadata")) {
      return false;
    }
  }
  auto configuration = new_configuration();
  // Kafka authority is cluster-scoped. Source topic and partition determine
  // one identity; neither Pod, session, group alias nor endpoint can vary it.
  const auto identity = "simplematch.matching:" + assignment->topic + ':' +
                        std::to_string(assignment->partition);
  set_required_configuration(configuration.get(), "bootstrap.servers", publication.brokers);
  set_required_configuration(configuration.get(), "transactional.id", identity);
  set_required_configuration(configuration.get(), "enable.idempotence", "true");
  set_required_configuration(configuration.get(), "acks", "all");
  set_required_configuration(configuration.get(), "allow.auto.create.topics", "false");
  set_required_configuration(configuration.get(), "queue.buffering.max.messages",
                             std::to_string(Implementation::kMaximumInFlight));
  std::string callback_error;
  const auto callback_result = configuration->set("dr_cb", &publication, callback_error);
  if (callback_result != RdKafka::Conf::CONF_OK) {
    static_cast<void>(publication.fail("MATCHING_TRANSACTION_DELIVERY_CALLBACK_CONFIGURATION_FAILED", "init"));
    try {
      publication.failure += fmt::format(" code={}", static_cast<int>(callback_result));
    } catch (...) {
      // Preserve the configuration failure.
      return false;
    }
    return false;
  }
  if (!publication.admit(deadline, "init") ||
      shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  publication.producer = new_producer(configuration, "Cannot create atomic Matching producer: ");
  if (!publication.transaction_operation(deadline, "init", [&](int timeout) {
        return publication.producer->init_transactions(timeout);
      }, &shutdown_requested)) {
    return false;
  }
  publication.state = Implementation::State::kReady;
  return true;
}

bool RdkafkaAtomicCommandPublisher::publish_command(
    std::int64_t source_offset, std::span<MatchingEventRecord> records,
    std::chrono::steady_clock::time_point deadline) {
  auto& publication = *implementation_;
  if (publication.state != Implementation::State::kReady) {
    return publication.fail("MATCHING_TRANSACTION_LIFECYCLE_INVALID", "publish");
  }
  const auto* assignment = publication.pinned_assignment();
  if (!assignment || publication.source.assignment_ != publication.assignment ||
      !publication.source.implementation_->consumer ||
      !publication.valid_command(*assignment, source_offset, records)) {
    return publication.fail("MATCHING_TRANSACTION_COMMAND_INVALID", "publish");
  }
  // No second transaction is possible while this command is
  // active, including any exception before confirmed commit.
  publication.state = Implementation::State::kActive;
  if (!publication.stage_events(records, deadline) || !publication.admit(deadline, "send_offsets")) {
    return false;
  }
  const auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      publication.source.implementation_->consumer->groupMetadata());
  if (!metadata) {
    return publication.fail("MATCHING_TRANSACTION_GROUP_METADATA_MISSING", "send_offsets");
  }
  const auto offset = new_partition(assignment->topic, assignment->partition, source_offset + 1);
  const std::vector<RdKafka::TopicPartition*> offsets{offset.get()};
  if (!publication.transaction_operation(deadline, "send_offsets", [&](int timeout) {
        return publication.producer->send_offsets_to_transaction(offsets, metadata.get(), timeout);
      }) || !publication.transaction_operation(deadline, "commit", [&](int timeout) {
        return publication.producer->commit_transaction(timeout);
      })) {
    return false;
  }
  publication.next_source_offset = source_offset + 1;
  publication.state = Implementation::State::kReady;
  return true;
}

const std::string& RdkafkaAtomicCommandPublisher::failure_reason() const noexcept {
  return implementation_->failure;
}

RdkafkaCommittedEventHistoryReader::RdkafkaCommittedEventHistoryReader(
    std::string bootstrap_servers,
    std::string events_topic,
    MatchingTopologyProfile profile,
    std::chrono::milliseconds poll_timeout)
    : bootstrap_servers_(std::move(bootstrap_servers)),
      events_topic_(std::move(events_topic)),
      profile_(profile),
      poll_timeout_(poll_timeout) {
  if (bootstrap_servers_.empty() || events_topic_.empty() ||
      !valid_librdkafka_timeout(poll_timeout_)) {
    throw std::invalid_argument(
        "Matching event history reader requires brokers, events topic, and positive poll timeout");
  }
}

RdkafkaCommittedEventHistoryReader::~RdkafkaCommittedEventHistoryReader() = default;

namespace {

struct ClosingKafkaConsumer {
  explicit ClosingKafkaConsumer(KafkaConsumer owned) : handle(std::move(owned)) {}
  ~ClosingKafkaConsumer() {
    if (handle != nullptr) {
      static_cast<void>(handle->close());
    }
  }
  ClosingKafkaConsumer(const ClosingKafkaConsumer&) = delete;
  ClosingKafkaConsumer& operator=(const ClosingKafkaConsumer&) = delete;
  ClosingKafkaConsumer(ClosingKafkaConsumer&&) = delete;
  ClosingKafkaConsumer& operator=(ClosingKafkaConsumer&&) = delete;

  KafkaConsumer handle;
};

struct HistoryReadTarget {
  const std::string& topic;
  std::int32_t partition{};
  std::int64_t end_offset{};
  int timeout_ms{};
};

RetainedMatchingEventRecord to_retained_event_record(const RdKafka::Message& message) {
  return RetainedMatchingEventRecord{
      .offset = message.offset(),
      .key = message.key_pointer() == nullptr
                 ? std::string{}
                 : std::string(static_cast<const char*>(message.key_pointer()),
                               message.key_len()),
      .value = std::string(static_cast<const char*>(message.payload()), message.len())};
}

void read_committed_records(
    RdKafka::KafkaConsumer& consumer,
    const HistoryReadTarget& target,
    const std::atomic<bool>& shutdown_requested,
    std::vector<RetainedMatchingEventRecord>& records) {
  std::size_t idle_polls = 0;
  while (!shutdown_requested.load(std::memory_order_relaxed)) {
    const KafkaMessage message(consumer.consume(target.timeout_ms));
    if (message == nullptr || message->err() == RdKafka::ERR__TIMED_OUT) {
      if (++idle_polls >= kMaximumRetainedBatchIdlePolls) {
        throw std::runtime_error(
            "Kafka history consumer reached idle-poll limit before partition EOF");
      }
      continue;
    }
    if (message->err() == RdKafka::ERR__PARTITION_EOF) {
      return;
    }
    if (message->err() != RdKafka::ERR_NO_ERROR ||
        message->topic_name() != target.topic ||
        message->partition() != target.partition ||
        message->payload() == nullptr) {
      const auto error = message->err() == RdKafka::ERR_NO_ERROR
                             ? RdKafka::ERR__FAIL
                             : message->err();
      throw std::runtime_error(
          "Kafka history consumer returned an error or invalid event record: " +
          kafka_error(error));
    }
    idle_polls = 0;
    if (message->offset() >= target.end_offset) {
      return;
    }
    records.push_back(to_retained_event_record(*message));
  }
}

}  // namespace

RetainedMatchingEventHistory RdkafkaCommittedEventHistoryReader::read_committed_history(
    std::int32_t partition,
    const std::atomic<bool>& shutdown_requested) {
  const std::int32_t validated_partition = checked_partition(partition, profile_);
  auto configuration = new_configuration();
  set_required_configuration(configuration.get(), "bootstrap.servers", bootstrap_servers_);
  set_required_configuration(configuration.get(), "group.id",
                             "matching-strict-time-recovery");
  set_required_configuration(configuration.get(), "enable.auto.commit", "false");
  set_required_configuration(configuration.get(), "enable.auto.offset.store", "false");
  set_required_configuration(configuration.get(), "auto.offset.reset", "error");
  set_required_configuration(configuration.get(), "isolation.level", "read_committed");
  set_required_configuration(configuration.get(), "enable.partition.eof", "true");
  set_required_configuration(configuration.get(), "allow.auto.create.topics", "false");
  const ClosingKafkaConsumer consumer{
      new_consumer(configuration, "librdkafka could not create a Matching history consumer: ")};

  std::int64_t earliest = -1;
  std::int64_t end = -1;
  const int query_timeout_millis = static_cast<int>(
      detail::kafka_offset_query_timeout(poll_timeout_).count());
  const auto watermark_error = consumer.handle->query_watermark_offsets(
      events_topic_, validated_partition, &earliest, &end, query_timeout_millis);
  if (watermark_error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(
        "Kafka history consumer could not query retained offsets: " +
        kafka_error(watermark_error));
  }
  RetainedMatchingEventHistory history{
      .earliest_retained_offset = earliest,
      .end_offset = end,
      .committed_records = {}};
  if (earliest != 0 || end <= 0) {
    return history;
  }
  auto topic_partition = new_partition(events_topic_, validated_partition, 0);
  std::vector<RdKafka::TopicPartition*> partitions{topic_partition.get()};
  const auto assign_error = consumer.handle->assign(partitions);
  if (assign_error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(
        "Kafka history consumer could not assign the Matching events partition: " +
        kafka_error(assign_error));
  }
  read_committed_records(
      *consumer.handle,
      HistoryReadTarget{.topic = events_topic_,
                        .partition = validated_partition,
                        .end_offset = end,
                        .timeout_ms = static_cast<int>(poll_timeout_.count())},
      shutdown_requested,
      history.committed_records);
  return history;
}

} // namespace simplematch::matching
