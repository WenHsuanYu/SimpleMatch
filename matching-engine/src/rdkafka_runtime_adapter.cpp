#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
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
#include "simplematch/matching/disruptor/spsc_channel.hpp"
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
    std::string bootstrap_servers,
    std::string consumer_group,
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
  set_required_configuration(configuration.get(), "auto.offset.reset", "earliest");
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

bool RdkafkaDirectPartitionKafkaConsumer::finish_for_handover() {
  if (implementation_->consumer == nullptr ||
      implementation_->consumer->close() != RdKafka::ERR_NO_ERROR) {
    return false;
  }
  implementation_->consumer.reset();
  assignment_.reset();
  return true;
}

void RdkafkaDirectPartitionKafkaConsumer::assign(
    const DirectKafkaPartitionAssignment &assignment) {
  if (implementation_->consumer == nullptr) {
    throw std::logic_error("Matching Kafka consumer was closed for handover");
  }
  checked_partition(assignment.partition, assignment.profile);
  if (assignment.topic.empty()) {
    throw std::invalid_argument("Matching Kafka assignment topic must not be empty");
  }
  auto partition = new_partition(assignment.topic, assignment.partition,
                                 RdKafka::Topic::OFFSET_STORED);
  std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
  const auto error = implementation_->consumer->assign(partitions);
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error("Kafka consumer could not assign the Matching partition: " +
                             kafka_error(error));
  }
  assignment_ = assignment;
}

std::optional<AssignedCommandRecord> RdkafkaDirectPartitionKafkaConsumer::poll() {
  if (implementation_->consumer == nullptr) {
    throw std::logic_error("Matching Kafka consumer was closed for handover");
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

void RdkafkaDirectPartitionKafkaConsumer::commit_synchronously(std::int64_t next_offset) {
  if (implementation_->consumer == nullptr || !assignment_.has_value()) {
    throw std::logic_error("Assign the Matching Kafka partition before committing its offset");
  }
  auto partition = new_partition(assignment_->topic,
                                 checked_partition(assignment_->partition,
                                                   assignment_->profile),
                                 checked_offset(next_offset));
  std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
  const auto error = implementation_->consumer->commitSync(partitions);
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error("Kafka consumer could not commit the Matching offset: " +
                             kafka_error(error));
  }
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
    std::int64_t first_offset,
    std::int64_t end_offset,
    std::size_t maximum_records) {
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
  const auto error = implementation_->consumer->seek(
      *partition, static_cast<int>(poll_timeout_.count()));
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error("Kafka consumer could not seek to the Matching offset: " +
                             kafka_error(error));
  }
}

struct DeliveryContext;

struct DeliveryCompletion {
  std::uint64_t publication_id{};
  MatchingPublicationDelivery delivery{MatchingPublicationDelivery::kFatal};
  DeliveryContext *context{};
};

class DeliveryState {
 public:
  explicit DeliveryState(std::size_t capacity) : completions(capacity) {}

 private:
  friend class RdkafkaMatchingEventPublisher;
  friend void delivery_report(RdKafka::Message& message);

  // Delivery callbacks run on the thread polling/flushing this producer.
  // The publisher's driver owns that polling thread and completion consumer.
  disruptor::DisruptorSpscChannel<DeliveryCompletion> completions;
  // A full completion channel violates the in-flight context bound. Preserve
  // the first missing callback so the coordinator fails closed without an ACK.
  std::atomic<DeliveryContext*> first_lost_context;
  bool fatal_reported{};  // Written only by the completion consumer.
};

struct DeliveryContext {
  std::uint64_t publication_id{};
  std::atomic<bool> occupied;
  DeliveryState *state{};
};

MatchingPublicationDelivery delivery_status(const RdKafka::Message& message) {
  if (message.err() == RdKafka::ERR_NO_ERROR ||
      message.err() == RdKafka::ERR__FATAL) {
    return message.err() == RdKafka::ERR__FATAL
               ? MatchingPublicationDelivery::kFatal
               : MatchingPublicationDelivery::kPersisted;
  }
  return message.status() == RdKafka::Message::MSG_STATUS_POSSIBLY_PERSISTED
             ? MatchingPublicationDelivery::kPossiblyPersisted
             : MatchingPublicationDelivery::kNotPersisted;
}

void delivery_report(RdKafka::Message& message) {
  auto* context = static_cast<DeliveryContext*>(message.msg_opaque());
  if (context == nullptr || context->state == nullptr) {
    return;
  }
  DeliveryState &state = *context->state;
  if (!state.completions.try_push(
          DeliveryCompletion{.publication_id = context->publication_id,
                             .delivery = delivery_status(message),
                             .context = context})) {
    DeliveryContext *expected = nullptr;
    static_cast<void>(state.first_lost_context.compare_exchange_strong(
        expected, context, std::memory_order_release, std::memory_order_relaxed));
  }
}

class KafkaDeliveryReport final : public RdKafka::DeliveryReportCb {
 public:
  void dr_cb(RdKafka::Message& message) override { delivery_report(message); }
};

struct RdkafkaMatchingEventPublisher::Implementation {
 public:
  explicit Implementation(std::size_t maximum_in_flight)
      : delivery_state(maximum_in_flight), contexts(maximum_in_flight) {
    for (auto &context : contexts) {
      context.state = &delivery_state;
    }
  }

 private:
  friend class RdkafkaMatchingEventPublisher;

  DeliveryState delivery_state;
  std::vector<DeliveryContext> contexts;
  KafkaDeliveryReport delivery_callback;
  // Keep the callback and its contexts alive until the producer is destroyed.
  KafkaProducer producer;
  KafkaTopic topic;
  std::size_t next_context{};
  std::uint64_t next_synchronous_id{1};
};

bool power_of_two(std::size_t value) {
  return value != 0 && (value & (value - 1)) == 0;
}

RdkafkaMatchingEventPublisher::RdkafkaMatchingEventPublisher(
    // This by-value parameter preserves the existing 4-argument ABI.
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    std::string bootstrap_servers,
    std::string topic,
    std::chrono::milliseconds flush_timeout,
    std::size_t maximum_in_flight)
    : RdkafkaMatchingEventPublisher(
          bootstrap_servers, std::move(topic), flush_timeout,
          maximum_in_flight,
          MatchingTopologyProfile::kLocalFiveFourHundred) {}

RdkafkaMatchingEventPublisher::RdkafkaMatchingEventPublisher(
    const std::string &bootstrap_servers,
    std::string topic,
    std::chrono::milliseconds flush_timeout,
    MatchingTopologyProfile profile)
    : RdkafkaMatchingEventPublisher(
          bootstrap_servers, std::move(topic), flush_timeout,
          kDefaultMaximumInFlight, profile) {}

RdkafkaMatchingEventPublisher::RdkafkaMatchingEventPublisher(
    const std::string &bootstrap_servers,
    std::string topic,
    std::chrono::milliseconds flush_timeout,
    std::size_t maximum_in_flight,
    MatchingTopologyProfile profile)
    : implementation_(
          power_of_two(maximum_in_flight)
              ? std::make_unique<Implementation>(maximum_in_flight)
              : nullptr),
      topic_(std::move(topic)),
      flush_timeout_(flush_timeout),
      maximum_in_flight_(maximum_in_flight),
      profile_(profile) {
  if (bootstrap_servers.empty() || topic_.empty() ||
      !valid_librdkafka_timeout(flush_timeout_) || implementation_ == nullptr) {
    throw std::invalid_argument(
        "Kafka publisher requires brokers, topic, and flush timeout between 1 "
        "and INT_MAX milliseconds");
  }
  auto configuration = new_configuration();
  std::string error;
  if (configuration->set("dr_cb", &implementation_->delivery_callback, error) !=
      RdKafka::Conf::CONF_OK) {
    throw std::invalid_argument(
        "invalid Kafka delivery callback configuration: " + error);
  }
  set_required_configuration(configuration.get(), "bootstrap.servers", bootstrap_servers);
  set_required_configuration(configuration.get(), "enable.idempotence", "true");
  set_required_configuration(configuration.get(), "acks", "all");
  set_required_configuration(configuration.get(), "allow.auto.create.topics", "false");
  set_required_configuration(
      configuration.get(), "queue.buffering.max.messages", std::to_string(maximum_in_flight_));

  implementation_->producer =
      new_producer(configuration, "librdkafka could not create a Kafka producer: ");
  implementation_->topic.reset(RdKafka::Topic::create(
      implementation_->producer.get(), topic_, nullptr, error));
  if (implementation_->topic == nullptr) {
    throw std::runtime_error("librdkafka could not create the Matching Event topic handle: " +
                             error);
  }
}

RdkafkaMatchingEventPublisher::~RdkafkaMatchingEventPublisher() {
  if (implementation_ != nullptr && implementation_->producer != nullptr) {
    static_cast<void>(implementation_->producer->flush(
        static_cast<int>(flush_timeout_.count())));
    implementation_->topic.reset();
    implementation_->producer.reset();
  }
}

bool RdkafkaMatchingEventPublisher::finish_for_handover() {
  if (implementation_->producer == nullptr ||
      implementation_->producer->flush(static_cast<int>(flush_timeout_.count())) !=
          RdKafka::ERR_NO_ERROR ||
      implementation_->delivery_state.first_lost_context.load(std::memory_order_acquire) !=
          nullptr ||
      implementation_->delivery_state.completions.size() != 0 ||
      std::any_of(implementation_->contexts.begin(), implementation_->contexts.end(),
                  [](const DeliveryContext& context) {
                    return context.occupied.load(std::memory_order_acquire);
                  })) {
    return false;
  }
  // The producer must not outlive the Lease release. The destructor then has
  // no remaining Kafka work to silently flush after successor acquisition.
  implementation_->topic.reset();
  implementation_->producer.reset();
  return true;
}

bool RdkafkaMatchingEventPublisher::publish(const MatchingEventRecord &record) {
  if (implementation_->producer == nullptr) {
    return false;
  }
  if (implementation_->delivery_state.first_lost_context.load(std::memory_order_acquire) !=
      nullptr) {
    return false;
  }
  const bool another_publication_in_flight = std::any_of(
      implementation_->contexts.begin(), implementation_->contexts.end(),
      [](const DeliveryContext &context) {
        return context.occupied.load(std::memory_order_acquire);
      });
  if (another_publication_in_flight || implementation_->delivery_state.completions.size() != 0) {
    return false;
  }
  if (implementation_->next_synchronous_id == std::numeric_limits<std::uint64_t>::max()) {
    return false;
  }
  const auto id = implementation_->next_synchronous_id++;
  if (submit_async(record, id) != MatchingPublicationSubmitResult::kSubmitted) {
    return false;
  }
  if (implementation_->producer->flush(
          static_cast<int>(flush_timeout_.count())) != RdKafka::ERR_NO_ERROR) {
    return false;
  }
  if (implementation_->delivery_state.first_lost_context.load(std::memory_order_acquire) !=
      nullptr) {
    return false;
  }
  while (const auto completion = next_completion()) {
    if (completion->publication_id == id) {
      return completion->delivery == MatchingPublicationDelivery::kPersisted;
    }
  }
  return false;
}

MatchingPublicationSubmitResult RdkafkaMatchingEventPublisher::submit_async(
    const MatchingEventRecord &record, std::uint64_t publication_id) {
  if (implementation_->producer == nullptr) {
    return MatchingPublicationSubmitResult::kFailedClosed;
  }
  if (implementation_->delivery_state.first_lost_context.load(std::memory_order_acquire) !=
      nullptr) {
    return MatchingPublicationSubmitResult::kFailedClosed;
  }
  checked_partition(record.partition_id, profile_);
  if (record.key.empty() || record.value.empty()) {
    throw std::invalid_argument("Matching Event publication requires a key and value");
  }
  DeliveryContext *context = nullptr;
  for (std::size_t attempt = 0; attempt < implementation_->contexts.size(); ++attempt) {
    const std::size_t index =
        (implementation_->next_context + attempt) % implementation_->contexts.size();
    if (!implementation_->contexts[index].occupied.load(std::memory_order_acquire)) {
      context = &implementation_->contexts[index];
      implementation_->next_context = (index + 1) % implementation_->contexts.size();
      break;
    }
  }
  if (context == nullptr) {
    return MatchingPublicationSubmitResult::kBackpressured;
  }
  context->publication_id = publication_id;
  context->occupied.store(true, std::memory_order_release);
  // The C++ API requires a mutable payload pointer even with RK_MSG_COPY;
  // librdkafka copies the bytes before returning and never mutates the input.
  const auto error = implementation_->producer->produce(
      implementation_->topic.get(), record.partition_id,
      RdKafka::Producer::RK_MSG_COPY, const_cast<char*>(record.value.data()),
      record.value.size(), record.key.data(), record.key.size(), context);
  if (error != RdKafka::ERR_NO_ERROR) {
    context->occupied.store(false, std::memory_order_release);
    if (error == RdKafka::ERR__QUEUE_FULL) {
      return MatchingPublicationSubmitResult::kBackpressured;
    }
    return error == RdKafka::ERR__FATAL
               ? MatchingPublicationSubmitResult::kFailedClosed
               : MatchingPublicationSubmitResult::kUnavailable;
  }
  return MatchingPublicationSubmitResult::kSubmitted;
}

void RdkafkaMatchingEventPublisher::service() {
  if (implementation_->producer != nullptr) {
    static_cast<void>(implementation_->producer->poll(0));
  }
}

std::optional<MatchingPublicationCompletion> RdkafkaMatchingEventPublisher::next_completion() {
  if (implementation_->producer == nullptr) {
    return std::nullopt;
  }
  // Keep the failing context occupied: its ID must never be reused while the
  // terminal callback failure is being reported to the offset coordinator.
  DeliveryState &state = implementation_->delivery_state;
  if (const DeliveryContext *lost = state.first_lost_context.load(std::memory_order_acquire);
      lost != nullptr) {
    if (state.fatal_reported) {
      return std::nullopt;
    }
    state.fatal_reported = true;
    return MatchingPublicationCompletion{
        .publication_id = lost->publication_id,
        .delivery = MatchingPublicationDelivery::kFatal};
  }
  const auto completion = state.completions.try_pop();
  if (!completion.has_value()) {
    return std::nullopt;
  }
  completion->context->occupied.store(false, std::memory_order_release);
  return MatchingPublicationCompletion{
      .publication_id = completion->publication_id,
      .delivery = completion->delivery};
}

struct RdkafkaAtomicCommandPublisher::Implementation final : RdKafka::DeliveryReportCb {
  enum class State { kNew, kReady, kActive, kFailed, kClosed };
  using Deadline = std::chrono::steady_clock::time_point;
  static constexpr auto kMaximumOperationWait = std::chrono::milliseconds(1000);
  static constexpr auto kRetryBackoff = std::chrono::milliseconds(10);
  static constexpr std::size_t kMaximumInFlight = 1024;

  Implementation(std::string bootstrap_servers, std::string events_topic,
                 RdkafkaDirectPartitionKafkaConsumer& source_consumer,
                 std::shared_ptr<const PartitionOwnershipPermit> ownership)
      : brokers(std::move(bootstrap_servers)), events(std::move(events_topic)),
        source(source_consumer), permit(std::move(ownership)) {}

  [[nodiscard]] static int timeout(Deadline deadline) {
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    return static_cast<int>(std::max(std::chrono::milliseconds::zero(),
                                    std::min(remaining, kMaximumOperationWait)).count());
  }

  [[nodiscard]] bool fail(std::string reason) {
    if (state != State::kClosed) {
      state = State::kFailed;
    }
    if (failure.empty()) {
      failure = std::move(reason);
    }
    return false;
  }

  [[nodiscard]] int admit(Deadline deadline) {
    if (runtime_revoked || (runtime_permitted && !runtime_permitted())) {
      static_cast<void>(fail("MATCHING_TRANSACTION_RUNTIME_STOPPED"));
      return 0;
    }
    const auto admission = permit->try_begin_external_admission();
    const int wait = timeout(deadline);
    if (!admission || wait == 0) {
      static_cast<void>(fail("MATCHING_TRANSACTION_PERMISSION_OR_DEADLINE"));
      return 0;
    }
    return wait;
  }

  [[nodiscard]] bool continuing(Deadline deadline) {
    if (runtime_revoked || (runtime_permitted && !runtime_permitted()) ||
        !permit->allows_processing() || timeout(deadline) == 0) {
      return fail("MATCHING_TRANSACTION_PERMISSION_OR_DEADLINE");
    }
    return !delivery_error || fail(kafka_error(delivery_error.value()));
  }

  template <typename Operation>
  [[nodiscard]] bool transaction_operation(Deadline deadline,
                                           const Operation& operation) {
    while (const int wait = admit(deadline)) {
      const std::unique_ptr<RdKafka::Error> error(operation(wait));
      if (!continuing(deadline)) {
        return false;
      }
      if (!error) {
        return true;
      }
      if (error->is_fatal() || error->txn_requires_abort() || !error->is_retriable()) {
        return fail(error->str());
      }
      // Retry only this same client operation. Never retry a complete command.
      std::this_thread::sleep_for(std::min(kRetryBackoff,
          std::chrono::milliseconds(timeout(deadline))));
    }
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
        records.size() > matching_topology_limits(pinned.profile).maximum_pending_publications) {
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

  [[nodiscard]] bool produce_record(const MatchingEventRecord& record, Deadline deadline) {
    while (admit(deadline)) {
      // RK_MSG_COPY owns the bytes after successful enqueue; no whole-batch
      // copy or per-event opaque context is required.
      const auto error = producer->produce(events, record.partition_id,
          RdKafka::Producer::RK_MSG_COPY, const_cast<char*>(record.value.data()),
          record.value.size(), record.key.data(), record.key.size(), 0, nullptr);
      if (!continuing(deadline)) {
        return false;
      }
      if (error == RdKafka::ERR_NO_ERROR) {
        return true;
      }
      // QUEUE_FULL is a definitive local non-enqueue; no broker-ambiguous
      // delivery may be resubmitted by this application.
      if (error != RdKafka::ERR__QUEUE_FULL) {
        return fail(kafka_error(error));
      }
      const int wait = admit(deadline);
      if (wait == 0) {
        return false;
      }
      static_cast<void>(producer->poll(wait));
      if (!continuing(deadline)) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool stage_events(std::span<const MatchingEventRecord> records,
                                  Deadline deadline) {
    delivered = 0;
    delivery_error.reset();
    if (!transaction_operation(deadline, [this](int) { return producer->begin_transaction(); })) {
      return false;
    }
    for (const auto& record : records) {
      if (!produce_record(record, deadline)) {
        return false;
      }
    }
    while (const int wait = admit(deadline)) {
      const auto error = producer->flush(wait);
      if (!continuing(deadline)) {
        return false;
      }
      if (error == RdKafka::ERR_NO_ERROR) {
        return delivered == records.size() || fail("MATCHING_TRANSACTION_DELIVERY_INCOMPLETE");
      }
      if (error != RdKafka::ERR__TIMED_OUT) {
        return fail(kafka_error(error));
      }
    }
    return false;
  }

  std::string brokers;
  std::string events;
  RdkafkaDirectPartitionKafkaConsumer& source;
  std::shared_ptr<const PartitionOwnershipPermit> permit;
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
    RdkafkaDirectPartitionKafkaConsumer& source,
    std::shared_ptr<const PartitionOwnershipPermit> permit)
    : implementation_(std::make_unique<Implementation>(
          std::move(bootstrap_servers), std::move(events_topic), source, std::move(permit))) {
  if (implementation_->brokers.empty() || implementation_->events.empty() ||
      !implementation_->permit) {
    throw std::invalid_argument("Atomic Matching publication requires brokers, events and ownership");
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

bool RdkafkaAtomicCommandPublisher::initialize(std::chrono::steady_clock::time_point deadline) {
  auto& publication = *implementation_;
  if (publication.state != Implementation::State::kNew) {
    return publication.fail("MATCHING_TRANSACTION_LIFECYCLE_INVALID");
  }
  publication.state = Implementation::State::kFailed;  // Also on exception.
  publication.assignment = publication.source.assignment_;
  const auto* assignment = publication.pinned_assignment();
  if (!assignment ||
      !publication.source.implementation_->consumer ||
      assignment->partition != publication.permit->partition_id() ||
      assignment->topic == publication.events ||
      !publication.admit(deadline)) {
    return publication.fail("MATCHING_TRANSACTION_INITIALIZATION_DENIED");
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
  if (configuration->set("dr_cb", &publication, callback_error) != RdKafka::Conf::CONF_OK) {
    return publication.fail(callback_error);
  }
  if (!publication.admit(deadline)) {
    return false;
  }
  publication.producer = new_producer(configuration, "Cannot create atomic Matching producer: ");
  if (!publication.transaction_operation(deadline, [&](int timeout) {
        return publication.producer->init_transactions(timeout);
      })) {
    return false;
  }
  publication.state = Implementation::State::kReady;
  return true;
}

bool RdkafkaAtomicCommandPublisher::publish_command(
    std::int64_t source_offset, std::span<const MatchingEventRecord> records,
    std::chrono::steady_clock::time_point deadline) {
  auto& publication = *implementation_;
  if (publication.state != Implementation::State::kReady) {
    return publication.fail("MATCHING_TRANSACTION_LIFECYCLE_INVALID");
  }
  const auto* assignment = publication.pinned_assignment();
  if (!assignment || publication.source.assignment_ != publication.assignment ||
      !publication.source.implementation_->consumer ||
      !publication.valid_command(*assignment, source_offset, records)) {
    return publication.fail("MATCHING_TRANSACTION_COMMAND_INVALID");
  }
  // No second transaction or handover is possible while this command is
  // active, including any exception before confirmed commit.
  publication.state = Implementation::State::kActive;
  if (!publication.stage_events(records, deadline) || !publication.admit(deadline)) {
    return false;
  }
  const auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      publication.source.implementation_->consumer->groupMetadata());
  if (!metadata) {
    return publication.fail("MATCHING_TRANSACTION_GROUP_METADATA_MISSING");
  }
  const auto offset = new_partition(assignment->topic, assignment->partition, source_offset + 1);
  const std::vector<RdKafka::TopicPartition*> offsets{offset.get()};
  if (!publication.transaction_operation(deadline, [&](int timeout) {
        return publication.producer->send_offsets_to_transaction(offsets, metadata.get(), timeout);
      }) || !publication.transaction_operation(deadline, [&](int timeout) {
        return publication.producer->commit_transaction(timeout);
      })) {
    return false;
  }
  publication.next_source_offset = source_offset + 1;
  publication.state = Implementation::State::kReady;
  return true;
}

bool RdkafkaAtomicCommandPublisher::finish_for_handover() {
  auto& publication = *implementation_;
  if (publication.state != Implementation::State::kReady) {
    return publication.fail("MATCHING_TRANSACTION_LIFECYCLE_INVALID");
  }
  if (!publication.permit->allows_processing()) {
    return publication.fail("MATCHING_TRANSACTION_OWNERSHIP_LOST");
  }
  if (publication.producer->outq_len() != 0) {
    return publication.fail("MATCHING_TRANSACTION_CLIENT_NOT_IDLE");
  }
  publication.state = Implementation::State::kClosed;
  publication.producer.reset();
  return publication.permit->allows_processing();
}

const std::string& RdkafkaAtomicCommandPublisher::failure_reason() const noexcept {
  return implementation_->failure;
}

} // namespace simplematch::matching
