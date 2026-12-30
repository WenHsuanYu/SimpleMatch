#include <gtest/gtest.h>
#include <librdkafka/rdkafkacpp.h>

#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <initializer_list>
#include <iomanip>
#include <ios>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "simplematch/v1/common.pb.h"
#include "simplematch/v1/matching.pb.h"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"
#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

#include "matching_test_support.hpp"
#include "native_fixture.hpp"

namespace simplematch::matching {
namespace {
const std::atomic<bool> kNoShutdownRequested{false};
constexpr int kFixtureRecordCount = 2;
constexpr auto kConsumerPollTimeoutMs = 100;
constexpr auto kMaximumPollAttempts = 100;
constexpr std::int32_t kFirstOutOfRangeLocalPartition = 5;

void commit_fixture_offset(const std::string& bootstrap, const std::string& group,
                           const DirectKafkaPartitionAssignment& assignment,
                           std::int64_t next_offset);

TEST(RdkafkaCppApiBrokerTest,
     PreservesBinaryRecordAndCommittedOffsetAcrossAdapters) {
  // Run against an explicitly disposable, one-partition Kafka topic. No
  // regular unit-test invocation may contact a shared broker.
  const auto fixture = test_support::NativeBrokerFixture::load();
  const auto& bootstrap = fixture.bootstrap;
  const auto& topic = fixture.commands;
  if (bootstrap.empty() || topic.empty()) {
    FAIL() << "Isolated Native Kafka broker fixture is required";
  }

  const std::string expected_key("binary-key\0part", 15);
  const std::string expected_value("binary-value\0payload", 20);
  {
    test_support::NativeCommandSeed seed(bootstrap);
    seed.append(topic, 0, expected_key, expected_value);
  }

  const std::string group =
      "simplematch-cpp-api-smoke-" +
      std::to_string(
          std::chrono::steady_clock::now().time_since_epoch().count());
  RdkafkaDirectPartitionKafkaConsumer consumer(
      bootstrap, group, std::chrono::milliseconds(kConsumerPollTimeoutMs));
  const DirectKafkaPartitionAssignment assignment{.topic = topic,
                                                  .partition = 0};
  consumer.assign(assignment);
  const auto offsets = consumer.offsets();
  ASSERT_GE(offsets.end_offset, 1);
  ASSERT_FALSE(offsets.committed_offset.has_value());

  const std::int64_t published_offset = offsets.end_offset - 1;
  consumer.seek(published_offset);
  std::optional<AssignedCommandRecord> polled;
  for (int attempt = 0; attempt < kMaximumPollAttempts && !polled.has_value();
       ++attempt) {
    polled = consumer.poll();
  }
  ASSERT_TRUE(polled.has_value());
  EXPECT_EQ(test_support::checked_optional(polled).assignment, assignment);
  EXPECT_EQ(test_support::checked_optional(polled).offset, published_offset);
  EXPECT_EQ(test_support::checked_optional(polled).key, expected_key);
  EXPECT_EQ(test_support::checked_optional(polled).value, expected_value);

  commit_fixture_offset(bootstrap, group, assignment, offsets.end_offset);
  const auto committed = consumer.offsets();
  ASSERT_TRUE(committed.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(committed.committed_offset), offsets.end_offset);
  const auto replay =
      consumer.read_retained_batch(RecordOffset{published_offset},
                                   RecoveryNextOffset{offsets.end_offset}, 1);
  ASSERT_EQ(replay.size(), 1U);
  EXPECT_EQ(replay.front().key, expected_key);
  EXPECT_EQ(replay.front().value, expected_value);
}

TEST(RdkafkaCppApiBrokerTest,
     RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext) {
  const auto fixture = test_support::NativeBrokerFixture::load();
  const auto& bootstrap = fixture.bootstrap;
  const auto& topic = fixture.commands;
  if (bootstrap.empty() || topic.empty()) {
    FAIL() << "Isolated Native transactional Broker fixture is required";
  }

  constexpr int kTransactionTimeoutMs = 15000;
  constexpr auto kPollTimeout = std::chrono::milliseconds(100);
  const std::string topic_name(topic);
  const std::string identity = std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const std::string group = "simplematch-native-stable-offset-" + identity;
  const DirectKafkaPartitionAssignment assignment{.topic = topic_name,
                                                  .partition = 0};

  RdkafkaDirectPartitionKafkaConsumer consumer(bootstrap, group, kPollTimeout);
  consumer.assign(assignment);
  const auto initial = consumer.offsets();
  ASSERT_FALSE(initial.committed_offset.has_value());

  // The broker/topic are explicitly disposable; every test run owns its
  // consumer group and transaction. Offset preconditions are never inherited.
  {
    test_support::NativeCommandSeed seed(bootstrap);
    for (std::int64_t index = 0; index != kFixtureRecordCount; ++index) {
      seed.append(topic_name, 0,
                  "transactional-input-" + identity + "-" + std::to_string(index),
                  "committed-input-" + std::to_string(index));
    }
  }
  const auto appended = consumer.offsets();
  ASSERT_EQ(appended.end_offset, initial.end_offset + 2);
  const auto first_next = initial.end_offset + 1;
  const auto second_next = initial.end_offset + 2;

  auto metadata_config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  ASSERT_NE(metadata_config, nullptr);
  std::string error;
  ASSERT_EQ(metadata_config->set("bootstrap.servers", bootstrap, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("group.id", group, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("enable.auto.commit", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("enable.auto.offset.store", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  auto metadata_consumer = std::unique_ptr<RdKafka::KafkaConsumer>(
      RdKafka::KafkaConsumer::create(metadata_config.get(), error));
  ASSERT_NE(metadata_consumer, nullptr) << error;
  auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      metadata_consumer->groupMetadata());
  ASSERT_NE(metadata, nullptr);

  auto producer_config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  ASSERT_NE(producer_config, nullptr);
  ASSERT_EQ(producer_config->set("bootstrap.servers", bootstrap, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(
      producer_config->set("transactional.id",
                           "simplematch-native-stable-" + identity, error),
      RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(producer_config->set("allow.auto.create.topics", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  bool transaction_open = false;
  // An ASSERT_* may return from this test while the offset transaction is
  // pending. Abort before deleting its producer, without masking that failure.
  const auto dispose_producer = [&](RdKafka::Producer* handle) noexcept {
    const std::unique_ptr<RdKafka::Producer> owned(handle);
    if (!owned || !transaction_open) {
      return;
    }
    try {
      const std::unique_ptr<RdKafka::Error> abort_error(
          owned->abort_transaction(kTransactionTimeoutMs));
      if (abort_error) {
        std::cerr << "Test cleanup abort failed: " << abort_error->str() << '\n';
      }
    } catch (const std::exception& failure) {
      std::cerr << "Test cleanup abort threw: " << failure.what() << '\n';
    } catch (...) {
      std::cerr << "Test cleanup abort threw an unknown exception\n";
    }
  };
  auto producer =
      std::unique_ptr<RdKafka::Producer, decltype(dispose_producer)>(
          RdKafka::Producer::create(producer_config.get(), error),
          dispose_producer);
  ASSERT_NE(producer, nullptr) << error;
  auto transaction_error = std::unique_ptr<RdKafka::Error>(
      producer->init_transactions(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");

  const auto stage_offset = [&](std::int64_t next_offset) {
    auto partition = std::unique_ptr<RdKafka::TopicPartition>(
        RdKafka::TopicPartition::create(topic_name, 0, next_offset));
    const std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
    return std::unique_ptr<RdKafka::Error>(
        producer->send_offsets_to_transaction(partitions, metadata.get(),
                                              kTransactionTimeoutMs));
  };

  transaction_open = true;
  transaction_error.reset(producer->begin_transaction());
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error = stage_offset(first_next);
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error.reset(producer->commit_transaction(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_open = false;
  ASSERT_EQ(consumer.offsets().committed_offset, first_next);

  // An independent, already stable group checks coordinator responsiveness
  // while the subject group's transactional offset remains in flight.
  const std::string control_group = "simplematch-native-stable-control-" + identity;
  RdkafkaDirectPartitionKafkaConsumer control(bootstrap, control_group, kPollTimeout);
  control.assign(assignment);
  commit_fixture_offset(bootstrap, control_group, assignment, first_next);
  ASSERT_EQ(control.offsets().committed_offset, first_next);

  transaction_open = true;
  transaction_error.reset(producer->begin_transaction());
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error = stage_offset(second_next);
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  ASSERT_EQ(control.offsets().committed_offset, first_next);
  // A pending transactional commit cannot authorize a recovery seek to K2.
  try {
    static_cast<void>(consumer.offsets());
    FAIL() << "Recovery admitted a pending transactional group offset";
  } catch (const std::runtime_error& failure) {
    const std::string_view message(failure.what());
    EXPECT_NE(message.find("unable to query Matching Kafka committed offset:"),
              std::string_view::npos);
    // A broker can hold OffsetFetch while a transaction is pending until the
    // client deadline, rather than returning ERR_UNSTABLE_OFFSET_COMMIT.
    EXPECT_TRUE(
        message.find(RdKafka::err2str(RdKafka::ERR_UNSTABLE_OFFSET_COMMIT)) !=
            std::string_view::npos ||
        message.find(RdKafka::err2str(RdKafka::ERR__TIMED_OUT)) !=
            std::string_view::npos)
        << failure.what();
  }
  ASSERT_EQ(control.offsets().committed_offset, first_next);

  transaction_error.reset(producer->commit_transaction(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_open = false;
  const auto recovered = consumer.offsets();
  ASSERT_EQ(recovered.committed_offset, second_next);
  ASSERT_EQ(recovered.end_offset, second_next);
  const auto retained =
      consumer.read_retained_batch(RecordOffset{first_next},
                                   RecoveryNextOffset{second_next}, 1);
  ASSERT_EQ(retained.size(), 1U);
  EXPECT_EQ(retained.front().offset, first_next);
  EXPECT_EQ(retained.front().value, "committed-input-1");
  consumer.seek(second_next);
  EXPECT_FALSE(consumer.poll().has_value())
      << "Recovery must resume after the committed input prefix";
}

constexpr int kBrokerTransactionDeadlineMs = 15000;
constexpr int kBrokerEventPollMs = 100;
constexpr auto kBrokerOffsetPollTimeout = std::chrono::seconds(5);
using BrokerRecord = std::pair<std::string, std::string>;
using BrokerRecords = std::vector<BrokerRecord>;

std::unique_ptr<RdKafka::Conf> broker_configuration(
    const std::string& bootstrap,
    std::initializer_list<BrokerRecord> properties) {
  auto config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (!config) {
    throw std::runtime_error("Cannot allocate Kafka test configuration");
  }
  std::string error;
  if (config->set("bootstrap.servers", bootstrap, error) !=
      RdKafka::Conf::CONF_OK) {
    throw std::runtime_error(error);
  }
  for (const auto& [name, value] : properties) {
    if (config->set(name, value, error) != RdKafka::Conf::CONF_OK) {
      throw std::runtime_error(error);
    }
  }
  return config;
}

void require_broker_success(RdKafka::ErrorCode error) {
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(RdKafka::err2str(error));
  }
}

void require_transaction_success(RdKafka::Error* result) {
  const std::unique_ptr<RdKafka::Error> error(result);
  if (error) {
    throw std::runtime_error(error->str());
  }
}

std::unique_ptr<RdKafka::Producer> initialized_transaction_producer(
    const std::string& bootstrap, const std::string& identity) {
  auto config = broker_configuration(
      bootstrap, {{"transactional.id", identity},
                  {"allow.auto.create.topics", "false"}});
  std::string error;
  auto producer = std::unique_ptr<RdKafka::Producer>(
      RdKafka::Producer::create(config.get(), error));
  if (!producer) {
    throw std::runtime_error(error);
  }
  require_transaction_success(
      producer->init_transactions(kBrokerTransactionDeadlineMs));
  return producer;
}

std::unique_ptr<RdKafka::KafkaConsumer> assigned_broker_consumer(
    const std::string& bootstrap, const std::string& group,
    const DirectKafkaPartitionAssignment& assignment, std::int64_t offset,
    std::string_view isolation = "read_committed") {
  auto config = broker_configuration(
      bootstrap, {{"group.id", group}, {"enable.auto.commit", "false"},
                  {"enable.auto.offset.store", "false"},
                  {"isolation.level", std::string(isolation)},
                  {"enable.partition.eof", "true"},
                  {"allow.auto.create.topics", "false"}});
  std::string error;
  auto consumer = std::unique_ptr<RdKafka::KafkaConsumer>(
      RdKafka::KafkaConsumer::create(config.get(), error));
  if (!consumer) {
    throw std::runtime_error(error);
  }
  auto partition = std::unique_ptr<RdKafka::TopicPartition>(
      RdKafka::TopicPartition::create(assignment.topic, assignment.partition,
                                     offset));
  if (!partition) {
    throw std::runtime_error("Cannot allocate Kafka test partition");
  }
  const std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
  require_broker_success(consumer->assign(partitions));
  return consumer;
}

// Establish an independent test-owned offset without Matching publication.
void commit_fixture_offset(const std::string& bootstrap, const std::string& group,
                           const DirectKafkaPartitionAssignment& assignment,
                           std::int64_t next_offset) {
  auto consumer = assigned_broker_consumer(bootstrap, group, assignment, next_offset);
  const auto partition = std::unique_ptr<RdKafka::TopicPartition>(
      RdKafka::TopicPartition::create(assignment.topic, assignment.partition, next_offset));
  if (!partition) {
    throw std::runtime_error("Cannot allocate Kafka test offset");
  }
  std::vector<RdKafka::TopicPartition*> offsets{partition.get()};
  require_broker_success(consumer->commitSync(offsets));
  require_broker_success(partition->err());
  require_broker_success(consumer->close());
}

void stage_broker_transaction(RdKafka::Producer& producer,
                              RdKafka::KafkaConsumer& consumer,
                              const DirectKafkaPartitionAssignment& source,
                              std::int64_t next_offset,
                              const std::string& events,
                              const BrokerRecords& records) {
  require_transaction_success(producer.begin_transaction());
  for (const auto& [key, value] : records) {
    // Preserve the independent fixture oracle; Kafka borrows this test copy.
    std::string payload = value;
    require_broker_success(producer.produce(
        events, source.partition, RdKafka::Producer::RK_MSG_COPY,
        payload.data(), payload.size(), key.data(), key.size(),
        0, nullptr));
  }
  require_broker_success(producer.flush(kBrokerTransactionDeadlineMs));
  const auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      consumer.groupMetadata());
  if (!metadata) {
    throw std::runtime_error("Missing direct-assignment group metadata");
  }
  auto offset = std::unique_ptr<RdKafka::TopicPartition>(
      RdKafka::TopicPartition::create(source.topic, source.partition,
                                     next_offset));
  if (!offset) {
    throw std::runtime_error("Cannot allocate Kafka test source offset");
  }
  const std::vector<RdKafka::TopicPartition*> offsets{offset.get()};
  require_transaction_success(producer.send_offsets_to_transaction(
      offsets, metadata.get(), kBrokerTransactionDeadlineMs));
}

struct BrokerObservation {
  BrokerRecords records;
  std::vector<std::int64_t> offsets;
};

BrokerObservation read_broker_events(RdKafka::KafkaConsumer& consumer,
                                     std::size_t maximum_polls = kMaximumPollAttempts) {
  BrokerObservation observation;
  for (std::size_t attempt = 0; attempt < maximum_polls; ++attempt) {
    const std::unique_ptr<RdKafka::Message> message(
        consumer.consume(kBrokerEventPollMs));
    if (!message) {
      throw std::runtime_error("Kafka event observer returned no message");
    }
    if (message->err() == RdKafka::ERR__PARTITION_EOF) {
      require_broker_success(consumer.close());
      return observation;
    }
    if (message->err() == RdKafka::ERR__TIMED_OUT) {
      continue;
    }
    require_broker_success(message->err());
    if (!message->key() || !message->payload()) {
      throw std::runtime_error("Missing event key or payload");
    }
    observation.records.emplace_back(
        *message->key(), std::string(static_cast<const char*>(message->payload()),
                                     message->len()));
    observation.offsets.push_back(message->offset());
  }
  throw std::runtime_error("Kafka event observer did not reach partition EOF");
}

TEST(RdkafkaCppApiBrokerTest,
     CommitsCompleteOutputsAndFencesUnresolvedPredecessor) {
  const auto [bootstrap, commands, events] = test_support::NativeBrokerFixture::load();
  if (bootstrap.empty() || commands.empty() || events.empty()) {
    FAIL() << "Two run-owned Kafka topics are required for this witness";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  std::cout << "Native Kafka client: " << RdKafka::version_str() << '\n';
  const std::string identity = std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const std::string group = "simplematch-native-publication-" + identity;
  const std::string transaction_id = "simplematch-native-partition-0-" + identity;
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  constexpr std::int64_t kCommandCount = 4;
  constexpr std::int64_t kAfterSingleOutput = 2;
  constexpr std::int64_t kAfterMultiOutput = 3;
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  ASSERT_FALSE(boundary.offsets().committed_offset.has_value());
  {
    test_support::NativeCommandSeed seed(bootstrap);
    for (std::int64_t index = 0; index < kCommandCount; ++index) {
      seed.append(commands, 0, identity + std::to_string(index), "command");
    }
  }
  ASSERT_EQ(boundary.offsets().end_offset, start + kCommandCount);
  auto source_consumer = assigned_broker_consumer(bootstrap, group, source, start);
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  const auto observe = [&](std::string_view isolation) {
    auto observer = assigned_broker_consumer(bootstrap, group + "-observer",
                                             output, output_start, isolation);
    return read_broker_events(*observer);
  };
  const std::string binary_key("event\0key", 9);
  const BrokerRecords single{{binary_key, std::string("one\0value", 9)}};
  const BrokerRecords aborted{{"aborted-0", "none"}, {"aborted-1", "none"}};
  const BrokerRecords predecessor{{"old-pending", "must-not-commit"}};
  const BrokerRecords multiple{{"final-0", "first"}, {"final-1", "second"}};
  auto old = initialized_transaction_producer(bootstrap, transaction_id);
  stage_broker_transaction(*old, *source_consumer, source, start + 1, events, {});
  require_transaction_success(old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  EXPECT_TRUE(observe("read_committed").records.empty());
  stage_broker_transaction(*old, *source_consumer, source,
                           start + kAfterSingleOutput, events, single);
  require_transaction_success(old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + kAfterSingleOutput);
  EXPECT_EQ(observe("read_committed").records, single);
  stage_broker_transaction(*old, *source_consumer, source,
                           start + kAfterMultiOutput, events, aborted);
  require_transaction_success(old->abort_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + kAfterSingleOutput);
  EXPECT_EQ(observe("read_committed").records, single);

  // The predecessor has delivered output and staged its offset, but has not
  // committed. The same transactional.id must resolve that transaction at init.
  stage_broker_transaction(*old, *source_consumer, source, start + kAfterMultiOutput,
                           events, predecessor);
  auto successor = initialized_transaction_producer(bootstrap, transaction_id);
  ASSERT_EQ(boundary.offsets().committed_offset, start + kAfterSingleOutput);
  EXPECT_EQ(observe("read_committed").records, single);
  const std::unique_ptr<RdKafka::Error> fenced(
      old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_NE(fenced, nullptr) << "Predecessor epoch remained able to commit";
  EXPECT_TRUE(fenced->is_fatal()) << fenced->str();
  stage_broker_transaction(*successor, *source_consumer, source, start + kAfterMultiOutput,
                           events, multiple);
  require_transaction_success(successor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + kAfterMultiOutput);
  BrokerRecords expected = single;
  expected.insert(expected.end(), multiple.begin(), multiple.end());
  const auto committed = observe("read_committed");
  EXPECT_EQ(committed.records, expected);
  BrokerRecords physical = single;
  physical.insert(physical.end(), aborted.begin(), aborted.end());
  physical.insert(physical.end(), predecessor.begin(), predecessor.end());
  physical.insert(physical.end(), multiple.begin(), multiple.end());
  const auto uncommitted = observe("read_uncommitted");
  EXPECT_EQ(uncommitted.records, physical);
  ASSERT_EQ(committed.offsets.size(), expected.size());
  ASSERT_EQ(uncommitted.offsets.size(), physical.size());
  const std::vector<std::int64_t> expected_visible_offsets{
      uncommitted.offsets.front(), uncommitted.offsets.at(4),
      uncommitted.offsets.back()};
  EXPECT_EQ(committed.offsets, expected_visible_offsets);
  EXPECT_GT(committed.offsets.at(1), committed.offsets.front() + 1)
      << "Transactional hidden positions invalidate physical +1 consumers";
  EXPECT_EQ(boundary.offsets().committed_offset, start + kAfterMultiOutput);

  // A zero-wait commit returns before a Broker result is known. A new
  // incarnation must recover the atomic outcome, never guess from the ACKs.
  const BrokerRecords uncertain{{"uncertain-commit", "resolve-at-broker"}};
  stage_broker_transaction(*successor, *source_consumer, source,
                           start + kCommandCount, events, uncertain);
  const std::unique_ptr<RdKafka::Error> unknown(successor->commit_transaction(0));
  ASSERT_NE(unknown, nullptr) << "Commit timeout was not exercised";
  EXPECT_TRUE(unknown->is_retriable()) << unknown->str();
  successor.reset();
  auto recovered = initialized_transaction_producer(bootstrap, transaction_id);
  const auto resolved_offset = boundary.offsets().committed_offset;
  ASSERT_TRUE(resolved_offset == start + kAfterMultiOutput ||
              resolved_offset == start + kCommandCount);
  if (resolved_offset == start + kCommandCount) {
    expected.insert(expected.end(), uncertain.begin(), uncertain.end());
  }
  EXPECT_EQ(observe("read_committed").records, expected);
  std::cout << "Timed commit result: " << unknown->str()
            << "; stable next offset: " << test_support::checked_optional(resolved_offset) << '\n';
  require_broker_success(source_consumer->close());
}

TEST(RdkafkaCppApiBrokerTest, AtomicPublisherCancellationAndNativePredecessorFencing) {
  const auto [bootstrap, commands, events] = test_support::NativeBrokerFixture::load();
  if (bootstrap.empty() || commands.empty() || events.empty()) {
    FAIL() << "Two run-owned Kafka topics are required for this witness";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string group = "simplematch-atomic-init-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  constexpr std::int64_t kCommandCount = 2;
  const auto deadline = [] {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(kBrokerTransactionDeadlineMs);
  };
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  {
    test_support::NativeCommandSeed seed(bootstrap);
    for (std::int64_t index = 0; index < kCommandCount; ++index) {
      seed.append(commands, 0, group + std::to_string(index), "command");
    }
  }
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  auto predecessor_consumer = assigned_broker_consumer(bootstrap, group, source, start);
  // This independent fixture pins the actual stable ID, not a value read
  // from the adapter under test. Group/POD/session naming must not vary it.
  auto predecessor = initialized_transaction_producer(
      bootstrap, std::string("simplematch.matching:") + commands + ":0");
  stage_broker_transaction(*predecessor, *predecessor_consumer, source,
                           start + 1, events, {});
  RdkafkaAtomicCommandPublisher denied(bootstrap, events, boundary);
  denied.set_runtime_permitted([] { return false; });
  EXPECT_FALSE(denied.initialize(deadline(), kNoShutdownRequested));
  EXPECT_EQ(denied.failure_reason(), "MATCHING_TRANSACTION_RUNTIME_STOPPED stage=init");
  // Denial must not have fenced the predecessor or resolved its transaction.
  require_transaction_success(predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  EXPECT_FALSE(denied.initialize(deadline(), kNoShutdownRequested)) << "A denied instance must remain terminal";
  EXPECT_EQ(denied.failure_reason(), "MATCHING_TRANSACTION_RUNTIME_STOPPED stage=init");

  stage_broker_transaction(*predecessor, *predecessor_consumer, source,
                           start + kCommandCount, events, {{"pending", "not authoritative"}});
  RdkafkaAtomicCommandPublisher successor(bootstrap, events, boundary);
  ASSERT_TRUE(successor.initialize(deadline(), kNoShutdownRequested));
  EXPECT_EQ(boundary.offsets().committed_offset, start + 1);
  const std::unique_ptr<RdKafka::Error> fenced(
      predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_NE(fenced, nullptr);
  EXPECT_TRUE(fenced->is_fatal()) << fenced->str();
  auto observer = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_TRUE(read_broker_events(*observer).records.empty());
  require_broker_success(predecessor_consumer->close());
}

TEST(RdkafkaCppApiBrokerTest, ValidatesActualCanonicalTopicPartitionCounts) {
  const auto fixture = test_support::NativeBrokerFixture::load();
  ASSERT_FALSE(fixture.bootstrap.empty());
  RdkafkaDirectPartitionKafkaConsumer consumer(
      fixture.bootstrap, "simplematch-topology-metadata", kBrokerOffsetPollTimeout);
  constexpr auto local = MatchingTopologyProfile::kFivePartitions;
  constexpr auto external = MatchingTopologyProfile::kFifteenPartitions;
  EXPECT_NO_THROW(consumer.validate_topic_topology("matching.commands", local, kBrokerOffsetPollTimeout));
  EXPECT_NO_THROW(consumer.validate_topic_topology("matching.events", local, kBrokerOffsetPollTimeout));
  EXPECT_THROW(consumer.validate_topic_topology("matching.commands", external, kBrokerOffsetPollTimeout),
               std::runtime_error);
  EXPECT_THROW(consumer.validate_topic_topology("matching.events", external, kBrokerOffsetPollTimeout),
               std::runtime_error);
}

TEST(RdkafkaCppApiBrokerTest, AtomicPublisherCommitsCompleteBoundedCommandsAndRejectsFencedWriter) {
  const auto [bootstrap, commands, events] = test_support::NativeBrokerFixture::load();
  if (bootstrap.empty() || commands.empty() || events.empty()) {
    FAIL() << "Two run-owned Kafka topics are required for this witness";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string group = "simplematch-atomic-output-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  constexpr std::int64_t kCommandCount = 4;
  constexpr std::int64_t kManyOutputCommandIndex = 2;
  constexpr std::int64_t kLastCommandIndex = 3;
  const auto deadline = [] {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(kBrokerTransactionDeadlineMs);
  };
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  {
    test_support::NativeCommandSeed seed(bootstrap);
    for (std::int64_t index = 0; index < kCommandCount; ++index) {
      seed.append(commands, 0, group + std::to_string(index), "command");
    }
  }
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  constexpr std::size_t kManyOutputs = 1025;  // Exceeds the producer's 1024-slot bound.
  const auto observe = [&] {
    auto observer = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
    return read_broker_events(*observer, kManyOutputs + kMaximumPollAttempts);
  };
  {
    RdkafkaAtomicCommandPublisher invalid(bootstrap, events, boundary);
    ASSERT_TRUE(invalid.initialize(deadline(), kNoShutdownRequested));
    std::array wrong_partition{MatchingEventRecord{.key = "invalid",
        .partition_id = kFirstOutOfRangeLocalPartition, .source_input_offset = start,
        .output_index = 0, .value = "never authoritative"}};
    EXPECT_FALSE(invalid.publish_command(start, wrong_partition, deadline()));
    EXPECT_EQ(invalid.failure_reason(), "MATCHING_TRANSACTION_COMMAND_INVALID stage=publish");
    EXPECT_FALSE(boundary.offsets().committed_offset.has_value());
    EXPECT_TRUE(observe().records.empty());
  }
  RdkafkaAtomicCommandPublisher publisher(bootstrap, events, boundary);
  ASSERT_TRUE(publisher.initialize(deadline(), kNoShutdownRequested));
  ASSERT_TRUE(publisher.publish_command(start, {}, deadline())) << publisher.failure_reason();
  EXPECT_EQ(boundary.offsets().committed_offset, start + 1);
  EXPECT_TRUE(observe().records.empty());
  using std::string_literals::operator""s;
  std::array one{MatchingEventRecord{.key = "one\0key"s,
      .partition_id = 0, .source_input_offset = start + 1, .output_index = 0,
      .value = "one\0value"s}};
  BrokerRecords expected{{one.front().key, one.front().value}};
  ASSERT_TRUE(publisher.publish_command(start + 1, one, deadline())) << publisher.failure_reason();
  EXPECT_EQ(boundary.offsets().committed_offset, start + kManyOutputCommandIndex);
  EXPECT_EQ(observe().records, expected);
  std::vector<MatchingEventRecord> many;
  for (std::size_t index = 0; index < kManyOutputs; ++index) {
    many.push_back({.key = "many-" + std::to_string(index), .partition_id = 0,
        .source_input_offset = start + kManyOutputCommandIndex,
        .output_index = static_cast<std::int32_t>(index),
        .value = "payload-" + std::to_string(index)});
    expected.emplace_back(many.back().key, many.back().value);
  }
  ASSERT_TRUE(publisher.publish_command(start + kManyOutputCommandIndex, many, deadline()))
      << publisher.failure_reason();
  ASSERT_EQ(boundary.offsets().committed_offset, start + kLastCommandIndex);
  EXPECT_EQ(observe().records, expected);

  RdkafkaAtomicCommandPublisher premature(bootstrap, events, boundary);
  EXPECT_FALSE(premature.publish_command(start + kLastCommandIndex, {}, deadline()));
  EXPECT_FALSE(premature.initialize(deadline(), kNoShutdownRequested)) << "Invalid lifecycle must stay terminal";
  RdkafkaAtomicCommandPublisher successor(bootstrap, events, boundary);
  ASSERT_TRUE(successor.initialize(deadline(), kNoShutdownRequested));
  std::array stale{MatchingEventRecord{.key = "stale", .partition_id = 0,
      .source_input_offset = start + kLastCommandIndex, .output_index = 0,
      .value = "never authoritative"}};
  EXPECT_FALSE(publisher.publish_command(start + kLastCommandIndex, stale, deadline()));
  const auto first_failure = publisher.failure_reason();
  EXPECT_NE(first_failure.find("stage="), std::string::npos);
  EXPECT_NE(first_failure.find("code="), std::string::npos);
  EXPECT_NE(first_failure.find("native_reason="), std::string::npos);
  EXPECT_EQ(first_failure.find("native_commit=confirmed"), std::string::npos);
  // Fencing can surface at different native operations. Only transactional
  // APIs return RdKafka::Error with retry/abort/fatal flags.
  const bool transaction_error =
      first_failure.find("native_operation=begin ") != std::string::npos ||
      first_failure.find("native_operation=send_offsets ") != std::string::npos ||
      first_failure.find("native_operation=commit ") != std::string::npos;
  if (transaction_error) {
    EXPECT_NE(first_failure.find(" fatal="), std::string::npos);
    EXPECT_NE(first_failure.find(" retriable="), std::string::npos);
    EXPECT_NE(first_failure.find(" requires_abort="), std::string::npos);
    if (first_failure.find("code=" + std::to_string(RdKafka::ERR__FATAL) + " ") !=
            std::string::npos ||
        first_failure.find("code=" + std::to_string(RdKafka::ERR__FENCED) + " ") !=
            std::string::npos) {
      EXPECT_NE(first_failure.find("fatal=true retriable=false requires_abort=false"),
                std::string::npos);
    }
    if (first_failure.find("native_operation=commit ") != std::string::npos) {
      EXPECT_NE(first_failure.find("native_commit=unconfirmed"), std::string::npos);
    }
  } else {
    EXPECT_EQ(first_failure.find(" fatal="), std::string::npos);
    EXPECT_EQ(first_failure.find(" retriable="), std::string::npos);
    EXPECT_EQ(first_failure.find(" requires_abort="), std::string::npos);
  }
  EXPECT_FALSE(publisher.initialize(deadline(), kNoShutdownRequested));
  EXPECT_EQ(publisher.failure_reason(), first_failure);
  EXPECT_EQ(boundary.offsets().committed_offset, start + kLastCommandIndex);
  EXPECT_EQ(observe().records, expected);
  ASSERT_TRUE(successor.publish_command(start + kLastCommandIndex, {}, deadline()))
      << successor.failure_reason();
  ASSERT_EQ(boundary.offsets().committed_offset, start + kCommandCount);
  EXPECT_FALSE(successor.publish_command(start + kManyOutputCommandIndex, {}, deadline()));
  EXPECT_EQ(boundary.offsets().committed_offset, start + kCommandCount);
  EXPECT_EQ(observe().records, expected);
}

TEST(RdkafkaCppApiBrokerTest, FreshSharedGroupOffsetsAdvanceIndependently) {
  const auto fixture = test_support::NativeBrokerFixture::load();
  ASSERT_FALSE(fixture.bootstrap.empty());
  const std::string group = "matching-partition-consumer";
  const std::string commands = "matching.commands";
  const std::string events = "matching.events";
  constexpr std::int32_t first = 1;
  constexpr std::int32_t second = 2;
  const auto deadline = [] {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(kBrokerTransactionDeadlineMs);
  };
  RdkafkaDirectPartitionKafkaConsumer a(fixture.bootstrap, group, kBrokerOffsetPollTimeout);
  RdkafkaDirectPartitionKafkaConsumer b(fixture.bootstrap, group, kBrokerOffsetPollTimeout);
  a.assign({.topic = commands, .partition = first});
  b.assign({.topic = commands, .partition = second});
  ASSERT_EQ(a.offsets().committed_offset, 0);
  ASSERT_EQ(b.offsets().committed_offset, 0);
  ASSERT_EQ(a.offsets().end_offset, 0);
  ASSERT_EQ(b.offsets().end_offset, 0);
  test_support::NativeCommandSeed seed(fixture.bootstrap);
  seed.append(commands, first, "first", "command");
  seed.append(commands, second, "second", "command");
  seed.append(commands, second, "third", "command");
  RdkafkaAtomicCommandPublisher publisher_a(fixture.bootstrap, events, a);
  RdkafkaAtomicCommandPublisher publisher_b(fixture.bootstrap, events, b);
  ASSERT_TRUE(publisher_a.initialize(deadline(), kNoShutdownRequested));
  ASSERT_TRUE(publisher_b.initialize(deadline(), kNoShutdownRequested));
  ASSERT_TRUE(publisher_a.publish_command(0, {}, deadline())) << publisher_a.failure_reason();
  EXPECT_EQ(a.offsets().committed_offset, 1);
  EXPECT_EQ(b.offsets().committed_offset, 0);
  ASSERT_TRUE(publisher_b.publish_command(0, {}, deadline())) << publisher_b.failure_reason();
  ASSERT_TRUE(publisher_b.publish_command(1, {}, deadline())) << publisher_b.failure_reason();
  EXPECT_EQ(a.offsets().committed_offset, 1);
  EXPECT_EQ(b.offsets().committed_offset, 2);
}

TEST(RdkafkaCppApiBrokerTest, ResolvesTransactionAfterNativePredecessorSigkill) {
  const auto [bootstrap, commands, events] = test_support::NativeBrokerFixture::load();
  if (bootstrap.empty() || commands.empty() || events.empty()) {
    FAIL() << "Two run-owned Kafka topics are required for this witness";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string identity = "native-killed-partition-0-" + std::string(commands);
  const std::string group = "simplematch-" + identity;
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  const BrokerRecords pending{{"killed-predecessor", "never-authoritative"}};
  const BrokerRecords completed{{"recovered-command", "committed-once"}};

  // Execute the child in a fresh process, not in a fork of librdkafka's
  // running threads. Both processes derive the same run-owned identity.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_EXIT((([&] {
    {
      test_support::NativeCommandSeed seed(bootstrap);
      for (std::int64_t index = 0; index < kFixtureRecordCount; ++index) {
        seed.append(commands, 0, identity + std::to_string(index), "command");
      }
    }
    auto consumer = assigned_broker_consumer(bootstrap, group, source, start);
    auto predecessor = initialized_transaction_producer(bootstrap, identity);
    stage_broker_transaction(*predecessor, *consumer, source, start + 1, events, {});
    require_transaction_success(predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
    stage_broker_transaction(*predecessor, *consumer, source, start + kFixtureRecordCount,
                             events, pending);
    std::cerr << "predecessor output and offset staged\n" << std::flush;
    if (std::raise(SIGKILL) != 0) {
      throw std::runtime_error("Cannot raise SIGKILL in transaction fixture");
    }
  })()), ::testing::KilledBySignal(SIGKILL), "predecessor output and offset staged");

  auto successor = initialized_transaction_producer(bootstrap, identity);
  ASSERT_EQ(boundary.offsets().end_offset, start + kFixtureRecordCount);
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  auto committed = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_TRUE(read_broker_events(*committed).records.empty());
  auto physical = assigned_broker_consumer(bootstrap, group + "-physical", output,
                                            output_start, "read_uncommitted");
  EXPECT_EQ(read_broker_events(*physical).records, pending);
  auto source_consumer = assigned_broker_consumer(bootstrap, group, source, start + 1);
  stage_broker_transaction(*successor, *source_consumer, source,
                           start + kFixtureRecordCount, events, completed);
  require_transaction_success(successor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + kFixtureRecordCount);
  committed = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_EQ(read_broker_events(*committed).records, completed);
  require_broker_success(source_consumer->close());
}

// ---- Helpers for RdkafkaDriverBrokerTest ----
constexpr auto kCommandsPerAccount = 2;
constexpr auto kAtomicCrossingOffset = 2;
constexpr auto kAtomicDuplicateOffset = 3;
constexpr auto kAtomicCrossingQuantityShares = 150;
constexpr std::string_view kArtifactIdentity =
    "2026-08-11:559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
constexpr auto kFixtureMaximumRestingOrdersPerInstrument = 8;
constexpr auto kFixtureMaximumDistinctCommands = 1'000'000;
constexpr auto kFixtureExpectedPartitionCount = 5;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kUuidSerialHexWidth = 12;
constexpr auto kOrderIdSerialBase = 0x100000;
constexpr auto kAccountIdSerialBase = 0x200000;
constexpr int kFixtureSecondOrderCommandIndex = 4;
constexpr int kFixtureInputCapacity = 1'024;
constexpr int kSupervisorStartupTimeoutSeconds = 10;
constexpr int kSupervisorDrainTimeoutSeconds = 10;
constexpr auto kBrokerShutdownTimeout = std::chrono::seconds(5);

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1};
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0);
}

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(kSupervisorStartupTimeoutSeconds);
  options.output_drain_timeout = std::chrono::seconds(kSupervisorDrainTimeoutSeconds);
  return options;
}

simplematch::v1::matching::MatchingCommand base_command(std::string_view command_id) {
  simplematch::v1::matching::MatchingCommand command;
  auto *header = command.mutable_header();
  header->set_command_id(std::string(command_id));
  header->set_trading_session_id("2026-08-11-regular");
  header->set_partition_id(0);
  header->mutable_artifact_identity()->set_trading_day("2026-08-11");
  header->mutable_artifact_identity()->set_content_sha256(
      "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2");
  header->set_routing_algorithm_version("stable-least-loaded-v1");
  return command;
}

AssignedCommandRecord open_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000001");
  command.mutable_open_barrier()->set_expected_partition_count(
      kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
  command.mutable_open_barrier()->set_matching_image_digest(std::string(kImageDigest));
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord order_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000002");
  auto *order = command.mutable_new_order();
  order->set_order_id("0198a001-0000-7000-8000-000000000012");
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(simplematch::v1::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::v1::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

std::string indexed_uuid(std::uint64_t index) {
  std::ostringstream value;
  value << "0198a001-0000-7000-8000-" << std::hex
        << std::setw(kUuidSerialHexWidth) << std::setfill('0') << index;
  return value.str();
}

AssignedCommandRecord matched_order_record(
    std::int64_t offset, std::uint64_t command_index,
    simplematch::v1::Side side,
    std::int64_t quantity = kFixtureQuantityShares,
    simplematch::v1::TimeInForce time_in_force =
        simplematch::v1::TIME_IN_FORCE_ROD) {
  auto command = base_command(indexed_uuid(command_index));
  auto *order = command.mutable_new_order();
  order->set_order_id(indexed_uuid(kOrderIdSerialBase + command_index));
  order->set_account_id(
      indexed_uuid(kAccountIdSerialBase + (command_index / kCommandsPerAccount)));
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(quantity);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(time_in_force);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

// A new Broker's group coordinator can need more than one second for its first offset query.
constexpr auto kBrokerPollTimeout = std::chrono::seconds(5);

std::vector<simplematch::v1::matching::MatchingEvent>
read_committed_driver_events(const std::string& bootstrap, const std::string& group) {
  RdkafkaDirectPartitionKafkaConsumer reader(
      bootstrap, group, kBrokerPollTimeout);
  reader.assign({.topic = "matching.events", .partition = 0});
  reader.seek(0);
  std::vector<simplematch::v1::matching::MatchingEvent> events;
  int quiet_polls = 0;
  constexpr int kMaximumPolls = 80;
  constexpr int kRequiredQuietPolls = 4;
  constexpr std::size_t kExpectedVisibleEvents = 3;
  for (int attempt = 0; attempt < kMaximumPolls &&
                        quiet_polls < kRequiredQuietPolls; ++attempt) {
    const auto record = reader.poll();
    if (!record) {
      if (events.size() >= kExpectedVisibleEvents) {
        ++quiet_polls;
      }
      continue;
    }
    quiet_polls = 0;
    simplematch::v1::matching::MatchingEvent decoded;
    if (!decoded.ParseFromString(record->value) ||
        record->key != decoded.event_id()) {
      throw std::runtime_error("Matching Broker returned an invalid event identity");
    }
    events.push_back(std::move(decoded));
  }
  return events;
}

// Own the real dependencies in destruction order: the Driver stops first.
struct BrokerDriver {
  BrokerDriver(const std::string& bootstrap, const std::string& group)
      : replay(assignment(), identity(), core(), kFixtureInputCapacity,
               kFixtureMaximumDistinctCommands),
        consumer(bootstrap, group, kBrokerPollTimeout),
        publisher(bootstrap, "matching.events", consumer),
        driver(consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options()) {}

  PartitionReplayCoordinator replay;
  RdkafkaDirectPartitionKafkaConsumer consumer;
  RdkafkaAtomicCommandPublisher publisher;
  MatchingPartitionRuntimeDriver driver;
};

TEST(RdkafkaDriverBrokerTest, AtomicRuntimeCommitsCompleteCommandsOnRealBroker) {
  const auto bootstrap = test_support::NativeBrokerFixture::load().bootstrap;
  if (bootstrap.empty()) {
    FAIL() << "The production Driver requires a run-owned Kafka Broker";
  }
  const auto isolated = test_support::native_fixture_value("SIMPLEMATCH_NATIVE_DRIVER_ISOLATED");
  ASSERT_EQ(isolated, "1")
      << "The Driver test requires explicit run-owned Broker authorization";
  // These canonical topic names are required by the production Coordinator.
  // The fixture owns a fresh five-partition pair, separate from the adapter
  // smoke topics, and must not reuse any previously committed command prefix.
  const std::string group = "matching-partition-consumer";
  {
    RdkafkaDirectPartitionKafkaConsumer empty(bootstrap, group,
                                              kBrokerPollTimeout);
    empty.assign(assignment());
    const auto offsets = empty.offsets();
    ASSERT_EQ(offsets.earliest_retained_offset, 0);
    ASSERT_EQ(offsets.end_offset, 0)
        << "The production Driver requires an isolated empty command journal";
    ASSERT_EQ(offsets.committed_offset, 0);
    RdkafkaDirectPartitionKafkaConsumer output(
        bootstrap, group + "-event-preflight", kBrokerPollTimeout);
    output.assign({.topic = "matching.events", .partition = 0});
    const auto event_offsets = output.offsets();
    ASSERT_EQ(event_offsets.earliest_retained_offset, 0);
    ASSERT_EQ(event_offsets.end_offset, 0)
        << "The Driver requires a new, empty output journal";
  }
  auto taker = matched_order_record(kAtomicCrossingOffset, kFixtureSecondOrderCommandIndex,
                                    simplematch::v1::SIDE_BUY,
                                    kAtomicCrossingQuantityShares, simplematch::v1::TIME_IN_FORCE_IOC);
  auto duplicate = taker;
  duplicate.offset = kAtomicDuplicateOffset;
  const std::array<AssignedCommandRecord, 4> inputs{
      open_record(0), order_record(1), taker, duplicate};
  {
    test_support::NativeCommandSeed seed(bootstrap);
    for (const auto& record : inputs) {
      seed.append(record.assignment.topic, record.assignment.partition,
                  record.key, record.value);
    }
  }

  {
    BrokerDriver previous(bootstrap, group);

    ASSERT_TRUE(previous.driver.start(kNoShutdownRequested)) << previous.replay.status().reason;
    for (std::int64_t source = 0; std::cmp_less(source, inputs.size()); ++source) {
      ASSERT_EQ(previous.driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
      EXPECT_EQ(previous.consumer.offsets().committed_offset, source + 1);
    }
    EXPECT_EQ(previous.replay.status().state, PartitionSessionState::kOpen);
    EXPECT_EQ(previous.replay.status().pending_input_count, 0U);
    ASSERT_TRUE(previous.driver.shutdown(kBrokerShutdownTimeout));
  }

  const auto events = read_committed_driver_events(bootstrap, group + "-visible");
  ASSERT_EQ(events.size(), 3U) << "The real Broker must expose all 1/N outputs";
  for (const auto& event : events) {
    EXPECT_EQ(event.schema_version(), 1);
    EXPECT_EQ(event.event_id().size(), 20U);
    EXPECT_EQ(event.partition_id(), 0);
    EXPECT_EQ(event.trading_session_id(), identity().trading_session_id);
  }
  EXPECT_TRUE(events[0].has_order_rested());
  EXPECT_TRUE(events[1].has_trade_executed());
  EXPECT_TRUE(events[1].trade_executed().has_executed_at_unix_ms());
  EXPECT_GT(events[1].trade_executed().executed_at_unix_ms(), 0);
  EXPECT_TRUE(events[2].has_order_cancelled());
  EXPECT_EQ(events[0].source_input_offset(), 1);
  EXPECT_EQ(events[1].source_input_offset(), 2);
  EXPECT_EQ(events[2].source_input_offset(), 2);
  EXPECT_NE(events[0].event_id(), events[1].event_id());
  EXPECT_NE(events[1].event_id(), events[2].event_id());

  // A new process recovers the stable broker committed-next.
  {
    BrokerDriver successor(bootstrap, group);
    ASSERT_TRUE(successor.driver.start(kNoShutdownRequested)) << successor.replay.status().reason;
    EXPECT_EQ(successor.consumer.offsets().committed_offset, 4);
    EXPECT_EQ(successor.replay.status().state, PartitionSessionState::kOpen);
    EXPECT_EQ(successor.driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kIdle);
    EXPECT_EQ(successor.consumer.offsets().committed_offset, 4);
    ASSERT_TRUE(successor.driver.shutdown(kBrokerShutdownTimeout));
  }

  // A strict-mode replacement restores the exact committed trade execution-time floor
  // from retained transactional matching.events (skipping commit-marker offset holes).
  {
    RdkafkaDirectPartitionKafkaConsumer strict_consumer(bootstrap, group, kBrokerPollTimeout);
    RdkafkaAtomicCommandPublisher strict_publisher(bootstrap, "matching.events", strict_consumer);
    RdkafkaCommittedEventHistoryReader history_reader(
        bootstrap, "matching.events", MatchingTopologyProfile::kFivePartitions, kBrokerPollTimeout);
    PartitionReplayCoordinator strict_replay(
        assignment(), identity(), core(),
        kFixtureInputCapacity, kFixtureMaximumDistinctCommands,
        ExecutionTimePolicy::kEnforceMonotonic);
    MatchingPartitionRuntimeDriver strict_driver(
        strict_consumer, strict_replay, strict_publisher, nullptr,
        sanitizer_tolerant_supervisor_options(), &history_reader);
    ASSERT_TRUE(strict_driver.start(kNoShutdownRequested)) << strict_driver.failure_reason();
    EXPECT_EQ(strict_replay.last_committed_trade_time_ms(),
              events[1].trade_executed().executed_at_unix_ms());
    EXPECT_EQ(strict_driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kIdle);
    ASSERT_TRUE(strict_driver.shutdown(kBrokerShutdownTimeout));
  }
  const auto replayed = read_committed_driver_events(bootstrap, group + "-replayed");
  ASSERT_EQ(replayed.size(), events.size())
      << "A recovered Driver must not republish already committed effects";
  for (std::size_t index = 0; index < events.size(); ++index) {
    EXPECT_EQ(replayed[index].SerializeAsString(), events[index].SerializeAsString());
  }
}

}  // namespace
}  // namespace simplematch::matching
