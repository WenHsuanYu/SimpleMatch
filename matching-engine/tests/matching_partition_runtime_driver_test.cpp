#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"
#include "matching_test_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <ios>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/kubernetes_lease_ownership_adapter.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"
#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kCommandsPerAccount = 2;
constexpr auto kDuplicateRecordOffset = 13;
constexpr auto kThirdSubmissionIndex = 2;
constexpr auto kCommitFailureCall = 2;
constexpr auto kShutdownServiceDelayCalls = 3;
constexpr auto kRecoveryOpenOffset = 10;
constexpr auto kRecoveryFirstCommitOffset = 11;
constexpr auto kRecoveryFinalCommitOffset = 14;
constexpr auto kRecoveryEndOffset = 15;
constexpr auto kCommandsPerTradePair = 2;
constexpr auto kRecoveryTradeEndOffset = 12;
constexpr auto kSeededCrossingQuantityShares = 200;
constexpr auto kMissingCancelCommandSerial = 24;
constexpr auto kMissingOrderSerial = 0xdead;
constexpr auto kMissingAccountSerial = 0x20000a;
constexpr auto kSeededCloseCommandSerial = 25;
constexpr auto kRetryScheduleDivisor = 3;
constexpr auto kMaximumExpectedAckedRecords = 4;
constexpr auto kExpectedFinalCommitOffset = 16;
constexpr auto kSellCommandIdBase = 2;
constexpr auto kBuyCommandIdBase = 3;
constexpr auto kSeededCrossingOffset = 13;
constexpr auto kSeededCrossingCommandIndex = 21;
constexpr auto kAckScheduleDivisor = 2;
constexpr auto kMaximumExtraAckWait = 4;

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
constexpr auto kFixtureMaximumRestingOrdersPerInstrument = 8;
constexpr auto kFixtureOutputCapacity = 1'048'576;
constexpr int kFixtureOpenBarrierOffset = 10;
constexpr auto kFixtureMaximumDistinctCommands = 1'000'000;
constexpr auto kFixtureMaximumPendingPublications = 819'201;
constexpr auto kFixtureExpectedPartitionCount = 5;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kUuidSerialHexWidth = 12;
constexpr auto kOrderIdSerialBase = 0x100000;
constexpr auto kAccountIdSerialBase = 0x200000;
constexpr int kFixtureFirstOrderOffset = 11;
constexpr int kFixtureSecondOrderOffset = 12;
constexpr int kFixtureThirdOrderOffset = 13;
constexpr int kFixtureFourthOrderOffset = 14;
constexpr int kFixtureSecondOrderCommandIndex = 4;
constexpr int kFixtureThirdOrderCommandIndex = 5;
constexpr int kFixtureFourthOrderCommandIndex = 6;
constexpr int kFixtureInputCapacity = 1'024;
constexpr int kFixtureLeaseFenceSeconds = 5;
constexpr int kSupervisorStartupTimeoutSeconds = 10;
constexpr int kSupervisorDrainTimeoutSeconds = 10;
constexpr int kShortDrainTimeoutMillis = 50;
constexpr int kShutdownTimeoutSeconds = 2;
// A new Broker's group coordinator can need more than one second for its first offset query.
constexpr auto kBrokerPollTimeout = std::chrono::seconds(5);
constexpr auto kBrokerHandoverTimeout = std::chrono::seconds(5);
constexpr auto kLeaseRenewInterval = std::chrono::seconds(2);

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1,
          .event_identity_version = 1};
}

std::shared_ptr<LeaseFencedPartitionOwnershipPermit> ready_permit() {
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(
      PartitionOwnershipIdentity{.partition_id = 0,
                                 .holder_identity = "matching-0:pod-uid-123",
                                 .trading_session_id = "2026-08-11-regular"},
      std::chrono::seconds(kFixtureLeaseFenceSeconds));
  EXPECT_TRUE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "matching-0:pod-uid-123", "2026-08-11-regular"},
      std::chrono::steady_clock::time_point{}));
  return permit;
}

// The deadline is observed by the runtime's writer thread as well as the
// driver; an atomic fake avoids wall-clock sleeps and scheduler assumptions.
class DriverTestLeaseClock final : public LeaseMonotonicClock {
 public:
  void advance(std::chrono::steady_clock::duration duration) noexcept {
    nanoseconds_.fetch_add(
        std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count(),
        std::memory_order_relaxed);
  }

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
    return std::chrono::steady_clock::time_point{
        std::chrono::nanoseconds{nanoseconds_.load(std::memory_order_relaxed)}};
  }

 private:
  std::atomic<std::int64_t> nanoseconds_;
};

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0);
}

PartitionReplayCoordinator coordinator() {
  return {assignment(),
          identity(),
          ready_permit(),
          core(),
          kFixtureInputCapacity,
          kFixtureOutputCapacity,
          kFixtureMaximumDistinctCommands,
          kFixtureMaximumPendingPublications};
}

// Injects a Coordinator-owned failure on the Driver's output-drain call,
// without failing the independent Supervisor or crossing thread ownership.
class FailingDrainPermit final : public PartitionOwnershipPermit {
 public:
  FailingDrainPermit() : driver_thread_(std::this_thread::get_id()) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    if (std::this_thread::get_id() == driver_thread_ && armed_) {
      // This input stays pending until its publication is acknowledged.
      // Disarm before status(), which rechecks this permit for commit status.
      armed_ = false;
      if (coordinator_->status().pending_input_count != 0) {
        coordinator_->record_runtime_failure("MATCHING_TEST_DRAIN_FAILURE");
      } else {
        armed_ = true;
      }
    }
    return true;
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = PartitionOwnershipState::kPermitted,
            .reason = "TEST_PERMITTED"};
  }

  void arm(PartitionReplayCoordinator& value) {
    coordinator_ = &value;
    armed_ = true;
  }

 private:
  std::thread::id driver_thread_;
  PartitionReplayCoordinator* coordinator_{};
  mutable bool armed_{};
};

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(kSupervisorStartupTimeoutSeconds);
  options.output_drain_timeout = std::chrono::seconds(kSupervisorDrainTimeoutSeconds);
  return options;
}

simplematch::matching::runtime::v1::MatchingCommand base_command(std::string_view command_id) {
  simplematch::matching::runtime::v1::MatchingCommand command;
  auto *header = command.mutable_header();
  header->set_schema_version(1);
  header->set_command_id(std::string(command_id));
  header->set_trading_session_id("2026-08-11-regular");
  header->set_partition_id(0);
  header->mutable_artifact_identity()->set_trading_day("2026-08-11");
  header->mutable_artifact_identity()->set_content_sha256(
      "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943");
  header->set_routing_algorithm_version("stable-least-loaded-v1");
  return command;
}

AssignedCommandRecord open_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000001");
  command.mutable_open_barrier()->set_expected_partition_count(
      kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
  command.mutable_open_barrier()->set_event_identity_version(1);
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
  order->set_side(simplematch::common::v2::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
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
    simplematch::common::v2::Side side,
    std::int64_t quantity = kFixtureQuantityShares,
    simplematch::common::v2::TimeInForce time_in_force =
        simplematch::common::v2::TIME_IN_FORCE_ROD) {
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
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(time_in_force);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord unknown_instrument_order_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000003");
  auto *order = command.mutable_new_order();
  order->set_order_id("0198a001-0000-7000-8000-000000000013");
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("9999");
  order->set_side(simplematch::common::v2::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

class RecordingConsumer final : public DirectPartitionKafkaConsumer {
public:
  void assign(const DirectKafkaPartitionAssignment &value) override {
    assigned_ = value;
  }

  std::optional<AssignedCommandRecord> poll() override {
    if (records_.empty()) {
      return std::nullopt;
    }
    AssignedCommandRecord record = std::move(records_.front());
    records_.pop_front();
    return record;
  }

  void commit_synchronously(std::int64_t next_offset) override {
    ++commit_calls_;
    committed_offsets_.push_back(next_offset);
    if (throw_on_commit_call_.has_value() &&
        commit_calls_ == *throw_on_commit_call_) {
      throw std::runtime_error("simulated commit acknowledgement loss");
    }
  }

  void enqueue(AssignedCommandRecord record) {
    records_.push_back(std::move(record));
  }

  void enqueue_records(const std::vector<AssignedCommandRecord>& records) {
    records_.insert(records_.end(), records.begin(), records.end());
  }

  void fail_commit_on_call(std::size_t call) { throw_on_commit_call_ = call; }

  [[nodiscard]] std::size_t pending_record_count() const {
    return records_.size();
  }

  [[nodiscard]] const std::optional<DirectKafkaPartitionAssignment>& assigned()
      const {
    return assigned_;
  }

  [[nodiscard]] const std::vector<std::int64_t>& committed_offsets() const {
    return committed_offsets_;
  }

 private:
  std::deque<AssignedCommandRecord> records_;
  std::optional<DirectKafkaPartitionAssignment> assigned_;
  std::vector<std::int64_t> committed_offsets_;
  std::size_t commit_calls_{};
  std::optional<std::size_t> throw_on_commit_call_;
};

class RecordingPublisher final : public MatchingEventPublisher {
public:
  bool publish(const MatchingEventRecord &record) override {
    ++publish_attempts_;
    if (failed_attempts_remaining_ != 0) {
      --failed_attempts_remaining_;
      return false;
    }
    if (!available_) {
      return false;
    }
    records_.push_back(record);
    if (on_persisted_) {
      on_persisted_(record);
    }
    return true;
  }

  void set_available(bool available) { available_ = available; }

  void fail_next_attempts(std::size_t count) {
    failed_attempts_remaining_ = count;
  }

  void set_on_persisted(
      std::function<void(const MatchingEventRecord&)> callback) {
    on_persisted_ = std::move(callback);
  }

  [[nodiscard]] std::size_t publish_attempts() const {
    return publish_attempts_;
  }

  [[nodiscard]] const std::vector<MatchingEventRecord>& records() const {
    return records_;
  }

 private:
  bool available_{true};
  std::size_t publish_attempts_{};
  std::size_t failed_attempts_remaining_{};
  std::vector<MatchingEventRecord> records_;
  std::function<void(const MatchingEventRecord&)> on_persisted_;
};

class RecordingAtomicPublisher final : public AtomicCommandPublisher {
 public:
  RecordingAtomicPublisher() = default;

  void set_runtime_permitted(std::function<bool()> permitted) override {
    runtime_permitted = std::move(permitted);
  }
  void revoke_runtime_permission() noexcept override { runtime_revoked = true; }

  bool initialize(std::chrono::steady_clock::time_point /*deadline*/) override {
    ++initializations;
    if (before_initialize) {
      before_initialize();
    }
    return initialize_ok && !runtime_revoked && runtime_permitted && runtime_permitted();
  }

  bool publish_command(std::int64_t offset, std::span<const MatchingEventRecord> records,
                       std::chrono::steady_clock::time_point /*deadline*/) override {
    attempted_offsets.push_back(offset);
    if (before_commit) {
      before_commit();
    }
    if (!commit_ok || runtime_revoked || !runtime_permitted || !runtime_permitted()) {
      return false;
    }
    committed.emplace_back(records.begin(), records.end());
    return true;
  }

  bool finish_for_handover() override { return true; }
  const std::string& failure_reason() const noexcept override { return failure; }

  bool initialize_ok{true};
  bool commit_ok{true};
  int initializations{};
  std::vector<std::int64_t> attempted_offsets;
  std::vector<std::vector<MatchingEventRecord>> committed;
  std::string failure;
  std::function<bool()> runtime_permitted;
  std::function<void()> before_initialize;
  std::function<void()> before_commit;
  bool runtime_revoked{};
};

class AsyncRecordingPublisher final : public MatchingEventPublisher {
 public:
  bool publish(const MatchingEventRecord& /*record*/) override { return false; }

  [[nodiscard]] bool supports_async() const noexcept override { return true; }

  void service() override {
    ++service_calls_;
    if (on_service_) {
      on_service_();
    }
  }

  MatchingPublicationSubmitResult submit_async(
      const MatchingEventRecord &record, std::uint64_t publication_id) override {
    submissions_.push_back({publication_id, record});
    return available_ ? MatchingPublicationSubmitResult::kSubmitted
                      : MatchingPublicationSubmitResult::kUnavailable;
  }

  std::optional<MatchingPublicationCompletion> next_completion() override {
    if (completions_.empty()) {
      return std::nullopt;
    }
    auto completion = completions_.front();
    completions_.pop_front();
    return completion;
  }

  struct Submission {
    std::uint64_t publication_id;
    MatchingEventRecord record;
  };

  void set_on_service(std::function<void()> callback) {
    on_service_ = std::move(callback);
  }

  void enqueue_completion(MatchingPublicationCompletion completion) {
    completions_.push_back(completion);
  }

  [[nodiscard]] std::size_t service_calls() const { return service_calls_; }

  [[nodiscard]] const std::vector<Submission>& submissions() const {
    return submissions_;
  }

 private:
  bool available_{true};
  std::size_t service_calls_{};
  std::function<void()> on_service_;
  std::vector<Submission> submissions_;
  std::deque<MatchingPublicationCompletion> completions_;
};

class RetainedRecoveryConsumer final : public DirectPartitionKafkaConsumer {
public:
 void assign(const DirectKafkaPartitionAssignment& value) override {
   calls_.emplace_back("assign");
   assigned_ = value;
 }

 std::optional<AssignedCommandRecord> poll() override {
   calls_.emplace_back("poll");
   if (next_live_offset_.has_value()) {
     for (const auto& record : retained_) {
       if (record.offset == *next_live_offset_) {
         ++*next_live_offset_;
         return record;
       }
     }
   }
   return std::nullopt;
 }

  void commit_synchronously(std::int64_t next_offset) override {
    calls_.push_back("commit:" + std::to_string(next_offset));
    committed_offsets_.push_back(next_offset);
  }

  DirectKafkaPartitionOffsets offsets() override {
    calls_.emplace_back("offsets");
    if (on_offsets_) {
      on_offsets_();
    }
    return offset_range_;
  }

  std::vector<AssignedCommandRecord> read_retained_batch(
      std::int64_t first_offset,
      std::int64_t end_offset,
      std::size_t maximum_records) override {
    ++read_batch_calls_;
    maximum_requested_batch_size_ =
        std::max(maximum_requested_batch_size_, maximum_records);
    calls_.push_back("read:" + std::to_string(first_offset) + ":" +
                     std::to_string(end_offset) + ":" +
                     std::to_string(maximum_records));
    if (throw_on_read_) {
      throw std::runtime_error("retained read failed");
    }
    std::vector<AssignedCommandRecord> batch;
    for (const auto& record : retained_) {
      if (record.offset >= first_offset && record.offset < end_offset) {
        batch.push_back(record);
        if (batch.size() == maximum_records) {
          break;
        }
      }
    }
    return batch;
  }

  void seek(std::int64_t next_offset) override {
    calls_.push_back("seek:" + std::to_string(next_offset));
    seek_offsets_.push_back(next_offset);
    if (throw_on_seek_) {
      throw std::runtime_error("recovery seek failed");
    }
    next_live_offset_ = next_offset;
  }

  void set_offset_range(DirectKafkaPartitionOffsets offsets) {
    offset_range_ = offsets;
  }

  void set_committed_offset(std::optional<std::int64_t> offset) {
    offset_range_.committed_offset = offset;
  }

  void set_retained_records(std::vector<AssignedCommandRecord> records) {
    retained_ = std::move(records);
  }

  void reserve_retained_records(std::size_t count) { retained_.reserve(count); }

  void append_retained_record(AssignedCommandRecord record) {
    retained_.push_back(std::move(record));
  }

  void set_on_offsets(std::function<void()> callback) {
    on_offsets_ = std::move(callback);
  }

  void fail_reads() { throw_on_read_ = true; }
  void fail_seeks() { throw_on_seek_ = true; }

  void record_publication(std::int64_t source_input_offset) {
    calls_.push_back("publish:" + std::to_string(source_input_offset));
  }

  [[nodiscard]] const std::vector<std::int64_t>& committed_offsets() const {
    return committed_offsets_;
  }

  [[nodiscard]] const std::vector<std::int64_t>& seek_offsets() const {
    return seek_offsets_;
  }

  [[nodiscard]] std::size_t read_batch_calls() const {
    return read_batch_calls_;
  }

  [[nodiscard]] std::size_t maximum_requested_batch_size() const {
    return maximum_requested_batch_size_;
  }

  [[nodiscard]] const std::vector<std::string>& calls() const { return calls_; }

 private:
  DirectKafkaPartitionOffsets offset_range_{
      .earliest_retained_offset = 10, .end_offset = 12, .committed_offset = 12};
  std::vector<AssignedCommandRecord> retained_;
  std::optional<DirectKafkaPartitionAssignment> assigned_;
  std::vector<std::int64_t> committed_offsets_;
  std::vector<std::int64_t> seek_offsets_;
  std::size_t read_batch_calls_{};
  std::size_t maximum_requested_batch_size_{};
  std::vector<std::string> calls_;
  std::function<void()> on_offsets_;
  bool throw_on_read_{};
  bool throw_on_seek_{};
  std::optional<std::int64_t> next_live_offset_;
};

class ScopedRecoveryBaseline final {
 public:
  ScopedRecoveryBaseline() {
    constexpr auto kRecoveryDirectoryCreationAttempts = 32;
    const auto prefix = std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count());
    for (int attempt = 0; attempt < kRecoveryDirectoryCreationAttempts;
         ++attempt) {
      auto candidate = std::filesystem::temp_directory_path() /
                       ("simplematch-driver-recovery-" + prefix + "-" +
                        std::to_string(attempt));
      if (std::filesystem::create_directory(candidate)) {
        directory_ = std::move(candidate);
        return;
      }
    }
    throw std::runtime_error(
        "cannot create isolated driver recovery directory");
  }

  ScopedRecoveryBaseline(const ScopedRecoveryBaseline&) = delete;
  ScopedRecoveryBaseline& operator=(const ScopedRecoveryBaseline&) = delete;
  ScopedRecoveryBaseline(ScopedRecoveryBaseline&&) = delete;
  ScopedRecoveryBaseline& operator=(ScopedRecoveryBaseline&&) = delete;

  ~ScopedRecoveryBaseline() {
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
  }

  [[nodiscard]] std::filesystem::path path() const {
    return directory_ / "baseline.json";
  }

 private:
  std::filesystem::path directory_;
};

TEST(MatchingPartitionRuntimeDriverTest, DrainsPendingPublicationBeforePollingAnotherCommand) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  consumer.enqueue(order_record(kFixtureSecondOrderOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.set_available(false);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kPublicationUnavailable);
  EXPECT_EQ(consumer.pending_record_count(), 1U);

  publisher.set_available(true);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.pending_record_count(), 0U);
}

TEST(MatchingPartitionRuntimeDriverTest, PublishesBeforeCommittingAnInputOffset) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.records().size(), 1U);
  EXPECT_EQ(publisher.records().front().source_input_offset, 11);
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicDriverCommitsBarrierAndOutputWithoutSeparateOffsets) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 2,
                             .committed_offset = std::nullopt});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(publisher.initializations, 1);
  ASSERT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{0});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 1U);
  EXPECT_TRUE(publisher.committed.front().empty());
  EXPECT_EQ(replay.baseline_metadata()->committed_offset, 0);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 2U);
  ASSERT_EQ(publisher.committed.back().size(), 1U);
  EXPECT_EQ(publisher.attempted_offsets, (std::vector<std::int64_t>{0, 1}));
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{});
  EXPECT_EQ(replay.baseline_metadata()->committed_offset, 1);
}

std::vector<simplematch::matching::runtime::v1::MatchingEvent>
read_committed_driver_events(const std::string& bootstrap, const std::string& group) {
  RdkafkaDirectPartitionKafkaConsumer reader(
      bootstrap, group, kBrokerPollTimeout);
  reader.assign({.topic = "matching.events", .partition = 0});
  std::vector<simplematch::matching::runtime::v1::MatchingEvent> events;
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
    simplematch::matching::runtime::v1::MatchingEvent decoded;
    if (!decoded.ParseFromString(record->value) ||
        record->key != decoded.event_id()) {
      throw std::runtime_error("Matching Broker returned an invalid event identity");
    }
    events.push_back(std::move(decoded));
  }
  return events;
}

struct DriverLeaseFixture {
  std::string api_server;
  std::string token;
  std::string ca_path;
  std::string namespace_name;
  PartitionOwnershipIdentity predecessor;
  PartitionOwnershipIdentity successor;

  static DriverLeaseFixture load() {
    const auto required = [](const char* name) -> std::string {
      const char* value = std::getenv(name);
      if (value == nullptr || *value == '\0') {
        throw std::runtime_error(std::string("Missing isolated Lease fixture: ") + name);
      }
      return value;
    };
    const auto namespace_name = required("SIMPLEMATCH_KUBERNETES_LEASE_NAMESPACE");
    const auto lease_name = required("SIMPLEMATCH_KUBERNETES_LEASE_NAME");
    const auto holder = required("SIMPLEMATCH_KUBERNETES_LEASE_CURRENT_HOLDER");
    const auto delimiter = holder.rfind(':');
    constexpr std::size_t nonce_size = 32;
    if (!namespace_name.starts_with("l2s-") ||
        lease_name != "matching-partition-00" ||
        delimiter == std::string::npos ||
        holder.size() - delimiter - 1 != nonce_size) {
      throw std::runtime_error("Driver requires a disposable partition-00 Lease and distinct incarnations");
    }
    const auto successor = holder.substr(0, delimiter + 1) + std::string(nonce_size, 'b');
    if (successor == holder) {
      throw std::runtime_error("Driver Lease fixture requires distinct incarnations");
    }
    std::ifstream token_input(required("SIMPLEMATCH_KUBERNETES_LEASE_TOKEN_PATH"));
    std::string token;
    if (!std::getline(token_input, token) || token.empty()) {
      throw std::runtime_error("Missing isolated Lease fixture token");
    }
    return {.api_server = required("SIMPLEMATCH_KUBERNETES_LEASE_API_SERVER"),
            .token = std::move(token),
            .ca_path = required("SIMPLEMATCH_KUBERNETES_LEASE_CA_PATH"),
            .namespace_name = namespace_name,
            .predecessor = {0, holder, identity().trading_session_id},
            .successor = {0, successor, identity().trading_session_id}};
  }

  [[nodiscard]] KubernetesLeaseOwnershipAdapter adapter(
      LeaseFencedPartitionOwnershipPermit& permit,
      const PartitionOwnershipIdentity& owner) const {
    return KubernetesLeaseOwnershipAdapter(
        permit, owner, "matching-partition-00", namespace_name, api_server,
        token, ca_path, kLeaseRenewInterval);
  }
};

RuntimeSupervisorOptions lease_supervisor_options(KubernetesLeaseOwnershipAdapter& lease) {
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_poll_interval = kLeaseRenewInterval;
  options.ownership_observer = [&lease] { return lease.refresh(); };
  return options;
}

// Own the real dependencies in destruction order: the Driver and its observer
// stop before the Lease adapter and permit are destroyed.
struct LeasedBrokerDriver {
  LeasedBrokerDriver(const std::string& bootstrap, const std::string& group,
                     const DriverLeaseFixture& fixture,
                     const PartitionOwnershipIdentity& owner)
      : permit(std::make_shared<LeaseFencedPartitionOwnershipPermit>(
            owner, std::chrono::seconds(kFixtureLeaseFenceSeconds))),
        lease(fixture.adapter(*permit, owner)),
        replay(assignment(), identity(), permit, core(), kFixtureInputCapacity,
               kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
               kFixtureMaximumPendingPublications),
        consumer(bootstrap, group, kBrokerPollTimeout),
        publisher(bootstrap, "matching.events", consumer, permit),
        driver(consumer, replay, publisher, nullptr, lease_supervisor_options(lease)) {}

  const std::shared_ptr<LeaseFencedPartitionOwnershipPermit> permit;
  KubernetesLeaseOwnershipAdapter lease;
  PartitionReplayCoordinator replay;
  RdkafkaDirectPartitionKafkaConsumer consumer;
  RdkafkaAtomicCommandPublisher publisher;
  MatchingPartitionRuntimeDriver driver;
};

TEST(RdkafkaDriverBrokerTest, AtomicRuntimeCommitsCompleteCommandsOnRealBroker) {
  const char* bootstrap = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  if (bootstrap == nullptr || *bootstrap == '\0') {
    if (const char* required = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
        required != nullptr && std::string_view(required) == "1") {
      FAIL() << "The production Driver requires a run-owned Kafka Broker";
    }
    GTEST_SKIP() << "No isolated native Kafka Broker configured";
  }
  const char* isolated = std::getenv("SIMPLEMATCH_NATIVE_DRIVER_ISOLATED");
  ASSERT_TRUE(isolated != nullptr && std::string_view(isolated) == "1")
      << "The Driver test requires explicit run-owned Broker authorization";
  const auto fixture = DriverLeaseFixture::load();
  // These canonical topic names are required by the production Coordinator.
  // The fixture owns a fresh five-partition pair, separate from the adapter
  // smoke topics, and must not reuse any previously committed command prefix.
  const std::string group = "sm-native-driver-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  {
    RdkafkaDirectPartitionKafkaConsumer empty(bootstrap, group + "-preflight",
                                              kBrokerPollTimeout);
    empty.assign(assignment());
    const auto offsets = empty.offsets();
    ASSERT_EQ(offsets.earliest_retained_offset, 0);
    ASSERT_EQ(offsets.end_offset, 0)
        << "The production Driver requires an isolated empty command journal";
    RdkafkaDirectPartitionKafkaConsumer output(
        bootstrap, group + "-event-preflight", kBrokerPollTimeout);
    output.assign({.topic = "matching.events", .partition = 0});
    const auto event_offsets = output.offsets();
    ASSERT_EQ(event_offsets.earliest_retained_offset, 0);
    ASSERT_EQ(event_offsets.end_offset, 0)
        << "The Driver requires a new, empty output journal";
  }
  auto taker = matched_order_record(2, kFixtureSecondOrderCommandIndex,
                                    simplematch::common::v2::SIDE_BUY,
                                    150, simplematch::common::v2::TIME_IN_FORCE_IOC);
  auto duplicate = taker;
  duplicate.offset = 3;
  const std::array<AssignedCommandRecord, 4> inputs{
      open_record(0), order_record(1), taker, duplicate};
  {
    RdkafkaMatchingEventPublisher seed(bootstrap, "matching.commands",
                                       kBrokerHandoverTimeout);
    for (const auto& record : inputs) {
      ASSERT_TRUE(seed.publish({.key = record.key,
                                .partition_id = record.assignment.partition,
                                .source_input_offset = record.offset,
                                .output_index = 0,
                                .value = record.value}));
    }
  }

  {
    LeasedBrokerDriver previous(bootstrap, group, fixture, fixture.predecessor);
    ASSERT_TRUE(previous.lease.refresh());
    LeaseFencedPartitionOwnershipPermit denied(
        fixture.successor, std::chrono::seconds(kFixtureLeaseFenceSeconds));
    auto denied_lease = fixture.adapter(denied, fixture.successor);
    EXPECT_FALSE(denied_lease.refresh());
    EXPECT_FALSE(denied.allows_processing());

    ASSERT_TRUE(previous.driver.start()) << previous.replay.status().reason;
    for (std::int64_t source = 0; std::cmp_less(source, inputs.size()); ++source) {
      ASSERT_EQ(previous.driver.run_once(), MatchingPartitionDriverStep::kProcessed);
      EXPECT_EQ(previous.consumer.offsets().committed_offset, source + 1);
    }
    EXPECT_EQ(previous.replay.status().state, PartitionSessionState::kOpen);
    EXPECT_EQ(previous.replay.status().pending_input_count, 0U);
    ASSERT_TRUE(previous.driver.shutdown_for_handover(kBrokerHandoverTimeout));
    ASSERT_TRUE(previous.publisher.finish_for_handover());
    ASSERT_TRUE(previous.consumer.finish_for_handover());
    ASSERT_TRUE(previous.lease.release_after_handover());
    EXPECT_FALSE(previous.permit->allows_processing());
    EXPECT_FALSE(previous.permit->confirm_renewal(fixture.predecessor, {}));
    EXPECT_FALSE(previous.lease.refresh());
  }

  const auto events = read_committed_driver_events(bootstrap, group + "-visible");
  ASSERT_EQ(events.size(), 3U) << "The real Broker must expose all 1/N outputs";
  for (const auto& event : events) {
    EXPECT_EQ(event.schema_version(), 1);
    EXPECT_EQ(event.identity_version(), 1);
    EXPECT_EQ(event.partition_id(), 0);
    EXPECT_EQ(event.trading_session_id(), identity().trading_session_id);
  }
  EXPECT_TRUE(events[0].has_order_rested());
  EXPECT_TRUE(events[1].has_trade_executed());
  EXPECT_TRUE(events[2].has_order_cancelled());
  EXPECT_EQ(events[0].source_input_offset(), 1);
  EXPECT_EQ(events[1].source_input_offset(), 2);
  EXPECT_EQ(events[2].source_input_offset(), 2);
  EXPECT_NE(events[0].event_id(), events[1].event_id());
  EXPECT_NE(events[1].event_id(), events[2].event_id());

  // A real successor obtains the released Lease, then recovers the stable
  // broker committed-next with the same transactional identity.
  {
    LeasedBrokerDriver successor(bootstrap, group, fixture, fixture.successor);
    ASSERT_TRUE(successor.lease.refresh());
    ASSERT_TRUE(successor.driver.start()) << successor.replay.status().reason;
    EXPECT_EQ(successor.consumer.offsets().committed_offset, 4);
    EXPECT_EQ(successor.replay.status().state, PartitionSessionState::kOpen);
    LeaseFencedPartitionOwnershipPermit stale(
        fixture.predecessor, std::chrono::seconds(kFixtureLeaseFenceSeconds));
    ASSERT_TRUE(stale.confirm_renewal(fixture.predecessor, {}));
    auto stale_lease = fixture.adapter(stale, fixture.predecessor);
    EXPECT_FALSE(stale_lease.release_after_handover());
    EXPECT_FALSE(stale.allows_processing());
    EXPECT_TRUE(successor.permit->allows_processing());
    EXPECT_EQ(successor.driver.run_once(), MatchingPartitionDriverStep::kIdle);
    EXPECT_EQ(successor.consumer.offsets().committed_offset, 4);
    ASSERT_TRUE(successor.driver.shutdown_for_handover(kBrokerHandoverTimeout));
    ASSERT_TRUE(successor.publisher.finish_for_handover());
    ASSERT_TRUE(successor.consumer.finish_for_handover());
    ASSERT_TRUE(successor.lease.refresh());
    EXPECT_TRUE(successor.lease.release_after_handover());
  }
  const auto replayed = read_committed_driver_events(bootstrap, group + "-replayed");
  ASSERT_EQ(replayed.size(), events.size())
      << "A recovered Driver must not republish already committed effects";
  for (std::size_t index = 0; index < events.size(); ++index) {
    EXPECT_EQ(replayed[index].SerializeAsString(), events[index].SerializeAsString());
  }
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicUnknownCommitFailsClosedWithoutLocalProgress) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 2,
                             .committed_offset = std::nullopt});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  publisher.commit_ok = false;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_FALSE(replay.baseline_metadata());
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.attempted_offsets.size(), 1U);
  EXPECT_FALSE(driver.shutdown_for_handover(kBrokerHandoverTimeout));
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicMultiOutputAndDuplicateCommitAsWholeCommands) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 4,
                             .committed_offset = std::nullopt});
  auto taker = matched_order_record(2, 4, simplematch::common::v2::SIDE_BUY,
                                   150, simplematch::common::v2::TIME_IN_FORCE_IOC);
  auto duplicate = taker;
  duplicate.offset = 3;
  consumer.set_retained_records({open_record(0), order_record(1), taker, duplicate});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  for (int input = 0; input < 4; ++input) {
    ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.committed.size(), 4U);
  EXPECT_TRUE(publisher.committed[0].empty());
  ASSERT_EQ(publisher.committed[1].size(), 1U);
  ASSERT_EQ(publisher.committed[2].size(), 2U);
  EXPECT_TRUE(publisher.committed[3].empty());
  EXPECT_EQ(publisher.attempted_offsets,
            (std::vector<std::int64_t>{0, 1, 2, 3}));
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_EQ(replay.baseline_metadata()->committed_offset, 3);
  simplematch::matching::runtime::v1::MatchingEvent trade;
  simplematch::matching::runtime::v1::MatchingEvent cancelled;
  ASSERT_TRUE(trade.ParseFromString(publisher.committed[2][0].value));
  ASSERT_TRUE(cancelled.ParseFromString(publisher.committed[2][1].value));
  EXPECT_TRUE(trade.has_trade_executed());
  EXPECT_TRUE(cancelled.has_order_cancelled());
}

TEST(MatchingPartitionRuntimeDriverTest, LeaseLossDuringAtomicInitializationDeniesStartup) {
  using namespace std::chrono_literals;
  DriverTestLeaseClock clock;
  const PartitionOwnershipIdentity owner{0, "matching-0:pod-uid-123", "2026-08-11-regular"};
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(owner, 5s, clock);
  ASSERT_TRUE(permit->confirm_renewal(owner, {}));
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 1,
                             .committed_offset = std::nullopt});
  consumer.set_retained_records({open_record(0)});
  std::atomic<bool> initializing{false};
  std::atomic<bool> renewal_observed{false};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_poll_interval = 1ms;
  options.ownership_observer = [&] {
    if (initializing.load() && !renewal_observed.load()) {
      clock.advance(5s);
      permit->report_renewal_uncertainty(*clock.now());
      renewal_observed.store(true);
    }
    return permit->allows_processing();
  };
  RecordingAtomicPublisher publisher;
  publisher.before_initialize = [&] {
    EXPECT_TRUE(publisher.runtime_permitted());
    initializing.store(true);
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!renewal_observed.load() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(1ms);
    }
    EXPECT_TRUE(renewal_observed.load());
  };
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, options);

  EXPECT_FALSE(driver.start());
  EXPECT_EQ(publisher.initializations, 1);
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit->confirm_renewal(owner, *clock.now()));
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_TRUE(publisher.attempted_offsets.empty());
  EXPECT_FALSE(replay.baseline_metadata().has_value());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicSupervisorFailureDuringPublicationNeverCommits) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 1,
                             .committed_offset = std::nullopt});
  consumer.set_retained_records({open_record(0)});
  std::atomic<bool> observer_failed{false};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_poll_interval = std::chrono::milliseconds(1);
  options.ownership_observer = [&] {
    if (observer_failed.load()) {
      throw std::runtime_error("simulated ownership observer failure");
    }
    return true;
  };
  RecordingAtomicPublisher publisher;
  publisher.before_commit = [&] {
    observer_failed.store(true);
    for (int attempt = 0; attempt < 2000 && publisher.runtime_permitted(); ++attempt) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, options);

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_TRUE(publisher.committed.empty());
  EXPECT_FALSE(replay.baseline_metadata().has_value());
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicHandoverRevokesCallbackAfterDriverTeardown) {
  RecordingAtomicPublisher publisher;
  {
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 1,
                               .committed_offset = std::nullopt});
    consumer.set_retained_records({open_record(0)});
    MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                          sanitizer_tolerant_supervisor_options());
    ASSERT_TRUE(driver.start());
    ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
    EXPECT_TRUE(driver.shutdown_for_handover(std::chrono::seconds(5)));
    EXPECT_TRUE(publisher.finish_for_handover());
    EXPECT_TRUE(consumer.committed_offsets().empty());
  }
  EXPECT_TRUE(publisher.runtime_revoked);
  EXPECT_FALSE(publisher.publish_command(1, {}, std::chrono::steady_clock::now() +
                                         std::chrono::seconds(1)));
  EXPECT_EQ(publisher.committed.size(), 1U);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicRecoveryUsesBrokerCommitWithoutPvcHint) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 3,
                             .committed_offset = 2});
  consumer.set_retained_records({open_record(0), order_record(1), order_record(2)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(nullptr));
  EXPECT_EQ(publisher.initializations, 1);
  EXPECT_TRUE(publisher.committed.empty());
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{2});
  EXPECT_EQ(replay.baseline_metadata()->committed_offset, 1);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{2});
  EXPECT_EQ(replay.baseline_metadata()->committed_offset, 2);
  EXPECT_TRUE(consumer.committed_offsets().empty());
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicRecoveryCannotSkipRestingOrderAtDuplicateOpen) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 4,
                             .committed_offset = 3});
  consumer.set_retained_records({open_record(0),
      matched_order_record(1, 20, simplematch::common::v2::SIDE_SELL),
      open_record(2), matched_order_record(3, 23, simplematch::common::v2::SIDE_BUY)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(nullptr));
  ASSERT_TRUE(replay.baseline_metadata().has_value());
  EXPECT_EQ(replay.baseline_metadata()->open_barrier_offset, 0);
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{3});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 1U);
  ASSERT_FALSE(publisher.committed.front().empty());
  simplematch::matching::runtime::v1::MatchingEvent event;
  ASSERT_TRUE(event.ParseFromString(publisher.committed.front().front().value));
  EXPECT_TRUE(event.has_trade_executed())
      << "the buy must match the resting sell reconstructed from the first Open Barrier";
}

TEST(MatchingPartitionRuntimeDriverTest, LeavesPublicationAndCommitPendingWhenPublisherFails) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.set_available(false);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kPublicationUnavailable);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  publisher.set_available(true);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     CoordinatorDrainFailureIsTerminalInTheSameDriverStep) {
  auto permit = std::make_shared<FailingDrainPermit>();
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  permit->arm(replay);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_TEST_DRAIN_FAILURE");
  EXPECT_TRUE(publisher.records().empty());
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     PublisherExceptionRetainsUncommittedEventForDeterministicKafkaReplay) {
  struct ThrowingPublisher final : MatchingEventPublisher {
    bool publish(const MatchingEventRecord& record) override {
      attempted_ = record;
      throw std::runtime_error("simulated publication exception");
    }

    [[nodiscard]] const std::optional<MatchingEventRecord>& attempted() const {
      return attempted_;
    }

   private:
    std::optional<MatchingEventRecord> attempted_;
  };

  auto original_core = core();
  const auto* original_core_view = original_core.get();
  PartitionReplayCoordinator original(
      assignment(), identity(), ready_permit(), std::move(original_core), kFixtureInputCapacity,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  ThrowingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, original, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  // The exception is from the publication adapter after Core processing, not
  // Core mutation.
  EXPECT_THROW(static_cast<void>(driver.run_once()), std::runtime_error);
  ASSERT_TRUE(publisher.attempted().has_value());
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_EQ(original.status().pending_input_count, 1U);
  EXPECT_EQ(original.status().pending_publication_count, 1U);
  EXPECT_EQ(original_core_view->resting_order_count(
                test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))),
            1U);
  const auto original_checksum =
      original_core_view->deterministic_state_checksum();

  auto replay_core = core();
  const auto* replay_core_view = replay_core.get();
  PartitionReplayCoordinator restarted(
      assignment(), identity(), ready_permit(), std::move(replay_core), kFixtureInputCapacity,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      kFixtureMaximumPendingPublications);
  const std::vector<AssignedCommandRecord> retained{open_record(10)};
  ASSERT_EQ(restarted.recover(
                PartitionBaselineMetadata{assignment(), identity(), 10, 10}, 10,
                retained),
            PartitionReplayResult::kRecovered);
  ASSERT_EQ(restarted.ingest(order_record(11)),
            PartitionReplayResult::kAccepted);
  const auto replayed = restarted.next_unacknowledged_publication();
  ASSERT_TRUE(replayed.has_value());
  EXPECT_EQ(test_support::checked_optional(replayed).key, test_support::checked_optional(publisher.attempted()).key);
  EXPECT_EQ(test_support::checked_optional(replayed).value, test_support::checked_optional(publisher.attempted()).value);
  EXPECT_EQ(test_support::checked_optional(replayed).source_input_offset,
            test_support::checked_optional(publisher.attempted()).source_input_offset);
  EXPECT_EQ(replay_core_view->deterministic_state_checksum(),
            original_checksum);
}

TEST(MatchingPartitionRuntimeDriverTest, CommitsOnlyAfterAsyncDeliveryReport) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     CommitsMultiOutputInputAndDuplicateSuccessorOnlyAfterAllAcks) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  const auto taker =
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY, 150,
                           simplematch::common::v2::TIME_IN_FORCE_IOC);
  consumer.enqueue(taker);
  auto duplicate = taker;
  duplicate.offset = kDuplicateRecordOffset;
  consumer.enqueue(duplicate);
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 3U);
  ASSERT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));

  // The IOC trades 100 shares and cancels its remaining 50 shares.
  EXPECT_EQ(publisher.submissions()[1].record.source_input_offset, 12);
  EXPECT_EQ(publisher.submissions()[1].record.output_index, 0);
  EXPECT_EQ(publisher.submissions()[2].record.source_input_offset, 12);
  EXPECT_EQ(publisher.submissions()[2].record.output_index, 1);
  simplematch::matching::runtime::v1::MatchingEvent trade;
  simplematch::matching::runtime::v1::MatchingEvent cancellation;
  ASSERT_TRUE(trade.ParseFromString(publisher.submissions()[1].record.value));
  ASSERT_TRUE(
      cancellation.ParseFromString(publisher.submissions()[2].record.value));
  EXPECT_TRUE(trade.has_trade_executed());
  EXPECT_TRUE(cancellation.has_order_cancelled());
  ASSERT_NE(publisher.submissions()[1].publication_id,
            publisher.submissions()[2].publication_id);

  publisher.enqueue_completion(
      {.publication_id = publisher.submissions()[kThirdSubmissionIndex].publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_TRUE(consumer.pending_record_count() == 0);
  EXPECT_EQ(publisher.submissions().size(), 3U);
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));

  publisher.enqueue_completion(
      {.publication_id = publisher.submissions()[1].publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.submissions().size(), 3U);
  EXPECT_EQ(consumer.committed_offsets(),
            (std::vector<std::int64_t>{11, 12, 14}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     FatalAsyncDeliveryStopsLaterIngestSubmissionAndCommit) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  consumer.enqueue(
      matched_order_record(kFixtureSecondOrderOffset, kFixtureSecondOrderCommandIndex, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kFatal});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(consumer.pending_record_count(), 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest, RetriesAmbiguousPublicationWithoutCommittingIt) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  const auto first_id = publisher.submissions().front().publication_id;
  publisher.enqueue_completion(
      {.publication_id = first_id,
       .delivery = MatchingPublicationDelivery::kPossiblyPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  ASSERT_EQ(publisher.submissions().size(), 2U);
  EXPECT_EQ(publisher.submissions().back().publication_id, first_id);
  const auto& original = publisher.submissions().front().record;
  const auto& retried = publisher.submissions().back().record;
  EXPECT_EQ(retried.key, original.key);
  EXPECT_EQ(retried.value, original.value);
  EXPECT_EQ(retried.partition_id, original.partition_id);
  EXPECT_EQ(retried.source_input_offset, original.source_input_offset);
  EXPECT_EQ(retried.output_index, original.output_index);

  publisher.enqueue_completion(
      {.publication_id = first_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.submissions().size(), 2U);
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest, DoesNotAcknowledgeAnOffsetWhenCommitAcknowledgementIsLost) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  consumer.fail_commit_on_call(kCommitFailureCall);
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});

  EXPECT_THROW(static_cast<void>(driver.run_once()), std::runtime_error);
  ASSERT_TRUE(replay.next_commit_offset().has_value());
  EXPECT_EQ(test_support::checked_optional(replay.next_commit_offset()), 12);
}

TEST(MatchingPartitionRuntimeDriverTest, DoesNotAssignWhenOwnershipIsNotConfirmed) {
  auto permit = ready_permit();
  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));
  auto replay = PartitionReplayCoordinator(
      assignment(), identity(), permit, core(), kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start());
  EXPECT_FALSE(consumer.assigned().has_value());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kOwnershipDenied);
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownConsumesAcceptedEndMarkerBeforeReportingSuccess) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(replay.ingest_for_threaded_writer(open_record(10)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 0U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_TRUE(publisher.records().empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownPublishesAcceptedCommandBeforeReportingSuccess) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 0U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  ASSERT_EQ(publisher.records().size(), 1U);
  EXPECT_EQ(publisher.records().front().source_input_offset, 11);
  // Shutdown does not forge a Kafka offset commit from an in-memory EOI.
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownRetriesTransientPublicationFailureBeforeDeadline) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  RecordingPublisher publisher;
  publisher.fail_next_attempts(1);
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(publisher.publish_attempts(), 2U);
  ASSERT_EQ(publisher.records().size(), 1U);
  EXPECT_EQ(publisher.records().front().source_input_offset, 11);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownDrainsDelayedAsyncAcknowledgementWithoutForgingCommit) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  const auto first_shutdown_service = publisher.service_calls();
  publisher.set_on_service([&] {
    if (publisher.service_calls() == first_shutdown_service + kShutdownServiceDelayCalls) {
      publisher.enqueue_completion(
          {.publication_id = publisher.submissions().front().publication_id,
           .delivery = MatchingPublicationDelivery::kPersisted});
    }
  });

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ControlledHandoverCommitsCompletedInputOnlyAfterDeliveryAcknowledgement) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  ASSERT_EQ(publisher.submissions().size(), 1U);
  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});

  EXPECT_TRUE(driver.shutdown_for_handover(std::chrono::seconds(5)));
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
  EXPECT_FALSE(replay.next_commit_offset().has_value());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
}

TEST(MatchingPartitionRuntimeDriverTest,
     ControlledHandoverDeniesSuccessWhenFinalOffsetCommitIsUncertain) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  publisher.enqueue_completion(
      {.publication_id = publisher.submissions().front().publication_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  consumer.fail_commit_on_call(kCommitFailureCall);

  EXPECT_FALSE(driver.shutdown_for_handover(std::chrono::seconds(5)));
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
  EXPECT_EQ(consumer.committed_offsets(), (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     ControlledHandoverRequiresAStartedRuntime) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.shutdown_for_handover(std::chrono::seconds(5)));
  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownCannotCompleteWithoutAsyncAcknowledgement) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(40)));
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownRejectsPermanentPublisherUnavailabilityAtDeadline) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  RecordingPublisher publisher;
  publisher.set_available(false);
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(),
            MatchingPartitionDriverStep::kPublicationUnavailable);
  ASSERT_EQ(replay.status().pending_publication_count, 1U);

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(40)));
  EXPECT_TRUE(publisher.records().empty());
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownFailsClosedWhenOwnershipIsRevokedDuringAsyncDrain) {
  auto permit = ready_permit();
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  const auto first_shutdown_service = publisher.service_calls();
  publisher.set_on_service([&] {
    if (publisher.service_calls() == first_shutdown_service + 1) {
      EXPECT_FALSE(permit->confirm_renewal(
          PartitionOwnershipIdentity{0, "replacement-pod",
                                     "2026-08-11-regular"},
          {}));
    }
  });

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(100)));
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     FiveSecondLeaseSelfFenceRejectsNewWorkAfterAsyncPublicationSubmission) {
  using namespace std::chrono_literals;

  DriverTestLeaseClock clock;
  const PartitionOwnershipIdentity owner{
      .partition_id = 0,
      .holder_identity = "matching-0:pod-uid-123",
      .trading_session_id = "2026-08-11-regular"};
  auto permit =
      std::make_shared<LeaseFencedPartitionOwnershipPermit>(owner, 5s, clock);
  ASSERT_TRUE(permit->confirm_renewal(owner, {}));
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(order_record(kFixtureFirstOrderOffset));
  consumer.enqueue(
      matched_order_record(kFixtureSecondOrderOffset, kFixtureSecondOrderCommandIndex, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions().size(), 1U);
  ASSERT_EQ(consumer.pending_record_count(), 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 1U);
  ASSERT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});

  // The record was already submitted while the Lease was valid. No local
  // decision can withdraw it from a Kafka client after the permit expires.
  const auto submitted_id = publisher.submissions().front().publication_id;
  clock.advance(5s);
  ASSERT_FALSE(permit->allows_processing());
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit->status().reason, "LEASE_RENEWAL_UNCONFIRMED");
  EXPECT_FALSE(permit->try_begin_external_admission().has_value());
  EXPECT_FALSE(permit->confirm_renewal(owner, {}));

  // A late, possibly unserviced completion must not result in another local
  // publication or commit. This does not prove Kafka retracted the old frame.
  publisher.enqueue_completion(
      {.publication_id = submitted_id,
       .delivery = MatchingPublicationDelivery::kPersisted});
  const auto result = driver.run_once();
  EXPECT_TRUE(result == MatchingPartitionDriverStep::kOwnershipDenied ||
              result == MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.submissions().size(), 1U);
  EXPECT_EQ(consumer.pending_record_count(), 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownDoesNotPublishAfterCoordinatorFailsClosed) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  replay.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_TRUE(publisher.records().empty());
  EXPECT_EQ(consumer.committed_offsets(), std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest, PropagatesUnknownInstrumentFailureWithoutTeardownCrash) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.enqueue(open_record(kFixtureOpenBarrierOffset));
  consumer.enqueue(unknown_instrument_order_record(kFixtureFirstOrderOffset));
  RecordingPublisher publisher;
  auto options = sanitizer_tolerant_supervisor_options();
  options.output_drain_timeout = std::chrono::milliseconds(kShortDrainTimeoutMillis);
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, options);

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_CORE_REJECTED_COMMAND");
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysThePvcBaselineBeforeLivePolling) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kRecoveryOpenOffset,
                                       .committed_offset = kRecoveryFirstCommitOffset});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_retained_records({open_record(kFixtureOpenBarrierOffset), order_record(kFixtureFirstOrderOffset)});
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{12});
  EXPECT_EQ(consumer.read_batch_calls(), 1U);
  EXPECT_EQ(consumer.maximum_requested_batch_size(), kFixtureInputCapacity);
  EXPECT_TRUE(publisher.records().empty());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_TRUE(publisher.records().empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysBaselineUsingBoundedKafkaBatches) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-batched-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kRecoveryOpenOffset,
                                       .committed_offset = kRecoveryFinalCommitOffset});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = kRecoveryOpenOffset,
                             .end_offset = kRecoveryEndOffset,
                             .committed_offset = kRecoveryEndOffset});
  consumer.set_retained_records({open_record(kFixtureOpenBarrierOffset), order_record(kFixtureFirstOrderOffset),
                                 order_record(kFixtureSecondOrderOffset), order_record(kFixtureThirdOrderOffset),
                                 order_record(kFixtureFourthOrderOffset)});
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.read_batch_calls(), 1U);
  EXPECT_EQ(consumer.maximum_requested_batch_size(), kFixtureInputCapacity);
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{15});
  EXPECT_TRUE(publisher.records().empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysTheLocalFullDayEnvelopeInBoundedBatches) {
  constexpr std::size_t kCommandsPerLocalDay = 10'000;
  constexpr std::int64_t kOpenOffset = 10;
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  store.save(PartitionBaselineMetadata{
      .assignment = assignment(),
      .identity = identity(),
      .open_barrier_offset = kOpenOffset,
      .committed_offset =
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay)});

  auto replay = PartitionReplayCoordinator(
      assignment(), identity(), ready_permit(), core(), kFixtureInputCapacity,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      kFixtureMaximumPendingPublications);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range(
      {.earliest_retained_offset = kOpenOffset,
       .end_offset =
           kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1,
       .committed_offset =
           kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1});
  consumer.reserve_retained_records(kCommandsPerLocalDay + 1);
  consumer.append_retained_record(open_record(kOpenOffset));
  for (std::size_t index = 0; index < kCommandsPerLocalDay / kCommandsPerTradePair; ++index) {
    const auto sell_offset = kOpenOffset + 1 + static_cast<std::int64_t>(index * 2);
    consumer.append_retained_record(matched_order_record(
        sell_offset, static_cast<std::uint64_t>((index * kCommandsPerTradePair) + kSellCommandIdBase),
        simplematch::common::v2::SIDE_SELL));
    consumer.append_retained_record(matched_order_record(
        sell_offset + 1, static_cast<std::uint64_t>((index * kCommandsPerTradePair) + kBuyCommandIdBase),
        simplematch::common::v2::SIDE_BUY));
  }
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store)) << replay.status().reason;
  EXPECT_EQ(consumer.maximum_requested_batch_size(), kFixtureInputCapacity);
  EXPECT_EQ(consumer.read_batch_calls(),
            (kCommandsPerLocalDay + kFixtureInputCapacity) / kFixtureInputCapacity);
  EXPECT_EQ(
      consumer.seek_offsets(),
      std::vector<std::int64_t>{
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1});
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_TRUE(publisher.records().empty());

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(10)));
}

TEST(MatchingPartitionRuntimeDriverTest, ScansAndReplaysRetainedBatchesWithoutABaseline) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-scan-baseline.json";
  std::filesystem::remove(path);

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = kRecoveryOpenOffset,
                             .end_offset = kRecoveryTradeEndOffset,
                             .committed_offset = kRecoveryTradeEndOffset});
  consumer.set_retained_records({open_record(kFixtureOpenBarrierOffset), order_record(kFixtureFirstOrderOffset)});
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
  PvcBaselineMetadataStore const store(path.string());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.read_batch_calls(), 2U);
  EXPECT_EQ(consumer.maximum_requested_batch_size(), kFixtureInputCapacity);
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{12});
  EXPECT_EQ(consumer.calls(),
            (std::vector<std::string>{"assign", "offsets", "read:10:12:1024",
                                      "read:10:12:1024", "seek:12"}));
  EXPECT_TRUE(publisher.records().empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, RejectsBaselineAheadOfKafkaCommitWatermark) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-ahead-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kRecoveryOpenOffset,
                                       .committed_offset = kRecoveryFirstCommitOffset});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = kRecoveryOpenOffset,
                             .end_offset = kRecoveryTradeEndOffset,
                             .committed_offset = kRecoveryFirstCommitOffset});
  consumer.set_retained_records({open_record(kFixtureOpenBarrierOffset), order_record(kFixtureFirstOrderOffset)});
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(&store));
  EXPECT_EQ(consumer.calls(), (std::vector<std::string>{"assign", "offsets"}));
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(publisher.records().empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest,
     StalePvcBaselineReplaysThroughKafkaCommitWithoutRepublishing) {
  constexpr std::int64_t kOpenOffset = 10;
  constexpr std::int64_t kPvcLast = 11;
  constexpr std::int64_t kBrokerNext = 14;
  constexpr std::int64_t kFirstUncommittedNext = 15;
  constexpr std::uint64_t kFirstCommittedOrder = 4;
  constexpr std::uint64_t kSecondCommittedOrder = 5;
  constexpr std::uint64_t kUncommittedOrder = 6;
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kPvcLast});
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = kOpenOffset,
                             .end_offset = kFirstUncommittedNext,
                             .committed_offset = kBrokerNext});
  consumer.set_retained_records(
      {open_record(kOpenOffset), order_record(kPvcLast),
       matched_order_record(kPvcLast + 1, kFirstCommittedOrder,
                            simplematch::common::v2::SIDE_SELL),
       matched_order_record(kBrokerNext - 1, kSecondCommittedOrder,
                            simplematch::common::v2::SIDE_SELL),
       matched_order_record(kBrokerNext, kUncommittedOrder,
                            simplematch::common::v2::SIDE_SELL)});
  RecordingPublisher publisher;
  publisher.set_on_persisted([&consumer](const MatchingEventRecord& record) {
    consumer.record_publication(record.source_input_offset);
  });
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.calls(),
            (std::vector<std::string>{"assign", "offsets", "read:10:14:1024",
                                      "seek:14"}));
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_TRUE(publisher.records().empty());
  EXPECT_EQ(replay.baseline_metadata(),
            (PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kBrokerNext - 1}));

  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(
      consumer.calls(),
      (std::vector<std::string>{"assign", "offsets", "read:10:14:1024", "seek:14",
                                "poll", "publish:14", "commit:15"}));
  EXPECT_EQ(consumer.committed_offsets(),
            (std::vector<std::int64_t>{kFirstUncommittedNext}));
  ASSERT_EQ(publisher.records().size(), 1U);
  EXPECT_EQ(publisher.records().at(0).source_input_offset, kBrokerNext);
}

TEST(MatchingPartitionRuntimeDriverTest,
     StalePvcBaselineFailsClosedWhenCommittedSuffixIsMissing) {
  constexpr std::int64_t kOpenOffset = 10;
  constexpr std::int64_t kPvcLast = 11;
  constexpr std::int64_t kBrokerNext = 14;
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kPvcLast});
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = kOpenOffset,
                             .end_offset = kBrokerNext,
                             .committed_offset = kBrokerNext});
  consumer.set_retained_records(
      {open_record(kOpenOffset), order_record(kPvcLast)});
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(&store));
  EXPECT_EQ(replay.status().reason, "MATCHING_REPLAY_RETENTION_GAP");
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_TRUE(publisher.records().empty());
}

TEST(MatchingPartitionRuntimeDriverTest, NullBaselineStoreBypassesRecoveryIo) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(consumer.calls(), (std::vector<std::string>{"assign"}));
  EXPECT_TRUE(publisher.records().empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     LoadsBaselineAfterOffsetsEvenWhenCommitIsMissingOrNonpositive) {
  for (const auto committed :
       {std::optional<std::int64_t>{}, std::optional<std::int64_t>{0},
        std::optional<std::int64_t>{-1}}) {
    const ScopedRecoveryBaseline fixture;
    const PvcBaselineMetadataStore store(fixture.path().string());
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_committed_offset(committed);
    consumer.set_on_offsets([&fixture] {
      // The file does not exist before offsets(). Loading it afterwards fails.
      std::ofstream output(fixture.path());
      output << "not valid JSON";
      output.close();
      ASSERT_TRUE(output);
    });
    RecordingPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
    EXPECT_EQ(consumer.calls(),
              (std::vector<std::string>{"assign", "offsets"}));
    EXPECT_TRUE(publisher.records().empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest,
     RetainedReaderExceptionsEscapeStartupWithoutSeekOrPublication) {
  for (const bool has_baseline : {false, true}) {
    SCOPED_TRACE(has_baseline);
    const ScopedRecoveryBaseline fixture;
    const PvcBaselineMetadataStore store(fixture.path().string());
    if (has_baseline) {
      store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = kRecoveryOpenOffset,
                                           .committed_offset = kRecoveryFirstCommitOffset});
    }
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.fail_reads();
    RecordingPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
    EXPECT_EQ(consumer.calls(),
              (std::vector<std::string>{"assign", "offsets", "read:10:12:1024"}));
    EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
    EXPECT_TRUE(consumer.committed_offsets().empty());
    EXPECT_TRUE(publisher.records().empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest,
     SeekExceptionEscapesOnlyAfterRecoveryRestoresCommittedWatermark) {
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  const PartitionBaselineMetadata baseline{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = 10,
                                           .committed_offset = 11};
  store.save(baseline);
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_retained_records({open_record(kFixtureOpenBarrierOffset), order_record(kFixtureFirstOrderOffset)});
  consumer.fail_seeks();
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
  EXPECT_EQ(consumer.calls(),
            (std::vector<std::string>{"assign", "offsets", "read:10:12:1024",
                                      "seek:12"}));
  EXPECT_EQ(replay.baseline_metadata(), std::optional{baseline});
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 11);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_TRUE(consumer.committed_offsets().empty());
  EXPECT_TRUE(publisher.records().empty());
}

void build_seeded_command_log(std::vector<AssignedCommandRecord>& log) {
  constexpr auto kFirstSellSerial = 20;
  constexpr auto kSecondSellSerial = 22;
  constexpr auto kCancelOffset = 14;
  constexpr auto kCloseOffset = 15;
  auto two_fill_buy =
      matched_order_record(kSeededCrossingOffset, kSeededCrossingCommandIndex, simplematch::common::v2::SIDE_BUY);
  simplematch::matching::runtime::v1::MatchingCommand decoded;
  ASSERT_TRUE(decoded.ParseFromString(two_fill_buy.value));
  decoded.mutable_new_order()->set_quantity_shares(kSeededCrossingQuantityShares);
  two_fill_buy.value = decoded.SerializeAsString();

  auto missing_cancel = base_command(indexed_uuid(kMissingCancelCommandSerial));
  auto* cancel = missing_cancel.mutable_cancel_order();
  cancel->set_order_id(indexed_uuid(kMissingOrderSerial));
  cancel->set_account_id(indexed_uuid(kMissingAccountSerial));
  cancel->mutable_instrument()->set_venue_mic("XTAI");
  cancel->mutable_instrument()->set_symbol("2330");
  cancel->set_side(simplematch::common::v2::SIDE_SELL);
  auto close = base_command(indexed_uuid(kSeededCloseCommandSerial));
  close.mutable_close_barrier();

  log = {
      open_record(kFixtureOpenBarrierOffset),
      matched_order_record(kFixtureFirstOrderOffset, kFirstSellSerial,
                           simplematch::common::v2::SIDE_SELL),
      matched_order_record(kFixtureSecondOrderOffset, kSecondSellSerial,
                           simplematch::common::v2::SIDE_SELL),
      two_fill_buy,
      {.assignment = assignment(),
       .offset = kCancelOffset,
       .key = missing_cancel.header().command_id(),
       .value = missing_cancel.SerializeAsString()},
      {.assignment = assignment(),
       .offset = kCloseOffset,
       .key = close.header().command_id(),
       .value = close.SerializeAsString()}};
}

struct AckSchedule {
  std::uint32_t seed;
  std::size_t minimum_delay;
};

struct AckScheduleResult {
  std::vector<MatchingEventRecord> records;
  std::vector<std::int64_t> commits;
  std::uint64_t state_checksum{};
  std::size_t delayed_ack_steps{};
};

// Owns the schedule state, not the runtime. The test's independent safe
// next-offset table detects premature commits before all outputs are ACKed.
class ScheduledAcknowledgements {
 public:
  explicit ScheduledAcknowledgements(AckSchedule schedule)
      : scheduling_(schedule.seed), minimum_delay_(schedule.minimum_delay) {}

  void advance(AsyncRecordingPublisher& publisher) {
    if (records_.size() < publisher.submissions().size()) {
      if (ack_wait_ >= minimum_delay_ &&
          (scheduling_() % kAckScheduleDivisor == 0 ||
           ack_wait_ >= minimum_delay_ + kMaximumExtraAckWait)) {
        const auto& submission = publisher.submissions().at(records_.size());
        publisher.enqueue_completion(
            {.publication_id = submission.publication_id,
             .delivery = MatchingPublicationDelivery::kPersisted});
        records_.push_back(submission.record);
        ack_wait_ = 0;
      } else {
        ++ack_wait_;
        ++delayed_steps_;
      }
    }
    if (scheduling_() % kRetryScheduleDivisor == 0) {
      std::this_thread::yield();
    }
  }

  // False means the table cannot be indexed safely; an unsafe watermark is
  // reported nonfatally so the schedule can preserve its remaining evidence.
  [[nodiscard]] bool verify_commit_bound(const RecordingConsumer& consumer) const {
    constexpr std::array<std::int64_t, 5> maximum_safe_next_offsets{
        11, 12, 13, 13, 16};
    if (consumer.committed_offsets().empty()) {
      return true;
    }
    if (records_.size() > kMaximumExpectedAckedRecords) {
      ADD_FAILURE() << "Unexpected number of acknowledged outputs";
      return false;
    }
    EXPECT_LE(consumer.committed_offsets().back(),
              maximum_safe_next_offsets.at(records_.size()));
    return true;
  }

  [[nodiscard]] bool complete(const RecordingConsumer& consumer,
                              const AsyncRecordingPublisher& publisher,
                              const PartitionReplayCoordinator& coordinator) const {
    const auto status = coordinator.status();
    return consumer.pending_record_count() == 0 &&
           records_.size() == publisher.submissions().size() &&
           status.pending_input_count == 0 &&
           status.pending_publication_count == 0 &&
           !consumer.committed_offsets().empty() &&
           consumer.committed_offsets().back() == kExpectedFinalCommitOffset;
  }

  AckScheduleResult finish(const RecordingConsumer& consumer,
                           std::uint64_t state_checksum) {
    return {std::move(records_), consumer.committed_offsets(), state_checksum,
            delayed_steps_};
  }

 private:
  std::mt19937 scheduling_;
  std::size_t minimum_delay_;
  std::vector<MatchingEventRecord> records_;
  std::size_t ack_wait_{};
  std::size_t delayed_steps_{};
};

std::optional<AckScheduleResult> run_ack_schedule(
    const std::vector<AssignedCommandRecord>& log, AckSchedule schedule) {
  constexpr auto kAsyncScheduleMaximumSteps = 300;
  auto engine = core();
  const auto* engine_view = engine.get();
  PartitionReplayCoordinator replay(
      assignment(), identity(), ready_permit(), std::move(engine),
      kFixtureInputCapacity, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.enqueue_records(log);
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
  if (!driver.start()) {
    ADD_FAILURE() << "Matching runtime failed to start";
    return std::nullopt;
  }
  ScheduledAcknowledgements acknowledgements(schedule);
  for (std::size_t step = 0; step < kAsyncScheduleMaximumSteps; ++step) {
    acknowledgements.advance(publisher);
    const auto result = driver.run_once();
    if (!acknowledgements.verify_commit_bound(consumer)) {
      return std::nullopt;
    }
    if (result == MatchingPartitionDriverStep::kFailedClosed ||
        result == MatchingPartitionDriverStep::kOwnershipDenied) {
      ADD_FAILURE() << "Unexpected terminal Driver status at step " << step;
      return std::nullopt;
    }
    if (acknowledgements.complete(consumer, publisher, replay)) {
      if (driver.shutdown(std::chrono::seconds(kShutdownTimeoutSeconds))) {
        return acknowledgements.finish(
            consumer, engine_view->deterministic_state_checksum());
      }
      break;
    }
  }
  ADD_FAILURE() << "Runtime did not drain and commit the complete command log";
  return std::nullopt;
}

void expect_schedule_records(const AckScheduleResult& fast,
                             const AckScheduleResult& delayed) {
  ASSERT_EQ(fast.records.size(), 4U);
  ASSERT_EQ(fast.records.size(), delayed.records.size());
  constexpr std::array<std::int64_t, 4> expected_offsets{11, 12, 13, 13};
  constexpr std::array<std::int32_t, 4> expected_indices{0, 0, 0, 1};
  for (std::size_t index = 0; index < fast.records.size(); ++index) {
    SCOPED_TRACE(index);
    const auto& expected = fast.records.at(index);
    const auto& actual = delayed.records.at(index);
    EXPECT_EQ((std::tie(expected.source_input_offset, expected.output_index)),
              (std::tie(expected_offsets.at(index), expected_indices.at(index))));
    EXPECT_EQ((std::tie(expected.key, expected.value, expected.partition_id,
                        expected.source_input_offset, expected.output_index)),
              (std::tie(actual.key, actual.value, actual.partition_id,
                        actual.source_input_offset, actual.output_index)));
  }
  EXPECT_NE(fast.records.at(2).key, fast.records.at(3).key);
}

void expect_schedule_commits(const AckScheduleResult& result) {
  ASSERT_FALSE(result.commits.empty());
  EXPECT_TRUE(std::is_sorted(result.commits.begin(), result.commits.end()));
  EXPECT_EQ(result.commits.back(), 16);
}

TEST(MatchingPartitionRuntimeDriverTest,
     SameRawCommandLogProducesIdenticalEventsAcrossAsyncAckSchedules) {
  std::vector<AssignedCommandRecord> log;
  ASSERT_NO_FATAL_FAILURE(build_seeded_command_log(log));
  const auto fast = run_ack_schedule(log, {.seed = 0x20261124U, .minimum_delay = 0});
  const auto delayed = run_ack_schedule(log, {.seed = 0x20261125U, .minimum_delay = 10});
  ASSERT_TRUE(fast.has_value());
  ASSERT_TRUE(delayed.has_value());
  const auto& first = test_support::checked_optional(fast);
  const auto& second = test_support::checked_optional(delayed);
  EXPECT_GT(second.delayed_ack_steps, first.delayed_ack_steps);
  EXPECT_GE(second.delayed_ack_steps, 40U);
  ASSERT_NO_FATAL_FAILURE(expect_schedule_records(first, second));
  expect_schedule_commits(first);
  if (::testing::Test::HasFatalFailure()) {
    return;
  }
  expect_schedule_commits(second);
  if (::testing::Test::HasFatalFailure()) {
    return;
  }
  EXPECT_EQ(first.state_checksum, second.state_checksum);
}

} // namespace
} // namespace simplematch::matching
