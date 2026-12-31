#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "matching_test_support.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "simplematch/v1/common.pb.h"
#include "simplematch/v1/matching.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kExpectedCloseOutputCount = 2;
constexpr auto kMaximumContextTextCapacity = 64;
constexpr auto kMaximumSessionTextLength = 64;
constexpr auto kMaximumRoutingTextLength = 64;
constexpr int kHexDigitsPerByte = 2;
constexpr int kBitsPerNibble = 4;
constexpr int kNibbleMask = 0x0F;
constexpr int kFixturePartitionCount = 5;
constexpr int kSequenceOpenOffset = 40;
constexpr int kSequenceRestingOffset = 41;
constexpr int kSequenceTradeOffset = 42;
constexpr int kSequenceThirdOrderOffset = 43;
constexpr int kSequenceFourthOrderOffset = 44;
constexpr int kCancelSelectionDivisor = 3;
constexpr int kReplayFirstOffset = 40;
constexpr int kPauseSelectionDivisor = 3;
constexpr int kTwoRestingPerSide = 2;
constexpr int kSequenceCloseOffset = 45;
constexpr int kFirstReplayOrderId = 2;
constexpr int kReplayOrderIdStride = 2;

constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kFixtureRestingPerSide = 16;

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2";
constexpr std::string_view kRestedEventId =
    "0198a00100007000800000000000000100000000";
constexpr std::string_view kTradeEventId =
    "0198a00100007000800000000000000200000000";
constexpr std::string_view kCancelledEventId =
    "0198a00100007000800000000000000300000000";
constexpr std::string_view kExpiredEventId =
    "0198a00100007000800000000000000500000000";

std::string hex(std::string_view value) {
  constexpr std::string_view digits = "0123456789abcdef";
  std::string encoded;
  encoded.reserve(value.size() * kHexDigitsPerByte);
  for (const unsigned char character : value) {
    encoded.push_back(digits[character >> kBitsPerNibble]);
    encoded.push_back(digits[character & kNibbleMask]);
  }
  return encoded;
}

CoreUuid uuid(std::string_view value) {
  return test_support::checked_optional(CoreUuid::parse(value));
}

CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

MatchingCommandContext context() {
  return test_support::checked_optional(MatchingCommandContext::create(
      MatchingCommandContext::ArtifactIdentityView{kArtifactIdentity},
      MatchingCommandContext::TradingSessionIdView{"2026-08-11-regular"},
      MatchingCommandContext::RoutingAlgorithmVersionView{"stable-least-loaded-v1"}, 0));
}

CoreCommand new_order(
    std::string_view command_id,
    std::string_view order_id,
    CoreSide side) {
  return CoreCommand::new_order(
      context(),
      {.command_id = uuid(command_id),
       .order_id = uuid(order_id),
       .account_id = uuid("0198a001-0000-7000-8000-0000000000aa"),
       .instrument = instrument(),
       .side = side,
       .quantity = ShareQuantity(kFixtureQuantityShares),
       .limit_price = FixedPrice(kFixtureLimitPriceUnits),
       .order_type = CoreOrderType::kLimit,
       .time_in_force = CoreTimeInForce::kRod});
}

void expect_record(
    const MatchingEventRecord &record,
    std::string_view expected_event_id,
    simplematch::v1::matching::MatchingEventType expected_type) {
  EXPECT_EQ(hex(record.key), expected_event_id);
  EXPECT_EQ(record.partition_id, 0);

  simplematch::v1::matching::MatchingEvent parsed;
  ASSERT_TRUE(parsed.ParseFromString(record.value));
  EXPECT_EQ(hex(parsed.event_id()), expected_event_id);
  EXPECT_EQ(parsed.event_type(), expected_type);
}

TEST(MatchingEventEncoderTest, PublishesPinnedOrderRestedRecord) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(
      core.process(new_order(
          "0198a001-0000-7000-8000-000000000001",
          "0198a001-0000-7000-8000-000000000011",
          CoreSide::kSell)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);

  const auto encoded = MatchingEventEncoder::encode(context(), 41, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      kRestedEventId,
      simplematch::v1::matching::MATCHING_EVENT_TYPE_ORDER_RESTED);
}

TEST(MatchingEventEncoderTest, RejectsOutOfBoundsContextTextLengths) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000001",
                                   "0198a001-0000-7000-8000-000000000011",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);
  const CoreEvent event = core.events().front();

  auto oversized_session = context();
  oversized_session.trading_session_id.length =
      oversized_session.trading_session_id.bytes.size() + 1;
  EXPECT_FALSE(MatchingEventEncoder::encode(oversized_session, 41, event).has_value());

  auto oversized_routing = context();
  oversized_routing.routing_algorithm_version.length =
      oversized_routing.routing_algorithm_version.bytes.size() + 1;
  EXPECT_FALSE(MatchingEventEncoder::encode(oversized_routing, 41, event).has_value());

  auto oversized_artifact = context();
  oversized_artifact.artifact_identity.length =
      std::numeric_limits<std::size_t>::max();
  EXPECT_FALSE(MatchingEventEncoder::encode(oversized_artifact, 41, event).has_value());
}

TEST(MatchingEventEncoderTest, RejectsOutOfBoundsEventInstrumentSymbolLength) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000001",
                                   "0198a001-0000-7000-8000-000000000011",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);
  CoreEvent malformed = core.events().front();
  malformed.instrument.symbol_length =
      static_cast<std::uint8_t>(malformed.instrument.symbol.size() + 1);
  EXPECT_FALSE(
      MatchingEventEncoder::encode(context(), 41, malformed).has_value());

  malformed.instrument.symbol_length = 0;
  EXPECT_FALSE(
      MatchingEventEncoder::encode(context(), 41, malformed).has_value());
}

TEST(MatchingEventEncoderTest, AcceptsMaximumLengthContextText) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000001",
                                   "0198a001-0000-7000-8000-000000000011",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);
  auto maximum_context = context();
  maximum_context.trading_session_id =
      test_support::checked_optional(FixedText<kMaximumContextTextCapacity>::create(std::string(kMaximumSessionTextLength, 's')));
  maximum_context.routing_algorithm_version =
      test_support::checked_optional(FixedText<kMaximumContextTextCapacity>::create(std::string(kMaximumRoutingTextLength, 'r')));
  EXPECT_TRUE(MatchingEventEncoder::encode(maximum_context, 41, core.events().front())
                  .has_value());
}

TEST(MatchingEventEncoderTest, PublishesPinnedCompleteTradeRecord) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(
      core.process(new_order(
          "0198a001-0000-7000-8000-000000000001",
          "0198a001-0000-7000-8000-000000000011",
          CoreSide::kSell)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      core.process(new_order(
          "0198a001-0000-7000-8000-000000000002",
          "0198a001-0000-7000-8000-000000000012",
          CoreSide::kBuy)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);

  const auto encoded = MatchingEventEncoder::encode(context(), 42, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      kTradeEventId,
      simplematch::v1::matching::MATCHING_EVENT_TYPE_TRADE_EXECUTED);
  simplematch::v1::matching::MatchingEvent parsed;
  ASSERT_TRUE(parsed.ParseFromString(test_support::checked_optional(encoded).value));
  EXPECT_EQ(parsed.trade_executed().aggressor_side(), simplematch::v1::SIDE_BUY);
  EXPECT_EQ(parsed.trade_executed().quantity_shares(), 100);
  EXPECT_EQ(parsed.trade_executed().price_units(), 1'000'000);
  EXPECT_EQ(parsed.trade_executed().maker().resulting_state(),
            simplematch::v1::matching::TRADE_LEG_STATE_FILLED);
  EXPECT_EQ(parsed.trade_executed().taker().resulting_state(),
            simplematch::v1::matching::TRADE_LEG_STATE_FILLED);
}

TEST(MatchingEventEncoderTest, PublishesPinnedOrderCancelledRecord) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  const auto resting = new_order(
      "0198a001-0000-7000-8000-000000000001",
      "0198a001-0000-7000-8000-000000000011",
      CoreSide::kSell);
  ASSERT_EQ(core.process(resting), MatchingProcessResult::kApplied);
  ASSERT_EQ(
      core.process(CoreCommand::cancel(
          context(),
          {.command_id = uuid("0198a001-0000-7000-8000-000000000003"),
           .order_id = resting.new_order().order_id,
           .account_id = resting.new_order().account_id,
           .instrument = instrument(),
           .side = CoreSide::kSell})),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);

  const auto encoded = MatchingEventEncoder::encode(context(), 43, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      kCancelledEventId,
      simplematch::v1::matching::MATCHING_EVENT_TYPE_ORDER_CANCELLED);
}

TEST(MatchingEventEncoderTest, PublishesPinnedOrderExpiredRecord) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(
      core.process(new_order(
          "0198a001-0000-7000-8000-000000000004",
          "0198a001-0000-7000-8000-000000000014",
          CoreSide::kBuy)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      core.process(CoreCommand::close(
          context(), uuid("0198a001-0000-7000-8000-000000000005"))),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);

  const auto encoded = MatchingEventEncoder::encode(context(), 45, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      kExpiredEventId,
      simplematch::v1::matching::MATCHING_EVENT_TYPE_ORDER_EXPIRED);
}

std::vector<MatchingEventRecord> publish_command_sequence() {
  constexpr std::int64_t kFixedTradeTimestampMs = 1'786'410'000'123LL;
  std::int64_t fixed_time = kFixedTradeTimestampMs;
  const ExecutionClock fixed_clock{
      .read = [](void* state) noexcept {
        return *static_cast<const std::int64_t*>(state);
      },
      .context = &fixed_time};
  DeterministicMatchingCore core(
      {instrument()}, kFixtureRestingPerSide, 0,
      MatchingTopologyProfile::kFivePartitions, fixed_clock);
  std::vector<MatchingEventRecord> records;
  const auto publish = [&](const CoreCommand &command, std::int64_t input_offset,
                           std::size_t expected_output_count) {
    EXPECT_EQ(core.process(command), MatchingProcessResult::kApplied);
    EXPECT_EQ(core.events().size(), expected_output_count);
    for (const CoreEvent &event : core.events()) {
      const auto encoded = MatchingEventEncoder::encode(command.context, input_offset, event);
      EXPECT_TRUE(encoded.has_value());
      if (encoded.has_value()) {
        records.push_back(*encoded);
      }
    }
  };
  publish(CoreCommand::open(context(), uuid("0198a001-0000-7000-8000-000000000010"), kFixturePartitionCount),
          kSequenceOpenOffset, 0);
  publish(
      new_order(
          "0198a001-0000-7000-8000-000000000001",
          "0198a001-0000-7000-8000-000000000011",
          CoreSide::kSell),
      kSequenceRestingOffset, 1);
  publish(
      new_order(
          "0198a001-0000-7000-8000-000000000002",
          "0198a001-0000-7000-8000-000000000012",
          CoreSide::kBuy),
      kSequenceTradeOffset, 1);
  publish(new_order("0198a001-0000-7000-8000-000000000003",
                    "0198a001-0000-7000-8000-000000000013", CoreSide::kSell),
          kSequenceThirdOrderOffset, 1);
  publish(new_order("0198a001-0000-7000-8000-000000000004",
                    "0198a001-0000-7000-8000-000000000014", CoreSide::kSell),
          kSequenceFourthOrderOffset, 1);
  publish(CoreCommand::close(context(), uuid("0198a001-0000-7000-8000-000000000005")),
          kSequenceCloseOffset, kExpectedCloseOutputCount);
  return records;
}

TEST(MatchingEventEncoderTest, ReplayProducesTheSameKafkaRecordsByteForByte) {
  const auto first = publish_command_sequence();
  const auto replay = publish_command_sequence();

  ASSERT_EQ(first.size(), 6U);
  ASSERT_EQ(first.size(), replay.size());
  EXPECT_EQ(first[4].source_input_offset, 45);
  EXPECT_EQ(first[5].source_input_offset, 45);
  EXPECT_EQ(first[4].output_index, 0);
  EXPECT_EQ(first[5].output_index, 1);
  EXPECT_NE(first[4].key, first[5].key);
  for (std::size_t index = 0; index < first.size(); ++index) {
    EXPECT_EQ(first[index].key, replay[index].key);
    EXPECT_EQ(first[index].partition_id, replay[index].partition_id);
    EXPECT_EQ(first[index].source_input_offset, replay[index].source_input_offset);
    EXPECT_EQ(first[index].output_index, replay[index].output_index);
    EXPECT_EQ(first[index].value, replay[index].value);
  }
}

constexpr std::uint32_t kSeededReplaySeed = 0x20261124U;

std::vector<CoreCommand> seeded_replay_commands(const CoreInstrument& other) {
  constexpr auto kCloseCommandIdSuffix = 130;
  constexpr auto kTimeInForceChoices = 3;
  constexpr auto kQuantityChoices = 200;
  constexpr auto kBasePrice = 990'000;
  constexpr auto kPriceTick = 10'000;
  constexpr auto kPriceChoices = 3;
  std::mt19937 workload(kSeededReplaySeed);
  const auto identifier = [](std::uint8_t index) {
    auto id = uuid("0198a001-0000-7000-8000-000000000000");
    id.bytes.back() = index;
    return id;
  };
  const auto account = uuid("0198a001-0000-7000-8000-0000000000aa");
  std::vector<CoreCommand> commands;
  commands.push_back(CoreCommand::open(context(), identifier(1), kFixturePartitionCount));
  for (std::uint8_t index = kFirstReplayOrderId; index < kCloseCommandIdSuffix; index += kReplayOrderIdStride) {
    const auto book = workload() % 2 == 0 ? instrument() : other;
    const auto side = workload() % 2 == 0 ? CoreSide::kBuy : CoreSide::kSell;
    const auto tif = workload() % kTimeInForceChoices;
    const auto immediate_tif = tif == 1 ? CoreTimeInForce::kIoc : CoreTimeInForce::kFok;
    const ShareQuantity quantity(1 +
                                 static_cast<std::int64_t>(workload() % kQuantityChoices));
    const FixedPrice price(
        kBasePrice + (kPriceTick * static_cast<std::int64_t>(workload() % kPriceChoices)));
    commands.push_back(CoreCommand::new_order(
        context(),
        {.command_id = identifier(index),
         .order_id = identifier(index),
         .account_id = account,
         .instrument = book,
         .side = side,
         .quantity = quantity,
         .limit_price = price,
         .order_type = CoreOrderType::kLimit,
         .time_in_force = tif == 0 ? CoreTimeInForce::kRod : immediate_tif}));
    if (workload() % kCancelSelectionDivisor == 0) {
      commands.push_back(CoreCommand::cancel(
          context(),
          {.command_id = identifier(static_cast<std::uint8_t>(index + 1)),
           .order_id = identifier(index),
           .account_id = account,
           .instrument = book,
           .side = side}));
    }
  }
  commands.push_back(
      CoreCommand::close(context(), identifier(kCloseCommandIdSuffix)));
  return commands;
}

struct ReplayStreams {
  DeterministicMatchingCore first;
  DeterministicMatchingCore replay;
};

void expect_replay_outputs(const CoreCommand& command, std::int64_t offset,
                           const ReplayStreams& streams,
                           std::size_t& event_count) {
  const auto& [first, replay] = streams;
  ASSERT_EQ(first.events().size(), replay.events().size());
  for (std::size_t index = 0; index < first.events().size(); ++index) {
    SCOPED_TRACE(index);
    const auto expected = MatchingEventEncoder::encode(command.context, offset, first.events()[index]);
    const auto actual = MatchingEventEncoder::encode(command.context, offset, replay.events()[index]);
    ASSERT_TRUE(expected.has_value());
    ASSERT_TRUE(actual.has_value());
    const auto& lhs = test_support::checked_optional(expected);
    const auto& rhs = test_support::checked_optional(actual);
    EXPECT_EQ((std::tie(lhs.key, lhs.value, lhs.partition_id,
                        lhs.source_input_offset, lhs.output_index)),
              (std::tie(rhs.key, rhs.value, rhs.partition_id,
                        rhs.source_input_offset, rhs.output_index)));
    ++event_count;
  }
}

TEST(MatchingEventEncoderTest, ReplayMatchesEveryCommandAcrossSeededPauses) {
  constexpr auto kReplayRestingPerSide = 64;
  constexpr auto kReplayPauseMicroseconds = 50;
  constexpr std::int64_t kFixedTradeTimestampMs = 1'786'410'000'123LL;
  std::int64_t fixed_time = kFixedTradeTimestampMs;
  const ExecutionClock fixed_clock{
      .read = [](void* state) noexcept { return *static_cast<const std::int64_t*>(state); },
      .context = &fixed_time};
  std::mt19937 pauses(kSeededReplaySeed + 1U);
  const auto other = test_support::checked_optional(CoreInstrument::create("XTAI", "2317"));
  const auto commands = seeded_replay_commands(other);
  ReplayStreams streams{
      .first = DeterministicMatchingCore({instrument(), other}, kReplayRestingPerSide, 0,
                                         MatchingTopologyProfile::kFivePartitions, fixed_clock),
      .replay = DeterministicMatchingCore({instrument(), other}, kReplayRestingPerSide, 0,
                                          MatchingTopologyProfile::kFivePartitions, fixed_clock)};
  auto& first = streams.first;
  auto& replay = streams.replay;
  std::size_t pause_count = 0;
  std::size_t event_count = 0;
  std::int64_t offset = kReplayFirstOffset;
  for (const auto& command : commands) {
    SCOPED_TRACE(offset);
    ASSERT_EQ(first.process(command), MatchingProcessResult::kApplied);
    if (pauses() % kPauseSelectionDivisor == 0) {
      std::this_thread::sleep_for(
          std::chrono::microseconds(kReplayPauseMicroseconds));
      ++pause_count;
    }
    ASSERT_EQ(replay.process(command), MatchingProcessResult::kApplied);
    expect_replay_outputs(command, offset, streams, event_count);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    EXPECT_EQ(first.deterministic_state_checksum(),
              replay.deterministic_state_checksum());
    ++offset;
  }
  EXPECT_GT(pause_count, 0U);
  EXPECT_GT(event_count, 0U);
  EXPECT_EQ(first.resting_order_count(instrument()), 0U);
  EXPECT_EQ(first.resting_order_count(other), 0U);
}

TEST(MatchingEventEncoderTest, CapturesActualPerTradeTimestampAndRefusesMissingOrNegativeTime) {
  struct SequenceClock {
    std::vector<std::int64_t> ticks;
    std::size_t index{};

    static std::int64_t next(void* state) noexcept {
      auto* self = static_cast<SequenceClock*>(state);
      const std::int64_t value = self->ticks.at(self->index);
      if (self->index + 1U < self->ticks.size()) {
        ++self->index;
      }
      return value;
    }
  };

  constexpr std::int64_t kFirstTradeMs = 1'786'410'000'100LL;
  constexpr std::int64_t kSecondTradeMs = 1'786'410'000'105LL;
  SequenceClock sequence{.ticks = {kFirstTradeMs, kSecondTradeMs}};
  DeterministicMatchingCore core(
      {instrument()}, kFixtureRestingPerSide, 0, MatchingTopologyProfile::kFivePartitions,
      ExecutionClock{.read = &SequenceClock::next, .context = &sequence});

  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000001",
                                   "0198a001-0000-7000-8000-000000000011",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000002",
                                   "0198a001-0000-7000-8000-000000000012",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  const auto sweep = CoreCommand::new_order(
      context(),
      {.command_id = uuid("0198a001-0000-7000-8000-000000000003"),
       .order_id = uuid("0198a001-0000-7000-8000-000000000013"),
       .account_id = uuid("0198a001-0000-7000-8000-0000000000bb"),
       .instrument = instrument(),
       .side = CoreSide::kBuy,
       .quantity = ShareQuantity(static_cast<std::int64_t>(kFixtureQuantityShares) * 2),
       .limit_price = FixedPrice(kFixtureLimitPriceUnits),
       .order_type = CoreOrderType::kLimit,
       .time_in_force = CoreTimeInForce::kRod});
  ASSERT_EQ(core.process(sweep), MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 2U);

  const auto first_encoded = MatchingEventEncoder::encode(context(), 42, core.events()[0]);
  const auto second_encoded = MatchingEventEncoder::encode(context(), 42, core.events()[1]);
  ASSERT_TRUE(first_encoded.has_value());
  ASSERT_TRUE(second_encoded.has_value());

  simplematch::v1::matching::MatchingEvent first_wire;
  simplematch::v1::matching::MatchingEvent second_wire;
  ASSERT_TRUE(first_wire.ParseFromString(test_support::checked_optional(first_encoded).value));
  ASSERT_TRUE(second_wire.ParseFromString(test_support::checked_optional(second_encoded).value));
  EXPECT_TRUE(first_wire.trade_executed().has_executed_at_unix_ms());
  EXPECT_EQ(first_wire.trade_executed().executed_at_unix_ms(), kFirstTradeMs);
  EXPECT_TRUE(second_wire.trade_executed().has_executed_at_unix_ms());
  EXPECT_EQ(second_wire.trade_executed().executed_at_unix_ms(), kSecondTradeMs);

  CoreEvent missing_time = core.events()[0];
  missing_time.executed_at_unix_ms.reset();
  EXPECT_FALSE(MatchingEventEncoder::encode(context(), 42, missing_time).has_value());

  CoreEvent negative_time = core.events()[0];
  negative_time.executed_at_unix_ms = -1;
  EXPECT_FALSE(MatchingEventEncoder::encode(context(), 42, negative_time).has_value());

  CoreEvent epoch_zero = core.events()[0];
  epoch_zero.executed_at_unix_ms = 0;
  const auto encoded_zero = MatchingEventEncoder::encode(context(), 42, epoch_zero);
  ASSERT_TRUE(encoded_zero.has_value());
  simplematch::v1::matching::MatchingEvent zero_wire;
  ASSERT_TRUE(zero_wire.ParseFromString(test_support::checked_optional(encoded_zero).value));
  EXPECT_TRUE(zero_wire.trade_executed().has_executed_at_unix_ms());
  EXPECT_EQ(zero_wire.trade_executed().executed_at_unix_ms(), 0);
}

TEST(MatchingEventEncoderTest, RestingCapacityIsAnExternalReplayInput) {
  DeterministicMatchingCore smaller({instrument()}, 1, 0);
  DeterministicMatchingCore larger({instrument()}, kTwoRestingPerSide, 0);
  const auto first =
      new_order("0198a001-0000-7000-8000-000000000001",
                "0198a001-0000-7000-8000-000000000011", CoreSide::kBuy);
  const auto second =
      new_order("0198a001-0000-7000-8000-000000000002",
                "0198a001-0000-7000-8000-000000000012", CoreSide::kBuy);
  ASSERT_EQ(smaller.process(first), MatchingProcessResult::kApplied);
  ASSERT_EQ(larger.process(first), MatchingProcessResult::kApplied);
  ASSERT_EQ(smaller.process(second), MatchingProcessResult::kOrderBookFull);
  ASSERT_EQ(larger.process(second), MatchingProcessResult::kApplied);
  EXPECT_TRUE(smaller.events().empty());
  ASSERT_EQ(larger.events().size(), 1U);
  EXPECT_TRUE(MatchingEventEncoder::encode(context(), 42, larger.events().front())
                  .has_value());
  EXPECT_EQ(smaller.resting_order_count(instrument()), 1U);
  EXPECT_EQ(larger.resting_order_count(instrument()), 2U);
}

TEST(MatchingEventEncoderTest,
     AssignedInstrumentOrderDeterminesCloseOutputOrder) {
  const auto other = test_support::checked_optional(CoreInstrument::create("XTAI", "2317"));
  DeterministicMatchingCore first({instrument(), other}, kTwoRestingPerSide, 0);
  DeterministicMatchingCore reversed({other, instrument()}, kTwoRestingPerSide, 0);
  const auto one =
      new_order("0198a001-0000-7000-8000-000000000001",
                "0198a001-0000-7000-8000-000000000011", CoreSide::kBuy);
  auto two = new_order("0198a001-0000-7000-8000-000000000002",
                       "0198a001-0000-7000-8000-000000000012", CoreSide::kBuy);
  two.new_order_payload.instrument = other;
  const auto close = CoreCommand::close(
      context(), uuid("0198a001-0000-7000-8000-000000000003"));
  for (const auto& command : {one, two, close}) {
    ASSERT_EQ(first.process(command), MatchingProcessResult::kApplied);
    ASSERT_EQ(reversed.process(command), MatchingProcessResult::kApplied);
  }
  ASSERT_EQ(first.events().size(), 2U);
  ASSERT_EQ(reversed.events().size(), 2U);
  EXPECT_EQ(first.events()[0].instrument, instrument());
  EXPECT_EQ(reversed.events()[0].instrument, other);
  const auto original = MatchingEventEncoder::encode(context(), 43, first.events()[0]);
  const auto changed = MatchingEventEncoder::encode(context(), 43, reversed.events()[0]);
  ASSERT_TRUE(original.has_value());
  ASSERT_TRUE(changed.has_value());
  EXPECT_EQ(test_support::checked_optional(original).key, test_support::checked_optional(changed).key);
  EXPECT_NE(test_support::checked_optional(original).value, test_support::checked_optional(changed).value);
}

}  // namespace
}  // namespace simplematch::matching
