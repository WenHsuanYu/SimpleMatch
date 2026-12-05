#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "matching_test_support.hpp"

#include <gtest/gtest.h>

#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kExpectedCloseOutputCount = 2;
constexpr auto kMaximumContextTextCapacity = 64;
constexpr auto kMaximumSessionTextLength = 64;
constexpr auto kMaximumRoutingTextLength = 64;
constexpr int kDecimalDigitCount = 10;
constexpr int kHexDigitsPerByte = 2;
constexpr int kBitsPerNibble = 4;
constexpr int kNibbleMask = 0x0F;
constexpr int kFixturePartitionCount = 15;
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
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kRestedEventId =
    "2c7124e857ca6895c0d58a18341233768def54a5d9f24bbd0f7e7b08e8bb4873";
constexpr std::string_view kTradeEventId =
    "436c95c15c97744324aaaf0cfd6cd27b371839e944df9ae40ebab37a207cbb6f";
constexpr std::string_view kTradeId =
    "033ec379a4a4f1b3b6e5826b4a31731304662b0647e412e59b4abe21afc3241b";
constexpr std::string_view kCancelledEventId =
    "ff5b587caaa9a87bafcb1b293d4e63c27a74442f719b35125fef840c36acae30";
constexpr std::string_view kExpiredEventId =
    "2baddf37ff38053a0d4b69a5359e152e9e83e4c3ac531f7d705d21de286b2a04";

int hex_value(char character) {
  if (character >= '0' && character <= '9') {
    return character - '0';
  }
  if (character >= 'a' && character <= 'f') {
    return character - 'a' + kDecimalDigitCount;
  }
  return -1;
}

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

std::string fixture_hex(std::string_view name) {
  std::ifstream fixture(std::string(SIMPLEMATCH_TEST_FIXTURE_DIR) + "/" + std::string(name));
  std::string encoded{std::istreambuf_iterator<char>(fixture), {}};
  std::erase_if(encoded, [](unsigned char character) {
    return std::isspace(character) != 0;
  });
  return encoded;
}

std::string decode_hex(std::string_view encoded) {
  std::string decoded;
  for (std::size_t index = 0; index < encoded.size(); ++index) {
    const int high = hex_value(encoded[index]);
    if (high < 0 || ++index >= encoded.size()) {
      return {};
    }
    const int low = hex_value(encoded[index]);
    if (low < 0) {
      return {};
    }
    decoded.push_back(static_cast<char>((high << kBitsPerNibble) | low));
  }
  return decoded;
}

CoreUuid uuid(std::string_view value) {
  return test_support::checked_optional(CoreUuid::parse(value));
}

CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

MatchingCommandContext context() {
  return test_support::checked_optional(MatchingCommandContext::create(
             kArtifactIdentity, "2026-08-11-regular", "stable-least-loaded-v1", 0));
}

CoreCommand new_order(
    std::string_view command_id,
    std::string_view order_id,
    CoreSide side) {
  return CoreCommand::new_order(context(), uuid(command_id), uuid(order_id),
                                uuid("0198a001-0000-7000-8000-0000000000aa"),
                                instrument(), side,
                                ShareQuantity(kFixtureQuantityShares),
                                FixedPrice(kFixtureLimitPriceUnits),
                                CoreOrderType::kLimit, CoreTimeInForce::kRod);
}

void expect_record(
    const MatchingEventRecord &record,
    std::string_view fixture_name,
    std::string_view expected_event_id,
    simplematch::matching::runtime::v1::MatchingEventType expected_type) {
  EXPECT_EQ(hex(record.key), expected_event_id);
  EXPECT_EQ(record.partition_id, 0);
  EXPECT_EQ(hex(record.value), fixture_hex(fixture_name));

  simplematch::matching::runtime::v1::MatchingEvent parsed;
  ASSERT_TRUE(parsed.ParseFromString(decode_hex(fixture_hex(fixture_name))));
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

  const auto encoded = MatchingEventEncoder().encode(context(), 41, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      "cpp-matching-order-rested-v1.hex",
      kRestedEventId,
      simplematch::matching::runtime::v1::MATCHING_EVENT_TYPE_ORDER_RESTED);
}

TEST(MatchingEventEncoderTest, RejectsOutOfBoundsContextTextLengths) {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  ASSERT_EQ(core.process(new_order("0198a001-0000-7000-8000-000000000001",
                                   "0198a001-0000-7000-8000-000000000011",
                                   CoreSide::kSell)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);
  const CoreEvent event = core.events().front();
  MatchingEventEncoder const encoder;

  auto oversized_session = context();
  oversized_session.trading_session_id.length =
      oversized_session.trading_session_id.bytes.size() + 1;
  EXPECT_FALSE(encoder.encode(oversized_session, 41, event).has_value());

  auto oversized_routing = context();
  oversized_routing.routing_algorithm_version.length =
      oversized_routing.routing_algorithm_version.bytes.size() + 1;
  EXPECT_FALSE(encoder.encode(oversized_routing, 41, event).has_value());

  auto oversized_artifact = context();
  oversized_artifact.artifact_identity.length =
      std::numeric_limits<std::size_t>::max();
  EXPECT_FALSE(encoder.encode(oversized_artifact, 41, event).has_value());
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
      MatchingEventEncoder().encode(context(), 41, malformed).has_value());

  malformed.instrument.symbol_length = 0;
  EXPECT_FALSE(
      MatchingEventEncoder().encode(context(), 41, malformed).has_value());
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
  EXPECT_TRUE(MatchingEventEncoder()
                  .encode(maximum_context, 41, core.events().front())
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

  const auto encoded = MatchingEventEncoder().encode(context(), 42, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      "cpp-matching-trade-executed-v1.hex",
      kTradeEventId,
      simplematch::matching::runtime::v1::MATCHING_EVENT_TYPE_TRADE_EXECUTED);
  simplematch::matching::runtime::v1::MatchingEvent parsed;
  ASSERT_TRUE(parsed.ParseFromString(test_support::checked_optional(encoded).value));
  EXPECT_EQ(hex(parsed.trade_executed().trade_id()), kTradeId);
  EXPECT_EQ(parsed.trade_executed().match_index(), 0);
  EXPECT_EQ(parsed.trade_executed().aggressor_side(), simplematch::common::v2::SIDE_BUY);
  EXPECT_EQ(parsed.trade_executed().quantity_shares(), 100);
  EXPECT_EQ(parsed.trade_executed().price_units(), 1'000'000);
  EXPECT_EQ(parsed.trade_executed().maker().resulting_state(),
            simplematch::matching::runtime::v1::TRADE_LEG_STATE_FILLED);
  EXPECT_EQ(parsed.trade_executed().taker().resulting_state(),
            simplematch::matching::runtime::v1::TRADE_LEG_STATE_FILLED);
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
          uuid("0198a001-0000-7000-8000-000000000003"),
          resting.new_order().order_id,
          resting.new_order().account_id,
          instrument(),
          CoreSide::kSell)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(core.events().size(), 1U);

  const auto encoded = MatchingEventEncoder().encode(context(), 43, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      "cpp-matching-order-cancelled-v1.hex",
      kCancelledEventId,
      simplematch::matching::runtime::v1::MATCHING_EVENT_TYPE_ORDER_CANCELLED);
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

  const auto encoded = MatchingEventEncoder().encode(context(), 45, core.events().front());

  ASSERT_TRUE(encoded.has_value());
  expect_record(
      test_support::checked_optional(encoded),
      "cpp-matching-order-expired-v1.hex",
      kExpiredEventId,
      simplematch::matching::runtime::v1::MATCHING_EVENT_TYPE_ORDER_EXPIRED);
}

std::vector<MatchingEventRecord> publish_command_sequence() {
  DeterministicMatchingCore core({instrument()}, kFixtureRestingPerSide, 0);
  MatchingEventEncoder encoder;
  std::vector<MatchingEventRecord> records;
  const auto publish = [&](const CoreCommand &command, std::int64_t input_offset,
                           std::size_t expected_output_count) {
    EXPECT_EQ(core.process(command), MatchingProcessResult::kApplied);
    EXPECT_EQ(core.events().size(), expected_output_count);
    for (const CoreEvent &event : core.events()) {
      const auto encoded = encoder.encode(command.context, input_offset, event);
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
        context(), identifier(index), identifier(index), account, book, side,
        quantity, price, CoreOrderType::kLimit,
        tif == 0 ? CoreTimeInForce::kRod : immediate_tif));
    if (workload() % kCancelSelectionDivisor == 0) {
      commands.push_back(CoreCommand::cancel(
          context(), identifier(static_cast<std::uint8_t>(index + 1)),
          identifier(index), account, book, side));
    }
  }
  commands.push_back(
      CoreCommand::close(context(), identifier(kCloseCommandIdSuffix)));
  return commands;
}

struct ReplayStream {
  DeterministicMatchingCore core;
  MatchingEventEncoder encoder;
};

struct ReplayStreams {
  ReplayStream first;
  ReplayStream replay;
};

void expect_replay_outputs(const CoreCommand& command, std::int64_t offset,
                           const ReplayStreams& streams,
                           std::size_t& event_count) {
  const auto& [first, replay] = streams;
  ASSERT_EQ(first.core.events().size(), replay.core.events().size());
  for (std::size_t index = 0; index < first.core.events().size(); ++index) {
    SCOPED_TRACE(index);
    const auto expected = first.encoder.encode(command.context, offset, first.core.events()[index]);
    const auto actual = replay.encoder.encode(command.context, offset, replay.core.events()[index]);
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
  std::mt19937 pauses(kSeededReplaySeed + 1U);
  const auto other = test_support::checked_optional(CoreInstrument::create("XTAI", "2317"));
  const auto commands = seeded_replay_commands(other);
  ReplayStreams streams{
      .first = {DeterministicMatchingCore({instrument(), other}, kReplayRestingPerSide, 0), {}},
      .replay = {DeterministicMatchingCore({instrument(), other}, kReplayRestingPerSide, 0), {}}};
  auto& first = streams.first.core;
  auto& replay = streams.replay.core;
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
  EXPECT_TRUE(MatchingEventEncoder()
                  .encode(context(), 42, larger.events().front())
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
  const MatchingEventEncoder encoder;
  const auto original = encoder.encode(context(), 43, first.events()[0]);
  const auto changed = encoder.encode(context(), 43, reversed.events()[0]);
  ASSERT_TRUE(original.has_value());
  ASSERT_TRUE(changed.has_value());
  EXPECT_EQ(test_support::checked_optional(original).key, test_support::checked_optional(changed).key);
  EXPECT_NE(test_support::checked_optional(original).value, test_support::checked_optional(changed).value);
}

}  // namespace
}  // namespace simplematch::matching
