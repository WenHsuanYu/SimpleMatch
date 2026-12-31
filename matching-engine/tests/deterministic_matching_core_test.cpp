#include "simplematch/matching/core/deterministic_matching_core.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "matching_test_support.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kCloseBarrierRestingPerSide = 2;

constexpr auto kFixtureRestingCapacity = 16;
constexpr auto kFixtureOrderShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr std::int64_t kFixedTradeTimestampMs = 1'786'410'000'123LL;

using test_support::context;
using test_support::instrument;
using test_support::uuid;

CoreCommand new_order(
    std::string_view command_id,
    std::string_view order_id,
    CoreSide side,
    std::int64_t quantity,
    std::int64_t price,
    CoreTimeInForce tif = CoreTimeInForce::kRod,
    CoreOrderType order_type = CoreOrderType::kLimit) {
  return CoreCommand::new_order(
      context(),
      {.command_id = uuid(command_id),
       .order_id = uuid(order_id),
       .account_id = uuid("0198a001-0000-7000-8000-0000000000aa"),
       .instrument = instrument(),
       .side = side,
       .quantity = ShareQuantity(quantity),
       .limit_price = FixedPrice(price),
       .order_type = order_type,
       .time_in_force = tif});
}

DeterministicMatchingCore core() {
  constexpr ExecutionClock kFixedClock{
      .read = [](void*) noexcept { return kFixedTradeTimestampMs; },
      .context = nullptr};
  return DeterministicMatchingCore(
      {instrument()}, kFixtureRestingCapacity, 0,
      MatchingTopologyProfile::kFivePartitions, kFixedClock);
}

TEST(DeterministicMatchingCoreTest,
     RejectsAssignedInstrumentWithOutOfBoundsSymbolLength) {
  auto malformed = instrument();
  malformed.symbol_length =
      static_cast<std::uint8_t>(malformed.symbol.size() + 1);
  EXPECT_THROW((DeterministicMatchingCore({malformed}, 1, 0)),
               std::invalid_argument);

  malformed.symbol_length = std::numeric_limits<std::uint8_t>::max();
  EXPECT_THROW((DeterministicMatchingCore({malformed}, 1, 0)),
               std::invalid_argument);

  malformed.symbol_length = 0;
  EXPECT_THROW((DeterministicMatchingCore({malformed}, 1, 0)),
               std::invalid_argument);
}

TEST(DeterministicMatchingCoreTest,
     AcceptsAssignedInstrumentAtMaximumSymbolLength) {
  const auto maximum_symbol = CoreInstrument::create("XTAI", "ABCDEFGHIJKL");
  ASSERT_TRUE(maximum_symbol.has_value());
  DeterministicMatchingCore engine({test_support::checked_optional(maximum_symbol)}, 1, 0);
  auto order = new_order("0198a001-0000-7000-8000-000000000001",
                         "0198a001-0000-7000-8000-000000000011", CoreSide::kBuy,
                         kFixtureOrderShares, kFixtureLimitPriceUnits);
  order.new_order_payload.instrument = test_support::checked_optional(maximum_symbol);
  ASSERT_EQ(engine.process(order), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 1U);
  EXPECT_EQ(engine.events().front().instrument, test_support::checked_optional(maximum_symbol));
  EXPECT_EQ(engine.resting_order_count(test_support::checked_optional(maximum_symbol)), 1U);
  EXPECT_NO_THROW((void)engine.deterministic_state_checksum());
}

TEST(DeterministicMatchingCoreTest, AppliesPriceTimePriorityAndEmitsStableMakerTakerTrade) {
  auto first = core();
  auto replay = core();
  const auto sell = new_order(
      "0198a001-0000-7000-8000-000000000001",
      "0198a001-0000-7000-8000-000000000011",
      CoreSide::kSell,
      100,
      1'000'000);
  const auto buy = new_order(
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012",
      CoreSide::kBuy,
      100,
      1'000'000);

  ASSERT_EQ(first.process(sell), MatchingProcessResult::kApplied);
  ASSERT_EQ(replay.process(sell), MatchingProcessResult::kApplied);
  ASSERT_EQ(first.events().size(), 1U);
  EXPECT_EQ(first.events().front().type, CoreEventType::kOrderRested);

  ASSERT_EQ(first.process(buy), MatchingProcessResult::kApplied);
  ASSERT_EQ(replay.process(buy), MatchingProcessResult::kApplied);

  ASSERT_EQ(first.events().size(), 1U);
  const CoreEvent &trade = first.events().front();
  EXPECT_EQ(trade.type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(trade.maker_order_id, sell.new_order().order_id);
  EXPECT_EQ(trade.taker_order_id, buy.new_order().order_id);
  EXPECT_EQ(trade.maker_account_id, sell.new_order().account_id);
  EXPECT_EQ(trade.taker_account_id, buy.new_order().account_id);
  EXPECT_EQ(trade.maker_cumulative_quantity.value(), 100);
  EXPECT_EQ(trade.taker_leaves_quantity.value(), 0);
  EXPECT_EQ(trade.maker_resulting_state, CoreTradeLegState::kFilled);
  EXPECT_EQ(trade.taker_resulting_state, CoreTradeLegState::kFilled);
  EXPECT_EQ(trade.output_index, 0);
  EXPECT_EQ(trade.quantity.value(), 100);
  EXPECT_EQ(trade.price.value(), 1'000'000);
  EXPECT_EQ(first.events().size(), replay.events().size());
  EXPECT_TRUE(std::equal(
      first.events().begin(), first.events().end(), replay.events().begin()));
}

TEST(DeterministicMatchingCoreTest, IocNeverRestsAndFokNeverPartiallyFills) {
  auto engine = core();
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000003",
          "0198a001-0000-7000-8000-000000000013",
          CoreSide::kSell,
          100,
          1'000'000)),
      MatchingProcessResult::kApplied);

  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000004",
          "0198a001-0000-7000-8000-000000000014",
          CoreSide::kBuy,
          150,
          1'000'000,
          CoreTimeInForce::kIoc)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 2U);
  EXPECT_EQ(engine.events()[0].type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(engine.events()[0].output_index, 0);
  EXPECT_EQ(engine.events()[1].type, CoreEventType::kOrderCancelled);
  EXPECT_EQ(engine.events()[1].output_index, 1);
  EXPECT_EQ(engine.events()[1].leaves_quantity.value(), 50);
  EXPECT_EQ(engine.resting_order_count(instrument()), 0U);

  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000005",
          "0198a001-0000-7000-8000-000000000015",
          CoreSide::kSell,
          100,
          1'000'000)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000006",
          "0198a001-0000-7000-8000-000000000016",
          CoreSide::kBuy,
          150,
          1'000'000,
          CoreTimeInForce::kFok)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 1U);
  EXPECT_EQ(engine.events().front().type, CoreEventType::kOrderCancelled);
  EXPECT_EQ(engine.events().front().cancellation_reason, CoreCancellationReason::kFokNotFilled);
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest, MarketOrderIndexesTradesAndPublishesResultingStates) {
  auto engine = core();
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000020",
          "0198a001-0000-7000-8000-000000000030",
          CoreSide::kSell,
          100,
          1'000'000)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000021",
          "0198a001-0000-7000-8000-000000000031",
          CoreSide::kSell,
          100,
          1'010'000)),
      MatchingProcessResult::kApplied);

  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000022",
          "0198a001-0000-7000-8000-000000000032",
          CoreSide::kBuy,
          150,
          0,
          CoreTimeInForce::kIoc,
          CoreOrderType::kMarket)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 2U);

  const CoreEvent &first_trade = engine.events()[0];
  EXPECT_EQ(first_trade.type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(first_trade.output_index, 0);
  EXPECT_EQ(first_trade.price.value(), 1'000'000);
  EXPECT_EQ(first_trade.quantity.value(), 100);
  EXPECT_EQ(first_trade.maker_resulting_state, CoreTradeLegState::kFilled);
  EXPECT_EQ(first_trade.taker_resulting_state, CoreTradeLegState::kPartiallyFilled);

  const CoreEvent &second_trade = engine.events()[1];
  EXPECT_EQ(second_trade.type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(second_trade.output_index, 1);
  EXPECT_EQ(second_trade.price.value(), 1'010'000);
  EXPECT_EQ(second_trade.quantity.value(), 50);
  EXPECT_EQ(second_trade.maker_resulting_state, CoreTradeLegState::kPartiallyFilled);
  EXPECT_EQ(second_trade.taker_resulting_state, CoreTradeLegState::kFilled);
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest,
     TakerAverageRetainsFractionalNotionalAcrossFills) {
  auto engine = core();
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000040",
                                     "0198a001-0000-7000-8000-000000000050",
                                     CoreSide::kSell, 2, 1)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000041",
                                     "0198a001-0000-7000-8000-000000000051",
                                     CoreSide::kSell, 3, 2)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000042",
                                     "0198a001-0000-7000-8000-000000000052",
                                     CoreSide::kSell, 2, 3)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order(
                "0198a001-0000-7000-8000-000000000043",
                "0198a001-0000-7000-8000-000000000053", CoreSide::kBuy, 7, 0,
                CoreTimeInForce::kIoc, CoreOrderType::kMarket)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 3U);
  EXPECT_EQ(engine.events()[0].taker_average_price.value(), 1);
  EXPECT_EQ(engine.events()[1].taker_average_price.value(), 1);
  EXPECT_EQ(engine.events()[2].taker_average_price.value(), 2);
}

TEST(DeterministicMatchingCoreTest,
     TakerAverageRoundsDownWhenLaterMakerPricesDecrease) {
  auto engine = core();
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000044",
                                     "0198a001-0000-7000-8000-000000000054",
                                     CoreSide::kBuy, 2, 100)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000045",
                                     "0198a001-0000-7000-8000-000000000055",
                                     CoreSide::kBuy, 1, 99)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000046",
                                     "0198a001-0000-7000-8000-000000000056",
                                     CoreSide::kBuy, 2, 97)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order(
                "0198a001-0000-7000-8000-000000000047",
                "0198a001-0000-7000-8000-000000000057", CoreSide::kSell, 5, 0,
                CoreTimeInForce::kIoc, CoreOrderType::kMarket)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 3U);
  EXPECT_EQ(engine.events()[0].taker_average_price.value(), 100);
  EXPECT_EQ(engine.events()[1].taker_average_price.value(), 99);
  EXPECT_EQ(engine.events()[2].taker_average_price.value(), 98);
}

TEST(DeterministicMatchingCoreTest,
     TakerAverageHandlesProductsBeyondSixtyFourBits) {
  auto engine = core();
  constexpr std::int64_t maximum = std::numeric_limits<std::int64_t>::max();
  const std::int64_t first_quantity = maximum / 2;
  const std::int64_t second_quantity = maximum - first_quantity;
  ASSERT_EQ(
      engine.process(new_order("0198a001-0000-7000-8000-000000000048",
                               "0198a001-0000-7000-8000-000000000058",
                               CoreSide::kSell, first_quantity, maximum - 100)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order("0198a001-0000-7000-8000-000000000049",
                               "0198a001-0000-7000-8000-000000000059",
                               CoreSide::kSell, second_quantity, maximum - 1)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order(
                "0198a001-0000-7000-8000-00000000004a",
                "0198a001-0000-7000-8000-00000000005a", CoreSide::kBuy, maximum,
                0, CoreTimeInForce::kIoc, CoreOrderType::kMarket)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 2U);
  EXPECT_EQ(engine.events()[0].taker_average_price.value(), maximum - 100);
  EXPECT_EQ(engine.events()[1].taker_average_price.value(), maximum - 51);
  EXPECT_EQ(engine.events()[1].taker_cumulative_quantity.value(), maximum);
}

TEST(DeterministicMatchingCoreTest, TakerAverageHandlesLargeDecreasingPrice) {
  auto engine = core();
  constexpr std::int64_t maximum = std::numeric_limits<std::int64_t>::max();
  const std::int64_t first_quantity = maximum / 2;
  const std::int64_t second_quantity = maximum - first_quantity;
  ASSERT_EQ(
      engine.process(new_order("0198a001-0000-7000-8000-00000000004b",
                               "0198a001-0000-7000-8000-00000000005b",
                               CoreSide::kBuy, first_quantity, maximum - 1)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order("0198a001-0000-7000-8000-00000000004c",
                               "0198a001-0000-7000-8000-00000000005c",
                               CoreSide::kBuy, second_quantity, maximum - 100)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order(
                "0198a001-0000-7000-8000-00000000004d",
                "0198a001-0000-7000-8000-00000000005d", CoreSide::kSell,
                maximum, 0, CoreTimeInForce::kIoc, CoreOrderType::kMarket)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 2U);
  EXPECT_EQ(engine.events()[0].taker_average_price.value(), maximum - 1);
  EXPECT_EQ(engine.events()[1].taker_average_price.value(), maximum - 51);
  EXPECT_EQ(engine.events()[1].taker_cumulative_quantity.value(), maximum);
}

TEST(DeterministicMatchingCoreTest,
     RejectsUnknownPartitionAndRetainsNoDynamicBookExpansion) {
  auto engine = core();
  auto wrong_partition =
      new_order("0198a001-0000-7000-8000-000000000007",
                "0198a001-0000-7000-8000-000000000017", CoreSide::kBuy,
                kFixtureOrderShares, kFixtureLimitPriceUnits);
  wrong_partition.context.partition_id = 1;

  EXPECT_EQ(engine.process(wrong_partition), MatchingProcessResult::kPartitionMismatch);
  EXPECT_EQ(engine.process(CoreCommand::close(context())), MatchingProcessResult::kApplied);
  EXPECT_TRUE(engine.events().empty());
}

TEST(DeterministicMatchingCoreTest, StateChecksumChangesWithOrderBookState) {
  auto engine = core();
  const std::uint64_t empty_checksum = engine.deterministic_state_checksum();
  const auto resting = new_order(
      "0198a001-0000-7000-8000-000000000008",
      "0198a001-0000-7000-8000-000000000018",
      CoreSide::kBuy,
      100,
      1'000'000);

  ASSERT_EQ(engine.process(resting), MatchingProcessResult::kApplied);
  const std::uint64_t resting_checksum = engine.deterministic_state_checksum();
  EXPECT_NE(resting_checksum, empty_checksum);

  ASSERT_EQ(
      engine.process(CoreCommand::cancel(
          context(),
          {.command_id = uuid("0198a001-0000-7000-8000-000000000009"),
           .order_id = resting.new_order().order_id,
           .account_id = resting.new_order().account_id,
           .instrument = instrument(),
           .side = CoreSide::kBuy})),
      MatchingProcessResult::kApplied);
  EXPECT_NE(engine.deterministic_state_checksum(), resting_checksum);
}

TEST(DeterministicMatchingCoreTest, RejectsCancellationFromDifferentAccount) {
  auto engine = core();
  const auto resting = new_order(
      "0198a001-0000-7000-8000-000000000009",
      "0198a001-0000-7000-8000-000000000019",
      CoreSide::kBuy,
      100,
      1'000'000);
  ASSERT_EQ(engine.process(resting), MatchingProcessResult::kApplied);

  EXPECT_EQ(
      engine.process(CoreCommand::cancel(
          context(),
          {.command_id = uuid("0198a001-0000-7000-8000-00000000000a"),
           .order_id = resting.new_order().order_id,
           .account_id = uuid("0198a001-0000-7000-8000-0000000000bb"),
           .instrument = instrument(),
           .side = CoreSide::kBuy})),
      MatchingProcessResult::kInvalidCommand);
  EXPECT_TRUE(engine.events().empty());
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest, RejectsOrderBookCapacityWithoutExpandingTheBook) {
  auto engine = DeterministicMatchingCore({instrument()}, 1, 0);

  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000018",
          "0198a001-0000-7000-8000-000000000028",
          CoreSide::kBuy,
          100,
          1'000'000)),
      MatchingProcessResult::kApplied);
  EXPECT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000019",
          "0198a001-0000-7000-8000-000000000029",
          CoreSide::kBuy,
          100,
          990'000)),
      MatchingProcessResult::kOrderBookFull);
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest,
     FillsCrossingRodLimitWithoutRequiringAFullSideRestingSlot) {
  DeterministicMatchingCore engine({instrument()}, 1, 0);
  const auto resting_buy = new_order("0198a001-0000-7000-8000-000000000060",
                                     "0198a001-0000-7000-8000-000000000070",
                                     CoreSide::kBuy, 100, 900'000);
  const auto resting_sell = new_order("0198a001-0000-7000-8000-000000000061",
                                      "0198a001-0000-7000-8000-000000000071",
                                      CoreSide::kSell, 100, 1'100'000);
  ASSERT_EQ(engine.process(resting_buy), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(resting_sell), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.resting_order_count(instrument()), 2U);

  const auto crossing_buy = new_order("0198a001-0000-7000-8000-000000000062",
                                      "0198a001-0000-7000-8000-000000000072",
                                      CoreSide::kBuy, 100, 1'100'000);
  ASSERT_EQ(engine.process(crossing_buy), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 1U);
  const CoreEvent& trade = engine.events().front();
  EXPECT_EQ(trade.type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(trade.maker_order_id, resting_sell.new_order().order_id);
  EXPECT_EQ(trade.taker_order_id, crossing_buy.new_order().order_id);
  EXPECT_EQ(trade.price.value(), 1'100'000);
  EXPECT_EQ(trade.quantity.value(), 100);
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest,
     RejectsCrossingRodLimitAtomicallyWhenRemainderWouldRestOnFullSide) {
  DeterministicMatchingCore engine({instrument()}, 1, 0);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000063",
                                     "0198a001-0000-7000-8000-000000000073",
                                     CoreSide::kBuy, 100, 900'000)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000064",
                                     "0198a001-0000-7000-8000-000000000074",
                                     CoreSide::kSell, 100, 1'100'000)),
            MatchingProcessResult::kApplied);
  const auto checksum_before = engine.deterministic_state_checksum();

  EXPECT_EQ(engine.process(new_order("0198a001-0000-7000-8000-000000000065",
                                     "0198a001-0000-7000-8000-000000000075",
                                     CoreSide::kBuy, 150, 1'100'000)),
            MatchingProcessResult::kOrderBookFull);
  EXPECT_TRUE(engine.events().empty());
  EXPECT_EQ(engine.resting_order_count(instrument()), 2U);
  EXPECT_EQ(engine.deterministic_state_checksum(), checksum_before);
}

TEST(DeterministicMatchingCoreTest,
     FillsCrossingSellWithoutRequiringAFullSideRestingSlot) {
  DeterministicMatchingCore engine({instrument()}, 1, 0);
  const auto resting_sell = new_order("0198a001-0000-7000-8000-000000000066",
                                      "0198a001-0000-7000-8000-000000000076",
                                      CoreSide::kSell, 100, 1'200'000);
  const auto resting_buy = new_order("0198a001-0000-7000-8000-000000000067",
                                     "0198a001-0000-7000-8000-000000000077",
                                     CoreSide::kBuy, 100, 1'000'000);
  ASSERT_EQ(engine.process(resting_sell), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.process(resting_buy), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.resting_order_count(instrument()), 2U);

  const auto crossing_sell = new_order("0198a001-0000-7000-8000-000000000068",
                                       "0198a001-0000-7000-8000-000000000078",
                                       CoreSide::kSell, 100, 1'000'000);
  ASSERT_EQ(engine.process(crossing_sell), MatchingProcessResult::kApplied);
  ASSERT_EQ(engine.events().size(), 1U);
  const CoreEvent& trade = engine.events().front();
  EXPECT_EQ(trade.type, CoreEventType::kTradeExecuted);
  EXPECT_EQ(trade.maker_order_id, resting_buy.new_order().order_id);
  EXPECT_EQ(trade.taker_order_id, crossing_sell.new_order().order_id);
  EXPECT_EQ(trade.price.value(), 1'000'000);
  EXPECT_EQ(trade.quantity.value(), 100);
  EXPECT_EQ(engine.resting_order_count(instrument()), 1U);
}

TEST(DeterministicMatchingCoreTest, ReservesOutputCapacityForBothSidesOfCloseBarrier) {
  auto engine = DeterministicMatchingCore({instrument()}, kCloseBarrierRestingPerSide, 0);

  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000021",
          "0198a001-0000-7000-8000-000000000031",
          CoreSide::kBuy,
          100,
          1'000'000)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000022",
          "0198a001-0000-7000-8000-000000000032",
          CoreSide::kBuy,
          100,
          990'000)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000023",
          "0198a001-0000-7000-8000-000000000033",
          CoreSide::kSell,
          100,
          2'000'000)),
      MatchingProcessResult::kApplied);
  ASSERT_EQ(
      engine.process(new_order(
          "0198a001-0000-7000-8000-000000000024",
          "0198a001-0000-7000-8000-000000000034",
          CoreSide::kSell,
          100,
          2'010'000)),
      MatchingProcessResult::kApplied);

  EXPECT_EQ(engine.resting_order_count(instrument()), 4U);
  EXPECT_EQ(engine.maximum_output_events(), 5U);
  ASSERT_EQ(
      engine.process(CoreCommand::close(
          context(), uuid("0198a001-0000-7000-8000-000000000025"))),
      MatchingProcessResult::kApplied);
  EXPECT_EQ(engine.events().size(), 4U);
  for (const CoreEvent &event : engine.events()) {
    EXPECT_EQ(event.type, CoreEventType::kOrderExpired);
    EXPECT_EQ(event.cancellation_reason, CoreCancellationReason::kSessionExpired);
  }
}

} // namespace
} // namespace simplematch::matching
