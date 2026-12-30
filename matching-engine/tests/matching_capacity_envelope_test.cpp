#include <array>
#include "matching_test_support.hpp"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <vector>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"

#ifdef __linux__
#include <sys/resource.h>
#endif

#include <gtest/gtest.h>

namespace simplematch::matching {
namespace {
constexpr auto kChecksumPrime = 1099511628211ULL;
constexpr auto kChecksumBitsPerByte = 8;
constexpr auto kUuidTimestampByte2Index = 2;
constexpr auto kUuidTimestampByte3Index = 3;
constexpr auto kBookSideCount = 2;
constexpr auto kFinalPhaseChecksumIndex = 2;
constexpr auto kRefillPhaseChecksumIndex = 2;
constexpr auto kLocalFixturePartitionId = 4;

constexpr std::size_t kInstrumentCount = 400;
constexpr std::size_t kLocalBookCount = kInstrumentCount;
constexpr std::size_t kRestingPerSide = 1024;
constexpr std::size_t kRestingTotal = kInstrumentCount * 2 * kRestingPerSide;
constexpr std::int64_t kQuantity = 1;
constexpr std::int64_t kBuyPrice = 1'000'000;
constexpr std::int64_t kSellPrice = 2'000'000;
constexpr auto kUuidTimestampByte1 = 0x98;
constexpr auto kUuidTimestampByte2 = 0xa0;
constexpr auto kUuidVersionByteIndex = 6;
constexpr auto kUuidVersionPattern = 0x70;
constexpr auto kUuidRoleByteIndex = 7;
constexpr auto kUuidVariantByteIndex = 8;
constexpr auto kUuidVariantPattern = 0x80;
constexpr auto kUuidSerialOctetCount = 6;
constexpr auto kUuidLastOctetIndex = 15;
constexpr auto kBitsPerOctet = 8;
constexpr auto kCommandIdRole = 0x11;
constexpr auto kOrderIdRole = 0x22;
constexpr auto kAccountIdRole = 0x33;
constexpr std::string_view kArtifactIdentity =
    "2026-08-11:"
    "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2";

struct Checksum {
  [[nodiscard]] std::uint64_t value() const noexcept { return value_; }

  void byte(std::uint8_t item) {
    value_ ^= item;
    value_ *= kChecksumPrime;
  }

  void integer(std::uint64_t item) {
    for (std::size_t index = 0; index < sizeof(item); ++index) {
      byte(static_cast<std::uint8_t>(item >> (kChecksumBitsPerByte * index)));
    }
  }

  void uuid(const CoreUuid& item) {
    for (const std::uint8_t octet : item.bytes) {
      byte(octet);
    }
  }

  void instrument(const CoreInstrument& item) {
    for (const char character : item.venue) {
      byte(static_cast<std::uint8_t>(character));
    }
    integer(item.symbol_length);
    for (std::size_t index = 0; index < item.symbol_length; ++index) {
      byte(static_cast<std::uint8_t>(item.symbol.at(index)));
    }
  }

  void text(std::string_view item) {
    integer(item.size());
    for (const unsigned char character : item) {
      byte(character);
    }
  }

  // Independent semantic checksum from submitted commands, before
  // core.process().
  void expected(const CoreCommand& command) {
    const CoreNewOrder& order = command.new_order();
    uuid(command.command_id);
    uuid(order.order_id);
    uuid(order.account_id);
    instrument(order.instrument);
    integer(static_cast<std::uint64_t>(order.side));
    integer(static_cast<std::uint64_t>(order.quantity.value()));
    integer(static_cast<std::uint64_t>(order.limit_price.value()));
  }

  void observed(const CoreEvent& event) {
    uuid(event.source_command_id);
    uuid(event.order_id);
    uuid(event.account_id);
    instrument(event.instrument);
    integer(static_cast<std::uint64_t>(event.side));
    integer(static_cast<std::uint64_t>(event.leaves_quantity.value()));
    integer(static_cast<std::uint64_t>(event.price.value()));
  }

  void record(const MatchingEventRecord& item) {
    text(item.key);
    text(item.value);
    integer(static_cast<std::uint64_t>(item.partition_id));
    integer(static_cast<std::uint64_t>(item.source_input_offset));
    integer(static_cast<std::uint64_t>(item.output_index));
  }

  void staged_expected(const CoreCommand& command) {
    if (command.type == CoreCommandType::kNewOrder) {
      integer(static_cast<std::uint64_t>(CoreEventType::kOrderRested));
      expected(command);
    } else {
      const CoreCancelOrder& cancel = command.cancel_order();
      integer(static_cast<std::uint64_t>(CoreEventType::kOrderCancelled));
      uuid(command.command_id);
      uuid(cancel.order_id);
      uuid(cancel.account_id);
      instrument(cancel.instrument);
      integer(static_cast<std::uint64_t>(cancel.side));
      integer(static_cast<std::uint64_t>(kQuantity));
      integer(0);  // Cancellation does not have a transaction price.
    }
  }

  void staged_observed(const CoreEvent& event) {
    integer(static_cast<std::uint64_t>(event.type));
    observed(event);
  }

 private:
  std::uint64_t value_{1469598103934665603ULL};
};

// Fixed UUIDv7 timestamp/version and RFC 4122 variant; role + monotonically
// increasing 48-bit serial make all command/order/account IDs distinct.
CoreUuid uuid(std::uint64_t serial, std::uint8_t role) {
  CoreUuid result{};
  result.bytes[0] = 0x01;
  result.bytes[1] = kUuidTimestampByte1;
  result.bytes[kUuidTimestampByte2Index] = kUuidTimestampByte2;
  result.bytes[kUuidTimestampByte3Index] = 0x01;
  result.bytes[kUuidVersionByteIndex] = kUuidVersionPattern;
  result.bytes[kUuidRoleByteIndex] = role;
  result.bytes[kUuidVariantByteIndex] = kUuidVariantPattern;
  for (std::size_t index = 0; index < kUuidSerialOctetCount; ++index) {
    result.bytes.at(kUuidLastOctetIndex - index) =
        static_cast<std::uint8_t>(serial >> (kBitsPerOctet * index));
  }
  return result;
}

std::vector<CoreInstrument> instruments(std::size_t count) {
  std::vector<CoreInstrument> result;
  result.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    const auto instrument =
        CoreInstrument::create("XTAI", "E" + std::to_string(index));
    if (!instrument.has_value()) {
      throw std::logic_error("invalid capacity envelope instrument fixture");
    }
    result.push_back(*instrument);
  }
  return result;
}

MatchingCommandContext context() {
  return test_support::checked_optional(MatchingCommandContext::create(
      MatchingCommandContext::ArtifactIdentityView{kArtifactIdentity},
      MatchingCommandContext::TradingSessionIdView{"2026-08-11-regular"},
      MatchingCommandContext::RoutingAlgorithmVersionView{"stable-least-loaded-v1"}, 0));
}

CoreCommand order(const MatchingCommandContext& command_context,
                  const CoreInstrument& instrument, CoreSide side,
                  std::uint64_t serial) {
  return CoreCommand::new_order(
      command_context,
      {.command_id = uuid(serial, kCommandIdRole),
       .order_id = uuid(serial, kOrderIdRole),
       .account_id = uuid(serial, kAccountIdRole),
       .instrument = instrument,
       .side = side,
       .quantity = ShareQuantity(kQuantity),
       .limit_price = FixedPrice(side == CoreSide::kBuy ? kBuyPrice : kSellPrice),
       .order_type = CoreOrderType::kLimit,
       .time_in_force = CoreTimeInForce::kRod});
}

struct ReplaySummary {
  Checksum expected_commands;
  Checksum observed_events;
  Checksum serialized_records;
  std::uint64_t state_checksum{};
  std::size_t rested{};
  std::size_t rejected{};
  std::size_t trades{};
  std::int64_t elapsed_ms{};
};

// One core per invocation; the caller discards it before sequential replay.
class FillEnvelope {
 public:
  FillEnvelope() { event_keys_.reserve(kRestingTotal); }

  void run(ReplaySummary* result) {
    ASSERT_EQ(core_.maximum_output_events(), kRestingTotal + 1);
    ASSERT_EQ(core_.process(CoreCommand::open(context_, uuid(0, 0x44), 5)),
              MatchingProcessResult::kApplied);
    ASSERT_TRUE(core_.events().empty());
    for (const auto& instrument : keys_) {
      fill_book(instrument);
      if (::testing::Test::HasFatalFailure()) {
        return;
      }
    }
    expect_complete();
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    summary_.state_checksum = core_.deterministic_state_checksum();
    *result = summary_;
  }

 private:
  void fill_book(const CoreInstrument& instrument) {
    const bool check_state =
        &instrument == &keys_.front() || &instrument == &keys_.back();
    for (const CoreSide side : {CoreSide::kBuy, CoreSide::kSell}) {
      for (std::size_t index = 0; index < kRestingPerSide; ++index) {
        place(instrument, side);
        if (::testing::Test::HasFatalFailure()) {
          return;
        }
      }
      reject_extra(instrument, side, check_state);
      if (::testing::Test::HasFatalFailure()) {
        return;
      }
    }
  }

  void place(const CoreInstrument& instrument, CoreSide side) {
    const auto command = order(context_, instrument, side, ++serial_);
    summary_.expected_commands.expected(command);
    ASSERT_EQ(core_.process(command), MatchingProcessResult::kApplied)
        << "serial=" << serial_;
    ASSERT_EQ(core_.events().size(), 1U) << "serial=" << serial_;
    const CoreEvent& event = core_.events().front();
    if (event.type == CoreEventType::kTradeExecuted) {
      ++summary_.trades;
    }
    expect_resting_event(command, event, instrument, side);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    summary_.observed_events.observed(event);
    record(event);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    ++summary_.rested;
  }

  static void expect_resting_event(const CoreCommand& command,
                                   const CoreEvent& event,
                                   const CoreInstrument& instrument,
                                   CoreSide side) {
    const auto& expected = command.new_order();
    ASSERT_EQ(event.type, CoreEventType::kOrderRested);
    ASSERT_EQ((std::tie(event.source_command_id, event.order_id, event.account_id)),
              (std::tie(command.command_id, expected.order_id, expected.account_id)));
    ASSERT_EQ((std::tie(event.instrument, event.side)),
              (std::tie(instrument, side)));
    ASSERT_EQ(event.leaves_quantity.value(), kQuantity);
    ASSERT_EQ(event.price.value(),
              side == CoreSide::kBuy ? kBuyPrice : kSellPrice);
    ASSERT_EQ(event.output_index, 0);
  }

  void record(const CoreEvent& event) {
    const auto offset = static_cast<std::int64_t>(100 + serial_);
    const auto encoded = MatchingEventEncoder::encode(context_, offset, event);
    ASSERT_TRUE(encoded.has_value()) << "serial=" << serial_;
    const auto& record = test_support::checked_optional(encoded);
    ASSERT_EQ(record.key.size(), 32U);
    ASSERT_TRUE(event_keys_.insert(record.key).second) << "serial=" << serial_;
    ASSERT_FALSE(record.value.empty());
    ASSERT_EQ((std::tuple{record.partition_id, record.source_input_offset,
                          record.output_index}),
              (std::tuple{0, offset, 0}));
    summary_.serialized_records.record(record);
  }

  void reject_extra(const CoreInstrument& instrument, CoreSide side,
                    bool check_state) {
    const std::size_t expected_resting =
        (side == CoreSide::kBuy ? 1 : 2) * kRestingPerSide;
    ASSERT_EQ(core_.resting_order_count(instrument), expected_resting);
    const auto extra = order(context_, instrument, side, ++serial_);
    // Full checks on both sides at the first and final book avoid quadratic
    // rehashing of the entire growing book on every rejection probe.
    const auto before = check_state ? core_.deterministic_state_checksum() : 0;
    ASSERT_EQ(core_.process(extra), MatchingProcessResult::kOrderBookFull)
        << "overflow serial=" << serial_;
    ASSERT_TRUE(core_.events().empty());
    ASSERT_EQ(core_.resting_order_count(instrument), expected_resting);
    if (check_state) {
      ASSERT_EQ(core_.deterministic_state_checksum(), before);
    }
    ++summary_.rejected;
  }

  void expect_complete() const {
    ASSERT_EQ(summary_.rested, kRestingTotal);
    ASSERT_EQ(event_keys_.size(), kRestingTotal);
    ASSERT_EQ(summary_.rejected, kInstrumentCount * 2);
    ASSERT_EQ(serial_, kRestingTotal + (kInstrumentCount * 2));
    ASSERT_EQ(summary_.trades, 0U);
    ASSERT_EQ(summary_.observed_events.value(),
              summary_.expected_commands.value());
  }

  std::vector<CoreInstrument> keys_ = instruments(kInstrumentCount);
  MatchingCommandContext context_ = context();
  DeterministicMatchingCore core_{keys_, kRestingPerSide, 0};
  std::unordered_set<std::string> event_keys_;
  ReplaySummary summary_;
  std::uint64_t serial_{};
};

void fill_envelope(ReplaySummary* summary) {
  const auto start = std::chrono::steady_clock::now();
  FillEnvelope workload;
  ASSERT_NO_FATAL_FAILURE(workload.run(summary));
  summary->elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
}

constexpr std::size_t kHighRestingPerSide = kRestingPerSide;
enum class StagedPhase : std::uint8_t { kFill, kCancel, kRefill };
constexpr std::array kStagedPhases{StagedPhase::kFill, StagedPhase::kCancel,
                                   StagedPhase::kRefill};
constexpr std::size_t kStagedPhaseCount = kStagedPhases.size();

struct StagedSummary {
  Checksum expected_events;
  Checksum observed_events;
  Checksum serialized_records;
  std::array<std::size_t, kStagedPhaseCount> phase_events{};
  std::array<std::uint64_t, kStagedPhaseCount> phase_record_checksums{};
  std::array<std::uint64_t, kStagedPhaseCount> phase_state_checksums{};
  std::uint64_t commands{};
  std::size_t trades{};
  std::int64_t elapsed_ms{};
};

struct StagedOrderSlot {
  const CoreInstrument& instrument;
  CoreSide side;
  std::uint64_t initial_order_serial;
};

CoreCommand staged_command(StagedPhase phase,
                           const MatchingCommandContext& command_context,
                           const StagedOrderSlot& slot,
                           std::uint64_t command_serial) {
  if (phase == StagedPhase::kCancel) {
    return CoreCommand::cancel(
        command_context,
        {.command_id = uuid(command_serial, kCommandIdRole),
         .order_id = uuid(slot.initial_order_serial, kOrderIdRole),
         .account_id = uuid(slot.initial_order_serial, kAccountIdRole),
         .instrument = slot.instrument,
         .side = slot.side});
  }
  return order(command_context, slot.instrument, slot.side, command_serial);
}

void expect_staged_event(const CoreCommand& command, const CoreEvent& event,
                         StagedPhase phase, const StagedOrderSlot& slot,
                         std::uint64_t command_serial) {
  const bool cancelling = phase == StagedPhase::kCancel;
  ASSERT_EQ(event.type, cancelling ? CoreEventType::kOrderCancelled
                                   : CoreEventType::kOrderRested)
      << "command_serial=" << command_serial;
  ASSERT_EQ(event.source_command_id, command.command_id);
  const std::uint64_t order_serial =
      cancelling ? slot.initial_order_serial : command_serial;
  ASSERT_EQ(event.order_id, uuid(order_serial, 0x22));
  ASSERT_EQ(event.account_id, uuid(order_serial, 0x33));
  ASSERT_EQ(event.instrument, slot.instrument);
  ASSERT_EQ(event.side, slot.side);
  ASSERT_EQ(event.leaves_quantity.value(), kQuantity);
  ASSERT_EQ(event.price.value(), cancelling                    ? 0
                                 : slot.side == CoreSide::kBuy ? kBuyPrice
                                                               : kSellPrice);
  ASSERT_EQ(event.output_index, 0);
  if (cancelling) {
    ASSERT_EQ(event.cancellation_reason, CoreCancellationReason::kUserRequest);
  }
}

void expect_staged_encoding(const MatchingCommandContext& command_context,
                            const CoreEvent& event,
                            std::uint64_t command_serial,
                            Checksum* serialized_records) {
  const auto source_offset = static_cast<std::int64_t>(100 + command_serial);
  const auto encoded = MatchingEventEncoder::encode(command_context, source_offset, event);
  ASSERT_TRUE(encoded.has_value()) << "command_serial=" << command_serial;
  ASSERT_EQ(test_support::checked_optional(encoded).key.size(), 32U);
  ASSERT_FALSE(test_support::checked_optional(encoded).value.empty());
  ASSERT_EQ(test_support::checked_optional(encoded).partition_id, 0);
  ASSERT_EQ(test_support::checked_optional(encoded).source_input_offset, source_offset);
  ASSERT_EQ(test_support::checked_optional(encoded).output_index, 0);
  serialized_records->record(test_support::checked_optional(encoded));
}

// No transcript is retained: the initial order IDs are reconstructed
// by book/side position. Each phase owns a distinct workload and checksum.
class StagedEnvelope {
 public:
  explicit StagedEnvelope(std::size_t book_count)
      : keys_(instruments(book_count)),
        core_(keys_, kHighRestingPerSide, 0) {}

  void run(StagedSummary* result) {
    const std::size_t orders_per_phase = keys_.size() * 2 * kHighRestingPerSide;
    ASSERT_EQ(core_.maximum_output_events(), orders_per_phase + 1);
    ASSERT_EQ(core_.process(CoreCommand::open(context_, uuid(0, 0x44), 5)),
              MatchingProcessResult::kApplied);
    ASSERT_TRUE(core_.events().empty());
    summary_.commands = 1;
    for (std::size_t phase_index = 0; phase_index < kStagedPhaseCount;
         ++phase_index) {
      run_phase(phase_index, orders_per_phase);
      if (::testing::Test::HasFatalFailure()) {
        return;
      }
    }
    expect_complete(orders_per_phase);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    *result = summary_;
  }

 private:
  void run_phase(std::size_t phase_index, std::size_t orders_per_phase) {
    const StagedPhase phase = kStagedPhases.at(phase_index);
    auto& completed = summary_.phase_events.at(phase_index);
    for (std::size_t book = 0; book < keys_.size(); ++book) {
      run_book(phase, book, completed);
      if (::testing::Test::HasFatalFailure()) {
        return;
      }
    }
    ASSERT_EQ(completed, orders_per_phase);
    summary_.phase_record_checksums.at(phase_index) =
        summary_.serialized_records.value();
    summary_.phase_state_checksums.at(phase_index) =
        core_.deterministic_state_checksum();
  }

  void run_book(StagedPhase phase, std::size_t book, std::size_t& completed) {
    const CoreInstrument& instrument = keys_.at(book);
    for (std::size_t side_index = 0; side_index < kBookSideCount; ++side_index) {
      const CoreSide side = side_index == 0 ? CoreSide::kBuy : CoreSide::kSell;
      // First-fill serials are [1, orders_per_phase]; subsequent commands
      // always receive fresh identities.
      for (std::size_t index = 0; index < kHighRestingPerSide; ++index) {
        const StagedOrderSlot slot{
            .instrument = instrument,
            .side = side,
            .initial_order_serial =
                1 + ((book * 2 + side_index) * kHighRestingPerSide) + index};
        process(phase, slot);
        if (::testing::Test::HasFatalFailure()) {
          return;
        }
        ++completed;
      }
    }
    ASSERT_EQ(core_.resting_order_count(instrument),
              phase == StagedPhase::kCancel ? 0U : 2 * kHighRestingPerSide);
  }

  void process(StagedPhase phase, const StagedOrderSlot& slot) {
    const auto command_serial = ++serial_;
    const auto command = staged_command(phase, context_, slot, command_serial);
    summary_.expected_events.staged_expected(command);
    ASSERT_EQ(core_.process(command), MatchingProcessResult::kApplied)
        << "command_serial=" << command_serial;
    ASSERT_EQ(core_.events().size(), 1U) << "command_serial=" << command_serial;
    const auto& event = core_.events().front();
    if (event.type == CoreEventType::kTradeExecuted) {
      ++summary_.trades;
    }
    expect_staged_event(command, event, phase, slot, command_serial);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    summary_.observed_events.staged_observed(event);
    expect_staged_encoding(
        context_, event, command_serial, &summary_.serialized_records);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
    ++summary_.commands;
  }

  void expect_complete(std::size_t orders_per_phase) const {
    ASSERT_EQ(serial_, kStagedPhaseCount * orders_per_phase);
    ASSERT_EQ(summary_.commands, 1 + (kStagedPhaseCount * orders_per_phase));
    ASSERT_EQ(summary_.trades, 0U);
    ASSERT_EQ(summary_.expected_events.value(), summary_.observed_events.value());
  }

  std::vector<CoreInstrument> keys_;
  MatchingCommandContext context_ = context();
  DeterministicMatchingCore core_;
  StagedSummary summary_;
  std::uint64_t serial_{};
};

void run_staged_envelope(std::size_t book_count, StagedSummary* summary) {
  const auto start = std::chrono::steady_clock::now();
  StagedEnvelope workload(book_count);
  ASSERT_NO_FATAL_FAILURE(workload.run(summary));
  summary->elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
}

void expect_staged_replay_equal(const StagedSummary& first,
                                const StagedSummary& replay) {
  EXPECT_EQ(first.expected_events.value(), replay.expected_events.value());
  EXPECT_EQ(first.observed_events.value(), replay.observed_events.value());
  EXPECT_EQ(first.serialized_records.value(),
            replay.serialized_records.value());
  EXPECT_EQ(first.phase_events, replay.phase_events);
  EXPECT_EQ(first.phase_record_checksums, replay.phase_record_checksums);
  EXPECT_EQ(first.phase_state_checksums, replay.phase_state_checksums);
  EXPECT_EQ(first.commands, replay.commands);
  EXPECT_EQ(first.trades, replay.trades);
}

TEST(MatchingCapacityEnvelopeTest, RefillsOneBookAfter1024PerSideCancellation) {
  StagedSummary first;
  ASSERT_NO_FATAL_FAILURE(run_staged_envelope(1, &first));
  StagedSummary replay;
  ASSERT_NO_FATAL_FAILURE(run_staged_envelope(1, &replay));
  EXPECT_EQ(first.phase_events[0], 2 * kHighRestingPerSide);
  EXPECT_EQ(first.phase_events[1], 2 * kHighRestingPerSide);
  EXPECT_EQ(first.phase_events[2], 2 * kHighRestingPerSide);
  EXPECT_EQ(first.commands, 1 + (6 * kHighRestingPerSide));
  EXPECT_EQ(first.trades, 0U);
  EXPECT_EQ(first.expected_events.value(), first.observed_events.value());
  expect_staged_replay_equal(first, replay);
  std::cout << "core_only_scaled_1024x3: first_ms=" << first.elapsed_ms
            << " replay_ms=" << replay.elapsed_ms
            << " commands=" << first.commands
            << " events_checksum=" << first.serialized_records.value()
            << " final_state_checksum=" << first.phase_state_checksums[kFinalPhaseChecksumIndex]
            << '\n';
}

// Explicit manual-only high profile. Both --gtest_also_run_disabled_tests and
// the exact environment acknowledgement are needed to run 2,457,600 orders
// and cancellations. This core-only workload exceeds the daily distinct limit.
TEST(MatchingCapacityEnvelopeTest, DISABLED_Staged400Books1024PerSide) {
  // Manual approval is inherited through read-only process environment.
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* approval = std::getenv("SIMPLEMATCH_HIGH_ENVELOPE_APPROVAL");
  if (approval == nullptr ||
      std::string_view(approval) != "RUN_2457600_CORE_COMMANDS") {
    FAIL()
        << "Set SIMPLEMATCH_HIGH_ENVELOPE_APPROVAL=RUN_2457600_CORE_COMMANDS "
           "and --gtest_also_run_disabled_tests with an exact test filter";
  }

  StagedSummary summary;
  ASSERT_NO_FATAL_FAILURE(run_staged_envelope(kInstrumentCount, &summary));
  constexpr std::size_t kHighOrdersPerPhase =
      kInstrumentCount * 2 * kHighRestingPerSide;
  for (const std::size_t count : summary.phase_events) {
    EXPECT_EQ(count, kHighOrdersPerPhase);
  }
  EXPECT_EQ(summary.commands, 1 + (3 * kHighOrdersPerPhase));
  EXPECT_EQ(summary.trades, 0U);
  EXPECT_EQ(summary.expected_events.value(), summary.observed_events.value());
  std::cout << "core_only_400x1024x3: elapsed_ms=" << summary.elapsed_ms
            << " commands=" << summary.commands
            << " events_checksum=" << summary.serialized_records.value()
            << " fill_state_checksum=" << summary.phase_state_checksums[0]
            << " cleared_state_checksum=" << summary.phase_state_checksums[1]
            << " refill_state_checksum=" << summary.phase_state_checksums[kRefillPhaseChecksumIndex]
            << '\n';
}

TEST(MatchingCapacityEnvelopeTest, RejectsExtraRestingOrderOnEachSide) {
  const auto key = instruments(1).front();
  const auto command_context = context();
  DeterministicMatchingCore core({key}, 1, 0);
  ASSERT_EQ(core.process(order(command_context, key, CoreSide::kBuy, 1)),
            MatchingProcessResult::kApplied);
  ASSERT_EQ(core.process(order(command_context, key, CoreSide::kSell, 2)),
            MatchingProcessResult::kApplied);
  EXPECT_EQ(core.resting_order_count(key), 2U);
  EXPECT_EQ(core.process(order(command_context, key, CoreSide::kBuy, 3)),
            MatchingProcessResult::kOrderBookFull);
  EXPECT_TRUE(core.events().empty());
  EXPECT_EQ(core.process(order(command_context, key, CoreSide::kSell, 4)),
            MatchingProcessResult::kOrderBookFull);
  EXPECT_TRUE(core.events().empty());
  EXPECT_EQ(core.resting_order_count(key), 2U);
}

TEST(MatchingCapacityEnvelopeTest, RejectsInvalidOrUnrepresentableCoreCapacity) {
  const auto keys = instruments(1);
  EXPECT_THROW((DeterministicMatchingCore(keys, 0, 0)), std::invalid_argument);
  EXPECT_THROW((DeterministicMatchingCore(
                   keys, std::numeric_limits<std::size_t>::max(), 0)),
               std::invalid_argument);
  EXPECT_THROW((DeterministicMatchingCore(
                   keys, static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()), 0)),
               std::invalid_argument);
  const DeterministicMatchingCore larger(keys, kRestingPerSide + 1, 0);
  EXPECT_EQ(larger.maximum_output_events(), (2 * (kRestingPerSide + 1)) + 1);
}

TEST(MatchingCapacityEnvelopeTest, DerivesCapacityFromAssignmentsBeyondFormerLimit) {
  const auto profile = MatchingTopologyProfile::kFivePartitions;
  const DeterministicMatchingCore local(
      instruments(kLocalBookCount + 1), 1, kLocalFixturePartitionId, profile);
  EXPECT_EQ(local.maximum_output_events(), (2 * (kLocalBookCount + 1)) + 1);
  EXPECT_THROW((DeterministicMatchingCore(instruments(1), 1, 5, profile)),
               std::invalid_argument);
}

TEST(MatchingCapacityEnvelopeTest, EmptyFifteenOwnerProcessesBarriersWithoutBookEvents) {
  constexpr auto profile = MatchingTopologyProfile::kFifteenPartitions;
  constexpr std::int32_t last_partition = kFifteenPartitionCount - 1;
  DeterministicMatchingCore core({}, 1, last_partition, profile);
  auto owner_context = context();
  owner_context.partition_id = last_partition;
  EXPECT_EQ(core.maximum_output_events(), 1U);
  EXPECT_EQ(core.process(CoreCommand::open(owner_context, uuid(0, 0x44), kFivePartitionCount)),
            MatchingProcessResult::kInvalidCommand);
  EXPECT_EQ(core.process(CoreCommand::open(owner_context, uuid(0, 0x44), kFifteenPartitionCount)),
            MatchingProcessResult::kApplied);
  EXPECT_EQ(core.process(CoreCommand::close(owner_context, uuid(1, 0x44))),
            MatchingProcessResult::kApplied);
  EXPECT_TRUE(core.events().empty());
  EXPECT_THROW((DeterministicMatchingCore({}, 1, kFifteenPartitionCount, profile)),
               std::invalid_argument);
}

TEST(MatchingCapacityEnvelopeTest, LocalProfileChecksFiveOwnerOpenBarrier) {
  const auto profile = MatchingTopologyProfile::kFivePartitions;
  DeterministicMatchingCore local(instruments(1), 1, 0, profile);
  EXPECT_EQ(local.process(CoreCommand::open(context(), uuid(0, 0x44), 5)),
            MatchingProcessResult::kApplied);
  EXPECT_EQ(local.process(CoreCommand::open(context(), uuid(1, 0x44), 15)),
            MatchingProcessResult::kInvalidCommand);
}

TEST(MatchingCapacityEnvelopeTest,
     ComputesManagedUpperBoundsForApprovedPartitions) {
  struct Case {
    std::size_t books;
    std::size_t maximum_events;
  };
  constexpr auto cases = std::to_array<Case>({
      {.books = 1, .maximum_events = 2'049},
      {.books = 399, .maximum_events = 817'153},
      {.books = 400, .maximum_events = 819'201},
  });
  for (const Case& sample : cases) {
    SCOPED_TRACE(sample.books);
    const DeterministicMatchingCore core(instruments(sample.books), kRestingPerSide, 0);
    EXPECT_EQ(core.maximum_output_events(), sample.maximum_events);
  }
}

TEST(MatchingCapacityEnvelopeTest,
     Saturates400InstrumentsAndReplaysIdentically) {
  ReplaySummary first;
  ASSERT_NO_FATAL_FAILURE(fill_envelope(&first));
  ReplaySummary replay;
  ASSERT_NO_FATAL_FAILURE(fill_envelope(&replay));
  EXPECT_EQ(first.expected_commands.value(), replay.expected_commands.value());
  EXPECT_EQ(first.observed_events.value(), replay.observed_events.value());
  EXPECT_EQ(first.serialized_records.value(),
            replay.serialized_records.value());
  EXPECT_EQ(first.state_checksum, replay.state_checksum);
  EXPECT_EQ(first.rested, replay.rested);
  EXPECT_EQ(first.rejected, replay.rejected);
  EXPECT_EQ(first.trades, replay.trades);

  std::uint64_t peak_rss_kib = 0;
#ifdef __linux__
  struct rusage usage{};
  if (getrusage(RUSAGE_SELF, &usage) == 0) {
    // The public Linux rusage ABI exposes ru_maxrss through a libc union.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-union-access)
    peak_rss_kib = static_cast<std::uint64_t>(usage.ru_maxrss);
  }
#endif
  std::cout << "core_only_capacity_envelope: instruments=" << kInstrumentCount
            << " resting_per_side=" << kRestingPerSide
            << " accepted_core_commands=" << first.rested + 1
            << " rested=" << first.rested << " rejected=" << first.rejected
            << " trades=" << first.trades << " first_ms=" << first.elapsed_ms
            << " replay_ms=" << replay.elapsed_ms
            << " peak_process_rss_kib=" << peak_rss_kib
            << " commands_checksum=" << first.expected_commands.value()
            << " records_checksum=" << first.serialized_records.value()
            << " state_checksum=" << first.state_checksum << '\n';
}

}  // namespace
}  // namespace simplematch::matching
