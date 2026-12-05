#include "simplematch/matching/core/deterministic_matching_core.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "simplematch/matching/config/matching_topology_profile.hpp"

namespace simplematch::matching {
namespace {

constexpr int kHexAlphabetDigitOffset = 10;
constexpr int kHexNibbleBits = 4;
constexpr int kBinaryRadix = 2;
constexpr std::size_t kVenueMicLength = 4;
constexpr std::size_t kMaximumSymbolCharacters = CoreInstrument{}.symbol.size();
constexpr std::size_t kCanonicalUuidTextLength = 36;
constexpr std::size_t kUuidFirstHyphenOffset = 8;
constexpr std::size_t kUuidSecondHyphenOffset = 13;
constexpr std::size_t kUuidThirdHyphenOffset = 18;
constexpr std::size_t kUuidFourthHyphenOffset = 23;
constexpr std::uint64_t kStateChecksumSeed = 1469598103934665603ULL;
constexpr std::uint64_t kFnvPrime = 1099511628211ULL;
constexpr int kBitsPerByte = std::numeric_limits<std::uint8_t>::digits;

int hex_value(char character) {
  if (character >= '0' && character <= '9') {
    return character - '0';
  }
  if (character >= 'a' && character <= 'f') {
    return character - 'a' + kHexAlphabetDigitOffset;
  }
  if (character >= 'A' && character <= 'F') {
    return character - 'A' + kHexAlphabetDigitOffset;
  }
  return -1;
}

char uppercase(char value) {
  return static_cast<char>(std::toupper(static_cast<unsigned char>(value)));
}

bool valid_symbol(std::string_view value) {
  return !value.empty() && value.size() <= kMaximumSymbolCharacters &&
         std::ranges::all_of(value, [](unsigned char character) {
           return std::isalnum(character) != 0;
         });
}

bool same_instrument(const CoreInstrument &left, const CoreInstrument &right) {
  return left == right;
}

bool valid_context(const MatchingCommandContext &context, std::int32_t owned_partition) {
  return context.partition_id == owned_partition && !context.artifact_identity.empty() &&
         !context.trading_session_id.empty() && !context.routing_algorithm_version.empty();
}

std::size_t maximum_output_events_for(
    std::size_t book_count, std::size_t maximum_resting_orders_per_instrument) {
  constexpr std::size_t kSidesPerBook = 2;
  const std::size_t maximum_size = std::numeric_limits<std::size_t>::max();
  if (maximum_resting_orders_per_instrument > maximum_size / kSidesPerBook) {
    throw std::invalid_argument("matching output capacity is too large");
  }
  const std::size_t events_per_book = maximum_resting_orders_per_instrument * kSidesPerBook;
  if (book_count > (maximum_size - 1) / events_per_book) {
    throw std::invalid_argument("matching output capacity is too large");
  }
  return (book_count * events_per_book) + 1;
}

CoreTradeLegState resulting_state(std::int64_t leaves_quantity) {
  return leaves_quantity == 0 ? CoreTradeLegState::kFilled
                              : CoreTradeLegState::kPartiallyFilled;
}

bool crosses(const CoreNewOrder& incoming, FixedPrice resting_price) {
  if (incoming.order_type == CoreOrderType::kMarket) {
    return true;
  }
  return incoming.side == CoreSide::kBuy
             ? incoming.limit_price.value() >= resting_price.value()
             : incoming.limit_price.value() <= resting_price.value();
}

struct QuotientRemainder {
  std::uint64_t quotient;
  std::uint64_t remainder;
};

// Computes (quantity * difference) / total without wider-than-64-bit integers.
// quantity <= total <= INT64_MAX keeps every doubled or added remainder in
// uint64_t.
QuotientRemainder divide_price_difference(std::uint64_t quantity,
                                          std::uint64_t difference,
                                          std::uint64_t total) {
  // The common case fits in 64 bits and needs only one multiply and division.
  if (difference <= std::numeric_limits<std::uint64_t>::max() / quantity) {
    const std::uint64_t product = quantity * difference;
    return {.quotient = product / total, .remainder = product % total};
  }

  std::uint64_t quotient = 0;
  std::uint64_t remainder = 0;
  for (int bit = std::bit_width(difference) - 1; bit >= 0; --bit) {
    quotient *= kBinaryRadix;
    remainder *= kBinaryRadix;
    if (remainder >= total) {
      remainder -= total;
      ++quotient;
    }
    if (((difference >> bit) & 1U) != 0U) {
      remainder += quantity;
      if (remainder >= total) {
        remainder -= total;
        ++quotient;
      }
    }
  }
  return {.quotient = quotient, .remainder = remainder};
}

// Maintains floor(sum(quantity * price) / sum(quantity)) with its exact
// remainder. The process path stays allocation-free and uses only standard
// C++20 integers.
class TakerAveragePrice {
public:
  void add(ShareQuantity matched, FixedPrice price, ShareQuantity cumulative) {
    const auto quantity = static_cast<std::uint64_t>(matched.value());
    const auto price_units = static_cast<std::uint64_t>(price.value());
    const auto total = static_cast<std::uint64_t>(cumulative.value());
    if (total == quantity) {
      average_ = price_units;
      remainder_ = 0;
      return;
    }

    if (price_units >= average_) {
      const auto difference =
          divide_price_difference(quantity, price_units - average_, total);
      const std::uint64_t fractional = remainder_ + difference.remainder;
      average_ += difference.quotient;
      if (fractional >= total) {
        ++average_;
        remainder_ = fractional - total;
      } else {
        remainder_ = fractional;
      }
    } else {
      const auto difference =
          divide_price_difference(quantity, average_ - price_units, total);
      average_ -= difference.quotient;
      if (difference.remainder > remainder_) {
        --average_;
        remainder_ = total - (difference.remainder - remainder_);
      } else {
        remainder_ -= difference.remainder;
      }
    }
  }

  [[nodiscard]] FixedPrice value() const {
    return FixedPrice(static_cast<std::int64_t>(average_));
  }

private:
  std::uint64_t average_{};
  std::uint64_t remainder_{};
};

} // namespace

struct DeterministicMatchingCore::RestingOrder {
  CoreUuid order_id;
  CoreUuid account_id;
  CoreSide side;
  ShareQuantity original_quantity;
  ShareQuantity remaining;
  FixedPrice price;
  std::uint64_t arrival_sequence;
};

struct DeterministicMatchingCore::Book {
 public:
  explicit Book(CoreInstrument assigned_instrument, std::size_t maximum_orders)
      : instrument(assigned_instrument) {
    buys.reserve(maximum_orders);
    sells.reserve(maximum_orders);
  }

 private:
  friend class DeterministicMatchingCore;

  CoreInstrument instrument;
  std::vector<RestingOrder> buys;
  std::vector<RestingOrder> sells;
};

DeterministicMatchingCore::~DeterministicMatchingCore() = default;

std::optional<CoreUuid> CoreUuid::parse(std::string_view text) {
  if (text.size() != kCanonicalUuidTextLength ||
      text[kUuidFirstHyphenOffset] != '-' ||
      text[kUuidSecondHyphenOffset] != '-' ||
      text[kUuidThirdHyphenOffset] != '-' ||
      text[kUuidFourthHyphenOffset] != '-') {
    return std::nullopt;
  }
  CoreUuid parsed;
  std::size_t target = 0;
  for (std::size_t index = 0; index < text.size(); ++index) {
    if (text[index] == '-') {
      continue;
    }
    if (index + 1 >= text.size()) {
      return std::nullopt;
    }
    const int high = hex_value(text[index]);
    ++index;
    const int low = hex_value(text[index]);
    if (high < 0 || low < 0 || target >= parsed.bytes.size()) {
      return std::nullopt;
    }
    parsed.bytes.at(target++) = static_cast<std::uint8_t>((high << kHexNibbleBits) | low);
  }
  return target == parsed.bytes.size() ? std::optional(parsed) : std::nullopt;
}

ShareQuantity::ShareQuantity(std::int64_t value) : value_(value) {}

std::int64_t ShareQuantity::value() const {
  return value_;
}

FixedPrice::FixedPrice(std::int64_t value) : value_(value) {}

std::int64_t FixedPrice::value() const {
  return value_;
}

std::optional<CoreInstrument> CoreInstrument::create(
    std::string_view venue_value, std::string_view symbol_value) {
  if (venue_value.size() != kVenueMicLength || !valid_symbol(symbol_value)) {
    return std::nullopt;
  }
  CoreInstrument instrument;
  std::ranges::transform(venue_value, instrument.venue.begin(), uppercase);
  if (std::string_view(instrument.venue.data(), instrument.venue.size()) != "XTAI" &&
      std::string_view(instrument.venue.data(), instrument.venue.size()) != "ROCO") {
    return std::nullopt;
  }
  instrument.symbol_length = static_cast<std::uint8_t>(symbol_value.size());
  std::ranges::transform(symbol_value, instrument.symbol.begin(), uppercase);
  return instrument;
}

std::optional<MatchingCommandContext> MatchingCommandContext::create(
    std::string_view artifact_identity_value,
    std::string_view trading_session_value,
    std::string_view routing_algorithm_value,
    std::int32_t partition_id_value) {
  const auto artifact = FixedText<96>::create(artifact_identity_value);
  const auto session = FixedText<64>::create(trading_session_value);
  const auto algorithm = FixedText<64>::create(routing_algorithm_value);
  if (!artifact.has_value() || !session.has_value() || !algorithm.has_value() ||
      partition_id_value < 0) {
    return std::nullopt;
  }
  return MatchingCommandContext{.artifact_identity = *artifact,
                                .trading_session_id = *session,
                                .routing_algorithm_version = *algorithm,
                                .partition_id = partition_id_value};
}

CoreCommand CoreCommand::new_order(
    MatchingCommandContext context,
    CoreUuid command_id,
    CoreUuid order_id,
    CoreUuid account_id,
    CoreInstrument instrument,
    CoreSide side,
    ShareQuantity quantity,
    FixedPrice limit_price,
    CoreOrderType order_type,
    CoreTimeInForce time_in_force) {
  return {.context = context,
          .type = CoreCommandType::kNewOrder,
          .command_id = command_id,
          .expected_partition_count = 0,
          .new_order_payload = {.command_id = command_id,
                                .order_id = order_id,
                                .account_id = account_id,
                                .instrument = instrument,
                                .side = side,
                                .quantity = quantity,
                                .limit_price = limit_price,
                                .order_type = order_type,
                                .time_in_force = time_in_force},
          .cancel_order_payload = {}};
}

CoreCommand CoreCommand::open(
    MatchingCommandContext context, CoreUuid command_id, std::int32_t expected_partition_count) {
  return {.context = context,
          .type = CoreCommandType::kOpenBarrier,
          .command_id = command_id,
          .expected_partition_count = expected_partition_count,
          .new_order_payload = {},
          .cancel_order_payload = {}};
}

CoreCommand CoreCommand::cancel(
    MatchingCommandContext context,
    CoreUuid command_id,
    CoreUuid order_id,
    CoreUuid account_id,
    CoreInstrument instrument,
    CoreSide side) {
  return {.context = context,
          .type = CoreCommandType::kCancelOrder,
          .command_id = command_id,
          .expected_partition_count = 0,
          .new_order_payload = {},
          .cancel_order_payload = {.command_id = command_id,
                                   .order_id = order_id,
                                   .account_id = account_id,
                                   .instrument = instrument,
                                   .side = side}};
}

CoreCommand CoreCommand::close(MatchingCommandContext context, CoreUuid command_id) {
  return {.context = context,
          .type = CoreCommandType::kCloseBarrier,
          .command_id = command_id,
          .expected_partition_count = 0,
          .new_order_payload = {},
          .cancel_order_payload = {}};
}

const CoreNewOrder &CoreCommand::new_order() const {
  if (type != CoreCommandType::kNewOrder) {
    throw std::logic_error("command is not a new order");
  }
  return new_order_payload;
}

const CoreCancelOrder &CoreCommand::cancel_order() const {
  if (type != CoreCommandType::kCancelOrder) {
    throw std::logic_error("command is not a cancel order");
  }
  return cancel_order_payload;
}

DeterministicMatchingCore::DeterministicMatchingCore(
    std::vector<CoreInstrument> assigned_instruments,
    std::size_t maximum_resting_orders_per_instrument,
    std::int32_t owned_partition)
    : DeterministicMatchingCore(assigned_instruments,
                                maximum_resting_orders_per_instrument,
                                owned_partition,
                                MatchingTopologyProfile::kStandardFifteenOneFifty) {}

DeterministicMatchingCore::DeterministicMatchingCore(
    const std::vector<CoreInstrument>& assigned_instruments,
    std::size_t maximum_resting_orders_per_instrument,
    std::int32_t owned_partition, MatchingTopologyProfile profile)
    : maximum_resting_orders_per_instrument_(maximum_resting_orders_per_instrument),
      owned_partition_(owned_partition),
      profile_(profile) {
  if (assigned_instruments.empty() ||
      assigned_instruments.size() > matching_topology_limits(profile).maximum_books_per_owner ||
      maximum_resting_orders_per_instrument == 0 ||
      (profile == MatchingTopologyProfile::kLocalFiveFourHundred &&
       maximum_resting_orders_per_instrument >
           matching_topology_limits(profile).maximum_resting_orders_per_side) ||
      !valid_matching_partition(profile, owned_partition)) {
    throw std::invalid_argument(
        "Matching Core requires a valid owned partition, assigned instruments, and capacity");
  }
  const std::size_t maximum_output_events =
      maximum_output_events_for(assigned_instruments.size(), maximum_resting_orders_per_instrument);
  books_.reserve(assigned_instruments.size());
  for (const auto &instrument : assigned_instruments) {
    if (instrument.symbol_length == 0 || instrument.symbol_length > instrument.symbol.size()) {
      throw std::invalid_argument("Matching Core received an invalid instrument symbol length");
    }
    if (find_book(instrument) != nullptr) {
      throw std::invalid_argument("Matching Core received a duplicate assigned instrument");
    }
    books_.emplace_back(instrument, maximum_resting_orders_per_instrument);
  }
  events_.reserve(maximum_output_events);
}

MatchingProcessResult DeterministicMatchingCore::process(const CoreCommand &command) {
  events_.clear();
  if (command.context.partition_id != owned_partition_) {
    return MatchingProcessResult::kPartitionMismatch;
  }
  if (!valid_context(command.context, owned_partition_)) {
    return MatchingProcessResult::kInvalidCommand;
  }
  if (command.type == CoreCommandType::kOpenBarrier) {
    return process_open_barrier(command);
  }
  if (command.type == CoreCommandType::kCloseBarrier) {
    process_close_barrier(command);
    return MatchingProcessResult::kApplied;
  }
  const CoreInstrument &instrument =
      command.type == CoreCommandType::kNewOrder ? command.new_order().instrument
                                                  : command.cancel_order().instrument;
  Book *book = find_book(instrument);
  if (book == nullptr) {
    return MatchingProcessResult::kUnknownInstrument;
  }
  return command.type == CoreCommandType::kNewOrder ? process_new_order(command, *book)
                                                      : process_cancel_order(command, *book);
}

MatchingProcessResult DeterministicMatchingCore::process_open_barrier(
    const CoreCommand &command) const {
  return command.expected_partition_count == matching_topology_limits(profile_).partition_count
             ? MatchingProcessResult::kApplied
             : MatchingProcessResult::kInvalidCommand;
}

std::span<const CoreEvent> DeterministicMatchingCore::events() const {
  return events_;
}

std::size_t DeterministicMatchingCore::resting_order_count(const CoreInstrument &instrument) const {
  const Book *book = find_book(instrument);
  return book == nullptr ? 0 : book->buys.size() + book->sells.size();
}

std::size_t DeterministicMatchingCore::maximum_output_events() const {
  return maximum_output_events_for(books_.size(), maximum_resting_orders_per_instrument_);
}

std::uint64_t DeterministicMatchingCore::deterministic_state_checksum() const {
  std::uint64_t checksum = kStateChecksumSeed;
  const auto mix_byte = [&checksum](std::uint8_t value) {
    checksum ^= value;
    checksum *= kFnvPrime;
  };
  const auto mix_integer = [&mix_byte](std::uint64_t value) {
    for (std::size_t index = 0; index < sizeof(value); ++index) {
      mix_byte(static_cast<std::uint8_t>(value >> (index * kBitsPerByte)));
    }
  };
  const auto mix_uuid = [&mix_byte](const CoreUuid &value) {
    for (const std::uint8_t byte : value.bytes) {
      mix_byte(byte);
    }
  };
  const auto mix_instrument = [&mix_byte](const CoreInstrument &value) {
    for (const char character : value.venue) {
      mix_byte(static_cast<std::uint8_t>(character));
    }
    mix_byte(value.symbol_length);
    for (std::size_t index = 0; index < value.symbol_length; ++index) {
      mix_byte(static_cast<std::uint8_t>(value.symbol.at(index)));
    }
  };
  const auto mix_order = [&](const RestingOrder &order) {
    mix_uuid(order.order_id);
    mix_uuid(order.account_id);
    mix_integer(static_cast<std::uint64_t>(order.side));
    mix_integer(static_cast<std::uint64_t>(order.original_quantity.value()));
    mix_integer(static_cast<std::uint64_t>(order.remaining.value()));
    mix_integer(static_cast<std::uint64_t>(order.price.value()));
    mix_integer(order.arrival_sequence);
  };
  for (const Book &book : books_) {
    mix_instrument(book.instrument);
    mix_integer(book.buys.size());
    for (const RestingOrder &order : book.buys) {
      mix_byte(0);
      mix_order(order);
    }
    mix_integer(book.sells.size());
    for (const RestingOrder &order : book.sells) {
      mix_byte(1);
      mix_order(order);
    }
  }
  mix_integer(arrival_sequence_);
  return checksum;
}

DeterministicMatchingCore::Book *DeterministicMatchingCore::find_book(
    const CoreInstrument &instrument) {
  const auto found = std::ranges::find_if(books_, [&](const Book& book) {
    return same_instrument(book.instrument, instrument);
  });
  return found == books_.end() ? nullptr : &*found;
}

const DeterministicMatchingCore::Book *DeterministicMatchingCore::find_book(
    const CoreInstrument &instrument) const {
  const auto found = std::ranges::find_if(books_, [&](const Book& book) {
    return same_instrument(book.instrument, instrument);
  });
  return found == books_.end() ? nullptr : &*found;
}

bool DeterministicMatchingCore::can_fully_fill(
    const CoreNewOrder& incoming, std::span<const RestingOrder> opposite_side) {
  // Admission is read-only: FOK and a full ROD side must never partially fill.
  std::int64_t unfilled = incoming.quantity.value();
  for (const RestingOrder& resting : opposite_side) {
    if (!crosses(incoming, resting.price)) {
      break;
    }
    if (resting.remaining.value() >= unfilled) {
      return true;
    }
    unfilled -= resting.remaining.value();
  }
  return false;
}

DeterministicMatchingCore::FillProgress DeterministicMatchingCore::execute_crossing_orders(
    const CoreNewOrder& incoming, std::vector<RestingOrder>& opposite_side) {
  FillProgress progress{.remaining = incoming.quantity.value()};
  TakerAveragePrice taker_average;
  std::int32_t match_index = 0;
  while (progress.remaining > 0 && !opposite_side.empty() &&
         crosses(incoming, opposite_side.front().price)) {
    RestingOrder &maker = opposite_side.front();
    const std::int64_t matched = std::min(progress.remaining, maker.remaining.value());
    CoreEvent event{};
    event.type = CoreEventType::kTradeExecuted;
    event.output_index = progress.output_index++;
    event.match_index = match_index++;
    event.source_command_id = incoming.command_id;
    event.maker_order_id = maker.order_id;
    event.maker_account_id = maker.account_id;
    event.taker_order_id = incoming.order_id;
    event.taker_account_id = incoming.account_id;
    event.instrument = incoming.instrument;
    event.maker_side = maker.side;
    event.taker_side = incoming.side;
    event.quantity = ShareQuantity(matched);
    event.price = maker.price;
    event.maker_cumulative_quantity =
        ShareQuantity(maker.original_quantity.value() - maker.remaining.value() + matched);
    event.maker_leaves_quantity = ShareQuantity(maker.remaining.value() - matched);
    event.taker_cumulative_quantity =
        ShareQuantity(incoming.quantity.value() - progress.remaining + matched);
    event.taker_leaves_quantity = ShareQuantity(progress.remaining - matched);
    event.maker_resulting_state = resulting_state(event.maker_leaves_quantity.value());
    event.taker_resulting_state = resulting_state(event.taker_leaves_quantity.value());
    event.maker_average_price = maker.price;
    taker_average.add(event.quantity, event.price, event.taker_cumulative_quantity);
    event.taker_average_price = taker_average.value();
    events_.push_back(event);
    progress.remaining -= matched;
    const std::int64_t maker_remaining = maker.remaining.value() - matched;
    if (maker_remaining == 0) {
      opposite_side.erase(opposite_side.begin());
    } else {
      maker.remaining = ShareQuantity(maker_remaining);
    }
  }
  return progress;
}

void DeterministicMatchingCore::rest_remainder(
    const CoreNewOrder& incoming, std::vector<RestingOrder>& same_side,
    const FillProgress& progress) {
  RestingOrder resting{.order_id = incoming.order_id,
                       .account_id = incoming.account_id,
                       .side = incoming.side,
                       .original_quantity = incoming.quantity,
                       .remaining = ShareQuantity(progress.remaining),
                       .price = incoming.limit_price,
                       .arrival_sequence = arrival_sequence_++};
  const auto before =
      std::ranges::find_if(same_side, [&](const RestingOrder& entry) {
        if (incoming.side == CoreSide::kBuy) {
          return resting.price.value() > entry.price.value() ||
                 (resting.price.value() == entry.price.value() &&
                  resting.arrival_sequence < entry.arrival_sequence);
        }
        return resting.price.value() < entry.price.value() ||
               (resting.price.value() == entry.price.value() &&
                resting.arrival_sequence < entry.arrival_sequence);
      });
  same_side.insert(before, resting);
  CoreEvent event{};
  event.type = CoreEventType::kOrderRested;
  event.output_index = progress.output_index;
  event.source_command_id = incoming.command_id;
  event.order_id = incoming.order_id;
  event.account_id = incoming.account_id;
  event.instrument = incoming.instrument;
  event.side = incoming.side;
  event.leaves_quantity = ShareQuantity(progress.remaining);
  event.price = incoming.limit_price;
  events_.push_back(event);
}

void DeterministicMatchingCore::cancel_remainder(
    const CoreNewOrder& incoming, const FillProgress& progress,
    CoreCancellationReason reason) {
  CoreEvent event{};
  event.type = CoreEventType::kOrderCancelled;
  event.output_index = progress.output_index;
  event.source_command_id = incoming.command_id;
  event.order_id = incoming.order_id;
  event.account_id = incoming.account_id;
  event.instrument = incoming.instrument;
  event.side = incoming.side;
  event.leaves_quantity = ShareQuantity(progress.remaining);
  event.cancellation_reason = reason;
  events_.push_back(event);
}

MatchingProcessResult DeterministicMatchingCore::process_new_order(
    const CoreCommand &command, Book &book) {
  const CoreNewOrder &incoming = command.new_order();
  if (incoming.quantity.value() <= 0 ||
      (incoming.order_type == CoreOrderType::kLimit && incoming.limit_price.value() <= 0)) {
    return MatchingProcessResult::kInvalidCommand;
  }
  std::vector<RestingOrder> &same_side =
      incoming.side == CoreSide::kBuy ? book.buys : book.sells;
  std::vector<RestingOrder> &opposite_side =
      incoming.side == CoreSide::kBuy ? book.sells : book.buys;
  const bool may_rest = incoming.order_type == CoreOrderType::kLimit &&
                        incoming.time_in_force == CoreTimeInForce::kRod;
  const bool resting_side_full = may_rest &&
      same_side.size() == maximum_resting_orders_per_instrument_;
  if ((resting_side_full || incoming.time_in_force == CoreTimeInForce::kFok) &&
      !can_fully_fill(incoming, opposite_side)) {
    if (resting_side_full) {
      return MatchingProcessResult::kOrderBookFull;
    }
    cancel_remainder(incoming, FillProgress{.remaining = incoming.quantity.value()},
                     CoreCancellationReason::kFokNotFilled);
    return MatchingProcessResult::kApplied;
  }

  const FillProgress progress = execute_crossing_orders(incoming, opposite_side);
  if (progress.remaining == 0) {
    return MatchingProcessResult::kApplied;
  }
  if (may_rest) {
    rest_remainder(incoming, same_side, progress);
  } else {
    cancel_remainder(incoming, progress,
                     incoming.time_in_force == CoreTimeInForce::kFok
                         ? CoreCancellationReason::kFokNotFilled
                         : CoreCancellationReason::kIocRemainder);
  }
  return MatchingProcessResult::kApplied;
}

MatchingProcessResult DeterministicMatchingCore::process_cancel_order(
    const CoreCommand &command, Book &book) {
  const CoreCancelOrder &cancel = command.cancel_order();
  std::vector<RestingOrder> &orders = cancel.side == CoreSide::kBuy ? book.buys : book.sells;
  const auto found =
      std::ranges::find_if(orders, [&](const RestingOrder& entry) {
        return entry.order_id == cancel.order_id;
      });
  if (found == orders.end()) {
    return MatchingProcessResult::kApplied;
  }
  if (found->account_id != cancel.account_id) {
    return MatchingProcessResult::kInvalidCommand;
  }
  CoreEvent event{};
  event.type = CoreEventType::kOrderCancelled;
  event.output_index = 0;
  event.source_command_id = cancel.command_id;
  event.order_id = cancel.order_id;
  event.account_id = cancel.account_id;
  event.instrument = cancel.instrument;
  event.side = cancel.side;
  event.leaves_quantity = found->remaining;
  event.cancellation_reason = CoreCancellationReason::kUserRequest;
  events_.push_back(event);
  orders.erase(found);
  return MatchingProcessResult::kApplied;
}

void DeterministicMatchingCore::process_close_barrier(const CoreCommand &command) {
  std::int32_t output_index = 0;
  for (Book &book : books_) {
    const auto expire = [&](std::vector<RestingOrder> &orders) {
      for (const RestingOrder &resting : orders) {
        CoreEvent event{};
        event.type = CoreEventType::kOrderExpired;
        event.output_index = output_index++;
        event.source_command_id = command.command_id;
        event.order_id = resting.order_id;
        event.account_id = resting.account_id;
        event.instrument = book.instrument;
        event.side = resting.side;
        event.leaves_quantity = resting.remaining;
        event.cancellation_reason = CoreCancellationReason::kSessionExpired;
        events_.push_back(event);
      }
      orders.clear();
    };
    expire(book.buys);
    expire(book.sells);
  }
}

} // namespace simplematch::matching
