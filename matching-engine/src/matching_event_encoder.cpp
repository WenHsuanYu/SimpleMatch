#include "simplematch/matching/runtime/matching_event_encoder.hpp"

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/v1/common.pb.h"
#include "simplematch/v1/matching.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

namespace simplematch::matching {
namespace {

constexpr std::size_t kSha256HexLength = 64;
constexpr std::size_t kEventKeyByteLength = 20;
constexpr std::size_t kUuidByteLength = 16;
constexpr std::string_view kHex = "0123456789abcdef";
constexpr std::size_t kCanonicalUuidTextLength = 36;
constexpr std::size_t kUuidFirstHyphenBytePosition = 4;
constexpr std::size_t kUuidSecondHyphenBytePosition = 6;
constexpr std::size_t kUuidThirdHyphenBytePosition = 8;
constexpr std::size_t kUuidFourthHyphenBytePosition = 10;
constexpr int kHexLowNibbleMask = 0x0F;
constexpr int kHexNibbleBits = 4;
constexpr int kMostSignificantIntByteIndex = 3;
constexpr int kBitsPerByte = std::numeric_limits<std::uint8_t>::digits;
constexpr unsigned int kByteMask = 0xFFU;

struct ArtifactParts {
  std::string_view trading_day;
  std::string_view content_sha256;
};

std::array<unsigned char, kEventKeyByteLength> encode_event_key(
    const CoreUuid &command_id, std::int32_t output_index) {
  std::array<unsigned char, kEventKeyByteLength> key{};
  std::memcpy(key.data(), command_id.bytes.data(), kUuidByteLength);
  const auto unsigned_index = static_cast<std::uint32_t>(output_index);
  for (int byte = 0; byte <= kMostSignificantIntByteIndex; ++byte) {
    const int shift = (kMostSignificantIntByteIndex - byte) * kBitsPerByte;
    key.at(kUuidByteLength + static_cast<std::size_t>(byte)) =
        static_cast<unsigned char>((unsigned_index >> shift) & kByteMask);
  }
  return key;
}

template <std::size_t Size>
std::string raw_bytes(const std::array<unsigned char, Size> &value) {
  std::string bytes(value.size(), '\0');
  std::memcpy(bytes.data(), value.data(), value.size());
  return bytes;
}

std::optional<ArtifactParts> artifact_parts(std::string_view identity) {
  const auto separator = identity.find(':');
  if (separator == std::string_view::npos || separator == 0 ||
      separator + 1 + kSha256HexLength != identity.size()) {
    return std::nullopt;
  }
  const std::string_view sha256 = identity.substr(separator + 1);
  const bool canonical = std::ranges::all_of(sha256, [](unsigned char value) {
    return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f');
  });
  if (!canonical) {
    return std::nullopt;
  }
  return ArtifactParts{.trading_day = identity.substr(0, separator),
                       .content_sha256 = sha256};
}

std::string uuid_text(const CoreUuid &value) {
  std::string encoded;
  encoded.reserve(kCanonicalUuidTextLength);
  for (std::size_t index = 0; index < value.bytes.size(); ++index) {
    if (index == kUuidFirstHyphenBytePosition ||
        index == kUuidSecondHyphenBytePosition ||
        index == kUuidThirdHyphenBytePosition ||
        index == kUuidFourthHyphenBytePosition) {
      encoded.push_back('-');
    }
    encoded.push_back(kHex[value.bytes.at(index) >> kHexNibbleBits]);
    encoded.push_back(kHex[value.bytes.at(index) & kHexLowNibbleMask]);
  }
  return encoded;
}

std::string instrument_venue(const CoreInstrument &instrument) {
  return {instrument.venue.data(), instrument.venue.size()};
}

std::string instrument_symbol(const CoreInstrument &instrument) {
  return {instrument.symbol.data(), instrument.symbol_length};
}

simplematch::v1::Side side(CoreSide value) {
  return value == CoreSide::kBuy ? simplematch::v1::SIDE_BUY
                                 : simplematch::v1::SIDE_SELL;
}

simplematch::v1::matching::TradeLegState trade_leg_state(CoreTradeLegState value) {
  return value == CoreTradeLegState::kFilled
             ? simplematch::v1::matching::TRADE_LEG_STATE_FILLED
             : simplematch::v1::matching::TRADE_LEG_STATE_PARTIALLY_FILLED;
}

bool valid_trade_leg_state(CoreTradeLegState state, std::int64_t leaves_quantity) {
  return (leaves_quantity == 0 && state == CoreTradeLegState::kFilled) ||
         (leaves_quantity > 0 && state == CoreTradeLegState::kPartiallyFilled);
}

std::optional<simplematch::v1::matching::MatchingEventType> event_type(
    CoreEventType value) {
  using WireEventType = simplematch::v1::matching::MatchingEventType;
  switch (value) {
    case CoreEventType::kOrderRested:
      return WireEventType::MATCHING_EVENT_TYPE_ORDER_RESTED;
    case CoreEventType::kTradeExecuted:
      return WireEventType::MATCHING_EVENT_TYPE_TRADE_EXECUTED;
    case CoreEventType::kOrderCancelled:
      return WireEventType::MATCHING_EVENT_TYPE_ORDER_CANCELLED;
    case CoreEventType::kOrderExpired:
      return WireEventType::MATCHING_EVENT_TYPE_ORDER_EXPIRED;
  }
  return std::nullopt;
}

std::optional<simplematch::v1::CancellationReason> cancellation_reason(
    CoreCancellationReason value) {
  using WireReason = simplematch::v1::CancellationReason;
  switch (value) {
    case CoreCancellationReason::kUserRequest:
      return WireReason::CANCELLATION_REASON_USER_REQUEST;
    case CoreCancellationReason::kIocRemainder:
      return WireReason::CANCELLATION_REASON_IOC_REMAINDER;
    case CoreCancellationReason::kFokNotFilled:
      return WireReason::CANCELLATION_REASON_FOK_NOT_FILLED;
    case CoreCancellationReason::kSessionExpired:
      return WireReason::CANCELLATION_REASON_SESSION_EXPIRED;
    case CoreCancellationReason::kNone:
      return std::nullopt;
  }
  return std::nullopt;
}

void set_instrument(
    const CoreInstrument &instrument,
    simplematch::v1::VenueInstrument *wire) {
  wire->set_venue_mic(instrument_venue(instrument));
  wire->set_symbol(instrument_symbol(instrument));
}

bool valid_trade(const CoreEvent &event) {
  return event.quantity.value() > 0 && event.price.value() > 0 &&
         event.executed_at_unix_ms.has_value() && *event.executed_at_unix_ms >= 0 &&
         event.maker_order_id != event.taker_order_id && event.maker_side != event.taker_side &&
         event.maker_cumulative_quantity.value() >= event.quantity.value() &&
         event.taker_cumulative_quantity.value() >= event.quantity.value() &&
         event.maker_leaves_quantity.value() >= 0 && event.taker_leaves_quantity.value() >= 0 &&
         event.maker_average_price.value() > 0 && event.taker_average_price.value() > 0 &&
         valid_trade_leg_state(event.maker_resulting_state, event.maker_leaves_quantity.value()) &&
         valid_trade_leg_state(event.taker_resulting_state, event.taker_leaves_quantity.value());
}

bool serialize_deterministically(
    const simplematch::v1::matching::MatchingEvent &wire,
    std::string *value) {
  google::protobuf::io::StringOutputStream stream(value);
  google::protobuf::io::CodedOutputStream output(&stream);
  output.SetSerializationDeterministic(true);
  return wire.SerializeToCodedStream(&output) && !output.HadError();
}

} // namespace

std::optional<MatchingEventRecord> MatchingEventEncoder::encode(
    const MatchingCommandContext &context,
    std::int64_t source_input_offset,
    const CoreEvent &event) {
  if (context.artifact_identity.length >
          context.artifact_identity.bytes.size() ||
      context.trading_session_id.length >
          context.trading_session_id.bytes.size() ||
      context.routing_algorithm_version.length >
          context.routing_algorithm_version.bytes.size() ||
      event.instrument.symbol_length == 0 ||
      event.instrument.symbol_length > event.instrument.symbol.size()) {
    return std::nullopt;
  }
  if (source_input_offset < 0 || event.output_index < 0 ||
      context.partition_id < 0 || context.trading_session_id.empty()) {
    return std::nullopt;
  }
  const auto artifact = artifact_parts(context.artifact_identity.view());
  const auto decoded_event_type = event_type(event.type);
  if (!artifact.has_value() || !decoded_event_type.has_value()) {
    return std::nullopt;
  }

  const std::string event_id_bytes =
      raw_bytes(encode_event_key(event.source_command_id, event.output_index));

  simplematch::v1::matching::MatchingEvent wire;
  wire.set_schema_version(1);
  wire.set_event_id(event_id_bytes);
  wire.set_trading_session_id(std::string(context.trading_session_id.view()));
  wire.set_partition_id(context.partition_id);
  wire.set_source_command_id(uuid_text(event.source_command_id));
  wire.set_source_input_offset(source_input_offset);
  wire.set_output_index(event.output_index);
  wire.mutable_artifact_identity()->set_trading_day(artifact->trading_day);
  wire.mutable_artifact_identity()->set_content_sha256(artifact->content_sha256);
  wire.set_routing_algorithm_version(std::string(context.routing_algorithm_version.view()));
  wire.set_event_type(*decoded_event_type);

  switch (event.type) {
    case CoreEventType::kOrderRested: {
      if (event.leaves_quantity.value() <= 0 || event.price.value() <= 0) {
        return std::nullopt;
      }
      auto *rested = wire.mutable_order_rested();
      rested->set_order_id(uuid_text(event.order_id));
      rested->set_account_id(uuid_text(event.account_id));
      set_instrument(event.instrument, rested->mutable_instrument());
      rested->set_side(side(event.side));
      rested->set_leaves_quantity_shares(event.leaves_quantity.value());
      rested->set_resting_price_units(event.price.value());
      break;
    }
    case CoreEventType::kTradeExecuted: {
      if (!event.executed_at_unix_ms.has_value() || !valid_trade(event)) {
        return std::nullopt;
      }
      const std::int64_t executed_at_unix_ms = *event.executed_at_unix_ms;
      auto *trade = wire.mutable_trade_executed();
      set_instrument(event.instrument, trade->mutable_instrument());
      trade->set_aggressor_side(side(event.taker_side));
      trade->set_quantity_shares(event.quantity.value());
      trade->set_price_units(event.price.value());
      trade->set_executed_at_unix_ms(executed_at_unix_ms);
      auto *maker = trade->mutable_maker();
      maker->set_order_id(uuid_text(event.maker_order_id));
      maker->set_account_id(uuid_text(event.maker_account_id));
      maker->set_side(side(event.maker_side));
      maker->set_cumulative_quantity_shares(event.maker_cumulative_quantity.value());
      maker->set_leaves_quantity_shares(event.maker_leaves_quantity.value());
      maker->set_average_price_units(event.maker_average_price.value());
      maker->set_resulting_state(trade_leg_state(event.maker_resulting_state));
      auto *taker = trade->mutable_taker();
      taker->set_order_id(uuid_text(event.taker_order_id));
      taker->set_account_id(uuid_text(event.taker_account_id));
      taker->set_side(side(event.taker_side));
      taker->set_cumulative_quantity_shares(event.taker_cumulative_quantity.value());
      taker->set_leaves_quantity_shares(event.taker_leaves_quantity.value());
      taker->set_average_price_units(event.taker_average_price.value());
      taker->set_resulting_state(trade_leg_state(event.taker_resulting_state));
      break;
    }
    case CoreEventType::kOrderCancelled:
    case CoreEventType::kOrderExpired: {
      const auto reason = cancellation_reason(event.cancellation_reason);
      if (!reason.has_value() || event.leaves_quantity.value() <= 0) {
        return std::nullopt;
      }
      auto *terminal = event.type == CoreEventType::kOrderCancelled
                           ? wire.mutable_order_cancelled()
                           : wire.mutable_order_expired();
      terminal->set_order_id(uuid_text(event.order_id));
      terminal->set_account_id(uuid_text(event.account_id));
      set_instrument(event.instrument, terminal->mutable_instrument());
      terminal->set_side(side(event.side));
      terminal->set_leaves_quantity_shares(event.leaves_quantity.value());
      terminal->set_reason(*reason);
      break;
    }
  }

  std::string value;
  if (!serialize_deterministically(wire, &value)) {
    return std::nullopt;
  }
  return MatchingEventRecord{.key = event_id_bytes,
                             .partition_id = context.partition_id,
                             .source_input_offset = source_input_offset,
                             .output_index = event.output_index,
                             .value = std::move(value)};
}

} // namespace simplematch::matching
