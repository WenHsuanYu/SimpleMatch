#include "simplematch/matching/config/market_reference_artifact.hpp"

#include <openssl/evp.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <nlohmann/json.hpp>
#include <set>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/config/matching_topology_profile.hpp"

namespace simplematch::matching {
namespace {

constexpr std::string_view kReady = "MARKET_REFERENCE_ARTIFACT_READY";
constexpr std::string_view kDigestFailure =
    "MARKET_REFERENCE_ARTIFACT_DIGEST_FAILURE";
constexpr std::string_view kInvalid = "MARKET_REFERENCE_ARTIFACT_INVALID";
constexpr std::size_t kRoutingFieldCount = 3;
constexpr std::size_t kPriceBandFieldCount = 3;
constexpr std::size_t kSha256HexLength = 64;
constexpr unsigned int kSha256DigestLength = 32;
constexpr int kHexNibbleBits = 4;
constexpr int kHexLowNibbleMask = 0x0F;

using Json = nlohmann::json;

std::string sha256(std::string_view content) {
  using Context = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
  const Context context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1 ||
      EVP_DigestUpdate(context.get(), content.data(), content.size()) != 1) {
    return {};
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int digest_size = 0;
  if (EVP_DigestFinal_ex(context.get(), digest.data(), &digest_size) != 1 ||
      digest_size != kSha256DigestLength) {
    return {};
  }
  constexpr std::string_view kHex = "0123456789abcdef";
  std::string encoded;
  encoded.reserve(kSha256HexLength);
  for (std::size_t index = 0; index < digest_size; ++index) {
    encoded.push_back(kHex[digest.at(index) >> kHexNibbleBits]);
    encoded.push_back(kHex[digest.at(index) & kHexLowNibbleMask]);
  }
  return encoded;
}

bool is_string(const Json &value, const char *field) {
  return value.contains(field) && value.at(field).is_string() &&
         !value.at(field).get_ref<const std::string &>().empty();
}

bool is_integer(const Json &value, const char *field) {
  return value.contains(field) && value.at(field).is_number_integer();
}

std::string instrument_key(const Json &instrument) {
  if (!instrument.is_object() || !is_string(instrument, "venueMic") ||
      !is_string(instrument, "symbol")) {
    return {};
  }
  return instrument.at("venueMic").get<std::string>() + '\x1f' +
         instrument.at("symbol").get<std::string>();
}

bool valid_metadata(const Json &metadata, std::string_view expected_trading_day) {
  return metadata.is_object() && is_integer(metadata, "schemaVersion") &&
         metadata.at("schemaVersion") == 1 && is_string(metadata, "releaseState") &&
         metadata.at("releaseState") == "FINAL" &&
         is_string(metadata, "tradingDay") &&
         metadata.at("tradingDay") == expected_trading_day &&
         is_string(metadata, "routingAlgorithmVersion") &&
         metadata.contains("sourceProvenance") &&
         metadata.at("sourceProvenance").is_array() &&
         !metadata.at("sourceProvenance").empty();
}

bool valid_market_rules(const Json &market_rules) {
  return market_rules.is_object() && is_string(market_rules, "ruleSetVersion") &&
         market_rules.at("ruleSetVersion") == "phase1-tw-cash-v1" &&
         is_string(market_rules, "currency") && market_rules.at("currency") == "TWD" &&
         market_rules.contains("rules") && market_rules.at("rules").is_array() &&
         market_rules.contains("tickTables") && market_rules.at("tickTables").is_array();
}

bool valid_price_band(const Json &price_band) {
  return price_band.is_object() &&
         price_band.size() == kPriceBandFieldCount &&
         is_integer(price_band, "referencePriceUnits") &&
         is_integer(price_band, "lowerPriceLimitUnits") &&
         is_integer(price_band, "upperPriceLimitUnits") &&
         price_band.at("lowerPriceLimitUnits").get<std::int64_t>() > 0 &&
         price_band.at("lowerPriceLimitUnits").get<std::int64_t>() <
             price_band.at("referencePriceUnits").get<std::int64_t>() &&
         price_band.at("referencePriceUnits").get<std::int64_t>() <
             price_band.at("upperPriceLimitUnits").get<std::int64_t>();
}

bool valid_eligible_instrument(const Json &instrument) {
  return is_string(instrument, "marketRuleId") &&
         instrument.at("marketRuleId") == "regular-board-common-stock" &&
         instrument.contains("priceBand") &&
         valid_price_band(instrument.at("priceBand"));
}

bool validate_instruments(const Json &snapshot,
                          std::set<std::string> *eligible_instruments) {
  if (!snapshot.is_object() || !snapshot.contains("instruments") ||
      !snapshot.at("instruments").is_array()) {
    return false;
  }
  std::set<std::string> all_instruments;
  for (const auto &instrument : snapshot.at("instruments")) {
    const auto key = instrument_key(instrument);
    if (key.empty() || !all_instruments.insert(key).second ||
        !is_string(instrument, "eligibility")) {
      return false;
    }
    const auto eligibility = instrument.at("eligibility").get<std::string>();
    if (eligibility == "ELIGIBLE") {
      if (!valid_eligible_instrument(instrument)) {
        return false;
      }
      eligible_instruments->insert(key);
    } else if (eligibility != "UNSUPPORTED" ||
               !is_string(instrument, "ineligibilityReason") ||
               (instrument.contains("priceBand") &&
                !instrument.at("priceBand").is_null())) {
      return false;
    }
  }
  return !eligible_instruments->empty();
}

bool validate_routes(const Json &routing_policy,
                     const Json &metadata,
                     const std::set<std::string> &eligible_instruments,
                     MatchingTopologyProfile profile) {
  const auto partition_count = matching_partition_count(profile);
  if (!routing_policy.is_object() ||
      partition_count == 0 ||
      routing_policy.size() != kRoutingFieldCount ||
      !is_string(routing_policy, "algorithmVersion") ||
      routing_policy.at("algorithmVersion") !=
          metadata.at("routingAlgorithmVersion") ||
      !is_integer(routing_policy, "partitionCount") ||
      routing_policy.at("partitionCount") != partition_count ||
      !routing_policy.contains("assignments") ||
      !routing_policy.at("assignments").is_array()) {
    return false;
  }
  std::set<std::string> routed_instruments;
  for (const auto &assignment : routing_policy.at("assignments")) {
    const auto key = instrument_key(assignment);
    if (key.empty() || !is_integer(assignment, "partitionId")) {
      return false;
    }
    const auto &partition_id = assignment.at("partitionId");
    if (partition_id < 0 || partition_id >= partition_count) {
      return false;
    }
    if (!eligible_instruments.contains(key) ||
        !routed_instruments.insert(key).second) {
      return false;
    }
  }
  return routed_instruments == eligible_instruments;
}

bool valid_artifact(const Json &artifact, std::string_view expected_trading_day,
                    MatchingTopologyProfile profile) {
  if (!artifact.is_object() || !artifact.contains("metadata") ||
      !artifact.contains("marketRules") || !artifact.contains("marketSnapshot") ||
      !artifact.contains("routingPolicy") ||
      !valid_metadata(artifact.at("metadata"), expected_trading_day) ||
      !valid_market_rules(artifact.at("marketRules"))) {
    return false;
  }
  std::set<std::string> eligible_instruments;
  return validate_instruments(artifact.at("marketSnapshot"),
                              &eligible_instruments) &&
         validate_routes(artifact.at("routingPolicy"), artifact.at("metadata"),
                         eligible_instruments, profile);
}

} // namespace

MarketReferenceArtifactDecision MarketReferenceArtifactLoader::load(
    std::string_view artifact_json, std::string_view expected_trading_day,
    MatchingTopologyProfile profile) {
  const auto artifact = Json::parse(artifact_json, nullptr, false);
  if (artifact.is_discarded() ||
      !valid_artifact(artifact, expected_trading_day, profile)) {
    return {.action = MarketReferenceArtifactAction::kStop,
            .reason = std::string(kInvalid),
            .content_sha256 = {}};
  }
  auto digest = sha256(artifact_json);
  if (digest.empty()) {
    return {.action = MarketReferenceArtifactAction::kStop,
            .reason = std::string(kDigestFailure),
            .content_sha256 = {}};
  }
  return {.action = MarketReferenceArtifactAction::kProceed,
          .reason = std::string(kReady),
          .content_sha256 = std::move(digest)};
}

} // namespace simplematch::matching
