#include "simplematch/matching/config/market_reference_artifact.hpp"

#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <nlohmann/json.hpp>
#include <set>
#include <string>
#include <string_view>

#include "simplematch/matching/config/matching_topology_profile.hpp"

namespace simplematch::matching {
namespace {

constexpr std::string_view kReady = "MARKET_REFERENCE_ARTIFACT_READY";
constexpr std::string_view kChecksumInvalid =
    "MARKET_REFERENCE_ARTIFACT_CHECKSUM_INVALID";
constexpr std::string_view kChecksumMismatch =
    "MARKET_REFERENCE_ARTIFACT_CHECKSUM_MISMATCH";
constexpr std::string_view kInvalid = "MARKET_REFERENCE_ARTIFACT_INVALID";
constexpr std::size_t kMaximumPartitionCount = static_cast<std::size_t>(
    matching_topology_limits(MatchingTopologyProfile::kStandardFifteenOneFifty)
        .partition_count);
constexpr std::size_t kSha256HexLength = 64;
constexpr unsigned int kSha256DigestLength = 32;
constexpr int kHexNibbleBits = 4;
constexpr int kHexLowNibbleMask = 0x0F;

using Json = nlohmann::json;

std::string trim(std::string_view value) {
  std::size_t first = 0;
  while (first < value.size() &&
         (std::isspace(static_cast<unsigned char>(value[first])) != 0)) {
    ++first;
  }
  std::size_t last = value.size();
  while (last > first &&
         (std::isspace(static_cast<unsigned char>(value[last - 1])) != 0)) {
    --last;
  }
  return std::string(value.substr(first, last - first));
}

bool is_lower_sha256(std::string_view value) {
  return value.size() == kSha256HexLength &&
         std::ranges::all_of(value, [](unsigned char character) {
           return (character >= '0' && character <= '9') ||
                  (character >= 'a' && character <= 'f');
         });
}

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

bool valid_eligible_instrument(const Json &instrument) {
  return is_string(instrument, "marketRuleId") &&
         instrument.at("marketRuleId") == "regular-board-common-stock" &&
         is_integer(instrument, "referencePriceUnits") &&
         is_integer(instrument, "lowerPriceLimitUnits") &&
         is_integer(instrument, "upperPriceLimitUnits") &&
         instrument.at("lowerPriceLimitUnits").get<std::int64_t>() <
             instrument.at("referencePriceUnits").get<std::int64_t>() &&
         instrument.at("referencePriceUnits").get<std::int64_t>() <
             instrument.at("upperPriceLimitUnits").get<std::int64_t>();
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
               !is_string(instrument, "ineligibilityReason")) {
      return false;
    }
  }
  return !eligible_instruments->empty();
}

bool validate_routes(const Json &routing_policy,
                     const Json &metadata,
                     const std::set<std::string> &eligible_instruments,
                     MatchingTopologyProfile profile) {
  const auto limits = matching_topology_limits(profile);
  if (!routing_policy.is_object() ||
      !is_string(routing_policy, "algorithmVersion") ||
      routing_policy.at("algorithmVersion") !=
          metadata.at("routingAlgorithmVersion") ||
      !is_integer(routing_policy, "partitionCount") ||
      routing_policy.at("partitionCount") != limits.partition_count ||
      !is_integer(routing_policy, "maximumInstrumentsPerPartition") ||
      routing_policy.at("maximumInstrumentsPerPartition") !=
          limits.maximum_books_per_owner ||
      !routing_policy.contains("assignments") ||
      !routing_policy.at("assignments").is_array()) {
    return false;
  }
  std::array<std::size_t, kMaximumPartitionCount> loads{};
  std::set<std::string> routed_instruments;
  for (const auto &assignment : routing_policy.at("assignments")) {
    const auto key = instrument_key(assignment);
    if (key.empty() || !is_integer(assignment, "partitionId")) {
      return false;
    }
    const auto &partition_id = assignment.at("partitionId");
    if (partition_id < 0 || partition_id >= limits.partition_count) {
      return false;
    }
    const auto partition = partition_id.get<std::int32_t>();
    if (!eligible_instruments.contains(key) ||
        !routed_instruments.insert(key).second ||
        ++loads.at(static_cast<std::size_t>(partition)) >
            limits.maximum_books_per_owner) {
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
    std::string_view artifact_json, std::string_view external_checksum,
    std::string_view expected_trading_day) const {
  return load(artifact_json, external_checksum, expected_trading_day,
              MatchingTopologyProfile::kStandardFifteenOneFifty);
}

MarketReferenceArtifactDecision MarketReferenceArtifactLoader::load(
    std::string_view artifact_json, std::string_view external_checksum,
    std::string_view expected_trading_day, MatchingTopologyProfile profile) {
  const auto checksum = trim(external_checksum);
  if (!is_lower_sha256(checksum)) {
    return {.action = MarketReferenceArtifactAction::kStop,
            .reason = std::string(kChecksumInvalid)};
  }
  if (sha256(artifact_json) != checksum) {
    return {.action = MarketReferenceArtifactAction::kStop,
            .reason = std::string(kChecksumMismatch)};
  }
  const auto artifact = Json::parse(artifact_json, nullptr, false);
  if (artifact.is_discarded() ||
      !valid_artifact(artifact, expected_trading_day, profile)) {
    return {.action = MarketReferenceArtifactAction::kStop,
            .reason = std::string(kInvalid)};
  }
  return {.action = MarketReferenceArtifactAction::kProceed,
          .reason = std::string(kReady)};
}

} // namespace simplematch::matching
