#pragma once

#include "simplematch/matching/config/matching_topology_profile.hpp"

#include <string>
#include <string_view>

namespace simplematch::matching {

enum class MarketReferenceArtifactAction { kProceed, kStop };

/** Result of verifying the final startup artifact before Matching may own a partition. */
struct MarketReferenceArtifactDecision {
  MarketReferenceArtifactAction action;
  std::string reason;
  std::string content_sha256;

  bool operator==(const MarketReferenceArtifactDecision &) const = default;
};

/** Validates the shared JSON artifact and derives its content identity before native startup. */
class MarketReferenceArtifactLoader {
public:
 [[nodiscard]] static MarketReferenceArtifactDecision load(
     std::string_view artifact_json, std::string_view expected_trading_day,
     MatchingTopologyProfile profile = MatchingTopologyProfile::kFivePartitions);
};

} // namespace simplematch::matching
