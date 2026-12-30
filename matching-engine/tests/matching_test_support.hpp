#pragma once

#include "checked_optional.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

#include <string_view>

namespace simplematch::matching::test_support {

inline CoreUuid uuid(std::string_view value) {
  return checked_optional(CoreUuid::parse(value));
}

inline CoreInstrument instrument() {
  return checked_optional(CoreInstrument::create("XTAI", "2330"));
}

inline MatchingCommandContext context() {
  return checked_optional(MatchingCommandContext::create(
      MatchingCommandContext::ArtifactIdentityView{
          "2026-08-11:559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2"},
      MatchingCommandContext::TradingSessionIdView{"2026-08-11-regular"},
      MatchingCommandContext::RoutingAlgorithmVersionView{"stable-least-loaded-v1"},
      0));
}

} // namespace simplematch::matching::test_support
