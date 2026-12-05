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
             "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943",
             "2026-08-11-regular",
             "stable-least-loaded-v1",
             0));
}

} // namespace simplematch::matching::test_support
