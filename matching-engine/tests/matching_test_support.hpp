#pragma once

#include "simplematch/matching/core/deterministic_matching_core.hpp"

#include <optional>
#include <string_view>
#include <utility>

namespace simplematch::matching::test_support {

// Keep fatal test assertions at call sites and make access explicit.
template <typename Optional>
[[nodiscard]] decltype(auto) checked_optional(Optional& value) {
  if (!value.has_value()) {
    throw std::bad_optional_access{};
  }
  return *value;
}

template <typename T>
[[nodiscard]] T checked_optional(std::optional<T>&& value) {
  if (!value.has_value()) {
    throw std::bad_optional_access{};
  }
  return *std::move(value);
}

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
