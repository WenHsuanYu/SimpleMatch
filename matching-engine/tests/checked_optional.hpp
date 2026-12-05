#pragma once

#include <optional>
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

} // namespace simplematch::matching::test_support
