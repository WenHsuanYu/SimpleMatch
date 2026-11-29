#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace simplematch::matching {

/** The two approved, environment-bound Matching topologies. */
enum class MatchingTopologyProfile : std::uint8_t {
  kLocalFiveFourHundred,
  kStandardFifteenOneFifty,
};

struct MatchingTopologyLimits {
  std::int32_t partition_count;
  std::size_t maximum_books_per_owner;
  std::size_t input_capacity;
  std::size_t output_capacity;
  std::size_t maximum_pending_publications;
  std::size_t maximum_distinct_commands;
  std::size_t maximum_resting_orders_per_side;
};

inline constexpr MatchingTopologyLimits kLocalFiveFourHundredLimits{
    .partition_count = 5,
    .maximum_books_per_owner = 400,
    .input_capacity = 1024,
    .output_capacity = 1'048'576,
    .maximum_pending_publications = 819'201,
    .maximum_distinct_commands = 1'000'000,
    .maximum_resting_orders_per_side = 1024,
};

inline constexpr MatchingTopologyLimits kStandardFifteenOneFiftyLimits{
    .partition_count = 15,
    .maximum_books_per_owner = 150,
    .input_capacity = 1024,
    .output_capacity = 524'288,
    .maximum_pending_publications = 524'288,
    .maximum_distinct_commands = 500'000,
    .maximum_resting_orders_per_side = 1024,
};

[[nodiscard]] constexpr MatchingTopologyLimits matching_topology_limits(
    MatchingTopologyProfile profile) noexcept {
  switch (profile) {
    case MatchingTopologyProfile::kLocalFiveFourHundred:
      return kLocalFiveFourHundredLimits;
    case MatchingTopologyProfile::kStandardFifteenOneFifty:
      return kStandardFifteenOneFiftyLimits;
  }
  return {};
}

[[nodiscard]] constexpr std::optional<MatchingTopologyProfile>
parse_matching_topology_profile(std::string_view name) noexcept {
  if (name == "LOCAL_5_400") {
    return MatchingTopologyProfile::kLocalFiveFourHundred;
  }
  if (name == "STANDARD_15_150") {
    return MatchingTopologyProfile::kStandardFifteenOneFifty;
  }
  return std::nullopt;
}

[[nodiscard]] constexpr bool valid_matching_partition(
    MatchingTopologyProfile profile, std::int32_t partition) noexcept {
  return partition >= 0 &&
         partition < matching_topology_limits(profile).partition_count;
}

}  // namespace simplematch::matching
