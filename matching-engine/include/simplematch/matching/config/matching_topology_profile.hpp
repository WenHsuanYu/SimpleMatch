#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace simplematch::matching {

/** Supported immutable Matching topology dimensions. */
enum class MatchingTopologyProfile : std::uint8_t {
  kFivePartitions,
  kFifteenPartitions,
};

inline constexpr std::int32_t kFivePartitionCount = 5;
inline constexpr std::int32_t kFifteenPartitionCount = 15;

[[nodiscard]] constexpr std::int32_t matching_partition_count(
    MatchingTopologyProfile profile) noexcept {
  switch (profile) {
    case MatchingTopologyProfile::kFivePartitions:
      return kFivePartitionCount;
    case MatchingTopologyProfile::kFifteenPartitions:
      return kFifteenPartitionCount;
  }
  return 0;
}


[[nodiscard]] constexpr std::optional<MatchingTopologyProfile>
parse_matching_topology_profile(std::string_view name) noexcept {
  if (name == "FIVE_PARTITIONS") {
    return MatchingTopologyProfile::kFivePartitions;
  }
  if (name == "FIFTEEN_PARTITIONS") {
    return MatchingTopologyProfile::kFifteenPartitions;
  }
  return std::nullopt;
}

[[nodiscard]] constexpr bool valid_matching_partition(
    MatchingTopologyProfile profile, std::int32_t partition) noexcept {
  return partition >= 0 &&
         partition < matching_partition_count(profile);
}

}  // namespace simplematch::matching
