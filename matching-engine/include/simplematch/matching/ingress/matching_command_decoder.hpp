#pragma once

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace simplematch::matching {

enum class MatchingCommandDecodeError {
  kNone,
  kInvalidPayload,
  kInvalidHeader,
  kInvalidArtifactIdentity,
  kInvalidCommand
};

/** Open-Barrier-only pins that stay outside the single-writer command value. */
struct MatchingCommandMetadata {
  std::int32_t command_schema_version{};
  std::int32_t event_schema_version{};
  std::int32_t event_identity_version{};
  std::string matching_image_digest;
};

/** Result of translating one protobuf command into the fixed-value matching-core boundary. */
struct MatchingCommandDecodeResult {
  MatchingCommandDecodeError error{MatchingCommandDecodeError::kInvalidPayload};
  CoreCommand command;
  MatchingCommandMetadata metadata;

  [[nodiscard]] bool accepted() const {
    return error == MatchingCommandDecodeError::kNone;
  }
};

/** Decodes and validates final matching.commands protobuf bytes outside the matching hot path. */
class MatchingCommandDecoder {
public:
  explicit MatchingCommandDecoder(
      MatchingTopologyProfile profile =
          MatchingTopologyProfile::kStandardFifteenOneFifty) noexcept
      : profile_(profile) {}

  [[nodiscard]] MatchingCommandDecodeResult decode(std::string_view payload) const;

private:
  MatchingTopologyProfile profile_;
};

} // namespace simplematch::matching
