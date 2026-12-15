#include "simplematch/matching/ingress/matching_command_decoder.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kFixturePartitionId = 3;
constexpr auto kLocalFixturePartitionId = 4;

constexpr auto kFixtureOrderShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr std::size_t kSha256HexDigitCount = 64;
constexpr std::int32_t kLocalPartitionCount = 5;
constexpr std::int32_t kStandardPartitionCount = 15;
constexpr std::int32_t kLastStandardPartitionId = 14;

constexpr std::string_view kArtifactSha256 =
    "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";

simplematch::matching::runtime::v1::MatchingCommand valid_new_order() {
  simplematch::matching::runtime::v1::MatchingCommand command;
  auto *header = command.mutable_header();
  header->set_schema_version(1);
  header->set_command_id("0198a001-0000-7000-8000-000000000001");
  header->set_trading_session_id("2026-08-11-regular");
  header->set_partition_id(kFixturePartitionId);
  header->mutable_artifact_identity()->set_trading_day("2026-08-11");
  header->mutable_artifact_identity()->set_content_sha256(
      std::string(kArtifactSha256));
  header->set_routing_algorithm_version("stable-least-loaded-v1");

  auto *order = command.mutable_new_order();
  order->set_order_id("0198a001-0000-7000-8000-000000000011");
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(simplematch::common::v2::SIDE_BUY);
  order->set_quantity_shares(kFixtureOrderShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return command;
}

simplematch::matching::runtime::v1::MatchingCommand open_barrier(
    std::int32_t expected_partition_count) {
  auto command = valid_new_order();
  command.clear_command();
  auto *barrier = command.mutable_open_barrier();
  barrier->set_expected_partition_count(expected_partition_count);
  barrier->set_event_schema_version(1);
  barrier->set_event_identity_version(1);
  barrier->set_matching_image_digest("sha256:" +
                                     std::string(kSha256HexDigitCount, 'a'));
  return command;
}

TEST(MatchingCommandDecoderTest, DecodesOnlyAnExplicitlyAssignedFinalCommand) {
  const auto wire = valid_new_order();

  const auto decoded = MatchingCommandDecoder().decode(wire.SerializeAsString());

  ASSERT_TRUE(decoded.accepted());
  EXPECT_EQ(decoded.command.type, CoreCommandType::kNewOrder);
  EXPECT_EQ(decoded.command.context.partition_id, 3);
  EXPECT_EQ(std::string(decoded.command.context.artifact_identity.view()),
            std::string("2026-08-11:") + std::string(kArtifactSha256));
  EXPECT_EQ(decoded.command.new_order().quantity.value(), 100);
}

TEST(MatchingCommandDecoderTest, RejectsMalformedOrderIdentity) {
  auto wire = valid_new_order();
  wire.mutable_new_order()->set_order_id("0198a001-0000-7000-8000-00000000001g");
  EXPECT_EQ(MatchingCommandDecoder().decode(wire.SerializeAsString()).error,
            MatchingCommandDecodeError::kInvalidCommand);
}

TEST(MatchingCommandDecoderTest, LocalProfileAcceptsFiveOwnerOpenBarrier) {
  const MatchingCommandDecoder decoder(
      MatchingTopologyProfile::kLocalFiveFourHundred);
  const auto wire = open_barrier(kLocalPartitionCount);

  const auto decoded = decoder.decode(wire.SerializeAsString());

  ASSERT_TRUE(decoded.accepted());
  EXPECT_EQ(decoded.command.type, CoreCommandType::kOpenBarrier);
  EXPECT_EQ(decoded.command.expected_partition_count, kLocalPartitionCount);
  EXPECT_EQ(decoded.metadata.event_schema_version, 1);
  EXPECT_EQ(decoded.metadata.event_identity_version, 1);
  EXPECT_EQ(decoded.metadata.matching_image_digest,
            "sha256:" + std::string(kSha256HexDigitCount, 'a'));
}

TEST(MatchingCommandDecoderTest, OpenBarrierCountMustMatchSelectedProfile) {
  const MatchingCommandDecoder local(
      MatchingTopologyProfile::kLocalFiveFourHundred);

  EXPECT_EQ(local.decode(open_barrier(kStandardPartitionCount).SerializeAsString()).error,
            MatchingCommandDecodeError::kInvalidCommand);
  EXPECT_TRUE(MatchingCommandDecoder{}.decode(
      open_barrier(kLocalPartitionCount).SerializeAsString()).accepted());
}

TEST(MatchingCommandDecoderTest, PartitionHeaderMustFitSelectedProfile) {
  const MatchingCommandDecoder local(
      MatchingTopologyProfile::kLocalFiveFourHundred);
  auto wire = valid_new_order();

  wire.mutable_header()->set_partition_id(kLocalFixturePartitionId);
  EXPECT_TRUE(local.decode(wire.SerializeAsString()).accepted());
  wire.mutable_header()->set_partition_id(kLocalPartitionCount);
  EXPECT_EQ(local.decode(wire.SerializeAsString()).error,
            MatchingCommandDecodeError::kInvalidHeader);
  wire.mutable_header()->set_partition_id(kLastStandardPartitionId);
  EXPECT_EQ(local.decode(wire.SerializeAsString()).error,
            MatchingCommandDecodeError::kInvalidHeader);
  wire.mutable_header()->set_partition_id(kStandardPartitionCount);
  EXPECT_EQ(MatchingCommandDecoder{}.decode(wire.SerializeAsString()).error,
            MatchingCommandDecodeError::kInvalidHeader);
}

TEST(MatchingCommandDecoderTest, DefaultResultRejectsAnAbsentCommand) {
  const MatchingCommandDecodeResult decoded{};

  EXPECT_EQ(decoded.error, MatchingCommandDecodeError::kInvalidPayload);
  EXPECT_FALSE(decoded.accepted());
}

TEST(MatchingCommandDecoderTest, RejectsNonCanonicalArtifactHashBeforeTheCore) {
  auto wire = valid_new_order();
  wire.mutable_header()->mutable_artifact_identity()->set_content_sha256(
      "7CD06C51691BCDE248E606ED1ADFADDC4BD10ECE582A6803FD2F04155A032943");

  const auto decoded = MatchingCommandDecoder().decode(wire.SerializeAsString());

  EXPECT_EQ(decoded.error, MatchingCommandDecodeError::kInvalidArtifactIdentity);
}

TEST(MatchingCommandDecoderTest, RejectsAHeaderWithoutAnOrderedCommand) {
  auto wire = valid_new_order();
  wire.clear_command();

  const auto decoded = MatchingCommandDecoder().decode(wire.SerializeAsString());

  EXPECT_EQ(decoded.error, MatchingCommandDecodeError::kInvalidCommand);
}

} // namespace
} // namespace simplematch::matching
