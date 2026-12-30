#include "simplematch/matching/config/market_reference_artifact.hpp"

#include <gtest/gtest.h>
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <nlohmann/json.hpp>
#include <nlohmann/json_fwd.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/config/matching_topology_profile.hpp"

namespace simplematch::matching {
namespace {
constexpr std::int32_t kLocalPartitionCount = 5;
constexpr std::int32_t kLastFifteenOwner = 14;
constexpr std::int32_t kFirstInvalidFifteenOwner = 15;
constexpr std::size_t kOwnerBooksOverLocalLimit = 401;

std::string load_fixture(const std::string &name) {
  std::ifstream fixture(std::string(SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR) +
                        "/" + name);
  return {std::istreambuf_iterator<char>(fixture), {}};
}

std::filesystem::path approved_local_fixture_path(std::string_view name) {
  return std::filesystem::path(SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR) /
         "../../../../../../config/market-reference/approved/local/2026-08-17" /
         name;
}

std::string load_approved_local_fixture(const std::string &name) {
  std::ifstream fixture(approved_local_fixture_path(name));
  return {std::istreambuf_iterator<char>(fixture), {}};
}

TEST(MarketReferenceArtifactTest, DefaultLoaderRejectsArchivedStandardFixture) {
  const auto artifact = load_fixture("market_reference.json");

  ASSERT_FALSE(artifact.empty());
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact, "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_INVALID", {}}));
}

TEST(ApprovedLocalArtifactTest, LocalProfileLoadsApprovedFivePartitionArtifact) {
  const auto artifact = load_approved_local_fixture("market_reference.json");

  ASSERT_FALSE(artifact.empty());
  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                artifact, "2026-08-17",
                MatchingTopologyProfile::kFivePartitions),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kProceed,
                "MARKET_REFERENCE_ARTIFACT_READY",
                "c86c2327e195389b5d8bb0ddb5503b87fff19f4d0262fbf87c042aceb5678943"}));
}

TEST(ApprovedLocalArtifactTest, LocalProfileRejectsMalformedRoutesAtItsBoundary) {
  const MarketReferenceArtifactDecision invalid{
      .action = MarketReferenceArtifactAction::kStop,
      .reason = "MARKET_REFERENCE_ARTIFACT_INVALID",
      .content_sha256 = {}};
  const auto approved_artifact = load_approved_local_fixture("market_reference.json");
  ASSERT_FALSE(approved_artifact.empty());

  for (const auto invalid_partition : {5LL, 4'294'967'301LL}) {
    auto artifact = nlohmann::json::parse(approved_artifact);
    artifact["routingPolicy"]["assignments"][0]["partitionId"] =
        invalid_partition;
    const auto bytes = artifact.dump();
    SCOPED_TRACE(invalid_partition);
    EXPECT_EQ(MarketReferenceArtifactLoader::load(
                  bytes, "2026-08-17",
                  MatchingTopologyProfile::kFivePartitions),
              invalid);
  }
}

TEST(ApprovedLocalArtifactTest, LocalProfileAcceptsAnOwnerWithMoreThanFourHundredBooks) {
  const auto approved_artifact = load_approved_local_fixture("market_reference.json");
  ASSERT_FALSE(approved_artifact.empty());
  auto artifact = nlohmann::json::parse(approved_artifact);
  auto &assignments = artifact["routingPolicy"]["assignments"];
  std::size_t owner_zero_books = 0;
  for (const auto &assignment : assignments) {
    if (assignment["partitionId"] == 0) {
      ++owner_zero_books;
    }
  }
  ASSERT_EQ(owner_zero_books, 386U);

  for (auto &assignment : assignments) {
    if (owner_zero_books == kOwnerBooksOverLocalLimit) {
      break;
    }
    if (assignment["partitionId"] != 0) {
      assignment["partitionId"] = 0;
      ++owner_zero_books;
    }
  }
  ASSERT_EQ(owner_zero_books, kOwnerBooksOverLocalLimit);
  const auto bytes = artifact.dump();

  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                bytes, "2026-08-17",
                MatchingTopologyProfile::kFivePartitions).action,
            MarketReferenceArtifactAction::kProceed);
}

TEST(MarketReferenceArtifactTest, FifteenPartitionsAcceptsLastOwnerAndRejectsMismatch) {
  auto artifact = nlohmann::json::parse(load_fixture("market_reference.json"));
  auto &routing = artifact["routingPolicy"];
  routing["assignments"][0]["partitionId"] = kLastFifteenOwner;
  const auto profile = MatchingTopologyProfile::kFifteenPartitions;
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11", profile).action,
            MarketReferenceArtifactAction::kProceed);
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11").action,
            MarketReferenceArtifactAction::kStop);
  routing["assignments"][0]["partitionId"] = kFirstInvalidFifteenOwner;
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11", profile).action,
            MarketReferenceArtifactAction::kStop);
  routing["assignments"][0]["partitionId"] = kLastFifteenOwner;
  routing["partitionCount"] = kLocalPartitionCount;
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11", profile).action,
            MarketReferenceArtifactAction::kStop);
}

TEST(MarketReferenceArtifactTest, RejectsRetiredCapacityField) {
  auto artifact = nlohmann::json::parse(load_fixture("local_market_reference.json"));
  auto &routing = artifact["routingPolicy"];
  routing["maximumInstrumentsPerPartition"] = 1;
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11").action,
            MarketReferenceArtifactAction::kStop);
  routing.erase("maximumInstrumentsPerPartition");
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11").action,
            MarketReferenceArtifactAction::kProceed);
  routing["unknown"] = 1;
  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11").action,
            MarketReferenceArtifactAction::kStop);
}

TEST(MarketReferenceArtifactTest, StopsInsteadOfThrowingForOutOfRangePartition) {
  auto artifact = nlohmann::json::parse(load_fixture("local_market_reference.json"));
  artifact["routingPolicy"]["assignments"][0]["partitionId"] =
      std::numeric_limits<std::int64_t>::max();
  const auto malformed_artifact = artifact.dump();

  EXPECT_EQ(MarketReferenceArtifactLoader::load(malformed_artifact, "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_INVALID", {}}));
}

TEST(MarketReferenceArtifactTest, RejectsPartitionIdsThatNarrowToValidValues) {
  const std::array partitions = {
      std::pair{1, 4'294'967'297LL}, std::pair{4, 4'294'967'300LL}};

  for (const auto &[legal_partition, oversized_partition] : partitions) {
    auto artifact = nlohmann::json::parse(load_fixture("market_reference.json"));
    artifact["routingPolicy"]["partitionCount"] = kLocalPartitionCount;
    auto &assignment = artifact["routingPolicy"]["assignments"][0];
    assignment["partitionId"] = legal_partition;
    const auto legal_artifact = artifact.dump();

    SCOPED_TRACE(oversized_partition);
    EXPECT_EQ(MarketReferenceArtifactLoader::load(legal_artifact, "2026-08-11").action,
              MarketReferenceArtifactAction::kProceed);

    assignment["partitionId"] = oversized_partition;
    const auto malformed_artifact = artifact.dump();
    EXPECT_EQ(MarketReferenceArtifactLoader::load(malformed_artifact, "2026-08-11"),
              (MarketReferenceArtifactDecision{
                  MarketReferenceArtifactAction::kStop,
                  "MARKET_REFERENCE_ARTIFACT_INVALID", {}}));
  }
}

TEST(MarketReferenceArtifactTest, RejectsFlatInstrumentWithoutNestedPriceBand) {
  auto artifact = nlohmann::json::parse(load_fixture("local_market_reference.json"));
  auto &instrument = artifact["marketSnapshot"]["instruments"][0];
  ASSERT_TRUE(instrument.contains("priceBand"));
  const auto band = instrument.at("priceBand");
  instrument.erase("priceBand");
  instrument["referencePriceUnits"] = band.at("referencePriceUnits");
  instrument["lowerPriceLimitUnits"] = band.at("lowerPriceLimitUnits");
  instrument["upperPriceLimitUnits"] = band.at("upperPriceLimitUnits");

  EXPECT_EQ(MarketReferenceArtifactLoader::load(artifact.dump(), "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_INVALID", {}}));
}

} // namespace
} // namespace simplematch::matching
