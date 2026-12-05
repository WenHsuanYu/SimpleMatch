#include "simplematch/matching/config/market_reference_artifact.hpp"

#include <gtest/gtest.h>
#include <openssl/evp.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <nlohmann/json_fwd.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/config/matching_topology_profile.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kBitsPerNibble = 4;

constexpr auto kExpectedSha256DigestBytes = 32;
constexpr std::size_t kExpectedSha256HexLength = 64;
constexpr auto kLowHexNibbleMask = 0x0f;
constexpr std::int32_t kLocalPartitionCount = 5;
constexpr std::size_t kLocalMaximumBooksPerOwner = 400;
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

bool approved_local_fixture_available() {
  return std::filesystem::exists(approved_local_fixture_path("market_reference.json")) &&
         std::filesystem::exists(approved_local_fixture_path("market_reference.sha256"));
}

std::string load_approved_local_fixture(const std::string &name) {
  std::ifstream fixture(approved_local_fixture_path(name));
  return {std::istreambuf_iterator<char>(fixture), {}};
}

std::string sha256(const std::string &content) {
  using Context = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
  const Context context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1 ||
      EVP_DigestUpdate(context.get(), content.data(), content.size()) != 1) {
    return {};
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int digest_size = 0;
  if (EVP_DigestFinal_ex(context.get(), digest.data(), &digest_size) != 1 ||
      digest_size != kExpectedSha256DigestBytes) {
    return {};
  }
  constexpr std::string_view kHex = "0123456789abcdef";
  std::string encoded;
  encoded.reserve(kExpectedSha256HexLength);
  for (std::size_t index = 0; index < digest_size; ++index) {
    encoded.push_back(kHex[digest.at(index) >> kBitsPerNibble]);
    encoded.push_back(kHex[digest.at(index) & kLowHexNibbleMask]);
  }
  return encoded;
}

TEST(MarketReferenceArtifactTest, ReadsSharedJavaFinalFixture) {
  MarketReferenceArtifactLoader const loader;
  const auto artifact = load_fixture("market_reference.json");
  const auto checksum = load_fixture("market_reference.sha256");

  ASSERT_FALSE(artifact.empty());
  ASSERT_FALSE(checksum.empty());
  EXPECT_EQ(loader.load(artifact, checksum, "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kProceed,
                "MARKET_REFERENCE_ARTIFACT_READY"}));
}

TEST(MarketReferenceArtifactTest, LocalProfileLoadsApprovedFivePartitionArtifact) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
  const auto artifact = load_approved_local_fixture("market_reference.json");
  const auto checksum = load_approved_local_fixture("market_reference.sha256");

  ASSERT_FALSE(artifact.empty());
  ASSERT_FALSE(checksum.empty());
  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                artifact, checksum, "2026-08-17",
                MatchingTopologyProfile::kLocalFiveFourHundred),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kProceed,
                "MARKET_REFERENCE_ARTIFACT_READY"}));
}

TEST(MarketReferenceArtifactTest, LocalProfileAcceptsSyntheticFivePartitionArtifact) {
  auto artifact = nlohmann::json::parse(load_fixture("market_reference.json"));
  artifact["routingPolicy"]["partitionCount"] = kLocalPartitionCount;
  artifact["routingPolicy"]["maximumInstrumentsPerPartition"] =
      kLocalMaximumBooksPerOwner;
  const auto bytes = artifact.dump();

  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                bytes, sha256(bytes), "2026-08-11",
                MatchingTopologyProfile::kLocalFiveFourHundred),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kProceed,
                "MARKET_REFERENCE_ARTIFACT_READY"}));
}

TEST(MarketReferenceArtifactTest, LocalProfileRejectsStandardFixture) {
  const auto standard_artifact = load_fixture("market_reference.json");
  const auto standard_checksum = load_fixture("market_reference.sha256");
  const MarketReferenceArtifactDecision invalid{
      .action = MarketReferenceArtifactAction::kStop,
      .reason = "MARKET_REFERENCE_ARTIFACT_INVALID"};

  ASSERT_FALSE(standard_artifact.empty());
  ASSERT_FALSE(standard_checksum.empty());
  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                standard_artifact, standard_checksum, "2026-08-11",
                MatchingTopologyProfile::kLocalFiveFourHundred),
            invalid);
}

TEST(MarketReferenceArtifactTest, StandardProfileRejectsApprovedLocalFixture) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
  const MarketReferenceArtifactLoader loader;
  const auto local_artifact = load_approved_local_fixture("market_reference.json");
  const auto local_checksum = load_approved_local_fixture("market_reference.sha256");
  const MarketReferenceArtifactDecision invalid{
      .action = MarketReferenceArtifactAction::kStop,
      .reason = "MARKET_REFERENCE_ARTIFACT_INVALID"};

  ASSERT_FALSE(local_artifact.empty());
  ASSERT_FALSE(local_checksum.empty());
  EXPECT_EQ(loader.load(local_artifact, local_checksum, "2026-08-17"),
            invalid);
  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                local_artifact, local_checksum, "2026-08-17",
                MatchingTopologyProfile::kStandardFifteenOneFifty),
            invalid);
}

TEST(MarketReferenceArtifactTest, LocalProfilePinsTheApprovedRawByteChecksum) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
  auto artifact = load_approved_local_fixture("market_reference.json");
  const auto checksum = load_approved_local_fixture("market_reference.sha256");
  ASSERT_FALSE(artifact.empty());
  ASSERT_FALSE(checksum.empty());
  EXPECT_EQ(sha256(artifact),
            "3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c");

  artifact.push_back(' ');
  EXPECT_EQ(MarketReferenceArtifactLoader::load(
                artifact, checksum, "2026-08-17",
                MatchingTopologyProfile::kLocalFiveFourHundred),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_CHECKSUM_MISMATCH"}));
}

TEST(MarketReferenceArtifactTest, LocalProfileRejectsMalformedRoutesAtItsBoundary) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
  const MarketReferenceArtifactDecision invalid{
      .action = MarketReferenceArtifactAction::kStop,
      .reason = "MARKET_REFERENCE_ARTIFACT_INVALID"};
  const auto approved_artifact = load_approved_local_fixture("market_reference.json");
  ASSERT_FALSE(approved_artifact.empty());

  for (const auto invalid_partition : {5LL, 4'294'967'301LL}) {
    auto artifact = nlohmann::json::parse(approved_artifact);
    artifact["routingPolicy"]["assignments"][0]["partitionId"] =
        invalid_partition;
    const auto bytes = artifact.dump();
    SCOPED_TRACE(invalid_partition);
    EXPECT_EQ(MarketReferenceArtifactLoader::load(
                  bytes, sha256(bytes), "2026-08-17",
                  MatchingTopologyProfile::kLocalFiveFourHundred),
              invalid);
  }
}

TEST(MarketReferenceArtifactTest, LocalProfileRejectsAnOwnerWithMoreThanFourHundredBooks) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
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
                bytes, sha256(bytes), "2026-08-17",
                MatchingTopologyProfile::kLocalFiveFourHundred),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_INVALID"}));
}

TEST(MarketReferenceArtifactTest, LocalProfileRejectsIncorrectDeclaredTopology) {
  if (!approved_local_fixture_available()) {
    GTEST_SKIP() << "approved Gate1 Local artifact unavailable in clean checkout";
  }
  const auto approved_artifact = load_approved_local_fixture("market_reference.json");
  ASSERT_FALSE(approved_artifact.empty());

  for (const auto &[field, wrong_value] :
       {std::pair{"partitionCount", 15},
        std::pair{"maximumInstrumentsPerPartition", 150}}) {
    auto artifact = nlohmann::json::parse(approved_artifact);
    artifact["routingPolicy"][field] = wrong_value;
    const auto bytes = artifact.dump();
    SCOPED_TRACE(field);
    EXPECT_EQ(MarketReferenceArtifactLoader::load(
                  bytes, sha256(bytes), "2026-08-17",
                  MatchingTopologyProfile::kLocalFiveFourHundred),
              (MarketReferenceArtifactDecision{
                  MarketReferenceArtifactAction::kStop,
                  "MARKET_REFERENCE_ARTIFACT_INVALID"}));
  }
}

TEST(MarketReferenceArtifactTest, RejectsChecksumMismatchBeforeJsonParsing) {
  MarketReferenceArtifactLoader const loader;

  EXPECT_EQ(loader.load("not json", std::string(64, 'a'), "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_CHECKSUM_MISMATCH"}));
}

TEST(MarketReferenceArtifactTest, StopsInsteadOfThrowingForOutOfRangePartition) {
  MarketReferenceArtifactLoader const loader;
  auto artifact = nlohmann::json::parse(load_fixture("market_reference.json"));
  artifact["routingPolicy"]["assignments"][0]["partitionId"] =
      std::numeric_limits<std::int64_t>::max();
  const auto malformed_artifact = artifact.dump();

  EXPECT_EQ(loader.load(malformed_artifact, sha256(malformed_artifact), "2026-08-11"),
            (MarketReferenceArtifactDecision{
                MarketReferenceArtifactAction::kStop,
                "MARKET_REFERENCE_ARTIFACT_INVALID"}));
}

TEST(MarketReferenceArtifactTest, RejectsPartitionIdsThatNarrowToValidValues) {
  MarketReferenceArtifactLoader const loader;
  const std::array partitions = {
      std::pair{1, 4'294'967'297LL}, std::pair{14, 4'294'967'310LL}};

  for (const auto &[legal_partition, oversized_partition] : partitions) {
    auto artifact = nlohmann::json::parse(load_fixture("market_reference.json"));
    auto &assignment = artifact["routingPolicy"]["assignments"][0];
    assignment["partitionId"] = legal_partition;
    const auto legal_artifact = artifact.dump();

    SCOPED_TRACE(oversized_partition);
    EXPECT_EQ(loader.load(legal_artifact, sha256(legal_artifact), "2026-08-11"),
              (MarketReferenceArtifactDecision{
                  MarketReferenceArtifactAction::kProceed,
                  "MARKET_REFERENCE_ARTIFACT_READY"}));

    assignment["partitionId"] = oversized_partition;
    const auto malformed_artifact = artifact.dump();
    EXPECT_EQ(loader.load(malformed_artifact, sha256(malformed_artifact),
                          "2026-08-11"),
              (MarketReferenceArtifactDecision{
                  MarketReferenceArtifactAction::kStop,
                  "MARKET_REFERENCE_ARTIFACT_INVALID"}));
  }
}

} // namespace
} // namespace simplematch::matching
