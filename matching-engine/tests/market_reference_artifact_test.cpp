#include "simplematch/matching/config/market_reference_artifact.hpp"

#include <gtest/gtest.h>
#include <openssl/evp.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>
#include <utility>

namespace simplematch::matching {
namespace {

constexpr auto kExpectedSha256DigestBytes = 32;
constexpr auto kLowHexNibbleMask = 0x0f;

std::string load_fixture(const std::string &name) {
  std::ifstream fixture(std::string(SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR) +
                        "/" + name);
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
  encoded.reserve(digest_size * 2);
  for (std::size_t index = 0; index < digest_size; ++index) {
    encoded.push_back(kHex[digest.at(index) >> 4]);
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
