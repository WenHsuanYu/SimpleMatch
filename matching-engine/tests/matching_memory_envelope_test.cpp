#include <algorithm>
#include "matching_test_support.hpp"
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#ifdef __linux__
#include <sys/resource.h>
#endif

#include <gtest/gtest-spi.h>
#include <gtest/gtest.h>

namespace simplematch::matching {
namespace {
constexpr auto kUuidHexBitsPerDigit = 4U;
constexpr auto kCgroupPrefixLength = 4;
constexpr auto kBlockedRetryOffset = 2;
constexpr auto kSecondFixtureOffset = 2;
constexpr auto kMinimumExpectedOutputHighWatermark = 2;

constexpr auto kProxyUuidBytes = 16;
constexpr auto kProxyFingerprintTextBytes = 65;
constexpr auto kBitsPerByte = 8;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kMinimumAddressSpaceHeadroomMiB = 128;
constexpr auto kIntermediateDistinctSampleCount = 500'000;

constexpr std::uint64_t kKiB = 1024;
constexpr std::uint64_t kMiB = kKiB * kKiB;
constexpr std::uint64_t kTwoGiB = 2 * kMiB * kKiB;
constexpr std::size_t kFullBooks = 150;
constexpr std::size_t kFullRestingPerSide = 4096;
constexpr std::size_t kFullInputSlots = 1024;
constexpr std::size_t kFullOutputSlots = 2'097'152;
constexpr std::size_t kFullMaximumPending = 1'500'000;
constexpr std::size_t kFullMaximumDistinct = 4'000'000;
constexpr std::size_t kFullCoreEvents =
    (kFullBooks * 2 * kFullRestingPerSide) + 1;
constexpr std::size_t kSmallRestingPerSide = 8;
constexpr std::size_t kSmallInputSlots = 8;
constexpr std::size_t kSmallOutputSlots = 32;
constexpr std::size_t kSmallMaximumPending = 32;
constexpr std::size_t kSmallMaximumDistinct = 128;
constexpr std::size_t kLocalBooks = 400;
constexpr std::size_t kLocalRestingPerSide = 1024;
constexpr std::size_t kLocalOrders = kLocalBooks * 2 * kLocalRestingPerSide;
constexpr std::size_t kLocalUuidRoleIndex = 17;
constexpr std::size_t kLocalUuidSerialDigits = 12;
constexpr std::size_t kLocalUuidLastDigitIndex = 35;
constexpr std::uint64_t kLocalHexMask = 15;
constexpr std::uint64_t kLocalChecksumPrime = 1099511628211ULL;
constexpr std::int64_t kLocalSellPriceUnits = 2'000'000;
constexpr std::uint64_t kLocalProcessLimitBytes = 3 * kMiB * kKiB;
constexpr std::uint64_t kLocalRequiredAvailableBytes = 4 * kMiB * kKiB;
constexpr std::string_view kLocalTradingDay = "2026-08-17";
constexpr std::string_view kLocalArtifactHash =
    "3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c";
constexpr std::string_view kLocalSession = "2026-08-17-regular";
constexpr std::string_view kArtifactIdentity =
    "2026-08-11:"
    "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

// The coordinator's private CommandIdentity consists of a 16-byte UUID. This
// proxy has the same public key/value shapes, but does not expose its map node
// size, allocator metadata, or the cost of any pending publications.
using FingerprintMapProxy =
    std::map<std::array<std::uint8_t, kProxyUuidBytes>,
             std::array<char, kProxyFingerprintTextBytes>>;

struct MemorySample {
  std::uint64_t vm_rss_kib{};
  std::uint64_t vm_hwm_kib{};
  std::uint64_t vm_size_kib{};
  std::uint64_t ru_maxrss_kib{};
};

std::optional<MemorySample> memory_sample() {
#ifdef __linux__
  std::ifstream status("/proc/self/status");
  if (!status) {
    return std::nullopt;
  }
  MemorySample result;
  bool saw_rss = false;
  bool saw_hwm = false;
  bool saw_size = false;
  std::string line;
  while (std::getline(status, line)) {
    const auto parse_field =
        [&](std::string_view name) -> std::optional<std::uint64_t> {
      std::istringstream input(line.substr(name.size()));
      std::uint64_t value{};
      if (!(input >> value)) {
        return std::nullopt;
      }
      return value;
    };
    if (line.starts_with("VmRSS:")) {
      if (const auto value = parse_field("VmRSS:")) {
        result.vm_rss_kib = *value;
        saw_rss = true;
      } else {
        saw_rss = false;
      }
    } else if (line.starts_with("VmHWM:")) {
      if (const auto value = parse_field("VmHWM:")) {
        result.vm_hwm_kib = *value;
        saw_hwm = true;
      } else {
        saw_hwm = false;
      }
    } else if (line.starts_with("VmSize:")) {
      if (const auto value = parse_field("VmSize:")) {
        result.vm_size_kib = *value;
        saw_size = true;
      } else {
        saw_size = false;
      }
    }
  }
  struct rusage usage{};
  if (!saw_rss || !saw_hwm || !saw_size ||
      getrusage(RUSAGE_SELF, &usage) != 0) {
    return std::nullopt;
  }
  result.ru_maxrss_kib = static_cast<std::uint64_t>(usage.ru_maxrss);
  return result;
#else
  return std::nullopt;
#endif
}

void print_sample(std::string_view phase, const MemorySample& before,
                  const MemorySample& after) {
  const auto rss_delta = static_cast<std::int64_t>(after.vm_rss_kib) -
                         static_cast<std::int64_t>(before.vm_rss_kib);
  const auto virtual_delta = static_cast<std::int64_t>(after.vm_size_kib) -
                             static_cast<std::int64_t>(before.vm_size_kib);
  std::cout << "MEMORY_PHASE " << phase << " rss_kib=" << after.vm_rss_kib
            << " rss_delta_kib=" << rss_delta
            << " vm_size_kib=" << after.vm_size_kib
            << " vm_size_delta_kib=" << virtual_delta
            << " vm_hwm_kib=" << after.vm_hwm_kib
            << " ru_maxrss_kib=" << after.ru_maxrss_kib << '\n';
}

#ifdef __linux__
// Restores the process-wide soft limit even when a fatal GTest assertion
// returns early from a profiling test. Never changes the inherited hard limit.
class ScopedAddressSpaceLimit final {
 public:
  explicit ScopedAddressSpaceLimit(const struct rlimit& original)
      : original_(original) {}

  ScopedAddressSpaceLimit(const ScopedAddressSpaceLimit&) = delete;
  ScopedAddressSpaceLimit& operator=(const ScopedAddressSpaceLimit&) = delete;
  ScopedAddressSpaceLimit(ScopedAddressSpaceLimit&&) = delete;
  ScopedAddressSpaceLimit& operator=(ScopedAddressSpaceLimit&&) = delete;

  ~ScopedAddressSpaceLimit() {
    if (applied_ && setrlimit(RLIMIT_AS, &original_) != 0) {
      ADD_FAILURE() << "The test could not restore the RLIMIT_AS soft limit. errno=" << errno;
    }
  }

  [[nodiscard]] bool apply(rlim_t requested_soft_limit,
                           std::uint64_t current_virtual_bytes) {
    const rlim_t effective_limit =
        original_.rlim_cur == RLIM_INFINITY
            ? requested_soft_limit
            : std::min(original_.rlim_cur, requested_soft_limit);
    if (effective_limit <= current_virtual_bytes) {
      return false;
    }
    const struct rlimit bounded{.rlim_cur = effective_limit,
                                .rlim_max = original_.rlim_max};
    if (setrlimit(RLIMIT_AS, &bounded) != 0) {
      return false;
    }
    applied_ = true;
    return true;
  }

 private:
  struct rlimit original_{};
  bool applied_ = false;
};

void exit_early_with_scoped_address_space_limit() {
  struct rlimit original{};
  ASSERT_EQ(getrlimit(RLIMIT_AS, &original), 0);
  const auto baseline = memory_sample();
  ASSERT_TRUE(baseline.has_value());
  ScopedAddressSpaceLimit limit(original);
  ASSERT_TRUE(limit.apply(
      static_cast<rlim_t>((test_support::checked_optional(baseline).vm_size_kib * kKiB) + (128 * kMiB)),
      test_support::checked_optional(baseline).vm_size_kib * kKiB));
  FAIL() << "intentional fatal assertion inside resource limit scope";
}
#endif

std::vector<CoreInstrument> instruments(std::size_t count) {
  std::vector<CoreInstrument> result;
  result.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    const auto instrument =
        CoreInstrument::create("XTAI", "M" + std::to_string(index));
    if (!instrument.has_value()) {
      throw std::logic_error("invalid memory profile instrument fixture");
    }
    result.push_back(*instrument);
  }
  return result;
}

std::unique_ptr<DeterministicMatchingCore> make_core(
    std::size_t book_count, std::size_t resting_per_side) {
  return std::make_unique<DeterministicMatchingCore>(instruments(book_count),
                                                     resting_per_side, 0);
}

class OfflinePermit final : public PartitionOwnershipPermit {
 public:
  [[nodiscard]] std::int32_t partition_id() const override { return 0; }
  [[nodiscard]] bool allows_processing() const override { return true; }
  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = PartitionOwnershipState::kPermitted,
            .reason = "OFFLINE_MEMORY_PROFILE"};
  }
};

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1,
          .event_identity_version = 1};
}

CoreUuid uuid(std::string_view value) {
  const auto parsed = CoreUuid::parse(value);
  if (!parsed.has_value()) {
    throw std::logic_error("invalid memory profile UUID");
  }
  return *parsed;
}

MatchingCommandContext bounded_memory_context() {
  const auto context = MatchingCommandContext::create(
      kArtifactIdentity, "2026-08-11-regular", "stable-least-loaded-v1", 0);
  if (!context.has_value()) {
    throw std::logic_error("invalid memory profile context");
  }
  return *context;
}

CoreCommand resting_buy() {
  return CoreCommand::new_order(
      bounded_memory_context(), uuid("0198a001-0000-7000-8000-000000000011"),
      uuid("0198a001-0000-7000-8000-000000000022"),
      uuid("0198a001-0000-7000-8000-000000000033"), instruments(1).front(),
      CoreSide::kBuy, ShareQuantity(1), FixedPrice(kFixtureLimitPriceUnits),
      CoreOrderType::kLimit, CoreTimeInForce::kRod);
}

std::string local_uuid(std::uint64_t serial, char role) {
  constexpr std::string_view hex = "0123456789abcdef";
  std::string result = "0198a001-0000-7000-8000-000000000000";
  result.at(kLocalUuidRoleIndex) = role;
  for (std::size_t index = 0; index < kLocalUuidSerialDigits; ++index) {
    result.at(kLocalUuidLastDigitIndex - index) = hex.at(serial & kLocalHexMask);
    serial >>= kUuidHexBitsPerDigit;
  }
  return result;
}

simplematch::matching::runtime::v1::MatchingCommand local_command(
    std::string_view command_id) {
  simplematch::matching::runtime::v1::MatchingCommand command;
  auto* header = command.mutable_header();
  header->set_schema_version(1);
  header->set_command_id(std::string(command_id));
  header->set_trading_session_id(std::string(kLocalSession));
  header->set_partition_id(0);
  header->mutable_artifact_identity()->set_trading_day(std::string(kLocalTradingDay));
  header->mutable_artifact_identity()->set_content_sha256(std::string(kLocalArtifactHash));
  header->set_routing_algorithm_version("stable-least-loaded-v1");
  return command;
}

AssignedCommandRecord local_open_record() {
  const std::string command_id = local_uuid(0, '1');
  auto command = local_command(command_id);
  auto* barrier = command.mutable_open_barrier();
  barrier->set_expected_partition_count(
      matching_topology_limits(MatchingTopologyProfile::kLocalFiveFourHundred)
          .partition_count);
  barrier->set_event_schema_version(1);
  barrier->set_event_identity_version(1);
  barrier->set_matching_image_digest(std::string(kImageDigest));
  return {.assignment = {.topic = "matching.commands", .partition = 0,
                         .profile = MatchingTopologyProfile::kLocalFiveFourHundred},
          .offset = 0, .key = command_id,
          .value = command.SerializeAsString()};
}

AssignedCommandRecord local_order_record(std::int64_t offset,
                                         std::string_view symbol,
                                         CoreSide side) {
  const std::string command_id = local_uuid(static_cast<std::uint64_t>(offset), '1');
  auto command = local_command(command_id);
  auto* order = command.mutable_new_order();
  order->set_order_id(local_uuid(static_cast<std::uint64_t>(offset), '2'));
  order->set_account_id(local_uuid(1, '3'));
  order->mutable_instrument()->set_symbol(std::string(symbol));
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->set_side(side == CoreSide::kBuy ? simplematch::common::v2::SIDE_BUY
                                       : simplematch::common::v2::SIDE_SELL);
  order->set_quantity_shares(1);
  order->set_limit_price_units(side == CoreSide::kBuy ? kFixtureLimitPriceUnits
                                                   : kLocalSellPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return {.assignment = {.topic = "matching.commands", .partition = 0,
                         .profile = MatchingTopologyProfile::kLocalFiveFourHundred},
          .offset = offset, .key = command_id,
          .value = command.SerializeAsString()};
}

PinnedMatchingIdentity local_identity() {
  return {.artifact_identity = std::string(kLocalTradingDay) + ":" +
                               std::string(kLocalArtifactHash),
          .trading_session_id = std::string(kLocalSession),
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1,
          .event_identity_version = 1};
}

std::optional<std::uint64_t> local_host_available_bytes() {
#ifdef __linux__
  std::ifstream input("/proc/meminfo");
  std::string field;
  std::uint64_t kib{};
  while (input >> field >> kib) {
    if (field == "MemAvailable:") {
      return kib * kKiB;
    }
    std::string rest;
    std::getline(input, rest);
  }
#endif
  return std::nullopt;
}

bool local_cgroup2_root_visible() {
  std::ifstream mounts("/proc/self/mountinfo");
  std::string line;
  while (std::getline(mounts, line)) {
    if (line.find(" - cgroup2 ") == std::string::npos) {
      continue;
    }
    std::istringstream fields(line);
    std::string mount_id;
    std::string parent;
    std::string device;
    std::string mount_root;
    std::string mount_point;
    if (fields >> mount_id >> parent >> device >> mount_root >> mount_point &&
        mount_root == "/" && mount_point == "/sys/fs/cgroup") {
      return true;
    }
  }
  return false;
}

std::optional<std::uint64_t> local_cgroup_path_available_bytes(
    const std::filesystem::path& path, bool is_mount_root) {
  std::ifstream maximum(path / "memory.max");
  if (!maximum) {
    return is_mount_root
               ? std::optional{std::numeric_limits<std::uint64_t>::max()}
               : std::nullopt;
  }
  std::string configured;
  if (!(maximum >> configured)) {
    return std::nullopt;
  }
  if (configured == "max") {
    return std::numeric_limits<std::uint64_t>::max();
  }
  std::istringstream configured_value(configured);
  std::ifstream current(path / "memory.current");
  std::uint64_t limit{};
  std::uint64_t used{};
  if (!(configured_value >> limit) || !(current >> used)) {
    return std::nullopt;
  }
  return limit > used ? limit - used : 0;
}

std::optional<std::uint64_t> local_cgroup_available_bytes() {
#ifdef __linux__
  // A hidden cgroup v2 parent or a legacy v1 hierarchy cannot be certified.
  std::ifstream membership("/proc/self/cgroup");
  std::string group;
  if (!local_cgroup2_root_visible() || !std::getline(membership, group) ||
      !group.starts_with("0::/")) {
    return std::nullopt;
  }
  const std::filesystem::path root("/sys/fs/cgroup");
  auto path = root / group.substr(kCgroupPrefixLength);
  std::uint64_t headroom = std::numeric_limits<std::uint64_t>::max();
  while (true) {
    const auto available = local_cgroup_path_available_bytes(path, path == root);
    if (!available.has_value()) {
      return std::nullopt;
    }
    headroom = std::min(headroom, *available);
    if (path == root) {
      break;
    }
    path = path.parent_path();
    if (path.empty()) {
      return std::nullopt;
    }
  }
  return headroom;
#else
  return std::nullopt;
#endif
}

struct Local400Summary {
  std::size_t accepted_commands{};
  std::size_t acknowledged_events{};
  std::size_t committed_commands{};
  std::size_t pending_publication_peak{};
  bool observed_output_backpressure{};
  bool resumed_same_input{};
  MatchingRuntimeMetrics ring_metrics{};
  std::uint64_t publication_checksum{1469598103934665603ULL};
  MemorySample populated_memory{};
};

void checksum_local_bytes(std::uint64_t* checksum, std::string_view value) {
  for (const unsigned char byte : value) {
    *checksum ^= byte;
    *checksum *= kLocalChecksumPrime;
  }
}

void checksum_local_publication(std::uint64_t* checksum,
                                const MatchingEventRecord& record) {
  checksum_local_bytes(checksum, record.key);
  checksum_local_bytes(checksum, record.value);
  auto offset = static_cast<std::uint64_t>(record.source_input_offset);
  for (std::size_t index = 0; index < sizeof(offset); ++index) {
    *checksum ^= static_cast<std::uint8_t>(offset);
    *checksum *= kLocalChecksumPrime;
    offset >>= kBitsPerByte;
  }
}

void verify_retryable_local_backpressure(
    PartitionReplayCoordinator* coordinator,
    std::optional<AssignedCommandRecord>* blocked_retry,
    std::string_view symbol, CoreSide side) {
  *blocked_retry = local_order_record(kBlockedRetryOffset, symbol, side);
  const auto before = coordinator->status();
  const auto refused = coordinator->ingest(**blocked_retry);
  const auto after_refusal = coordinator->status();
  const bool expected_pending =
      before.state == PartitionSessionState::kOpen &&
      before.pending_input_count == 1 && before.pending_publication_count == 1 &&
      !before.next_commit_offset.has_value() &&
      before.highest_contiguous_completed_offset == 0;
  const bool unchanged =
      after_refusal.pending_input_count == before.pending_input_count &&
      after_refusal.pending_publication_count == before.pending_publication_count &&
      after_refusal.next_commit_offset == before.next_commit_offset &&
      after_refusal.highest_contiguous_completed_offset ==
          before.highest_contiguous_completed_offset;
  if (refused != PartitionReplayResult::kOutputBackpressured ||
      !expected_pending || !unchanged) {
    throw std::runtime_error(
        "Full-output reservation did not preserve a retryable offset 2");
  }
}

void acknowledge_local_output(PartitionReplayCoordinator* coordinator,
                              std::int64_t offset, Local400Summary* summary) {
  const auto publication = coordinator->next_unacknowledged_publication();
  if (!publication.has_value() ||
      publication->source_input_offset != offset ||
      publication->output_index != 0 || publication->partition_id != 0 ||
      publication->key.empty() || publication->value.empty() ||
      coordinator->next_commit_offset().has_value()) {
    throw std::runtime_error("Missing/unexpected publication or early commit at offset " +
                             std::to_string(offset));
  }
  checksum_local_publication(&summary->publication_checksum, *publication);
  const auto publication_id = coordinator->publication_id_for(offset, 0);
  if (!publication_id.has_value() ||
      coordinator->mark_publication_submitted(offset, 0, *publication_id) !=
          PartitionReplayResult::kAccepted ||
      coordinator->acknowledge_published(
          *publication_id, MatchingPublicationDelivery::kPersisted) !=
          PartitionReplayResult::kAccepted) {
    throw std::runtime_error("Publication was not submitted/ACKed at offset " +
                             std::to_string(offset));
  }
  ++summary->acknowledged_events;
  if (coordinator->next_commit_offset() != offset + 1 ||
      !coordinator->acknowledge_commit(offset + 1)) {
    throw std::runtime_error("ACK-before-commit failed at offset " +
                             std::to_string(offset));
  }
  ++summary->committed_commands;
}

void verify_completed_local_fill(const PartitionReplayCoordinator& coordinator,
                                 const Local400Summary& result) {
  const auto status = coordinator.status();
  if (result.accepted_commands != kLocalOrders + 1 ||
      result.acknowledged_events != kLocalOrders ||
      result.committed_commands != kLocalOrders + 1 ||
      !result.observed_output_backpressure || !result.resumed_same_input ||
      status.state != PartitionSessionState::kOpen ||
      status.pending_input_count != 0 || status.pending_publication_count != 0 ||
      status.highest_contiguous_completed_offset !=
          static_cast<std::int64_t>(kLocalOrders) ||
      coordinator.next_commit_offset().has_value()) {
    throw std::runtime_error("Local fill-once did not complete and commit every command");
  }
}

void ingest_and_complete_local_order(
    PartitionReplayCoordinator* coordinator, std::string_view symbol,
    CoreSide side, Local400Summary* result,
    std::optional<AssignedCommandRecord>* blocked_retry) {
  const auto offset = static_cast<std::int64_t>(result->accepted_commands);
  const auto record = offset == 2 && blocked_retry->has_value()
                          ? **blocked_retry
                          : local_order_record(offset, symbol, side);
  if (coordinator->ingest(record) != PartitionReplayResult::kAccepted) {
    throw std::runtime_error("Local order rejected at offset " +
                             std::to_string(offset) + ": " +
                             coordinator->status().reason);
  }
  ++result->accepted_commands;
  const auto status = coordinator->status();
  result->pending_publication_peak = std::max(
      result->pending_publication_peak, status.pending_publication_count);
  if (offset == 1) {
    verify_retryable_local_backpressure(coordinator, blocked_retry, symbol,
                                        side);
    result->observed_output_backpressure = true;
  }
  acknowledge_local_output(coordinator, offset, result);
  if (offset == kSecondFixtureOffset) {
    result->resumed_same_input = true;
    blocked_retry->reset();
  }
}

Local400Summary local_400_fill_once() {
  const auto limits = matching_topology_limits(MatchingTopologyProfile::kLocalFiveFourHundred);
  auto permit = std::make_shared<OfflinePermit>();
  auto core = std::make_unique<DeterministicMatchingCore>(
      instruments(kLocalBooks), kLocalRestingPerSide, 0,
      MatchingTopologyProfile::kLocalFiveFourHundred);
  if (core->maximum_output_events() != kLocalOrders + 1) {
    throw std::runtime_error("Local Core has an incorrect full-output reservation");
  }
  PartitionReplayCoordinator coordinator(
      {.topic = "matching.commands", .partition = 0,
       .profile = MatchingTopologyProfile::kLocalFiveFourHundred},
      local_identity(), permit,
      std::move(core), limits.input_capacity, limits.output_capacity,
      limits.maximum_distinct_commands, limits.maximum_pending_publications);

  Local400Summary result;
  if (coordinator.ingest(local_open_record()) != PartitionReplayResult::kAccepted ||
      coordinator.status().state != PartitionSessionState::kOpen ||
      coordinator.next_commit_offset() != 1 ||
      !coordinator.acknowledge_commit(1)) {
    throw std::runtime_error("Local five-partition Open Barrier was not completed and committed");
  }
  ++result.accepted_commands;
  ++result.committed_commands;
  std::optional<AssignedCommandRecord> blocked_retry;
  for (std::size_t book = 0; book < kLocalBooks; ++book) {
    const auto symbol = "M" + std::to_string(book);
    for (const CoreSide side : {CoreSide::kBuy, CoreSide::kSell}) {
      for (std::size_t slot = 0; slot < kLocalRestingPerSide; ++slot) {
        ingest_and_complete_local_order(&coordinator, symbol, side, &result,
                                        &blocked_retry);
      }
    }
  }
  verify_completed_local_fill(coordinator, result);
  result.ring_metrics = coordinator.runtime().metrics();
  const auto sample = memory_sample();
  if (!sample.has_value()) {
    throw std::runtime_error("Cannot sample populated Local Core/Runtime/Coordinator RSS");
  }
  result.populated_memory = *sample;
  return result;
}

void print_local_400_summary(const Local400Summary& summary) {
  const auto limits = matching_topology_limits(
      MatchingTopologyProfile::kLocalFiveFourHundred);
  if (summary.accepted_commands != kLocalOrders + 1 ||
      summary.acknowledged_events != kLocalOrders ||
      summary.committed_commands != kLocalOrders + 1 ||
      summary.ring_metrics.input_capacity != limits.input_capacity ||
      summary.ring_metrics.output_capacity != limits.output_capacity ||
      summary.ring_metrics.input_high_watermark == 0 ||
      summary.ring_metrics.output_high_watermark < kMinimumExpectedOutputHighWatermark ||
      summary.ring_metrics.input_occupancy != 0 ||
      summary.ring_metrics.output_occupancy != 0) {
    throw std::runtime_error("Incorrect Local filled workload or ring high-water measurement");
  }
  std::cout << "LOCAL_400_POPULATED accepted=" << summary.accepted_commands
            << " output_persisted_acks=" << summary.acknowledged_events
            << " completed_and_committed=" << summary.committed_commands
            << " input_high_water=" << summary.ring_metrics.input_high_watermark
            << " output_high_water=" << summary.ring_metrics.output_high_watermark
            << " pending_peak=" << summary.pending_publication_peak
            << " peak_rss_kib=" << summary.populated_memory.ru_maxrss_kib
            << " vm_hwm_kib=" << summary.populated_memory.vm_hwm_kib
            << " publication_replay_checksum=" << summary.publication_checksum
            << '\n';
}

struct LocalMemoryAdmission {
  MemorySample baseline;
  std::uint64_t host_available_bytes;
  std::uint64_t cgroup_available_bytes;
};

std::optional<LocalMemoryAdmission> local_memory_admission() {
  const auto baseline = memory_sample();
  const auto host_available = local_host_available_bytes();
  const auto cgroup_available = local_cgroup_available_bytes();
  if (!baseline.has_value() || !host_available.has_value() ||
      *host_available < kLocalRequiredAvailableBytes ||
      !cgroup_available.has_value() ||
      *cgroup_available < kLocalRequiredAvailableBytes) {
    return std::nullopt;
  }
  return LocalMemoryAdmission{.baseline = *baseline,
                              .host_available_bytes = *host_available,
                              .cgroup_available_bytes = *cgroup_available};
}

void run_local_400_memory_measurement(const LocalMemoryAdmission& admission) {
  std::cout << "LOCAL_400_ADMISSION host_available_bytes="
            << admission.host_available_bytes << " cgroup_available_bytes="
            << (admission.cgroup_available_bytes ==
                        std::numeric_limits<std::uint64_t>::max()
                    ? "UNLIMITED_VERIFIED_ANCESTRY"
                    : std::to_string(admission.cgroup_available_bytes))
            << " process_rlimit_as_bytes=" << kLocalProcessLimitBytes
            << " books=" << kLocalBooks
            << " resting_per_side=" << kLocalRestingPerSide
            << " expected_distinct_commands=" << kLocalOrders + 1 << '\n';

  const auto first = local_400_fill_once();
  const auto between = memory_sample();
  if (!between.has_value()) {
    throw std::runtime_error("Cannot sample RSS between Local fill and replay");
  }
  print_sample("local_400_first_populated", admission.baseline,
               first.populated_memory);
  const auto replay = local_400_fill_once();
  const auto after = memory_sample();
  if (!after.has_value()) {
    throw std::runtime_error("Cannot sample RSS after Local replay");
  }
  print_sample("local_400_replay_populated", *between, replay.populated_memory);
  print_local_400_summary(first);
  print_local_400_summary(replay);
  if (first.publication_checksum != replay.publication_checksum ||
      first.pending_publication_peak != 1 ||
      replay.pending_publication_peak != 1 ||
      !first.observed_output_backpressure || !first.resumed_same_input ||
      !replay.observed_output_backpressure || !replay.resumed_same_input) {
    throw std::runtime_error("Local publication replay or backpressure resume did not match");
  }
  std::cout << "LOCAL_400_BACKPRESSURE_RESUMED=PASS"
               " rejected_offset=2 retried_offset=2"
               " after_persisted_ack_and_contiguous_commit\n";
  std::cout << "LOCAL_400_FULL_PENDING_RESIDENT_RSS=UNVERIFIED"
               " reason=conservative_full_output_reservation"
               " pending_limit=819201 actual_pending_peak="
            << first.pending_publication_peak
            << " process_peak_rss_kib=" << after->ru_maxrss_kib
            << " replay_checksum_scope=ordered_published_key_value_and_offset"
               " resource_scope=isolated_host_process_not_deployed_pod\n";
}

void print_layout_projection() {
  const std::uint64_t ring_slots =
      kFullOutputSlots * sizeof(std::optional<RuntimeOutput>);
  const std::uint64_t core_event_reserve = kFullCoreEvents * sizeof(CoreEvent);
  const std::uint64_t proxy_map_value_lower =
      kFullMaximumDistinct * sizeof(FingerprintMapProxy::value_type);
  std::cout << "MEMORY_LAYOUT runtime_output_optional_bytes="
            << sizeof(std::optional<RuntimeOutput>)
            << " core_event_bytes=" << sizeof(CoreEvent)
            << " core_command_bytes=" << sizeof(CoreCommand)
            << " map_proxy_value_bytes="
            << sizeof(FingerprintMapProxy::value_type)
            << " ring_slot_storage_bytes=" << ring_slots
            << " core_event_reserved_bytes=" << core_event_reserve
            << " four_million_map_value_lower_bound_bytes="
            << proxy_map_value_lower
            << " fingerprint_map_nodes_at_constructor=0"
            << " pending_publications_preallocated_to_limit=false\n";
  std::cout << "MEMORY_CAVEAT "
               "map_value_lower_bound_excludes_tree_nodes_allocator_overhead"
               " ring_slots_are_constructed_but_resident_pages_must_be_measured"
               " deque_empty_constructor_may_allocate_implementation_storage"
               " event_vector_reserve_is_not_fully_resident_at_constructor\n";
}

TEST(MatchingMemoryEnvelopeTest,
     ReportsSourceBackedLayoutWithoutAllocatingFullEnvelope) {
  EXPECT_EQ(kFullCoreEvents, 1'228'801U);
  EXPECT_EQ(kFullOutputSlots, 1U << 21);
  EXPECT_GE(kFullOutputSlots, kFullCoreEvents + 1);
  EXPECT_GE(kFullMaximumPending, kFullCoreEvents);
  EXPECT_EQ(sizeof(std::array<std::uint8_t, 16>), 16U);
  EXPECT_EQ(sizeof(std::array<char, 65>), 65U);
  print_layout_projection();
}

void exercise_small_runtime(MatchingRuntime& runtime) {
  ASSERT_TRUE(runtime.submit(CoreCommand::open(
      bounded_memory_context(), uuid("0198a001-0000-7000-8000-000000000001"), 15)).has_value());
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
  ASSERT_TRUE(runtime.take_output().has_value());
  ASSERT_EQ(runtime.output_size(), 0U);
  ASSERT_TRUE(runtime.submit(resting_buy()).has_value());
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
}

void expect_small_ring_high_water(const MatchingRuntime& runtime) {
  const auto metrics = runtime.metrics();
  EXPECT_EQ(metrics.input_capacity, kSmallInputSlots);
  EXPECT_EQ(metrics.output_capacity, kSmallOutputSlots);
  EXPECT_EQ(metrics.input_high_watermark, 1U);
  EXPECT_EQ(metrics.output_high_watermark, 2U);
  EXPECT_EQ(metrics.output_occupancy, 2U);
  std::cout << "MEMORY_HIGH_WATER input=" << metrics.input_high_watermark
            << " output=" << metrics.output_high_watermark << '\n';
}

void sample_small_runtime(const MemorySample& baseline,
                          const std::shared_ptr<OfflinePermit>& permit) {
  auto core = make_core(1, kSmallRestingPerSide);
  ASSERT_EQ(core->maximum_output_events(), 17U);
  const auto after_core = memory_sample();
  ASSERT_TRUE(after_core.has_value());
  print_sample("small_core", baseline, test_support::checked_optional(after_core));

  MatchingRuntime runtime(std::move(core), kSmallInputSlots,
                          kSmallOutputSlots, permit);
  const auto after_runtime = memory_sample();
  ASSERT_TRUE(after_runtime.has_value());
  print_sample("small_runtime", test_support::checked_optional(after_core),
               test_support::checked_optional(after_runtime));
  ASSERT_NO_FATAL_FAILURE(exercise_small_runtime(runtime));
  expect_small_ring_high_water(runtime);
}

void sample_small_coordinator(const MemorySample& baseline,
                              const std::shared_ptr<OfflinePermit>& permit) {
  PartitionReplayCoordinator coordinator(
      {.topic = "matching.commands", .partition = 0}, identity(), permit,
      make_core(1, kSmallRestingPerSide), kSmallInputSlots, kSmallOutputSlots,
      kSmallMaximumDistinct, kSmallMaximumPending);
  EXPECT_EQ(coordinator.runtime().maximum_output_events(), 17U);
  EXPECT_EQ(coordinator.runtime().metrics().output_capacity, kSmallOutputSlots);
  EXPECT_EQ(coordinator.status().pending_publication_count, 0U);
  const auto after_coordinator = memory_sample();
  ASSERT_TRUE(after_coordinator.has_value());
  print_sample("small_coordinator", baseline,
               test_support::checked_optional(after_coordinator));
}

TEST(MatchingMemoryEnvelopeTest,
     SamplesBoundedOneBookConstructorsAndRingHighWater) {
  const auto baseline = memory_sample();
  if (!baseline.has_value()) {
    GTEST_SKIP() << "Linux /proc/self/status and getrusage are required";
  }
  const auto permit = std::make_shared<OfflinePermit>();
  ASSERT_NO_FATAL_FAILURE(sample_small_runtime(
      test_support::checked_optional(baseline), permit));
  const auto after_runtime_destroy = memory_sample();
  ASSERT_TRUE(after_runtime_destroy.has_value());
  print_sample("small_runtime_destroyed", test_support::checked_optional(baseline),
               test_support::checked_optional(after_runtime_destroy));
  sample_small_coordinator(test_support::checked_optional(after_runtime_destroy),
                           permit);
}

TEST(MatchingMemoryEnvelopeTest,
     SamplesBoundedFingerprintMapProxyWithoutFourMillionNodes) {
  const auto baseline = memory_sample();
  if (!baseline.has_value()) {
    GTEST_SKIP() << "Linux /proc/self/status and getrusage are required";
  }
  constexpr std::size_t kProxyNodes = 8192;
  FingerprintMapProxy fingerprints;
  for (std::uint64_t index = 0; index < kProxyNodes; ++index) {
    std::array<std::uint8_t, kProxyUuidBytes> key{};
    for (std::size_t byte = 0; byte < sizeof(index); ++byte) {
      key.at(byte) = static_cast<std::uint8_t>(index >> (byte * kBitsPerByte));
    }
    fingerprints.emplace(key, std::array<char, kProxyFingerprintTextBytes>{});
  }
  ASSERT_EQ(fingerprints.size(), kProxyNodes);
  const auto populated = memory_sample();
  ASSERT_TRUE(populated.has_value());
  print_sample("proxy_map_8192_nodes", *baseline, test_support::checked_optional(populated));
  std::cout
      << "MEMORY_CAVEAT proxy_map_delta_is_not_coordinator_fingerprint_usage"
         " and_cannot_extrapolate_four_million_entries_exactly\n";
}

#ifdef __linux__
TEST(MatchingMemoryEnvelopeTest, RestoresAddressSpaceLimitAfterScope) {
  struct rlimit original{};
  ASSERT_EQ(getrlimit(RLIMIT_AS, &original), 0);
  const auto baseline = memory_sample();
  ASSERT_TRUE(baseline.has_value());
  const auto bounded_bytes = (test_support::checked_optional(baseline).vm_size_kib * kKiB) + (128 * kMiB);
  if (original.rlim_cur != RLIM_INFINITY &&
      original.rlim_cur <= bounded_bytes) {
    GTEST_SKIP() << "Process virtual-memory limit leaves no test headroom";
  }
  {
    ScopedAddressSpaceLimit limit(original);
    ASSERT_TRUE(limit.apply(static_cast<rlim_t>(bounded_bytes),
                            test_support::checked_optional(baseline).vm_size_kib * kKiB));
    struct rlimit during{};
    ASSERT_EQ(getrlimit(RLIMIT_AS, &during), 0);
    EXPECT_EQ(during.rlim_cur, static_cast<rlim_t>(bounded_bytes));
    EXPECT_EQ(during.rlim_max, original.rlim_max);
  }
  struct rlimit restored{};
  ASSERT_EQ(getrlimit(RLIMIT_AS, &restored), 0);
  EXPECT_EQ(restored.rlim_cur, original.rlim_cur);
  EXPECT_EQ(restored.rlim_max, original.rlim_max);
}

TEST(MatchingMemoryEnvelopeTest, RestoresAddressSpaceLimitAfterFatalAssertion) {
  struct rlimit original{};
  ASSERT_EQ(getrlimit(RLIMIT_AS, &original), 0);
  const auto baseline = memory_sample();
  ASSERT_TRUE(baseline.has_value());
  if (original.rlim_cur != RLIM_INFINITY &&
      original.rlim_cur <= (test_support::checked_optional(baseline).vm_size_kib * kKiB) +
                               (kMinimumAddressSpaceHeadroomMiB * kMiB)) {
    GTEST_SKIP() << "Process virtual-memory limit leaves no test headroom";
  }
  EXPECT_FATAL_FAILURE(exit_early_with_scoped_address_space_limit(),
                       "intentional fatal assertion");
  struct rlimit restored{};
  ASSERT_EQ(getrlimit(RLIMIT_AS, &restored), 0);
  EXPECT_EQ(restored.rlim_cur, original.rlim_cur);
  EXPECT_EQ(restored.rlim_max, original.rlim_max);
}
#endif

// This measures an equivalent key/value tree shape, not the private
// coordinator map or its Kafka ingestion, and never runs without two opt-ins.
TEST(MatchingMemoryEnvelopeTest,
     DISABLED_ProfilesFourMillionFingerprintMapProxyNodes) {
  const char* acknowledgement =
      std::getenv("SIMPLEMATCH_MEMORY_PROXY_APPROVAL");
  if (acknowledgement == nullptr ||
      std::string_view(acknowledgement) != "RUN_4000000_PROXY_NODES") {
    GTEST_SKIP()
        << "Set SIMPLEMATCH_MEMORY_PROXY_APPROVAL=RUN_4000000_PROXY_NODES "
           "and --gtest_also_run_disabled_tests with an exact filter";
  }
#ifdef __linux__
  const auto baseline = memory_sample();
  ASSERT_TRUE(baseline.has_value());
  struct rlimit current_limit{};
  if (getrlimit(RLIMIT_AS, &current_limit) != 0) {
    GTEST_SKIP() << "Cannot read process virtual-memory limit";
  }
  ScopedAddressSpaceLimit limit(current_limit);
  if (!limit.apply(static_cast<rlim_t>(kTwoGiB),
                   test_support::checked_optional(baseline).vm_size_kib * kKiB)) {
    GTEST_SKIP() << "Cannot apply the 2-GiB process virtual-memory bound";
  }

  FingerprintMapProxy fingerprints;
  for (std::uint64_t index = 0; index < kFullMaximumDistinct; ++index) {
    std::array<std::uint8_t, kProxyUuidBytes> key{};
    for (std::size_t byte = 0; byte < sizeof(index); ++byte) {
      key.at(byte) = static_cast<std::uint8_t>(index >> (byte * kBitsPerByte));
    }
    if (!fingerprints
             .emplace(key, std::array<char, kProxyFingerprintTextBytes>{})
             .second) {
      FAIL() << "Duplicate proxy key at index " << index;
    }
    if (index + 1 == kIntermediateDistinctSampleCount ||
        index + 1 == kFullMaximumDistinct) {
      const auto current = memory_sample();
      ASSERT_TRUE(current.has_value());
      print_sample(index + 1 == kIntermediateDistinctSampleCount
                       ? "proxy_map_500000"
                       : "proxy_map_4000000",
                   test_support::checked_optional(baseline), test_support::checked_optional(current));
    }
  }
  ASSERT_EQ(fingerprints.size(), kFullMaximumDistinct);
  std::cout << "MEMORY_CAVEAT proxy_map_is_not_the_real_coordinator_map"
               " and_excludes_pending_publications_and_Kafka\n";
#else
  GTEST_SKIP() << "This opt-in memory test requires Linux";
#endif
}

TEST(MatchingMemoryEnvelopeTest,
     FullConstructorProfileRequiresExplicitOptInAndBound) {
  const char* opt_in = std::getenv("SIMPLEMATCH_RUN_MEMORY_ENVELOPE_FULL");
  if (opt_in == nullptr || std::string_view(opt_in) != "1") {
    GTEST_SKIP() << "Set SIMPLEMATCH_RUN_MEMORY_ENVELOPE_FULL=1 to opt in";
  }
#ifdef __linux__
  const auto baseline = memory_sample();
  ASSERT_TRUE(baseline.has_value());

  // Private RestingOrder is not available to a public-API profiler. Treat
  // 256 bytes per reserved resting order as an explicit conservative model,
  // add 25% plus 256 MiB, and enforce a 2-GiB process virtual-memory cap.
  // This is a safety admission model, not a certified peak RSS bound.
  constexpr std::uint64_t kModeledOrderBytes = 256;
  const std::uint64_t modeled_bytes =
      (kFullBooks * 2 * kFullRestingPerSide * kModeledOrderBytes) +
      (kFullCoreEvents * sizeof(CoreEvent)) +
      (kFullOutputSlots * sizeof(std::optional<RuntimeOutput>)) +
      (kFullInputSlots * sizeof(CoreCommand));
  const std::uint64_t guarded_bytes =
      modeled_bytes + (modeled_bytes / 4) + (256 * kMiB);
  std::cout << "MEMORY_ADMISSION modeled_plus_guard_bytes=" << guarded_bytes
            << " max_process_virtual_bytes=" << kTwoGiB << '\n';
  if (guarded_bytes >= kTwoGiB ||
      test_support::checked_optional(baseline).vm_size_kib * kKiB >= kTwoGiB - guarded_bytes) {
    GTEST_SKIP()
        << "Full constructor projection exceeds the 2-GiB virtual limit";
  }
  struct rlimit current_limit{};
  if (getrlimit(RLIMIT_AS, &current_limit) != 0) {
    GTEST_SKIP() << "Cannot read RLIMIT_AS";
  }
  ScopedAddressSpaceLimit limit(current_limit);
  if (!limit.apply(static_cast<rlim_t>(kTwoGiB),
                   test_support::checked_optional(baseline).vm_size_kib * kKiB)) {
    GTEST_SKIP() << "Cannot apply a safe process virtual-memory ceiling";
  }

  const auto permit = std::make_shared<OfflinePermit>();
  {
    auto core = make_core(kFullBooks, kFullRestingPerSide);
    ASSERT_EQ(core->maximum_output_events(), kFullCoreEvents);
    const auto after_core = memory_sample();
    ASSERT_TRUE(after_core.has_value());
    print_sample("full_core", test_support::checked_optional(baseline), test_support::checked_optional(after_core));

    const MatchingRuntime runtime(std::move(core), kFullInputSlots,
                                  kFullOutputSlots, permit);
    const auto after_runtime = memory_sample();
    ASSERT_TRUE(after_runtime.has_value());
    print_sample("full_runtime", test_support::checked_optional(after_core), test_support::checked_optional(after_runtime));
    EXPECT_EQ(runtime.metrics().output_capacity, kFullOutputSlots);
    EXPECT_EQ(runtime.maximum_output_events(), kFullCoreEvents);
  }
  const auto after_runtime_destroy = memory_sample();
  ASSERT_TRUE(after_runtime_destroy.has_value());
  print_sample("full_runtime_destroyed", test_support::checked_optional(baseline), test_support::checked_optional(after_runtime_destroy));

  {
    PartitionReplayCoordinator coordinator(
        {.topic = "matching.commands", .partition = 0}, identity(), permit,
        make_core(kFullBooks, kFullRestingPerSide), kFullInputSlots,
        kFullOutputSlots, kFullMaximumDistinct, kFullMaximumPending);
    EXPECT_EQ(coordinator.runtime().maximum_output_events(), kFullCoreEvents);
    EXPECT_EQ(coordinator.runtime().metrics().output_capacity,
              kFullOutputSlots);
    EXPECT_EQ(coordinator.status().pending_publication_count, 0U);
    const auto after_coordinator = memory_sample();
    ASSERT_TRUE(after_coordinator.has_value());
    print_sample("full_coordinator", test_support::checked_optional(after_runtime_destroy),
                 test_support::checked_optional(after_coordinator));
  }
  std::cout << "MEMORY_CAVEAT full_profile_measures_construction_only"
               " map_four_million_nodes_and_pending_1_5m_are_NOT_populated"
               " 4GiB_peak_is_NOT_certified\n";
#else
  GTEST_SKIP() << "Full memory profiling requires Linux";
#endif
}

TEST(MatchingMemoryEnvelopeTest,
     DISABLED_Local400BooksPopulatedFillOnceAndDeterministicReplay) {
  const char* opt_in = std::getenv("SIMPLEMATCH_RUN_LOCAL_400_ENVELOPE");
  if (opt_in == nullptr || std::string_view(opt_in) != "1") {
    GTEST_SKIP() << "Set SIMPLEMATCH_RUN_LOCAL_400_ENVELOPE=1 and an exact "
                    "filter with --gtest_also_run_disabled_tests";
  }
#ifdef __linux__
  const auto admission = local_memory_admission();
  if (!admission.has_value()) {
    GTEST_SKIP() << "Local profile requires Linux RSS and >=4 GiB verified "
                    "host/cgroup v2 ancestry headroom";
  }
  struct rlimit inherited{};
  if (getrlimit(RLIMIT_AS, &inherited) != 0) {
    GTEST_SKIP() << "Cannot inspect process virtual-address-space ceiling";
  }
  if ((inherited.rlim_cur != RLIM_INFINITY &&
       inherited.rlim_cur < kLocalProcessLimitBytes) ||
      (admission->baseline.vm_size_kib * kKiB) + kTwoGiB >=
          kLocalProcessLimitBytes) {
    GTEST_SKIP() << "Insufficient virtual address space for bounded Local workload";
  }
  ScopedAddressSpaceLimit process_bound(inherited);
  if (!process_bound.apply(static_cast<rlim_t>(kLocalProcessLimitBytes),
                           admission->baseline.vm_size_kib * kKiB)) {
    GTEST_SKIP() << "Cannot apply the 3 GiB process address-space bound";
  }
  run_local_400_memory_measurement(*admission);
#else
  GTEST_SKIP() << "Host-memory-bounded Local profile requires Linux";
#endif
}

}  // namespace
}  // namespace simplematch::matching
