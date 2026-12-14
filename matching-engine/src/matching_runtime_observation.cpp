#include "simplematch/matching/runtime/matching_runtime_observation.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {

using Json = nlohmann::json;

constexpr std::int32_t kPartitionCount = 5;
constexpr std::size_t kSha256HexDigits = 64;
constexpr std::string_view kImageDigestPrefix = "sha256:";

bool canonical_sha256(std::string_view value) {
  return value.size() == kSha256HexDigits &&
         std::ranges::all_of(value, [](unsigned char character) {
           return (character >= '0' && character <= '9') ||
                  (character >= 'a' && character <= 'f');
         });
}

Json optional_offset(std::optional<std::int64_t> offset) {
  return offset.has_value() ? Json(*offset) : Json(nullptr);
}

std::string partition_state_name(PartitionSessionState state) {
  switch (state) {
    case PartitionSessionState::kAwaitingOpen:
      return "AWAITING_OPEN";
    case PartitionSessionState::kOpen:
      return "OPEN";
    case PartitionSessionState::kClosed:
      return "CLOSED";
    case PartitionSessionState::kFailedClosed:
      return "FAILED_CLOSED";
  }
  throw std::invalid_argument("unsupported Matching partition state");
}

std::pair<std::string, std::string> artifact_parts(std::string_view artifact_identity) {
  const auto separator = artifact_identity.find(':');
  if (separator == std::string_view::npos || separator == 0 ||
      separator + 1 == artifact_identity.size()) {
    throw std::invalid_argument("Matching artifact identity requires a trading day and checksum");
  }
  auto trading_day = std::string(artifact_identity.substr(0, separator));
  auto checksum = std::string(artifact_identity.substr(separator + 1));
  if (!canonical_sha256(checksum)) {
    throw std::invalid_argument("Matching artifact checksum is not canonical SHA-256");
  }
  return {std::move(trading_day), std::move(checksum)};
}

bool ownership_permitted(const MatchingRuntimeObservation &observation) {
  return observation.replay.ownership.state == PartitionOwnershipState::kPermitted;
}

bool recovery_complete(const MatchingRuntimeObservation &observation) {
  return observation.replay.state == PartitionSessionState::kOpen;
}

bool supported_runtime_state(std::string_view state) {
  return state == "NOT_READY" || state == "RUNNING" || state == "READY" ||
         state == "STOPPED" || state == "FAILED";
}

void validate_observation(
    const MatchingRuntimeObservation &observation,
    std::string_view trading_day) {
  const auto &identity = observation.identity;
  if (observation.partition_id < 0 ||
      observation.partition_id >= kPartitionCount ||
      observation.owner_id.empty() || observation.updated_at_epoch_ms <= 0 ||
      observation.artifact_id !=
          "market-reference-" + std::string(trading_day) ||
      identity.trading_session_id.empty() ||
      identity.routing_algorithm_version.empty() ||
      !identity.matching_image_digest.starts_with(kImageDigestPrefix) ||
      !canonical_sha256(std::string_view(identity.matching_image_digest)
                            .substr(kImageDigestPrefix.size())) ||
      identity.command_schema_version != 1 ||
      identity.event_schema_version != 1 ||
      identity.event_identity_version != 1 ||
      !supported_runtime_state(observation.runtime_state)) {
    throw std::invalid_argument(
        "Matching observation has invalid partition, owner, identity, "
        "timestamp, schema, or state");
  }
}

Json admission_json(
    const MatchingRuntimeObservation &observation,
    std::string_view artifact_checksum) {
  return {
      {"partition_id", observation.partition_id},
      {"owner_id", observation.owner_id},
      {"identity",
       {{"trading_session_id", observation.identity.trading_session_id},
        {"artifact",
         {{"id", observation.artifact_id},
          {"content_sha256", artifact_checksum}}},
        {"command_schema_version", observation.identity.command_schema_version},
        {"event_schema_version", observation.identity.event_schema_version},
        {"matching_algorithm_version", observation.identity.routing_algorithm_version},
        {"matching_image_identity", observation.identity.matching_image_digest}}},
      {"ownership_permitted", ownership_permitted(observation)},
      {"recovery_complete", recovery_complete(observation)}};
}

} // namespace

std::string encode_matching_runtime_observation(
    const MatchingRuntimeObservation &observation) {
  const auto [trading_day, artifact_checksum] =
      artifact_parts(observation.identity.artifact_identity);
  validate_observation(observation, trading_day);
  const Json encoded = {
      {"schema_version", 1},
      {"updated_at_epoch_ms", observation.updated_at_epoch_ms},
      {"runtime_state", observation.runtime_state},
      {"partition_state", partition_state_name(observation.replay.state)},
      {"input_ring",
       {{"capacity", observation.metrics.input_capacity},
        {"occupancy", observation.metrics.input_occupancy},
        {"high_watermark", observation.metrics.input_high_watermark}}},
      {"output_ring",
       {{"capacity", observation.metrics.output_capacity},
        {"occupancy", observation.metrics.output_occupancy},
        {"high_watermark", observation.metrics.output_high_watermark}}},
      {"pending_inputs", observation.replay.pending_input_count},
      {"pending_publications", observation.replay.pending_publication_count},
      {"pending_publications_capacity", observation.replay.maximum_pending_publications},
      {"highest_contiguous_completed_offset",
       optional_offset(observation.replay.highest_contiguous_completed_offset)},
      {"next_commit_offset", optional_offset(observation.replay.next_commit_offset)},
      {"admission", admission_json(observation, artifact_checksum)}};
  return encoded.dump();
}

MatchingRuntimeObservationPublisher::MatchingRuntimeObservationPublisher(Prepare prepare)
    : prepare_(std::move(prepare)), worker_([this] { run(); }) {}

MatchingRuntimeObservationPublisher::~MatchingRuntimeObservationPublisher() {
  {
    const std::scoped_lock lock(commit_mutex_, mailbox_mutex_);
    stopping_ = true;
    pending_.reset();
    ++generation_;
  }
  condition_.notify_all();
}

void MatchingRuntimeObservationPublisher::offer(MatchingRuntimeObservation observation) {
  {
    const std::scoped_lock lock(mailbox_mutex_);
    if (failure_) {
      std::rethrow_exception(failure_);
    }
    pending_ = Pending{std::move(observation), generation_};
  }
  condition_.notify_one();
}

void MatchingRuntimeObservationPublisher::invalidate() {
  const std::scoped_lock lock(commit_mutex_, mailbox_mutex_);
  pending_.reset();
  ++generation_;
}

void MatchingRuntimeObservationPublisher::flush() {
  std::unique_lock lock(mailbox_mutex_);
  condition_.wait(lock, [this] { return failure_ || (!writing_ && !pending_); });
  if (failure_) {
    std::rethrow_exception(failure_);
  }
}

void MatchingRuntimeObservationPublisher::check_failure() {
  const std::scoped_lock lock(mailbox_mutex_);
  if (failure_) {
    std::rethrow_exception(failure_);
  }
}

int MatchingRuntimeObservationPublisher::run_owner(
    const std::function<int()>& run, const std::function<void()>& revoke) {
  try {
    return run();
  } catch (...) {
    revoke();
    invalidate();
    throw;
  }
}

std::optional<MatchingRuntimeObservationPublisher::Pending>
MatchingRuntimeObservationPublisher::take() {
  std::unique_lock lock(mailbox_mutex_);
  condition_.wait(lock, [this] { return stopping_ || pending_.has_value(); });
  if (stopping_) {
    return std::nullopt;
  }
  writing_ = true;
  return std::exchange(pending_, std::nullopt);
}

void MatchingRuntimeObservationPublisher::publish(const Pending& pending) {
  const auto commit = prepare_(pending.observation);
  const std::scoped_lock lock(commit_mutex_);
  if (pending.generation == generation_) {
    commit();
  }
}

void MatchingRuntimeObservationPublisher::finish(std::exception_ptr failure) {
  {
    const std::scoped_lock lock(mailbox_mutex_);
    writing_ = false;
    if (failure) {
      failure_ = std::move(failure);
      pending_.reset();
    }
  }
  condition_.notify_all();
}

void MatchingRuntimeObservationPublisher::run() {
  try {
    while (auto pending = take()) {
      publish(*pending);
      finish(nullptr);
    }
  } catch (...) {
    finish(std::current_exception());
  }
}

} // namespace simplematch::matching
