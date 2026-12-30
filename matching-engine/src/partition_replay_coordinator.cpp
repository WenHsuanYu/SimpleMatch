#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#include <openssl/evp.h>
#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/ingress/matching_command_decoder.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"

namespace simplematch::matching {
namespace {

constexpr std::string_view kCommandsTopic = "matching.commands";
constexpr std::string_view kHex = "0123456789abcdef";
constexpr int kHexDigitsPerByte = 2;
constexpr std::size_t kSha256HexLength = SHA256_DIGEST_LENGTH * kHexDigitsPerByte;
constexpr std::size_t kFingerprintTextBufferLength = kSha256HexLength + 1;
constexpr std::string_view kSha256ImagePrefix = "sha256:";
constexpr std::size_t kCanonicalUuidTextLength = 36;
constexpr std::size_t kUuidFirstHyphenBytePosition = 4;
constexpr std::size_t kUuidSecondHyphenBytePosition = 6;
constexpr std::size_t kUuidThirdHyphenBytePosition = 8;
constexpr std::size_t kUuidFourthHyphenBytePosition = 10;
constexpr int kHexLowNibbleMask = 0x0F;
constexpr int kHexNibbleBits = 4;

const char* decode_failure_reason(MatchingCommandDecodeError error) noexcept {
  switch (error) {
    case MatchingCommandDecodeError::kInvalidPayload:
      return "MATCHING_COMMAND_DECODE_INVALID_PAYLOAD";
    case MatchingCommandDecodeError::kInvalidHeader:
      return "MATCHING_COMMAND_DECODE_INVALID_HEADER";
    case MatchingCommandDecodeError::kInvalidArtifactIdentity:
      return "MATCHING_COMMAND_DECODE_INVALID_ARTIFACT_IDENTITY";
    case MatchingCommandDecodeError::kInvalidCommand:
      return "MATCHING_COMMAND_DECODE_INVALID_COMMAND";
    case MatchingCommandDecodeError::kNone:
      break;
  }
  return "MATCHING_COMMAND_DECODE_RESULT_UNEXPECTED";
}

bool canonical_sha256(std::string_view value) {
  return value.size() == kSha256HexLength &&
         std::ranges::all_of(value, [](unsigned char character) {
           return (character >= '0' && character <= '9') ||
                  (character >= 'a' && character <= 'f');
         });
}

bool canonical_artifact_identity(std::string_view value) {
  const auto separator = value.find(':');
  return separator != std::string_view::npos && separator > 0 &&
         canonical_sha256(value.substr(separator + 1));
}

bool canonical_image_digest(std::string_view value) {
  return value.starts_with(kSha256ImagePrefix) &&
         canonical_sha256(value.substr(kSha256ImagePrefix.size()));
}

bool valid_assignment(const DirectKafkaPartitionAssignment &assignment) {
  return assignment.topic == kCommandsTopic &&
         valid_matching_partition(assignment.profile, assignment.partition);
}

bool valid_identity(const PinnedMatchingIdentity &identity) {
  return canonical_artifact_identity(identity.artifact_identity) &&
         !identity.trading_session_id.empty() &&
         !identity.routing_algorithm_version.empty() &&
         canonical_image_digest(identity.matching_image_digest) &&
         identity.command_schema_version == 1 && identity.event_schema_version == 1;
}

std::string uuid_text(const CoreUuid &value) {
  std::string encoded;
  encoded.reserve(kCanonicalUuidTextLength);
  for (std::size_t index = 0; index < value.bytes.size(); ++index) {
    if (index == kUuidFirstHyphenBytePosition ||
        index == kUuidSecondHyphenBytePosition ||
        index == kUuidThirdHyphenBytePosition ||
        index == kUuidFourthHyphenBytePosition) {
      encoded.push_back('-');
    }
    encoded.push_back(kHex[value.bytes.at(index) >> kHexNibbleBits]);
    encoded.push_back(kHex[value.bytes.at(index) & kHexLowNibbleMask]);
  }
  return encoded;
}

std::optional<std::array<char, kFingerprintTextBufferLength>> payload_fingerprint(
    std::string_view value) {
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
  std::size_t digest_size{};
  if (EVP_Q_digest(nullptr, "SHA256", nullptr, value.data(), value.size(),
                   digest.data(), &digest_size) != 1 ||
      digest_size != digest.size()) {
    return std::nullopt;
  }
  std::optional<std::array<char, kFingerprintTextBufferLength>> encoded{std::in_place};
  for (std::size_t index = 0; index < digest.size(); ++index) {
    encoded->at(index * kHexDigitsPerByte) = kHex[digest.at(index) >> kHexNibbleBits];
    encoded->at((index * kHexDigitsPerByte) + 1) = kHex[digest.at(index) & kHexLowNibbleMask];
  }
  return encoded;
}

} // namespace

// Assignment, pinned identity, core ownership, capacity limits and optional
// execution-time policy are required at construction.
// NOLINTNEXTLINE(readability-function-size)
PartitionReplayCoordinator::PartitionReplayCoordinator(
    DirectKafkaPartitionAssignment assignment, PinnedMatchingIdentity identity,
    std::unique_ptr<DeterministicMatchingCore> core, std::size_t input_capacity,
    std::size_t maximum_distinct_commands,
    ExecutionTimePolicy execution_time_policy)
    : assignment_(std::move(assignment)),
      identity_(std::move(identity)),
      decoder_(assignment_.profile),
      runtime_(std::move(core), input_capacity),
      publication_(input_capacity, runtime_.maximum_output_events()),
      maximum_distinct_commands_(maximum_distinct_commands),
      execution_time_policy_(execution_time_policy) {
  if (!valid_assignment(assignment_) || !valid_identity(identity_) ||
      maximum_distinct_commands_ == 0) {
    throw std::invalid_argument(
        "Replay coordinator requires valid assignment, identity and capacity");
  }
}

const DirectKafkaPartitionAssignment &PartitionReplayCoordinator::assignment() const {
  return assignment_;
}

ExecutionTimePolicy PartitionReplayCoordinator::execution_time_policy() const noexcept {
  return execution_time_policy_;
}

std::optional<std::int64_t>
PartitionReplayCoordinator::last_committed_trade_time_ms() const noexcept {
  return last_committed_trade_time_ms_;
}

MatchingRuntime &PartitionReplayCoordinator::runtime() {
  return runtime_;
}

const MatchingRuntime &PartitionReplayCoordinator::runtime() const {
  return runtime_;
}

PartitionReplayResult PartitionReplayCoordinator::ingest(const AssignedCommandRecord &record) {
  return ingest_internal(record, false, true);
}

PartitionReplayResult PartitionReplayCoordinator::ingest_for_threaded_writer(
    const AssignedCommandRecord &record) {
  return ingest_internal(record, false, false);
}

PartitionReplayResult PartitionReplayCoordinator::continue_processing() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!active_command_.has_value()) {
    return PartitionReplayResult::kAccepted;
  }
  return drive_active_command();
}

PartitionReplayResult PartitionReplayCoordinator::drain_threaded_outputs() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  return drain_active_command_outputs();
}

// Keep ordered fail-closed admission guards before mutating command state.
// NOLINTNEXTLINE(readability-function-size)
PartitionReplayResult PartitionReplayCoordinator::ingest_internal(
    const AssignedCommandRecord &record, bool suppress_publication, bool process_immediately) {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (active_command_.has_value() || publication_.pending_input_count() != 0) {
    return PartitionReplayResult::kInputBackpressured;
  }
  if (record.assignment != assignment_ || record.offset < 0 || record.key.empty() ||
      record.value.empty()) {
    return fail_closed("ASSIGNED_COMMAND_RECORD_INVALID");
  }
  if (expected_next_input_offset_.has_value() &&
      record.offset != *expected_next_input_offset_) {
    return fail_closed("ASSIGNED_COMMAND_OFFSET_GAP");
  }

  const MatchingCommandDecodeResult decoded = decoder_.decode(record.value);
  if (!decoded.accepted()) {
    return fail_closed(decode_failure_reason(decoded.error));
  }
  if (record.key != uuid_text(decoded.command.command_id)) {
    return fail_closed("MATCHING_COMMAND_KEY_MISMATCH");
  }
  if (!accepts_context(decoded.command.context)) {
    state_ = PartitionSessionState::kFailedClosed;
    failure_reason_ = "MATCHING_COMMAND_IDENTITY_MISMATCH";
    return PartitionReplayResult::kIdentityMismatch;
  }

  const CommandIdentity command_identity{decoded.command.command_id.bytes};
  const auto fingerprint = payload_fingerprint(record.value);
  if (!fingerprint.has_value()) {
    return fail_closed("MATCHING_COMMAND_FINGERPRINT_FAILED");
  }
  const auto observed = command_fingerprints_.find(command_identity);
  if (observed != command_fingerprints_.end()) {
    if (observed->second != *fingerprint) {
      return fail_closed("MATCHING_COMMAND_IDENTITY_CONFLICT");
    }
    return admit_duplicate(record.offset, suppress_publication);
  }
  const auto admission =
      admit_distinct(record.offset, decoded, *fingerprint,
                     suppress_publication);
  return admission == PartitionReplayResult::kAccepted && process_immediately
             ? drive_active_command()
             : admission;
}

PartitionReplayResult PartitionReplayCoordinator::admit_duplicate(
    std::int64_t offset, bool suppress_publication) {
  if (!publication_.has_input_capacity()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  const auto input_sequence = runtime_.reserve_input_sequence();
  if (!input_sequence.has_value()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  if (publication_.append_sequence(*input_sequence, offset) !=
      InputLedgerResult::kAccepted) {
    return fail_closed("MATCHING_INPUT_LEDGER_APPEND_FAILED");
  }
  if (!accepts_next_offset(offset)) {
    return fail_closed("ASSIGNED_COMMAND_OFFSET_GAP");
  }
  publication_.track_input(offset, *input_sequence, true);
  if (suppress_publication) {
    publication_.mark_completed(*this, offset);
    if (state_ == PartitionSessionState::kFailedClosed) {
      return PartitionReplayResult::kFailedClosed;
    }
  }
  return PartitionReplayResult::kDuplicate;
}

PartitionReplayResult PartitionReplayCoordinator::admit_distinct(
    std::int64_t offset, const MatchingCommandDecodeResult& decoded,
    const CommandFingerprint& fingerprint,
    bool suppress_publication) {
  if (command_fingerprints_.size() == maximum_distinct_commands_) {
    return fail_closed("MATCHING_COMMAND_DEDUPLICATION_CAPACITY_EXHAUSTED");
  }
  if (state_ == PartitionSessionState::kAwaitingOpen &&
      decoded.command.type != CoreCommandType::kOpenBarrier) {
    return fail_closed("MATCHING_OPEN_BARRIER_REQUIRED");
  }
  if (state_ == PartitionSessionState::kOpen &&
      decoded.command.type == CoreCommandType::kOpenBarrier) {
    return fail_closed("MATCHING_OPEN_BARRIER_REPEATED");
  }
  if (state_ == PartitionSessionState::kClosed) {
    return fail_closed("MATCHING_PARTITION_CLOSED");
  }
  if (decoded.command.type == CoreCommandType::kOpenBarrier &&
      !accepts_open_barrier(decoded)) {
    state_ = PartitionSessionState::kFailedClosed;
    failure_reason_ = "MATCHING_OPEN_BARRIER_IDENTITY_MISMATCH";
    return PartitionReplayResult::kIdentityMismatch;
  }
  if (!publication_.can_reserve_outputs(runtime_.maximum_output_events())) {
    return PartitionReplayResult::kOutputBackpressured;
  }
  if (!publication_.has_input_capacity()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  const auto input_sequence = runtime_.next_input_sequence();
  if (!input_sequence.has_value() || !runtime_.can_submit()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  if (publication_.append_sequence(*input_sequence, offset) !=
      InputLedgerResult::kAccepted) {
    return fail_closed("MATCHING_INPUT_LEDGER_APPEND_FAILED");
  }

  command_fingerprints_.emplace(
      CommandIdentity{decoded.command.command_id.bytes}, fingerprint);
  if (!accepts_next_offset(offset)) {
    return fail_closed("ASSIGNED_COMMAND_OFFSET_GAP");
  }
  publication_.track_input(offset, *input_sequence, false);
  active_command_ = ActiveCommand{.input_sequence = *input_sequence,
                                  .input_offset = offset,
                                  .context = decoded.command.context,
                                  .type = decoded.command.type,
                                  .suppress_publication = suppress_publication,
                                  .output_count = 0};
  const auto submitted = runtime_.submit(decoded.command);
  if (!submitted.has_value() || *submitted != *input_sequence) {
    return fail_closed("MATCHING_INPUT_RING_SUBMIT_FAILED");
  }
  return PartitionReplayResult::kAccepted;
}

PartitionReplayResult PartitionReplayCoordinator::drive_active_command() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!active_command_.has_value()) {
    return PartitionReplayResult::kAccepted;
  }
  const auto result = runtime_.process_one();
  if (const auto* rejection = std::get_if<MatchingProcessResult>(&result)) {
    return fail_closed(matching_core_rejection_reason(*rejection));
  }
  const auto step = std::get<MatchingRuntimeStep>(result);
  if (step == MatchingRuntimeStep::kOutputBackpressured) {
    return PartitionReplayResult::kOutputBackpressured;
  }
  if (step == MatchingRuntimeStep::kNoInput) {
    return fail_closed("MATCHING_RUNTIME_NO_INPUT");
  }

  return drain_active_command_outputs();
}

PartitionReplayResult PartitionReplayCoordinator::drain_active_command_outputs() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!active_command_.has_value()) {
    return PartitionReplayResult::kAccepted;
  }

  ActiveCommand &active = *active_command_;
  if (!publication_.contains_input(active.input_offset)) {
    return fail_closed("MATCHING_PENDING_INPUT_MISSING");
  }
  bool saw_end_of_input = false;
  while (const auto output = runtime_.take_output()) {
    if (const auto *end = std::get_if<RuntimeEndOfInput>(&*output)) {
      if (end->input_sequence != active.input_sequence || end->output_count != active.output_count) {
        return fail_closed("MATCHING_OUTPUT_SEQUENCE_CORRUPTED");
      }
      saw_end_of_input = true;
      break;
    }
    const auto queued = queue_active_event(active, std::get<RuntimeEventOutput>(*output));
    if (queued != PartitionReplayResult::kAccepted) {
      return queued;
    }
  }
  if (!saw_end_of_input) {
    return PartitionReplayResult::kInputBackpressured;
  }
  return complete_active_command(active);
}

PartitionReplayResult PartitionReplayCoordinator::queue_active_event(
    ActiveCommand& active, const RuntimeEventOutput& event) {
  if (event.input_sequence != active.input_sequence ||
      event.output_index != active.output_count || event.event.output_index < 0 ||
      std::cmp_not_equal(event.event.output_index, active.output_count)) {
    return fail_closed("MATCHING_OUTPUT_SEQUENCE_CORRUPTED");
  }
  ++active.output_count;
  if (active.suppress_publication) {
    if (execution_time_policy_ == ExecutionTimePolicy::kEnforceMonotonic) {
      replay_expected_events_.push_back(ExpectedReplayEvent{
          .source_input_offset = active.input_offset,
          .output_index = event.event.output_index,
          .source_command_id = event.event.source_command_id,
          .type = event.event.type});
    }
    return PartitionReplayResult::kAccepted;
  }
  if (event.event.type == CoreEventType::kTradeExecuted) {
    if (!event.event.executed_at_unix_ms.has_value() ||
        *event.event.executed_at_unix_ms < 0) {
      return fail_closed("MATCHING_EXECUTION_TIME_INVALID");
    }
    if (execution_time_policy_ == ExecutionTimePolicy::kEnforceMonotonic) {
      const auto floor = pending_trade_time_high_water_ms_.has_value()
                             ? pending_trade_time_high_water_ms_
                             : last_committed_trade_time_ms_;
      if (floor.has_value() && *event.event.executed_at_unix_ms < *floor) {
        return fail_closed("MATCHING_EXECUTION_TIME_REGRESSION");
      }
      pending_trade_time_high_water_ms_ = event.event.executed_at_unix_ms;
    }
  }
  if (publication_.publication_full()) {
    return fail_closed("MATCHING_PUBLICATION_CAPACITY_EXHAUSTED");
  }
  const auto encoded = MatchingEventEncoder::encode(active.context, active.input_offset, event.event);
  if (!encoded.has_value()) {
    return fail_closed("MATCHING_EVENT_ENCODING_FAILED");
  }
  publication_.enqueue(*encoded);
  return PartitionReplayResult::kAccepted;
}

PartitionReplayResult PartitionReplayCoordinator::complete_active_command(
    ActiveCommand& active) {
  const bool committed_replay = active.suppress_publication;
  const auto expected_output_count =
      committed_replay ? 0 : active.output_count;
  if (!publication_.seal_input(active.input_offset, expected_output_count)) {
    return fail_closed("MATCHING_PENDING_INPUT_MISSING");
  }
  if (active.type == CoreCommandType::kOpenBarrier ||
      active.type == CoreCommandType::kCloseBarrier) {
    if (!committed_replay) {
      pending_atomic_barrier_ = active.type;
    } else if (active.type == CoreCommandType::kOpenBarrier) {
      state_ = PartitionSessionState::kOpen;
    } else {
      state_ = PartitionSessionState::kClosed;
    }
  }
  const auto completed_input_offset = active.input_offset;
  active_command_.reset();
  if (committed_replay) {
    publication_.mark_completed(*this, completed_input_offset);
    if (state_ == PartitionSessionState::kFailedClosed) {
      return PartitionReplayResult::kFailedClosed;
    }
  }
  return PartitionReplayResult::kAccepted;
}

std::optional<PartitionReplayCoordinator::AtomicCommandBatch>
PartitionReplayCoordinator::sealed_atomic_command() const {
  return publication_.sealed_atomic_command(*this);
}

bool PartitionReplayCoordinator::acknowledge_atomic_commit(std::int64_t source_offset) {
  if (source_offset == std::numeric_limits<std::int64_t>::max() ||
      !publication_.acknowledge_atomic_batch(*this, source_offset)) {
    return false;
  }
  if (pending_atomic_barrier_ == CoreCommandType::kOpenBarrier) {
    state_ = PartitionSessionState::kOpen;
  } else if (pending_atomic_barrier_ == CoreCommandType::kCloseBarrier) {
    state_ = PartitionSessionState::kClosed;
  }
  pending_atomic_barrier_.reset();
  if (pending_trade_time_high_water_ms_.has_value()) {
    last_committed_trade_time_ms_ = pending_trade_time_high_water_ms_;
    pending_trade_time_high_water_ms_.reset();
  }
  return true;
}

PartitionReplayStatus PartitionReplayCoordinator::status() const {
  return {.state = state_,
          .highest_contiguous_completed_offset =
              publication_.highest_contiguous_completed_offset(),
          .next_commit_offset = publication_.next_commit_offset(*this),
          .pending_input_count = publication_.pending_input_count(),
          .pending_publication_count = publication_.pending_publication_count(),
          .maximum_pending_publications = publication_.maximum_pending_publications(),
          .reason = failure_reason_};
}

void PartitionReplayCoordinator::record_runtime_failure(std::string reason) {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return;
  }
  state_ = PartitionSessionState::kFailedClosed;
  failure_reason_ = std::move(reason);
}

bool PartitionReplayCoordinator::is_recovery_open_barrier(
    const AssignedCommandRecord& record) const {
  if (record.assignment != assignment_) {
    return false;
  }
  const MatchingCommandDecodeResult decoded = decoder_.decode(record.value);
  return decoded.accepted() &&
         decoded.command.type == CoreCommandType::kOpenBarrier &&
         record.key == uuid_text(decoded.command.command_id) &&
         accepts_context(decoded.command.context) &&
         accepts_open_barrier(decoded);
}

bool PartitionReplayCoordinator::accepts_context(const MatchingCommandContext &context) const {
  return context.partition_id == assignment_.partition &&
         context.artifact_identity.view() == identity_.artifact_identity &&
         context.trading_session_id.view() == identity_.trading_session_id &&
         context.routing_algorithm_version.view() == identity_.routing_algorithm_version;
}

bool PartitionReplayCoordinator::accepts_open_barrier(
    const MatchingCommandDecodeResult &decoded) const {
  return decoded.metadata.command_schema_version == identity_.command_schema_version &&
         decoded.metadata.event_schema_version == identity_.event_schema_version &&
         decoded.metadata.matching_image_digest == identity_.matching_image_digest;
}

bool PartitionReplayCoordinator::accepts_next_offset(std::int64_t offset) {
  if (offset < 0 ||
      (expected_next_input_offset_.has_value() && offset != *expected_next_input_offset_)) {
    return false;
  }
  if (!expected_next_input_offset_.has_value()) {
    expected_next_input_offset_ = offset;
  }
  expected_next_input_offset_ = offset + 1;
  return true;
}

PartitionReplayResult PartitionReplayCoordinator::fail_closed(std::string reason) {
  record_runtime_failure(std::move(reason));
  return PartitionReplayResult::kFailedClosed;
}

PartitionReplayResult PartitionReplayCoordinator::fail_retention(std::string reason) {
  record_runtime_failure(std::move(reason));
  return PartitionReplayResult::kRetentionInsufficient;
}

} // namespace simplematch::matching
