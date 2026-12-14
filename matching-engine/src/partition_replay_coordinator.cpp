#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/ingress/matching_command_decoder.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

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

std::string_view topology_profile_name(MatchingTopologyProfile profile) {
  switch (profile) {
    case MatchingTopologyProfile::kLocalFiveFourHundred:
      return "LOCAL_5_400";
  }
  return {};
}

bool valid_identity(const PinnedMatchingIdentity &identity) {
  return canonical_artifact_identity(identity.artifact_identity) &&
         !identity.trading_session_id.empty() &&
         !identity.routing_algorithm_version.empty() &&
         canonical_image_digest(identity.matching_image_digest) &&
         identity.command_schema_version == 1 && identity.event_schema_version == 1 &&
         identity.event_identity_version == 1;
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
  if (SHA256(
          reinterpret_cast<const unsigned char *>(value.data()), value.size(),
          digest.data()) == nullptr) {
    return std::nullopt;
  }
  std::optional<std::array<char, kFingerprintTextBufferLength>> encoded{std::in_place};
  for (std::size_t index = 0; index < digest.size(); ++index) {
    encoded->at(index * kHexDigitsPerByte) = kHex[digest.at(index) >> kHexNibbleBits];
    encoded->at((index * kHexDigitsPerByte) + 1) = kHex[digest.at(index) & kHexLowNibbleMask];
  }
  return encoded;
}

nlohmann::json metadata_json(const PartitionBaselineMetadata &metadata) {
  return {
      {"topic", metadata.assignment.topic},
      {"partition", metadata.assignment.partition},
      {"topologyProfile", std::string(topology_profile_name(metadata.assignment.profile))},
      {"artifactIdentity", metadata.identity.artifact_identity},
      {"tradingSessionId", metadata.identity.trading_session_id},
      {"routingAlgorithmVersion", metadata.identity.routing_algorithm_version},
      {"matchingImageDigest", metadata.identity.matching_image_digest},
      {"commandSchemaVersion", metadata.identity.command_schema_version},
      {"eventSchemaVersion", metadata.identity.event_schema_version},
      {"eventIdentityVersion", metadata.identity.event_identity_version},
      {"openBarrierOffset", metadata.open_barrier_offset},
      {"committedOffset", metadata.committed_offset}};
}

PartitionBaselineMetadata metadata_from_json(const nlohmann::json &value) {
  const auto &partition = value.at("partition");
  // A fresh Local baseline must pin its topology explicitly; never guess a legacy profile.
  const auto profile_name = value.at("topologyProfile").get<std::string>();
  const auto profile = parse_matching_topology_profile(profile_name);
  if (!profile.has_value()) {
    throw std::runtime_error("PVC baseline specifies an unsupported Matching topology profile");
  }
  const auto &command_schema = value.at("commandSchemaVersion");
  const auto &event_schema = value.at("eventSchemaVersion");
  const auto &event_identity = value.at("eventIdentityVersion");
  const auto &open_offset = value.at("openBarrierOffset");
  const auto &committed_offset = value.at("committedOffset");
  const auto is_version_one = [](const nlohmann::json &encoded) {
    return encoded.is_number_integer() && encoded == 1;
  };
  const auto valid_offset = [](const nlohmann::json &encoded) {
    if (!encoded.is_number_integer()) {
      return false;
    }
    if (encoded.is_number_unsigned()) {
      return encoded.get<std::uint64_t>() <=
             static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    }
    return encoded.get<std::int64_t>() >= 0;
  };
  if (!partition.is_number_integer() || partition < 0 ||
      partition >= matching_topology_limits(*profile).partition_count ||
      !is_version_one(command_schema) || !is_version_one(event_schema) ||
      !is_version_one(event_identity) || !valid_offset(open_offset) ||
      !valid_offset(committed_offset)) {
    throw std::runtime_error(
        "PVC baseline has an invalid partition, schema version, or offset");
  }
  const PartitionBaselineMetadata metadata{
      .assignment = {.topic = value.at("topic").get<std::string>(),
                     .partition = partition.get<std::int32_t>(),
                     .profile = *profile},
      .identity = {.artifact_identity =
                       value.at("artifactIdentity").get<std::string>(),
                   .trading_session_id =
                       value.at("tradingSessionId").get<std::string>(),
                   .routing_algorithm_version =
                       value.at("routingAlgorithmVersion").get<std::string>(),
                   .matching_image_digest =
                       value.at("matchingImageDigest").get<std::string>(),
                   .command_schema_version = command_schema.get<std::int32_t>(),
                   .event_schema_version = event_schema.get<std::int32_t>(),
                   .event_identity_version =
                       event_identity.get<std::int32_t>()},
      .open_barrier_offset = open_offset.get<std::int64_t>(),
      .committed_offset = committed_offset.get<std::int64_t>()};
  if (!valid_assignment(metadata.assignment) || !valid_identity(metadata.identity) ||
      metadata.open_barrier_offset < 0 ||
      metadata.committed_offset < metadata.open_barrier_offset ||
      metadata.committed_offset == std::numeric_limits<std::int64_t>::max()) {
    throw std::runtime_error("PVC baseline assignment, identity, or source offsets are invalid");
  }
  return metadata;
}

} // namespace

PvcBaselineMetadataStore::PvcBaselineMetadataStore(std::string file_path)
    : file_path_(std::move(file_path)) {
  if (file_path_.empty()) {
    throw std::invalid_argument("baseline metadata path must not be empty");
  }
}

std::optional<PartitionBaselineMetadata> PvcBaselineMetadataStore::load() const {
  if (!std::filesystem::exists(file_path_)) {
    return std::nullopt;
  }
  std::ifstream input(file_path_);
  if (!input) {
    throw std::runtime_error("PVC baseline store could not open its metadata file");
  }
  try {
    nlohmann::json encoded;
    input >> encoded;
    return metadata_from_json(encoded);
  } catch (const nlohmann::json::exception& failure) {
    throw std::runtime_error(std::string("PVC baseline metadata is invalid: ") +
                             failure.what());
  }
}

void PvcBaselineMetadataStore::save(const PartitionBaselineMetadata &metadata) const {
  if (!valid_assignment(metadata.assignment) || !valid_identity(metadata.identity) ||
      metadata.open_barrier_offset < 0 ||
      metadata.committed_offset < metadata.open_barrier_offset ||
      metadata.committed_offset == std::numeric_limits<std::int64_t>::max()) {
    throw std::invalid_argument("PVC baseline assignment, identity, or source offsets are invalid");
  }
  const std::filesystem::path destination(file_path_);
  if (!destination.parent_path().empty()) {
    std::filesystem::create_directories(destination.parent_path());
  }
  const std::filesystem::path temporary = destination.string() + ".next";
  {
    std::ofstream output(temporary, std::ios::trunc);
    if (!output) {
      throw std::runtime_error("PVC baseline store could not open its temporary metadata file");
    }
    output << metadata_json(metadata).dump() << '\n';
    output.flush();
    if (!output) {
      throw std::runtime_error("PVC baseline store could not flush its temporary metadata file");
    }
  }
  std::filesystem::rename(temporary, destination);
}

PartitionReplayCoordinator::PartitionReplayCoordinator(
    DirectKafkaPartitionAssignment assignment, PinnedMatchingIdentity identity,
    std::shared_ptr<const PartitionOwnershipPermit> ownership_permit,
    std::unique_ptr<DeterministicMatchingCore> core, std::size_t input_capacity,
    std::size_t output_capacity, std::size_t maximum_distinct_commands,
    std::size_t maximum_pending_publications)
    : assignment_(std::move(assignment)),
      identity_(std::move(identity)),
      ownership_permit_(std::move(ownership_permit)),
      decoder_(assignment_.profile),
      runtime_(std::move(core), input_capacity, output_capacity,
               ownership_permit_),
      publication_(input_capacity, maximum_pending_publications),
      maximum_distinct_commands_(maximum_distinct_commands) {
  const auto limits = matching_topology_limits(assignment_.profile);
  const bool local_capacity_invalid =
      assignment_.profile == MatchingTopologyProfile::kLocalFiveFourHundred &&
      (input_capacity != limits.input_capacity ||
       output_capacity != limits.output_capacity ||
       maximum_distinct_commands != limits.maximum_distinct_commands ||
       maximum_pending_publications != limits.maximum_pending_publications);
  if (!valid_assignment(assignment_) || !valid_identity(identity_) ||
      ownership_permit_ == nullptr ||
      ownership_permit_->partition_id() != assignment_.partition ||
      maximum_distinct_commands_ == 0 || local_capacity_invalid ||
      !publication_.can_reserve_outputs(runtime_.maximum_output_events())) {
    throw std::invalid_argument(
        "Replay coordinator requires valid assignment, identity, ownership, "
        "and capacity");
  }
}

const DirectKafkaPartitionAssignment &PartitionReplayCoordinator::assignment() const {
  return assignment_;
}

MatchingRuntime &PartitionReplayCoordinator::runtime() {
  return runtime_;
}

const MatchingRuntime &PartitionReplayCoordinator::runtime() const {
  return runtime_;
}

std::shared_ptr<const PartitionOwnershipPermit>
PartitionReplayCoordinator::ownership_permit() const {
  return ownership_permit_;
}

bool PartitionReplayCoordinator::ownership_permitted() const {
  return ownership_permit_->partition_id() == assignment_.partition &&
         ownership_permit_->allows_processing();
}

PartitionReplayResult PartitionReplayCoordinator::ingest(const AssignedCommandRecord &record) {
  return ingest_internal(record, false, true);
}

PartitionReplayResult PartitionReplayCoordinator::ingest_for_threaded_writer(
    const AssignedCommandRecord &record, bool suppress_publication) {
  return ingest_internal(record, suppress_publication, false);
}

PartitionReplayResult PartitionReplayCoordinator::continue_processing() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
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
  if (!ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  return drain_active_command_outputs();
}

PartitionReplayResult PartitionReplayCoordinator::ingest_internal(
    const AssignedCommandRecord &record, bool suppress_publication, bool process_immediately) {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  if (active_command_.has_value()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  if (atomic_publication_ && publication_.pending_input_count() != 0) {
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
    return fail_closed("MATCHING_COMMAND_DECODE_FAILED");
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
    return admit_duplicate(record.offset, decoded.command.context);
  }
  const auto admission =
      admit_distinct(record.offset, decoded, command_identity, *fingerprint,
                     suppress_publication);
  return admission == PartitionReplayResult::kAccepted && process_immediately
             ? drive_active_command()
             : admission;
}

PartitionReplayResult PartitionReplayCoordinator::admit_duplicate(
    std::int64_t offset, const MatchingCommandContext& context) {
  if (!publication_.has_input_capacity()) {
    return PartitionReplayResult::kInputBackpressured;
  }
  const auto input_sequence = runtime_.reserve_input_sequence();
  if (!input_sequence.has_value()) {
    return ownership_permitted() ? PartitionReplayResult::kInputBackpressured
                                 : PartitionReplayResult::kOwnershipDenied;
  }
  if (publication_.append_sequence(*input_sequence, offset) !=
      InputLedgerResult::kAccepted) {
    return fail_closed("MATCHING_INPUT_LEDGER_APPEND_FAILED");
  }
  if (!accepts_next_offset(offset)) {
    return fail_closed("ASSIGNED_COMMAND_OFFSET_GAP");
  }
  publication_.track_input(offset, *input_sequence, context, true);
  if (!atomic_publication_) {
    publication_.mark_completed(*this, offset);
  }
  return PartitionReplayResult::kDuplicate;
}

PartitionReplayResult PartitionReplayCoordinator::admit_distinct(
    std::int64_t offset, const MatchingCommandDecodeResult& decoded,
    const CommandIdentity& command_identity, const CommandFingerprint& fingerprint,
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
  const auto input_sequence = runtime_.submit(decoded.command);
  if (!input_sequence.has_value()) {
    return ownership_permitted() ? PartitionReplayResult::kInputBackpressured
                                 : PartitionReplayResult::kOwnershipDenied;
  }
  if (publication_.append_sequence(*input_sequence, offset) !=
      InputLedgerResult::kAccepted) {
    return fail_closed("MATCHING_INPUT_LEDGER_APPEND_FAILED");
  }

  command_fingerprints_.emplace(command_identity, fingerprint);
  if (!accepts_next_offset(offset)) {
    return fail_closed("ASSIGNED_COMMAND_OFFSET_GAP");
  }
  publication_.track_input(offset, *input_sequence, decoded.command.context, false);
  active_command_ = ActiveCommand{.input_sequence = *input_sequence,
                                  .input_offset = offset,
                                  .context = decoded.command.context,
                                  .type = decoded.command.type,
                                  .suppress_publication = suppress_publication,
                                  .output_count = 0};
  return PartitionReplayResult::kAccepted;
}

PartitionReplayResult PartitionReplayCoordinator::drive_active_command() {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  if (!active_command_.has_value()) {
    return PartitionReplayResult::kAccepted;
  }
  const MatchingRuntimeStep step = runtime_.process_one();
  if (step == MatchingRuntimeStep::kOutputBackpressured) {
    return PartitionReplayResult::kOutputBackpressured;
  }
  if (step == MatchingRuntimeStep::kOwnershipDenied) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  if (step == MatchingRuntimeStep::kCoreRejected || step == MatchingRuntimeStep::kNoInput) {
    return fail_closed("MATCHING_CORE_REJECTED_COMMAND");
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
    return PartitionReplayResult::kAccepted;
  }
  if (publication_.publication_full()) {
    return fail_closed("MATCHING_PUBLICATION_CAPACITY_EXHAUSTED");
  }
  const auto encoded = event_encoder_.encode(active.context, active.input_offset, event.event);
  if (!encoded.has_value()) {
    return fail_closed("MATCHING_EVENT_ENCODING_FAILED");
  }
  return publication_.enqueue(*this, *encoded);
}

PartitionReplayResult PartitionReplayCoordinator::complete_active_command(
    ActiveCommand& active) {
  const auto expected_output_count =
      active.suppress_publication ? 0 : active.output_count;
  publication_.seal_input(active.input_offset, expected_output_count);
  if (active.type == CoreCommandType::kOpenBarrier ||
      active.type == CoreCommandType::kCloseBarrier) {
    if (atomic_publication_) {
      pending_atomic_barrier_ = active.type;
    } else if (active.type == CoreCommandType::kOpenBarrier) {
      state_ = PartitionSessionState::kOpen;
      open_barrier_offset_ = active.input_offset;
    } else {
      state_ = PartitionSessionState::kClosed;
    }
  }
  const auto completed_input_offset = active.input_offset;
  active_command_.reset();
  if (expected_output_count == 0 && !atomic_publication_) {
    publication_.mark_completed(*this, completed_input_offset);
  }
  return PartitionReplayResult::kAccepted;
}

std::optional<MatchingEventRecord>
PartitionReplayCoordinator::next_unacknowledged_publication() const {
  auto offer = publication_.next_publication(*this);
  if (!offer.has_value()) {
    return std::nullopt;
  }
  return std::move(offer->record);
}

bool PartitionReplayCoordinator::publication_retry_pending() const noexcept {
  return publication_.publication_retry_pending();
}

std::optional<std::uint64_t> PartitionReplayCoordinator::publication_id_for(
    std::int64_t input_offset, std::int32_t output_index) const {
  const auto id = publication_.publication_id_for(input_offset, output_index);
  return id.has_value() ? std::optional{id->value} : std::nullopt;
}

PartitionReplayResult PartitionReplayCoordinator::mark_publication_submitted(
    std::int64_t input_offset, std::int32_t output_index,
    std::uint64_t publication_id) {
  return publication_.mark_publication_submitted(
      *this, input_offset, output_index,
      PartitionPublicationLifecycle::PublicationId{publication_id});
}

PartitionReplayResult PartitionReplayCoordinator::acknowledge_published(
    std::int64_t input_offset, std::int32_t output_index) {
  return publication_.acknowledge_published(*this, input_offset, output_index);
}

PartitionReplayResult PartitionReplayCoordinator::acknowledge_published(
    std::uint64_t publication_id, MatchingPublicationDelivery delivery) {
  return publication_.acknowledge_published(
      *this, PartitionPublicationLifecycle::PublicationId{publication_id},
      delivery);
}

std::optional<std::int64_t> PartitionReplayCoordinator::next_commit_offset()
    const {
  const auto offset = publication_.next_commit_offset(*this);
  return offset.has_value() ? std::optional{offset->value} : std::nullopt;
}

bool PartitionReplayCoordinator::acknowledge_commit(std::int64_t next_offset) {
  return publication_.acknowledge_commit(
      *this, PartitionPublicationLifecycle::KafkaNextOffset{next_offset});
}

void PartitionReplayCoordinator::enable_atomic_publication() {
  if (atomic_publication_ || active_command_ ||
      publication_.pending_input_count() != 0 ||
      publication_.pending_publication_count() != 0) {
    throw std::logic_error("Atomic Matching publication must be selected before admission");
  }
  atomic_publication_ = true;
}

std::optional<PartitionReplayCoordinator::AtomicCommandBatch>
PartitionReplayCoordinator::sealed_atomic_command() const {
  return atomic_publication_ ? publication_.sealed_atomic_command(*this) : std::nullopt;
}

bool PartitionReplayCoordinator::acknowledge_atomic_commit(std::int64_t source_offset) {
  if (!atomic_publication_ || source_offset == std::numeric_limits<std::int64_t>::max() ||
      !publication_.acknowledge_atomic_batch(*this, source_offset) ||
      !acknowledge_commit(source_offset + 1)) {
    return false;
  }
  if (pending_atomic_barrier_ == CoreCommandType::kOpenBarrier) {
    state_ = PartitionSessionState::kOpen;
    open_barrier_offset_ = source_offset;
  } else if (pending_atomic_barrier_ == CoreCommandType::kCloseBarrier) {
    state_ = PartitionSessionState::kClosed;
  }
  pending_atomic_barrier_.reset();
  return true;
}

std::optional<PartitionBaselineMetadata> PartitionReplayCoordinator::baseline_metadata() const {
  if (!open_barrier_offset_.has_value()) {
    return std::nullopt;
  }
  const auto committed_offset = publication_.committed_offset();
  if (!committed_offset.has_value()) {
    return std::nullopt;
  }
  return PartitionBaselineMetadata{
      .assignment = assignment_,
      .identity = identity_,
      .open_barrier_offset = *open_barrier_offset_,
      .committed_offset = *committed_offset};
}

PartitionReplayStatus PartitionReplayCoordinator::status() const {
  return {.state = state_,
          .ownership = ownership_permit_->status(),
          .highest_contiguous_completed_offset =
              publication_.highest_contiguous_completed_offset(),
          .next_commit_offset = next_commit_offset(),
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
         decoded.metadata.event_identity_version == identity_.event_identity_version &&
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
  state_ = PartitionSessionState::kFailedClosed;
  failure_reason_ = std::move(reason);
  return PartitionReplayResult::kFailedClosed;
}

PartitionReplayResult PartitionReplayCoordinator::fail_retention(std::string reason) {
  state_ = PartitionSessionState::kFailedClosed;
  failure_reason_ = std::move(reason);
  return PartitionReplayResult::kRetentionInsufficient;
}

DirectPartitionRuntimeDriver::DirectPartitionRuntimeDriver(
    DirectPartitionKafkaConsumer &consumer, PartitionReplayCoordinator &coordinator)
    : consumer_(consumer), coordinator_(coordinator) {}

bool DirectPartitionRuntimeDriver::start() {
  if (!coordinator_.ownership_permitted()) {
    return false;
  }
  consumer_.assign(coordinator_.assignment());
  pending_threaded_record_.reset();
  return true;
}

PartitionReplayResult DirectPartitionRuntimeDriver::poll_once() {
  if (!coordinator_.ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  const auto record = consumer_.poll();
  return record.has_value() ? coordinator_.ingest(*record) : coordinator_.continue_processing();
}

PartitionReplayResult DirectPartitionRuntimeDriver::poll_once_threaded() {
  if (!coordinator_.ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  if (!pending_threaded_record_.has_value()) {
    pending_threaded_record_ = consumer_.poll();
  }
  if (!pending_threaded_record_.has_value()) {
    return PartitionReplayResult::kAccepted;
  }
  const auto result =
      coordinator_.ingest_for_threaded_writer(*pending_threaded_record_);
  if (result != PartitionReplayResult::kInputBackpressured &&
      result != PartitionReplayResult::kOutputBackpressured &&
      result != PartitionReplayResult::kOwnershipDenied) {
    pending_threaded_record_.reset();
  }
  return result;
}

bool DirectPartitionRuntimeDriver::commit_completed_synchronously() {
  return coordinator_.commit_completed(consumer_);
}

} // namespace simplematch::matching
