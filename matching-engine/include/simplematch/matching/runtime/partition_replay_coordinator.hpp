#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/ingress/matching_command_decoder.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

namespace simplematch::matching {

class MatchingRuntimeSupervisor;

/** The one Kafka partition configured for a matching-N process; no consumer group is involved. */
struct DirectKafkaPartitionAssignment {
  std::string topic;
  std::int32_t partition;
  // Preserve aggregate designated initialization for this pinned Kafka boundary.
  // NOLINTNEXTLINE(misc-non-private-member-variables-in-classes)
  MatchingTopologyProfile profile{MatchingTopologyProfile::kLocalFiveFourHundred};

  bool operator==(const DirectKafkaPartitionAssignment &) const = default;
};

/** One raw record received from the assigned matching.commands partition. */
struct AssignedCommandRecord {
  DirectKafkaPartitionAssignment assignment;
  std::int64_t offset;
  std::string key;
  std::string value;
};

/**
 * Reads one bounded retained batch from the Kafka recovery adapter.
 *
 * <p>The reader returns records in ascending, contiguous offset order, returns no more than the
 * requested maximum, and returns an empty batch only when the requested range is empty or the
 * retention source cannot provide the next record.</p>
 */
using RetainedRecordBatchReader = std::function<std::vector<AssignedCommandRecord>(
    std::int64_t first_offset, std::int64_t end_offset, std::size_t maximum_records)>;

/** Kafka offsets needed to decide whether a retained replay can complete safely. */
struct DirectKafkaPartitionOffsets {
  std::int64_t earliest_retained_offset;
  std::int64_t end_offset;
  std::optional<std::int64_t> committed_offset;
};

/** Infrastructure boundary implemented by a Kafka adapter with direct assign(), never subscribe(). */
class DirectPartitionKafkaConsumer {
public:
  DirectPartitionKafkaConsumer() = default;
  DirectPartitionKafkaConsumer(const DirectPartitionKafkaConsumer&) = default;
  DirectPartitionKafkaConsumer& operator=(const DirectPartitionKafkaConsumer&) = default;
  DirectPartitionKafkaConsumer(DirectPartitionKafkaConsumer&&) = default;
  DirectPartitionKafkaConsumer& operator=(DirectPartitionKafkaConsumer&&) = default;
  virtual ~DirectPartitionKafkaConsumer() = default;

  virtual void assign(const DirectKafkaPartitionAssignment &assignment) = 0;
  [[nodiscard]] virtual std::optional<AssignedCommandRecord> poll() = 0;
  virtual void commit_synchronously(std::int64_t next_offset) = 0;

  /** Returns retained low/high offsets and the consumer group's committed next offset. */
  [[nodiscard]] virtual DirectKafkaPartitionOffsets offsets() {
    throw std::logic_error("Kafka consumer does not expose partition offsets");
  }

  /** Reads at most maximum_records from [first_offset, end_offset). */
  [[nodiscard]] virtual std::vector<AssignedCommandRecord> read_retained_batch(
      std::int64_t first_offset, std::int64_t end_offset, std::size_t maximum_records) {
    static_cast<void>(first_offset);
    static_cast<void>(end_offset);
    static_cast<void>(maximum_records);
    throw std::logic_error("Kafka consumer does not expose retained replay");
  }

  /** Moves the assigned consumer to an absolute offset after recovery. */
  virtual void seek(std::int64_t next_offset) {
    static_cast<void>(next_offset);
    throw std::logic_error("Kafka consumer does not expose seeking");
  }
};

/** Session-pinned identities verified by the Open Barrier and every command. */
struct PinnedMatchingIdentity {
  std::string artifact_identity;
  std::string trading_session_id;
  std::string routing_algorithm_version;
  std::string matching_image_digest;
  std::int32_t command_schema_version{1};
  std::int32_t event_schema_version{1};
  std::int32_t event_identity_version{1};

  bool operator==(const PinnedMatchingIdentity &) const = default;
};

/** Bounded PVC acceleration metadata; Kafka commands remain the recovery authority. */
struct PartitionBaselineMetadata {
  DirectKafkaPartitionAssignment assignment;
  PinnedMatchingIdentity identity;
  std::int64_t open_barrier_offset;
  std::int64_t committed_offset;

  bool operator==(const PartitionBaselineMetadata &) const = default;
};

/** Persists only replay coordinates and pins; it never contains a Matching order-book snapshot. */
class PvcBaselineMetadataStore {
public:
  explicit PvcBaselineMetadataStore(std::string file_path);

  [[nodiscard]] std::optional<PartitionBaselineMetadata> load() const;
  void save(const PartitionBaselineMetadata &metadata) const;

private:
  std::string file_path_;
};

enum class PartitionSessionState { kAwaitingOpen, kOpen, kClosed, kFailedClosed };

enum class PartitionReplayResult {
  kAccepted,
  kDuplicate,
  kOwnershipDenied,
  kInputBackpressured,
  kOutputBackpressured,
  kRecovered,
  kMissingRetainedOpenBarrier,
  kRetentionInsufficient,
  kIdentityMismatch,
  kFailedClosed
};

/** Outcome of one already-submitted command, never of the full recovery. */
enum class ThreadedRecoveryStepResult : std::uint8_t { kCompleted, kStopped };
using ThreadedRecoveryStep = std::function<ThreadedRecoveryStepResult()>;

/** Readiness-relevant progress exported without Kafka client implementation types. */
struct PartitionReplayStatus {
  PartitionSessionState state;
  PartitionOwnershipStatus ownership;
  std::optional<std::int64_t> highest_contiguous_completed_offset;
  std::optional<std::int64_t> next_commit_offset;
  std::size_t pending_input_count;
  std::size_t pending_publication_count;
  std::size_t maximum_pending_publications;
  std::string reason;
};

/**
 * Rebuilds one partition from its retained Open Barrier and tracks
 * publication-before-commit.
 *
 * <p>The Driver owns the Kafka adapters and supervisor. The coordinator's
 * private publication lifecycle sequences publication, delivery, and commit
 * through those adapters. Direct state operations remain available for
 * tests.</p>
 */
class PartitionReplayCoordinator {
public:
  PartitionReplayCoordinator(
      DirectKafkaPartitionAssignment assignment,
      PinnedMatchingIdentity identity,
      std::shared_ptr<const PartitionOwnershipPermit> ownership_permit,
      std::unique_ptr<DeterministicMatchingCore> core,
      std::size_t input_capacity,
      std::size_t output_capacity,
      std::size_t maximum_distinct_commands,
      std::size_t maximum_pending_publications);

  [[nodiscard]] const DirectKafkaPartitionAssignment &assignment() const;
  /** Exposes the transport-free runtime to the single-writer supervisor. */
  [[nodiscard]] MatchingRuntime &runtime();
  [[nodiscard]] const MatchingRuntime &runtime() const;
  /** Exposes the immutable ownership adapter to infrastructure lifecycle components. */
  [[nodiscard]] std::shared_ptr<const PartitionOwnershipPermit> ownership_permit() const;
  [[nodiscard]] bool ownership_permitted() const;
  [[nodiscard]] PartitionReplayResult ingest(const AssignedCommandRecord &record);
  /** Ingress-only path; the writer supervisor processes the submitted command later. */
  [[nodiscard]] PartitionReplayResult ingest_for_threaded_writer(
      const AssignedCommandRecord &record, bool suppress_publication = false);
  [[nodiscard]] PartitionReplayResult continue_processing();
  /** Publisher-side path that drains output frames after the writer has processed one input. */
  [[nodiscard]] PartitionReplayResult drain_threaded_outputs();
  [[nodiscard]] std::optional<MatchingEventRecord> next_unacknowledged_publication() const;
  /** Returns true while an ambiguous or non-persisted publication must be retried first. */
  [[nodiscard]] bool publication_retry_pending() const noexcept;
  [[nodiscard]] std::optional<std::uint64_t> publication_id_for(
      std::int64_t input_offset, std::int32_t output_index) const;
  [[nodiscard]] PartitionReplayResult mark_publication_submitted(
      std::int64_t input_offset, std::int32_t output_index, std::uint64_t publication_id);
  [[nodiscard]] PartitionReplayResult acknowledge_published(
      std::int64_t input_offset, std::int32_t output_index);
  [[nodiscard]] PartitionReplayResult acknowledge_published(
      std::uint64_t publication_id, MatchingPublicationDelivery delivery);
  [[nodiscard]] std::optional<std::int64_t> next_commit_offset() const;
  [[nodiscard]] bool acknowledge_commit(std::int64_t next_offset);
  /** Selects a complete EOI-sealed command for atomic Kafka publication. */
  struct AtomicCommandBatch {
    std::int64_t source_offset;
    std::vector<MatchingEventRecord> outputs;
  };
  /** Enables commit-only completion before any command is admitted. */
  void enable_atomic_publication();
  [[nodiscard]] std::optional<AtomicCommandBatch> sealed_atomic_command() const;
  /** Must be called only after Kafka confirms outputs and source next committed. */
  [[nodiscard]] bool acknowledge_atomic_commit(std::int64_t source_offset);
  [[nodiscard]] std::optional<PartitionBaselineMetadata> baseline_metadata() const;
  [[nodiscard]] PartitionReplayStatus status() const;

  /** Records a terminal failure reported by the external writer supervisor. */
  void record_runtime_failure(std::string reason);

  [[nodiscard]] PartitionReplayResult recover(
      const PartitionBaselineMetadata &baseline,
      std::int64_t earliest_retained_offset,
      std::span<const AssignedCommandRecord> retained_records);
  /** Rebuilds from a baseline while retaining only one bounded Kafka batch at a time. */
  [[nodiscard]] PartitionReplayResult recover(
      const PartitionBaselineMetadata &baseline,
      std::int64_t earliest_retained_offset,
      const RetainedRecordBatchReader &reader);
  /** Replays through the caller-owned pinned writer instead of mutating the core inline. */
  [[nodiscard]] PartitionReplayResult recover_threaded(
      const PartitionBaselineMetadata &baseline,
      std::int64_t earliest_retained_offset,
      const RetainedRecordBatchReader &reader,
      const ThreadedRecoveryStep &execution_step);
  [[nodiscard]] PartitionReplayResult recover_from_retained_records(
      std::int64_t earliest_retained_offset,
      std::int64_t committed_offset,
      std::span<const AssignedCommandRecord> retained_records);
  /** Scans for the latest valid Open Barrier and replays it using bounded Kafka batches. */
  [[nodiscard]] PartitionReplayResult recover_from_retained_batches(
      std::int64_t earliest_retained_offset,
      std::int64_t committed_offset,
      const RetainedRecordBatchReader &reader);
  /** Finds a valid retained Open Barrier without mutating runtime state. */
  [[nodiscard]] std::optional<PartitionBaselineMetadata>
  discover_retained_recovery_baseline(
      std::int64_t earliest_retained_offset,
      std::int64_t committed_offset,
      const RetainedRecordBatchReader &reader) const;

private:
  struct CommandIdentity {
    decltype(CoreUuid::bytes) bytes;

    auto operator<=>(const CommandIdentity &) const = default;
  };
  static constexpr std::size_t kFingerprintTextBytes = 65;
  using CommandFingerprint = std::array<char, kFingerprintTextBytes>;

  enum class PublicationProgress { kReady, kRetryPending, kUnavailable };

  // The Driver owns the supervisor and calls these effects on its single
  // caller thread. Legacy direct coordinator APIs delegate to the same state.
  friend class MatchingPartitionRuntimeDriver;
  friend class DirectPartitionRuntimeDriver;
  [[nodiscard]] PublicationProgress progress_publications(
      MatchingEventPublisher& publisher, MatchingRuntimeSupervisor& supervisor);
  // Reports whether the live step may continue, not whether a commit existed.
  // An unacknowledged broker commit propagates its adapter exception.
  [[nodiscard]] bool commit_completed(DirectPartitionKafkaConsumer& consumer,
                                      MatchingRuntimeSupervisor& supervisor);
  [[nodiscard]] bool commit_completed(DirectPartitionKafkaConsumer& consumer);
  [[nodiscard]] bool synchronize_supervisor_failure(
      MatchingRuntimeSupervisor& supervisor);

  class PartitionPublicationLifecycle {
   public:
    PartitionPublicationLifecycle(std::size_t input_capacity,
                                  std::size_t maximum_pending_publications);
    [[nodiscard]] std::size_t input_capacity() const noexcept;
    [[nodiscard]] bool has_input_capacity() const noexcept;
    [[nodiscard]] bool can_reserve_outputs(std::size_t count) const noexcept;
    [[nodiscard]] bool publication_full() const noexcept;
    [[nodiscard]] bool contains_input(std::int64_t offset) const;
    [[nodiscard]] InputLedgerResult append_sequence(InputSequence sequence,
                                                    std::int64_t offset);
    void track_input(std::int64_t offset, InputSequence sequence,
                     const MatchingCommandContext& context, bool processed);
    void seal_input(std::int64_t offset, std::size_t output_count);
    [[nodiscard]] PartitionReplayResult enqueue(
        PartitionReplayCoordinator& owner, const MatchingEventRecord& record);
    void mark_completed(PartitionReplayCoordinator& owner,
                        std::int64_t input_offset);
    [[nodiscard]] bool publication_retry_pending() const noexcept;
    struct PublicationId {
      std::uint64_t value;
      bool operator==(const PublicationId&) const = default;
    };
    struct KafkaNextOffset {
      std::int64_t value;
    };
    // Keep the encoded bytes alive across adapter calls without exposing a
    // reference into the pending queue. Selection also captures its ID.
    struct PublicationOffer {
      PublicationOffer(const MatchingEventRecord& selected_record, PublicationId selected_id)
          : record(selected_record), id(selected_id) {}

      MatchingEventRecord record;
      PublicationId id;
    };
    [[nodiscard]] std::optional<PublicationOffer> next_publication(
        const PartitionReplayCoordinator& owner) const;
    [[nodiscard]] std::optional<PublicationId> publication_id_for(
        std::int64_t input_offset, std::int32_t output_index) const;
    [[nodiscard]] PartitionReplayResult mark_publication_submitted(
        PartitionReplayCoordinator& owner, std::int64_t input_offset,
        std::int32_t output_index, PublicationId publication_id);
    [[nodiscard]] PartitionReplayResult acknowledge_published(
        PartitionReplayCoordinator& owner, std::int64_t input_offset,
        std::int32_t output_index);
    [[nodiscard]] PartitionReplayResult acknowledge_published(
        PartitionReplayCoordinator& owner, PublicationId publication_id,
        MatchingPublicationDelivery delivery);
    [[nodiscard]] std::optional<KafkaNextOffset> next_commit_offset(
        const PartitionReplayCoordinator& owner) const;
    [[nodiscard]] std::optional<AtomicCommandBatch> sealed_atomic_command(
        const PartitionReplayCoordinator& owner) const;
    /** Completes the already broker-committed command without copying its output bytes. */
    [[nodiscard]] bool acknowledge_atomic_batch(PartitionReplayCoordinator& owner,
                                                 std::int64_t source_offset);
    [[nodiscard]] bool acknowledge_commit(PartitionReplayCoordinator& owner,
                                          KafkaNextOffset next_offset);
    [[nodiscard]] std::optional<std::int64_t> committed_offset() const noexcept;
    [[nodiscard]] std::optional<std::int64_t>
    highest_contiguous_completed_offset() const;
    [[nodiscard]] std::size_t pending_input_count() const noexcept;
    [[nodiscard]] std::size_t pending_publication_count() const noexcept;
    [[nodiscard]] std::size_t maximum_pending_publications() const noexcept;
    void reset_committed() noexcept;
    [[nodiscard]] bool restore_committed(std::int64_t last_offset);
    [[nodiscard]] PublicationProgress progress(
        PartitionReplayCoordinator& owner, MatchingEventPublisher& publisher,
        MatchingRuntimeSupervisor& supervisor);
    [[nodiscard]] bool commit(PartitionReplayCoordinator& owner,
                              DirectPartitionKafkaConsumer& consumer);
    [[nodiscard]] bool commit(PartitionReplayCoordinator& owner,
                              DirectPartitionKafkaConsumer& consumer,
                              MatchingRuntimeSupervisor& supervisor);

   private:
    struct PendingInput {
      InputSequence input_sequence;
      MatchingCommandContext context;
      std::size_t expected_output_count{};
      std::set<std::int32_t> acknowledged_output_indices;
      bool processed{};
    };

    enum class PublicationState { kPending, kSubmitted, kAcknowledged };

    struct PendingPublication {
      PendingPublication(MatchingEventRecord encoded_record, PublicationId id)
          : record(std::move(encoded_record)), publication_id(id) {}

      MatchingEventRecord record;
      PublicationState state{PublicationState::kPending};
      PublicationId publication_id;
    };

    [[nodiscard]] bool publish_pending_events(
        PartitionReplayCoordinator& owner, MatchingEventPublisher& publisher,
        MatchingRuntimeSupervisor& supervisor);
    [[nodiscard]] bool service_async_publications(
        PartitionReplayCoordinator& owner, MatchingEventPublisher& publisher,
        MatchingRuntimeSupervisor& supervisor);
    [[nodiscard]] bool submit_async_publications(
        PartitionReplayCoordinator& owner, MatchingEventPublisher& publisher,
        MatchingRuntimeSupervisor& supervisor);
    [[nodiscard]] PartitionReplayResult acknowledge_publication(
        PartitionReplayCoordinator& owner, PendingPublication& publication);
    void release_completed_inputs();

    InputOffsetLedger input_ledger_;
    std::size_t maximum_pending_publications_;
    std::optional<std::int64_t> committed_offset_;
    std::map<std::int64_t, std::unique_ptr<PendingInput>> pending_inputs_;
    std::deque<PendingPublication> pending_publications_;
    std::optional<PublicationId> retry_publication_id_;
    PublicationId next_publication_id_{1};
  };

  struct ActiveCommand {
    InputSequence input_sequence;
    std::int64_t input_offset;
    MatchingCommandContext context;
    CoreCommandType type;
    bool suppress_publication;
    std::size_t output_count{};
  };

  [[nodiscard]] PartitionReplayResult ingest_internal(
      const AssignedCommandRecord &record, bool suppress_publication, bool process_immediately);
  [[nodiscard]] PartitionReplayResult admit_duplicate(
      std::int64_t offset, const MatchingCommandContext& context);
  [[nodiscard]] PartitionReplayResult admit_distinct(
      std::int64_t offset, const MatchingCommandDecodeResult& decoded,
      const CommandIdentity& command_identity, const CommandFingerprint& fingerprint,
      bool suppress_publication);
  [[nodiscard]] PartitionReplayResult drive_active_command();
  [[nodiscard]] PartitionReplayResult drain_active_command_outputs();
  [[nodiscard]] PartitionReplayResult queue_active_event(
      ActiveCommand& active, const RuntimeEventOutput& event);
  [[nodiscard]] PartitionReplayResult complete_active_command(ActiveCommand& active);
  [[nodiscard]] bool accepts_context(const MatchingCommandContext &context) const;
  [[nodiscard]] bool accepts_open_barrier(const MatchingCommandDecodeResult &decoded) const;
  [[nodiscard]] bool accepts_next_offset(std::int64_t offset);
  // Recovery coordinates are separate from the persisted inclusive metadata.
  struct RecordOffset {
    std::int64_t value;
  };
  struct RecoveryNextOffset {
    std::int64_t value;
  };
  class RecoveryRange {
   public:
    [[nodiscard]] static constexpr std::optional<RecoveryRange> from_inclusive(
        RecordOffset first, RecordOffset last) noexcept;
    [[nodiscard]] constexpr RecordOffset first() const noexcept {
      return first_;
    }
    [[nodiscard]] constexpr RecoveryNextOffset end() const noexcept {
      return end_;
    }
    [[nodiscard]] constexpr RecordOffset last() const noexcept {
      return RecordOffset{end_.value - 1};
    }

   private:
    constexpr RecoveryRange(RecordOffset first, RecoveryNextOffset end) noexcept
        : first_(first), end_(end) {}
    RecordOffset first_;
    RecoveryNextOffset end_;
  };
  // Only the coordinator can construct a plan. The Driver carries the value
  // across the startup gate without accessing or editing its coordinates.
  class ReplayPlan {
   private:
    friend class PartitionReplayCoordinator;
    ReplayPlan(const PartitionBaselineMetadata& baseline, RecordOffset earliest,
               RecoveryRange range)
        : baseline_(baseline), earliest_(earliest), range_(range) {
      // The persisted watermark is a hint, not the broker commit boundary.
      baseline_.committed_offset = range_.last().value;
    }

    PartitionBaselineMetadata baseline_;
    RecordOffset earliest_;
    RecoveryRange range_;
  };
  struct NoReplay {};
  struct PreparationFailure {};
  using RecoveryPreparation =
      std::variant<NoReplay, PreparationFailure, ReplayPlan>;
  // Only a verified complete range can produce Recovered.
  struct RecoveryStopped {
    PartitionReplayResult result;
  };
  struct Recovered {
    RecoveryNextOffset next;
  };
  using RecoveryExecution = std::variant<RecoveryStopped, Recovered>;

  [[nodiscard]] RecoveryPreparation prepare_recovery(
      DirectPartitionKafkaConsumer& consumer,
      const PvcBaselineMetadataStore* baseline_store,
      bool allow_missing_baseline_store = false) const;
  [[nodiscard]] RecoveryExecution execute_recovery(
      DirectPartitionKafkaConsumer& consumer, const ReplayPlan& plan,
      const ThreadedRecoveryStep& execution_step);
  /** Validates a persisted hint against the assignment and broker boundary. */
  [[nodiscard]] bool validate_recovery_baseline(
      const PartitionBaselineMetadata& baseline,
      std::int64_t earliest_retained_offset,
      std::int64_t committed_next_offset) const;
  [[nodiscard]] std::optional<PartitionReplayResult> recovery_guard(
      const RetainedRecordBatchReader& reader,
      const ThreadedRecoveryStep* execution_step);
  [[nodiscard]] std::optional<PartitionReplayResult> validate_replay(
      const PartitionBaselineMetadata& baseline, RecordOffset earliest,
      const RetainedRecordBatchReader& reader,
      const ThreadedRecoveryStep* execution_step);
  [[nodiscard]] RecoveryExecution replay_range(
      const RecoveryRange& range, const RetainedRecordBatchReader& reader,
      const ThreadedRecoveryStep* execution_step);
  [[nodiscard]] PartitionReplayResult recover_baseline(
      const PartitionBaselineMetadata& baseline, RecordOffset earliest,
      const RetainedRecordBatchReader& reader,
      const ThreadedRecoveryStep* execution_step);
  [[nodiscard]] PartitionReplayResult recover_retained(
      RecordOffset earliest, RecordOffset last,
      const RetainedRecordBatchReader& reader);
  enum class ScanFailure { kGap, kOversize, kMissingBarrier };
  using ScanResult = std::variant<ScanFailure, PartitionBaselineMetadata>;
  [[nodiscard]] ScanResult scan_recovery_baseline(
      const RecoveryRange& range,
      const RetainedRecordBatchReader& reader) const;
  [[nodiscard]] bool is_recovery_open_barrier(
      const AssignedCommandRecord& record) const;
  [[nodiscard]] static PartitionReplayResult recovery_result(
      const RecoveryExecution& execution) noexcept;
  [[nodiscard]] PartitionReplayResult fail_retention(std::string reason);
  [[nodiscard]] PartitionReplayResult fail_closed(std::string reason);

  DirectKafkaPartitionAssignment assignment_;
  PinnedMatchingIdentity identity_;
  std::shared_ptr<const PartitionOwnershipPermit> ownership_permit_;
  MatchingCommandDecoder decoder_;
  MatchingEventEncoder event_encoder_;
  MatchingRuntime runtime_;
  PartitionPublicationLifecycle publication_;
  std::size_t maximum_distinct_commands_;
  PartitionSessionState state_{PartitionSessionState::kAwaitingOpen};
  std::string failure_reason_;
  std::optional<std::int64_t> expected_next_input_offset_;
  std::optional<std::int64_t> open_barrier_offset_;
  std::map<CommandIdentity, CommandFingerprint> command_fingerprints_;
  std::optional<ActiveCommand> active_command_;
  bool atomic_publication_{};
  std::optional<CoreCommandType> pending_atomic_barrier_;
};

/** Minimal adapter loop that proves direct assignment and synchronous contiguous commits. */
class DirectPartitionRuntimeDriver {
public:
  DirectPartitionRuntimeDriver(
      DirectPartitionKafkaConsumer &consumer, PartitionReplayCoordinator &coordinator);

  [[nodiscard]] bool start();
  [[nodiscard]] PartitionReplayResult poll_once();
  /** Retains a backpressured record until admission; the writer supervisor owns
   * execution. */
  [[nodiscard]] PartitionReplayResult poll_once_threaded();
  [[nodiscard]] bool commit_completed_synchronously();

private:
  DirectPartitionKafkaConsumer &consumer_;
  PartitionReplayCoordinator &coordinator_;
  // Threaded ingress backpressure precedes admission. Retry this record before
  // polling another.
  std::optional<AssignedCommandRecord> pending_threaded_record_;
};

} // namespace simplematch::matching
