#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/ingress/matching_command_decoder.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"

namespace simplematch::matching {

class MatchingRuntimeSupervisor;

/** The one Kafka partition manually assigned to a matching-N process. */
struct DirectKafkaPartitionAssignment {
  std::string topic;
  std::int32_t partition;
  // Preserve aggregate designated initialization for this pinned Kafka boundary.
  // NOLINTNEXTLINE(misc-non-private-member-variables-in-classes)
  MatchingTopologyProfile profile{MatchingTopologyProfile::kFivePartitions};

  bool operator==(const DirectKafkaPartitionAssignment &) const = default;
};

/** One raw record received from the assigned matching.commands partition. */
struct AssignedCommandRecord {
  DirectKafkaPartitionAssignment assignment;
  std::int64_t offset;
  std::string key;
  std::string value;
};

// Distinguish an inclusive record coordinate from an exclusive recovery end.
struct RecordOffset {
  std::int64_t value;
};
struct RecoveryNextOffset {
  std::int64_t value;
};

/** Kafka offsets needed to decide whether a retained replay can complete safely. */
struct DirectKafkaPartitionOffsets {
  std::int64_t earliest_retained_offset{-1};
  std::int64_t end_offset{-1};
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

  /** Returns retained low/high offsets and the consumer group's committed next offset. */
  [[nodiscard]] virtual DirectKafkaPartitionOffsets offsets() {
    throw std::logic_error("Kafka consumer does not expose partition offsets");
  }

  /** Reads at most maximum_records from [first_offset, end_offset). */
  [[nodiscard]] virtual std::vector<AssignedCommandRecord> read_retained_batch(
      RecordOffset first_offset, RecoveryNextOffset end_offset, std::size_t maximum_records) {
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

  bool operator==(const PinnedMatchingIdentity &) const = default;
};

enum class PartitionSessionState { kAwaitingOpen, kOpen, kClosed, kFailedClosed };

/** Controls whether live Matching execution permits Host wall-clock regression. */
enum class ExecutionTimePolicy : std::uint8_t {
  kAllowClockRegression,
  kEnforceMonotonic
};

/** One committed record read from matching.events during strict-mode startup recovery. */
struct RetainedMatchingEventRecord {
  std::int64_t offset{};
  std::string key;
  std::string value;
};

/** Complete retained committed history of one matching.events partition. */
struct RetainedMatchingEventHistory {
  std::int64_t earliest_retained_offset{-1};
  std::int64_t end_offset{-1};
  std::vector<RetainedMatchingEventRecord> committed_records;
};

/** Optional read_committed reader for matching.events, used only in strict monotonic mode. */
class CommittedEventHistoryReader {
public:
  CommittedEventHistoryReader() = default;
  CommittedEventHistoryReader(const CommittedEventHistoryReader&) = default;
  CommittedEventHistoryReader& operator=(const CommittedEventHistoryReader&) = default;
  CommittedEventHistoryReader(CommittedEventHistoryReader&&) = default;
  CommittedEventHistoryReader& operator=(CommittedEventHistoryReader&&) = default;
  virtual ~CommittedEventHistoryReader() = default;

  [[nodiscard]] virtual RetainedMatchingEventHistory read_committed_history(
      std::int32_t partition,
      const std::atomic<bool>& shutdown_requested) = 0;
};

enum class PartitionReplayResult {
  kAccepted,
  kDuplicate,
  kInputBackpressured,
  kOutputBackpressured,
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
  std::optional<std::int64_t> highest_contiguous_completed_offset;
  std::optional<std::int64_t> next_commit_offset;
  std::size_t pending_input_count;
  std::size_t pending_publication_count;
  std::size_t maximum_pending_publications;
  std::string reason;
};

/**
 * Rebuilds one partition from its retained Open Barrier and seals each
 * live command for atomic publication with its source next-offset.
 *
 * <p>The Driver owns the Kafka adapters and supervisor. The coordinator's
 * private publication lifecycle tracks bounded outputs and local completion
 * after broker commit. Committed replay suppresses publication.</p>
 */
class PartitionReplayCoordinator {
public:
  PartitionReplayCoordinator(
      DirectKafkaPartitionAssignment assignment,
      PinnedMatchingIdentity identity,
      std::unique_ptr<DeterministicMatchingCore> core,
      std::size_t input_capacity,
      std::size_t maximum_distinct_commands,
      ExecutionTimePolicy execution_time_policy =
          ExecutionTimePolicy::kAllowClockRegression);

  [[nodiscard]] const DirectKafkaPartitionAssignment &assignment() const;
  [[nodiscard]] ExecutionTimePolicy execution_time_policy() const noexcept;
  [[nodiscard]] std::optional<std::int64_t> last_committed_trade_time_ms() const noexcept;
  /** Exposes the transport-free runtime to the single-writer supervisor. */
  [[nodiscard]] MatchingRuntime &runtime();
  [[nodiscard]] const MatchingRuntime &runtime() const;
  [[nodiscard]] PartitionReplayResult ingest(const AssignedCommandRecord &record);
  /** Ingress-only path; the writer supervisor processes the submitted command later. */
  [[nodiscard]] PartitionReplayResult ingest_for_threaded_writer(
      const AssignedCommandRecord &record);
  [[nodiscard]] PartitionReplayResult continue_processing();
  /** Publisher-side path that drains output frames after the writer has processed one input. */
  [[nodiscard]] PartitionReplayResult drain_threaded_outputs();
  /** Selects a complete EOI-sealed command for atomic Kafka publication. */
  struct AtomicCommandBatch {
    std::int64_t source_offset;
    std::vector<MatchingEventRecord> outputs;
  };
  [[nodiscard]] std::optional<AtomicCommandBatch> sealed_atomic_command() const;
  /** Must be called only after Kafka confirms outputs and source next committed. */
  [[nodiscard]] bool acknowledge_atomic_commit(std::int64_t source_offset);
  [[nodiscard]] PartitionReplayStatus status() const;

  /** Records a terminal failure reported by the external writer supervisor. */
  void record_runtime_failure(std::string reason);

private:
  struct CommandIdentity {
    decltype(CoreUuid::bytes) bytes;

    auto operator<=>(const CommandIdentity &) const = default;
  };
  static constexpr std::size_t kFingerprintTextBytes = 65;
  using CommandFingerprint = std::array<char, kFingerprintTextBytes>;

  // The Driver owns the supervisor on its single caller thread.
  friend class MatchingPartitionRuntimeDriver;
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
                     bool processed);
    [[nodiscard]] bool seal_input(std::int64_t offset, std::size_t output_count);
    void enqueue(const MatchingEventRecord& record);
    void mark_completed(PartitionReplayCoordinator& owner,
                        std::int64_t input_offset);
    [[nodiscard]] std::optional<std::int64_t> next_commit_offset(
        const PartitionReplayCoordinator& owner) const;
    [[nodiscard]] std::optional<AtomicCommandBatch> sealed_atomic_command(
        const PartitionReplayCoordinator& owner) const;
    /** Completes the already broker-committed command without copying its output bytes. */
    [[nodiscard]] bool acknowledge_atomic_batch(PartitionReplayCoordinator& owner,
                                                 std::int64_t source_offset);
    [[nodiscard]] std::optional<std::int64_t>
    highest_contiguous_completed_offset() const;
    [[nodiscard]] std::size_t pending_input_count() const noexcept;
    [[nodiscard]] std::size_t pending_publication_count() const noexcept;
    [[nodiscard]] std::size_t maximum_pending_publications() const noexcept;
    [[nodiscard]] bool restore_committed(std::int64_t last_offset);
   private:
    struct PendingInput {
      std::int64_t offset{};
      InputSequence input_sequence{};
      std::size_t expected_output_count{};
      bool processed{};
    };

    InputOffsetLedger input_ledger_;
    std::size_t maximum_pending_publications_;
    // Admission permits one command until its atomic commit or committed replay completes.
    std::optional<PendingInput> pending_input_;
    std::deque<MatchingEventRecord> pending_publications_;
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
      std::int64_t offset, bool suppress_publication);
  [[nodiscard]] PartitionReplayResult admit_distinct(
      std::int64_t offset, const MatchingCommandDecodeResult& decoded,
      const CommandFingerprint& fingerprint,
      bool suppress_publication);
  [[nodiscard]] PartitionReplayResult drive_active_command();
  [[nodiscard]] PartitionReplayResult drain_active_command_outputs();
  [[nodiscard]] PartitionReplayResult queue_active_event(
      ActiveCommand& active, const RuntimeEventOutput& event);
  [[nodiscard]] PartitionReplayResult complete_active_command(ActiveCommand& active);
  [[nodiscard]] bool accepts_context(const MatchingCommandContext &context) const;
  [[nodiscard]] bool accepts_open_barrier(const MatchingCommandDecodeResult &decoded) const;
  [[nodiscard]] bool accepts_next_offset(std::int64_t offset);
  // Only the coordinator can construct a plan from the verified broker boundary.
  class ReplayPlan {
   private:
    friend class PartitionReplayCoordinator;
    explicit ReplayPlan(RecoveryNextOffset boundary) : boundary_(boundary) {}

    RecoveryNextOffset boundary_;
  };
  struct NoReplay {};
  struct RecoveryCancelled {};
  struct PreparationFailure {
    std::string reason;
  };
  using RecoveryPreparation =
      std::variant<NoReplay, PreparationFailure, ReplayPlan, RecoveryCancelled>;
  // Only a verified complete range can produce Recovered.
  struct RecoveryStopped {
    PartitionReplayResult result;
    // Expected physical input coordinate, or the exclusive end if replay
    // reached completion validation.
    std::int64_t offset;
    std::string reason;
  };
  struct Recovered {
    RecoveryNextOffset next;
  };
  using RecoveryExecution = std::variant<RecoveryStopped, Recovered, RecoveryCancelled>;

  [[nodiscard]] RecoveryPreparation prepare_recovery(
      DirectPartitionKafkaConsumer& consumer,
      RecoveryNextOffset expected_boundary,
      const std::atomic<bool>& shutdown_requested) const;
  [[nodiscard]] RecoveryExecution execute_recovery(
      DirectPartitionKafkaConsumer& consumer, const ReplayPlan& plan,
      const ThreadedRecoveryStep& execution_step,
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] RecoveryExecution replay_range(
      DirectPartitionKafkaConsumer& consumer, RecoveryNextOffset boundary,
      const ThreadedRecoveryStep& execution_step,
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] RecoveryExecution complete_recovery(RecoveryNextOffset boundary);
  [[nodiscard]] bool restore_strict_execution_time_floor(
      CommittedEventHistoryReader* reader,
      RecoveryNextOffset boundary,
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] RecoveryStopped stopped_recovery(
      PartitionReplayResult result, std::int64_t offset) const;
  [[nodiscard]] bool is_recovery_open_barrier(
      const AssignedCommandRecord& record) const;
  [[nodiscard]] PartitionReplayResult fail_retention(std::string reason);
  [[nodiscard]] PartitionReplayResult fail_closed(std::string reason);

  struct ExpectedReplayEvent {
    std::int64_t source_input_offset{};
    std::int32_t output_index{};
    CoreUuid source_command_id{};
    CoreEventType type{CoreEventType::kOrderRested};
  };

  DirectKafkaPartitionAssignment assignment_;
  PinnedMatchingIdentity identity_;
  MatchingCommandDecoder decoder_;
  MatchingRuntime runtime_;
  PartitionPublicationLifecycle publication_;
  std::size_t maximum_distinct_commands_;
  ExecutionTimePolicy execution_time_policy_{ExecutionTimePolicy::kAllowClockRegression};
  PartitionSessionState state_{PartitionSessionState::kAwaitingOpen};
  std::string failure_reason_;
  std::optional<std::int64_t> expected_next_input_offset_;
  std::map<CommandIdentity, CommandFingerprint> command_fingerprints_;
  std::optional<ActiveCommand> active_command_;
  std::optional<CoreCommandType> pending_atomic_barrier_;
  std::vector<ExpectedReplayEvent> replay_expected_events_;
  std::optional<std::int64_t> last_committed_trade_time_ms_;
  std::optional<std::int64_t> pending_trade_time_high_water_ms_;
};

} // namespace simplematch::matching
