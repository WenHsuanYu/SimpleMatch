#pragma once

#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

namespace simplematch::matching {

/** Complete infrastructure-neutral runtime fact exported by one Matching owner. */
struct MatchingRuntimeObservation {
  std::int32_t partition_id;
  std::string owner_id;
  std::string artifact_id;
  PinnedMatchingIdentity identity;
  MatchingRuntimeMetrics metrics;
  PartitionReplayStatus replay;
  std::string runtime_state;
  std::int64_t updated_at_epoch_ms;
  /** Owner sample on Linux CLOCK_BOOTTIME, for same-container liveness only. */
  std::int64_t updated_at_boottime_ms;
};

/**
 * Encodes one owner's facts without treating process readiness as admission permission.
 * Incomplete recovery remains observable to the Gateway's readiness policy.
 */
[[nodiscard]] std::string encode_matching_runtime_observation(
    const MatchingRuntimeObservation &observation);

/** Single-owner, bounded latest-value publication. Preparation may block on I/O
 * but only a current generation may commit. All submitted facts are values. */
class MatchingRuntimeObservationPublisher {
 public:
  using Prepare = std::function<std::function<void()>(const MatchingRuntimeObservation&)>;

  explicit MatchingRuntimeObservationPublisher(Prepare prepare);
  ~MatchingRuntimeObservationPublisher();
  MatchingRuntimeObservationPublisher(const MatchingRuntimeObservationPublisher&) = delete;
  MatchingRuntimeObservationPublisher& operator=(const MatchingRuntimeObservationPublisher&) = delete;
  MatchingRuntimeObservationPublisher(MatchingRuntimeObservationPublisher&&) = delete;
  MatchingRuntimeObservationPublisher& operator=(MatchingRuntimeObservationPublisher&&) = delete;

  /** Owner-thread only. Replaces a queued routine snapshot without waiting for I/O. */
  void offer(MatchingRuntimeObservation observation);
  /** Discards queued and staged older-generation facts before a safety transition. */
  void invalidate();
  /** Owner-thread safety boundaries only; routine publication never waits. */
  void flush();
  void check_failure();
  /** Revoke effects and invalidate before an exceptional owner exit unwinds its driver. */
  int run_owner(const std::function<int()>& run, const std::function<void()>& revoke);

 private:
  struct Pending {
    MatchingRuntimeObservation observation;
    std::uint64_t generation;
  };

  void run();
  [[nodiscard]] std::optional<Pending> take();
  void publish(const Pending& pending);
  void finish(std::exception_ptr failure);

  Prepare prepare_;
  std::mutex mailbox_mutex_;
  std::mutex commit_mutex_;
  std::condition_variable condition_;
  std::optional<Pending> pending_;
  std::uint64_t generation_{};
  bool writing_{};
  bool stopping_{};
  std::exception_ptr failure_;
  std::jthread worker_;
};

} // namespace simplematch::matching
