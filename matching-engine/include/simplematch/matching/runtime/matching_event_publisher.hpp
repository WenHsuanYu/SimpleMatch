#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>

#include "simplematch/matching/runtime/matching_event_encoder.hpp"

namespace simplematch::matching {

enum class MatchingPublicationDelivery {
  kPersisted,
  kNotPersisted,
  kPossiblyPersisted,
  kFatal
};

enum class MatchingPublicationSubmitResult {
  kSubmitted,
  kBackpressured,
  kUnavailable,
  kFailedClosed
};

struct MatchingPublicationCompletion {
  std::uint64_t publication_id;
  MatchingPublicationDelivery delivery;
};

/** Infrastructure seam for publishing one encoded Matching Event outside the
 * core. */
class MatchingEventPublisher {
 public:
  MatchingEventPublisher() = default;
  MatchingEventPublisher(const MatchingEventPublisher&) = default;
  MatchingEventPublisher& operator=(const MatchingEventPublisher&) = default;
  MatchingEventPublisher(MatchingEventPublisher&&) = default;
  MatchingEventPublisher& operator=(MatchingEventPublisher&&) = default;
  virtual ~MatchingEventPublisher() = default;

  /** Publishes one event and returns false without acknowledging it when the
   * broker is unavailable. */
  [[nodiscard]] virtual bool publish(const MatchingEventRecord& record) = 0;

  /** Returns true when output slots remain in flight until a delivery report
   * arrives. */
  [[nodiscard]] virtual bool supports_async() const noexcept { return false; }

  /** Submits one bounded asynchronous publication with an application
   * correlation id. */
  [[nodiscard]] virtual MatchingPublicationSubmitResult submit_async(
      const MatchingEventRecord& record, std::uint64_t publication_id) {
    static_cast<void>(publication_id);
    return publish(record) ? MatchingPublicationSubmitResult::kSubmitted
                           : MatchingPublicationSubmitResult::kUnavailable;
  }

  /** Services delivery callbacks; the coordinator calls this continuously. */
  virtual void service() {}

  /** Returns one delivery report from the publisher's bounded completion queue.
   */
  [[nodiscard]] virtual std::optional<MatchingPublicationCompletion>
  next_completion() {
    return std::nullopt;
  }
};

/** Single-caller Kafka authority for one complete command and its source next-offset. */
class AtomicCommandPublisher {
 public:
  virtual ~AtomicCommandPublisher() = default;
  /** Cancels further broker operations when the independent runtime supervisor fails. */
  virtual void set_runtime_permitted(std::function<bool()> permitted) = 0;
  /** Irrevocably prevents dereferencing the Driver's runtime guard after teardown. */
  virtual void revoke_runtime_permission() noexcept = 0;
  /** Must finish broker predecessor fencing before recovery may read committed-next. */
  [[nodiscard]] virtual bool initialize(std::chrono::steady_clock::time_point deadline) = 0;
  /** False or exception is terminal; callers must not replay the batch in this incarnation. */
  [[nodiscard]] virtual bool publish_command(
      std::int64_t source_offset, std::span<const MatchingEventRecord> records,
      std::chrono::steady_clock::time_point deadline) = 0;
  [[nodiscard]] virtual bool finish_for_handover() = 0;
  [[nodiscard]] virtual const std::string& failure_reason() const noexcept = 0;
};

}  // namespace simplematch::matching
