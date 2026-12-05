#pragma once

#include <cstdint>
#include <optional>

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

}  // namespace simplematch::matching
