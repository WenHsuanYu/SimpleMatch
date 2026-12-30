#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <span>
#include <string>

#include "simplematch/matching/runtime/matching_event_encoder.hpp"

namespace simplematch::matching {

/** Single-caller Kafka authority for one complete command and its source next-offset. */
class AtomicCommandPublisher {
 public:
  AtomicCommandPublisher() = default;
  AtomicCommandPublisher(const AtomicCommandPublisher&) = default;
  AtomicCommandPublisher& operator=(const AtomicCommandPublisher&) = default;
  AtomicCommandPublisher(AtomicCommandPublisher&&) = default;
  AtomicCommandPublisher& operator=(AtomicCommandPublisher&&) = default;
  virtual ~AtomicCommandPublisher() = default;
  /** Cancels further broker operations when the independent runtime supervisor fails. */
  virtual void set_runtime_permitted(std::function<bool()> permitted) = 0;
  /** Irrevocably prevents dereferencing the Driver's runtime guard after teardown. */
  virtual void revoke_runtime_permission() noexcept = 0;
  /** Must finish broker predecessor fencing before recovery may read committed-next.
   * False with an empty failure reason denotes cancellation before a new native
   * operation, without an unresolved initialization result. */
  [[nodiscard]] virtual bool initialize(
      std::chrono::steady_clock::time_point deadline,
      const std::atomic<bool>& shutdown_requested) = 0;
  /** Borrows detached, owned output snapshots without modifying their contents
   * or retaining their pointers. False or exception is terminal; callers must
   * not replay the batch in this incarnation. */
  [[nodiscard]] virtual bool publish_command(
      std::int64_t source_offset, std::span<MatchingEventRecord> records,
      std::chrono::steady_clock::time_point deadline) = 0;
  [[nodiscard]] virtual const std::string& failure_reason() const noexcept = 0;
};

}  // namespace simplematch::matching
