#pragma once

#include "simplematch/matching/runtime/matching_runtime.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace simplematch::matching {

/** The bounded lifecycle state observed by readiness and the runtime supervisor. */
enum class MatchingRuntimeSupervisorState {
  kStarting,
  kParked,
  kRunning,
  kBackpressured,
  kQuiescing,
  kFailedClosed,
  kStopped,
  kFailing
};

/** The deliberately small wait policy used by the single writer when its input ring is empty. */
enum class RuntimeWaitStrategy { kBusySpin, kYield, kBoundedBackoff };

/** Platform seam for the one thread that owns the mutable Matching core. */
class RuntimeCpuAffinity {
public:
  RuntimeCpuAffinity() = default;
  RuntimeCpuAffinity(const RuntimeCpuAffinity&) = default;
  RuntimeCpuAffinity& operator=(const RuntimeCpuAffinity&) = default;
  RuntimeCpuAffinity(RuntimeCpuAffinity&&) = default;
  RuntimeCpuAffinity& operator=(RuntimeCpuAffinity&&) = default;
  virtual ~RuntimeCpuAffinity() = default;

  /**
   * Binds the calling writer thread. This callback may report fail_closed,
   * but must not invoke or wait for Supervisor lifecycle operations.
   */
  [[nodiscard]] virtual bool pin_current_thread() = 0;
};

/** Linux CPU-set adapter used by deployed native Matching processes. */
class RequestedCpuAffinity final : public RuntimeCpuAffinity {
public:
  explicit RequestedCpuAffinity(std::string cpu_set);

  [[nodiscard]] bool pin_current_thread() override;

private:
  std::vector<int> cpus_;
};

/** Pins the writer to the first CPU granted by the container's effective cgroup cpuset. */
class CgroupCpuAffinity final : public RuntimeCpuAffinity {
public:
  [[nodiscard]] bool pin_current_thread() override;
};

/** A test and local-profile adapter that deliberately performs no OS operation. */
class NoopRuntimeCpuAffinity final : public RuntimeCpuAffinity {
public:
  [[nodiscard]] bool pin_current_thread() override { return true; }
};

namespace detail {
inline constexpr auto kDefaultMaximumBackoffMicros = 1000;
inline constexpr auto kDefaultStartupTimeoutMillis = 5000;
inline constexpr auto kDefaultOutputDrainTimeoutMillis = 5000;
inline constexpr auto kDefaultOwnershipPollIntervalMillis = 100;
} // namespace detail

struct RuntimeSupervisorOptions {
  RuntimeWaitStrategy wait_strategy{RuntimeWaitStrategy::kBoundedBackoff};
  std::chrono::microseconds maximum_backoff{detail::kDefaultMaximumBackoffMicros};
  std::chrono::milliseconds startup_timeout{detail::kDefaultStartupTimeoutMillis};
  std::chrono::milliseconds output_drain_timeout{detail::kDefaultOutputDrainTimeoutMillis};
  std::chrono::milliseconds ownership_poll_interval{detail::kDefaultOwnershipPollIntervalMillis};
  // Runs on the Supervisor's owned observer thread. It may call fail_closed,
  // but must not call start/shutdown/wait_until_stopped, destroy the
  // Supervisor, or wait for another thread performing those operations.
  std::function<bool()> ownership_observer;
};

/**
 * Owns the native runtime thread topology around one MatchingRuntime.
 *
 * <p>The writer is started parked, pins itself before the startup gate can be
 * released, and is the only caller of MatchingRuntime::process_one(). Input
 * submission and output consumption remain explicit SPSC adapter operations.
 * Terminal failure is an out-of-band control signal so a full data ring cannot
 * prevent every waiter from being woken. External callers may coordinate
 * lifecycle methods concurrently, but callbacks executing on owned worker
 * threads must never enter or wait on those lifecycle methods: a worker cannot
 * join itself and the joiner must be able to let it exit.</p>
 */
class MatchingRuntimeSupervisor final {
public:
 /**
  * Admission for one external side effect. A permit must be released before
  * its Supervisor is destroyed; the Driver enforces this by lexical scope.
  */
 class ExternalEffectPermit final {
  public:
   ExternalEffectPermit(const ExternalEffectPermit&) = delete;
   ExternalEffectPermit& operator=(const ExternalEffectPermit&) = delete;
   ExternalEffectPermit(ExternalEffectPermit&& other) noexcept;
   ExternalEffectPermit& operator=(ExternalEffectPermit&& other) noexcept;
   ~ExternalEffectPermit() noexcept;

  private:
   friend class MatchingRuntimeSupervisor;
   explicit ExternalEffectPermit(
       MatchingRuntimeSupervisor* supervisor) noexcept;
   void release() noexcept;

   MatchingRuntimeSupervisor* supervisor_{};
 };

  MatchingRuntimeSupervisor(
      MatchingRuntime &runtime,
      std::shared_ptr<const PartitionOwnershipPermit> ownership_permit,
      std::unique_ptr<RuntimeCpuAffinity> cpu_affinity,
      RuntimeSupervisorOptions options = {});
  ~MatchingRuntimeSupervisor();

  MatchingRuntimeSupervisor(const MatchingRuntimeSupervisor &) = delete;
  MatchingRuntimeSupervisor &operator=(const MatchingRuntimeSupervisor &) = delete;
  MatchingRuntimeSupervisor(MatchingRuntimeSupervisor&&) = delete;
  MatchingRuntimeSupervisor& operator=(MatchingRuntimeSupervisor&&) = delete;

  /** Starts the writer and ownership observer while leaving the writer parked. */
  [[nodiscard]] bool start();

  /** Releases the startup gate after replay boundaries and identity checks have passed. */
  [[nodiscard]] bool release_startup();

  /** Submits one already-decoded command; nullopt is bounded backpressure or a terminal state. */
  [[nodiscard]] std::optional<InputSequence> submit(CoreCommand command);

  /** Reads the writer's output ring from its single publisher consumer. */
  [[nodiscard]] std::optional<RuntimeOutput> take_output();
  [[nodiscard]] std::size_t output_size() const;

  /** Admits an external call only while ownership and runtime state permit. */
  [[nodiscard]] std::optional<ExternalEffectPermit> try_begin_external_effect();

  /** Wakes all waiters and records the first terminal failure reason. */
  void fail_closed(std::string reason);

  /** Quiesces ingress and drains only while ownership remains valid and the deadline permits. */
  void shutdown(std::chrono::milliseconds deadline);

  /** Joins stopped writer threads; in-flight effects may still be quiescing. */
  [[nodiscard]] bool wait_until_stopped(std::chrono::milliseconds timeout);

  [[nodiscard]] MatchingRuntimeSupervisorState state() const noexcept;
  [[nodiscard]] std::string failure_reason() const;

private:
 enum class FailureMode { kAlways, kUnlessShuttingDown };
 [[nodiscard]] bool transition_to_failure(std::string reason, FailureMode mode);
 [[nodiscard]] bool pin_and_wait_for_startup();
 [[nodiscard]] bool check_writer_processing_permission();
 void update_writer_idle_state(MatchingRuntimeStep step);
 void writer_loop();
 void ownership_loop();
 void wait_for_work(std::chrono::microseconds& backoff) const;
 void mark_writer_stopped();
 void notify_all();
 void join_threads();
 void release_external_effect() noexcept;
 [[nodiscard]] bool stop_requested() const noexcept;

 MatchingRuntime& runtime_;
 std::shared_ptr<const PartitionOwnershipPermit> ownership_permit_;
 std::unique_ptr<RuntimeCpuAffinity> cpu_affinity_;
 RuntimeSupervisorOptions options_;

 std::atomic<MatchingRuntimeSupervisorState> state_{
     MatchingRuntimeSupervisorState::kStarting};
 std::atomic<bool> startup_released_;
 std::atomic<bool> stop_requested_;
 std::atomic<bool> writer_pinned_;
 std::atomic<bool> writer_stopped_;
 std::atomic<bool> ownership_stopped_;
 mutable std::mutex control_mutex_;
 std::condition_variable control_condition_;
 std::string failure_reason_;
 std::size_t active_external_effects_{};
 std::optional<std::chrono::steady_clock::time_point> shutdown_deadline_;
 // Guards started_ and thread handles. Never acquire control_mutex_ first.
 // Owned writer/observer callbacks may fail_closed(), but must not join self.
 mutable std::mutex lifecycle_mutex_;
 std::thread writer_thread_;
 std::thread ownership_thread_;
 bool started_{};
};

} // namespace simplematch::matching
