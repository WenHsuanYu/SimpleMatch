#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <exception>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/input_sequence.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

#include <spdlog/spdlog.h>

namespace simplematch::matching {
namespace {

constexpr auto kDestructorShutdownDeadline = std::chrono::milliseconds(5000);
constexpr int kBackoffMultiplier = 2;

#ifdef __linux__
constexpr int kMaximumParsedCpuId = CPU_SETSIZE - 1;
#else
// Native affinity is unavailable on other platforms; bound parsing anyway.
constexpr int kMaximumParsedCpuId = 1023;
#endif

int parse_cpu(std::string_view text) {
  if (text.empty()) {
    throw std::invalid_argument("Matching CPU set contains an empty CPU ID");
  }
  int value{};
  const auto* end = std::to_address(text.end());
  const auto parsed = std::from_chars(text.data(), end, value);
  if (parsed.ec != std::errc{} || parsed.ptr != end || value < 0 ||
      value > kMaximumParsedCpuId) {
    throw std::invalid_argument("Matching CPU set contains an invalid or out-of-range CPU ID");
  }
  return value;
}

std::vector<int> parse_cpu_set(std::string_view encoded) {
  if (encoded.empty()) {
    throw std::invalid_argument("Matching CPU set must not be empty");
  }
  std::vector<int> cpus;
  std::size_t token_start = 0;
  while (token_start < encoded.size()) {
    const auto comma = encoded.find(',', token_start);
    const auto token_end = comma == std::string_view::npos ? encoded.size() : comma;
    const auto dash = encoded.find('-', token_start);
    const bool dash_in_token = dash != std::string_view::npos && dash < token_end;
    if (!dash_in_token) {
      cpus.push_back(parse_cpu(encoded.substr(token_start, token_end - token_start)));
    } else {
      const int first = parse_cpu(encoded.substr(token_start, dash - token_start));
      const int last = parse_cpu(encoded.substr(dash + 1, token_end - dash - 1));
      if (last < first) {
        throw std::invalid_argument("Matching CPU set range is reversed");
      }
      for (int cpu = first; cpu <= last; ++cpu) {
        cpus.push_back(cpu);
        if (cpu == std::numeric_limits<int>::max()) {
          break;
        }
      }
    }
    if (comma == std::string_view::npos) {
      break;
    }
    token_start = comma + 1;
  }
  std::ranges::sort(cpus);
  cpus.erase(std::ranges::unique(cpus).begin(), cpus.end());
  if (cpus.empty()) {
    throw std::invalid_argument("Matching CPU set must contain one CPU");
  }
  return cpus;
}

bool pin_cpu_set(const std::vector<int> &cpus) {
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);
  for (const int cpu : cpus) {
    if (cpu >= CPU_SETSIZE) {
      return false;
    }
    CPU_SET(cpu, &set);
  }
  return sched_setaffinity(0, sizeof(set), &set) == 0;
#else
  static_cast<void>(cpus);
  return false;
#endif
}

} // namespace

RequestedCpuAffinity::RequestedCpuAffinity(std::string cpu_set) : cpus_(parse_cpu_set(cpu_set)) {}

bool RequestedCpuAffinity::pin_current_thread() {
  return pin_cpu_set(cpus_);
}

bool CgroupCpuAffinity::pin_current_thread() {
#ifdef __linux__
  constexpr std::array<std::string_view, 3> kCpuSetPaths = {
      "/sys/fs/cgroup/cpuset.cpus.effective",
      "/sys/fs/cgroup/cpuset/cpuset.cpus.effective",
      "/sys/fs/cgroup/cpuset/cpuset.cpus"};
  for (const auto path : kCpuSetPaths) {
    std::ifstream input{std::string(path)};
    std::string encoded;
    if (!input || !std::getline(input, encoded) || encoded.empty()) {
      continue;
    }
    try {
      const auto cpus = parse_cpu_set(encoded);
      return pin_cpu_set(std::vector<int>{cpus.front()});
    } catch (const std::invalid_argument &) {
      return false;
    }
  }
#endif
  return false;
}

MatchingRuntimeSupervisor::ExternalEffectPermit::ExternalEffectPermit(
    MatchingRuntimeSupervisor* supervisor) noexcept
    : supervisor_(supervisor) {}

MatchingRuntimeSupervisor::ExternalEffectPermit::ExternalEffectPermit(
    ExternalEffectPermit&& other) noexcept
    : supervisor_(std::exchange(other.supervisor_, nullptr)) {}

MatchingRuntimeSupervisor::ExternalEffectPermit&
MatchingRuntimeSupervisor::ExternalEffectPermit::operator=(
    ExternalEffectPermit&& other) noexcept {
  if (this != &other) {
    release();
    supervisor_ = std::exchange(other.supervisor_, nullptr);
  }
  return *this;
}

MatchingRuntimeSupervisor::ExternalEffectPermit::
    ~ExternalEffectPermit() noexcept {
  release();
}

void MatchingRuntimeSupervisor::ExternalEffectPermit::release() noexcept {
  if (auto* supervisor = std::exchange(supervisor_, nullptr);
      supervisor != nullptr) {
    supervisor->release_external_effect();
  }
}

MatchingRuntimeSupervisor::MatchingRuntimeSupervisor(
    MatchingRuntime &runtime,
    std::shared_ptr<const PartitionOwnershipPermit> ownership_permit,
    std::unique_ptr<RuntimeCpuAffinity> cpu_affinity,
    RuntimeSupervisorOptions options)
    : runtime_(runtime),
      ownership_permit_(std::move(ownership_permit)),
      cpu_affinity_(std::move(cpu_affinity)),
      options_(std::move(options)) {
  if (ownership_permit_ == nullptr || cpu_affinity_ == nullptr ||
      options_.maximum_backoff <= std::chrono::microseconds::zero() ||
      options_.startup_timeout <= std::chrono::milliseconds::zero() ||
      options_.output_drain_timeout <= std::chrono::milliseconds::zero() ||
      options_.ownership_poll_interval <= std::chrono::milliseconds::zero()) {
    throw std::invalid_argument(
        "Matching supervisor requires an ownership permit, CPU affinity, and positive timeouts");
  }
}

MatchingRuntimeSupervisor::~MatchingRuntimeSupervisor() {
  shutdown(kDestructorShutdownDeadline);
}

bool MatchingRuntimeSupervisor::start() {
  {
    std::scoped_lock const lifecycle_lock(lifecycle_mutex_);
    {
      std::scoped_lock const lock(control_mutex_);
      const auto current = state_.load(std::memory_order_acquire);
      if (started_ || current == MatchingRuntimeSupervisorState::kFailing ||
          current == MatchingRuntimeSupervisorState::kFailedClosed ||
          current == MatchingRuntimeSupervisorState::kStopped) {
        return false;
      }
      started_ = true;
      state_.store(MatchingRuntimeSupervisorState::kStarting,
                   std::memory_order_release);
    }
    writer_thread_ = std::thread(&MatchingRuntimeSupervisor::writer_loop, this);
    if (options_.ownership_observer) {
      ownership_thread_ =
          std::thread(&MatchingRuntimeSupervisor::ownership_loop, this);
    } else {
      ownership_stopped_.store(true, std::memory_order_release);
    }
  }

  std::unique_lock lock(control_mutex_);
  const bool ready =
      control_condition_.wait_for(lock, options_.startup_timeout, [this] {
        return writer_pinned_.load(std::memory_order_acquire) ||
               state_.load(std::memory_order_acquire) ==
                   MatchingRuntimeSupervisorState::kFailing ||
               state_.load(std::memory_order_acquire) ==
                   MatchingRuntimeSupervisorState::kFailedClosed;
      });
  lock.unlock();
  const auto current = state_.load(std::memory_order_acquire);
  const bool started_and_alive =
      current == MatchingRuntimeSupervisorState::kParked ||
      current == MatchingRuntimeSupervisorState::kRunning ||
      current == MatchingRuntimeSupervisorState::kBackpressured;
  if (!ready || !writer_pinned_.load(std::memory_order_acquire) ||
      !started_and_alive) {
    // The cancellation decision and failure transition share control_mutex_.
    // If shutdown already won, its caller owns the join.
    if (transition_to_failure("MATCHING_WRITER_STARTUP_TIMEOUT",
                              FailureMode::kUnlessShuttingDown)) {
      join_threads();
    }
    return false;
  }
  return true;
}

bool MatchingRuntimeSupervisor::release_startup() {
  // A custom ownership adapter may block or report a reentrant failure.
  // Never invoke it with the Supervisor control mutex held.
  const bool ownership_permitted = ownership_permit_->allows_processing();
  bool accepted = false;
  {
    std::scoped_lock const lock(control_mutex_);
    accepted = writer_pinned_.load(std::memory_order_acquire) &&
               state_.load(std::memory_order_acquire) ==
                   MatchingRuntimeSupervisorState::kParked &&
               ownership_permitted;
    if (accepted) {
      startup_released_.store(true, std::memory_order_release);
      state_.store(MatchingRuntimeSupervisorState::kRunning, std::memory_order_release);
    }
  }
  if (!accepted) {
    static_cast<void>(transition_to_failure("MATCHING_STARTUP_GATE_REJECTED",
                                            FailureMode::kUnlessShuttingDown));
    return false;
  }
  notify_all();
  return true;
}

std::optional<InputSequence> MatchingRuntimeSupervisor::submit(CoreCommand command) {
  if (state_.load(std::memory_order_acquire) != MatchingRuntimeSupervisorState::kRunning) {
    return std::nullopt;
  }
  if (!ownership_permit_->allows_processing()) {
    fail_closed("MATCHING_OWNERSHIP_LOST");
    return std::nullopt;
  }
  if (stop_requested() || state_.load(std::memory_order_acquire) !=
                              MatchingRuntimeSupervisorState::kRunning) {
    return std::nullopt;
  }
  const auto sequence = runtime_.submit(command);
  if (!sequence.has_value() && ownership_permit_->allows_processing()) {
    auto expected = MatchingRuntimeSupervisorState::kRunning;
    static_cast<void>(state_.compare_exchange_strong(
        expected, MatchingRuntimeSupervisorState::kBackpressured,
        std::memory_order_acq_rel, std::memory_order_acquire));
  }
  return sequence;
}

std::optional<RuntimeOutput> MatchingRuntimeSupervisor::take_output() {
  return runtime_.take_output();
}

std::size_t MatchingRuntimeSupervisor::output_size() const {
  return runtime_.output_size();
}

std::optional<MatchingRuntimeSupervisor::ExternalEffectPermit>
MatchingRuntimeSupervisor::try_begin_external_effect() {
  // The Lease admission guard serializes local revocation with this brief
  // Supervisor admission, but is released before an external Kafka call.
  // Never call a possibly blocking ownership adapter with control_mutex_ held.
  auto ownership_admission = ownership_permit_->try_begin_external_admission();
  if (!ownership_admission.has_value()) {
    fail_closed("MATCHING_OWNERSHIP_LOST");
    return std::nullopt;
  }
  std::scoped_lock const lock(control_mutex_);
  const auto current = state_.load(std::memory_order_acquire);
  if (stop_requested_.load(std::memory_order_acquire) ||
      (current != MatchingRuntimeSupervisorState::kRunning &&
       current != MatchingRuntimeSupervisorState::kBackpressured)) {
    return std::nullopt;
  }
  ++active_external_effects_;
  return ExternalEffectPermit(this);
}

void MatchingRuntimeSupervisor::fail_closed(std::string reason) {
  static_cast<void>(
      transition_to_failure(std::move(reason), FailureMode::kAlways));
}

bool MatchingRuntimeSupervisor::transition_to_failure(std::string reason,
                                                      FailureMode mode) {
  {
    std::scoped_lock const lock(control_mutex_);
    const auto current = state_.load(std::memory_order_acquire);
    if (current == MatchingRuntimeSupervisorState::kStopped ||
        (mode == FailureMode::kUnlessShuttingDown &&
         current == MatchingRuntimeSupervisorState::kQuiescing)) {
      return false;
    }
    if (current == MatchingRuntimeSupervisorState::kFailing ||
        current == MatchingRuntimeSupervisorState::kFailedClosed) {
      return true;
    }
    failure_reason_ = std::move(reason);
    stop_requested_.store(true, std::memory_order_release);
    state_.store(active_external_effects_ == 0
                     ? MatchingRuntimeSupervisorState::kFailedClosed
                     : MatchingRuntimeSupervisorState::kFailing,
                 std::memory_order_release);
  }
  notify_all();
  spdlog::error("Matching runtime failed closed: {}", failure_reason_);
  return true;
}

void MatchingRuntimeSupervisor::shutdown(std::chrono::milliseconds deadline) {
  {
    std::scoped_lock const lifecycle_lock(lifecycle_mutex_);
    if (!started_) {
      return;
    }
  }
  bool quiescing_requested = false;
  {
    std::scoped_lock const lock(control_mutex_);
    const auto current = state_.load(std::memory_order_acquire);
    if (current != MatchingRuntimeSupervisorState::kFailing &&
        current != MatchingRuntimeSupervisorState::kFailedClosed &&
        current != MatchingRuntimeSupervisorState::kStopped) {
      shutdown_deadline_ = std::chrono::steady_clock::now() + deadline;
      state_.store(MatchingRuntimeSupervisorState::kQuiescing, std::memory_order_release);
      startup_released_.store(true, std::memory_order_release);
      quiescing_requested = true;
    }
  }
  if (quiescing_requested) {
    notify_all();
  }
  if (!wait_until_stopped(deadline)) {
    fail_closed("MATCHING_SHUTDOWN_DEADLINE_EXCEEDED");
    join_threads();
  }
}

bool MatchingRuntimeSupervisor::wait_until_stopped(std::chrono::milliseconds timeout) {
  {
    std::scoped_lock const lifecycle_lock(lifecycle_mutex_);
    if (!started_) {
      return true;
    }
  }
  std::unique_lock lock(control_mutex_);
  const bool stopped = control_condition_.wait_for(lock, timeout, [this] {
    return writer_stopped_.load(std::memory_order_acquire) &&
           ownership_stopped_.load(std::memory_order_acquire);
  });
  lock.unlock();
  if (stopped) {
    join_threads();
  }
  return stopped;
}

MatchingRuntimeSupervisorState MatchingRuntimeSupervisor::state() const noexcept {
  return state_.load(std::memory_order_acquire);
}

std::string MatchingRuntimeSupervisor::failure_reason() const {
  std::scoped_lock const lock(control_mutex_);
  return failure_reason_;
}

bool MatchingRuntimeSupervisor::pin_and_wait_for_startup() {
#ifdef __linux__
  static_cast<void>(pthread_setname_np(pthread_self(), "matching-writer"));
#endif
  if (!cpu_affinity_->pin_current_thread()) {
    fail_closed("MATCHING_WRITER_CPU_AFFINITY_FAILED");
    return false;
  }
  {
    std::scoped_lock const lock(control_mutex_);
    writer_pinned_.store(true, std::memory_order_release);
    if (state_.load(std::memory_order_acquire) == MatchingRuntimeSupervisorState::kStarting) {
      state_.store(MatchingRuntimeSupervisorState::kParked, std::memory_order_release);
    }
  }
  notify_all();

  std::unique_lock lock(control_mutex_);
  control_condition_.wait(lock, [this] {
    return startup_released_.load(std::memory_order_acquire) ||
           stop_requested_.load(std::memory_order_acquire);
  });
  lock.unlock();
  return true;
}

bool MatchingRuntimeSupervisor::check_writer_processing_permission() {
  if (state() == MatchingRuntimeSupervisorState::kQuiescing) {
    bool deadline_expired = false;
    {
      std::scoped_lock const deadline_lock(control_mutex_);
      deadline_expired = shutdown_deadline_.has_value() &&
                         std::chrono::steady_clock::now() >= *shutdown_deadline_;
    }
    if (deadline_expired) {
      fail_closed("MATCHING_SHUTDOWN_DEADLINE_EXCEEDED");
      return false;
    }
  }
  if (!ownership_permit_->allows_processing()) {
    fail_closed("MATCHING_OWNERSHIP_LOST");
    return false;
  }
  return !stop_requested();
}

void MatchingRuntimeSupervisor::update_writer_idle_state(MatchingRuntimeStep step) {
  const auto desired = step == MatchingRuntimeStep::kOutputBackpressured
                           ? MatchingRuntimeSupervisorState::kBackpressured
                           : MatchingRuntimeSupervisorState::kRunning;
  auto observed = state_.load(std::memory_order_acquire);
  while (observed == MatchingRuntimeSupervisorState::kRunning ||
         observed == MatchingRuntimeSupervisorState::kBackpressured) {
    if (observed == desired) {
      break;
    }
    if (state_.compare_exchange_weak(observed, desired,
                                     std::memory_order_acq_rel,
                                     std::memory_order_acquire)) {
      break;
    }
  }
}

void MatchingRuntimeSupervisor::writer_loop() {
  try {
    if (!pin_and_wait_for_startup()) {
      mark_writer_stopped();
      return;
    }

    std::chrono::microseconds backoff{1};
    while (!stop_requested_.load(std::memory_order_acquire)) {
      if (!check_writer_processing_permission()) {
        break;
      }
      const auto step = runtime_.process_one();
      if (step == MatchingRuntimeStep::kProcessed) {
        backoff = std::chrono::microseconds(1);
        if (state_.load(std::memory_order_acquire) ==
            MatchingRuntimeSupervisorState::kBackpressured) {
          auto expected = MatchingRuntimeSupervisorState::kBackpressured;
          static_cast<void>(state_.compare_exchange_strong(
              expected, MatchingRuntimeSupervisorState::kRunning,
              std::memory_order_acq_rel, std::memory_order_acquire));
        }
        continue;
      }
      if (step == MatchingRuntimeStep::kOwnershipDenied) {
        fail_closed("MATCHING_OWNERSHIP_LOST");
        break;
      }
      if (step == MatchingRuntimeStep::kCoreRejected) {
        fail_closed("MATCHING_CORE_REJECTED_COMMAND");
        break;
      }
      if (stop_requested() ||
          state() == MatchingRuntimeSupervisorState::kFailing ||
          state() == MatchingRuntimeSupervisorState::kFailedClosed) {
        break;
      }
      update_writer_idle_state(step);
      if (state() == MatchingRuntimeSupervisorState::kQuiescing &&
          runtime_.input_size() == 0) {
        break;
      }
      wait_for_work(backoff);
    }
  } catch (const std::exception &failure) {
    fail_closed(std::string("MATCHING_WRITER_EXCEPTION:") + failure.what());
  } catch (...) {
    fail_closed("MATCHING_WRITER_EXCEPTION");
  }
  mark_writer_stopped();
}

void MatchingRuntimeSupervisor::ownership_loop() {
  try {
    while (!stop_requested_.load(std::memory_order_acquire)) {
      static_cast<void>(options_.ownership_observer());
      if (!ownership_permit_->allows_processing()) {
        fail_closed("MATCHING_OWNERSHIP_LOST");
        break;
      }
      std::unique_lock lock(control_mutex_);
      control_condition_.wait_for(lock, options_.ownership_poll_interval, [this] {
        return stop_requested_.load(std::memory_order_acquire);
      });
    }
  } catch (const std::exception &failure) {
    fail_closed(std::string("MATCHING_OWNERSHIP_OBSERVER_EXCEPTION:") + failure.what());
  } catch (...) {
    fail_closed("MATCHING_OWNERSHIP_OBSERVER_EXCEPTION");
  }
  ownership_stopped_.store(true, std::memory_order_release);
  notify_all();
}

void MatchingRuntimeSupervisor::wait_for_work(std::chrono::microseconds &backoff) const {
  switch (options_.wait_strategy) {
    case RuntimeWaitStrategy::kBusySpin:
      return;
    case RuntimeWaitStrategy::kYield:
      std::this_thread::yield();
      return;
    case RuntimeWaitStrategy::kBoundedBackoff:
      std::this_thread::sleep_for(backoff);
      backoff = std::min(backoff * kBackoffMultiplier, options_.maximum_backoff);
      return;
  }
}

void MatchingRuntimeSupervisor::mark_writer_stopped() {
  {
    std::scoped_lock const lock(control_mutex_);
    writer_stopped_.store(true, std::memory_order_release);
    if (state_.load(std::memory_order_acquire) ==
        MatchingRuntimeSupervisorState::kQuiescing) {
      // Once the writer has drained, the ownership observer may stop. Keep
      // the observer alive until this point so its late failure stays fatal.
      stop_requested_.store(true, std::memory_order_release);
    }
  }
  notify_all();
}

void MatchingRuntimeSupervisor::notify_all() {
  control_condition_.notify_all();
}

void MatchingRuntimeSupervisor::join_threads() {
  // Serialize access to the two std::thread handles. This lock is separate
  // from control_mutex_, which callbacks must be free to acquire while joining.
  std::scoped_lock const lifecycle_lock(lifecycle_mutex_);
  stop_requested_.store(true, std::memory_order_release);
  notify_all();
  if (writer_thread_.joinable()) {
    writer_thread_.join();
  }
  if (ownership_thread_.joinable()) {
    ownership_thread_.join();
  }
  {
    std::scoped_lock const lock(control_mutex_);
    if (writer_stopped_.load(std::memory_order_acquire) &&
        active_external_effects_ == 0 &&
        state_.load(std::memory_order_acquire) !=
            MatchingRuntimeSupervisorState::kFailing &&
        state_.load(std::memory_order_acquire) !=
            MatchingRuntimeSupervisorState::kFailedClosed) {
      state_.store(MatchingRuntimeSupervisorState::kStopped, std::memory_order_release);
    }
  }
}

void MatchingRuntimeSupervisor::release_external_effect() noexcept {
  bool state_changed = false;
  {
    std::scoped_lock const lock(control_mutex_);
    --active_external_effects_;
    if (active_external_effects_ == 0) {
      const auto state = state_.load(std::memory_order_acquire);
      if (state == MatchingRuntimeSupervisorState::kFailing) {
        state_.store(MatchingRuntimeSupervisorState::kFailedClosed,
                     std::memory_order_release);
        state_changed = true;
      } else if (state == MatchingRuntimeSupervisorState::kQuiescing &&
                 writer_stopped_.load(std::memory_order_acquire) &&
                 ownership_stopped_.load(std::memory_order_acquire)) {
        state_.store(MatchingRuntimeSupervisorState::kStopped,
                     std::memory_order_release);
        state_changed = true;
      }
    }
  }
  if (state_changed) {
    notify_all();
  }
}

bool MatchingRuntimeSupervisor::stop_requested() const noexcept {
  return stop_requested_.load(std::memory_order_acquire);
}

} // namespace simplematch::matching
