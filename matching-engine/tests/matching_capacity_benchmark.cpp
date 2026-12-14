#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_set>
#include <utility>
#include <vector>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"

#ifdef __linux__
#include <sched.h>
#include <sys/resource.h>
#endif

namespace simplematch::matching {
namespace {
constexpr auto kCancelCommandIdTag = 0x04;
constexpr auto kEventChecksumSeed = 1469598103934665603ULL;
constexpr auto kSerializedRecordsPerWorkItem = 2;
constexpr auto kBenchmarkDecimalPrecision = 3;
constexpr auto kCommandsPerInstrumentIteration = 2;
constexpr auto kUsageErrorExitCode = 2;

constexpr std::size_t kProductionBookCount = kLocalFiveFourHundredLimits.maximum_books_per_owner;
constexpr std::size_t kDefaultWarmupIterations = 10;
constexpr std::size_t kDefaultMeasuredIterations = 100;
constexpr std::size_t kDefaultMaximumRestingOrders = kLocalFiveFourHundredLimits.maximum_resting_orders_per_side;
constexpr std::string_view kArtifactIdentity =
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kTradingSession = "2026-08-11-regular";
constexpr std::string_view kRoutingAlgorithm = "stable-least-loaded-v1";
constexpr std::int64_t kFirstInputOffset = 100;
constexpr auto kChecksumPrime = 1099511628211ULL;
constexpr auto kBitsPerOctet = 8;
constexpr auto kUuidVersionByteIndex = 6;
constexpr auto kUuidVariantByteIndex = 8;
constexpr auto kUuidVersionMask = 0x0F;
constexpr auto kUuidVersionPattern = 0x70;
constexpr auto kUuidVariantMask = 0x3F;
constexpr auto kUuidVariantPattern = 0x80;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kBytesPerKiB = 1024;
constexpr double kMedianQuantile = 0.50;
constexpr double kP99Quantile = 0.99;
constexpr double kP999Quantile = 0.999;
constexpr auto kChecksumHexWidth = 16;

struct Options {
  std::size_t warmup_iterations = kDefaultWarmupIterations;
  std::size_t measured_iterations = kDefaultMeasuredIterations;
  std::size_t maximum_resting_orders = kDefaultMaximumRestingOrders;
};

struct WorkItem {
  CoreCommand rest;
  CoreCommand cancel;
};

struct Measurements {
  std::vector<std::uint64_t> process_latencies_ns;
  std::uint64_t measured_commands{};
  std::uint64_t measured_events{};
  std::uint64_t duplicate_event_ids{};
  std::uint64_t rejected_commands{};
  std::uint64_t event_checksum = 1469598103934665603ULL;
  std::uint64_t serialized_event_checksum = 1469598103934665603ULL;
  std::uint64_t state_checksum{};
  std::vector<std::string> serialized_event_bytes;
  std::unordered_set<std::string> event_ids;
};

struct ReplayChecksums {
  std::uint64_t event_checksum;
  std::uint64_t serialized_event_checksum;
  std::uint64_t state_checksum;
  std::vector<std::string> serialized_event_bytes;
};

struct CpuAffinity {
  std::string set;
  std::size_t count{};
};

std::uint64_t checksum_event(std::uint64_t checksum, const CoreEvent &event) {
  const auto mix_byte = [&checksum](std::uint8_t byte) {
    checksum ^= byte;
    checksum *= kChecksumPrime;
  };
  const auto mix_integer = [&mix_byte](std::uint64_t value) {
    for (std::size_t index = 0; index < sizeof(value); ++index) {
      mix_byte(static_cast<std::uint8_t>(value >> (index * kBitsPerOctet)));
    }
  };
  const auto mix_text = [&mix_byte](std::string_view value) {
    for (const char character : value) {
      mix_byte(static_cast<std::uint8_t>(character));
    }
  };
  const auto mix_uuid = [&mix_byte](const CoreUuid &value) {
    for (const std::uint8_t byte : value.bytes) {
      mix_byte(byte);
    }
  };
  const auto mix_instrument = [&mix_byte, &mix_text](const CoreInstrument &value) {
    for (const char character : value.venue) {
      mix_byte(static_cast<std::uint8_t>(character));
    }
    mix_text(std::string_view(value.symbol.data(), value.symbol_length));
    mix_byte(value.symbol_length);
  };
  mix_uuid(event.source_command_id);
  mix_uuid(event.order_id);
  mix_uuid(event.account_id);
  mix_uuid(event.maker_order_id);
  mix_uuid(event.maker_account_id);
  mix_uuid(event.taker_order_id);
  mix_uuid(event.taker_account_id);
  mix_instrument(event.instrument);
  mix_integer(static_cast<std::uint64_t>(event.type));
  mix_integer(static_cast<std::uint64_t>(event.side));
  mix_integer(static_cast<std::uint64_t>(event.maker_side));
  mix_integer(static_cast<std::uint64_t>(event.taker_side));
  mix_integer(static_cast<std::uint64_t>(event.maker_resulting_state));
  mix_integer(static_cast<std::uint64_t>(event.taker_resulting_state));
  mix_integer(static_cast<std::uint64_t>(event.quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.leaves_quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.maker_cumulative_quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.maker_leaves_quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.taker_cumulative_quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.taker_leaves_quantity.value()));
  mix_integer(static_cast<std::uint64_t>(event.maker_average_price.value()));
  mix_integer(static_cast<std::uint64_t>(event.taker_average_price.value()));
  mix_integer(static_cast<std::uint64_t>(event.price.value()));
  mix_integer(static_cast<std::uint64_t>(event.cancellation_reason));
  mix_integer(static_cast<std::uint64_t>(event.output_index));
  mix_integer(static_cast<std::uint64_t>(event.match_index));
  return checksum;
}

std::uint64_t checksum_bytes(std::uint64_t checksum, std::string_view value) {
  for (const unsigned char byte : value) {
    checksum ^= byte;
    checksum *= kChecksumPrime;
  }
  return checksum;
}

CoreUuid uuid(std::uint64_t sequence, std::uint8_t marker) {
  CoreUuid value{};
  value.bytes[0] = marker;
  for (std::size_t index = 0; index < sizeof(sequence); ++index) {
    value.bytes.at(value.bytes.size() - 1 - index) =
        static_cast<std::uint8_t>(sequence >> (index * kBitsPerOctet));
  }
  value.bytes[kUuidVersionByteIndex] = static_cast<std::uint8_t>(
      (value.bytes[kUuidVersionByteIndex] & kUuidVersionMask) |
      kUuidVersionPattern);
  value.bytes[kUuidVariantByteIndex] = static_cast<std::uint8_t>(
      (value.bytes[kUuidVariantByteIndex] & kUuidVariantMask) |
      kUuidVariantPattern);
  return value;
}

std::size_t parse_positive_size(std::string_view name, std::string_view value) {
  std::size_t parsed = 0;
  if (!value.empty()) {
    const auto [end, error] =
        std::from_chars(value.data(), std::to_address(value.end()), parsed);
    if (error == std::errc{} && end == std::to_address(value.end()) &&
        parsed != 0) {
      return parsed;
    }
  }
  throw std::invalid_argument(std::string(name) +
                              " must be a positive integer");
}

std::optional<Options> parse_options(int argc, char **argv) {
  Options options;
  const std::span<char*> arguments(argv, static_cast<std::size_t>(argc));
  for (int index = 1; index < argc; ++index) {
    const std::string_view argument(arguments[static_cast<std::size_t>(index)]);
    if (argument == "--help") {
      std::cout << "Usage: simplematch-matching-capacity-benchmark [--warmup N] "
                   "[--iterations N] [--maximum-resting-orders N]\n";
      return std::nullopt;
    }
    if (index + 1 >= argc) {
      throw std::invalid_argument("missing value for " + std::string(argument));
    }
    const std::string_view value(arguments[static_cast<std::size_t>(++index)]);
    if (argument == "--warmup") {
      options.warmup_iterations = parse_positive_size(argument, value);
    } else if (argument == "--iterations") {
      options.measured_iterations = parse_positive_size(argument, value);
    } else if (argument == "--maximum-resting-orders") {
      options.maximum_resting_orders = parse_positive_size(argument, value);
      if (options.maximum_resting_orders > kLocalFiveFourHundredLimits.maximum_resting_orders_per_side) {
        throw std::invalid_argument("--maximum-resting-orders exceeds Local capacity");
      }
    } else {
      throw std::invalid_argument("unknown argument " + std::string(argument));
    }
  }
  return options;
}

std::vector<CoreInstrument> production_instruments() {
  std::vector<CoreInstrument> instruments;
  instruments.reserve(kProductionBookCount);
  for (std::size_t index = 0; index < kProductionBookCount; ++index) {
    const auto instrument = CoreInstrument::create("XTAI", "B" + std::to_string(index));
    if (!instrument.has_value()) {
      throw std::logic_error("benchmark instrument fixture is invalid");
    }
    instruments.push_back(*instrument);
  }
  return instruments;
}

MatchingCommandContext benchmark_context() {
  const auto context = MatchingCommandContext::create(
      kArtifactIdentity, kTradingSession, kRoutingAlgorithm, 0);
  if (!context.has_value()) {
    throw std::logic_error("benchmark context fixture is invalid");
  }
  return *context;
}

std::vector<WorkItem> make_work(
    const std::vector<CoreInstrument> &instruments, const Options &options) {
  const std::size_t total_iterations = options.warmup_iterations + options.measured_iterations;
  std::vector<WorkItem> work;
  work.reserve(total_iterations * instruments.size());
  const MatchingCommandContext context = benchmark_context();
  std::uint64_t sequence = 1;
  for (std::size_t iteration = 0; iteration < total_iterations; ++iteration) {
    for (const CoreInstrument &instrument : instruments) {
      const CoreUuid command_id = uuid(sequence++, 0x01);
      const CoreUuid order_id = uuid(sequence++, 0x02);
      const CoreUuid account_id = uuid(1, 0x03);
      work.push_back(
          {CoreCommand::new_order(context, command_id, order_id, account_id,
                                  instrument, CoreSide::kSell,
                                  ShareQuantity(kFixtureQuantityShares),
                                  FixedPrice(kFixtureLimitPriceUnits),
                                  CoreOrderType::kLimit, CoreTimeInForce::kRod),
           CoreCommand::cancel(context, uuid(sequence++, kCancelCommandIdTag), order_id,
                               account_id, instrument, CoreSide::kSell)});
    }
  }
  return work;
}

std::uint64_t peak_rss_bytes() {
#ifdef __linux__
  struct rusage usage {};
  if (getrusage(RUSAGE_SELF, &usage) == 0) {
    return static_cast<std::uint64_t>(usage.ru_maxrss) * kBytesPerKiB;
  }
#endif
  return 0;
}

CpuAffinity effective_cpu_affinity() {
#ifdef __linux__
  cpu_set_t affinity;
  CPU_ZERO(&affinity);
  if (sched_getaffinity(0, sizeof(affinity), &affinity) != 0) {
    return {.set = "unavailable", .count = 0};
  }
  std::ostringstream encoded;
  std::size_t count = 0;
  for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
    if (!CPU_ISSET(cpu, &affinity)) {
      continue;
    }
    if (count > 0) {
      encoded << ',';
    }
    encoded << cpu;
    ++count;
  }
  return {.set = encoded.str(), .count = count};
#else
  return {"unsupported", 0};
#endif
}

std::uint64_t percentile(std::vector<std::uint64_t> sorted, double fraction) {
  if (sorted.empty()) {
    return 0;
  }
  std::ranges::sort(sorted);
  const auto rank = static_cast<std::size_t>(fraction * static_cast<double>(sorted.size()));
  const std::size_t index = rank == 0 ? 0 : std::min(rank - 1, sorted.size() - 1);
  return sorted[index];
}

bool record_event(
    const CoreEvent &event,
    CoreEventType expected_type,
    const CoreUuid &command_id,
    const CoreUuid &order_id,
    const MatchingEventEncoder &encoder,
    const MatchingCommandContext &context,
    std::int64_t source_input_offset,
    bool measure,
    Measurements &measurements) {
  if (event.type != expected_type || event.source_command_id != command_id ||
      event.order_id != order_id) {
    return false;
  }
  measurements.event_checksum = checksum_event(measurements.event_checksum, event);
  const auto encoded = encoder.encode(context, source_input_offset, event);
  if (!encoded.has_value()) {
    return false;
  }
  measurements.serialized_event_checksum =
      checksum_bytes(measurements.serialized_event_checksum, encoded->value);
  measurements.serialized_event_bytes.push_back(encoded->value);
  if (!measure) {
    return true;
  }
  if (!measurements.event_ids.insert(encoded->key).second) {
    ++measurements.duplicate_event_ids;
  }
  ++measurements.measured_events;
  return true;
}

std::optional<ReplayChecksums> replay_checksum(
    const std::vector<CoreInstrument> &instruments,
    const std::vector<WorkItem> &work,
    const Options &options) {
  DeterministicMatchingCore replay(instruments, options.maximum_resting_orders, 0);
  MatchingEventEncoder const encoder;
  std::uint64_t event_checksum = kEventChecksumSeed;
  std::uint64_t serialized_event_checksum = kEventChecksumSeed;
  std::vector<std::string> serialized_event_bytes;
  serialized_event_bytes.reserve(work.size() * kSerializedRecordsPerWorkItem);
  for (std::size_t index = 0; index < work.size(); ++index) {
    const WorkItem &item = work[index];
    if (replay.process(item.rest) != MatchingProcessResult::kApplied || replay.events().size() != 1) {
      return std::nullopt;
    }
    event_checksum = checksum_event(event_checksum, replay.events().front());
    const auto encoded_rest = encoder.encode(
        item.rest.context,
        kFirstInputOffset + static_cast<std::int64_t>(index * 2),
        replay.events().front());
    if (!encoded_rest.has_value()) {
      return std::nullopt;
    }
    serialized_event_checksum =
        checksum_bytes(serialized_event_checksum, encoded_rest->value);
    serialized_event_bytes.push_back(encoded_rest->value);
    if (replay.process(item.cancel) != MatchingProcessResult::kApplied ||
        replay.events().size() != 1) {
      return std::nullopt;
    }
    event_checksum = checksum_event(event_checksum, replay.events().front());
    const auto encoded_cancel = encoder.encode(
        item.cancel.context,
        kFirstInputOffset + static_cast<std::int64_t>((index * 2) + 1),
        replay.events().front());
    if (!encoded_cancel.has_value()) {
      return std::nullopt;
    }
    serialized_event_checksum =
        checksum_bytes(serialized_event_checksum, encoded_cancel->value);
    serialized_event_bytes.push_back(encoded_cancel->value);
  }
  return ReplayChecksums{
      .event_checksum = event_checksum,
      .serialized_event_checksum = serialized_event_checksum,
      .state_checksum = replay.deterministic_state_checksum(),
      .serialized_event_bytes = std::move(serialized_event_bytes)};
}

bool process_one(
    DeterministicMatchingCore &core,
    const CoreCommand &command,
    CoreEventType expected_type,
    const MatchingEventEncoder &encoder,
    std::int64_t source_input_offset,
    bool measure,
    Measurements &measurements) {
  const auto started = measure ? std::chrono::steady_clock::now()
                               : std::chrono::steady_clock::time_point{};
  const MatchingProcessResult result = core.process(command);
  if (measure) {
    const auto elapsed = std::chrono::steady_clock::now() - started;
    measurements.process_latencies_ns.push_back(
        static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()));
    ++measurements.measured_commands;
  }
  if (result != MatchingProcessResult::kApplied) {
    if (measure) {
      ++measurements.rejected_commands;
    }
    return false;
  }
  if (core.events().size() != 1) {
    return false;
  }
  const CoreUuid &order_id = command.type == CoreCommandType::kNewOrder
                                 ? command.new_order_payload.order_id
                                 : command.cancel_order_payload.order_id;
  return record_event(
      core.events().front(),
      expected_type,
      command.command_id,
      order_id,
      encoder,
      command.context,
      source_input_offset,
      measure,
      measurements);
}

void print_result(
    const Options &options,
    const Measurements &measurements,
    std::uint64_t wall_time_ns,
    std::size_t book_count,
    const ReplayChecksums &replay_checksums,
    const CpuAffinity &cpu_affinity) {
  const auto &latencies = measurements.process_latencies_ns;
  const double wall_seconds = static_cast<double>(wall_time_ns) / 1'000'000'000.0;
  const double commands_per_second =
      wall_seconds == 0.0 ? 0.0 : static_cast<double>(measurements.measured_commands) / wall_seconds;
  const double events_per_second =
      wall_seconds == 0.0 ? 0.0 : static_cast<double>(measurements.measured_events) / wall_seconds;
  const std::uint64_t expected_commands =
      static_cast<std::uint64_t>(options.measured_iterations) * book_count * 2;
  const std::uint64_t expected_events = expected_commands;
  const std::uint64_t lost_commands = expected_commands -
      std::min(expected_commands, measurements.measured_commands - measurements.rejected_commands);
  const std::uint64_t lost_events = expected_events -
      std::min(expected_events, measurements.measured_events);
  const bool event_checksum_matches = measurements.event_checksum == replay_checksums.event_checksum;
  const bool serialized_event_checksum_matches =
      measurements.serialized_event_checksum == replay_checksums.serialized_event_checksum;
  const bool serialized_event_bytes_match =
      measurements.serialized_event_bytes == replay_checksums.serialized_event_bytes;
  const bool state_checksum_matches =
      measurements.state_checksum == replay_checksums.state_checksum;
  const bool determinism_matches =
      event_checksum_matches && serialized_event_checksum_matches &&
      serialized_event_bytes_match && state_checksum_matches;
  std::cout
      << std::fixed << std::setprecision(kBenchmarkDecimalPrecision)
      << R"({"schema_version":1,"status":")"
      << (lost_commands == 0 && lost_events == 0 &&
                  measurements.duplicate_event_ids == 0 && determinism_matches
              ? "PASS"
              : "FAIL")
      << R"(","book_count":)" << book_count
      << ",\"warmup_iterations\":" << options.warmup_iterations
      << ",\"measured_iterations\":" << options.measured_iterations
      << ",\"maximum_resting_orders_per_book\":"
      << options.maximum_resting_orders
      << ",\"measured_commands\":" << measurements.measured_commands
      << ",\"measured_events\":" << measurements.measured_events
      << ",\"commands_per_second\":" << commands_per_second
      << ",\"events_per_second\":" << events_per_second
      << R"(,"latency_ns":{"p50":)" << percentile(latencies, kMedianQuantile)
      << ",\"p99\":" << percentile(latencies, kP99Quantile)
      << ",\"p99_9\":" << percentile(latencies, kP999Quantile) << ",\"max\":"
      << (latencies.empty() ? 0 : *std::ranges::max_element(latencies))
      << "},\"rss_peak_bytes\":" << peak_rss_bytes()
      << R"(,"effective_cpu_set":")" << cpu_affinity.set
      << R"(","effective_cpu_count":)" << cpu_affinity.count
      << R"(,"determinism":{"measured_event_checksum":")" << std::hex
      << std::setw(kChecksumHexWidth) << std::setfill('0')
      << measurements.event_checksum << R"(","replay_event_checksum":")"
      << std::setw(kChecksumHexWidth) << replay_checksums.event_checksum
      << R"(","event_checksum_matches":)" << std::boolalpha
      << event_checksum_matches << R"(,"measured_serialized_event_checksum":")"
      << std::setw(kChecksumHexWidth) << measurements.serialized_event_checksum
      << R"(","replay_serialized_event_checksum":")"
      << std::setw(kChecksumHexWidth)
      << replay_checksums.serialized_event_checksum
      << R"(","serialized_event_bytes_match":)" << serialized_event_bytes_match
      << R"(,"measured_state_checksum":")" << std::setw(kChecksumHexWidth)
      << measurements.state_checksum << R"(","replay_state_checksum":")"
      << std::setw(kChecksumHexWidth) << replay_checksums.state_checksum
      << R"(","state_checksum_matches":)" << state_checksum_matches
      << ",\"checksum_matches\":" << determinism_matches << std::noboolalpha
      << std::dec << "}"
      << R"(,"integrity":{"lost_commands":)" << lost_commands
      << ",\"lost_events\":" << lost_events
      << ",\"duplicate_event_ids\":" << measurements.duplicate_event_ids
      << ",\"rejected_commands\":" << measurements.rejected_commands << "}}\n";
}

} // namespace
} // namespace simplematch::matching

int main(int argc, char **argv) {
  using simplematch::matching::Options;
  using simplematch::matching::parse_options;
  using simplematch::matching::CoreInstrument;
  using simplematch::matching::production_instruments;
  using simplematch::matching::WorkItem;
  using simplematch::matching::make_work;
  using simplematch::matching::DeterministicMatchingCore;
  using simplematch::matching::MatchingEventEncoder;
  using simplematch::matching::Measurements;
  using simplematch::matching::kCommandsPerInstrumentIteration;
  using simplematch::matching::process_one;
  using simplematch::matching::CoreEventType;
  using simplematch::matching::kFirstInputOffset;
  using simplematch::matching::ReplayChecksums;
  using simplematch::matching::replay_checksum;
  using simplematch::matching::print_result;
  using simplematch::matching::effective_cpu_affinity;
  using simplematch::matching::kUsageErrorExitCode;
  try {
    const auto parsed_options = parse_options(argc, argv);
    if (!parsed_options.has_value()) {
      return 0;
    }
    const Options& options = *parsed_options;
    const std::vector<CoreInstrument> instruments = production_instruments();
    const std::vector<WorkItem> work = make_work(instruments, options);
    DeterministicMatchingCore core(instruments, options.maximum_resting_orders, 0);
    MatchingEventEncoder const encoder;
    Measurements measurements;
    measurements.process_latencies_ns.reserve(
        options.measured_iterations * instruments.size() * kCommandsPerInstrumentIteration);
    measurements.serialized_event_bytes.reserve(
        (options.warmup_iterations + options.measured_iterations) * instruments.size() * kCommandsPerInstrumentIteration);
    measurements.event_ids.reserve(options.measured_iterations * instruments.size() * kCommandsPerInstrumentIteration);

    const std::size_t warmup_work_items = options.warmup_iterations * instruments.size();
    for (std::size_t index = 0; index < warmup_work_items; ++index) {
      const WorkItem &item = work[index];
      if (!process_one(core, item.rest, CoreEventType::kOrderRested, encoder,
                       kFirstInputOffset + static_cast<std::int64_t>(index * kCommandsPerInstrumentIteration),
                       false, measurements) ||
          !process_one(
              core, item.cancel, CoreEventType::kOrderCancelled, encoder,
              kFirstInputOffset + static_cast<std::int64_t>((index * kCommandsPerInstrumentIteration) + 1),
              false, measurements)) {
        std::cerr << "benchmark integrity check failed at work item " << index << '\n';
        return 1;
      }
    }
    const auto measurement_started = std::chrono::steady_clock::now();
    for (std::size_t index = warmup_work_items; index < work.size(); ++index) {
      const WorkItem &item = work[index];
      if (!process_one(core, item.rest, CoreEventType::kOrderRested, encoder,
                       kFirstInputOffset + static_cast<std::int64_t>(index * kCommandsPerInstrumentIteration),
                       true, measurements) ||
          !process_one(
              core, item.cancel, CoreEventType::kOrderCancelled, encoder,
              kFirstInputOffset + static_cast<std::int64_t>((index * kCommandsPerInstrumentIteration) + 1),
              true, measurements)) {
        std::cerr << "benchmark integrity check failed at work item " << index << '\n';
        return 1;
      }
    }
    const auto wall_time_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - measurement_started)
            .count());
    measurements.state_checksum = core.deterministic_state_checksum();
    const std::optional<ReplayChecksums> replay_checksums =
        replay_checksum(instruments, work, options);
    if (!replay_checksums.has_value()) {
      std::cerr << "deterministic replay checksum run failed\n";
      return 1;
    }
    print_result(
        options,
        measurements,
        std::max<std::uint64_t>(wall_time_ns, 1),
        instruments.size(),
        *replay_checksums,
        effective_cpu_affinity());
    return measurements.rejected_commands == 0 && measurements.duplicate_event_ids == 0
               && measurements.event_checksum == replay_checksums->event_checksum
               && measurements.serialized_event_checksum ==
                      replay_checksums->serialized_event_checksum
               && measurements.serialized_event_bytes == replay_checksums->serialized_event_bytes
               && measurements.state_checksum == replay_checksums->state_checksum
           ? 0
           : 1;
  } catch (const std::exception &error) {
    std::cerr << "benchmark setup failed: " << error.what() << '\n';
    return kUsageErrorExitCode;
  }
}
