#pragma once

#include <librdkafka/rdkafkacpp.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>

namespace simplematch::matching::test_support {

// CTest owns the private directory and its lifecycle. Direct executable
// diagnostics retain the existing explicit fixture environment interface.
inline std::string native_fixture_value(const char* name) {
  // The test process inherits read-only fixture environment from CTest.
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* directory = std::getenv("SIMPLEMATCH_NATIVE_FIXTURE_DIR");
  if (directory != nullptr) {
    const std::filesystem::path fixture(directory);
    if (!fixture.is_absolute()) {
      return {};
    }
    std::ifstream input(fixture / name);
    std::string value;
    std::getline(input, value);
    return value;
  }
  // Direct diagnostics also inherit read-only process environment.
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* value = std::getenv(name);
  return value == nullptr ? std::string{} : std::string(value);
}

struct NativeBrokerFixture {
  std::string bootstrap;
  std::string commands;
  std::string events;

  static NativeBrokerFixture load() {
    return {native_fixture_value("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS"),
            native_fixture_value("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC"),
            native_fixture_value("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC")};
  }
};

// Independent upstream producer for the run-owned command journal. No Matching
// publication, consumer group, or source-offset commit participates in seeding.
class NativeCommandSeed final : private RdKafka::DeliveryReportCb {
 public:
  explicit NativeCommandSeed(const std::string& bootstrap) {
    const std::unique_ptr<RdKafka::Conf> config(
        RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    if (!config) {
      throw std::runtime_error("Cannot allocate Kafka seed configuration");
    }
    std::string error;
    if (config->set("bootstrap.servers", bootstrap, error) != RdKafka::Conf::CONF_OK ||
        config->set("enable.idempotence", "true", error) != RdKafka::Conf::CONF_OK ||
        config->set("acks", "all", error) != RdKafka::Conf::CONF_OK ||
        config->set("allow.auto.create.topics", "false", error) != RdKafka::Conf::CONF_OK ||
        config->set("dr_cb", this, error) != RdKafka::Conf::CONF_OK) {
      throw std::runtime_error(error);
    }
    producer_.reset(RdKafka::Producer::create(config.get(), error));
    if (!producer_) {
      throw std::runtime_error(error);
    }
  }

  NativeCommandSeed(const NativeCommandSeed&) = delete;
  NativeCommandSeed& operator=(const NativeCommandSeed&) = delete;
  NativeCommandSeed(NativeCommandSeed&&) = delete;
  NativeCommandSeed& operator=(NativeCommandSeed&&) = delete;
  ~NativeCommandSeed() override = default;

  void append(const std::string& topic, std::int32_t partition,
              const std::string& key, std::string value) {
    constexpr int kSeedDeliveryTimeoutMs = 5000;
    delivery_.reset();
    require_success(producer_->produce(
        topic, partition, RdKafka::Producer::RK_MSG_COPY, value.data(),
        value.size(), key.data(), key.size(), 0, nullptr));
    require_success(producer_->flush(kSeedDeliveryTimeoutMs));
    if (!delivery_.has_value()) {
      throw std::runtime_error("Missing Kafka seed delivery report");
    }
    require_success(delivery_.value());
  }

 private:
  static void require_success(RdKafka::ErrorCode error) {
    if (error != RdKafka::ERR_NO_ERROR) {
      throw std::runtime_error(RdKafka::err2str(error));
    }
  }

  void dr_cb(RdKafka::Message& message) override { delivery_ = message.err(); }

  std::optional<RdKafka::ErrorCode> delivery_;
  std::unique_ptr<RdKafka::Producer> producer_;
};

}  // namespace simplematch::matching::test_support
