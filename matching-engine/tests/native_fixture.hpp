#pragma once

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>

namespace simplematch::matching::test_support {

// CTest owns the private directory and its lifecycle. Direct executable
// diagnostics retain the existing explicit fixture environment interface.
inline std::string native_fixture_value(const char* name) {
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

}  // namespace simplematch::matching::test_support
