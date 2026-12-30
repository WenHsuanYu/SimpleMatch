cmake_minimum_required(VERSION 4.2...4.4)
project(SimpleMatch LANGUAGES CXX)

include(CTest)
include(CheckIPOSupported)

option(SIMPLEMATCH_ENABLE_WARNINGS "Enable compiler warnings" ON)
option(SIMPLEMATCH_ENABLE_MESSAGING "Build native Kafka runtime adapters" OFF)
option(SIMPLEMATCH_ENABLE_CLANG_TIDY "Add an opt-in local clang-tidy target for native C++" OFF)
set(SIMPLEMATCH_CLANG_TIDY_JOBS "2" CACHE STRING "Parallel jobs for run-clang-tidy")

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)

if(CMAKE_INTERPROCEDURAL_OPTIMIZATION)
  check_ipo_supported(RESULT simplematch_ipo_supported OUTPUT simplematch_ipo_error)
  if(NOT simplematch_ipo_supported)
    message(WARNING "IPO/LTO requested but not supported: ${simplematch_ipo_error}")
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION OFF)
  endif()
endif()

add_library(simplematch_build_options INTERFACE)
if(SIMPLEMATCH_ENABLE_WARNINGS)
  target_compile_options(simplematch_build_options INTERFACE -Wall -Wextra -Wpedantic)
endif()

find_package(protobuf CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(fmt CONFIG REQUIRED)
if(SIMPLEMATCH_ENABLE_MESSAGING OR BUILD_TESTING)
  find_package(spdlog CONFIG REQUIRED)
endif()

set(SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR
    "${CMAKE_CURRENT_SOURCE_DIR}/shared-java/market-reference-contract/src/testFixtures/resources/market-reference-fixtures")

# Isolated Protobuf generation target (keeps build root clean & avoids warning/PCH noise)
set(SIMPLEMATCH_PROTO_OUT_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated/proto")
file(MAKE_DIRECTORY "${SIMPLEMATCH_PROTO_OUT_DIR}")

protobuf_generate(
    LANGUAGE cpp
    PROTOS
      ${CMAKE_CURRENT_SOURCE_DIR}/proto/simplematch/v1/common.proto
      ${CMAKE_CURRENT_SOURCE_DIR}/proto/simplematch/v1/matching.proto
    IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/proto
    PROTOC_OUT_DIR "${SIMPLEMATCH_PROTO_OUT_DIR}"
    OUT_VAR SIMPLEMATCH_PROTO_GENERATED_FILES)

set(SIMPLEMATCH_PROTO_GENERATED_HEADERS ${SIMPLEMATCH_PROTO_GENERATED_FILES})
list(FILTER SIMPLEMATCH_PROTO_GENERATED_HEADERS INCLUDE REGEX "\\.pb\\.h$")
add_custom_target(simplematch_proto_headers DEPENDS ${SIMPLEMATCH_PROTO_GENERATED_HEADERS})

add_library(simplematch_proto STATIC ${SIMPLEMATCH_PROTO_GENERATED_FILES})
target_include_directories(simplematch_proto SYSTEM PUBLIC "${SIMPLEMATCH_PROTO_OUT_DIR}")
target_link_libraries(simplematch_proto PUBLIC protobuf::libprotobuf)

add_library(simplematch_matching_ingress STATIC
    matching-engine/src/market_reference_artifact.cpp
    matching-engine/src/deterministic_matching_core.cpp
    matching-engine/src/matching_command_decoder.cpp
    matching-engine/src/matching_event_encoder.cpp
    matching-engine/src/matching_partition_runtime_driver.cpp
    matching-engine/src/partition_publication_lifecycle.cpp
    matching-engine/src/partition_recovery.cpp
    matching-engine/src/partition_replay_coordinator.cpp
    matching-engine/src/input_offset_ledger.cpp
    matching-engine/src/matching_runtime.cpp
    matching-engine/src/matching_runtime_observation.cpp
    matching-engine/src/matching_runtime_supervisor.cpp)
target_include_directories(simplematch_matching_ingress PUBLIC matching-engine/include)
target_link_libraries(simplematch_matching_ingress
    PRIVATE simplematch_proto
            nlohmann_json::nlohmann_json
            OpenSSL::Crypto
            fmt::fmt
            simplematch_build_options)

if(SIMPLEMATCH_ENABLE_MESSAGING)
  find_package(RdKafka CONFIG REQUIRED)
  find_package(opentelemetry-cpp CONFIG REQUIRED)

  add_library(simplematch_matching_messaging STATIC
      matching-engine/src/matching_runtime_telemetry_metrics.cpp
      matching-engine/src/matching_runtime_trace.cpp
      matching-engine/src/rdkafka_runtime_adapter.cpp)
  target_link_libraries(simplematch_matching_messaging
      PUBLIC simplematch_matching_ingress
             RdKafka::rdkafka++
             opentelemetry-cpp::trace
             opentelemetry-cpp::metrics
      PRIVATE opentelemetry-cpp::otlp_http_exporter
              opentelemetry-cpp::otlp_http_metric_exporter
              fmt::fmt
              simplematch_build_options)

  add_executable(simplematch-matching matching-engine/src/matching_main.cpp)
  target_link_libraries(simplematch-matching
      PRIVATE simplematch_matching_messaging
              nlohmann_json::nlohmann_json
              spdlog::spdlog_header_only
              simplematch_build_options)
endif()

if(BUILD_TESTING)
  find_package(Threads REQUIRED)
  find_package(GTest CONFIG REQUIRED)
  include(GoogleTest)

  function(simplematch_add_gtest target)
    cmake_parse_arguments(ARG "EXCLUDE_FROM_ALL" "" "SOURCES;LIBS" ${ARGN})
    if(ARG_EXCLUDE_FROM_ALL)
      add_executable(${target} EXCLUDE_FROM_ALL ${ARG_SOURCES})
    else()
      add_executable(${target} ${ARG_SOURCES})
    endif()
    target_link_libraries(${target}
        PRIVATE ${ARG_LIBS}
                GTest::gtest_main
                Threads::Threads
                simplematch_build_options)
  endfunction()

  add_executable(simplematch-matching-capacity-benchmark
      matching-engine/tests/matching_capacity_benchmark.cpp)
  target_link_libraries(simplematch-matching-capacity-benchmark
      PRIVATE simplematch_matching_ingress
              simplematch_build_options)

  add_test(NAME simplematch_matching_capacity_benchmark
      COMMAND simplematch-matching-capacity-benchmark
              --warmup 1 --iterations 5 --maximum-resting-orders 32)
  add_test(NAME simplematch_matching_capacity_benchmark_invalid_args
      COMMAND ${CMAKE_COMMAND}
              "-DBENCHMARK_EXECUTABLE=$<TARGET_FILE:simplematch-matching-capacity-benchmark>"
              -P "${CMAKE_CURRENT_SOURCE_DIR}/tools/native/verify_capacity_benchmark_args.cmake")

  # Opt-in capacity envelope test; intentionally excluded from ALL and CTest.
  simplematch_add_gtest(simplematch_matching_capacity_envelope_test
      EXCLUDE_FROM_ALL
      SOURCES matching-engine/tests/matching_capacity_envelope_test.cpp
      LIBS simplematch_matching_ingress)

  # 1. Pure ingress unit tests
  simplematch_add_gtest(simplematch_matching_ingress_tests
      SOURCES
        matching-engine/tests/market_reference_artifact_test.cpp
        matching-engine/tests/deterministic_matching_core_test.cpp
        matching-engine/tests/matching_command_decoder_test.cpp
        matching-engine/tests/matching_event_encoder_test.cpp
        matching-engine/tests/partition_replay_coordinator_test.cpp
        matching-engine/tests/input_offset_ledger_test.cpp
        matching-engine/tests/matching_runtime_test.cpp
        matching-engine/tests/disruptor_sequencing_test.cpp
        matching-engine/tests/matching_runtime_observation_test.cpp
        matching-engine/tests/matching_partition_runtime_driver_test.cpp
      LIBS
        simplematch_matching_ingress
        simplematch_proto
        nlohmann_json::nlohmann_json
        spdlog::spdlog_header_only)
  target_compile_definitions(simplematch_matching_ingress_tests
      PRIVATE SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR="${SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR}")
  target_precompile_headers(simplematch_matching_ingress_tests PRIVATE <gtest/gtest.h>)

  gtest_discover_tests(simplematch_matching_ingress_tests
      DISCOVERY_MODE PRE_TEST
      TEST_FILTER "-ApprovedLocalArtifactTest.*")
  gtest_discover_tests(simplematch_matching_ingress_tests
      DISCOVERY_MODE PRE_TEST
      TEST_FILTER "ApprovedLocalArtifactTest.*"
      PROPERTIES LABELS "approved-local-artifact")

  # 2. Allocation tests (zero external library dependencies)
  simplematch_add_gtest(simplematch_matching_core_allocation_tests
      SOURCES matching-engine/tests/matching_core_allocation_test.cpp
      LIBS simplematch_matching_ingress)
  gtest_discover_tests(simplematch_matching_core_allocation_tests DISCOVERY_MODE PRE_TEST)

  # 3. Messaging binary smoke tests, unit tests & real Kafka broker integration tests
  if(SIMPLEMATCH_ENABLE_MESSAGING)
    add_test(NAME simplematch_matching_liveness_probe
        COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/scripts/test-matching-liveness-probe.sh"
                     "$<TARGET_FILE:simplematch-matching>")
    add_test(NAME simplematch_matching_startup
        COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/scripts/test-matching-startup.sh"
                     "$<TARGET_FILE:simplematch-matching>"
                     "${SIMPLEMATCH_MARKET_REFERENCE_FIXTURE_DIR}")
    set_tests_properties(simplematch_matching_startup PROPERTIES TIMEOUT 20)

    simplematch_add_gtest(simplematch_matching_messaging_tests
        SOURCES
          matching-engine/tests/matching_messaging_adapter_test.cpp
          matching-engine/tests/matching_runtime_telemetry_metrics_test.cpp
          matching-engine/tests/matching_runtime_trace_test.cpp
        LIBS simplematch_matching_messaging)
    gtest_discover_tests(simplematch_matching_messaging_tests DISCOVERY_MODE PRE_TEST)

    simplematch_add_gtest(simplematch_matching_broker_tests
        SOURCES matching-engine/tests/matching_broker_integration_test.cpp
        LIBS simplematch_matching_messaging simplematch_proto)

    set(native_fixture_dir "${CMAKE_CURRENT_BINARY_DIR}/native-broker-fixture")
    set(native_fixture_script "${CMAKE_CURRENT_SOURCE_DIR}/matching-engine/tests/native_fixture.cmake")
    add_test(NAME native_broker_fixture_setup
        COMMAND ${CMAKE_COMMAND} "-DFIXTURE_DIR=${native_fixture_dir}"
                -DACTION=setup -P "${native_fixture_script}")
    add_test(NAME native_broker_fixture_cleanup
        COMMAND ${CMAKE_COMMAND} "-DFIXTURE_DIR=${native_fixture_dir}"
                -DACTION=cleanup -P "${native_fixture_script}")
    set_tests_properties(native_broker_fixture_setup PROPERTIES
        LABELS "kafka-integration" FIXTURES_SETUP native_broker TIMEOUT 420)
    set_tests_properties(native_broker_fixture_cleanup PROPERTIES
        LABELS "kafka-integration" FIXTURES_CLEANUP native_broker TIMEOUT 60)

    gtest_discover_tests(simplematch_matching_broker_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES LABELS "kafka-integration"
                   FIXTURES_REQUIRED native_broker
                   ENVIRONMENT "SIMPLEMATCH_NATIVE_FIXTURE_DIR=${native_fixture_dir}"
                   RESOURCE_LOCK "simplematch_kafka_cpp_api")
  endif()
endif()

# Local-only analysis: depends ONLY on generated .pb.h, never compiles/links binaries.
if(SIMPLEMATCH_ENABLE_CLANG_TIDY)
  find_program(SIMPLEMATCH_CLANG_TIDY_EXECUTABLE NAMES clang-tidy-21 clang-tidy REQUIRED)
  find_program(SIMPLEMATCH_RUN_CLANG_TIDY_EXECUTABLE NAMES run-clang-tidy-21 run-clang-tidy REQUIRED)

  add_custom_target(simplematch_clang_tidy_report
      COMMAND ${CMAKE_COMMAND} -E rm -f "${CMAKE_CURRENT_BINARY_DIR}/clang-tidy-diagnostics.yaml"
      COMMAND "${SIMPLEMATCH_RUN_CLANG_TIDY_EXECUTABLE}"
              "-p=${CMAKE_CURRENT_BINARY_DIR}"
              "-clang-tidy-binary=${SIMPLEMATCH_CLANG_TIDY_EXECUTABLE}"
              "-j=${SIMPLEMATCH_CLANG_TIDY_JOBS}"
              "-source-filter=^${CMAKE_CURRENT_SOURCE_DIR}/matching-engine/(src|tests)/.*[.]cpp$"
              "-header-filter=^${CMAKE_CURRENT_SOURCE_DIR}/matching-engine/(include|src|tests)/"
              "-export-fixes=${CMAKE_CURRENT_BINARY_DIR}/clang-tidy-diagnostics.yaml"
      DEPENDS simplematch_proto_headers
      WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
      COMMENT "Run clang-tidy on handwritten Native C++ sources"
      VERBATIM)
endif()
