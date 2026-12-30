cmake_minimum_required(VERSION 3.28)

# CTest owns ordering and outcomes. Keep only subprocess coordination here;
# the Native witnesses own the transaction assertions.
if(NOT FIXTURE_DIR STREQUAL "${CMAKE_CURRENT_BINARY_DIR}/native-broker-fixture")
  message(FATAL_ERROR "Native fixture requires its CTest build-directory path")
endif()
set(ENV{DOCKER_CONTEXT} default)
set(docker docker --context default)

function(capture output)
  execute_process(COMMAND ${ARGN} RESULT_VARIABLE status
      OUTPUT_VARIABLE value ERROR_VARIABLE error OUTPUT_STRIP_TRAILING_WHITESPACE)
  if(NOT status STREQUAL "0")
    message(FATAL_ERROR "Native fixture command failed (${status}): ${error}")
  endif()
  set(${output} "${value}" PARENT_SCOPE)
endfunction()

function(run)
  capture(ignored ${ARGN})
endfunction()

function(save name value)
  file(WRITE "${FIXTURE_DIR}/${name}" "${value}\n")
  file(CHMOD "${FIXTURE_DIR}/${name}" PERMISSIONS OWNER_READ OWNER_WRITE)
endfunction()

function(load name output)
  file(READ "${FIXTURE_DIR}/${name}" value)
  string(STRIP "${value}" value)
  set(${output} "${value}" PARENT_SCOPE)
endfunction()

function(setup)
  # A failed setup is followed by CTest cleanup, even if this check failed.
  # Never let that cleanup adopt an interrupted or competing invocation.
  if(EXISTS "${FIXTURE_DIR}" OR IS_SYMLINK "${FIXTURE_DIR}")
    file(WRITE "${FIXTURE_DIR}.refused" "Existing fixture requires manual inspection\n")
    message(FATAL_ERROR "Native fixture already exists: ${FIXTURE_DIR}")
  endif()
  file(REMOVE "${FIXTURE_DIR}.refused")
  capture(endpoint ${docker} context inspect default --format "{{.Endpoints.docker.Host}}")
  if(NOT endpoint MATCHES "^unix://")
    message(FATAL_ERROR "Native fixtures require the local Docker default context")
  endif()
  capture(daemon ${docker} info --format "{{.ID}}")
  if(daemon STREQUAL "")
    message(FATAL_ERROR "Native fixture Docker daemon identity is missing")
  endif()
  string(RANDOM LENGTH 16 ALPHABET 0123456789abcdef run_id)
  set(broker "sm-native-kafka-${run_id}")
  capture(existing ${docker} ps -aq --filter "name=^/${broker}$")
  if(NOT existing STREQUAL "")
    message(FATAL_ERROR "Native fixture refuses existing broker: ${broker}")
  endif()

  file(MAKE_DIRECTORY "${FIXTURE_DIR}")
  file(CHMOD "${FIXTURE_DIR}" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE)
  save(daemon "${daemon}")
  save(broker-name "${broker}")
  prepare_kafka("${run_id}" "${broker}")
endfunction()

function(prepare_kafka run_id broker)
  string(RANDOM LENGTH 4 ALPHABET 0123456789 port_suffix)
  set(port "3${port_suffix}")
  string(RANDOM LENGTH 21 ALPHABET "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_" cluster_prefix)
  string(RANDOM LENGTH 1 ALPHABET AQgw cluster_suffix)

  save(broker-attempted 1)
  capture(broker_id ${docker} create --pull=missing --platform linux/amd64
      --name "${broker}" --label "simplematch.run=${run_id}"
      -p "127.0.0.1:${port}:9092"
      -e "CLUSTER_ID=${cluster_prefix}${cluster_suffix}" -e KAFKA_NODE_ID=1
      -e KAFKA_PROCESS_ROLES=broker,controller
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093
      -e KAFKA_LISTENERS=INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:29093
      -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://localhost:29092,EXTERNAL://127.0.0.1:${port}"
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
      -e KAFKA_OFFSETS_RETENTION_MINUTES=129600
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0
      -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false apache/kafka:4.4.0)
  string(LENGTH "${broker_id}" id_length)
  if(NOT id_length EQUAL 64 OR NOT broker_id MATCHES "^[0-9a-f]+$")
    message(FATAL_ERROR "Native fixture did not receive a full broker container ID")
  endif()
  save(broker-id "${broker_id}")
  message(STATUS "Native fixture broker: ${broker_id}")
  run(${docker} start "${broker_id}")

  set(kafka ${docker} exec "${broker_id}")
  # Bounded read-only readiness observation, not a retry of resource creation.
  foreach(attempt RANGE 1 30)
    execute_process(COMMAND ${kafka} /opt/kafka/bin/kafka-topics.sh
        --bootstrap-server localhost:29092 --list TIMEOUT 10
        RESULT_VARIABLE ready OUTPUT_QUIET ERROR_QUIET)
    if(ready STREQUAL "0")
      break()
    endif()
    if(attempt EQUAL 30)
      message(FATAL_ERROR "Native Kafka broker is not ready: ${broker_id}")
    endif()
    run(${CMAKE_COMMAND} -E sleep 2)
  endforeach()
  set(commands "smoke-commands-${run_id}")
  set(events "smoke-events-${run_id}")
  foreach(topic IN ITEMS "${commands}" "${events}" matching.commands matching.events)
    set(partitions 5)
    run(${kafka} /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092
        --create --topic "${topic}" --partitions "${partitions}" --replication-factor 1
        --config cleanup.policy=delete)
    foreach(when IN ITEMS earliest latest)
      capture(offsets ${kafka} /opt/kafka/bin/kafka-get-offsets.sh
          --bootstrap-server localhost:29092 --topic "${topic}" --time "${when}")
      string(REPLACE "\n" ";" offsets "${offsets}")
      list(LENGTH offsets count)
      if(NOT count EQUAL partitions)
        message(FATAL_ERROR "Native fixture has unexpected partition count: ${topic}")
      endif()
      math(EXPR last "${partitions} - 1")
      foreach(partition RANGE 0 ${last})
        if(NOT "${topic}:${partition}:0" IN_LIST offsets)
          message(FATAL_ERROR "Native fixture journal is not fresh: ${topic}:${partition}")
        endif()
      endforeach()
    endforeach()
  endforeach()
  # Listing groups does not initialize the group coordinator for OffsetFetch.
  # Describe a run-owned, nonexistent group before the first binary witness.
  run(${kafka} /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092
      --describe --group "sm-native-readiness-${run_id}" --state)
  capture(initialized ${kafka} /opt/kafka/bin/kafka-consumer-groups.sh
      --bootstrap-server localhost:29092 --group matching-partition-consumer
      --reset-offsets --topic matching.commands --to-offset 0 --execute --export)
  message(STATUS "Native fresh Matching offsets:\n${initialized}")
  save(SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS "127.0.0.1:${port}")
  save(SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC "${commands}")
  save(SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC "${events}")
  save(SIMPLEMATCH_NATIVE_DRIVER_ISOLATED 1)
endfunction()

function(cleanup)
  if(EXISTS "${FIXTURE_DIR}.refused")
    message(FATAL_ERROR "Refusing cleanup of pre-existing Native fixture: ${FIXTURE_DIR}")
  endif()
  if(NOT EXISTS "${FIXTURE_DIR}")
    return()
  endif()
  if(IS_SYMLINK "${FIXTURE_DIR}")
    message(FATAL_ERROR "Refusing symlink Native fixture: ${FIXTURE_DIR}")
  endif()
  load(daemon expected_daemon)
  execute_process(COMMAND ${docker} info --format "{{.ID}}"
      RESULT_VARIABLE observed OUTPUT_VARIABLE daemon OUTPUT_STRIP_TRAILING_WHITESPACE)
  if(NOT observed STREQUAL "0" OR NOT daemon STREQUAL expected_daemon)
    message(FATAL_ERROR "Native fixture Docker daemon changed; manual inspection required")
  endif()
  set(failed FALSE)
  if(EXISTS "${FIXTURE_DIR}/broker-id")
    load(broker-id broker_id)
    string(LENGTH "${broker_id}" id_length)
    if(id_length EQUAL 64 AND broker_id MATCHES "^[0-9a-f]+$")
      execute_process(COMMAND ${docker} rm -fv "${broker_id}" RESULT_VARIABLE removed)
      execute_process(COMMAND ${docker} ps -aq --filter "id=${broker_id}"
          RESULT_VARIABLE observed OUTPUT_VARIABLE remaining OUTPUT_STRIP_TRAILING_WHITESPACE)
      if(NOT removed STREQUAL "0" OR NOT observed STREQUAL "0" OR NOT remaining STREQUAL "")
        set(failed TRUE)
      endif()
    else()
      set(failed TRUE)
    endif()
  elseif(EXISTS "${FIXTURE_DIR}/broker-attempted")
    load(broker-name broker)
    execute_process(COMMAND ${docker} ps -aq --filter "name=^/${broker}$"
        RESULT_VARIABLE observed OUTPUT_VARIABLE remaining OUTPUT_STRIP_TRAILING_WHITESPACE)
    if(NOT observed STREQUAL "0" OR NOT remaining STREQUAL "")
      set(failed TRUE)
    endif()
  endif()
  if(failed)
    message(FATAL_ERROR "Native fixture cleanup incomplete; inspect ${FIXTURE_DIR}")
  endif()
  file(REMOVE_RECURSE "${FIXTURE_DIR}")
endfunction()

if(ACTION STREQUAL "setup")
  setup()
elseif(ACTION STREQUAL "cleanup")
  cleanup()
else()
  message(FATAL_ERROR "Unknown Native fixture lifecycle action")
endif()
