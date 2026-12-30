package com.simplematch.tools.riskmatchinge2e;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.OpenBarrier;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Validates every retained Local 5 physical initial Open Barrier independently of projection. */
final class InitialOpenBarrierVerifier {
  private static final String TOPIC = "matching.commands";
  private static final int PARTITIONS = KafkaObservationSession.LOCAL_PARTITION_COUNT;
  private static final int SCHEMA_VERSION = 1;

  private InitialOpenBarrierVerifier() {}

  static KafkaObservationSession.InitialOpenBarrierEvidence verify(
      String topic, List<ObservedRecord> physicalRecords) {
    if (!TOPIC.equals(topic)) {
      throw invalid("expected matching.commands source topic");
    }
    Objects.requireNonNull(physicalRecords, "physical records are required");
    if (physicalRecords.size() != PARTITIONS) {
      throw invalid("five physical offset-zero Open Barriers are required");
    }
    final List<ObservedRecord> sorted = physicalRecords.stream()
        .sorted(Comparator.comparingInt(ObservedRecord::partition)).toList();
    final List<KafkaObservationSession.InitialOpenBarrierRecord> result =
        new ArrayList<>(PARTITIONS);
    final Set<String> commandIds = new HashSet<>(PARTITIONS);
    KafkaObservationSession.InitialOpenBarrierRecord expected = null;
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final var evidence = readEvidence(partition, sorted.get(partition));
      if (!commandIds.add(evidence.physical().commandId())) {
        throw invalid("Open Barrier command IDs must be distinct across partitions");
      }
      if (expected != null) {
        requireSameIdentity(expected, evidence);
      } else {
        expected = evidence;
      }
      result.add(evidence);
    }
    return new KafkaObservationSession.InitialOpenBarrierEvidence(TOPIC, result);
  }

  private static KafkaObservationSession.InitialOpenBarrierRecord readEvidence(
      int partition, ObservedRecord record) {
    if (record.partition() != partition || record.offset() != 0L) {
      throw invalid("missing, duplicate, or nonzero physical initial Open Barrier at partition "
          + partition);
    }
    final MatchingCommand command = decode(record);
    final CommandHeader header = command.getHeader();
    final OpenBarrier barrier = command.getOpenBarrier();
    RecordChecks.validate(partition, record, header, barrier);
    return new KafkaObservationSession.InitialOpenBarrierRecord(
        new KafkaObservationSession.PhysicalRecord(
            partition, record.offset(), record.key(), header.getCommandId()),
        new KafkaObservationSession.SessionIdentity(
            header.getTradingSessionId(),
            header.getArtifactIdentity().getTradingDay(),
            header.getArtifactIdentity().getContentSha256(),
            header.getRoutingAlgorithmVersion(),
            barrier.getMatchingImageDigest()),
        new KafkaObservationSession.SchemaContract(
            SCHEMA_VERSION,
            barrier.getEventSchemaVersion(),
            barrier.getExpectedPartitionCount()));
  }

  private static MatchingCommand decode(ObservedRecord record) {
    try {
      final MatchingCommand command = MatchingCommand.parseFrom(record.value().toByteArray());
      if (!command.hasHeader() || !command.hasOpenBarrier()) {
        throw invalid("record is not a fully formed initial Open Barrier at partition "
            + record.partition());
      }
      return command;
    } catch (InvalidProtocolBufferException malformed) {
      throw new IllegalStateException(
          "initial Open Barrier contains malformed matching.commands protobuf", malformed);
    }
  }

  /** Separates physical, schema, key, and session checks for independent fail-closed review. */
  private static final class RecordChecks {
    private RecordChecks() {}

    private static void validate(int partition, ObservedRecord record,
        CommandHeader header, OpenBarrier barrier) {
      validateVersions(partition, header, barrier);
      validateCommandIdentity(record, header);
      validateSession(header);
      validateArtifact(header, barrier);
    }

    private static void validateVersions(int partition, CommandHeader header, OpenBarrier barrier) {
      if (header.getPartitionId() != partition
          || barrier.getExpectedPartitionCount() != PARTITIONS
          || barrier.getEventSchemaVersion() != SCHEMA_VERSION) {
        throw invalid("Open Barrier partition, topology or schema version is invalid at partition "
            + partition);
      }
    }

    private static void validateCommandIdentity(ObservedRecord record, CommandHeader header) {
      final String commandId = header.getCommandId();
      try {
        if (!UUID.fromString(commandId).toString().equals(commandId)) {
          throw invalid("Open Barrier command ID is not a canonical UUID");
        }
      } catch (IllegalArgumentException malformed) {
        throw invalid("Open Barrier command ID is not a canonical UUID");
      }
      if (!commandId.equals(record.key())) {
        throw invalid("Open Barrier Kafka String UUID key differs from command header");
      }
    }

    private static void validateSession(CommandHeader header) {
      final String day = header.getArtifactIdentity().getTradingDay();
      try {
        if (!LocalDate.parse(day).toString().equals(day)
            || !header.getTradingSessionId().equals(day + "-regular")) {
          throw invalid("Open Barrier session does not match canonical artifact trading day");
        }
      } catch (DateTimeParseException invalid) {
        throw invalid("Open Barrier artifact trading day is invalid");
      }
    }

    private static void validateArtifact(CommandHeader header, OpenBarrier barrier) {
      if (!header.hasArtifactIdentity()
          || !header.getArtifactIdentity().getContentSha256().matches("[0-9a-f]{64}")
          || header.getRoutingAlgorithmVersion().isBlank()
          || !barrier.getMatchingImageDigest().matches("sha256:[0-9a-f]{64}")) {
        throw invalid("Open Barrier artifact/routing/image identity is invalid");
      }
    }
  }

  private static void requireSameIdentity(
      KafkaObservationSession.InitialOpenBarrierRecord first,
      KafkaObservationSession.InitialOpenBarrierRecord actual) {
    if (!first.session().equals(actual.session())) {
      throw invalid("initial Open Barriers have inconsistent session/artifact/routing/image");
    }
  }

  private static IllegalStateException invalid(String explanation) {
    return new IllegalStateException("Initial Open Barrier verification: " + explanation);
  }
}
