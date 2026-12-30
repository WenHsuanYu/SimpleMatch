package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.proto.v1.matching.MatchingCommand;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Checks exact retained Matching Open Barrier identity rather than trusting parsed metadata. */
final class RetainedOpenBarrierValidator {
  private RetainedOpenBarrierValidator() {}

  /** Fingerprints exact original Kafka key/value bytes in physical partition order. */
  static byte[] fingerprint(List<ConsumerRecord<byte[], byte[]>> barriers,
      int partitionCount) {
    if (barriers.size() != partitionCount) {
      throw new IllegalArgumentException("All selected retained Open Barriers are required");
    }
    final MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("Source proof requires SHA-256", unavailable);
    }
    digest.update("simplematch.market-data-open-barriers-v1".getBytes(StandardCharsets.UTF_8));
    for (int partition = 0; partition < partitionCount; partition++) {
      final ConsumerRecord<byte[], byte[]> record =
          Objects.requireNonNull(barriers.get(partition), "Missing retained Open Barrier");
      if (record.partition() != partition || record.offset() != 0) {
        throw new IllegalStateException("Open Barrier record is not the initial physical source");
      }
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(partition).array());
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(record.offset()).array());
      updateLengthPrefixed(digest, record.key());
      updateLengthPrefixed(digest, record.value());
    }
    return digest.digest();
  }

  private static void updateLengthPrefixed(MessageDigest digest, byte[] value) {
    final byte[] bytes = Objects.requireNonNull(value, "Retained Open Barrier bytes");
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
    digest.update(bytes);
  }

  static String verify(ConsumerRecord<byte[], byte[]> record,
      JdbcSourceLedger.Generation generation, String matchingImageDigest) {
    final MatchingCommand command;
    try {
      command = MatchingCommand.parseFrom(Objects.requireNonNull(record.value(), "barrier bytes"));
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException("Invalid retained Open Barrier protobuf", invalid);
    }
    if (!command.hasHeader() || !command.getHeader().hasArtifactIdentity()
        || !command.hasOpenBarrier()) {
      throw new IllegalStateException("Missing Open Barrier header or identity");
    }
    final String commandId = verifyHeader(record, command, generation);
    verifyVersion(command, matchingImageDigest, generation.partitionCount());
    return commandId;
  }

  private static String verifyHeader(ConsumerRecord<byte[], byte[]> record,
      MatchingCommand command, JdbcSourceLedger.Generation generation) {
    final var header = command.getHeader();
    final String commandId = header.getCommandId();
    requireCanonicalCommandId(commandId);
    if (record.key() == null
        || !Arrays.equals(record.key(), commandId.getBytes(StandardCharsets.UTF_8))
        || header.getPartitionId() != record.partition()
        || !"matching.commands".equals(record.topic()) || record.offset() != 0
        || record.partition() < 0 || record.partition() >= generation.partitionCount()) {
      throw new IllegalStateException("Retained Open Barrier Kafka key or partition mismatch");
    }
    requireIdentity(generation.tradingSessionId(), header.getTradingSessionId());
    requireIdentity(generation.artifactDay().toString(),
        header.getArtifactIdentity().getTradingDay());
    requireIdentity(generation.artifactSha256(),
        header.getArtifactIdentity().getContentSha256());
    requireIdentity(generation.routingAlgorithmVersion(),
        header.getRoutingAlgorithmVersion());
    return commandId;
  }

  private static void requireCanonicalCommandId(String commandId) {
    try {
      if (!UUID.fromString(commandId).toString().equals(commandId)) {
        throw new IllegalArgumentException("Noncanonical command ID");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IllegalStateException("Invalid Open Barrier command identity", invalid);
    }
  }

  private static void verifyVersion(MatchingCommand command, String matchingImageDigest,
      int partitionCount) {
    final var barrier = command.getOpenBarrier();
    if (barrier.getExpectedPartitionCount() != partitionCount
        || barrier.getEventSchemaVersion() != 1
        || !matchingImageDigest.equals(barrier.getMatchingImageDigest())) {
      throw new IllegalStateException("Retained Open Barrier source identity mismatch");
    }
  }

  private static void requireIdentity(String expected, String actual) {
    if (!expected.equals(actual)) {
      throw new IllegalStateException("Retained Open Barrier source identity mismatch");
    }
  }
}
