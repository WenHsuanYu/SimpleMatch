package com.simplematch.riskservice.admission;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.matching.CloseBarrier;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.OpenBarrier;
import com.simplematch.riskservice.outbox.OutboxRecord;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Creates deterministic Open and Close Barrier commands for the explicitly selected fleet. */
public final class MatchingBarrierOutboxFactory {
  private final String topic;
  private final VerifiedMarketReferenceArtifact artifact;
  private final int partitionCount;
  private final String matchingImageDigest;
  private final Clock clock;

  /** Creates daily barriers sized to the verified artifact's routing topology. */
  public MatchingBarrierOutboxFactory(
      String topic,
      VerifiedMarketReferenceArtifact artifact,
      String matchingImageDigest,
      Clock clock) {
    this.topic = requireNonBlank(topic, "topic");
    this.artifact = Objects.requireNonNull(artifact, "artifact");
    final MatchingTopologyProfile topologyProfile =
        MatchingTopologyProfile.fromPartitionCount(
            artifact.artifact().routingPolicy().partitionCount());
    topologyProfile.requireRoutingPolicy(artifact.artifact().routingPolicy());
    this.partitionCount = topologyProfile.partitionCount();
    this.matchingImageDigest = requireImageDigest(matchingImageDigest);
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /** Returns the canonical active trading session identifier derived from the verified artifact. */
  public String activeTradingSessionId() {
    return artifact.identity().tradingDay() + "-regular";
  }

  /** Returns the deterministic Close Barrier command IDs for every partition of the session. */
  public List<UUID> closeBarrierCommandIds(String tradingSessionId) {
    final String verifiedSession = requireSession(tradingSessionId);
    final List<UUID> ids = new ArrayList<>(partitionCount);
    for (int partition = 0; partition < partitionCount; partition++) {
      ids.add(UUID.fromString(commandId(verifiedSession, partition, BarrierKind.CLOSE)));
    }
    return List.copyOf(ids);
  }

  /** Returns one Open Barrier per selected owner, in numeric partition order. */
  public List<OutboxRecord> createOpenBarriers(String tradingSessionId) {
    return barriers(requireSession(tradingSessionId), BarrierKind.OPEN);
  }

  /** Returns one Close Barrier per selected owner, in numeric partition order. */
  public List<OutboxRecord> createCloseBarriers(String tradingSessionId) {
    return barriers(requireSession(tradingSessionId), BarrierKind.CLOSE);
  }

  private List<OutboxRecord> barriers(String tradingSessionId, BarrierKind kind) {
    final List<OutboxRecord> records = new ArrayList<>(partitionCount);
    final long createdAt = clock.millis();
    for (int partition = 0; partition < partitionCount; partition++) {
      final String commandId = commandId(tradingSessionId, partition, kind);
      final MatchingCommand command = command(commandId, tradingSessionId, partition, kind);
      records.add(
          OutboxRecord.create(
              new OutboxRecord.EventInfo(commandId, createdAt),
              OutboxRecord.Routing.withPartition(topic, commandId, partition),
              new OutboxRecord.PayloadEnvelope(
                  command.toByteArray(),
                  MatchingCommand.getDescriptor().getFullName(),
                  "{\"schema_version\":\"matching-command-v1\"}"),
              new OutboxRecord.AggregateRef("trading_session", tradingSessionId)));
    }
    return List.copyOf(records);
  }

  private MatchingCommand command(
      String commandId, String tradingSessionId, int partition, BarrierKind kind) {
    final var identity = artifact.identity();
    final CommandHeader header =
        CommandHeader.newBuilder()
            .setCommandId(commandId)
            .setTradingSessionId(tradingSessionId)
            .setPartitionId(partition)
            .setArtifactIdentity(
                ArtifactIdentity.newBuilder()
                    .setTradingDay(identity.tradingDay().toString())
                    .setContentSha256(identity.contentSha256()))
            .setRoutingAlgorithmVersion(artifact.artifact().routingPolicy().algorithmVersion())
            .build();
    if (kind == BarrierKind.OPEN) {
      return MatchingCommand.newBuilder()
          .setHeader(header)
          .setOpenBarrier(
              OpenBarrier.newBuilder()
                  .setExpectedPartitionCount(partitionCount)
                  .setEventSchemaVersion(1)
                  .setMatchingImageDigest(matchingImageDigest))
          .build();
    }
    return MatchingCommand.newBuilder()
        .setHeader(header)
        .setCloseBarrier(CloseBarrier.getDefaultInstance())
        .build();
  }

  private String requireSession(String tradingSessionId) {
    if (!activeTradingSessionId().equals(tradingSessionId)) {
      throw new IllegalArgumentException("trading session must match the final artifact day");
    }
    return tradingSessionId;
  }

  private String commandId(String tradingSessionId, int partition, BarrierKind kind) {
    final String input =
        "matching-barrier-command-v1\u001f"
            + kind
            + '\u001f'
            + artifact.identity().value()
            + '\u001f'
            + tradingSessionId
            + '\u001f'
            + partition;
    return UUID.nameUUIDFromBytes(input.getBytes(StandardCharsets.UTF_8)).toString();
  }

  private static String requireNonBlank(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static String requireImageDigest(String value) {
    if (value == null || !value.matches("sha256:[0-9a-f]{64}")) {
      throw new IllegalArgumentException("matching image digest must be a canonical sha256 digest");
    }
    return value;
  }

  private enum BarrierKind {
    OPEN,
    CLOSE
  }
}
