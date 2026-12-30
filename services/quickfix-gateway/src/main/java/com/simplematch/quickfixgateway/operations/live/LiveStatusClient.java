package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayLiveObservationProperties;
import com.simplematch.quickfixgateway.operations.ConsumerPartitionProgress;
import com.simplematch.quickfixgateway.operations.CriticalConsumer;
import com.simplematch.quickfixgateway.operations.CriticalConsumerStatus;
import com.simplematch.quickfixgateway.operations.KnownCriticalConsumerQuarantineException;
import com.simplematch.quickfixgateway.operations.MatchingFleetStatus;
import com.simplematch.quickfixgateway.operations.MatchingPartitionStatus;
import com.simplematch.quickfixgateway.operations.OperationalComponentState;
import com.simplematch.quickfixgateway.operations.RiskStatus;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;
import tools.jackson.databind.JsonNode;

/** Normalizes internal Risk, Matching, and consumer HTTP documents into Gateway domain facts. */
public final class LiveStatusClient {
  private final StatusDocumentClient documents;
  private final MatchingTopologyProfile profile;
  private final GatewayLiveObservationProperties.Endpoints endpoints;
  private final Supplier<CriticalConsumerOperationalStatus> quickfixStatus;
  private final KafkaCommittedVisibleBacklogReader visibleBacklog;
  private final Executor executor;

  private LiveStatusClient(Builder builder) {
    this.documents = builder.documents;
    this.endpoints = builder.endpoints;
    this.quickfixStatus = builder.quickfixStatus;
    this.visibleBacklog = builder.visibleBacklog;
    this.profile = builder.profile;
    this.executor = builder.executor;
  }

  /** Starts a builder with the required document, endpoint, consumer-status, and backlog seams. */
  public static Builder builder(
      StatusDocumentClient documents,
      GatewayLiveObservationProperties.Endpoints endpoints,
      Supplier<CriticalConsumerOperationalStatus> quickfixStatus,
      KafkaCommittedVisibleBacklogReader visibleBacklog) {
    return new Builder(documents, endpoints, quickfixStatus, visibleBacklog);
  }

  /** Configures optional topology profile and executor for {@link LiveStatusClient}. */
  public static final class Builder {
    private final StatusDocumentClient documents;
    private final GatewayLiveObservationProperties.Endpoints endpoints;
    private final Supplier<CriticalConsumerOperationalStatus> quickfixStatus;
    private final KafkaCommittedVisibleBacklogReader visibleBacklog;
    private MatchingTopologyProfile profile = MatchingTopologyProfile.FIVE_PARTITIONS;
    private Executor executor = Runnable::run;

    private Builder(
        StatusDocumentClient documents,
        GatewayLiveObservationProperties.Endpoints endpoints,
        Supplier<CriticalConsumerOperationalStatus> quickfixStatus,
        KafkaCommittedVisibleBacklogReader visibleBacklog) {
      this.documents = Objects.requireNonNull(documents, "documents");
      this.endpoints = Objects.requireNonNull(endpoints, "endpoints");
      this.quickfixStatus = Objects.requireNonNull(quickfixStatus, "quickfixStatus");
      this.visibleBacklog = Objects.requireNonNull(visibleBacklog, "visibleBacklog");
    }

    /** Selects the expected fixed Matching topology profile. */
    public Builder profile(MatchingTopologyProfile profile) {
      this.profile = Objects.requireNonNull(profile, "profile");
      return this;
    }

    /** Sets the executor used for parallel partition and consumer observations. */
    public Builder executor(Executor executor) {
      this.executor = Objects.requireNonNull(executor, "executor");
      return this;
    }

    /** Creates the configured live status client. */
    public LiveStatusClient build() {
      return new LiveStatusClient(this);
    }
  }

  /** Reads Risk availability and the canonical daily trading identity. */
  public RiskStatus riskStatus() {
    return StatusDocumentDecoder.riskStatus(documents.read(endpoints.risk()));
  }

  /**
   * Combines each owner's recovery facts with Kafka-authoritative committed command progress.
   *
   * @param kafka snapshot of acknowledged command commits and command-log end offsets
   * @return normalized recovery and durable-progress facts for the selected Matching topology
   */
  public MatchingFleetStatus matchingFleet(KafkaAdmissionSnapshot kafka) {
    final List<CompletableFuture<MatchingPartitionStatus>> pending =
        new ArrayList<>(profile.partitionCount());
    requireProfileRange(kafka.offsets().commandEndOffsets());
    requireProfileRange(kafka.offsets().matchingCommittedOffsets());
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      final int expectedPartition = partition;
      pending.add(
          CompletableFuture.supplyAsync(
              () -> {
                final JsonNode root = documents.read(endpoints.matchingTemplate().replace("%d", Integer.toString(expectedPartition)));
                final long endOffset =
                    requiredOffset(kafka.offsets().commandEndOffsets(), expectedPartition);
                return StatusDocumentDecoder.matchingPartition(
                    root,
                    expectedPartition,
                    requiredCommittedOffset(
                        kafka.offsets().matchingCommittedOffsets(), expectedPartition),
                    endOffset);
              },
              executor));
    }
    final List<MatchingPartitionStatus> partitions =
        pending.stream().map(LiveStatusClient::join).toList();
    Instant oldestObservation = null;
    for (MatchingPartitionStatus status : partitions) {
      oldestObservation =
          oldestObservation == null || status.observedAt().isBefore(oldestObservation)
              ? status.observedAt()
              : oldestObservation;
    }
    return new MatchingFleetStatus(partitions, Objects.requireNonNull(oldestObservation));
  }

  /** Reads critical consumer status with independent durable quarantine priority. */
  public List<CriticalConsumerStatus> criticalConsumers(KafkaAdmissionSnapshot kafka) {
    return criticalConsumersFromSources(kafka, join(consumerSources()));
  }

  /** Prioritizes confirmed durable quarantine without waiting for unrelated status requests. */
  CompletableFuture<Map<CriticalConsumer, CriticalConsumerOperationalStatus>> consumerSources() {
    final CompletableFuture<CriticalConsumerOperationalStatus> tradeLedgerPending =
        criticalConsumerAsync(endpoints.tradeLedger());
    final CompletableFuture<CriticalConsumerOperationalStatus> accountPending =
        criticalConsumerAsync(endpoints.account());
    final CompletableFuture<CriticalConsumerOperationalStatus> quickfixPending =
        CompletableFuture.supplyAsync(quickfixStatus, executor);
    final Map<CriticalConsumer, CompletableFuture<CriticalConsumerOperationalStatus>> pending =
        Map.of(CriticalConsumer.PERSISTENCE, tradeLedgerPending,
            CriticalConsumer.ACCOUNT, accountPending, CriticalConsumer.QUICKFIX, quickfixPending);
    final var knownQuarantine = new CompletableFuture<ConsumerSources>();
    final List<CompletableFuture<Void>> completedRequests = new ArrayList<>();
    for (CriticalConsumer component : CriticalConsumer.values()) {
      completedRequests.add(pending.get(component).handle((source, failure) -> {
        if (source != null && source.quarantined()) {
          knownQuarantine.complete(new ConsumerSources(Map.of(component, source), null));
        }
        return null;
      }));
    }
    final var completedAll = CompletableFuture.allOf(
        completedRequests.toArray(CompletableFuture[]::new))
        .thenApply(ignored -> completeSources(pending));
    return knownQuarantine.applyToEither(completedAll, Function.identity())
        .thenApply(sources -> {
          final var quarantined = sources.quarantined();
          if (quarantined.isPresent()) {
            throw new KnownCriticalConsumerQuarantineException(
                quarantined.orElseThrow(), sources.failure());
          }
          if (sources.failure() != null) {
            throw sources.failure();
          }
          return sources.values();
        });
  }

  private static ConsumerSources completeSources(
      Map<CriticalConsumer, CompletableFuture<CriticalConsumerOperationalStatus>> pending) {
    final EnumMap<CriticalConsumer, CriticalConsumerOperationalStatus> values =
        new EnumMap<>(CriticalConsumer.class);
    RuntimeException firstFailure = null;
    for (CriticalConsumer component : CriticalConsumer.values()) {
      try {
        values.put(component, Objects.requireNonNull(join(pending.get(component))));
      } catch (RuntimeException failure) {
        if (firstFailure == null) {
          firstFailure = failure;
        } else {
          firstFailure.addSuppressed(failure);
        }
      }
    }
    return new ConsumerSources(values, firstFailure);
  }

  /** Reads durable facts without scanning when quarantine already denies admission. */
  List<CriticalConsumerStatus> criticalConsumersFromSources(KafkaAdmissionSnapshot kafka,
      Map<CriticalConsumer, CriticalConsumerOperationalStatus> sources) {
    for (CriticalConsumer component : CriticalConsumer.values()) {
      final var source = Objects.requireNonNull(sources.get(component), "critical consumer source");
      requireProfileRange(source.committedOffsets());
      // The source collector already interrupts on known quarantine. Keep the
      // normalization boundary equally strict if it is invoked independently.
      if (source.quarantined()) {
        throw new KnownCriticalConsumerQuarantineException(component, null);
      }
    }
    final boolean allVerified = sources.values().stream().allMatch(source ->
        source.sourceTopicId() != null
            && source.sourceTopicId().equals(kafka.topology().eventTopicId())
            && source.committedOffsets().size() == profile.partitionCount());
    final Map<CriticalConsumer, Map<Integer, Long>> visibleEnds =
        allVerified ? visibleBacklog.visibleEnds(sources) : Map.of();
    final List<CriticalConsumerStatus> results = new ArrayList<>(CriticalConsumer.values().length);
    for (CriticalConsumer component : CriticalConsumer.values()) {
      results.add(criticalConsumer(component, sources.get(component),
          visibleEnds.get(component)));
    }
    return List.copyOf(results);
  }

  private record ConsumerSources(
      Map<CriticalConsumer, CriticalConsumerOperationalStatus> values,
      RuntimeException failure) {
    ConsumerSources {
      values = Map.copyOf(values);
    }

    Optional<CriticalConsumer> quarantined() {
      for (CriticalConsumer component : CriticalConsumer.values()) {
        final var source = values.get(component);
        if (source != null && source.quarantined()) {
          return Optional.of(component);
        }
      }
      return Optional.empty();
    }
  }

  private CompletableFuture<CriticalConsumerOperationalStatus> criticalConsumerAsync(
      String endpoint) {
    return CompletableFuture.supplyAsync(
        () -> StatusDocumentDecoder.consumerObservation(documents.read(endpoint)),
        executor);
  }

  private CriticalConsumerStatus criticalConsumer(
      CriticalConsumer component,
      CriticalConsumerOperationalStatus source,
      Map<Integer, Long> visibleEnds) {
    // Never hide a future-dated source by clamping to an independently sampled Kafka timestamp.
    final Instant observedAt = source.observedAt();
    if (visibleEnds == null) {
      return new CriticalConsumerStatus(component,
          OperationalComponentState.DEGRADED,
          List.of(), observedAt, "SOURCE_UNVERIFIED");
    }
    final Map<Integer, Long> ages = source.oldestUnprocessedAgeMillis();
    requireProfileRange(source.committedOffsets());
    requireProfileRange(visibleEnds);
    requireProfileRange(ages);
    final List<ConsumerPartitionProgress> progress = new ArrayList<>(profile.partitionCount());
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      final long endOffset = requiredOffset(visibleEnds, partition);
      final long durableNext = requiredOffset(source.committedOffsets(), partition);
      if (durableNext < 0 || durableNext > endOffset) {
        throw new IllegalStateException("Verified durable source progress contradicts visibility");
      }
      progress.add(
          new ConsumerPartitionProgress(
              partition,
              durableNext,
              endOffset,
              Optional.ofNullable(ages.get(partition)).map(Duration::ofMillis)));
    }
    return new CriticalConsumerStatus(
        component,
        OperationalComponentState.READY,
        progress,
        observedAt,
        "READY");
  }

  private void requireProfileRange(Map<Integer, ?> values) {
    if (values.keySet().stream()
        .anyMatch(
            partition ->
                partition == null || partition < 0 || partition >= profile.partitionCount())) {
      throw new IllegalStateException(
          "Observed partition is outside the " + profile + " topology");
    }
  }

  private static long requiredCommittedOffset(Map<Integer, Long> offsets, int partition) {
    final Long offset = offsets.get(partition);
    if (offset == null) {
      throw new IllegalStateException(
          "Kafka committed offset is missing for partition " + partition);
    }
    if (offset < 0) {
      throw new IllegalStateException(
          "Kafka committed offset is negative for partition " + partition);
    }
    return offset;
  }

  private static long requiredOffset(Map<Integer, Long> offsets, int partition) {
    final Long offset = offsets.get(partition);
    if (offset == null || offset < 0) {
      throw new IllegalStateException(
          "Kafka end offset is missing or negative for partition " + partition);
    }
    return offset;
  }

  private static <T> T join(CompletableFuture<T> pending) {
    try {
      return pending.join();
    } catch (CompletionException failure) {
      if (failure.getCause() instanceof RuntimeException runtimeFailure) {
        throw runtimeFailure;
      }
      throw failure;
    }
  }
}
