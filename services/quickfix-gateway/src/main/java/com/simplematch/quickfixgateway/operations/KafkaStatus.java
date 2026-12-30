package com.simplematch.quickfixgateway.operations;

import java.time.Instant;

/** Kafka availability, topology, and reported conflict facts without a trading identity. */
public record KafkaStatus(
    OperationalComponentState state,
    TopicTopology topology,
    boolean sameEventIdDifferentPayload,
    Instant observedAt,
    String reason) {
  /** Validates normalized Kafka topology and integrity facts. */
  public KafkaStatus {
    state = OperationalStatusValidation.required(state, "state");
    topology = OperationalStatusValidation.required(topology, "topology");
    observedAt = OperationalStatusValidation.required(observedAt, "observedAt");
    reason = OperationalStatusValidation.requiredText(reason, "reason");
  }

  /** Verified or unverified Kafka command and event topic partition counts and generations. */
  public record TopicTopology(
      int commandPartitionCount,
      int eventPartitionCount,
      String commandTopicId,
      String eventTopicId) {
    /** Creates an unverified topology without Kafka topic generation identities. */
    public TopicTopology(int commandPartitionCount, int eventPartitionCount) {
      this(commandPartitionCount, eventPartitionCount, null, null);
    }

    /** Validates positive partition counts and paired nonblank topic identities when present. */
    public TopicTopology {
      commandPartitionCount =
          OperationalStatusValidation.positive(commandPartitionCount, "commandPartitionCount");
      eventPartitionCount =
          OperationalStatusValidation.positive(eventPartitionCount, "eventPartitionCount");
      if (commandTopicId != null || eventTopicId != null) {
        commandTopicId = OperationalStatusValidation.requiredText(commandTopicId, "commandTopicId");
        eventTopicId = OperationalStatusValidation.requiredText(eventTopicId, "eventTopicId");
      }
    }
  }
}
