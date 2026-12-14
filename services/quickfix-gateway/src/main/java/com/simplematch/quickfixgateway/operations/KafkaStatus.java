package com.simplematch.quickfixgateway.operations;

import java.time.Instant;

/** Kafka availability, topology, and reported conflict facts without a trading identity. */
public record KafkaStatus(
    OperationalComponentState state,
    int commandPartitionCount,
    int eventPartitionCount,
    boolean sameEventIdDifferentPayload,
    Instant observedAt,
    String reason,
    String commandTopicId,
    String eventTopicId) {
  /** Allows legacy status reports to decode but does not certify their source identity. */
  public KafkaStatus(
      OperationalComponentState state,
      int commandPartitionCount,
      int eventPartitionCount,
      boolean sameEventIdDifferentPayload,
      Instant observedAt,
      String reason) {
    this(state, commandPartitionCount, eventPartitionCount,
        sameEventIdDifferentPayload, observedAt, reason, null, null);
  }

  /** Validates normalized Kafka topology and integrity facts. */
  public KafkaStatus {
    state = OperationalStatusValidation.required(state, "state");
    commandPartitionCount =
        OperationalStatusValidation.positive(commandPartitionCount, "commandPartitionCount");
    eventPartitionCount =
        OperationalStatusValidation.positive(eventPartitionCount, "eventPartitionCount");
    observedAt = OperationalStatusValidation.required(observedAt, "observedAt");
    reason = OperationalStatusValidation.requiredText(reason, "reason");
    if (commandTopicId != null || eventTopicId != null) {
      commandTopicId = OperationalStatusValidation.requiredText(commandTopicId, "commandTopicId");
      eventTopicId = OperationalStatusValidation.requiredText(eventTopicId, "eventTopicId");
    }
  }
}
