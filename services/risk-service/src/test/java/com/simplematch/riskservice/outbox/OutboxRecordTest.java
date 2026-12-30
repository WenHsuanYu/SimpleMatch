package com.simplematch.riskservice.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class OutboxRecordTest {
  @Nested
  class EventInfoValidation {
    @Test
    void rejectsBlankEventId() {
      assertThatThrownBy(() -> new OutboxRecord.EventInfo("   ", 100L))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("eventId must not be blank");
    }

    @Test
    void rejectsNegativeTimestamp() {
      assertThatThrownBy(() -> new OutboxRecord.EventInfo("event-1", -1L))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("createdAtUnixMs must be >= 0");
    }
  }

  @Nested
  class RoutingValidation {
    @Test
    void rejectsBlankTopic() {
      assertThatThrownBy(() -> OutboxRecord.Routing.withPartition(" ", "2330", 7))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("topic must not be blank");
    }

    @Test
    void rejectsBlankMessageKey() {
      assertThatThrownBy(() -> OutboxRecord.Routing.withoutPartition("matching.commands", ""))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("messageKey must not be blank");
    }

    @Test
    void rejectsNegativePartition() {
      assertThatThrownBy(() -> OutboxRecord.Routing.withPartition("matching.commands", "2330", -1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("kafkaPartitionId must be >= 0");
    }
  }

  @Nested
  class PayloadEnvelopeValidation {
    @Test
    void rejectsBlankPayloadType() {
      assertThatThrownBy(() -> new OutboxRecord.PayloadEnvelope(new byte[] {1}, " ", "{}"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("payloadType must not be blank");
    }

    @Test
    void rejectsBlankHeadersJson() {
      assertThatThrownBy(() -> new OutboxRecord.PayloadEnvelope(new byte[] {1}, "type", ""))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("headersJson must not be blank");
    }

    @Test
    void defensivelyCopiesInputAndAccessorPayload() {
      final byte[] payload = new byte[] {1, 2, 3};
      final OutboxRecord.PayloadEnvelope payloadEnvelope =
          new OutboxRecord.PayloadEnvelope(payload, "type", "{\"event_id\":\"event-1\"}");

      payload[0] = 9;
      final byte[] accessorPayload = payloadEnvelope.payload();
      accessorPayload[1] = 8;

      assertThat(payloadEnvelope.payload()).containsExactly(1, 2, 3);
    }
  }

  @Nested
  class AggregateRefValidation {
    @Test
    void rejectsBlankAggregateType() {
      assertThatThrownBy(() -> new OutboxRecord.AggregateRef(" ", "O-C1"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("aggregateType must not be blank");
    }

    @Test
    void rejectsNullAggregateId() {
      assertThatThrownBy(() -> new OutboxRecord.AggregateRef("risk_submission", null))
          .isInstanceOf(NullPointerException.class)
          .hasMessageContaining("aggregateId");
    }
  }
}
