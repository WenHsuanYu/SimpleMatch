package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.tools.dependencies.MarketDataCdcPublication.Intent;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** Negative controls prevent the recovery verifier from treating loss or corruption as replay. */
class MarketDataCdcAuditTest {
  private static final Intent FIRST = intent("01", 1);
  private static final Intent SECOND = intent("02", 2);
  private static final Intent THIRD = intent("03", 3);
  private static final String KEY = "XTAI:2330";
  private static final String TOPIC = "marketdata.events";

  @Test
  void recoveryAllowsExactStaleRecordsButNeverCountsDuplicatesAsMissingIntents() throws Exception {
    final var audit = new MarketDataCdcAudit(Map.of("01", FIRST));
    audit.accept(record(FIRST, 0), false);
    audit.requireComplete();
    audit.extend(Map.of("01", FIRST, "02", SECOND, "03", THIRD));
    audit.accept(record(THIRD, 1), true);
    audit.accept(record(FIRST, 2), true);
    assertThrows(AssertionError.class, audit::requireComplete);
    audit.accept(record(SECOND, 3), true);
    audit.requireComplete();
    assertEquals(
        3L,
        audit.observations().stream().filter(r -> r.path("first_delivery").asBoolean()).count());
    assertTrue(audit.observations().get(2).path("stale").asBoolean());
    assertTrue(audit.observations().get(3).path("stale").asBoolean());
  }

  @Test
  void normalFirstDeliveryCannotSkipInstrumentSequence() {
    final var audit = new MarketDataCdcAudit(Map.of("01", FIRST, "02", SECOND));
    assertThrows(AssertionError.class, () -> audit.accept(record(SECOND, 0), false));
  }

  @Test
  void samePhysicalPositionIsNotAnotherRedelivery() throws Exception {
    final var audit = new MarketDataCdcAudit(Map.of("01", FIRST));
    audit.accept(record(FIRST, 0), false);
    assertThrows(AssertionError.class, () -> audit.accept(record(FIRST, 0), true));
    audit.accept(record(FIRST, 1), true);
    audit.requireComplete();
    assertEquals(2, audit.observations().size());
  }

  @Test
  void freshCaptureMustCoverRetainedIntentsAfterTheOldCaptureBoundary() throws Exception {
    final var audit = new MarketDataCdcAudit(Map.of("01", FIRST));
    audit.accept(record(FIRST, 0), false);
    final var oldBoundary = Map.of(new TopicPartition(TOPIC, 12), 1L);
    audit.extend(Map.of("01", FIRST, "02", SECOND));
    audit.accept(record(SECOND, 1), true);
    audit.requireComplete();
    assertThrows(AssertionError.class, () -> audit.requireCoverageSince(oldBoundary));
    audit.accept(record(FIRST, 2), true);
    audit.requireCoverageSince(oldBoundary);
  }

  @Test
  void recoveryRejectsConflictingBytesUnknownIdsWrongKeyPartitionAndHeader() throws Exception {
    final var audit = new MarketDataCdcAudit(Map.of("01", FIRST, "02", SECOND));
    audit.accept(record(FIRST, 0), false);
    final var changed = intent("01", 9);
    assertThrows(AssertionError.class, () -> audit.accept(record(changed, 1), true));
    assertThrows(AssertionError.class, () -> audit.accept(record(THIRD, 1), true));
    final var wrongKey =
        new ConsumerRecord<>(
            TOPIC, 12, 1, "wrong".getBytes(StandardCharsets.UTF_8), FIRST.payload().toByteArray());
    assertThrows(AssertionError.class, () -> audit.accept(wrongKey, true));
    final var wrongPartition =
        new ConsumerRecord<>(
            TOPIC, 11, 1, KEY.getBytes(StandardCharsets.UTF_8), FIRST.payload().toByteArray());
    assertThrows(AssertionError.class, () -> audit.accept(wrongPartition, true));
    final var wrongHeader = record(FIRST, 1);
    wrongHeader.headers().remove("id").add("id", new byte[] {0});
    assertThrows(AssertionError.class, () -> audit.accept(wrongHeader, true));
    assertThrows(AssertionError.class, () -> audit.extend(Map.of("01", changed, "02", SECOND)));
    assertThrows(AssertionError.class, audit::requireComplete);
  }

  private static Intent intent(String id, long sequence) {
    final var snapshot = MarketDataSnapshot.newBuilder().setEventId(id)
        .setInstrumentSequence(sequence).setVenueMic("XTAI").setSymbol("2330").build();
    return new Intent(ByteString.copyFrom(java.util.HexFormat.of().parseHex(id)),
        ByteString.EMPTY, ByteString.EMPTY, "XTAI:2330", "marketdata.events",
        snapshot.toByteString(), 0);
  }

  private ConsumerRecord<byte[], byte[]> record(Intent intent, long offset) {
    final var record = new ConsumerRecord<>(TOPIC, 12, offset,
        KEY.getBytes(StandardCharsets.UTF_8), intent.payload().toByteArray());
    record.headers().add("id", Base64.getEncoder().encode(intent.eventId().toByteArray()));
    return record;
  }
}
