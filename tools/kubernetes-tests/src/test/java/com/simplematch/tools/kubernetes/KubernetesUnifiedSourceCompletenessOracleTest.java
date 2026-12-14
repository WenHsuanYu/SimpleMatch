package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Negative controls for five-partition exact physical Kafka-to-PostgreSQL evidence. */
class KubernetesUnifiedSourceCompletenessOracleTest {
  private static final String GENERATION = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
  private static final String OTHER_GENERATION = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  private static final String TOPIC_ID = "AAAAAAAAAAAAAAAAAAAAAQ";
  private static final HexFormat HEX = HexFormat.of();
  private static final ObjectMapper JSON = new ObjectMapper();

  @Nested
  class PhysicalLedger {
    @Test
    void independentlyAttestsFixedPhysicalSourceHashVector() throws Exception {
      final var proof = oracle(fixture()).verify();
      assertEquals("04236b98d753ac8ae75fa0e3059e6c2e543becb263ccff607e20b02b15448cd4",
          proof.partitions().getFirst().prefixSha256());
      assertEquals("91c9a6ac8ca91279d436b586b3084ec0ebf48866e5034922b4b9dcff0920efed",
          proof.partitions().getFirst().sourceProvenanceSha256());
    }

    @Test
    void reconcilesVisibleEventsWithHiddenPositionsAndIndependentScanEnd() throws Exception {
      final var source = sparseFixture();
      final var proof = oracle(source).verify();
      assertEquals(6L, proof.partitions().getFirst().endOffset());
      assertEquals(2L, proof.partitions().get(1).endOffset());
      assertEquals(5L, proof.partitions().getFirst().lastVisibleNext());
      assertEquals(0L, proof.partitions().get(1).lastVisibleNext());
      assertEquals("d4f56d954d4ec1e3b3c11a2aeecbff2e222ba477b63e0ed305f95a7b8965bb62",
          proof.partitions().getFirst().prefixSha256());
      assertEquals("9b71d749129357132ec03baed357f7c53f9228ad0ba7eab4c25b5fbd606a9b19",
          proof.partitions().getFirst().sourceProvenanceSha256());
      assertEquals(List.of(5L, 0L, 1L, 0L, 0L), source.waitedCheckpointOffsets);
      assertEquals(hex(0), proof.partitions().get(1).prefixSha256());
      assertEquals(1, source.checkpointWaits);
    }

    @Test
    void evidenceDistinguishesDifferentPhysicalInputProvenanceWithIdenticalEventPrefix()
        throws Exception {
      final var original = fixture();
      final JsonNode first = JSON.valueToTree(oracle(original).verify());
      final String provenance = first.at("/partitions/0/sourceProvenanceSha256").asText();
      assertTrue(provenance.matches("[0-9a-f]{64}"),
          "A source audit must retain a reproducible physical input provenance fingerprint");

      final var changed = fixture();
      final Event prior = changed.kafka.get(0).getFirst();
      changed.kafka.get(0).set(0, new Event(prior.partition(), prior.offset(), prior.key(),
          prior.eventId(), prior.hash(), prior.input() + 5));
      final var inbox = changed.pg.get(0).getFirst();
      changed.pg.get(0).set(0, new KubernetesUnifiedSourceCompletenessOracle.PgRow(
          inbox.partition(), inbox.offset(), inbox.eventIdHex(), inbox.payloadSha256(),
          inbox.sourceInputOffset() + 5, inbox.generationId()));
      changed.refreshCheckpoints();
      final JsonNode second = JSON.valueToTree(oracle(changed).verify());
      assertEquals(first.at("/partitions/0/prefixSha256"),
          second.at("/partitions/0/prefixSha256"));
      assertNotEquals(provenance,
          second.at("/partitions/0/sourceProvenanceSha256").asText(),
          "Identical event IDs and payloads must not conceal changed source input positions");
    }

    @Test
    void reconcilesAllFivePartitionsAndAllowsRepeatedPhysicalEventId() throws Exception {
      final var source = fixture();
      final var first = source.kafka.get(0).getFirst();
      source.kafka.get(0).set(1,
          new Event(0, 1, first.eventId(), first.eventId(), first.hash(), first.input()));
      source.pg.get(0).set(1,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 1, first.eventId(),
              first.hash(), first.input(), GENERATION));
      source.refreshCheckpoints();

      final var proof = oracle(source).verify();
      assertEquals(5, proof.partitions().size());
      assertEquals(2L, proof.partitions().getFirst().endOffset());
      assertEquals(0L, proof.partitions().get(4).endOffset());
      assertEquals(3, source.emptyPartitionPages);
      assertEquals(1, source.checkpointWaits);
    }

    @Test
    void rejectsMissingDurablePhysicalRow() {
      final var source = fixture();
      source.pg.get(0).removeFirst();
      reject(source);
    }

    @Test
    void rejectsExtraInboxRowBeyondCheckpoint() {
      final var source = fixture();
      source.pg.get(0).add(pgRow(0, 2, 9));
      reject(source);
    }

    @Test
    void rejectsExtraInboxRowInHiddenTailBeforeFrozenEnd() {
      final var source = sparseFixture();
      source.pg.get(0).add(pgRow(0, 5, 9));
      reject(source);
    }

    @Test
    void nullInboxTailPageDoesNotClaimExtraSourceRows() {
      final var source = fixture();
      final var postgres = new KubernetesUnifiedSourceCompletenessOracle.PgReader() {
        @Override
        public void awaitCheckpoints(long[] ends) {
          source.awaitCheckpoints(ends);
        }

        @Override
        public KubernetesUnifiedSourceCompletenessOracle.PgState state(int partition) {
          return source.state(partition);
        }

        @Override
        public List<KubernetesUnifiedSourceCompletenessOracle.PgRow> page(
            int partition, long start, int limit) {
          return partition == 0 && start == source.pg.get(0).size()
              ? null : source.page(partition, start, limit);
        }
      };

      final var problem = assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(source, source, postgres).verify());
      assertEquals("Unified physical source audit: PostgreSQL inbox scan after the last visible "
          + "source record did not return an empty page", problem.getMessage());
    }

    @Test
    void rejectsWrongEventId() {
      final var source = fixture();
      final var original = source.pg.get(0).getFirst();
      source.pg.get(0).set(0,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 0, hex(55),
              original.payloadSha256(), original.sourceInputOffset(), GENERATION));
      reject(source);
    }

    @Test
    void rejectsWrongPayloadHash() {
      final var source = fixture();
      final var original = source.pg.get(0).getFirst();
      source.pg.get(0).set(0,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 0, original.eventIdHex(),
              hex(99), original.sourceInputOffset(), GENERATION));
      reject(source);
    }

    @Test
    void rejectsWrongSourceInputOffset() {
      final var source = fixture();
      final var original = source.pg.get(0).getFirst();
      source.pg.get(0).set(0,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 0, original.eventIdHex(),
              original.payloadSha256(), original.sourceInputOffset() + 1, GENERATION));
      reject(source);
    }

    @Test
    void rejectsWrongInboxGeneration() {
      final var source = fixture();
      final var original = source.pg.get(0).getFirst();
      source.pg.get(0).set(0,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 0, original.eventIdHex(),
              original.payloadSha256(), original.sourceInputOffset(), OTHER_GENERATION));
      reject(source);
    }

    @Test
    void rejectsWrongInboxOffset() {
      final var source = fixture();
      final var original = source.pg.get(0).getFirst();
      source.pg.get(0).set(0,
          new KubernetesUnifiedSourceCompletenessOracle.PgRow(0, 2, original.eventIdHex(),
              original.payloadSha256(), original.sourceInputOffset(), GENERATION));
      reject(source);
    }
  }

  @Nested
  class CheckpointsAndSourceBoundaries {
    @Test
    void rejectsWrongKafkaTopicWithoutClaimingMissingEndPositions() {
      final var source = fixture();
      final KubernetesUnifiedSourceCompletenessOracle.KafkaPositionsReader wrongTopic = () -> {
        final var response = source.read();
        ((ObjectNode) response.path("matchingEvents")).put("topic", "different.events");
        return response;
      };

      final var problem = assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(
              wrongTopic, source, source).verify());
      assertEquals("Unified physical source audit: Kafka end-position response must describe "
          + "matching.events", problem.getMessage());
    }

    @Test
    void rejectsNonArrayKafkaRecordsWithAnArrayRequirement() {
      final var source = fixture();
      final KubernetesUnifiedSourceCompletenessOracle.KafkaPageReader malformedPage =
          (partition, start, end, limit) -> {
            final var page = source.read(partition, start, end, limit);
            ((ObjectNode) page).put("records", "not-an-array");
            return page;
          };

      final var problem = assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(
              source, malformedPage, source).verify());
      assertEquals("Unified physical source audit: Kafka page records must be an array with "
          + "no more than 64 entries", problem.getMessage());
    }

    @Test
    void rejectsNegativeKafkaEndWithoutClaimingMissingPositions() {
      final var source = fixture();
      final KubernetesUnifiedSourceCompletenessOracle.KafkaPositionsReader negativeEnd = () -> {
        final var response = source.read();
        ((ObjectNode) response.at("/matchingEvents/partitions/0")).put("offset", -1);
        return response;
      };

      final var problem = assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(
              negativeEnd, source, source).verify());
      assertEquals("Unified physical source audit: matching.events source partitions must be "
          + "ordered and end offsets must be nonnegative", problem.getMessage());
    }

    @Test
    void rejectsExtraRowOnEmptyPartitionWithNoProgress() {
      final var source = fixture();
      source.pg.get(4).add(pgRow(4, 0, 9));
      reject(source);
    }

    @Test
    void rejectsMissingCheckpointWithStrandedInbox() {
      final var source = fixture();
      source.kafka.get(0).clear();
      source.states[0] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, null, null, null, null);
      reject(source);
    }

    @Test
    void rejectsCorruptZeroOffsetCheckpointProvenance() {
      final var source = fixture();
      source.states[4] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, GENERATION, 0L, hex(0), hex(33));
      reject(source);
    }

    @Test
    void rejectsIncorrectCheckpointAndPrefix() {
      final var source = fixture();
      final var before = source.states[0];
      source.states[0] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, GENERATION, 1L, before.prefixSha256(), before.sourceProvenanceSha256());
      reject(source);
      source.states[0] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, GENERATION, 2L, hex(0), before.sourceProvenanceSha256());
      reject(source);
    }

    @Test
    void rejectsCommittedProvenanceDifferentFromRecomputedKafkaSource() {
      final var source = fixture();
      final var prior = source.states[0];
      source.states[0] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, GENERATION, prior.expectedNext(), prior.prefixSha256(), hex(42));
      reject(source);
    }

    @Test
    void rejectsProgressGenerationDifferentFromActiveGeneration() {
      final var source = fixture();
      final var prior = source.states[0];
      source.states[0] = new KubernetesUnifiedSourceCompletenessOracle.PgState(
          GENERATION, OTHER_GENERATION, prior.expectedNext(), prior.prefixSha256(),
          prior.sourceProvenanceSha256());
      reject(source);
    }

    @Test
    void readsMoreThanOneBoundedSparsePageWithoutDroppingSourceEvents() throws Exception {
      final var source = new Fixture();
      for (int offset = 0; offset < 70; offset++) {
        source.add(0, 2L * offset + 2L, offset + 1);
      }
      source.frozenEnds[0] = 142L;
      source.refreshCheckpoints();
      final var proof = oracle(source).verify().partitions().getFirst();
      assertEquals(142L, proof.endOffset());
      assertEquals(141L, proof.lastVisibleNext());
      assertEquals(64, source.maximumPageSize);
    }

    @Test
    void rejectsShortVisiblePageWithoutProofOfFrozenScanEnd() {
      final var source = sparseFixture();
      final KubernetesUnifiedSourceCompletenessOracle.KafkaPageReader incomplete =
          (partition, start, end, limit) -> {
            final var page = source.read(partition, start, end, limit);
            if (partition == 0) {
              ((ObjectNode) page).put("nextOffset", 5L);
            }
            return page;
          };
      assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(source, incomplete, source).verify());
    }

    @Test
    void rejectsChangedKafkaEndAfterPhysicalAudit() {
      final var source = fixture();
      source.driftAfterFirstRead = true;
      reject(source);
    }

    @Test
    void rejectsMissingOrZeroTopicIdentity() {
      final var source = fixture();
      for (String topicId : List.of("", "AAAAAAAAAAAAAAAAAAAAAA", "invalid")) {
        final KubernetesUnifiedSourceCompletenessOracle.KafkaPositionsReader positions =
            () -> ((ObjectNode) source.read()).put("matchingEventsTopicId", topicId);
        assertThrows(IllegalStateException.class,
            () -> new KubernetesUnifiedSourceCompletenessOracle(positions, source, source)
                .verify());
      }
    }

    @Test
    void rejectsChangedTopicIdentityEvenWhenPhysicalEndsAreIdentical() {
      final var source = fixture();
      final KubernetesUnifiedSourceCompletenessOracle.KafkaPositionsReader positions = () -> {
        final var response = (ObjectNode) source.read();
        if (source.positionReads > 1) {
          response.put("matchingEventsTopicId", "AAAAAAAAAAAAAAAAAAAAAg");
        }
        return response;
      };
      assertThrows(IllegalStateException.class,
          () -> new KubernetesUnifiedSourceCompletenessOracle(positions, source, source)
              .verify());
    }

    @Test
    void capturesStandaloneVisibleBoundaryIncludingAllHiddenAndEmptyPartitions() throws Exception {
      final var source = sparseFixture();
      final var boundary = KubernetesUnifiedSourceCompletenessOracle
          .visibleBoundary(source, source);
      assertEquals(TOPIC_ID, boundary.topicId());
      assertEquals(java.util.Map.of(0, 6L, 1, 2L, 2, 1L, 3, 0L, 4, 0L), boundary.ends());
      assertEquals(java.util.Map.of(0, 5L, 1, 0L, 2, 1L, 3, 0L, 4, 0L), boundary.nexts());
      assertEquals(2, source.emptyPartitionPages);
      assertEquals(0, source.checkpointWaits);
      boundary.requireUnchanged(source.read());
      source.frozenEnds[1]++;
      assertThrows(IllegalStateException.class, () -> boundary.requireUnchanged(source.read()));
    }

    @Test
    void rejectsMismatchedRawKafkaKeyAndSourceGap() {
      final var source = fixture();
      final var old = source.kafka.get(0).getFirst();
      source.kafka.get(0).set(0,
          new Event(0, 0, hex(75), old.eventId(), old.hash(), old.input()));
      reject(source);
      source.kafka.get(0).set(0,
          new Event(0, 7, old.eventId(), old.eventId(), old.hash(), old.input()));
      reject(source);
    }
  }

  private static void reject(Fixture source) {
    assertThrows(IllegalStateException.class, () -> oracle(source).verify());
  }

  private static KubernetesUnifiedSourceCompletenessOracle oracle(Fixture source) {
    return new KubernetesUnifiedSourceCompletenessOracle(source, source, source);
  }

  private static Fixture fixture() {
    final var source = new Fixture();
    source.add(0, 0, 1);
    source.add(0, 1, 2);
    source.add(1, 0, 3);
    source.refreshCheckpoints();
    return source;
  }

  private static Fixture sparseFixture() {
    final var source = new Fixture();
    source.add(0, 2, 1);
    source.add(0, 4, 2);
    source.add(2, 0, 3);
    source.frozenEnds[0] = 6L;
    source.frozenEnds[1] = 2L;
    source.refreshCheckpoints();
    return source;
  }

  private static KubernetesUnifiedSourceCompletenessOracle.PgRow pgRow(
      int partition, long offset, int seed) {
    return new KubernetesUnifiedSourceCompletenessOracle.PgRow(
        partition, offset, hex(seed), hex(seed + 100), seed + 1000L, GENERATION);
  }

  private static String hex(int value) {
    return "%064x".formatted(value);
  }

  private static byte[] sha(byte[] previous, Event event) {
    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(previous);
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(event.offset()).array());
      digest.update(HEX.parseHex(event.eventId()));
      digest.update(HEX.parseHex(event.hash()));
      return digest.digest();
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException(unavailable);
    }
  }

  private static byte[] sourceSha(byte[] previous, Event event) {
    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(previous);
      digest.update(ByteBuffer.allocate(Long.BYTES).putLong(event.offset()).array());
      digest.update(HEX.parseHex(event.eventId()));
      digest.update(HEX.parseHex(event.hash()));
      for (int shift = 56; shift >= 0; shift -= 8) {
        digest.update((byte) (event.input() >>> shift));
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException(unavailable);
    }
  }

  private record Event(int partition, long offset, String key, String eventId,
      String hash, long input) {}

  private static final class Fixture implements
      KubernetesUnifiedSourceCompletenessOracle.KafkaPositionsReader,
      KubernetesUnifiedSourceCompletenessOracle.KafkaPageReader,
      KubernetesUnifiedSourceCompletenessOracle.PgReader {
    private final List<List<Event>> kafka = new ArrayList<>();
    private final List<List<KubernetesUnifiedSourceCompletenessOracle.PgRow>> pg =
        new ArrayList<>();
    private final KubernetesUnifiedSourceCompletenessOracle.PgState[] states =
        new KubernetesUnifiedSourceCompletenessOracle.PgState[5];
    private final long[] frozenEnds = new long[5];
    private List<Long> waitedCheckpointOffsets = List.of();
    private boolean driftAfterFirstRead;
    private int positionReads;
    private int emptyPartitionPages;
    private int maximumPageSize;
    private int checkpointWaits;

    private Fixture() {
      for (int partition = 0; partition < 5; partition++) {
        kafka.add(new ArrayList<>());
        pg.add(new ArrayList<>());
      }
    }

    private void add(int partition, long offset, int seed) {
      kafka.get(partition).add(new Event(partition, offset,
          hex(seed), hex(seed), hex(seed + 100), seed + 1000L));
      pg.get(partition).add(pgRow(partition, offset, seed));
      frozenEnds[partition] = Math.max(frozenEnds[partition], offset + 1L);
    }

    private void refreshCheckpoints() {
      for (int partition = 0; partition < 5; partition++) {
        final var records = kafka.get(partition);
        byte[] prefix = new byte[32];
        byte[] provenance = new byte[32];
        for (Event event : records) {
          prefix = sha(prefix, event);
          provenance = sourceSha(provenance, event);
        }
        states[partition] = records.isEmpty()
            ? new KubernetesUnifiedSourceCompletenessOracle.PgState(
                GENERATION, GENERATION, 0L, hex(0), hex(0))
            : new KubernetesUnifiedSourceCompletenessOracle.PgState(
                GENERATION, GENERATION, records.getLast().offset() + 1L, HEX.formatHex(prefix),
                HEX.formatHex(provenance));
      }
    }

    @Override
    public void awaitCheckpoints(long[] ends) {
      checkpointWaits++;
      assertEquals(5, ends.length);
      waitedCheckpointOffsets = java.util.Arrays.stream(ends).boxed().toList();
    }

    @Override
    public JsonNode read() {
      final ArrayNode partitions = JSON.createArrayNode();
      for (int partition = 0; partition < 5; partition++) {
        final long count = frozenEnds[partition]
            + (driftAfterFirstRead && positionReads > 0 && partition == 0 ? 1L : 0L);
        partitions.addObject().put("partition", partition).put("offset", count);
      }
      positionReads++;
      final ObjectNode topic = JSON.createObjectNode();
      topic.put("topic", "matching.events").set("partitions", partitions);
      return JSON.createObjectNode().put("matchingEventsTopicId", TOPIC_ID)
          .set("matchingEvents", topic);
    }

    @Override
    public JsonNode read(int partition, long start, long end, int limit) {
      maximumPageSize = Math.max(maximumPageSize, limit);
      final ArrayNode records = JSON.createArrayNode();
      long next = end;
      for (Event event : kafka.get(partition)) {
        if (event.offset() < start || event.offset() >= end) {
          continue;
        }
        records.addObject().put("partition", event.partition())
            .put("offset", event.offset()).put("recordKeyHex", event.key())
            .put("eventIdHex", event.eventId()).put("payloadSha256", event.hash())
            .put("sourceInputOffset", event.input());
        if (records.size() == limit) {
          next = event.offset() + 1L;
          break;
        }
      }
      if (start == end) {
        emptyPartitionPages++;
      }
      return JSON.createObjectNode().put("topic", "matching.events")
          .put("partition", partition).put("startOffset", start)
          .put("endOffset", end).put("nextOffset", next).set("records", records);
    }

    @Override
    public KubernetesUnifiedSourceCompletenessOracle.PgState state(int partition) {
      return states[partition];
    }

    @Override
    public List<KubernetesUnifiedSourceCompletenessOracle.PgRow> page(
        int partition, long start, int limit) {
      return pg.get(partition).stream().filter(row -> row.offset() >= start)
          .sorted(Comparator.comparingLong(
              KubernetesUnifiedSourceCompletenessOracle.PgRow::offset))
          .limit(limit).toList();
    }
  }
}
