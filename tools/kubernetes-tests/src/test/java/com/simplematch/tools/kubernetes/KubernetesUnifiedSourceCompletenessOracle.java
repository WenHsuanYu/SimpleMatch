package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Independently reconciles every frozen Local Kafka source record with the durable PG inbox. */
final class KubernetesUnifiedSourceCompletenessOracle {
  private static final int PARTITIONS = 5;
  private static final int PAGE_SIZE = 64;
  private static final String TOPIC = "matching.events";
  private static final HexFormat HEX = HexFormat.of();

  @FunctionalInterface
  interface KafkaPageReader {
    JsonNode read(int partition, long start, long end, int limit) throws Exception;
  }

  @FunctionalInterface
  interface KafkaPositionsReader {
    JsonNode read() throws Exception;
  }

  interface PgReader {
    void awaitCheckpoints(long[] ends) throws Exception;

    PgState state(int partition) throws Exception;

    List<PgRow> page(int partition, long start, int limit) throws Exception;
  }

  record PgState(String activeGenerationId, String progressGenerationId, Long expectedNext,
      String prefixSha256) {}

  record PgRow(int partition, long offset, String eventIdHex, String payloadSha256,
      long sourceInputOffset, String generationId) {}

  record PartitionProof(int partition, long endOffset, String generationId,
      String prefixSha256, String sourceProvenanceSha256) {}

  record Proof(List<PartitionProof> partitions) {
    Proof {
      partitions = List.copyOf(partitions);
    }
  }

  private final KafkaPositionsReader positions;
  private final KafkaPageReader pages;
  private final PgReader postgres;

  KubernetesUnifiedSourceCompletenessOracle(
      KubernetesMatchingEvents events, KubernetesPostgres postgres) {
    this(events::positions, events::eventPage, new SqlPgReader(postgres));
  }

  KubernetesUnifiedSourceCompletenessOracle(
      KafkaPositionsReader positions, KafkaPageReader pages, PgReader postgres) {
    this.positions = Objects.requireNonNull(positions);
    this.pages = Objects.requireNonNull(pages);
    this.postgres = Objects.requireNonNull(postgres);
  }

  /** Freezes all five broker ends, audits their entire PG physical ledger, then rejects drift. */
  Proof verify() throws Exception {
    final FrozenSource frozen = FrozenSource.capture(positions.read());
    final long[] ends = frozen.ends().stream().mapToLong(Long::longValue).toArray();
    // A source ACK can precede the optional projection's PG catch-up after a fault.
    // Wait once against the original frozen ends. Never widen the source boundary.
    postgres.awaitCheckpoints(ends.clone());
    final List<PgState> states = Checkpoints.capture(postgres, ends);
    final var partitionAudit = new PartitionAudit(pages, postgres);
    final List<PartitionProof> evidence = new ArrayList<>(PARTITIONS);
    for (int partition = 0; partition < PARTITIONS; partition++) {
      evidence.add(partitionAudit.verify(
          partition, ends[partition], states.get(partition)));
    }
    Checkpoints.requireUnchanged(postgres, states);
    frozen.requireUnchanged(positions.read());
    return new Proof(evidence);
  }

  /** Scans one bounded physical partition without retaining its full event history. */
  private static final class PartitionAudit {
    private final KafkaPageReader pages;
    private final PgReader postgres;

    private PartitionAudit(KafkaPageReader pages, PgReader postgres) {
      this.pages = pages;
      this.postgres = postgres;
    }

    private PartitionProof verify(int partition, long end, PgState state) throws Exception {
      long next = 0L;
      final var digests = new SourceDigests();
      // Even an empty partition must prove that its retained beginning is zero.
      do {
        final SourcePage page = SourcePage.parse(
            pages.read(partition, next, end, PAGE_SIZE), partition, next, end);
        reconcile(page, state.activeGenerationId(), digests);
        next = page.next();
      } while (next < end);
      requireNoExtraRows(partition, end);
      final String calculated = HEX.formatHex(digests.eventPrefix);
      if (end > 0 && !calculated.equals(state.prefixSha256())) {
        throw invalid("PostgreSQL source prefix differs from independently hashed Kafka bytes");
      }
      return new PartitionProof(partition, end, state.activeGenerationId(), calculated,
          HEX.formatHex(digests.sourceProvenance));
    }

    private void reconcile(SourcePage page, String generation, SourceDigests digests)
        throws Exception {
      final List<PgRow> durable =
          postgres.page(page.partition(), page.start(), Math.max(1, page.size()));
      if (durable == null || durable.size() != page.size()) {
        throw invalid("PostgreSQL inbox has missing or extra physical source rows");
      }
      for (int index = 0; index < page.size(); index++) {
        final PhysicalEvent event = PhysicalEvent.parse(
            page.record(index), page.partition(), page.start() + index);
        event.requireMatching(durable.get(index), generation);
        digests.advance(event);
      }
    }

    /** Two independent rolling attestations of raw events and their source input positions. */
    private static final class SourceDigests {
      private byte[] eventPrefix = new byte[32];
      private byte[] sourceProvenance = new byte[32];

      private void advance(PhysicalEvent event) {
        final byte[] id = JsonFields.digest(event.eventIdHex());
        final byte[] payloadHash = JsonFields.digest(event.payloadSha256());
        eventPrefix = KubernetesUnifiedSourceCompletenessOracle.advance(eventPrefix,
            id, payloadHash);
        sourceProvenance = advanceWithSourceInputOffset(sourceProvenance, id,
            payloadHash, event.sourceInputOffset());
      }
    }

    private void requireNoExtraRows(int partition, long end) throws Exception {
      final List<PgRow> extra = postgres.page(partition, end, 1);
      if (extra == null || !extra.isEmpty()) {
        throw invalid("PostgreSQL inbox scan after the frozen source end "
            + "did not return an empty page");
      }
    }
  }

  /** Validates physical page boundaries before any corresponding PG row is read. */
  private record SourcePage(JsonNode records, int partition, long start, long next) {
    static SourcePage parse(JsonNode page, int partition, long start, long end) {
      Objects.requireNonNull(page, "Kafka physical source page");
      requireHeader(page, partition, start, end);
      final JsonNode records = page.required("records");
      if (!records.isArray() || records.size() > PAGE_SIZE) {
        throw invalid("Kafka page records must be an array with no more than 64 entries");
      }
      final long next = JsonFields.number(page, "nextOffset");
      requireProgress(start, end, next, records.size());
      return new SourcePage(records, partition, start, next);
    }

    private static void requireHeader(JsonNode page, int partition, long start, long end) {
      if (!TOPIC.equals(JsonFields.text(page, "topic"))
          || JsonFields.number(page, "partition") != partition
          || JsonFields.number(page, "startOffset") != start
          || JsonFields.number(page, "endOffset") != end) {
        throw invalid("Kafka physical page does not match its frozen request");
      }
    }

    private static void requireProgress(long start, long end, long next, int count) {
      if (next != start + count || next > end || (start < end && count == 0)) {
        throw invalid("Kafka page is not contiguous or did not advance");
      }
    }

    int size() {
      return records.size();
    }

    JsonNode record(int index) {
      return records.get(index);
    }
  }

  /** Compares real Kafka wire identity with one exact physical PG inbox position. */
  private record PhysicalEvent(int partition, long offset, String eventIdHex,
      String payloadSha256, long sourceInputOffset) {
    static PhysicalEvent parse(JsonNode record, int partition, long offset) {
      final String eventId = JsonFields.text(record, "eventIdHex");
      final String key = JsonFields.text(record, "recordKeyHex");
      final String hash = JsonFields.text(record, "payloadSha256");
      final long input = JsonFields.number(record, "sourceInputOffset");
      JsonFields.digest(eventId);
      JsonFields.digest(key);
      JsonFields.digest(hash);
      requirePhysicalPosition(record, partition, offset, input, key, eventId);
      return new PhysicalEvent(partition, offset, eventId, hash, input);
    }

    private static void requirePhysicalPosition(JsonNode record, int partition, long offset,
        long input, String key, String eventId) {
      if (JsonFields.number(record, "partition") != partition
          || JsonFields.number(record, "offset") != offset || input < 0
          || !key.equals(eventId)) {
        throw invalid("Kafka source has an invalid physical key, partition, or offset");
      }
    }

    void requireMatching(PgRow row, String generation) {
      requirePgPosition(row);
      if (!eventIdHex.equals(row.eventIdHex())
          || !payloadSha256.equals(row.payloadSha256())
          || sourceInputOffset != row.sourceInputOffset()
          || !Objects.equals(generation, row.generationId())) {
        throw invalid("PostgreSQL physical inbox row differs from exact Kafka source");
      }
    }

    private void requirePgPosition(PgRow row) {
      if (row == null || row.partition() != partition || row.offset() != offset) {
        throw invalid("PostgreSQL physical inbox row differs from exact Kafka source");
      }
    }
  }

  /** Pins the original generation and every PostgreSQL checkpoint for the entire audit. */
  private static final class Checkpoints {
    private Checkpoints() {}

    static List<PgState> capture(PgReader postgres, long[] ends) throws Exception {
      final List<PgState> states = new ArrayList<>(PARTITIONS);
      for (int partition = 0; partition < PARTITIONS; partition++) {
        final PgState state = Objects.requireNonNull(postgres.state(partition));
        requireState(ends[partition], state);
        states.add(state);
      }
      requireSameGeneration(states);
      return List.copyOf(states);
    }

    static void requireUnchanged(PgReader postgres, List<PgState> original) throws Exception {
      for (int partition = 0; partition < PARTITIONS; partition++) {
        if (!original.get(partition).equals(postgres.state(partition))) {
          throw invalid("PostgreSQL checkpoint or generation changed during source audit");
        }
      }
    }

    private static void requireSameGeneration(List<PgState> states) {
      final String generation = states.getFirst().activeGenerationId();
      for (PgState state : states) {
        if (!Objects.equals(generation, state.activeGenerationId())) {
          throw invalid("active PostgreSQL generation changed during checkpoint capture");
        }
      }
    }

    private static void requireState(long end, PgState state) {
      if (end == 0) {
        requireEmptyState(state);
      } else {
        requireCommittedState(end, state);
      }
    }

    private static void requireEmptyState(PgState state) {
      if (state.expectedNext() != null || state.progressGenerationId() != null
          || state.prefixSha256() != null) {
        throw invalid("empty Kafka partition has unexpected PostgreSQL progress");
      }
    }

    private static void requireCommittedState(long end, PgState state) {
      if (state.activeGenerationId() == null
          || !state.activeGenerationId().equals(state.progressGenerationId())
          || state.expectedNext() == null || state.expectedNext() != end) {
        throw invalid("PostgreSQL checkpoint or active generation differs from frozen Kafka end");
      }
      JsonFields.digest(state.prefixSha256());
    }
  }

  /** Only the initial five broker ends are authoritative for a complete audit. */
  private record FrozenSource(JsonNode topic, List<Long> ends) {
    private FrozenSource {
      topic = Objects.requireNonNull(topic).deepCopy();
      ends = List.copyOf(ends);
    }

    static FrozenSource capture(JsonNode result) {
      final JsonNode topic = eventPositions(result);
      return new FrozenSource(topic, sourceEnds(topic));
    }

    void requireUnchanged(JsonNode current) {
      if (!topic.equals(eventPositions(current))) {
        throw invalid("matching.events source end changed during frozen audit");
      }
    }

    private static JsonNode eventPositions(JsonNode result) {
      if (result == null || !TOPIC.equals(result.path("matchingEvents").path("topic").asText())) {
        throw invalid("Kafka end-position response must describe matching.events");
      }
      return result.path("matchingEvents");
    }

    private static List<Long> sourceEnds(JsonNode topic) {
      final JsonNode entries = topic.path("partitions");
      if (!entries.isArray() || entries.size() != PARTITIONS) {
        throw invalid("matching.events must contain exactly five ordered partitions");
      }
      final List<Long> ends = new ArrayList<>(PARTITIONS);
      for (int partition = 0; partition < PARTITIONS; partition++) {
        requirePartitionEntry(entries.get(partition), partition);
        ends.add(JsonFields.number(entries.get(partition), "offset"));
      }
      return List.copyOf(ends);
    }

    private static void requirePartitionEntry(JsonNode entry, int partition) {
      if (JsonFields.number(entry, "partition") != partition
          || JsonFields.number(entry, "offset") < 0) {
        throw invalid("matching.events source partitions must be ordered "
            + "and end offsets must be nonnegative");
      }
    }
  }

  /** Strict JSON input decoding never coerces malformed source fields into defaults. */
  private static final class JsonFields {
    private JsonFields() {}

    static long number(JsonNode node, String field) {
      final JsonNode value = node == null ? null : node.get(field);
      if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
        throw invalid("missing or invalid numeric source field: " + field);
      }
      return value.longValue();
    }

    static String text(JsonNode node, String field) {
      final JsonNode value = node == null ? null : node.get(field);
      if (value == null || !value.isTextual()) {
        throw invalid("missing or invalid source field: " + field);
      }
      return value.textValue();
    }

    static byte[] digest(String value) {
      if (value == null || !value.matches("[0-9a-f]{64}")) {
        throw invalid("source identity or SHA-256 is not an exact lowercase hex digest");
      }
      return HEX.parseHex(value);
    }
  }

  private static byte[] advance(byte[] previous, byte[] id, byte[] payloadHash) {
    final MessageDigest sha = sha256();
    sha.update(previous);
    sha.update(id);
    sha.update(payloadHash);
    return sha.digest();
  }

  /** Includes the original Kafka input offset using the canonical big-endian eight-byte form. */
  private static byte[] advanceWithSourceInputOffset(byte[] previous, byte[] id,
      byte[] payloadHash, long sourceInputOffset) {
    final MessageDigest sha = sha256();
    sha.update(previous);
    sha.update(id);
    sha.update(payloadHash);
    for (int shift = Long.SIZE - Byte.SIZE; shift >= 0; shift -= Byte.SIZE) {
      sha.update((byte) (sourceInputOffset >>> shift));
    }
    return sha.digest();
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static IllegalStateException invalid(String explanation) {
    return new IllegalStateException("Unified physical source audit: " + explanation);
  }

  /** Uses bounded SQL responses from the original run-owned PostgreSQL observer. */
  private static final class SqlPgReader implements PgReader {
    private static final String CHECKPOINTS =
        """
        SELECT json_build_object('ready', NOT EXISTS (
          SELECT 1 FROM (VALUES
              (0, :'end0'::bigint), (1, :'end1'::bigint), (2, :'end2'::bigint),
              (3, :'end3'::bigint), (4, :'end4'::bigint)
            ) AS expected(partition_id, source_end)
          LEFT JOIN market_data_projection.unified_partition_progress p
            ON p.partition_id = expected.partition_id
          WHERE (expected.source_end = 0 AND p.partition_id IS NOT NULL)
             OR (expected.source_end > 0
                 AND p.expected_next_offset IS DISTINCT FROM expected.source_end)
        ))::text;
        """;
    private static final String STATE =
        """
        SELECT json_build_object(
          'activeGenerationId', (SELECT generation_id::text
            FROM market_data_projection.unified_generation WHERE singleton = TRUE),
          'progressGenerationId', (SELECT generation_id::text
            FROM market_data_projection.unified_partition_progress
            WHERE partition_id = :'partition'::integer),
          'expectedNext', (SELECT expected_next_offset
            FROM market_data_projection.unified_partition_progress
            WHERE partition_id = :'partition'::integer),
          'prefixSha256', (SELECT encode(prefix_sha256, 'hex')
            FROM market_data_projection.unified_partition_progress
            WHERE partition_id = :'partition'::integer))::text;
        """;
    private static final String PAGE =
        """
        SELECT COALESCE(json_agg(row_to_json(source) ORDER BY source.offset), '[]'::json)::text
        FROM (SELECT partition_id AS partition, offset_value AS offset,
            encode(event_id, 'hex') AS "eventIdHex",
            encode(payload_sha256, 'hex') AS "payloadSha256",
            source_input_offset AS "sourceInputOffset",
            generation_id::text AS "generationId"
          FROM market_data_projection.unified_source_inbox
          WHERE partition_id = :'partition'::integer
            AND offset_value >= :'start'::bigint
          ORDER BY offset_value LIMIT :'limit'::integer) source;
        """;
    private final KubernetesPostgres postgres;
    private final ObjectMapper json = new ObjectMapper();

    private SqlPgReader(KubernetesPostgres postgres) {
      this.postgres = Objects.requireNonNull(postgres);
    }

    @Override
    public void awaitCheckpoints(long[] ends) throws Exception {
      if (ends.length != PARTITIONS) {
        throw invalid("frozen Kafka topology is incomplete");
      }
      postgres.await(CHECKPOINTS,
          Map.of("end0", Long.toString(ends[0]), "end1", Long.toString(ends[1]),
              "end2", Long.toString(ends[2]), "end3", Long.toString(ends[3]),
              "end4", Long.toString(ends[4])),
          value -> value.path("ready").asBoolean(false), Duration.ofSeconds(60));
    }

    @Override
    public PgState state(int partition) throws Exception {
      final JsonNode value = json.readTree(postgres.execute(STATE,
          Map.of("partition", Integer.toString(partition))));
      return new PgState(nullableText(value, "activeGenerationId"),
          nullableText(value, "progressGenerationId"), nullableLong(value, "expectedNext"),
          nullableText(value, "prefixSha256"));
    }

    @Override
    public List<PgRow> page(int partition, long start, int limit) throws Exception {
      requirePageBoundary(start, limit);
      final JsonNode rows = json.readTree(postgres.execute(PAGE,
          Map.of("partition", Integer.toString(partition), "start", Long.toString(start),
              "limit", Integer.toString(limit))));
      return parseRows(rows, limit);
    }

    private static void requirePageBoundary(long start, int limit) {
      if (limit < 1 || limit > PAGE_SIZE || start < 0) {
        throw invalid("PostgreSQL page boundary is invalid");
      }
    }

    private static List<PgRow> parseRows(JsonNode rows, int limit) {
      if (rows == null || !rows.isArray() || rows.size() > limit) {
        throw invalid("PostgreSQL source page is not bounded");
      }
      final List<PgRow> parsed = new ArrayList<>(rows.size());
      for (JsonNode row : rows) {
        parsed.add(parseRow(row));
      }
      return List.copyOf(parsed);
    }

    private static PgRow parseRow(JsonNode row) {
      return new PgRow(Math.toIntExact(JsonFields.number(row, "partition")),
          JsonFields.number(row, "offset"), JsonFields.text(row, "eventIdHex"),
          JsonFields.text(row, "payloadSha256"),
          JsonFields.number(row, "sourceInputOffset"), JsonFields.text(row, "generationId"));
    }

    private static String nullableText(JsonNode source, String field) {
      final JsonNode value = source == null ? null : source.get(field);
      return value != null && value.isNull() ? null : JsonFields.text(source, field);
    }

    private static Long nullableLong(JsonNode source, String field) {
      final JsonNode value = source == null ? null : source.get(field);
      return value != null && value.isNull() ? null : JsonFields.number(source, field);
    }
  }
}
