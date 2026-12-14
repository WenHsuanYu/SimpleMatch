package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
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
    void awaitCheckpoints(long[] expectedNexts) throws Exception;

    PgState state(int partition) throws Exception;

    List<PgRow> page(int partition, long start, int limit) throws Exception;
  }

  record PgState(String activeGenerationId, String progressGenerationId, Long expectedNext,
      String prefixSha256, String sourceProvenanceSha256) {}

  record PgRow(int partition, long offset, String eventIdHex, String payloadSha256,
      long sourceInputOffset, String generationId) {}

  record PartitionProof(int partition, long endOffset, long lastVisibleNext, String generationId,
      String prefixSha256, String sourceProvenanceSha256) {}

  record Proof(List<PartitionProof> partitions) {
    Proof {
      partitions = List.copyOf(partitions);
    }
  }

  /** Independent frozen Kafka LSO and the next position after each last visible record. */
  record VisibleBoundary(String topicId, Map<Integer, Long> ends, Map<Integer, Long> nexts) {
    VisibleBoundary {
      ends = Map.copyOf(ends);
      nexts = Map.copyOf(nexts);
    }

    void requireUnchanged(JsonNode observation) {
      final var current = FrozenSource.capture(observation);
      if (!topicId.equals(current.topicId()) || !ends.equals(current.offsetMap())) {
        throw invalid("matching.events topic instance or source end changed during frozen audit");
      }
    }
  }

  /** Derives a checkpoint boundary without trusting a projection or Kafka group offset. */
  static VisibleBoundary visibleBoundary(KafkaPositionsReader positions, KafkaPageReader pages)
      throws Exception {
    final var frozen = FrozenSource.capture(positions.read());
    final Map<Integer, Long> nexts = new HashMap<>();
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final long end = frozen.ends().get(partition);
      if (end == 0L) {
        // Even an empty partition must prove that its retained beginning is zero.
        PartitionAudit.readPage(pages, partition, 0L, 0L);
      }
      nexts.put(partition, PartitionAudit.expectedNext(pages, partition, end));
    }
    final var boundary = new VisibleBoundary(frozen.topicId(), frozen.offsetMap(), nexts);
    boundary.requireUnchanged(positions.read());
    return boundary;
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
    final var partitionAudit = new PartitionAudit(pages, postgres);
    final long[] expectedNexts = new long[PARTITIONS];
    for (int partition = 0; partition < PARTITIONS; partition++) {
      expectedNexts[partition] = PartitionAudit.expectedNext(pages, partition, ends[partition]);
    }
    // A source ACK can precede the optional projection's PG catch-up after a fault.
    // Wait for the last visible record, not hidden positions up to the frozen LSO.
    postgres.awaitCheckpoints(expectedNexts.clone());
    final List<PgState> states = Checkpoints.capture(postgres, expectedNexts);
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

    private static long expectedNext(KafkaPageReader pages, int partition, long end)
        throws Exception {
      long scanned = 0L;
      long lastVisibleNext = 0L;
      while (scanned < end) {
        final SourcePage page = readPage(pages, partition, scanned, end);
        lastVisibleNext = page.lastVisibleNext(lastVisibleNext);
        scanned = page.next();
      }
      return lastVisibleNext;
    }

    private static SourcePage readPage(KafkaPageReader pages, int partition, long start, long end)
        throws Exception {
      return SourcePage.parse(pages.read(partition, start, end, PAGE_SIZE), partition, start, end);
    }

    private PartitionProof verify(int partition, long end, PgState state) throws Exception {
      long next = 0L;
      long lastVisibleNext = 0L;
      final var digests = new SourceDigests();
      // Even an empty partition must prove that its retained beginning is zero.
      do {
        final SourcePage page = readPage(pages, partition, next, end);
        reconcile(page, state.activeGenerationId(), digests);
        lastVisibleNext = page.lastVisibleNext(lastVisibleNext);
        next = page.next();
      } while (next < end);
      if (lastVisibleNext != state.expectedNext()) {
        throw invalid("Kafka visible checkpoint differs from the frozen source scan");
      }
      requireNoExtraRows(partition, lastVisibleNext);
      final String calculated = HEX.formatHex(digests.eventPrefix);
      if (!calculated.equals(state.prefixSha256())) {
        throw invalid("PostgreSQL source prefix differs from independently hashed Kafka bytes");
      }
      if (!HEX.formatHex(digests.sourceProvenance).equals(state.sourceProvenanceSha256())) {
        throw invalid("PostgreSQL source provenance differs from independently hashed Kafka bytes");
      }
      return new PartitionProof(partition, end, lastVisibleNext, state.activeGenerationId(),
          calculated,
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
        final PhysicalEvent event = page.records().get(index);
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
        eventPrefix = prefixDigest(eventPrefix, id, payloadHash, event.offset()).digest();
        final MessageDigest provenance =
            prefixDigest(sourceProvenance, id, payloadHash, event.offset());
        provenance.update(
            ByteBuffer.allocate(Long.BYTES).putLong(event.sourceInputOffset()).array());
        sourceProvenance = provenance.digest();
      }
    }

    private void requireNoExtraRows(int partition, long lastVisibleNext) throws Exception {
      final List<PgRow> extra = postgres.page(partition, lastVisibleNext, 1);
      if (extra == null || !extra.isEmpty()) {
        throw invalid("PostgreSQL inbox scan after the last visible source record "
            + "did not return an empty page");
      }
    }
  }

  /** Validates physical page boundaries before any corresponding PG row is read. */
  private record SourcePage(List<PhysicalEvent> records, int partition, long start, long next) {
    static SourcePage parse(JsonNode page, int partition, long start, long end) {
      Objects.requireNonNull(page, "Kafka physical source page");
      requireHeader(page, partition, start, end);
      final JsonNode records = page.required("records");
      if (!records.isArray() || records.size() > PAGE_SIZE) {
        throw invalid("Kafka page records must be an array with no more than 64 entries");
      }
      final long next = JsonFields.number(page, "nextOffset");
      final List<PhysicalEvent> visible = new ArrayList<>(records.size());
      long minimumOffset = start;
      for (JsonNode record : records) {
        final PhysicalEvent event = PhysicalEvent.parse(record, partition, minimumOffset, next);
        visible.add(event);
        minimumOffset = Math.addExact(event.offset(), 1L);
      }
      requireProgress(start, end, next, visible.size(), minimumOffset);
      return new SourcePage(List.copyOf(visible), partition, start, next);
    }

    private static void requireHeader(JsonNode page, int partition, long start, long end) {
      if (!TOPIC.equals(JsonFields.text(page, "topic"))
          || JsonFields.number(page, "partition") != partition
          || JsonFields.number(page, "startOffset") != start
          || JsonFields.number(page, "endOffset") != end) {
        throw invalid("Kafka physical page does not match its frozen request");
      }
    }

    private static void requireProgress(long start, long end, long next, int count,
        long lastVisibleNext) {
      if (next < start || next > end || (start < end && next == start)
          || (count < PAGE_SIZE && next != end)
          || (count == PAGE_SIZE && next != lastVisibleNext)) {
        throw invalid("Kafka visible page has invalid scan progress");
      }
    }

    int size() {
      return records.size();
    }

    long lastVisibleNext(long previous) {
      return records.isEmpty() ? previous : Math.addExact(records.getLast().offset(), 1L);
    }
  }

  /** Compares real Kafka wire identity with one exact physical PG inbox position. */
  private record PhysicalEvent(int partition, long offset, String eventIdHex,
      String payloadSha256, long sourceInputOffset) {
    static PhysicalEvent parse(JsonNode record, int partition, long minimumOffset, long next) {
      final long offset = JsonFields.number(record, "offset");
      final String eventId = JsonFields.text(record, "eventIdHex");
      final String key = JsonFields.text(record, "recordKeyHex");
      final String hash = JsonFields.text(record, "payloadSha256");
      final long input = JsonFields.number(record, "sourceInputOffset");
      JsonFields.digest(eventId);
      JsonFields.digest(key);
      JsonFields.digest(hash);
      if (JsonFields.number(record, "partition") != partition
          || offset < minimumOffset || offset >= next || input < 0
          || !key.equals(eventId)) {
        throw invalid("Kafka source has an invalid physical key, partition, or offset");
      }
      return new PhysicalEvent(partition, offset, eventId, hash, input);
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

    static List<PgState> capture(PgReader postgres, long[] expectedNexts) throws Exception {
      final List<PgState> states = new ArrayList<>(PARTITIONS);
      for (int partition = 0; partition < PARTITIONS; partition++) {
        final PgState state = Objects.requireNonNull(postgres.state(partition));
        requireState(expectedNexts[partition], state);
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

    private static void requireState(long expectedNext, PgState state) {
      if (state.activeGenerationId() == null
          || !state.activeGenerationId().equals(state.progressGenerationId())
          || state.expectedNext() == null || state.expectedNext() != expectedNext) {
        throw invalid(
            "PostgreSQL checkpoint or active generation differs from visible Kafka history");
      }
      JsonFields.digest(state.prefixSha256());
      JsonFields.digest(state.sourceProvenanceSha256());
    }
  }

  /** Only the initial five broker ends are authoritative for a complete audit. */
  private record FrozenSource(JsonNode topic, String topicId, List<Long> ends) {
    private FrozenSource {
      topic = Objects.requireNonNull(topic).deepCopy();
      ends = List.copyOf(ends);
    }

    static FrozenSource capture(JsonNode result) {
      final JsonNode topic = eventPositions(result);
      return new FrozenSource(topic, sourceTopicId(result), sourceEnds(topic));
    }

    void requireUnchanged(JsonNode current) {
      if (!topic.equals(eventPositions(current)) || !topicId.equals(sourceTopicId(current))) {
        throw invalid("matching.events source end changed during frozen audit");
      }
    }

    Map<Integer, Long> offsetMap() {
      final Map<Integer, Long> offsets = new HashMap<>();
      for (int partition = 0; partition < PARTITIONS; partition++) {
        offsets.put(partition, ends.get(partition));
      }
      return Map.copyOf(offsets);
    }

    private static String sourceTopicId(JsonNode result) {
      final String id = JsonFields.text(result, "matchingEventsTopicId");
      if (!id.matches("[A-Za-z0-9_-]{21}[AQgw]") || "AAAAAAAAAAAAAAAAAAAAAA".equals(id)) {
        throw invalid("matching.events must have a nonzero canonical Kafka topic ID");
      }
      return id;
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

  /** Binds each digest to the actual physical record position, in canonical big-endian form. */
  private static MessageDigest prefixDigest(
      byte[] previous, byte[] id, byte[] payloadHash, long offset) {
    final MessageDigest sha = sha256();
    sha.update(previous);
    sha.update(ByteBuffer.allocate(Long.BYTES).putLong(offset).array());
    sha.update(id);
    sha.update(payloadHash);
    return sha;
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
              (0, :'next0'::bigint), (1, :'next1'::bigint), (2, :'next2'::bigint),
              (3, :'next3'::bigint), (4, :'next4'::bigint)
            ) AS expected(partition_id, last_visible_next)
          LEFT JOIN unified_market_data.unified_partition_progress p
            ON p.partition_id = expected.partition_id
          WHERE p.expected_next_offset IS DISTINCT FROM expected.last_visible_next
        ))::text;
        """;
    private static final String STATE =
        """
        SELECT json_build_object(
          'activeGenerationId', (SELECT generation_id::text
            FROM unified_market_data.unified_generation WHERE singleton = TRUE),
          'progressGenerationId', (SELECT generation_id::text
            FROM unified_market_data.unified_partition_progress
            WHERE partition_id = :'partition'::integer),
          'expectedNext', (SELECT expected_next_offset
            FROM unified_market_data.unified_partition_progress
            WHERE partition_id = :'partition'::integer),
          'prefixSha256', (SELECT encode(prefix_sha256, 'hex')
            FROM unified_market_data.unified_partition_progress
            WHERE partition_id = :'partition'::integer),
          'sourceProvenanceSha256', (SELECT encode(source_provenance_sha256, 'hex')
            FROM unified_market_data.unified_partition_progress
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
          FROM unified_market_data.unified_source_inbox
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
    public void awaitCheckpoints(long[] expectedNexts) throws Exception {
      if (expectedNexts.length != PARTITIONS) {
        throw invalid("frozen Kafka topology is incomplete");
      }
      postgres.await(CHECKPOINTS,
          Map.of("next0", Long.toString(expectedNexts[0]), "next1", Long.toString(expectedNexts[1]),
              "next2", Long.toString(expectedNexts[2]), "next3", Long.toString(expectedNexts[3]),
              "next4", Long.toString(expectedNexts[4])),
          value -> value.path("ready").asBoolean(false), Duration.ofSeconds(60));
    }

    @Override
    public PgState state(int partition) throws Exception {
      final JsonNode value = json.readTree(postgres.execute(STATE,
          Map.of("partition", Integer.toString(partition))));
      return new PgState(nullableText(value, "activeGenerationId"),
          nullableText(value, "progressGenerationId"), nullableLong(value, "expectedNext"),
          nullableText(value, "prefixSha256"), nullableText(value, "sourceProvenanceSha256"));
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
