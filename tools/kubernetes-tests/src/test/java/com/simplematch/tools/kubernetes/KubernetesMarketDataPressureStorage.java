package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Scanner;

/** Samples a run-owned PostgreSQL incarnation; never substitutes estimated resource requests. */
final class KubernetesMarketDataPressureStorage {
  private static final String OBSERVATION =
      """
      SELECT json_build_object(
        'dataDirectory', current_setting('data_directory'),
        'segmentBytes', pg_size_bytes(current_setting('wal_segment_size')),
        'blockBytes', current_setting('block_size')::bigint,
        'walPositionBytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint,
        'walFileBytes', (SELECT COALESCE(sum(size), 0)::bigint FROM pg_ls_waldir()
          WHERE name ~ '^[0-9A-F]{24}$'),
        'segments', (SELECT COALESCE(json_agg(name ORDER BY name), '[]'::json)
          FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'),
        'outboxRows', (SELECT count(*) FROM market_data_projection.market_data_events_outbox),
        'outboxBytes', pg_total_relation_size('market_data_projection.market_data_events_outbox'),
        'slots', (SELECT COALESCE(json_agg(json_build_object(
          'name', slot_name, 'active', active, 'restartLsn', restart_lsn::text,
          'confirmedFlushLsn', confirmed_flush_lsn::text,
          'restartLagBytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), restart_lsn)::bigint,
          'confirmedLagBytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), confirmed_flush_lsn)::bigint,
          'walStatus', wal_status, 'invalidationReason', invalidation_reason)
          ORDER BY slot_name), '[]'::json) FROM pg_replication_slots)
      )::text;
      """;

  private final KubernetesScenarioTarget target;
  private final KubernetesPostgres postgres;
  private final PodIdentity pod;
  private final ObjectMapper mapper = new ObjectMapper();

  KubernetesMarketDataPressureStorage(KubernetesScenarioTarget target, KubernetesPostgres postgres)
      throws Exception {
    this.target = target;
    this.postgres = postgres;
    pod = ownedPod();
  }

  /** Reads actual slot positions, WAL file usage, filesystem allocation and available bytes. */
  KubernetesMarketDataPressureResources.Sample sample() throws Exception {
    requireSamePod();
    final String startedAt = Instant.now().toString();
    final JsonNode facts = mapper.readTree(postgres.execute(OBSERVATION, Map.of()));
    final String directory = facts.required("dataDirectory").asText();
    if (!directory.startsWith("/")) {
      throw new IllegalStateException("PostgreSQL data directory is not absolute");
    }
    final String disk = target.client().run("", "exec", pod.name(), "--", "df", "-B1", directory);
    final String allocated =
        target.client().run("", "exec", pod.name(), "--", "du", "-s", "-B1", directory + "/pg_wal");
    requireSamePod();
    final var storage =
        new KubernetesMarketDataPressureResources.Storage(
            nonnegative(facts, "walPositionBytes"),
            nonnegative(facts, "walFileBytes"),
            numericField(allocated, 0),
            nonnegative(facts, "outboxBytes"),
            numericField(disk.lines().toList().getLast(), 3));
    final List<KubernetesMarketDataPressureResources.SlotFact> slots =
        mapper
            .readerForListOf(KubernetesMarketDataPressureResources.SlotFact.class)
            .readValue(facts.required("slots"));
    final List<String> segments =
        mapper.readerForListOf(String.class).readValue(facts.required("segments"));
    return new KubernetesMarketDataPressureResources.Sample(
        startedAt,
        Instant.now().toString(),
        storage,
        nonnegative(facts, "segmentBytes"),
        nonnegative(facts, "blockBytes"),
        nonnegative(facts, "outboxRows"),
        slots,
        segments);
  }

  private PodIdentity ownedPod() throws Exception {
    final var items =
        target
            .client()
            .read(
                "get",
                "pods",
                "-l",
                "app.kubernetes.io/name=postgres,"
                    + OwnedNamespace.OWNER_LABEL
                    + "="
                    + target.run().runId(),
                "-o",
                "json")
            .required("items");
    if (items.size() != 1) {
      throw new IllegalStateException("Expected one run-owned PostgreSQL Pod");
    }
    final var metadata = items.get(0).required("metadata");
    final String name = metadata.required("name").asText();
    final String uid = metadata.required("uid").asText();
    if (name.isBlank() || uid.isBlank()) {
      throw new IllegalStateException("Incomplete PostgreSQL Pod identity");
    }
    return new PodIdentity(name, uid);
  }

  private void requireSamePod() throws Exception {
    if (!pod.equals(ownedPod())) {
      throw new IllegalStateException("PostgreSQL Pod identity changed during pressure experiment");
    }
  }

  private static long nonnegative(JsonNode parent, String field) {
    final var value = parent.required(field);
    if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
      throw new IllegalStateException("Invalid PostgreSQL measurement: " + field);
    }
    return value.longValue();
  }

  private static long numericField(String line, int field) {
    try (var scanner = new Scanner(line)) {
      for (int i = 0; i < field; i++) {
        scanner.next();
      }
      final long value = scanner.nextLong();
      if (value < 0) {
        throw new IllegalStateException("Negative filesystem measurement");
      }
      return value;
    }
  }

  private record PodIdentity(String name, String uid) {}
}
