package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.matching.MatchingCommand;
import java.sql.Connection;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Establishes and verifies durable trading-session finalization boundaries across Risk, Account,
 * Matching, Trade Ledger, Trading Query, and QuickFIX Gateway (#381).
 *
 * <p>Market Data Service is intentionally excluded here: MDS is non-critical to intraday admission
 * and actual Matching close/critical finalization. This verifier returns the authoritative final
 * committed Matching boundaries for downstream {@code CompletedDayProofService} (#408) and
 * irreversible source retirement (#382).
 */
public final class TradingSessionFinalizationVerifier {
  private static final String MATCHING_GROUP = "matching-partition-consumer";
  private static final Duration KAFKA_TIMEOUT = Duration.ofSeconds(15);
  private static final Duration POLL_INTERVAL = Duration.ofMillis(200);

  private TradingSessionFinalizationVerifier() {}

  /** Approved trading session identity and expected Matching partition topology. */
  public record SessionSpec(LocalDate tradingDay, String tradingSessionId, int partitionCount) {
    /** Validates session identity and supported partition count. */
    public SessionSpec {
      Objects.requireNonNull(tradingDay, "tradingDay");
      if (tradingSessionId == null || tradingSessionId.isBlank()) {
        throw new IllegalArgumentException("tradingSessionId must not be blank");
      }
      MatchingTopologyProfile.fromPartitionCount(partitionCount);
    }
  }

  /** Business Kafka topic names participating in session finalization. */
  public record KafkaTopics(
      String commandsTopic, String eventsTopic, String accountLifecycleTopic) {
    /** Canonical SimpleMatch business topics. */
    public static final KafkaTopics STANDARD =
        new KafkaTopics("matching.commands", "matching.events", "account.lifecycle");

    /** Validates non-blank topic names. */
    public KafkaTopics {
      requireNonBlank(commandsTopic, "commandsTopic");
      requireNonBlank(eventsTopic, "eventsTopic");
      requireNonBlank(accountLifecycleTopic, "accountLifecycleTopic");
    }
  }

  /**
   * Authoritative final read-committed boundary of one Kafka partition, separating exclusive
   * log-end offset from the last visible data record offset (respecting transaction commit markers).
   */
  public record PartitionFinalBoundary(
      int partitionId, long logEndOffset, long lastVisibleDataOffset, String lastEventIdHex) {
    /** Validates partition and offset invariants. */
    public PartitionFinalBoundary {
      if (partitionId < 0 || logEndOffset < 0 || lastVisibleDataOffset < -1L
          || lastVisibleDataOffset >= logEndOffset) {
        throw new IllegalArgumentException("Invalid partition final boundary");
      }
      if (lastVisibleDataOffset >= 0 && (lastEventIdHex == null || lastEventIdHex.isBlank())) {
        throw new IllegalArgumentException(
            "lastEventIdHex is required when a visible data record exists");
      }
    }
  }

  /** Kafka topic IDs captured from the completed trading session. */
  public record TopicIds(
      String commandsTopicId, String eventsTopicId, String accountLifecycleTopicId) {
    /** Validates non-blank topic IDs. */
    public TopicIds {
      requireNonBlank(commandsTopicId, "commandsTopicId");
      requireNonBlank(eventsTopicId, "eventsTopicId");
      requireNonBlank(accountLifecycleTopicId, "accountLifecycleTopicId");
    }
  }

  /** Verified critical finalization boundaries handed off to #408 and #382. */
  public record VerifiedFinalization(
      LocalDate tradingDay,
      String tradingSessionId,
      TopicIds topicIds,
      Map<Integer, PartitionFinalBoundary> matchingEventsBoundaries,
      Map<Integer, PartitionFinalBoundary> accountLifecycleBoundaries) {
    /** Defensively copies partition boundary maps. */
    public VerifiedFinalization {
      Objects.requireNonNull(tradingDay, "tradingDay");
      requireNonBlank(tradingSessionId, "tradingSessionId");
      Objects.requireNonNull(topicIds, "topicIds");
      matchingEventsBoundaries =
          Map.copyOf(Objects.requireNonNull(matchingEventsBoundaries, "matchingEventsBoundaries"));
      accountLifecycleBoundaries = Map.copyOf(
          Objects.requireNonNull(accountLifecycleBoundaries, "accountLifecycleBoundaries"));
    }

    /** Returns the completed session's {@code matching.commands} Kafka topic ID. */
    public String commandsTopicId() {
      return topicIds.commandsTopicId();
    }

    /** Returns the completed session's {@code matching.events} Kafka topic ID. */
    public String eventsTopicId() {
      return topicIds.eventsTopicId();
    }

    /** Returns the completed session's {@code account.lifecycle} Kafka topic ID. */
    public String accountLifecycleTopicId() {
      return topicIds.accountLifecycleTopicId();
    }

    /**
     * Returns the exclusive next data offset per Matching events partition
     * ({@code lastVisibleDataOffset + 1}, or {@code 0} when empty), matching Market Data's
     * {@code market_data_partition_progress.expected_next_offset} (#408) even when Kafka
     * transactional commit markers occupy trailing physical offsets.
     */
    public Map<Integer, Long> finalMatchingNextDataOffsets() {
      final Map<Integer, Long> ends = new LinkedHashMap<>();
      matchingEventsBoundaries.forEach(
          (partition, boundary) -> ends.put(partition, boundary.lastVisibleDataOffset() + 1L));
      return Map.copyOf(ends);
    }

    /** Returns the exclusive final read-committed Kafka log-end offset per Matching partition. */
    public Map<Integer, Long> finalMatchingLogEndOffsets() {
      final Map<Integer, Long> ends = new LinkedHashMap<>();
      matchingEventsBoundaries.forEach(
          (partition, boundary) -> ends.put(partition, boundary.logEndOffset()));
      return Map.copyOf(ends);
    }
  }

  /**
   * Proves that every necessary durable effect of the closed session has converged across Kafka
   * and PostgreSQL, failing closed on any unresolved work, quarantine, or source mismatch.
   */
  public static VerifiedFinalization verify(
      String bootstrapServers, Connection pg, SessionSpec session, KafkaTopics topics)
      throws Exception {
    requireNonBlank(bootstrapServers, "bootstrapServers");
    Objects.requireNonNull(pg, "pg");
    Objects.requireNonNull(session, "session");
    Objects.requireNonNull(topics, "topics");

    final KafkaSnapshot kafka = inspectKafka(bootstrapServers, session, topics);
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    verifyRiskFinalization(db, session, kafka.closeBarrierCommandIds());
    verifyAccountFinalization(db, session, kafka.topicIds().eventsTopicId(),
        kafka.eventsBoundaries());
    verifyTradeLedgerFinalization(db, session, kafka.topicIds().eventsTopicId(),
        kafka.eventsBoundaries());
    verifyQueryFinalization(db, session, kafka);
    verifyGatewayFinalization(db, session, kafka.topicIds().eventsTopicId(),
        kafka.eventsBoundaries());

    return new VerifiedFinalization(
        session.tradingDay(),
        session.tradingSessionId(),
        kafka.topicIds(),
        kafka.eventsBoundaries(),
        kafka.accountBoundaries());
  }

  private record KafkaSnapshot(
      TopicIds topicIds,
      List<UUID> closeBarrierCommandIds,
      Map<Integer, PartitionFinalBoundary> eventsBoundaries,
      Map<Integer, PartitionFinalBoundary> accountBoundaries) {}

  private static KafkaSnapshot inspectKafka(
      String bootstrapServers, SessionSpec session, KafkaTopics topics) throws Exception {
    final Properties adminProps = new Properties();
    adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) KAFKA_TIMEOUT.toMillis());
    adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) KAFKA_TIMEOUT.toMillis());

    try (Admin admin = Admin.create(adminProps);
        KafkaConsumer<byte[], byte[]> reader = readCommittedConsumer(bootstrapServers)) {
      final Map<String, TopicDescription> descriptions =
          admin
              .describeTopics(
                  List.of(
                      topics.commandsTopic(),
                      topics.eventsTopic(),
                      topics.accountLifecycleTopic()))
              .allTopicNames()
              .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      final TopicDescription commandsDesc =
          requireDescription(descriptions, topics.commandsTopic(), session.partitionCount());
      final TopicDescription eventsDesc =
          requireDescription(descriptions, topics.eventsTopic(), session.partitionCount());
      final TopicDescription accountDesc =
          requireAnyPartitions(descriptions, topics.accountLifecycleTopic());

      final TopicIds topicIds =
          new TopicIds(
              requireTopicId(commandsDesc),
              requireTopicId(eventsDesc),
              requireTopicId(accountDesc));

      final List<TopicPartition> commandPartitions = orderedPartitions(commandsDesc);
      final List<TopicPartition> eventPartitions = orderedPartitions(eventsDesc);
      final List<TopicPartition> accountPartitions = orderedPartitions(accountDesc);

      final Map<TopicPartition, Long> commandEnds =
          readCommittedEndOffsets(admin, commandPartitions);
      final List<UUID> closeBarrierCommandIds =
          verifyMatchingCommittedAndCloseBarriers(admin, reader, session, commandEnds);

      final Map<Integer, PartitionFinalBoundary> eventBoundaries =
          scanBoundaries(reader, eventPartitions, readCommittedEndOffsets(admin, eventPartitions),
              true);
      final Map<Integer, PartitionFinalBoundary> accountBoundaries =
          scanBoundaries(reader, accountPartitions,
              readCommittedEndOffsets(admin, accountPartitions), false);

      return new KafkaSnapshot(
          topicIds, closeBarrierCommandIds, eventBoundaries, accountBoundaries);
    }
  }

  private static List<UUID> verifyMatchingCommittedAndCloseBarriers(
      Admin admin,
      KafkaConsumer<byte[], byte[]> reader,
      SessionSpec session,
      Map<TopicPartition, Long> commandEnds) throws Exception {
    final Map<TopicPartition, OffsetAndMetadata> committed =
        admin
            .listConsumerGroupOffsets(
                Map.of(MATCHING_GROUP, new ListConsumerGroupOffsetsSpec()),
                new ListConsumerGroupOffsetsOptions()
                    .requireStable(true)
                    .timeoutMs((int) KAFKA_TIMEOUT.toMillis()))
            .partitionsToOffsetAndMetadata(MATCHING_GROUP)
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

    final List<UUID> closeBarrierIds = new ArrayList<>(commandEnds.size());
    for (var entry : commandEnds.entrySet()) {
      final TopicPartition tp = entry.getKey();
      final long endOffset = entry.getValue();
      if (endOffset <= 0L) {
        throw new IllegalStateException(
            "Finalization failed: " + tp + " has no committed Close Barrier");
      }
      final OffsetAndMetadata offset = committed.get(tp);
      if (offset == null || offset.offset() != endOffset) {
        throw new IllegalStateException(
            "Finalization failed: Matching committed-next "
                + (offset == null ? "missing" : offset.offset())
                + " != commands log-end " + endOffset + " on " + tp);
      }
      final ConsumerRecord<byte[], byte[]> lastRecord = readLastVisibleRecord(reader, tp, endOffset);
      if (lastRecord == null) {
        throw new IllegalStateException(
            "Finalization failed: no visible command record on " + tp);
      }
      final MatchingCommand command = MatchingCommand.parseFrom(lastRecord.value());
      if (!command.hasCloseBarrier()
          || !session.tradingSessionId().equals(command.getHeader().getTradingSessionId())
          || !session.tradingDay().toString()
              .equals(command.getHeader().getArtifactIdentity().getTradingDay())
          || command.getHeader().getPartitionId() != tp.partition()) {
        throw new IllegalStateException(
            "Finalization failed: last command on " + tp + " is not the verified Close Barrier");
      }
      closeBarrierIds.add(UUID.fromString(command.getHeader().getCommandId()));
    }
    return List.copyOf(closeBarrierIds);
  }

  private static Map<Integer, PartitionFinalBoundary> scanBoundaries(
      KafkaConsumer<byte[], byte[]> reader,
      List<TopicPartition> partitions,
      Map<TopicPartition, Long> endOffsets,
      boolean hexKey) {
    final Map<Integer, PartitionFinalBoundary> boundaries = new LinkedHashMap<>();
    for (TopicPartition tp : partitions) {
      final long endOffset = endOffsets.get(tp);
      final ConsumerRecord<byte[], byte[]> last =
          endOffset == 0L ? null : readLastVisibleRecord(reader, tp, endOffset);
      final long lastOffset = last == null ? -1L : last.offset();
      final String lastEventId = last == null ? null : extractRecordKey(last, hexKey);
      boundaries.put(
          tp.partition(),
          new PartitionFinalBoundary(tp.partition(), endOffset, lastOffset, lastEventId));
    }
    return Map.copyOf(boundaries);
  }

  private static String extractRecordKey(ConsumerRecord<byte[], byte[]> record, boolean hexKey) {
    if (record.key() == null || record.key().length == 0) {
      throw new IllegalStateException(
          "Finalization failed: missing Kafka record key on "
              + record.topic() + "-" + record.partition() + "@" + record.offset());
    }
    return hexKey
        ? HexFormat.of().formatHex(record.key())
        : new String(record.key(), java.nio.charset.StandardCharsets.UTF_8);
  }

  private static ConsumerRecord<byte[], byte[]> readLastVisibleRecord(
      KafkaConsumer<byte[], byte[]> reader, TopicPartition tp, long endOffset) {
    reader.assign(List.of(tp));
    final long beginning = reader.beginningOffsets(List.of(tp), KAFKA_TIMEOUT).get(tp);
    if (beginning >= endOffset) {
      return null;
    }
    reader.seek(tp, beginning);
    ConsumerRecord<byte[], byte[]> last = null;
    final long deadlineNanos = System.nanoTime() + KAFKA_TIMEOUT.toNanos();
    while (System.nanoTime() < deadlineNanos) {
      for (ConsumerRecord<byte[], byte[]> record : reader.poll(POLL_INTERVAL).records(tp)) {
        if (record.offset() < endOffset) {
          last = record;
        }
      }
      if (reader.position(tp, KAFKA_TIMEOUT) >= endOffset) {
        return last;
      }
    }
    throw new IllegalStateException("Timed out scanning final visible records on " + tp);
  }

  private static void verifyRiskFinalization(
      JdbcClient db, SessionSpec session, List<UUID> closeBarrierCommandIds) {
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'PENDING'",
        "Risk still has unresolved PENDING admissions");
    final long unobservedOutbox =
        countQuery(
            db,
            """
            SELECT COUNT(*)
            FROM risk_service.outbox o
            LEFT JOIN risk_service.cdc_delivery_observation obs
              ON obs.command_id = o.command_id
            WHERE obs.command_id IS NULL
            """);
    if (unobservedOutbox > 0L) {
      throw new IllegalStateException(
          "Risk still has " + unobservedOutbox + " unobserved outbox record(s)");
    }
    final long observedCloseBarriers =
        db.sql(
                """
                SELECT COUNT(*)
                FROM risk_service.cdc_delivery_observation
                WHERE command_id IN (:ids)
                """)
            .param("ids", closeBarrierCommandIds)
            .query(Long.class)
            .single();
    if (observedCloseBarriers != closeBarrierCommandIds.size()) {
      throw new IllegalStateException(
          "Risk cdc_delivery_observation is missing verified Close Barrier records for "
              + session.tradingSessionId() + " (" + observedCloseBarriers + "/"
              + closeBarrierCommandIds.size() + ")");
    }
  }

  private static void verifyAccountFinalization(
      JdbcClient db,
      SessionSpec session,
      String eventsTopicId,
      Map<Integer, PartitionFinalBoundary> boundaries) {
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM account_service.matching_event_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Account has active quarantined matching events");
    verifyConsumerProgressTable(
        db,
        "account_service.matching_event_consumer_progress",
        eventsTopicId,
        boundaries);
    requireZeroCountForDay(
        db,
        """
        SELECT COUNT(*) FROM account_service.account_reservations
        WHERE trading_day = ? AND status = 'RESERVATION_STATUS_ACCEPTED'
        """,
        session.tradingDay(),
        "Account still has unresolved ACCEPTED reservations for " + session.tradingDay());
    requireZeroCountForDay(
        db,
        """
        SELECT COUNT(*) FROM account_service.account_limits
        WHERE trading_day = ? AND reserved_notional > 0
        """,
        session.tradingDay(),
        "Account still has non-zero reserved notional for " + session.tradingDay());
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM account_service.account_positions "
            + "WHERE reserved_long_qty > 0 OR reserved_short_qty > 0",
        "Account still has non-zero reserved positions");
  }

  private static void verifyTradeLedgerFinalization(
      JdbcClient db,
      SessionSpec session,
      String eventsTopicId,
      Map<Integer, PartitionFinalBoundary> boundaries) {
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM persistence.matching_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Trade Ledger has active quarantined matching events");
    verifyConsumerProgressTable(
        db, "persistence.matching_consumer_progress", eventsTopicId, boundaries);
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM persistence.matching_order_projections "
            + "WHERE status IN ('RESTING', 'PARTIALLY_FILLED')",
        "Trade Ledger still has open resting/partially-filled orders after close for "
            + session.tradingDay());
  }

  private static void verifyQueryFinalization(
      JdbcClient db, SessionSpec session, KafkaSnapshot kafka) {
    verifyQueryMatchingCheckpoints(db, kafka.topicIds().eventsTopicId(), kafka.eventsBoundaries());
    verifyQueryAccountCheckpoints(db, kafka.accountBoundaries());
    requireZeroCount(
        db,
        """
        SELECT COUNT(*)
        FROM account_service.outbox o
        LEFT JOIN query_service.projection_inbox i
          ON i.event_id = o.event_id::text
        WHERE i.event_id IS NULL
        """,
        "Account lifecycle outbox events have not all been projected into Trading Query");
    requireZeroCountForDay(
        db,
        """
        SELECT COUNT(*) FROM query_service.order_read_model
        WHERE trading_day = ? AND state IN ('RESTING', 'PARTIALLY_FILLED')
        """,
        session.tradingDay(),
        "Trading Query still has open orders for " + session.tradingDay());
  }

  private static void verifyGatewayFinalization(
      JdbcClient db,
      SessionSpec session,
      String eventsTopicId,
      Map<Integer, PartitionFinalBoundary> boundaries) {
    requireZeroCount(
        db,
        "SELECT COUNT(*) FROM quickfix_gateway.matching_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Gateway has active quarantined matching events");
    verifyConsumerProgressTable(
        db, "quickfix_gateway.matching_consumer_progress", eventsTopicId, boundaries);
    requireZeroCountForDay(
        db,
        """
        SELECT COUNT(*) FROM quickfix_gateway.fix_command_intents
        WHERE trading_day = ? AND state IN ('UNKNOWN', 'PENDING')
        """,
        session.tradingDay(),
        "Gateway still has unresolved UNKNOWN/PENDING FIX intents for " + session.tradingDay());
  }

  private static void verifyConsumerProgressTable(
      JdbcClient db,
      String tableName,
      String eventsTopicId,
      Map<Integer, PartitionFinalBoundary> boundaries) {
    final Map<Integer, ProgressRow> rows = new LinkedHashMap<>();
    db.sql("SELECT partition_id, last_processed_offset, source_topic_id, last_event_id FROM "
            + tableName)
        .query(rs -> {
          final byte[] rawEventId = rs.getBytes(4);
          rows.put(
              rs.getInt(1),
              new ProgressRow(
                  rs.getLong(2),
                  rs.getString(3),
                  rawEventId == null ? null : HexFormat.of().formatHex(rawEventId)));
        });
    if (rows.size() != boundaries.size()) {
      throw new IllegalStateException(
          tableName + " covers " + rows.size() + " partitions instead of " + boundaries.size());
    }
    for (var entry : boundaries.entrySet()) {
      final int partition = entry.getKey();
      final PartitionFinalBoundary expected = entry.getValue();
      final ProgressRow actual = rows.get(partition);
      if (actual == null || !eventsTopicId.equals(actual.sourceTopicId())) {
        throw new IllegalStateException(
            tableName + " partition " + partition + " is not pinned to " + eventsTopicId);
      }
      if (actual.lastProcessedOffset() != expected.lastVisibleDataOffset()) {
        throw new IllegalStateException(
            tableName + " partition " + partition + " last_processed_offset "
                + actual.lastProcessedOffset() + " != final visible data offset "
                + expected.lastVisibleDataOffset());
      }
      if (expected.lastVisibleDataOffset() >= 0
          && !Objects.equals(expected.lastEventIdHex(), actual.lastEventIdHex())) {
        throw new IllegalStateException(
            tableName + " partition " + partition + " last_event_id disagrees with Kafka boundary");
      }
    }
  }

  private static void verifyQueryMatchingCheckpoints(
      JdbcClient db, String eventsTopicId, Map<Integer, PartitionFinalBoundary> boundaries) {
    final Map<Integer, QueryCheckpointRow> rows = new LinkedHashMap<>();
    db.sql(
            """
            SELECT partition_id, last_processed_offset, recovery_state, source_topic_id,
                   last_event_id
            FROM query_service.projection_checkpoint
            WHERE source_topic = 'matching.events'
            """)
        .query(rs -> {
          rows.put(
              rs.getInt(1),
              new QueryCheckpointRow(
                  rs.getLong(2), rs.getString(3), rs.getString(4), rs.getString(5)));
        });
    if (rows.size() != boundaries.size()) {
      throw new IllegalStateException(
          "Trading Query matching.events checkpoints cover " + rows.size()
              + " partitions instead of " + boundaries.size());
    }
    for (var entry : boundaries.entrySet()) {
      final int partition = entry.getKey();
      final PartitionFinalBoundary expected = entry.getValue();
      final QueryCheckpointRow actual = rows.get(partition);
      if (actual == null
          || !"READY".equals(actual.recoveryState())
          || !eventsTopicId.equals(actual.sourceTopicId())
          || actual.lastProcessedOffset() != expected.lastVisibleDataOffset()
          || (expected.lastVisibleDataOffset() >= 0
              && !Objects.equals(expected.lastEventIdHex(), actual.lastEventId()))) {
        throw new IllegalStateException(
            "Trading Query matching.events checkpoint failed finalization on partition "
                + partition);
      }
    }
  }

  private static void verifyQueryAccountCheckpoints(
      JdbcClient db, Map<Integer, PartitionFinalBoundary> accountBoundaries) {
    final Map<Integer, QueryCheckpointRow> rows = new LinkedHashMap<>();
    db.sql(
            """
            SELECT partition_id, last_processed_offset, recovery_state, source_topic_id,
                   last_event_id
            FROM query_service.projection_checkpoint
            WHERE source_topic = 'account.lifecycle'
            """)
        .query(rs -> {
          rows.put(
              rs.getInt(1),
              new QueryCheckpointRow(
                  rs.getLong(2), rs.getString(3), rs.getString(4), rs.getString(5)));
        });
    for (var entry : accountBoundaries.entrySet()) {
      final int partition = entry.getKey();
      final PartitionFinalBoundary expected = entry.getValue();
      final QueryCheckpointRow actual = rows.get(partition);
      if (expected.lastVisibleDataOffset() < 0) {
        if (actual != null
            && (!"READY".equals(actual.recoveryState()) || actual.lastProcessedOffset() >= 0L)) {
          throw new IllegalStateException(
              "Trading Query account.lifecycle checkpoint is inconsistent on empty partition "
                  + partition);
        }
        continue;
      }
      if (actual == null
          || !"READY".equals(actual.recoveryState())
          || actual.lastProcessedOffset() != expected.lastVisibleDataOffset()) {
        throw new IllegalStateException(
            "Trading Query account.lifecycle checkpoint did not match final boundary on partition "
                + partition);
      }
    }
  }

  private record ProgressRow(
      long lastProcessedOffset, String sourceTopicId, String lastEventIdHex) {}

  private record QueryCheckpointRow(
      long lastProcessedOffset, String recoveryState, String sourceTopicId, String lastEventId) {}

  private static void requireZeroCount(JdbcClient db, String sql, String message) {
    final long count = countQuery(db, sql);
    if (count > 0L) {
      throw new IllegalStateException(message + " (count=" + count + ")");
    }
  }

  private static void requireZeroCountForDay(
      JdbcClient db, String sql, LocalDate tradingDay, String message) {
    final long count = db.sql(sql).param(tradingDay).query(Long.class).single();
    if (count > 0L) {
      throw new IllegalStateException(message + " (count=" + count + ")");
    }
  }

  private static long countQuery(JdbcClient db, String sql) {
    return db.sql(sql).query(Long.class).single();
  }

  private static KafkaConsumer<byte[], byte[]> readCommittedConsumer(String bootstrapServers) {
    final Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "session-finalization-" + UUID.randomUUID());
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    return new KafkaConsumer<>(props);
  }

  private static TopicDescription requireDescription(
      Map<String, TopicDescription> descriptions, String topic, int expectedPartitions) {
    final TopicDescription desc = descriptions.get(topic);
    if (desc == null || desc.partitions().size() != expectedPartitions) {
      throw new IllegalStateException(
          "Finalization failed: topic " + topic + " does not have "
              + expectedPartitions + " partitions");
    }
    return desc;
  }

  private static TopicDescription requireAnyPartitions(
      Map<String, TopicDescription> descriptions, String topic) {
    final TopicDescription desc = descriptions.get(topic);
    if (desc == null || desc.partitions().isEmpty()) {
      throw new IllegalStateException("Finalization failed: topic " + topic + " has no partitions");
    }
    return desc;
  }

  private static String requireTopicId(TopicDescription description) {
    final Uuid id = description.topicId();
    if (id == null || Uuid.ZERO_UUID.equals(id)) {
      throw new IllegalStateException("Missing Kafka topic ID for " + description.name());
    }
    return id.toString();
  }

  private static List<TopicPartition> orderedPartitions(TopicDescription description) {
    final List<TopicPartition> result = new ArrayList<>(description.partitions().size());
    description.partitions().stream()
        .sorted(Comparator.comparingInt(info -> info.partition()))
        .forEach(info -> result.add(new TopicPartition(description.name(), info.partition())));
    return List.copyOf(result);
  }

  private static Map<TopicPartition, Long> readCommittedEndOffsets(
      Admin admin, List<TopicPartition> partitions) throws Exception {
    final Map<TopicPartition, OffsetSpec> req = new LinkedHashMap<>();
    for (TopicPartition tp : partitions) {
      req.put(tp, OffsetSpec.latest());
    }
    final var raw =
        admin
            .listOffsets(
                req,
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)
                    .timeoutMs((int) KAFKA_TIMEOUT.toMillis()))
            .all()
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    final Map<TopicPartition, Long> ends = new LinkedHashMap<>();
    for (TopicPartition tp : partitions) {
      ends.put(tp, raw.get(tp).offset());
    }
    return Map.copyOf(ends);
  }

  private static String requireNonBlank(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
