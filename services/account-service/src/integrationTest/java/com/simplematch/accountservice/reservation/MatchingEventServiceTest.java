package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.OrderId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.kafka.AccountMatchingTestSource;
import com.simplematch.accountservice.matching.MatchingEventCommand;
import com.simplematch.accountservice.matching.MatchingEventOutcome;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.math.BigDecimal;
import org.awaitility.Awaitility;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies Account's final-event application Interface owns one local transaction. */
class MatchingEventServiceTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final MatchingEventCommand.EventId EVENT_ID =
      new MatchingEventCommand.EventId(bytes(20, 1));
  private static final MatchingEventCommand.PayloadFingerprint PAYLOAD_FINGERPRINT =
      new MatchingEventCommand.PayloadFingerprint(bytes(32, 2));

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private JdbcMatchingEventInbox inbox;

  private void usePostgres() {
    dataSource = PostgresTestDatabase.create("account-service");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    inbox = new JdbcMatchingEventInbox(jdbcTemplate,
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
        MatchingTopologyProfile.FIVE_PARTITIONS);
  }

  @ParameterizedTest
  @CsvSource({"FIVE_PARTITIONS, FIFTEEN_PARTITIONS, 4, 5",
      "FIFTEEN_PARTITIONS, FIVE_PARTITIONS, 14, 15"})
  void disjointAssignmentsCannotChangeKafkaSource(
      MatchingTopologyProfile selected, MatchingTopologyProfile mismatched,
      int lastPartition, int expectedCount) {
    usePostgres();
    final var transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    final var selectedInbox = new JdbcMatchingEventInbox(
        jdbcTemplate, transactions, selected);
    assertThat(selectedInbox.pinAndLoadPartitions("first-topic", Set.of(lastPartition)))
        .isEqualTo(Map.of(lastPartition, 0L));

    assertThatThrownBy(() -> selectedInbox.pinAndLoadPartitions("other-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> selectedInbox.pinAndLoadPartitions("first-topic", Set.of(expectedCount)))
        .isInstanceOf(IllegalArgumentException.class);
    final var mismatchedInbox = new JdbcMatchingEventInbox(
        jdbcTemplate, transactions, mismatched);
    assertThatThrownBy(() -> mismatchedInbox.pinAndLoadPartitions("first-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topology changed");
    assertThat(count("matching_event_consumer_progress")).isEqualTo(expectedCount);
    assertThat(new JdbcMatchingEventInbox(jdbcTemplate, transactions, selected)
        .pinAndLoadPartitions("first-topic", Set.of(0, lastPartition)))
        .isEqualTo(Map.of(0, 0L, lastPartition, 0L));
    assertThat(selectedInbox.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void unpinnedRawHistoryRollsBackAllNewTopicPins() {
    usePostgres();
    jdbcTemplate.update(
        """
        INSERT INTO account_service.matching_event_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
        VALUES ('account-final-matching-events', 1, 0, 0)
        """);

    assertThatThrownBy(() -> inbox.pinAndLoadPartitions("first-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_consumer_progress")).isOne();
    assertThat(inbox.loadLastProcessedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  void deduplicatesExactReplayBeforeApplyingAccountEffects() throws Exception {
    usePostgres();
    final List<MatchingAccountEffect> applied = new ArrayList<>();
    final MatchingEventService service = service(applied::add);
    final MatchingEventCommand command = command(PAYLOAD_FINGERPRINT, effects());
    final var transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    try (var source = new AccountMatchingTestSource(inbox::pinAndLoadPartitions)) {
      final var cursor = source.cursor();
      final var first = cursor.positionFor(source.consumer(),
          source.read(EVENT_ID.bytes(), PAYLOAD_FINGERPRINT.bytes()));
      assertThat(transactions.<MatchingEventOutcome>execute(
          ignored -> service.applyVerified(command, first)))
          .isEqualTo(MatchingEventOutcome.APPLIED);
      assertThat(transactions.<MatchingEventOutcome>execute(
          ignored -> service.applyVerified(command, first)))
          .isEqualTo(MatchingEventOutcome.DUPLICATE);
      cursor.acknowledged(first);
      final var next = cursor.positionFor(source.consumer(),
          source.read(EVENT_ID.bytes(), PAYLOAD_FINGERPRINT.bytes()));
      assertThat(transactions.<MatchingEventOutcome>execute(
          ignored -> service.applyVerified(command, next)))
          .isEqualTo(MatchingEventOutcome.DUPLICATE);
      cursor.acknowledged(next);
      assertThatThrownBy(() -> transactions.execute(
          ignored -> service.applyVerified(command, first)))
          .isInstanceOf(IllegalStateException.class);
      final var conflictFingerprint = new MatchingEventCommand.PayloadFingerprint(
          bytes(3));
      final var conflict = cursor.positionFor(source.consumer(),
          source.read(EVENT_ID.bytes(), conflictFingerprint.bytes()));
      assertThatThrownBy(() -> transactions.execute(ignored ->
          service.applyVerified(command(conflictFingerprint, List.of()), conflict)))
          .isInstanceOf(DeterministicEventConflictException.class);
    }
    assertThat(applied).containsExactlyElementsOf(effects());
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(inbox.loadLastProcessedOffsets()).containsEntry(0, 1L);
  }

  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  void concurrentInboxClaimsKeepTheLosingTransactionUsable() throws Exception {
    usePostgres();
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    try (var source = new AccountMatchingTestSource(inbox::pinAndLoadPartitions);
        Connection gate = dataSource.getConnection()) {
      final var position = source.cursor().positionFor(source.consumer(),
          source.read(EVENT_ID.bytes(), PAYLOAD_FINGERPRINT.bytes()));
      gate.setAutoCommit(false);
      new JdbcTemplate(new SingleConnectionDataSource(gate, true))
          .execute("LOCK TABLE account_service.matching_event_inbox IN SHARE MODE");
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final var service = service(ignored -> {});
        final var command = command(PAYLOAD_FINGERPRINT, List.of());
        final var first = workers.submit(() -> transactions.execute(
            ignored -> service.applyVerified(command, position)));
        final var second = workers.submit(() -> transactions.execute(
            ignored -> service.applyVerified(command, position)));
        try {
          awaitBothInboxInsertsBlocked();
        } finally {
          gate.rollback();
        }
        assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
            .containsExactlyInAnyOrder(
                MatchingEventOutcome.APPLIED,
                MatchingEventOutcome.DUPLICATE);
      }
    }
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(inbox.loadLastProcessedOffsets()).containsEntry(0, 0L);
  }

  private void awaitBothInboxInsertsBlocked() {
    Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(25))
        .until(() -> {
          final Integer pending = jdbcTemplate.queryForObject(
              "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'relation' "
                  + "AND relation = 'account_service.matching_event_inbox'::regclass",
              Integer.class);
          return pending != null && pending >= 2;
        });
  }

  @Test
  void keepsEventIdentityAndPayloadFingerprintAsDistinctDefensiveValues() {
    final byte[] eventIdBytes = bytes(20, 4);
    final byte[] fingerprintBytes = bytes(32, 5);
    final MatchingEventCommand.EventId eventId =
        new MatchingEventCommand.EventId(eventIdBytes);
    final MatchingEventCommand.PayloadFingerprint fingerprint =
        new MatchingEventCommand.PayloadFingerprint(fingerprintBytes);

    eventIdBytes[0] = 0;
    fingerprintBytes[0] = 0;
    assertThat(eventId.bytes()).containsExactly(bytes(20, 4));
    assertThat(fingerprint.bytes()).containsExactly(bytes(32, 5));

    final byte[] exposedEventId = eventId.bytes();
    final byte[] exposedFingerprint = fingerprint.bytes();
    exposedEventId[0] = 0;
    exposedFingerprint[0] = 0;
    assertThat(eventId.bytes()).containsExactly(bytes(20, 4));
    assertThat(fingerprint.bytes()).containsExactly(bytes(32, 5));
  }

  private MatchingEventService service(EffectSink sink) {
    final MatchingExecutionHandler handler =
        effect -> {
          sink.accept(effect);
          return null;
        };
    return new MatchingEventService(inbox, handler, CLOCK);
  }

  private MatchingEventCommand command(
      MatchingEventCommand.PayloadFingerprint payloadFingerprint,
      List<MatchingAccountEffect> effects) {
    return new MatchingEventCommand(EVENT_ID, payloadFingerprint, effects);
  }

  private List<MatchingAccountEffect> effects() {
    return List.of(
        new MatchingAccountEffect.Fill(
            new OrderId("0198a001-0000-7000-8000-000000000011"),
            AccountId.parse("0198a001-0000-7000-8000-0000000000aa"),
            new ReservationTerms.InstrumentSymbol("2330"),
            new ExecutionFill.FillQuantity(100),
            new ExecutionFill.FillPrice(new BigDecimal("100.0000")),
            MatchingAccountEffect.ResultingState.FILLED),
        new MatchingAccountEffect.Terminal(
            new OrderId("0198a001-0000-7000-8000-000000000012"),
            AccountId.parse("0198a001-0000-7000-8000-0000000000aa"),
            new ReservationTerms.InstrumentSymbol("2330"),
            new ReleaseReservationOperation.ReleaseReason("MATCHING_EXPIRED")));
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service." + table);
  }

  private static byte[] bytes(int length, int value) {
    final byte[] result = new byte[length];
    Arrays.fill(result, (byte) value);
    return result;
  }

  private static byte[] bytes(int value) {
    return bytes(32, value);
  }

  @FunctionalInterface
  private interface EffectSink {
    void accept(MatchingAccountEffect effect);
  }
}
