package com.simplematch.accountservice.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.reservation.AccountMatchingExecutionHandler;
import com.simplematch.accountservice.reservation.ExecutionFill;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.reservation.ReleaseReservationOperation;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.store.JdbcFinalMatchingEventAccountInbox;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import java.math.BigDecimal;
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
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies Account's final-event application Interface owns one local transaction. */
class FinalMatchingEventAccountApplicationServiceTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final FinalMatchingEventAccountCommand.EventId EVENT_ID =
      new FinalMatchingEventAccountCommand.EventId(bytes(1));
  private static final FinalMatchingEventAccountCommand.PayloadFingerprint PAYLOAD_FINGERPRINT =
      new FinalMatchingEventAccountCommand.PayloadFingerprint(bytes(2));

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private JdbcFinalMatchingEventAccountInbox inbox;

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
    inbox = new JdbcFinalMatchingEventAccountInbox(jdbcTemplate);
  }

  @Test
  void appliesTranslatedEffectsAndProgressAfterClaimingTheExactEvent() {
    usePostgres();
    final List<MatchingAccountEffect> applied = new ArrayList<>();
    final FinalMatchingEventAccountApplicationService service = service(applied::add);
    final FinalMatchingEventAccountCommand command = command(PAYLOAD_FINGERPRINT, effects());

    assertThat(service.apply(command, 0, 0L))
        .isEqualTo(FinalMatchingEventAccountOutcome.APPLIED);

    assertThat(applied).containsExactlyElementsOf(effects());
    assertThat(count("matching_event_inbox")).isEqualTo(1);
    assertThat(count("matching_event_consumer_progress")).isEqualTo(1);
  }

  @Test
  void rawDeliveryCannotAdvancePinnedEmptyHistory() {
    usePostgres();
    assertThat(inbox.pinAndLoad("pinned-topic", Set.of(0))).containsEntry(0, 0L);
    final var transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    final var service = service(ignored -> {});
    assertThatThrownBy(() -> transactions.execute(ignored ->
        service.apply(command(PAYLOAD_FINGERPRINT, List.of()), 0, 0L)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(inbox.pinAndLoad("pinned-topic", Set.of(0))).containsEntry(0, 0L);
    assertThat(inbox.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void disjointAssignmentsCannotMixKafkaTopicInstances() {
    usePostgres();
    assertThat(inbox.pinAndLoad("first-topic", Set.of(1))).isEqualTo(Map.of(1, 0L));

    assertThatThrownBy(() -> inbox.pinAndLoad("other-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_consumer_progress")).isEqualTo(5);
    assertThat(inbox.pinAndLoad("first-topic", Set.of(0, 1)))
        .containsExactlyInAnyOrderEntriesOf(Map.of(0, 0L, 1, 0L));
    assertThat(inbox.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void unpinnedRawHistoryRollsBackAllNewTopicPins() {
    usePostgres();
    inbox.recordProgress(1, 0L, CLOCK.millis());

    assertThatThrownBy(() -> inbox.pinAndLoad("first-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_consumer_progress")).isOne();
    assertThat(inbox.loadLastProcessedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  void deduplicatesExactReplayBeforeApplyingAccountEffects() {
    usePostgres();
    final List<MatchingAccountEffect> applied = new ArrayList<>();
    final FinalMatchingEventAccountApplicationService service = service(applied::add);
    final FinalMatchingEventAccountCommand command = command(PAYLOAD_FINGERPRINT, effects());

    assertThat(service.apply(command, 0, 0L))
        .isEqualTo(FinalMatchingEventAccountOutcome.APPLIED);
    assertThat(service.apply(command, 0, 0L))
        .isEqualTo(FinalMatchingEventAccountOutcome.DUPLICATE);

    assertThat(applied).containsExactlyElementsOf(effects());
  }

  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  void concurrentInboxClaimsKeepTheLosingTransactionUsable() throws Exception {
    usePostgres();
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    try (Connection gate = dataSource.getConnection()) {
      gate.setAutoCommit(false);
      try (var statement = gate.createStatement()) {
        statement.execute("LOCK TABLE account_service.matching_event_inbox IN SHARE MODE");
      }
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final Callable<Boolean> claim = () -> transactions.execute(ignored -> {
          final boolean claimed = inbox.claim(EVENT_ID.bytes(), PAYLOAD_FINGERPRINT.bytes(), 100);
          if (claimed) {
            inbox.recordProgress(0, 0, 100);
          } else {
            inbox.recordRawDuplicateProgress(0, 0, 100);
          }
          return claimed;
        });
        final var first = workers.submit(claim);
        final var second = workers.submit(claim);
        try {
          awaitBothInboxInsertsBlocked();
        } finally {
          gate.rollback();
        }
        assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
            .containsExactlyInAnyOrder(true, false);
      }
    }
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(inbox.loadLastProcessedOffsets()).containsEntry(0, 0L);
  }

  private void awaitBothInboxInsertsBlocked() throws InterruptedException {
    final long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      final Integer pending = jdbcTemplate.queryForObject(
          "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'relation' "
              + "AND relation = 'account_service.matching_event_inbox'::regclass",
          Integer.class);
      if (pending != null && pending >= 2) {
        return;
      }
      Thread.sleep(25);
    }
    throw new AssertionError("Both Account claims did not reach the PostgreSQL INSERT boundary");
  }

  @Test
  void failsClosedWhenTheSameEventIdentityHasDifferentRawValueEvidence() {
    usePostgres();
    final FinalMatchingEventAccountApplicationService service = service(ignored -> {});

    assertThat(service.apply(command(PAYLOAD_FINGERPRINT, List.of()), 0, 0L))
        .isEqualTo(FinalMatchingEventAccountOutcome.APPLIED);

    final FinalMatchingEventAccountCommand.PayloadFingerprint conflictingFingerprint =
        new FinalMatchingEventAccountCommand.PayloadFingerprint(bytes(3));
    assertThatThrownBy(
            () -> service.apply(command(conflictingFingerprint, List.of()), 0, 0L))
        .isInstanceOf(DeterministicEventConflictException.class);
  }

  @Test
  void rollsBackInboxAndProgressWhenAnAccountEffectFails() {
    usePostgres();
    final FinalMatchingEventAccountApplicationService service =
        service(
            effect -> {
              throw new IllegalStateException("account authority is unavailable");
            });
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(dataSource));

    assertThatThrownBy(
            () ->
                transactions.executeWithoutResult(
                    ignored ->
                        service.apply(command(PAYLOAD_FINGERPRINT, effects()), 0, 0L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("account authority is unavailable");

    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("matching_event_consumer_progress")).isZero();
  }

  @Test
  void keepsEventIdentityAndPayloadFingerprintAsDistinctDefensiveValues() {
    final byte[] eventIdBytes = bytes(4);
    final byte[] fingerprintBytes = bytes(5);
    final FinalMatchingEventAccountCommand.EventId eventId =
        new FinalMatchingEventAccountCommand.EventId(eventIdBytes);
    final FinalMatchingEventAccountCommand.PayloadFingerprint fingerprint =
        new FinalMatchingEventAccountCommand.PayloadFingerprint(fingerprintBytes);

    eventIdBytes[0] = 0;
    fingerprintBytes[0] = 0;
    assertThat(eventId.bytes()).containsExactly(bytes(4));
    assertThat(fingerprint.bytes()).containsExactly(bytes(5));

    final byte[] exposedEventId = eventId.bytes();
    final byte[] exposedFingerprint = fingerprint.bytes();
    exposedEventId[0] = 0;
    exposedFingerprint[0] = 0;
    assertThat(eventId.bytes()).containsExactly(bytes(4));
    assertThat(fingerprint.bytes()).containsExactly(bytes(5));
  }

  private FinalMatchingEventAccountApplicationService service(EffectSink sink) {
    final AccountMatchingExecutionHandler handler =
        effect -> {
          sink.accept(effect);
          return null;
        };
    return new FinalMatchingEventAccountApplicationService(inbox, handler, CLOCK);
  }

  private FinalMatchingEventAccountCommand command(
      FinalMatchingEventAccountCommand.PayloadFingerprint payloadFingerprint,
      List<MatchingAccountEffect> effects) {
    return new FinalMatchingEventAccountCommand(EVENT_ID, payloadFingerprint, effects);
  }

  private List<MatchingAccountEffect> effects() {
    return List.of(
        new MatchingAccountEffect.Fill(
            new ExecutionFill.ExecutionId("fill-1"),
            new ReservationIdentity.OrderId("0198a001-0000-7000-8000-000000000011"),
            AccountId.parse("0198a001-0000-7000-8000-0000000000aa"),
            new ReservationTerms.InstrumentSymbol("2330"),
            new ExecutionFill.FillQuantity(100),
            new ExecutionFill.FillPrice(new BigDecimal("100.0000")),
            MatchingAccountEffect.ResultingState.FILLED),
        new MatchingAccountEffect.Terminal(
            new ExecutionFill.ExecutionId("terminal-1"),
            new ReservationIdentity.OrderId("0198a001-0000-7000-8000-000000000012"),
            AccountId.parse("0198a001-0000-7000-8000-0000000000aa"),
            new ReservationTerms.InstrumentSymbol("2330"),
            new ReleaseReservationOperation.ReleaseReason("MATCHING_EXPIRED")));
  }

  private int count(String table) {
    return jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM account_service." + table, Integer.class);
  }

  private static byte[] bytes(int value) {
    final byte[] result = new byte[32];
    Arrays.fill(result, (byte) value);
    return result;
  }

  @FunctionalInterface
  private interface EffectSink {
    void accept(MatchingAccountEffect effect);
  }
}
