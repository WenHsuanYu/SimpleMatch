package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import com.simplematch.riskservice.store.JdbcAdmissionJournalRepository;
import com.simplematch.riskservice.store.JdbcOutboxRepository;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies the complete barrier set participates in one real database transaction. */
class TradingSessionBarrierServiceTransactionTest {
  private JdbcTemplate jdbcTemplate;
  private MatchingBarrierOutboxFactory factory;
  private TransactionTemplate transactionTemplate;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("risk-service");
    migrate(dataSource);
    jdbcTemplate = new JdbcTemplate(dataSource);
    transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    factory =
        new MatchingBarrierOutboxFactory(
            "matching.commands",
            artifact(),
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));
  }

  @Test
  void rollsBackTheWholeBarrierSetWhenAnyInsertFails() {
    final OutboxRepository jdbcOutbox = new JdbcOutboxRepository(jdbcTemplate);
    final AtomicInteger attempts = new AtomicInteger();
    final OutboxRepository failingOutbox =
        new OutboxRepository() {
          @Override
          public void insert(OutboxRecord record) {
            jdbcOutbox.insert(record);
          }

          @Override
          public boolean insertIfAbsent(OutboxRecord record) {
            if (attempts.incrementAndGet() == 3) {
              throw new IllegalStateException("injected barrier failure");
            }
            return jdbcOutbox.insertIfAbsent(record);
          }

          @Override
          public int countExisting(List<UUID> commandIds) {
            return jdbcOutbox.countExisting(commandIds);
          }

          @Override
          public void lockSessionGate(boolean exclusive) {
            jdbcOutbox.lockSessionGate(exclusive);
          }
        };
    final TradingSessionBarrierService failingService =
        new TradingSessionBarrierService(factory, failingOutbox, () -> false, transactionTemplate);

    assertThatThrownBy(() -> failingService.publishCloseBarriers("2026-08-11-regular"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("injected barrier failure");
    assertThat(outboxRowCount()).isZero();

    final TradingSessionBarrierService service =
        new TradingSessionBarrierService(factory, jdbcOutbox, () -> false, transactionTemplate);
    assertThat(service.publishCloseBarriers("2026-08-11-regular")).isEqualTo(5);
    assertThat(service.publishCloseBarriers("2026-08-11-regular")).isZero();
    assertThat(outboxRowCount()).isEqualTo(5);
  }

  @Test
  void blocksCloseWhilePendingAdmissionsExistAndRemembersClosureAfterOutboxRetirement() {
    final var jdbcOutbox = new JdbcOutboxRepository(jdbcTemplate);
    final var journal = new JdbcAdmissionJournalRepository(jdbcTemplate);
    final var barriers =
        new TradingSessionBarrierService(
            factory, jdbcOutbox, journal::hasPendingAdmissions, transactionTemplate);
    final var artifact = artifact();
    final var clock = Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC);
    final var publisher =
        new AdmissionOutboxPublisher(
            jdbcOutbox, new AdmissionOutboxFactory("matching.commands", clock));
    final var transactions =
        AdmissionLifecycleTransactions.builder(
                journal, publisher, new ArtifactRoutingPolicyResolver(artifact), transactionTemplate)
            .clock(clock)
            .sessionGate(barriers)
            .build();

    assertThat(barriers.publishOpenBarriers("2026-08-11-regular")).isEqualTo(5);
    final UUID firstOrderId = UUID.fromString("0198a000-0000-7000-8000-000000000011");
    final var first = newOrder(firstOrderId, "CL-1");
    assertThat(transactions.beginAdmission(first).state()).isEqualTo(AdmissionState.PENDING);

    assertThatThrownBy(() -> barriers.publishCloseBarriers("2026-08-11-regular"))
        .isInstanceOf(PendingAdmissionsBlockCloseException.class);
    assertThat(barriers.isActiveSessionClosed()).isFalse();

    assertThat(transactions.finalizeAdmission(firstOrderId, ReservationOutcome.ACCEPTED).state())
        .isEqualTo(AdmissionState.ACCEPTED);
    assertThat(barriers.publishCloseBarriers("2026-08-11-regular")).isEqualTo(5);
    assertThat(barriers.isActiveSessionClosed()).isTrue();
    assertThat(barriers.publishCloseBarriers("2026-08-11-regular")).isZero();

    // Idempotent replay of an already admitted command still succeeds; new orders are refused.
    assertThat(transactions.beginAdmission(first).state()).isEqualTo(AdmissionState.ACCEPTED);
    final UUID afterCloseId = UUID.fromString("0198a000-0000-7000-8000-000000000022");
    assertThatThrownBy(() -> transactions.beginAdmission(newOrder(afterCloseId, "CL-2")))
        .isInstanceOf(TradingSessionClosedException.class);

    // Simulate #382 outbox retirement: record permanent cdc_delivery_observation rows and delete
    // completed risk_service.outbox rows. Risk MUST still remember closure and NEVER re-emit
    // stale Open Barriers or reopen admission.
    jdbcTemplate.update(
        """
        INSERT INTO risk_service.cdc_delivery_observation
          (command_id, topic, partition_id, kafka_offset, envelope_sha256, observed_at_unix_ms)
        SELECT command_id, topic, kafka_partition_id, row_number() OVER (),
               decode(repeat('11', 32), 'hex'), 200
        FROM risk_service.outbox
        """);
    JdbcTestUtils.deleteFromTables(jdbcTemplate, "risk_service.outbox");
    assertThat(outboxRowCount()).isZero();

    assertThat(barriers.isActiveSessionClosed()).isTrue();
    assertThat(barriers.publishOpenBarriers("2026-08-11-regular")).isZero();
    assertThat(barriers.publishCloseBarriers("2026-08-11-regular")).isZero();
    assertThat(outboxRowCount()).isZero();
    final UUID postRetirementId = UUID.fromString("0198a000-0000-7000-8000-000000000033");
    assertThatThrownBy(() -> transactions.beginAdmission(newOrder(postRetirementId, "CL-3")))
        .isInstanceOf(TradingSessionClosedException.class);
  }

  @Test
  void advisoryLockPreventsConcurrentAdmissionAndCloseBarrierWriteSkew() throws Exception {
    final var jdbcOutbox = new JdbcOutboxRepository(jdbcTemplate);
    final var journal = new JdbcAdmissionJournalRepository(jdbcTemplate);
    final var barriers =
        new TradingSessionBarrierService(
            factory, jdbcOutbox, journal::hasPendingAdmissions, transactionTemplate);
    final var artifact = artifact();
    final var clock = Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC);
    final var publisher =
        new AdmissionOutboxPublisher(
            jdbcOutbox, new AdmissionOutboxFactory("matching.commands", clock));

    final CountDownLatch admissionInsideTx = new CountDownLatch(1);
    final CountDownLatch releaseAdmission = new CountDownLatch(1);
    final AdmissionJournalRepository pausedJournal =
        new JdbcAdmissionJournalRepository(jdbcTemplate) {
          @Override
          public boolean insert(AdmissionJournalEntry entry) {
            final boolean inserted = super.insert(entry);
            admissionInsideTx.countDown();
            try {
              assertThat(releaseAdmission.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(interrupted);
            }
            return inserted;
          }
        };
    final var transactions =
        AdmissionLifecycleTransactions.builder(
                pausedJournal,
                publisher,
                new ArtifactRoutingPolicyResolver(artifact),
                transactionTemplate)
            .clock(clock)
            .sessionGate(barriers)
            .build();

    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final UUID racingOrderId = UUID.fromString("0198a000-0000-7000-8000-000000000044");
      final Future<AdmissionResult> admissionFuture =
          executor.submit(() -> transactions.beginAdmission(newOrder(racingOrderId, "RACE-1")));
      assertThat(admissionInsideTx.await(10, TimeUnit.SECONDS)).isTrue();

      // Start close concurrently while the admission holds the shared lock before committing.
      final Future<Integer> closeFuture =
          executor.submit(() -> barriers.publishCloseBarriers("2026-08-11-regular"));
      Thread.sleep(150);
      assertThat(closeFuture.isDone()).isFalse();

      // Release admission commit: exclusive lock wakes up, observes the committed PENDING row,
      // and refuses Close Barrier publication instead of allowing write skew.
      releaseAdmission.countDown();
      assertThat(admissionFuture.get(10, TimeUnit.SECONDS).state())
          .isEqualTo(AdmissionState.PENDING);
      assertThatThrownBy(() -> closeFuture.get(10, TimeUnit.SECONDS))
          .hasCauseInstanceOf(PendingAdmissionsBlockCloseException.class);
      assertThat(barriers.isActiveSessionClosed()).isFalse();
    }
  }

  private static AdmissionCommand newOrder(UUID orderId, String clOrdId) {
    final var identity =
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(orderId),
            new AdmissionIdentity.OrderId(orderId),
            new AdmissionIdentity.AccountId(
                UUID.fromString("00000000-0000-0000-0000-000000000101")));
    final var order =
        new AdmissionOrder(
            new AdmissionOrder.Instrument(
                new AdmissionOrder.Symbol("2330"), new AdmissionOrder.VenueMic("XTAI")),
            new AdmissionOrder.Characteristics(
                new AdmissionOrder.SideCode("SIDE_BUY"),
                new AdmissionOrder.Quantity(1000L),
                new AdmissionOrder.LimitPriceUnits(1000_0000L),
                new AdmissionOrder.OrderTypeCode("ORDER_TYPE_LIMIT"),
                new AdmissionOrder.TimeInForceCode("TIME_IN_FORCE_ROD")),
            LocalDate.of(2026, 8, 11));
    final var fix =
        new AdmissionFixIdentity(
            new AdmissionFixIdentity.SenderCompId("T123401"),
            new AdmissionFixIdentity.TargetCompId("XTAI"),
            new AdmissionFixIdentity.ClOrdId(clOrdId));
    return new AdmissionCommand(
        identity,
        order,
        fix,
        new AdmissionRoutingReference(new AdmissionRoutingReference.RoutingSnapshotId(null)));
  }

  private int outboxRowCount() {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "risk_service.outbox");
  }

  private static void migrate(DataSource dataSource) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("risk_service")
        .defaultSchema("risk_service")
        .locations("classpath:db/migration/risk-service")
        .load()
        .migrate();
  }

  private static VerifiedMarketReferenceArtifact artifact() {
    try {
      return new MarketReferenceArtifactValidator()
          .verifyStartup(
              resource("/market-reference/market_reference_local.json"),
              LocalDate.of(2026, 8, 11));
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private static byte[] resource(String path) throws IOException {
    try (var stream =
        TradingSessionBarrierServiceTransactionTest.class.getResourceAsStream(path)) {
      if (stream == null) {
        throw new IOException("missing test resource: " + path);
      }
      return stream.readAllBytes();
    }
  }
}
