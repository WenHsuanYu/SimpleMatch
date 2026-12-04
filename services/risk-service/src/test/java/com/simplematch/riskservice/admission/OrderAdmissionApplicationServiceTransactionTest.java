package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.GrpcProperties;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.account.v2.AccountReservationServiceGrpc;
import com.simplematch.contracts.account.v2.ReservationCommand;
import com.simplematch.contracts.common.v2.Currency;
import com.simplematch.contracts.common.v2.EventMetadata;
import com.simplematch.contracts.common.v2.OrderType;
import com.simplematch.contracts.common.v2.SessionState;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TimeInForce;
import com.simplematch.contracts.common.v2.TradingDay;
import com.simplematch.contracts.common.v2.TwdPrice;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.orders.v2.CancelOrderCommand;
import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.contracts.orders.v2.ShareQuantity;
import com.simplematch.contracts.risk.v2.AdmissionOutcomeStatus;
import com.simplematch.contracts.risk.v2.GetAdmissionOutcomeRequest;
import com.simplematch.contracts.risk.v2.GetAdmissionOutcomeResponse;
import com.simplematch.contracts.risk.v2.OrderAdmissionResponse;
import com.simplematch.marketreference.ArtifactIdentity;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.riskservice.grpc.OrderAdmissionGrpcService;
import com.simplematch.riskservice.outbox.OutboxRepository;
import com.simplematch.riskservice.store.JdbcAdmissionJournalRepository;
import com.simplematch.riskservice.store.JdbcOutboxRepository;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

/** Integration tests for the v2 pending-admission and terminal-event seam. */
@SpringJUnitConfig(OrderAdmissionApplicationServiceTransactionTest.TestConfiguration.class)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OrderAdmissionApplicationServiceTransactionTest {
  private static final ArtifactIdentity ARTIFACT_IDENTITY =
      new ArtifactIdentity(
          LocalDate.of(2026, 7, 28),
          "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943");
  private static final String ROUTING_ALGORITHM_VERSION = "stable-least-loaded-v1";
  private final JdbcTemplate jdbcTemplate;
  private final OrderAdmissionApplicationService admissions;
  private final AdmissionLifecycleTransactions lifecycleTransactions;
  private final OrderAdmissionValidator validator = new OrderAdmissionValidator();
  private final PendingAdmissionRecovery recovery;
  private final TestAccountReservationClient account;
  private final Clock clock;
  private final AdmissionJournalRepository journal;
  private final TestAdmissionRoutingPolicyResolver routingResolver;
  private final TransactionTemplate transactionTemplate;

  OrderAdmissionApplicationServiceTransactionTest(
      JdbcTemplate jdbcTemplate,
      OrderAdmissionApplicationService admissions,
      AdmissionLifecycleTransactions lifecycleTransactions,
      PendingAdmissionRecovery recovery,
      TestAccountReservationClient account,
      Clock clock,
      AdmissionJournalRepository journal,
      TestAdmissionRoutingPolicyResolver routingResolver,
      TransactionTemplate transactionTemplate) {
    this.jdbcTemplate = jdbcTemplate;
    this.admissions = admissions;
    this.lifecycleTransactions = lifecycleTransactions;
    this.recovery = recovery;
    this.account = account;
    this.clock = clock;
    this.journal = journal;
    this.routingResolver = routingResolver;
    this.transactionTemplate = transactionTemplate;
  }

  @BeforeEach
  void reset() {
    jdbcTemplate.update("DELETE FROM risk_service.outbox");
    jdbcTemplate.update("DELETE FROM risk_service.admission_journal");
    account.fail = false;
    account.failuresRemaining = 0;
    account.calls = 0;
    account.failure = null;
    routingResolver.reset();
  }

  @RepeatedTest(5)
  void concurrentFinalizationReturnsTheSameCommittedOutcomeAndOneOutboxEvent()
      throws Exception {
    final NewOrderCommand command = command();
    final UUID commandId = UUID.fromString(command.getCommandId());
    final UUID reservationId = UUID.randomUUID();
    lifecycleTransactions.beginAdmission(validator.validate(command));

    // Both transactions must read the same PENDING revision before either writes.
    final AdmissionLifecycleTransactions transactions = coordinatedFinalizers();

    try (var executor = Executors.newFixedThreadPool(2)) {
      final var first = executor.submit(() -> transactions.finalizeAdmission(
          commandId, ReservationOutcome.accepted(reservationId)));
      final var second = executor.submit(() -> transactions.finalizeAdmission(
          commandId, ReservationOutcome.accepted(reservationId)));
      final AdmissionResult winner = first.get(12, TimeUnit.SECONDS);
      final AdmissionResult replay = second.get(12, TimeUnit.SECONDS);
      assertThat(winner).isEqualTo(replay);
      assertThat(winner.state()).isEqualTo(AdmissionState.ACCEPTED);
      assertThat(winner.commandId()).isEqualTo(commandId);
      assertThat(winner.reservationId()).isEqualTo(reservationId);
    }

    assertThat(jdbcTemplate.queryForObject(
        "SELECT version FROM risk_service.admission_journal WHERE command_id = ?",
        Long.class, commandId)).isEqualTo(1L);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT reservation_id FROM risk_service.admission_journal WHERE command_id = ?",
        UUID.class, commandId)).isEqualTo(reservationId);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isEqualTo(1);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT message_key FROM risk_service.outbox", String.class))
        .isEqualTo(commandId.toString());
  }

  @DisplayName("competing accepted and rejected finalizers follow the first durable winner")
  @ParameterizedTest(name = "first terminal: {0}")
  @EnumSource(value = AdmissionState.class, names = {"ACCEPTED", "REJECTED"})
  void conflictingTerminalOutcomesConvergeOnOneJournalDecision(AdmissionState preferredWinner)
      throws Exception {
    final NewOrderCommand command = command();
    final UUID commandId = UUID.fromString(command.getCommandId());
    final UUID reservationId = UUID.randomUUID();
    final ReservationOutcome accepted = ReservationOutcome.accepted(reservationId);
    final ReservationOutcome rejected =
        ReservationOutcome.rejected("INVALID_COMMAND", "account reservation was rejected");
    lifecycleTransactions.beginAdmission(validator.validate(command));
    final CountDownLatch firstCommitted = new CountDownLatch(1);
    final AdmissionLifecycleTransactions transactions =
        coordinatedFinalizers(preferredWinner, firstCommitted);

    final ReservationOutcome firstOutcome =
        preferredWinner == AdmissionState.ACCEPTED ? accepted : rejected;
    final ReservationOutcome secondOutcome =
        preferredWinner == AdmissionState.ACCEPTED ? rejected : accepted;
    final AdmissionResult firstReply;
    final AdmissionResult secondReply;
    try (var executor = Executors.newFixedThreadPool(2)) {
      final var first = executor.submit(() -> {
        try {
          return transactions.finalizeAdmission(commandId, firstOutcome);
        } finally {
          firstCommitted.countDown();
        }
      });
      final var second = executor.submit(
          () -> transactions.finalizeAdmission(commandId, secondOutcome));
      firstReply = first.get(12, TimeUnit.SECONDS);
      secondReply = second.get(12, TimeUnit.SECONDS);
    }

    assertThat(firstReply).isEqualTo(secondReply);
    assertThat(firstReply.state()).isEqualTo(preferredWinner);
    assertThat(lifecycleTransactions.findAdmission(commandId)).contains(firstReply);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT version FROM risk_service.admission_journal WHERE command_id = ?",
        Long.class, commandId)).isEqualTo(1L);
    final boolean acceptedWon = preferredWinner == AdmissionState.ACCEPTED;
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isEqualTo(acceptedWon ? 1 : 0);
    if (acceptedWon) {
      assertThat(firstReply.reservationId()).isEqualTo(reservationId);
    } else {
      assertThat(firstReply.reasonCode()).isEqualTo("INVALID_COMMAND");
    }

    assertThat(lifecycleTransactions.finalizeAdmission(commandId, secondOutcome))
        .isEqualTo(firstReply);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isEqualTo(acceptedWon ? 1 : 0);
  }

  @Test
  void optimisticConflictWithStillPendingJournalRemainsAnError() {
    final NewOrderCommand command = command();
    final UUID commandId = UUID.fromString(command.getCommandId());
    lifecycleTransactions.beginAdmission(validator.validate(command));
    final var stale =
        new JdbcAdmissionJournalRepository(jdbcTemplate) {
          @Override
          public void update(AdmissionJournalEntry entry, long expectedVersion) {
            throw new OptimisticLockingFailureException(
                "admission journal optimistic version conflict");
          }
        };
    final var transactions = new AdmissionLifecycleTransactions(
        stale, new JdbcOutboxRepository(jdbcTemplate),
        new AdmissionOutboxFactory("matching.commands", clock),
        routingResolver, clock, transactionTemplate);

    assertThatThrownBy(() -> transactions.finalizeAdmission(
        commandId, ReservationOutcome.accepted(UUID.randomUUID())))
        .isInstanceOf(OptimisticLockingFailureException.class)
        .hasMessage("admission journal optimistic version conflict");
    assertThat(jdbcTemplate.queryForObject(
        "SELECT state FROM risk_service.admission_journal WHERE command_id = ?",
        String.class, commandId)).isEqualTo("PENDING");
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();
  }

  @DisplayName("begin and finalize commit journal state and one final matching command")
  @Test
  void commitsAcceptedAdmissionAtomically() throws Exception {
    final NewOrderCommand command = command();
    final AdmissionResult pending =
        lifecycleTransactions.beginAdmission(validator.validate(command));
    final AdmissionResult accepted =
        lifecycleTransactions.finalizeAdmission(
            UUID.fromString(command.getCommandId()),
            ReservationOutcome.accepted(UUID.randomUUID()));

    assertThat(pending.decision()).isInstanceOf(AdmissionDecision.Pending.class);
    assertThat(pending.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(accepted.decision()).isInstanceOf(AdmissionDecision.AcceptedNew.class);
    assertThat(accepted.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(routingResolver.calls).isEqualTo(1);
    assertThat(routingResolver.lastSymbol).isEqualTo("2330");
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT state FROM risk_service.admission_journal", String.class))
        .isEqualTo("ACCEPTED");
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT routing_partition FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(7);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT artifact_trading_day FROM risk_service.admission_journal", LocalDate.class))
        .isEqualTo(ARTIFACT_IDENTITY.tradingDay());
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT artifact_content_sha256 FROM risk_service.admission_journal", String.class))
        .isEqualTo(ARTIFACT_IDENTITY.contentSha256());
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isEqualTo(1);
    assertThat(
        jdbcTemplate.queryForObject(
                "SELECT message_key FROM risk_service.outbox", String.class))
        .isEqualTo(command.getCommandId());
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT kafka_partition_id FROM risk_service.outbox", Integer.class))
        .isEqualTo(7);
    final byte[] payload =
        jdbcTemplate.queryForObject(
            "SELECT payload FROM risk_service.outbox",
            (resultSet, rowNum) -> resultSet.getBytes("payload"));
    final MatchingCommand acceptedPayload = MatchingCommand.parseFrom(payload);
    assertThat(acceptedPayload.getHeader().getPartitionId()).isEqualTo(7);
    assertThat(acceptedPayload.getHeader().getArtifactIdentity().getContentSha256())
        .isEqualTo(ARTIFACT_IDENTITY.contentSha256());
  }

  @DisplayName("equivalent replay returns the original pending result without a second journal row")
  @Test
  void equivalentReplayIsIdempotent() {
    final NewOrderCommand command = command();

    final AdmissionResult first = lifecycleTransactions.beginAdmission(validator.validate(command));
    final AdmissionResult replay =
        lifecycleTransactions.beginAdmission(validator.validate(command));

    assertThat(replay).isEqualTo(first);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(1);
  }

  @DisplayName("duplicate replay keeps the journaled route after resolver configuration changes")
  @Test
  void duplicateReplayReusesPersistedRoute() {
    final NewOrderCommand command = command();

    final AdmissionResult first = lifecycleTransactions.beginAdmission(validator.validate(command));
    routingResolver.partition = 11;
    final AdmissionResult replay =
        lifecycleTransactions.beginAdmission(validator.validate(command));

    assertThat(first.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(replay.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(routingResolver.calls).isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT routing_partition FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(7);
  }

  @DisplayName("concurrent equivalent commands reuse one persisted pending admission")
  @Test
  void concurrentEquivalentBeginAdmissionsReturnOnePersistedResult() throws Exception {
    final AdmissionCommand command = validator.validate(command());
    final AdmissionLifecycleTransactions transactions = concurrentBeginTransactions();

    try (var executor = Executors.newFixedThreadPool(2)) {
      final var first = executor.submit(() -> transactions.beginAdmission(command));
      final var second = executor.submit(() -> transactions.beginAdmission(command));
      final AdmissionResult winner = first.get(12, TimeUnit.SECONDS);
      final AdmissionResult replay = second.get(12, TimeUnit.SECONDS);
      assertThat(replay).isEqualTo(winner);
      assertThat(replay.state()).isEqualTo(AdmissionState.PENDING);
    }
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isZero();
  }

  @DisplayName("concurrent different command IDs on one FIX business key admit only one")
  @Test
  void concurrentFixBusinessIdentityConflictRejectsOneCommand() throws Exception {
    final NewOrderCommand first = command();
    final AdmissionCommand firstCommand = validator.validate(first);
    final AdmissionCommand secondCommand =
        validator.validate(
            first.toBuilder().setCommandId(UUID.randomUUID().toString()).build());
    final AdmissionLifecycleTransactions transactions = concurrentBeginTransactions();

    try (var executor = Executors.newFixedThreadPool(2)) {
      final var firstResult =
          executor.submit(() -> beginWithoutConflict(transactions, firstCommand));
      final var secondResult =
          executor.submit(() -> beginWithoutConflict(transactions, secondCommand));
      assertThat(
              List.of(
                  firstResult.get(12, TimeUnit.SECONDS), secondResult.get(12, TimeUnit.SECONDS)))
          .containsExactlyInAnyOrder(true, false);
    }
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isZero();
  }

  @DisplayName("a FIX business-key lookup still rejects changed content under the same command ID")
  @Test
  void businessKeyLookupRequiresFullCommandIdentity() {
    final NewOrderCommand original = command();
    lifecycleTransactions.beginAdmission(validator.validate(original));
    final AdmissionJournalRepository missedCommandLookup =
        new JdbcAdmissionJournalRepository(jdbcTemplate) {
          @Override
          public Optional<AdmissionJournalEntry> findByCommandId(UUID commandId) {
            return Optional.empty();
          }
        };
    final AdmissionLifecycleTransactions transactions =
        new AdmissionLifecycleTransactions(
            missedCommandLookup,
            new JdbcOutboxRepository(jdbcTemplate),
            new AdmissionOutboxFactory("matching.commands", clock),
            routingResolver,
            clock,
            transactionTemplate);
    final NewOrderCommand changed =
        original.toBuilder().setOrderId(UUID.randomUUID().toString()).build();

    assertThatThrownBy(() -> transactions.beginAdmission(validator.validate(changed)))
        .isInstanceOf(AdmissionConflictException.class);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(1);
  }

  @DisplayName(
      "a repository duplicate-key error is not reclassified as an Admission identity conflict")
  @Test
  void repositoryDuplicateKeyFailurePropagates() {
    final DuplicateKeyException databaseFailure =
        new DuplicateKeyException("simulated unrelated database constraint failure");
    final AdmissionJournalRepository failingJournal =
        new JdbcAdmissionJournalRepository(jdbcTemplate) {
          @Override
          public boolean insert(AdmissionJournalEntry entry) {
            throw databaseFailure;
          }
        };
    final AdmissionLifecycleTransactions transactions =
        new AdmissionLifecycleTransactions(
            failingJournal,
            new JdbcOutboxRepository(jdbcTemplate),
            new AdmissionOutboxFactory("matching.commands", clock),
            routingResolver,
            clock,
            transactionTemplate);

    assertThatThrownBy(() -> transactions.beginAdmission(validator.validate(command())))
        .isSameAs(databaseFailure);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isZero();
  }

  @DisplayName("missing routing policy fails before Account Authority is called")
  @Test
  void missingRoutingPolicyFailsClosedBeforeAccountReservation() {
    routingResolver.fail = true;

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(AdmissionValidationException.class)
        .extracting(error -> ((AdmissionValidationException) error).reasonCode())
        .isEqualTo("ROUTING_POLICY_UNAVAILABLE");
    assertThat(account.calls).isZero();
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class))
        .isZero();
  }

  @DisplayName(
      "an incomplete resolved route fails before journal persistence and Account reservation")
  @Test
  void incompleteResolvedRouteFailsBeforePersistenceAndAccount() {
    routingResolver.routeOverride = AdmissionDeliveryRoute.assigned(7);

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("complete");
    assertNoAdmissionSideEffects();
  }

  @DisplayName("a route outside the fifteen Matching partitions cannot enter the journal")
  @Test
  void invalidResolvedPartitionFailsBeforePersistenceAndAccount() {
    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 15);

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partition must be between 0 and 14");
    assertNoAdmissionSideEffects();
  }

  @DisplayName("a Local five-partition route cannot persist partition five")
  @Test
  void localProfileRejectsPartitionFiveBeforeAccountAndPersistence() {
    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 5);

    assertThatThrownBy(() -> admissionsForProfile(MatchingTopologyProfile.LOCAL_5_400)
            .admit(command()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partition must be between 0 and 4");
    assertNoAdmissionSideEffects();
  }

  @DisplayName("valid routes persist their chosen profile partition into the matching command")
  @ParameterizedTest(name = "{0} partition {1}")
  @MethodSource("validProfilePartitions")
  void validProfileRoutePersistsInJournalAndMatchingCommand(
      MatchingTopologyProfile profile, int partition) throws Exception {
    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, partition);

    final AdmissionResult admitted = admissionsForProfile(profile).admit(command());

    assertThat(admitted.state()).isEqualTo(AdmissionState.ACCEPTED);
    assertThat(account.calls).isEqualTo(1);
    assertThat(jdbcTemplate.queryForObject(
            "SELECT routing_partition FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(partition);
    assertThat(jdbcTemplate.queryForObject(
            "SELECT kafka_partition_id FROM risk_service.outbox", Integer.class))
        .isEqualTo(partition);
    final byte[] bytes = jdbcTemplate.queryForObject(
        "SELECT payload FROM risk_service.outbox",
        (resultSet, rowNumber) -> resultSet.getBytes("payload"));
    final MatchingCommand matchingCommand = MatchingCommand.parseFrom(bytes);
    assertThat(matchingCommand.getHeader().getPartitionId()).isEqualTo(partition);
    assertThat(matchingCommand.getHeader().getArtifactIdentity().getContentSha256())
        .isEqualTo(ARTIFACT_IDENTITY.contentSha256());
  }

  private static Stream<Arguments> validProfilePartitions() {
    return Stream.of(
        Arguments.of(MatchingTopologyProfile.LOCAL_5_400, 4),
        Arguments.of(MatchingTopologyProfile.STANDARD_15_150, 14));
  }

  @DisplayName("Local admission replay retains the original partition after resolver changes")
  @Test
  void localAdmissionReplayRetainsTheOriginalPartition() {
    final OrderAdmissionApplicationService local =
        admissionsForProfile(MatchingTopologyProfile.LOCAL_5_400);
    final NewOrderCommand original = command();
    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 4);
    final AdmissionResult first = local.admit(original);

    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 5);
    final AdmissionResult replay = local.admit(original);

    assertThat(replay).isEqualTo(first);
    assertThat(account.calls).isEqualTo(1);
    assertThat(routingResolver.calls).isEqualTo(1);
    assertThat(jdbcTemplate.queryForObject(
            "SELECT routing_partition FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(4);
    assertThat(jdbcTemplate.queryForObject(
            "SELECT kafka_partition_id FROM risk_service.outbox", Integer.class))
        .isEqualTo(4);
  }

  private OrderAdmissionApplicationService admissionsForProfile(MatchingTopologyProfile profile) {
    final AdmissionLifecycleTransactions configured = new AdmissionLifecycleTransactions(
        journal,
        new JdbcOutboxRepository(jdbcTemplate),
        new AdmissionOutboxFactory("matching.commands", clock),
        routingResolver,
        clock,
        transactionTemplate,
        profile);
    return new OrderAdmissionApplicationService(
        validator, configured, account, new NoopAdmissionBackpressurePolicy());
  }

  @DisplayName("an artifact route for a different trading day cannot enter the journal")
  @Test
  void wrongTradingDayRouteFailsBeforePersistenceAndAccount() {
    final ArtifactIdentity otherTradingDay =
        new ArtifactIdentity(ARTIFACT_IDENTITY.tradingDay().plusDays(1),
            ARTIFACT_IDENTITY.contentSha256());
    routingResolver.routeOverride =
        AdmissionDeliveryRoute.assigned(otherTradingDay, ROUTING_ALGORITHM_VERSION, 7);

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("trading day");
    assertNoAdmissionSideEffects();
  }

  private void assertNoAdmissionSideEffects() {
    assertThat(account.calls).isZero();
    assertThat(jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM risk_service.admission_journal", Integer.class)).isZero();
    assertThat(jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();
  }

  @DisplayName("terminal journal and outbox changes roll back together")
  @Test
  void terminalFailureRollsBackJournalUpdate() {
    final NewOrderCommand command = command();
    lifecycleTransactions.beginAdmission(validator.validate(command));
    final AdmissionOutboxFactory events =
        new AdmissionOutboxFactory("matching.commands", clock);
    final OutboxRepository failingOutbox =
        record -> {
          throw new IllegalStateException("simulated outbox outage");
        };
    final AdmissionLifecycleTransactions failingTransactions =
        new AdmissionLifecycleTransactions(
            journal, failingOutbox, events, routingResolver, clock, transactionTemplate);

    assertThatThrownBy(
            () ->
                failingTransactions.finalizeAdmission(
                    UUID.fromString(command.getCommandId()),
                    ReservationOutcome.accepted(UUID.randomUUID())))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("simulated outbox outage");
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT state FROM risk_service.admission_journal", String.class))
        .isEqualTo("PENDING");
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isZero();
  }

  @DisplayName("terminal replay returns the stored result before reading a new outcome")
  @Test
  void terminalReplayRemainsIdempotentWhenOutcomeIsAbsent() {
    final NewOrderCommand command = command();
    lifecycleTransactions.beginAdmission(validator.validate(command));
    final AdmissionResult terminal =
        lifecycleTransactions.finalizeAdmission(
            UUID.fromString(command.getCommandId()),
            ReservationOutcome.accepted(UUID.randomUUID()));

    assertThat(
            lifecycleTransactions.finalizeAdmission(
                UUID.fromString(command.getCommandId()), null))
        .isEqualTo(terminal);
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isEqualTo(1);
  }

  @DisplayName("orders for the same symbol share one deterministic delivery route")
  @Test
  void sameSymbolOrdersUseTheSameDeliveryRoute() {
    final NewOrderCommand firstCommand = command();
    final NewOrderCommand secondCommand =
        command().toBuilder()
            .setCommandId(UUID.randomUUID().toString())
            .setOrderId(UUID.randomUUID().toString())
            .setClOrdId("CL-2")
            .build();

    final AdmissionResult first =
        lifecycleTransactions.beginAdmission(validator.validate(firstCommand));
    final AdmissionResult second =
        lifecycleTransactions.beginAdmission(validator.validate(secondCommand));
    lifecycleTransactions.finalizeAdmission(
        UUID.fromString(firstCommand.getCommandId()),
        ReservationOutcome.accepted(UUID.randomUUID()));
    lifecycleTransactions.finalizeAdmission(
        UUID.fromString(secondCommand.getCommandId()),
        ReservationOutcome.accepted(UUID.randomUUID()));

    assertThat(first.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(second.route())
        .isEqualTo(
            AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7));
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.outbox WHERE kafka_partition_id = 7",
                Integer.class))
        .isEqualTo(2);
    assertThat(routingResolver.calls).isEqualTo(2);
  }

  @DisplayName("JDBC round trip preserves assigned route and terminal decision")
  @Test
  void jdbcRoundTripPreservesAssignedDeliveryRouteAndLifecycleDecision() {
    final AdmissionCommand command = new OrderAdmissionValidator().validate(command());
    final AdmissionDeliveryRoute route =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 3);
    final AdmissionJournalEntry pending =
        AdmissionJournalEntry.pending(command, route, 100L);

    assertThat(journal.insert(pending)).isTrue();
    final AdmissionJournalEntry loaded =
        journal.findByCommandId(command.identity().commandId().value()).orElseThrow();
    assertThat(loaded.command()).isEqualTo(command);
    assertThat(loaded.route()).isEqualTo(route);

    final AdmissionJournalEntry accepted =
        loaded.finalizeWith(ReservationOutcome.accepted(UUID.randomUUID()), 200L);
    journal.update(accepted, loaded.lifecycle().version());

    final AdmissionJournalEntry terminal =
        journal.findByCommandId(command.identity().commandId().value()).orElseThrow();
    assertThat(terminal.route()).isEqualTo(route);
    assertThat(terminal.lifecycle().decision()).isInstanceOf(AdmissionDecision.AcceptedNew.class);
  }

  @DisplayName("cancel admission returns an explicit accepted-cancel decision")
  @Test
  void cancelAdmissionUsesAcceptedCancelDecision() {
    final AdmissionResult result = admissions.admitCancel(cancelCommand());

    assertThat(result.decision()).isEqualTo(new AdmissionDecision.AcceptedCancel());
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT reservation_id FROM risk_service.admission_journal", UUID.class))
        .isNull();
  }

  @DisplayName("a different command cannot claim an existing FIX business identity")
  @Test
  void conflictingReplayIsStableConflict() {
    lifecycleTransactions.beginAdmission(validator.validate(command()));
    final NewOrderCommand conflicting =
        command().toBuilder().setCommandId(UUID.randomUUID().toString()).build();

    assertThatThrownBy(
            () -> lifecycleTransactions.beginAdmission(validator.validate(conflicting)))
        .isInstanceOf(AdmissionConflictException.class);
  }

  @DisplayName("same command identity with changed content is a stable conflict")
  @Test
  void changedSameCommandIsConflict() {
    final NewOrderCommand original = command();
    lifecycleTransactions.beginAdmission(validator.validate(original));
    final NewOrderCommand changed = original.toBuilder().setClOrdId("CL-CHANGED").build();

    assertThatThrownBy(() -> lifecycleTransactions.beginAdmission(validator.validate(changed)))
        .isInstanceOf(AdmissionConflictException.class);
  }

  @DisplayName(
      "account failure leaves the pending saga retryable and performs no terminal outbox insert")
  @Test
  void accountFailureLeavesPendingSaga() {
    account.fail = true;

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(AdmissionUnavailableException.class);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT state FROM risk_service.admission_journal", String.class))
        .isEqualTo("PENDING");
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isZero();
  }

  @DisplayName(
      "an unnormalized Account validation cannot issue a terminal rejection after journaling")
  @Test
  void unexpectedAccountValidationKeepsPendingForReconciliation() {
    final String privateDetail = "private account schema=restricted_reservations";
    final AdmissionValidationException unexpected =
        new AdmissionValidationException(AdmissionFailure.invalidCommand(privateDetail));
    unexpected.initCause(new IllegalStateException("internal reservation key=secret"));
    account.failure = unexpected;

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(AdmissionAccountFailureException.class)
        .isNotInstanceOf(AdmissionValidationException.class)
        .satisfies(
            failure -> {
              final StringWriter stackTrace = new StringWriter();
              failure.printStackTrace(new PrintWriter(stackTrace));
              assertThat(stackTrace.toString())
                  .contains("underlying failure type: IllegalStateException")
                  .doesNotContain(privateDetail, "internal reservation key=secret");
              assertThat(failure.getCause().getCause()).isNull();
            });
    assertThat(jdbcTemplate.queryForObject(
        "SELECT state FROM risk_service.admission_journal", String.class))
        .isEqualTo("PENDING");
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();
  }

  @DisplayName("Account INVALID_ARGUMENT is durable REJECTED before a terminal admission reply")
  @Test
  void accountInvalidArgumentFinalizesBeforeTerminalReply() throws Exception {
    final AtomicInteger remoteCalls = new AtomicInteger();
    final String remoteDetail = "internal account schema=private_reservations";
    final Server server = invalidArgumentAccountServer(remoteCalls, remoteDetail);
    try (GrpcAccountReservationClient client = accountClient(server)) {
      final OrderAdmissionApplicationService actual =
          new OrderAdmissionApplicationService(
              validator, lifecycleTransactions, client, new NoopAdmissionBackpressurePolicy());
      final NewOrderCommand submitted = command();
      final OrderAdmissionGrpcService riskGrpc = new OrderAdmissionGrpcService(actual, clock);
      final UnaryObserver<OrderAdmissionResponse> first = new UnaryObserver<>();
      riskGrpc.submitNewOrder(submitted, first);
      assertThat(first.error()).isNull();
      assertThat(first.completed()).isTrue();
      assertThat(first.value().hasRejected()).isTrue();
      assertThat(first.value().getRejected().getCommandId()).isEqualTo(submitted.getCommandId());
      assertThat(first.value().getRejected().getOrderId()).isEqualTo(submitted.getOrderId());
      assertThat(first.value().getRejected().getAccountId()).isEqualTo(submitted.getAccountId());
      assertThat(first.value().getRejected().getInstrument()).isEqualTo(submitted.getInstrument());
      assertThat(first.value().getRejected().getReasonDetail())
          .isEqualTo("INVALID_COMMAND: account reservation command was invalid");
      assertThat(first.value().getRejected().getMetadata().getEventId())
          .isEqualTo(submitted.getCommandId());

      final AdmissionResult rejected =
          actual.findOutcome(UUID.fromString(submitted.getCommandId())).orElseThrow();
      assertThat(rejected.commandId().toString()).isEqualTo(submitted.getCommandId());
      assertThat(rejected.state()).isEqualTo(AdmissionState.REJECTED);
      assertThat(rejected.reasonCode()).isEqualTo("INVALID_COMMAND");
      assertThat(rejected.reasonDetail()).isEqualTo("account reservation command was invalid");
      assertThat(rejected.reasonDetail()).doesNotContain(remoteDetail);
      assertThat(actual.findOutcome(UUID.fromString(submitted.getCommandId())))
          .contains(rejected);
      assertThat(jdbcTemplate.queryForObject(
          "SELECT state FROM risk_service.admission_journal", String.class))
          .isEqualTo("REJECTED");
      assertThat(jdbcTemplate.queryForObject(
          "SELECT version FROM risk_service.admission_journal", Long.class))
          .isEqualTo(1L);
      assertThat(jdbcTemplate.queryForObject(
          "SELECT reason_code FROM risk_service.admission_journal", String.class))
          .isEqualTo("INVALID_COMMAND");
      assertThat(jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();

      final UnaryObserver<GetAdmissionOutcomeResponse> outcome = new UnaryObserver<>();
      riskGrpc.getAdmissionOutcome(
          GetAdmissionOutcomeRequest.newBuilder().setCommandId(submitted.getCommandId()).build(),
          outcome);
      assertThat(outcome.error()).isNull();
      assertThat(outcome.value().getStatus())
          .isEqualTo(AdmissionOutcomeStatus.ADMISSION_OUTCOME_STATUS_REJECTED);
      assertThat(outcome.value().getReasonCode()).isEqualTo("INVALID_COMMAND");
      assertThat(outcome.value().getReasonDetail())
          .isEqualTo("account reservation command was invalid");

      final UnaryObserver<OrderAdmissionResponse> replay = new UnaryObserver<>();
      riskGrpc.submitNewOrder(submitted, replay);
      assertThat(replay.error()).isNull();
      assertThat(replay.value()).isEqualTo(first.value());
      assertThat(remoteCalls.get()).isEqualTo(1);
    } finally {
      server.shutdownNow();
      assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @DisplayName("pending Account INVALID_ARGUMENT recovery finalizes rejection exactly once")
  @Test
  void pendingAccountInvalidArgumentRecoveryFinalizesOnce() throws Exception {
    final NewOrderCommand submitted = command();
    final AdmissionCommand validated = validator.validate(submitted);
    lifecycleTransactions.beginAdmission(validated);
    jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms = 0");
    final AtomicInteger remoteCalls = new AtomicInteger();
    final Server server =
        invalidArgumentAccountServer(remoteCalls, "internal account storage detail");

    try (GrpcAccountReservationClient client = accountClient(server)) {
      final PendingAdmissionRecovery actualRecovery =
          new PendingAdmissionRecovery(journal, client, lifecycleTransactions, clock);

      assertThat(actualRecovery.recover()).isEqualTo(1);
      assertThat(admissions.findOutcome(UUID.fromString(submitted.getCommandId())))
          .get()
          .satisfies(
              result -> {
                assertThat(result.state()).isEqualTo(AdmissionState.REJECTED);
                assertThat(result.reasonCode()).isEqualTo("INVALID_COMMAND");
                assertThat(result.reasonDetail())
                    .isEqualTo("account reservation command was invalid");
              });
      assertThat(jdbcTemplate.queryForObject(
          "SELECT version FROM risk_service.admission_journal", Long.class))
          .isEqualTo(1L);
      assertThat(jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();
      assertThat(actualRecovery.recover()).isZero();
      assertThat(remoteCalls.get()).isEqualTo(1);
    } finally {
      server.shutdownNow();
      assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @DisplayName("a failed Risk terminal transaction cannot report a final Account rejection")
  @Test
  void accountRejectionFinalizationFailureRemainsPendingForRecovery() throws Exception {
    final NewOrderCommand submitted = command();
    final Server server =
        invalidArgumentAccountServer(new AtomicInteger(), "internal account storage detail");
    try (GrpcAccountReservationClient client = accountClient(server)) {
      final AdmissionJournalRepository failingJournal =
          new JdbcAdmissionJournalRepository(jdbcTemplate) {
            @Override
            public void update(AdmissionJournalEntry entry, long expectedVersion) {
              throw new IllegalStateException("simulated terminal journal failure");
            }
          };
      final AdmissionLifecycleTransactions failingTransactions =
          new AdmissionLifecycleTransactions(
              failingJournal,
              new JdbcOutboxRepository(jdbcTemplate),
              new AdmissionOutboxFactory("matching.commands", clock),
              routingResolver,
              clock,
              transactionTemplate);
      final OrderAdmissionApplicationService failingAdmission =
          new OrderAdmissionApplicationService(
              validator, failingTransactions, client, new NoopAdmissionBackpressurePolicy());

      assertThatThrownBy(() -> failingAdmission.admit(submitted))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("simulated terminal journal failure");
      assertThat(jdbcTemplate.queryForObject(
          "SELECT state FROM risk_service.admission_journal", String.class))
          .isEqualTo("PENDING");
      assertThat(jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();

      jdbcTemplate.update(
          "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms ="
              + " 0");
      final PendingAdmissionRecovery actualRecovery =
          new PendingAdmissionRecovery(journal, client, lifecycleTransactions, clock);
      assertThat(actualRecovery.recover()).isEqualTo(1);
      assertThat(admissions.findOutcome(UUID.fromString(submitted.getCommandId())))
          .get()
          .extracting(AdmissionResult::state)
          .isEqualTo(AdmissionState.REJECTED);
      assertThat(jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM risk_service.outbox", Integer.class)).isZero();
    } finally {
      server.shutdownNow();
      assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  private Server invalidArgumentAccountServer(AtomicInteger remoteCalls, String remoteDetail)
      throws Exception {
    return ServerBuilder.forPort(0)
        .addService(new AccountReservationServiceGrpc.AccountReservationServiceImplBase() {
          @Override
          public void reserve(
              ReservationCommand request,
              StreamObserver<AccountLifecycleEvent> observer) {
            remoteCalls.incrementAndGet();
            observer.onError(
                Status.INVALID_ARGUMENT.withDescription(remoteDetail).asRuntimeException());
          }
        })
        .build()
        .start();
  }

  private GrpcAccountReservationClient accountClient(Server server) {
    return new GrpcAccountReservationClient(
        new GrpcProperties(
            new GrpcProperties.GrpcTargetsProperties(
                "localhost:" + server.getPort(), "localhost:0")));
  }

  private static final class UnaryObserver<T> implements StreamObserver<T> {
    private T value;
    private Throwable error;
    private boolean completed;

    @Override
    public void onNext(T next) {
      value = next;
    }

    @Override
    public void onError(Throwable failure) {
      error = failure;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }

    private T value() {
      return value;
    }

    private Throwable error() {
      return error;
    }

    private boolean completed() {
      return completed;
    }
  }

  @DisplayName("account invariant failure remains distinct from an unavailable dependency")
  @Test
  void accountInvariantRemainsDistinct() {
    account.failure =
        new AdmissionInvariantException(new IllegalStateException("account invariant"));

    assertThatThrownBy(() -> admissions.admit(command()))
        .isInstanceOf(AdmissionInvariantException.class)
        .isNotInstanceOf(AdmissionUnavailableException.class);
  }

  @DisplayName("pending admission recovery retries the account call and finalizes once")
  @Test
  void recoversPendingAdmissionAfterAccountOutage() {
    account.fail = true;
    final NewOrderCommand command = command();

    assertThatThrownBy(() -> admissions.admit(command))
        .isInstanceOf(AdmissionUnavailableException.class);
    jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms = 0");

    account.fail = false;
    routingResolver.partition = 11;
    assertThat(recovery.recover()).isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT state FROM risk_service.admission_journal", String.class))
        .isEqualTo("ACCEPTED");
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT routing_partition FROM risk_service.admission_journal", Integer.class))
        .isEqualTo(7);
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM risk_service.outbox", Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT kafka_partition_id FROM risk_service.outbox", Integer.class))
        .isEqualTo(7);
    assertThat(routingResolver.calls).isEqualTo(1);
    assertThat(recovery.recover()).isZero();
  }

  @DisplayName("pending recovery reuses its durable artifact route without resolver recomputation")
  @Test
  void pendingRecoveryPreservesArtifactRoute() {
    final AdmissionCommand persistedCommand = new OrderAdmissionValidator().validate(command());
    final AdmissionDeliveryRoute persistedRoute =
        AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, 7);
    final AdmissionJournalEntry pending =
        AdmissionJournalEntry.pending(persistedCommand, persistedRoute, 100L);
    assertThat(journal.insert(pending)).isTrue();
    jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms = 0");

    routingResolver.fail = true;
    assertThat(recovery.recover()).isEqualTo(1);
    final AdmissionJournalEntry recovered =
        journal.findByCommandId(persistedCommand.identity().commandId().value()).orElseThrow();

    assertThat(recovered.route()).isEqualTo(persistedRoute);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT artifact_content_sha256 FROM risk_service.admission_journal", String.class))
        .isEqualTo(ARTIFACT_IDENTITY.contentSha256());
    assertThat(routingResolver.calls).isZero();
  }

  @DisplayName("recovery isolates one failed row and retries it on a later pass")
  @Test
  void recoveryFailureDoesNotBlockOtherPendingAdmissions() {
    final NewOrderCommand first = command();
    final NewOrderCommand second =
        first.toBuilder()
            .setCommandId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c40")
            .setOrderId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c41")
            .setClOrdId("CL-2")
            .build();
    lifecycleTransactions.beginAdmission(validator.validate(first));
    lifecycleTransactions.beginAdmission(validator.validate(second));
    jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms = 0");

    account.failuresRemaining = 1;
    assertThat(recovery.recover()).isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'ACCEPTED'",
                Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'PENDING'",
                Integer.class))
        .isEqualTo(1);

    assertThat(recovery.recover()).isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'PENDING'",
                Integer.class))
        .isZero();
  }

  @DisplayName("transport-independent validation rejects each invalid command shape")
  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidCommands")
  void validatesCommandTable(String caseName, NewOrderCommand invalid, String reasonCode) {
    assertThatThrownBy(() -> new OrderAdmissionValidator().validate(invalid))
        .isInstanceOf(AdmissionValidationException.class)
        .satisfies(
            error ->
                assertThat(((AdmissionValidationException) error).reasonCode())
                    .isEqualTo(reasonCode));
  }

  @Test
  void preservesCancelTradingDayFailureDetail() {
    final CancelOrderCommand invalid =
        CancelOrderCommand.newBuilder()
            .setCommandId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d")
            .setOrderId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3e")
            .setAccountId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3f")
            .setInstrument(
                VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build())
            .setSide(Side.SIDE_BUY)
            .setOrigClOrdId("ORIG-1")
            .setClOrdId("CL-1")
            .setSenderCompId("SENDER")
            .setTargetCompId("TARGET")
            .setTradingDay(
                TradingDay.newBuilder().setIsoDate("").build())
            .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
            .build();

    assertThatThrownBy(() -> new OrderAdmissionValidator().validateCancel(invalid))
        .isInstanceOf(AdmissionValidationException.class)
        .hasMessage("INVALID_COMMAND: trading_day must be ISO-8601");
  }

  private static Stream<Arguments> invalidCommands() {
    final NewOrderCommand base =
        NewOrderCommand.newBuilder()
            .setCommandId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d")
            .setOrderId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3e")
            .setAccountId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3f")
            .setInstrument(
                VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build())
            .setSide(Side.SIDE_BUY)
            .setQuantity(
                ShareQuantity.newBuilder()
                    .setShares(10)
                    .build())
            .setLimitPrice(
                TwdPrice.newBuilder().setUnits(100).build())
            .setOrderType(OrderType.ORDER_TYPE_LIMIT)
            .setTif(TimeInForce.TIME_IN_FORCE_ROD)
            .setCurrency(Currency.CURRENCY_TWD)
            .setTradingDay(
                TradingDay.newBuilder()
                    .setIsoDate("2026-07-28")
                    .build())
            .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
            .setSenderCompId("SENDER")
            .setTargetCompId("TARGET")
            .setClOrdId("CL-1")
            .build();
    return Stream.of(
        Arguments.of(
            "bad command id", base.toBuilder().setCommandId("bad").build(), "INVALID_COMMAND"),
        Arguments.of(
            "unsupported venue",
            base.toBuilder()
                .setInstrument(
                    VenueInstrument.newBuilder().setVenueMic("XNAS").setSymbol("2330").build())
                .build(),
            "INVALID_INSTRUMENT"),
        Arguments.of(
            "zero quantity",
            base.toBuilder()
                .setQuantity(
                    ShareQuantity.newBuilder()
                        .setShares(0)
                        .build())
                .build(),
            "INVALID_COMMAND"),
        Arguments.of(
            "pre-open session",
            base.toBuilder().setSessionState(SessionState.SESSION_STATE_PRE_OPEN).build(),
            "UNSUPPORTED_SESSION"),
        Arguments.of(
            "zero limit",
            base.toBuilder()
                .setLimitPrice(
                    TwdPrice.newBuilder().setUnits(0).build())
                .build(),
            "INVALID_COMMAND"));
  }

  private NewOrderCommand command() {
    return NewOrderCommand.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setSchemaVersion("v2")
                .setEventId(UUID.randomUUID().toString())
                .setCreatedAtUnixMs(clock.millis())
                .build())
        .setCommandId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d")
        .setOrderId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3e")
        .setAccountId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3f")
        .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build())
        .setSide(Side.SIDE_BUY)
        .setQuantity(
            ShareQuantity.newBuilder().setShares(10).build())
        .setLimitPrice(
            TwdPrice.newBuilder().setUnits(1000000).build())
        .setOrderType(OrderType.ORDER_TYPE_LIMIT)
        .setTif(TimeInForce.TIME_IN_FORCE_ROD)
        .setCurrency(Currency.CURRENCY_TWD)
        .setTradingDay(
            TradingDay.newBuilder()
                .setIsoDate("2026-07-28")
                .build())
        .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
        .setSenderCompId("SENDER")
        .setTargetCompId("TARGET")
        .setClOrdId("CL-1")
        .build();
  }

  private CancelOrderCommand cancelCommand() {
    return CancelOrderCommand.newBuilder()
        .setCommandId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d")
        .setOrderId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3e")
        .setAccountId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3f")
        .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build())
        .setSide(Side.SIDE_BUY)
        .setOrigClOrdId("ORIG-1")
        .setClOrdId("CXL-1")
        .setSenderCompId("SENDER")
        .setTargetCompId("TARGET")
        .setTradingDay(
            TradingDay.newBuilder()
                .setIsoDate("2026-07-28")
                .build())
        .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
        .build();
  }

  private AdmissionLifecycleTransactions concurrentBeginTransactions() {
    final CyclicBarrier inserts = new CyclicBarrier(2);
    final AdmissionJournalRepository racingJournal =
        new JdbcAdmissionJournalRepository(jdbcTemplate) {
          @Override
          public boolean insert(AdmissionJournalEntry entry) {
            try {
              inserts.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("concurrent insert interrupted", interrupted);
            } catch (BrokenBarrierException | TimeoutException failure) {
              throw new IllegalStateException("both admissions must reach JDBC insert", failure);
            }
            return super.insert(entry);
          }
        };
    return new AdmissionLifecycleTransactions(
        racingJournal,
        new JdbcOutboxRepository(jdbcTemplate),
        new AdmissionOutboxFactory("matching.commands", clock),
        routingResolver,
        clock,
        transactionTemplate);
  }

  private AdmissionLifecycleTransactions coordinatedFinalizers() {
    return coordinatedFinalizers(null, null);
  }

  private AdmissionLifecycleTransactions coordinatedFinalizers(
      AdmissionState preferredWinner, CountDownLatch firstCommitted) {
    return new AdmissionLifecycleTransactions(
        new CoordinatedJournalRepository(journal, preferredWinner, firstCommitted),
        new JdbcOutboxRepository(jdbcTemplate),
        new AdmissionOutboxFactory("matching.commands", clock),
        routingResolver, clock, transactionTemplate);
  }

  private static boolean beginWithoutConflict(
      AdmissionLifecycleTransactions transactions, AdmissionCommand command) {
    try {
      transactions.beginAdmission(command);
      return true;
    } catch (AdmissionConflictException conflict) {
      return false;
    }
  }

  /** Coordinates two JDBC revisions without replacing the real persistence adapter. */
  private static final class CoordinatedJournalRepository implements AdmissionJournalRepository {
    private final AdmissionJournalRepository delegate;
    private final AdmissionState preferredWinner;
    private final CountDownLatch firstCommitted;
    private final CyclicBarrier updates = new CyclicBarrier(2);

    private CoordinatedJournalRepository(
        AdmissionJournalRepository delegate,
        AdmissionState preferredWinner,
        CountDownLatch firstCommitted) {
      this.delegate = delegate;
      this.preferredWinner = preferredWinner;
      this.firstCommitted = firstCommitted;
    }

    @Override
    public Optional<AdmissionJournalEntry> findByCommandId(UUID commandId) {
      return delegate.findByCommandId(commandId);
    }

    @Override
    public Optional<AdmissionJournalEntry> findByBusinessKey(AdmissionCommand command) {
      return delegate.findByBusinessKey(command);
    }

    @Override
    public boolean insert(AdmissionJournalEntry entry) {
      return delegate.insert(entry);
    }

    @Override
    public void update(AdmissionJournalEntry entry, long expectedVersion) {
      try {
        updates.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("concurrent admission test interrupted", interrupted);
      } catch (BrokenBarrierException | TimeoutException failure) {
        throw new IllegalStateException("both finalizers must read PENDING first", failure);
      }
      if (firstCommitted != null && entry.lifecycle().state() != preferredWinner) {
        try {
          if (!firstCommitted.await(12, TimeUnit.SECONDS)) {
            throw new IllegalStateException("preferred terminal finalizer did not finish");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("terminal finalizer ordering interrupted", interrupted);
        }
      }
      delegate.update(entry, expectedVersion);
    }

    @Override
    public List<AdmissionJournalEntry> findPendingBefore(Instant cutoff, int limit) {
      return delegate.findPendingBefore(cutoff, limit);
    }
  }

  @Configuration
  @EnableTransactionManagement(proxyTargetClass = true)
  static class TestConfiguration {
    @Bean
    DriverManagerDataSource dataSource() {
      final DriverManagerDataSource dataSource = PostgresTestDatabase.create("risk-service");
      Flyway.configure()
          .dataSource(dataSource)
          .schemas("risk_service")
        .defaultSchema("risk_service")
        .locations("classpath:db/migration/risk-service")
          .load()
          .migrate();
      return dataSource;
    }

    @Bean
    JdbcTemplate jdbcTemplate(DriverManagerDataSource dataSource) {
      return new JdbcTemplate(dataSource);
    }

    @Bean
    PlatformTransactionManager transactionManager(DriverManagerDataSource dataSource) {
      return new DataSourceTransactionManager(dataSource);
    }

    @Bean
    TransactionTemplate transactionTemplate(PlatformTransactionManager manager) {
      final TransactionTemplate template = new TransactionTemplate(manager);
      template.setTimeout(8);
      return template;
    }

    @Bean
    Clock clock() {
      return Clock.fixed(Instant.parse("2026-07-28T01:00:00Z"), ZoneOffset.UTC);
    }

    @Bean
    AdmissionJournalRepository journalRepository(JdbcTemplate jdbcTemplate) {
      return new JdbcAdmissionJournalRepository(jdbcTemplate);
    }

    @Bean
    OutboxRepository outboxRepository(JdbcTemplate jdbcTemplate) {
      return new JdbcOutboxRepository(jdbcTemplate);
    }

    @Bean
    TestAccountReservationClient accountReservationClient() {
      return new TestAccountReservationClient();
    }

    @Bean
    TestAdmissionRoutingPolicyResolver routingPolicyResolver() {
      return new TestAdmissionRoutingPolicyResolver();
    }

    @Bean
    AdmissionOutboxFactory admissionOutboxFactory(Clock clock) {
      return new AdmissionOutboxFactory("matching.commands", clock);
    }

    @Bean
    AdmissionBackpressurePolicy admissionBackpressurePolicy() {
      return new NoopAdmissionBackpressurePolicy();
    }

    @Bean
    AdmissionLifecycleTransactions admissionLifecycleTransactions(
        AdmissionJournalRepository journal,
        OutboxRepository outbox,
        AdmissionOutboxFactory events,
        TestAdmissionRoutingPolicyResolver routingResolver,
        Clock clock,
        TransactionTemplate transactionTemplate) {
      return new AdmissionLifecycleTransactions(
          journal, outbox, events, routingResolver, clock, transactionTemplate);
    }

    @Bean
    OrderAdmissionApplicationService admissions(
        AdmissionLifecycleTransactions lifecycleTransactions,
        TestAccountReservationClient account,
        AdmissionBackpressurePolicy backpressure) {
      return new OrderAdmissionApplicationService(
          new OrderAdmissionValidator(),
          lifecycleTransactions,
          account,
          backpressure);
    }

    @Bean
    PendingAdmissionRecovery pendingAdmissionRecovery(
        AdmissionJournalRepository journal,
        TestAccountReservationClient account,
        AdmissionLifecycleTransactions lifecycleTransactions,
        Clock clock) {
      return new PendingAdmissionRecovery(journal, account, lifecycleTransactions, clock);
    }
  }

  static final class TestAccountReservationClient implements AccountReservationClient {
    private boolean fail;
    private int failuresRemaining;
    private int calls;
    private RuntimeException failure;

    @Override
    public ReservationOutcome reserve(AdmissionCommand command) {
      calls++;
      if (fail || failuresRemaining > 0) {
        failuresRemaining--;
        throw new IllegalStateException("simulated account outage");
      }
      if (failure != null) {
        throw failure;
      }
      return ReservationOutcome.accepted(UUID.randomUUID());
    }
  }

  static final class TestAdmissionRoutingPolicyResolver
      implements AdmissionRoutingPolicyResolver {
    private int partition = 7;
    private int calls;
    private String lastSymbol;
    private boolean fail;
    private AdmissionDeliveryRoute routeOverride;

    @Override
    public AdmissionDeliveryRoute resolve(AdmissionCommand command, Instant at) {
      if (fail) {
        throw new AdmissionValidationException(
            AdmissionFailure.routingPolicyUnavailable("test policy is unavailable"));
      }
      calls++;
      lastSymbol = command.order().instrument().symbol().value();
      return routeOverride != null
          ? routeOverride
          : AdmissionDeliveryRoute.assigned(
              ARTIFACT_IDENTITY, ROUTING_ALGORITHM_VERSION, partition);
    }

    private void reset() {
      partition = 7;
      calls = 0;
      lastSymbol = null;
      fail = false;
      routeOverride = null;
    }
  }
}
