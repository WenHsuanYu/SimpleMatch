package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.DefaultTransactionDefinition;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcProjectionStoreTest {
  private static final String ORDER_ID =
      "0198a001-0000-7000-8000-000000000002";
  private static final String ACCOUNT_ID =
      "0198a001-0000-7000-8000-000000000003";
  private static final String FIRST_COMMAND_ID =
      "0198a001-0000-7000-8000-000000000001";
  private static final String LATER_COMMAND_ID =
      "0198a001-0000-7000-8000-000000000004";

  private ProjectionStore store;
  private JdbcTemplate jdbc;
  private DataSourceTransactionManager transactionManager;
  private TransactionStatus fixtureTransaction;
  private QueryRuntimeTestDatabase database;

  @BeforeAll
  void startRuntimeDatabase() throws Exception {
    database = new QueryRuntimeTestDatabase();
    try {
      database.install();
    } catch (Exception | Error failure) {
      try {
        database.close();
      } catch (RuntimeException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      } finally {
        database = null;
      }
      throw failure;
    }
  }

  @AfterAll
  void closeRuntimeDatabase() {
    if (database != null) {
      database.close();
    }
  }

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = database.source(Principal.QUERY_RUNTIME);
    jdbc = new JdbcTemplate(dataSource);
    assertThat(jdbc.queryForObject("SELECT current_user", String.class))
        .isEqualTo(Principal.QUERY_RUNTIME.role());
    store = new JdbcProjectionStore(jdbc, MatchingTopologyProfile.FIVE_PARTITIONS);
    transactionManager = new DataSourceTransactionManager(dataSource);
    fixtureTransaction = transactionManager.getTransaction(new DefaultTransactionDefinition());
  }

  @AfterEach
  void rollBackFixture() {
    if (fixtureTransaction != null && !fixtureTransaction.isCompleted()) {
      transactionManager.rollback(fixtureTransaction);
    }
  }

  @Test
  void preservesAccountReasonWithoutConsumerSideTruncation() {
    final AccountLifecycleEvent account = accountEvent().toBuilder()
        .setReasonCode("R".repeat(255))
        .setReasonDetail("詳細原因".repeat(300))
        .build();
    store.projectAccountLifecycle(
        validated(account), source("account.lifecycle", 0, 0L, 200L));

    assertThat(store.findAccountSummary(ACCOUNT_ID)).isPresent().get()
        .satisfies(summary -> {
          assertThat(summary.accountId()).isEqualTo(ACCOUNT_ID);
          assertThat(summary.reason()).isNotNull();
          assertThat(summary.reason().code()).isEqualTo(account.getReasonCode());
          assertThat(summary.reason().detail()).isEqualTo(account.getReasonDetail());
        });
  }

  @Test
  void roundTripsUuidOrderAndExecutionIdentitiesAfterTrade() throws Exception {
    final String takerOrderId = "0198a001-0000-7000-8000-000000000005";
    final String topicId = "trade-fixture-topic";
    store.pinAndLoadMatchingPartitions(topicId, Set.of(0));
    store.projectVerifiedMatching(matchingEvent(FIRST_COMMAND_ID, 0L),
        source("matching.events", 0, 0L, 100L), readPosition(topicId, 0L, 0L));
    final MatchingEvent next = matchingEvent(LATER_COMMAND_ID, 1L).event();
    final TradeLeg maker = TradeLeg.newBuilder()
        .setOrderId(ORDER_ID).setAccountId(ACCOUNT_ID).setSide(Side.SIDE_BUY)
        .setCumulativeQuantityShares(10).setAveragePriceUnits(100_000)
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED).build();
    final long executedAtUnixMs = 1_786_410_000_456L;
    final MatchingEvent traded = next.toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
        .setTradeExecuted(TradeExecuted.newBuilder()
            .setInstrument(next.getOrderRested().getInstrument())
            .setMaker(maker)
            .setTaker(maker.toBuilder().setOrderId(takerOrderId).setSide(Side.SIDE_SELL))
            .setAggressorSide(Side.SIDE_SELL).setQuantityShares(10).setPriceUnits(100_000)
            .setExecutedAtUnixMs(executedAtUnixMs))
        .build();
    final FinalMatchingEventEnvelope envelope =
        FinalMatchingEventEnvelope.parse(traded.toByteArray());
    store.projectVerifiedMatching(envelope, source("matching.events", 0, 1L, 101L),
        readPosition(topicId, 1L, 1L));
    final var makerExecutions = store.findExecutions(ORDER_ID);
    final var takerExecutions = store.findExecutions(takerOrderId);
    store.projectVerifiedMatching(envelope, source("matching.events", 0, 2L, 102L),
        readPosition(topicId, 2L, 2L));

    assertThat(store.findOrder(ORDER_ID)).isPresent().get()
        .satisfies(order -> {
          assertThat(order.state()).isEqualTo("FILLED");
          assertThat(order.source().tradingDay()).isEqualTo(LocalDate.of(2026, 8, 11));
        });
    assertThat(store.findExecutions(ORDER_ID)).isEqualTo(makerExecutions).singleElement()
        .satisfies(execution -> {
          assertThat(execution.tradeId()).hasSize(40);
          assertThat(execution.order().orderId()).isEqualTo(ORDER_ID);
          assertThat(execution.order().accountId()).isEqualTo(ACCOUNT_ID);
          assertThat(execution.source().executedAtUnixMs()).isEqualTo(executedAtUnixMs);
          assertThat(execution.source().tradingDay()).isEqualTo(LocalDate.of(2026, 8, 11));
        });
    assertThat(store.findExecutions(takerOrderId)).isEqualTo(takerExecutions).hasSize(1);
    assertThat(store.findOrder(takerOrderId)).isPresent().get()
        .satisfies(order -> assertThat(order.state()).isEqualTo("FILLED"));
    assertThat(store.freshness().partitions()).singleElement()
        .extracting(QueryFreshness.PartitionFreshness::lastProcessedOffset)
        .isEqualTo(2L);
  }

  @Test
  void applicationTransactionRollsBackInboxAndModelWhenCheckpointWriteFails() {
    // The production interceptor must own this transaction, including its real rollback.
    transactionManager.rollback(fixtureTransaction);
    final var migrator = new JdbcTemplate(database.source(Principal.QUERY_MIGRATOR));
    migrator.execute("ALTER TABLE query_service.projection_checkpoint "
        + "ADD CONSTRAINT query_jdbc_test_checkpoint_failure "
        + "CHECK (source_topic <> 'matching.events' OR last_processed_offset = -1)");
    final String dropConstraint = "ALTER TABLE query_service.projection_checkpoint "
        + "DROP CONSTRAINT query_jdbc_test_checkpoint_failure";
    try {
      final ProjectionApplicationService application = transactionalApplicationService();
      application.pinAndLoadMatchingPartitions("rollback-fixture-topic", Set.of(0));

      assertThatThrownBy(() -> application.projectVerifiedMatching(
          matchingEvent(FIRST_COMMAND_ID, 0L), source("matching.events", 0, 0L, 100L),
          readPosition("rollback-fixture-topic", 0L, 0L)))
          .isInstanceOf(DataIntegrityViolationException.class)
          .hasMessageContaining("query_jdbc_test_checkpoint_failure");

      assertThat(store.findOrder(ORDER_ID)).isEmpty();
      assertThat(store.freshness().partitions()).isEmpty();
      assertThat(jdbc.queryForObject(
          "SELECT COUNT(*) FROM query_service.projection_inbox", Long.class)).isZero();
      assertThat(application.pinAndLoadMatchingPartitions("rollback-fixture-topic", Set.of(0)))
          .isEqualTo(Map.of(0, 0L));
    } catch (RuntimeException | Error failure) {
      try {
        migrator.execute(dropConstraint);
        clearCommittedFixture();
      } catch (RuntimeException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
      throw failure;
    }
    migrator.execute(dropConstraint);
    clearCommittedFixture();
  }

  @Test
  void equivalentAccountDuplicateAdvancesTransportProgressWithoutSecondProjection() {
    final AccountLifecycleEvent first = accountEvent();
    store.projectAccountLifecycle(
        validated(first), source("account.lifecycle", 0, 0L, 200L));

    store.projectAccountLifecycle(
        validated(first), source("account.lifecycle", 0, 1L, 201L));

    final AccountLifecycleEvent next =
        first.toBuilder()
            .setMetadata(
                first.getMetadata().toBuilder()
                    .setEventId("0198a001-0000-7000-8000-000000000011")
                    .setCreatedAtUnixMs(202L))
            .setReservedNotionalUnits(2_000L)
            .build();
    store.projectAccountLifecycle(
        validated(next), source("account.lifecycle", 0, 2L, 202L));

    assertThat(store.findAccountSummary(ACCOUNT_ID))
        .isPresent()
        .get()
        .satisfies(summary -> {
          assertThat(summary.reserved().notionalUnits()).isEqualTo(2_000L);
          assertThat(summary.reason()).isNull();
        });
    assertThat(store.freshness().partitions())
        .singleElement()
        .extracting(QueryFreshness.PartitionFreshness::lastProcessedOffset)
        .isEqualTo(2L);
  }

  @Test
  void capacityRejectsInvalidRevisionsWithoutCommittingInboxOrCheckpoint() {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    final var first = accountEvent().toBuilder()
        .clearOrderId().clearState().clearReservedNotionalUnits()
        .setCapacity(AccountCapacitySnapshot.newBuilder()
            .setTradingDay("2026-08-11")
            .setRevision(4).setApprovedNotional("10000.0000")
            .setReservedNotional("1000.0000").setUtilizedNotional("0.0000")
            .setAvailableNotional("9000.0000")).build();
    final var account = UUID.fromString(ACCOUNT_ID);
    final var day = LocalDate.of(2026, 8, 11);
    try {
      application.projectAccountLifecycle(validated(first),
          source("account.lifecycle", 0, 0, 200));
      application.projectAccountLifecycle(validated(first),
          source("account.lifecycle", 0, 1, 201));
      final var before = store.findAccountCapacity(account, day);
      final var freshness = store.freshness();
      assertThat(before).isPresent();
      for (long revision : List.of(3L, 4L, 6L)) {
        final var invalid = first.toBuilder()
            .setMetadata(first.getMetadata().toBuilder().setEventId(UUID.randomUUID().toString()))
            .setCapacity(first.getCapacity().toBuilder().setRevision(revision)
                .setReservedNotional("2000.0000").setAvailableNotional("8000.0000")).build();
        assertThatThrownBy(() -> application.projectAccountLifecycle(
            validated(invalid), source("account.lifecycle", 0, 2, 202)))
            .isInstanceOf(IllegalStateException.class);
        assertThat(store.findAccountCapacity(account, day)).isEqualTo(before);
        assertThat(store.freshness()).isEqualTo(freshness);
        assertThat(jdbc.queryForList("SELECT event_id FROM query_service.projection_inbox",
            String.class)).containsExactly(first.getMetadata().getEventId());
      }
      store.markAccountRecoveryRequired(source("account.lifecycle", 1, 0, 203));
      assertThat(store.freshness().partitions()).filteredOn(partition ->
          partition.partition() == 1).singleElement().satisfies(partition -> {
            assertThat(partition.lastProcessedOffset()).isEqualTo(-1L);
            assertThat(partition.recoveryState()).isEqualTo("GAP_DETECTED");
          });
    } finally {
      clearCommittedFixture();
    }
  }

  @Test
  void conflictingAccountDuplicateFailsClosed() {
    final AccountLifecycleEvent first = accountEvent();
    final AccountLifecycleEvent conflicting = first.toBuilder()
        .setReservedNotionalUnits(2_000L)
        .build();
    store.projectAccountLifecycle(
        validated(first), source("account.lifecycle", 0, 0L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    validated(conflicting), source("account.lifecycle", 0, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(first.getMetadata().getEventId());
  }

  @Test
  void equivalentAccountDuplicateFromDifferentTopicFailsClosed() {
    final ValidatedAccountLifecycleEvent first = validated(accountEvent());
    store.projectAccountLifecycle(first, source("account.lifecycle", 0, 0L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first, source("account.lifecycle.replayed", 0, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("different Kafka topic")
        .hasMessageContaining(first.eventId().toString());
  }

  @Test
  void equivalentAccountDuplicateFromDifferentPartitionFailsClosed() {
    final ValidatedAccountLifecycleEvent first = validated(accountEvent());
    store.projectAccountLifecycle(first, source("account.lifecycle", 0, 0L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first, source("account.lifecycle", 1, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("different Kafka partition")
        .hasMessageContaining(first.eventId().toString());
  }

  @Test
  void equivalentAccountDuplicateBeforeOriginalOffsetFailsClosed() {
    final ValidatedAccountLifecycleEvent first = validated(accountEvent());
    store.projectAccountLifecycle(first, source("account.lifecycle", 0, 5L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first, source("account.lifecycle", 0, 4L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("earlier Kafka offset")
        .hasMessageContaining(first.eventId().toString());
  }

  @Test
  void accountProjectionCannotMutateMatchingWithoutVerifiedAuthority() {
    final var account = accountEvent();
    final var matching = source("matching.events", 0, 0L, 100L);
    assertThatThrownBy(() -> store.projectAccountLifecycle(
        validated(account), matching)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.markAccountRecoveryRequired(matching))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(store.findAccountSummary(ACCOUNT_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM query_service.projection_inbox", Long.class)).isZero();
  }

  @Test
  void matchingCannotProjectWithoutReadAuthority() {
    assertThatThrownBy(() -> store.projectVerifiedMatching(
        matchingEvent(FIRST_COMMAND_ID, 2L), source("matching.events", 0, 2L, 100L), null))
        .isInstanceOf(NullPointerException.class);
    assertThat(store.findOrder(ORDER_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
  }

  @Test
  void matchingPinRejectsDifferentTopicInstanceEvenForDisjointAssignment() {
    assertThat(store.pinAndLoadMatchingPartitions("first-topic-id", Set.of(0))).isEqualTo(Map.of(0, 0L));
    assertThat(store.pinAndLoadMatchingPartitions("first-topic-id", Set.of(4))).isEqualTo(Map.of(4, 0L));
    assertThatThrownBy(() -> store.pinAndLoadMatchingPartitions("different-topic-id", Set.of(3)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(store.pinAndLoadMatchingPartitions("first-topic-id", Set.of(0))).isEqualTo(Map.of(0, 0L));
    assertThat(store.findOrder(ORDER_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
  }

  @Test
  void fifteenPartitionRecoveryRetainsCommittedEventAndRejectsLocalTopology() {
    transactionManager.rollback(fixtureTransaction);
    final String topicId = "source-topic-id";
    final var fifteen = new JdbcProjectionStore(
        jdbc, MatchingTopologyProfile.FIFTEEN_PARTITIONS);
    final var application = transactionalApplicationService(fifteen);
    final var event = matchingEvent(FIRST_COMMAND_ID, 0L, 14);
    final var source = source("matching.events", 14, 2L, 100L);
    final var position = readPosition(topicId, 14, 2L, 0L);
    try {
      assertThat(application.pinAndLoadMatchingPartitions(topicId, Set.of(14))).isEqualTo(Map.of(14, 0L));
      application.projectVerifiedMatching(event, source, position);
      application.projectVerifiedMatching(event, source, position);

      final var local = transactionalApplicationService(store);
      assertThatThrownBy(() -> local.pinAndLoadMatchingPartitions(topicId, Set.of(0)))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> local.projectVerifiedMatching(event, source, position))
          .isInstanceOf(IllegalArgumentException.class);
      final var recovered = new JdbcProjectionStore(
          jdbc, MatchingTopologyProfile.FIFTEEN_PARTITIONS);
      final var restarted = transactionalApplicationService(recovered);
      assertThatThrownBy(() -> restarted.pinAndLoadMatchingPartitions(topicId, Set.of(15)))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> restarted.pinAndLoadMatchingPartitions("another-topic-id", Set.of(13)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(restarted.pinAndLoadMatchingPartitions(topicId, Set.of(0, 14)))
          .isEqualTo(Map.of(0, 0L, 14, 3L));
      assertThat(recovered.findOrder(ORDER_ID)).isPresent().get()
          .satisfies(order -> assertThat(order.source().lastEventId()).isEqualTo(event.eventIdHex()));
      assertThat(recovered.freshness().partitions()).singleElement()
          .satisfies(progress -> {
            assertThat(progress.partition()).isEqualTo(14);
            assertThat(progress.lastProcessedOffset()).isEqualTo(2L);
            assertThat(progress.recoveryState()).isEqualTo("READY");
          });
      assertThat(jdbc.queryForList("SELECT event_id FROM query_service.projection_inbox",
          String.class)).containsExactly(event.eventIdHex());
    } finally {
      clearCommittedFixture();
    }
  }

  @Test
  void fifteenPartitionPinCannotExpandExistingLocalTopology() {
    assertThat(store.pinAndLoadMatchingPartitions("source-topic-id", Set.of(4))).isEqualTo(Map.of(4, 0L));
    final var fifteen = new JdbcProjectionStore(
        jdbc, MatchingTopologyProfile.FIFTEEN_PARTITIONS);
    assertThatThrownBy(() -> fifteen.pinAndLoadMatchingPartitions("source-topic-id", Set.of(14)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(store.pinAndLoadMatchingPartitions("source-topic-id", Set.of(4))).isEqualTo(Map.of(4, 0L));
  }

  @Test
  void pinnedMatchingHistoryCannotBeBypassedWithAnotherTopicOrPartition() {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    try {
      application.pinAndLoadMatchingPartitions("source-topic-id", Set.of(0));
      final var event = matchingEvent(FIRST_COMMAND_ID, 0L);
      for (var invalid : List.of(source("other.events", 0, 0L, 100L),
          source("matching.events", 5, 0L, 100L), source("matching.events", 1, 0L, 100L))) {
        assertThatThrownBy(() -> application.projectVerifiedMatching(
            event, invalid, readPosition("source-topic-id", 0L, 0L)))
            .isInstanceOf(IllegalArgumentException.class);
      }
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          event, source("matching.events", 0, 1L, 100L),
          readPosition("source-topic-id", 0L, 0L)))
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(jdbc.queryForObject(
          "SELECT COUNT(*) FROM query_service.projection_inbox", Long.class)).isZero();
      assertThat(store.findOrder(ORDER_ID)).isEmpty();
      assertThat(store.freshness().partitions()).isEmpty();
    } finally {
      clearCommittedFixture();
    }
  }

  @Test
  void pinFailsAtomicallyWhenAnyPartitionHasUnpinnedHistory() {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    try {
      jdbc.update("INSERT INTO query_service.projection_checkpoint "
          + "(source_topic, partition_id, last_processed_offset, recovery_state, "
          + "updated_at_unix_ms)"
          + " VALUES ('matching.events', 4, 0, 'READY', 100)");
      assertThatThrownBy(() -> application.pinAndLoadMatchingPartitions("source-topic-id", Set.of(0)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(jdbc.queryForList(
          "SELECT partition_id FROM query_service.projection_checkpoint", Integer.class))
          .containsExactly(4);
      assertThat(jdbc.queryForObject(
          "SELECT COUNT(*) FROM query_service.projection_checkpoint "
              + "WHERE source_topic_id IS NOT NULL", Long.class)).isZero();
    } finally {
      clearCommittedFixture();
    }
  }

  @Test
  void verifiedCheckpointRequiresExactRetryAndRejectsAnUnresolvedGap() throws Exception {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    final String topicId = "source-topic-id";
    final var first = matchingEvent(FIRST_COMMAND_ID, 0L);
    final var second = matchingEvent(LATER_COMMAND_ID, 1L);
    final var firstSource = source("matching.events", 0, 2L, 100L);
    final var secondSource = source("matching.events", 0, 4L, 101L);
    try {
      application.pinAndLoadMatchingPartitions(topicId, Set.of(0));
      application.projectVerifiedMatching(first, firstSource, readPosition(topicId, 2L, 0L));
      application.projectVerifiedMatching(first, firstSource, readPosition(topicId, 2L, 0L));
      application.projectVerifiedMatching(second, secondSource, readPosition(topicId, 4L, 3L));
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          first, secondSource, readPosition(topicId, 4L, 3L)))
          .isInstanceOf(ProjectionGapException.class);
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          second, secondSource, readPosition("another-topic-id", 4L, 3L)))
          .isInstanceOf(ProjectionGapException.class);
      final var stale = matchingEvent("0198a001-0000-7000-8000-000000000006", 2L);
      final var staleSource = source("matching.events", 0, 6L, 102L);
      final var conflict = FinalMatchingEventEnvelope.parse(stale.event().toBuilder()
          .setOrderRested(stale.event().getOrderRested().toBuilder().setSide(Side.SIDE_SELL))
          .build().toByteArray());
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          conflict, staleSource, readPosition(topicId, 6L, 5L)))
          .isInstanceOf(DataIntegrityViolationException.class);
      final var stalePosition = readPosition(topicId, 6L, 0L);
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          stale, staleSource, stalePosition))
          .isInstanceOf(ProjectionGapException.class);
      assertThat(store.findOrder(ORDER_ID)).isPresent().get()
          .satisfies(order -> assertThat(order.source().lastEventId()).isEqualTo(second.eventIdHex()));
      assertThat(jdbc.queryForList(
          "SELECT event_id FROM query_service.projection_inbox", String.class))
          .containsExactlyInAnyOrder(first.eventIdHex(), second.eventIdHex());
      assertThat(application.pinAndLoadMatchingPartitions(topicId, Set.of(0))).isEqualTo(Map.of(0, 5L));

      assertThat(store.freshness().partitions()).singleElement()
          .satisfies(partition -> {
            assertThat(partition.lastProcessedOffset()).isEqualTo(4L);
            assertThat(partition.recoveryState()).isEqualTo("READY");
          });
      assertThatThrownBy(() -> application.pinAndLoadMatchingPartitions("another-topic-id", Set.of(4)))
          .isInstanceOf(IllegalStateException.class);

      jdbc.update(
          "UPDATE query_service.projection_checkpoint SET recovery_state = 'GAP_DETECTED' "
              + "WHERE source_topic = 'matching.events' AND partition_id = 0");
      assertThat(store.freshness().partitions()).singleElement()
          .satisfies(partition -> {
            assertThat(partition.lastProcessedOffset()).isEqualTo(4L);
            assertThat(partition.recoveryState()).isEqualTo("GAP_DETECTED");
          });
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          stale, staleSource, readPosition(topicId, 6L, 5L)))
          .isInstanceOf(ProjectionGapException.class);
      assertThatThrownBy(() -> application.pinAndLoadMatchingPartitions(topicId, Set.of(4)))
          .isInstanceOf(IllegalStateException.class);

    } finally {
      clearCommittedFixture();
    }
  }

  private static ReadPosition readPosition(String topicId, long offset, long expectedNextOffset) {
    return readPosition(topicId, 0, offset, expectedNextOffset);
  }

  private static ReadPosition readPosition(
      String topicId, int partition, long offset, long expectedNextOffset) {
    final var position = mock(ReadPosition.class);
    when(position.topicId()).thenReturn(topicId);
    when(position.partition()).thenReturn(partition);
    when(position.offset()).thenReturn(offset);
    when(position.expectedNextOffset()).thenReturn(expectedNextOffset);
    return position;
  }

  private void clearCommittedFixture() {
    new JdbcTemplate(database.source(Principal.QUERY_MIGRATOR)).execute(
        """
        TRUNCATE query_service.execution_read_model, query_service.order_read_model,
          query_service.account_summary_read_model, query_service.account_capacity_read_model,
          query_service.projection_inbox,
          query_service.projection_checkpoint
        """);
  }

  private FinalMatchingEventEnvelope matchingEvent(
      String commandId, long sourceOffset) {
    return matchingEvent(commandId, sourceOffset, 0);
  }

  private FinalMatchingEventEnvelope matchingEvent(
      String commandId, long sourceOffset, int partition) {
    final MatchingEvent event =
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventKey.encode(UUID.fromString(commandId), 0)))
            .setTradingSessionId("2026-08-11-regular")
            .setPartitionId(partition)
            .setSourceCommandId(commandId)
            .setSourceInputOffset(sourceOffset)
            .setOutputIndex(0)
            .setArtifactIdentity(
                ArtifactIdentity.newBuilder()
                    .setTradingDay("2026-08-11")
                    .setContentSha256(
                        "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2"))
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(
                MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(
                OrderRested.newBuilder()
                    .setOrderId(ORDER_ID)
                    .setAccountId(ACCOUNT_ID)
                    .setInstrument(
                        VenueInstrument.newBuilder()
                            .setVenueMic("XTAI")
                            .setSymbol("2330"))
                    .setSide(Side.SIDE_BUY)
                    .setLeavesQuantityShares(10)
                    .setRestingPriceUnits(100_000))
            .build();
    try {
      return FinalMatchingEventEnvelope.parse(event.toByteArray());
    } catch (InvalidProtocolBufferException invalidFixture) {
      throw new AssertionError(
          "test Matching Event fixture must be valid", invalidFixture);
    }
  }

  private ProjectionApplicationService transactionalApplicationService() {
    return transactionalApplicationService(store);
  }

  private ProjectionApplicationService transactionalApplicationService(
      ProjectionStore projectionStore) {
    final TransactionInterceptor interceptor = new TransactionInterceptor();
    interceptor.setTransactionManager(transactionManager);
    interceptor.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
    final ProxyFactory proxy =
        new ProxyFactory(new ProjectionApplicationService(projectionStore));
    proxy.addAdvice(interceptor);
    return (ProjectionApplicationService) proxy.getProxy();
  }

  private static ValidatedAccountLifecycleEvent validated(AccountLifecycleEvent event) {
    try {
      return ValidatedAccountLifecycleEvent.parse(event.toByteArray());
    } catch (InvalidProtocolBufferException invalidFixture) {
      throw new AssertionError("Failed to parse serialized Account lifecycle fixture",
          invalidFixture);
    }
  }

  private ProjectionSource source(
      String topic, int partition, long offset, long observedAtUnixMs) {
    return new ProjectionSource(topic, partition, offset, observedAtUnixMs);
  }

  private AccountLifecycleEvent accountEvent() {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
.setEventId("0198a001-0000-7000-8000-000000000010")
                .setCreatedAtUnixMs(200L)
                .setSourceService("account-service"))
        .setOrderId(ORDER_ID)
        .setAccountId(ACCOUNT_ID)
        .setState(
            AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotionalUnits(1_000)
        .setReasonCode("")
        .setReasonDetail("")
        .build();
  }
}
