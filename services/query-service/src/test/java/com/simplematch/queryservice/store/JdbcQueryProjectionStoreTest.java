package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.account.v2.AccountLifecycleState;
import com.simplematch.contracts.common.v2.EventMetadata;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TwdNotional;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.contracts.matching.runtime.v1.TradeLegState;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.MarketReferenceArtifactStartupValidator;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.queryservice.model.QueryFreshness;
import com.simplematch.queryservice.runtime.NoopQueryReadCache;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.runtime.QueryProjectionRebuildService;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import java.io.InputStream;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcQueryProjectionStoreTest {
  private static final String ORDER_ID =
      "0198a001-0000-7000-8000-000000000002";
  private static final String ACCOUNT_ID =
      "0198a001-0000-7000-8000-000000000003";
  private static final String FIRST_COMMAND_ID =
      "0198a001-0000-7000-8000-000000000001";
  private static final String LATER_COMMAND_ID =
      "0198a001-0000-7000-8000-000000000004";

  private QueryProjectionStore store;
  private JdbcTemplate jdbc;
  private DataSourceTransactionManager transactionManager;
  private TransactionStatus fixtureTransaction;
  private QueryRuntimeTestDatabase database;

  @BeforeAll
  void startRuntimeDatabase() throws Exception {
    database = new QueryRuntimeTestDatabase();
    try {
      assertThat(database.install()).isEqualTo(2);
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
    store = new JdbcQueryProjectionStore(jdbc);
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
  void projectsMatchingAndAccountFactsWithDurableFreshness() {
    final FinalMatchingEventEnvelope matching =
        matchingEvent(FIRST_COMMAND_ID, 0L);
    store.projectMatching(matching, source("matching.events", 0, 0L, 100L));
    final AccountLifecycleEvent account = accountEvent();
    store.projectAccountLifecycle(
        account, account.toByteArray(), source("account.lifecycle", 0, 0L, 200L));

    assertThat(store.findOrder(ORDER_ID))
        .isPresent()
        .get()
        .extracting("state")
        .isEqualTo("RESTING");
    assertThat(store.findAccountSummary(ACCOUNT_ID))
        .isPresent()
        .get()
        .extracting("reservedNotionalUnits")
        .isEqualTo(1_000L);
    assertThat(store.freshness().partitions())
        .extracting(QueryFreshness.PartitionFreshness::sourceTopic)
        .containsExactly("account.lifecycle", "matching.events");
    assertThat(jdbc.queryForList("SELECT event_id FROM query_service.projection_inbox",
        String.class)).containsExactlyInAnyOrder(
            account.getMetadata().getEventId(), matching.eventIdHex());
    assertThat(matching.eventIdHex()).matches("[0-9a-f]{64}");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "arbitrary-event", "1-1-1-1-1",
      "0198A001-0000-7000-8000-000000000010",
      "0198a001000070008000000000000010",
      "0198a001-0000-7000-8000-000000000010x",
      "0198a001-0000-7000-8000-000000000010\n",
      "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"})
  void rejectsNoncanonicalAccountEventIdentityBeforeAnyMutation(String eventId) {
    final AccountLifecycleEvent original = accountEvent();
    store.projectAccountLifecycle(
        original, original.toByteArray(), source("account.lifecycle", 0, 0L, 200L));
    final QueryFreshness freshnessBefore = store.freshness();
    final AccountLifecycleEvent malformed = original.toBuilder()
        .setMetadata(original.getMetadata().toBuilder().setEventId(eventId))
        .setReservedNotional(TwdNotional.newBuilder().setUnits(2_000))
        .build();

    assertThatThrownBy(() -> store.projectAccountLifecycle(malformed, malformed.toByteArray(),
        source("account.lifecycle", 0, 1L, 201L)))
        .isInstanceOf(IllegalArgumentException.class);

    assertThat(store.findAccountSummary(ACCOUNT_ID)).isPresent().get()
        .satisfies(summary -> assertThat(summary.reservedNotionalUnits()).isEqualTo(1_000L));
    assertThat(store.freshness()).isEqualTo(freshnessBefore);
    assertThat(jdbc.queryForList("SELECT event_id FROM query_service.projection_inbox",
        String.class)).containsExactly(original.getMetadata().getEventId());
  }

  @Test
  void preservesAccountReasonWithoutConsumerSideTruncation() {
    final AccountLifecycleEvent account = accountEvent().toBuilder()
        .setReasonCode("R".repeat(255))
        .setReasonDetail("詳細原因".repeat(300))
        .build();
    store.projectAccountLifecycle(
        account, account.toByteArray(), source("account.lifecycle", 0, 0L, 200L));

    assertThat(store.findAccountSummary(ACCOUNT_ID)).isPresent().get()
        .satisfies(summary -> {
          assertThat(summary.accountId()).isEqualTo(ACCOUNT_ID);
          assertThat(summary.reasonCode()).isEqualTo(account.getReasonCode());
          assertThat(summary.reasonDetail()).isEqualTo(account.getReasonDetail());
        });
  }

  @Test
  void roundTripsUuidOrderAndExecutionIdentitiesAfterTrade() throws Exception {
    final String takerOrderId = "0198a001-0000-7000-8000-000000000005";
    store.projectMatching(matchingEvent(FIRST_COMMAND_ID, 0L),
        source("matching.events", 0, 0L, 100L));
    final MatchingEvent next = matchingEvent(LATER_COMMAND_ID, 1L).event();
    final TradeLeg maker = TradeLeg.newBuilder()
        .setOrderId(ORDER_ID).setAccountId(ACCOUNT_ID).setSide(Side.SIDE_BUY)
        .setCumulativeQuantityShares(10).setAveragePriceUnits(100_000)
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED).build();
    final MatchingEvent traded = next.toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
        .setTradeExecuted(TradeExecuted.newBuilder()
            .setTradeId(ByteString.copyFrom(MatchingEventIdentityV1.tradeId(
                next.getTradingSessionId(), 0, UUID.fromString(LATER_COMMAND_ID), 0)))
            .setInstrument(next.getOrderRested().getInstrument())
            .setMaker(maker)
            .setTaker(maker.toBuilder().setOrderId(takerOrderId).setSide(Side.SIDE_SELL))
            .setAggressorSide(Side.SIDE_SELL).setQuantityShares(10).setPriceUnits(100_000))
        .build();
    final FinalMatchingEventEnvelope envelope =
        FinalMatchingEventEnvelope.parse(traded.toByteArray());
    store.projectMatching(envelope, source("matching.events", 0, 1L, 101L));
    store.projectMatching(envelope, source("matching.events", 0, 2L, 102L));

    assertThat(store.findOrder(ORDER_ID)).isPresent().get()
        .satisfies(order -> assertThat(order.state()).isEqualTo("FILLED"));
    assertThat(store.findExecutions(ORDER_ID)).singleElement()
        .satisfies(execution -> {
          assertThat(UUID.fromString(execution.executionId())).isNotNull();
          assertThat(execution.orderId()).isEqualTo(ORDER_ID);
          assertThat(execution.accountId()).isEqualTo(ACCOUNT_ID);
        });
    assertThat(store.findExecutions(takerOrderId)).hasSize(1);
    assertThat(store.findOrder(takerOrderId)).isPresent().get()
        .satisfies(order -> assertThat(order.state()).isEqualTo("FILLED"));
    assertThat(store.freshness().partitions()).singleElement()
        .extracting(QueryFreshness.PartitionFreshness::lastProcessedOffset)
        .isEqualTo(2L);
  }

  @Test
  void installsAndReadsVerifiedReferenceWithSqlDateAndCurrentArtifactIdentity() throws Exception {
    final VerifiedMarketReferenceArtifact artifact = verifiedArtifact();
    store.installMarketReference(artifact, 100L);
    store.installMarketReference(artifact, 101L);

    assertThat(store.findMarketReference("2026-08-11", "XTAI", "2330"))
        .isPresent().get().satisfies(reference -> {
          assertThat(reference.tradingDay()).isEqualTo(LocalDate.of(2026, 8, 11));
          assertThat(reference.artifactId()).isEqualTo(artifact.identity().value());
          assertThat(reference.referencePriceUnits()).isEqualTo(1_000_000L);
          assertThat(reference.lowerPriceLimitUnits()).isEqualTo(900_000L);
          assertThat(reference.upperPriceLimitUnits()).isEqualTo(1_100_000L);
          assertThat(reference.routingPartition()).isZero();
          assertThat(reference.updatedAtUnixMs()).isEqualTo(101L);
        });
  }

  @Test
  void applicationTransactionRollsBackInboxAndModelWhenCheckpointWriteFails() {
    // The production interceptor must own this transaction, including its real rollback.
    transactionManager.rollback(fixtureTransaction);
    final var migrator = new JdbcTemplate(database.source(Principal.QUERY_MIGRATOR));
    migrator.execute("ALTER TABLE query_service.projection_checkpoint "
        + "ADD CONSTRAINT query_jdbc_test_checkpoint_failure "
        + "CHECK (source_topic <> 'matching.events')");
    final String dropConstraint = "ALTER TABLE query_service.projection_checkpoint "
        + "DROP CONSTRAINT query_jdbc_test_checkpoint_failure";
    try {
      final QueryProjectionApplicationService application = transactionalApplicationService();

      assertThatThrownBy(() -> application.projectMatching(
          matchingEvent(FIRST_COMMAND_ID, 0L), source("matching.events", 0, 0L, 100L)))
          .isInstanceOf(DataIntegrityViolationException.class)
          .hasMessageContaining("query_jdbc_test_checkpoint_failure");

      assertThat(store.findOrder(ORDER_ID)).isEmpty();
      assertThat(store.freshness().partitions()).isEmpty();
      assertThat(jdbc.queryForObject(
          "SELECT COUNT(*) FROM query_service.projection_inbox", Long.class)).isZero();
    } catch (RuntimeException | Error failure) {
      try {
        migrator.execute(dropConstraint);
      } catch (RuntimeException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
      throw failure;
    }
    migrator.execute(dropConstraint);
  }

  @Test
  void equivalentAccountDuplicateAdvancesTransportProgressWithoutSecondProjection() {
    final AccountLifecycleEvent first = accountEvent();
    store.projectAccountLifecycle(
        first, first.toByteArray(), source("account.lifecycle", 0, 0L, 200L));

    store.projectAccountLifecycle(
        first, first.toByteArray(), source("account.lifecycle", 0, 1L, 201L));

    final AccountLifecycleEvent next =
        first.toBuilder()
            .setMetadata(
                first.getMetadata().toBuilder()
                    .setEventId("0198a001-0000-7000-8000-000000000011")
                    .setCreatedAtUnixMs(202L))
            .setReservedNotional(
                TwdNotional.newBuilder().setUnits(2_000L))
            .build();
    store.projectAccountLifecycle(
        next, next.toByteArray(), source("account.lifecycle", 0, 2L, 202L));

    assertThat(store.findAccountSummary(ACCOUNT_ID))
        .isPresent()
        .get()
        .extracting("reservedNotionalUnits")
        .isEqualTo(2_000L);
    assertThat(store.freshness().partitions())
        .singleElement()
        .extracting(QueryFreshness.PartitionFreshness::lastProcessedOffset)
        .isEqualTo(2L);
  }

  @Test
  void conflictingAccountDuplicateFailsClosed() {
    final AccountLifecycleEvent first = accountEvent();
    final byte[] firstPayload = first.toByteArray();
    store.projectAccountLifecycle(
        first, firstPayload, source("account.lifecycle", 0, 0L, 200L));
    final byte[] conflictingPayload = firstPayload.clone();
    conflictingPayload[conflictingPayload.length - 1] ^= 0x01;

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first,
                    conflictingPayload,
                    source("account.lifecycle", 0, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(first.getMetadata().getEventId());
  }

  @Test
  void equivalentAccountDuplicateFromDifferentTopicFailsClosed() {
    final AccountLifecycleEvent first = accountEvent();
    final byte[] payload = first.toByteArray();
    store.projectAccountLifecycle(
        first, payload, source("account.lifecycle", 0, 0L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first,
                    payload,
                    source("account.lifecycle.replayed", 0, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("different Kafka topic")
        .hasMessageContaining(first.getMetadata().getEventId());
  }

  @Test
  void equivalentAccountDuplicateFromDifferentPartitionFailsClosed() {
    final AccountLifecycleEvent first = accountEvent();
    final byte[] payload = first.toByteArray();
    store.projectAccountLifecycle(
        first, payload, source("account.lifecycle", 0, 0L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first,
                    payload,
                    source("account.lifecycle", 1, 1L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("different Kafka partition")
        .hasMessageContaining(first.getMetadata().getEventId());
  }

  @Test
  void equivalentAccountDuplicateBeforeOriginalOffsetFailsClosed() {
    final AccountLifecycleEvent first = accountEvent();
    final byte[] payload = first.toByteArray();
    store.projectAccountLifecycle(
        first, payload, source("account.lifecycle", 0, 5L, 200L));

    assertThatThrownBy(
            () ->
                store.projectAccountLifecycle(
                    first,
                    payload,
                    source("account.lifecycle", 0, 4L, 201L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("earlier Kafka offset")
        .hasMessageContaining(first.getMetadata().getEventId());
  }

  @Test
  void rawMatchingCannotBootstrapAtAnUnverifiedOffset() {
    assertThatThrownBy(() -> store.projectMatching(
        matchingEvent(FIRST_COMMAND_ID, 2L), source("matching.events", 0, 2L, 100L)))
        .isInstanceOf(QueryProjectionGapException.class);
    assertThat(store.findOrder(ORDER_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
  }

  @Test
  void matchingPinRejectsDifferentTopicInstanceEvenForDisjointAssignment() {
    assertThat(store.pinMatching("first-topic-id", Set.of(0))).isEqualTo(Map.of(0, 0L));
    assertThat(store.pinMatching("first-topic-id", Set.of(4))).isEqualTo(Map.of(4, 0L));
    assertThatThrownBy(() -> store.pinMatching("different-topic-id", Set.of(3)))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> store.projectMatching(
        matchingEvent(FIRST_COMMAND_ID, 0L), source("matching.events", 0, 0L, 100L)))
        .isInstanceOf(QueryProjectionGapException.class);
    assertThatThrownBy(() -> store.markRecoveryRequired(
        source("matching.events", 0, 0L, 100L)))
        .isInstanceOf(QueryProjectionGapException.class);
    assertThat(store.pinMatching("first-topic-id", Set.of(0))).isEqualTo(Map.of(0, 0L));
    assertThat(store.findOrder(ORDER_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
  }

  @Test
  void pinnedMatchingHistoryCannotBeBypassedWithAnotherTopicOrPartition() {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    try {
      application.pinMatching("source-topic-id", Set.of(0));
      final var event = matchingEvent(FIRST_COMMAND_ID, 0L);
      for (var invalid : List.of(source("other.events", 0, 0L, 100L),
          source("matching.events", 5, 0L, 100L), source("matching.events", 1, 0L, 100L))) {
        assertThatThrownBy(() -> application.projectMatching(event, invalid))
            .isInstanceOf(IllegalArgumentException.class);
      }
      assertThatThrownBy(() -> application.projectMatching(
          event, source("matching.events", 0, 0L, 100L)))
          .isInstanceOf(QueryProjectionGapException.class);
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
      assertThatThrownBy(() -> application.pinMatching("source-topic-id", Set.of(0)))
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
  void verifiedCheckpointRequiresExactRetryAndRetainsTopicPinDuringRebuild() {
    transactionManager.rollback(fixtureTransaction);
    final var application = transactionalApplicationService();
    final String topicId = "source-topic-id";
    final var first = matchingEvent(FIRST_COMMAND_ID, 0L);
    final var second = matchingEvent(LATER_COMMAND_ID, 1L);
    final var firstSource = source("matching.events", 0, 2L, 100L);
    final var secondSource = source("matching.events", 0, 4L, 101L);
    try {
      application.pinMatching(topicId, Set.of(0));
      application.projectVerifiedMatching(first, firstSource, readPosition(topicId, 2L, 0L));
      application.projectVerifiedMatching(first, firstSource, readPosition(topicId, 2L, 0L));
      application.projectVerifiedMatching(second, secondSource, readPosition(topicId, 4L, 3L));
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          first, secondSource, readPosition(topicId, 4L, 3L)))
          .isInstanceOf(QueryProjectionGapException.class);
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          second, secondSource, readPosition("another-topic-id", 4L, 3L)))
          .isInstanceOf(QueryProjectionGapException.class);
      store.markVerifiedRecoveryRequired(secondSource,
          readPosition("another-topic-id", 4L, 3L));
      final var stale = matchingEvent("0198a001-0000-7000-8000-000000000006", 2L);
      final var staleSource = source("matching.events", 0, 6L, 102L);
      final var stalePosition = readPosition(topicId, 6L, 0L);
      assertThatThrownBy(() -> application.projectVerifiedMatching(
          stale, staleSource, stalePosition))
          .isInstanceOf(QueryProjectionGapException.class);
      store.markVerifiedRecoveryRequired(staleSource, stalePosition);
      assertThat(store.findOrder(ORDER_ID)).isPresent().get()
          .satisfies(order -> assertThat(order.lastEventId()).isEqualTo(second.eventIdHex()));
      assertThat(jdbc.queryForList(
          "SELECT event_id FROM query_service.projection_inbox", String.class))
          .containsExactlyInAnyOrder(first.eventIdHex(), second.eventIdHex());
      assertThat(application.pinMatching(topicId, Set.of(0))).isEqualTo(Map.of(0, 5L));

      new QueryProjectionRebuildService(store, new TransactionTemplate(transactionManager),
          new NoopQueryReadCache()).resetForReplay();
      assertThat(store.findOrder(ORDER_ID)).isEmpty();
      assertThat(store.freshness().partitions()).isEmpty();
      assertThatThrownBy(() -> application.pinMatching("another-topic-id", Set.of(4)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(application.pinMatching(topicId, Set.of(0, 4)))
          .isEqualTo(Map.of(0, 0L, 4, 0L));
    } finally {
      clearCommittedFixture();
    }
  }

  private static ReadPosition readPosition(String topicId, long offset, long priorNext) {
    final var position = mock(ReadPosition.class);
    when(position.topicId()).thenReturn(topicId);
    when(position.partition()).thenReturn(0);
    when(position.offset()).thenReturn(offset);
    when(position.priorNext()).thenReturn(priorNext);
    return position;
  }

  private void clearCommittedFixture() {
    new TransactionTemplate(transactionManager).executeWithoutResult(ignored -> {
      store.resetForReplay();
      jdbc.update("DELETE FROM query_service.projection_checkpoint");
    });
  }

  @Test
  void recordsGapAndRequiresReplayBeforeApplyingLaterOffset() {
    store.projectMatching(
        matchingEvent(FIRST_COMMAND_ID, 0L), source("matching.events", 0, 0L, 100L));
    final FinalMatchingEventEnvelope laterEnvelope =
        matchingEvent(LATER_COMMAND_ID, 2L);

    assertThatThrownBy(
            () ->
                store.projectMatching(
                    laterEnvelope, source("matching.events", 0, 2L, 300L)))
        .isInstanceOf(QueryProjectionGapException.class);
    store.markRecoveryRequired(source("matching.events", 0, 2L, 300L));
    assertThat(store.freshness().partitions().getFirst().recoveryState())
        .isEqualTo("GAP_DETECTED");

    store.resetForReplay();
    assertThat(store.findOrder(ORDER_ID)).isEmpty();
    assertThat(store.freshness().partitions()).isEmpty();
  }

  @Test
  void duplicateMatchingEventCannotAdvanceAcrossUnverifiedKafkaGap() {
    final FinalMatchingEventEnvelope first = matchingEvent(FIRST_COMMAND_ID, 0L);
    store.projectMatching(first, source("matching.events", 0, 0L, 100L));

    // An equivalent event at offset 2 can follow a hidden transaction marker, but the
    // projection alone cannot prove that offset 1 contained no committed event.
    assertThatThrownBy(
            () -> store.projectMatching(first, source("matching.events", 0, 2L, 102L)))
        .isInstanceOf(QueryProjectionGapException.class);

    assertThat(store.freshness().partitions())
        .singleElement()
        .satisfies(
            partition -> {
              assertThat(partition.lastProcessedOffset()).isZero();
              assertThat(partition.recoveryState()).isEqualTo("READY");
            });

    store.markRecoveryRequired(source("matching.events", 0, 2L, 102L));
    assertThatThrownBy(
            () ->
                store.projectMatching(
                    matchingEvent(LATER_COMMAND_ID, 1L),
                    source("matching.events", 0, 1L, 103L)))
        .isInstanceOf(QueryProjectionGapException.class);

    assertThat(store.freshness().partitions())
        .singleElement()
        .satisfies(
            partition -> {
              assertThat(partition.lastProcessedOffset()).isZero();
              assertThat(partition.recoveryState()).isEqualTo("GAP_DETECTED");
            });
    assertThat(store.findOrder(ORDER_ID))
        .isPresent()
        .get()
        .extracting("state")
        .isEqualTo("RESTING");
  }

  private FinalMatchingEventEnvelope matchingEvent(
      String commandId, long sourceOffset) {
    final MatchingEvent event =
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setIdentityVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventIdentityV1.eventId(
                        "2026-08-11-regular",
                        0,
                        UUID.fromString(commandId),
                        0)))
            .setTradingSessionId("2026-08-11-regular")
            .setPartitionId(0)
            .setSourceCommandId(commandId)
            .setSourceInputOffset(sourceOffset)
            .setOutputIndex(0)
            .setArtifactIdentity(
                ArtifactIdentity.newBuilder()
                    .setTradingDay("2026-08-11")
                    .setContentSha256(
                        "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943"))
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

  private QueryProjectionApplicationService transactionalApplicationService() {
    final TransactionInterceptor interceptor = new TransactionInterceptor();
    interceptor.setTransactionManager(transactionManager);
    interceptor.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
    final ProxyFactory proxy = new ProxyFactory(new QueryProjectionApplicationService(store));
    proxy.addAdvice(interceptor);
    return (QueryProjectionApplicationService) proxy.getProxy();
  }

  private VerifiedMarketReferenceArtifact verifiedArtifact() throws Exception {
    try (InputStream resource = getClass().getResourceAsStream(
        "/market-reference-fixtures/local_market_reference.json")) {
      assertThat(resource).isNotNull();
      final byte[] bytes = resource.readAllBytes();
      final String checksum = ArtifactChecksum.sha256(bytes);
      final LocalDate tradingDay = LocalDate.of(2026, 8, 11);
      return new MarketReferenceArtifactStartupValidator(new ObjectMapper())
          .validate(bytes, checksum, tradingDay);
    }
  }

  private QueryProjectionSource source(
      String topic, int partition, long offset, long observedAtUnixMs) {
    return new QueryProjectionSource(topic, partition, offset, observedAtUnixMs);
  }

  private AccountLifecycleEvent accountEvent() {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setSchemaVersion("v2")
                .setEventId("0198a001-0000-7000-8000-000000000010")
                .setCreatedAtUnixMs(200L)
                .setSourceService("account-service"))
        .setReservationId(ORDER_ID)
        .setOrderId(ORDER_ID)
        .setAccountId(ACCOUNT_ID)
        .setState(
            AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotional(TwdNotional.newBuilder().setUnits(1_000))
        .setReasonCode("")
        .setReasonDetail("")
        .build();
  }
}
