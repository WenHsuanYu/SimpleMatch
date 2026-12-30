package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import com.simplematch.quickfixgateway.test.FixMessageSnapshot;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.Message;
import quickfix.SessionID;

/** Verifies socket uncertainty leaves the durable report intent pending for same-ExecID replay. */
class FixDeliveryDispatcherTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final UUID ORDER_ID = UUID.fromString("0198a001-0000-7000-8000-000000000011");

  private static DriverManagerDataSource sharedDataSource;
  private DriverManagerDataSource dataSource;
  private JdbcFixDeliveryStore store;
  private OrderSessionRegistry registry;

  @BeforeEach
  void setUp() {
    if (sharedDataSource == null) {
      sharedDataSource = PostgresTestDatabase.create("quickfix-gateway");
      Flyway.configure()
          .dataSource(sharedDataSource)
          .schemas("quickfix_gateway")
          .defaultSchema("quickfix_gateway")
          .locations("classpath:db/migration/quickfix-gateway")
          .load()
          .migrate();
    }
    dataSource = sharedDataSource;
    new JdbcTemplate(dataSource).update("DELETE FROM quickfix_gateway.fix_delivery_intents");
    store = new JdbcFixDeliveryStore(new JdbcTemplate(dataSource),
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
        MatchingTopologyProfile.FIVE_PARTITIONS);
    registry = new OrderSessionRegistry();
    registry.registerAcceptedOrder(
        ORDER_ID.toString(),
        sessionId(),
        new WalRecord(
            new WalMetadata(
                SimpleMatchUuids.uuidV7().toString(),
                1L,
                "quickfix-gateway"),
            new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
            new WalOrderReference(
                ORDER_ID.toString(), "C-1", "", "0198a001-0000-7000-8000-0000000000aa", "1234"),
            new WalCommand.NewOrder(
                new WalOrderTerms(
                    "2330",
                    OrderSide.BUY,
                    "100",
                    "100",
                    OrderType.LIMIT,
                    TimeInForce.ROD))),
        'A');
  }

  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void failedSendRemainsPendingAndReplayUsesTheSameStableExecId(MatchingTopologyProfile profile) {
    store = new JdbcFixDeliveryStore(new JdbcTemplate(dataSource),
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)), profile);
    final FixDeliveryIntent original = intent(profile.partitionCount() - 1);
    store.recordDeliveryIntents(List.of(original));
    final List<Message> sent = new ArrayList<>();
    final List<SessionID> recipients = new ArrayList<>();
    final int[] attempts = {0};
    final FixSessionMessageSender sender =
        (sessionId, message) -> {
          attempts[0] += 1;
          recipients.add(sessionId);
          sent.add(message);
          if (attempts[0] == 1) {
            throw new IllegalStateException("socket outcome is uncertain");
          }
        };
    final FixDeliveryDispatcher dispatcher =
        FixDeliveryDispatcher.builder(store, sender, registry)
            .clock(CLOCK)
            .maximumBatchSize(10)
            .build();

    dispatcher.dispatchPendingIntents();
    assertThat(store.countPendingIntents()).isEqualTo(1L);
    assertThat(store.findPending(1)).singleElement().satisfies(pending -> {
      assertThat(pending.identity()).isEqualTo(original.identity());
      assertThat(pending.sourcePartition()).isEqualTo(original.sourcePartition());
    });

    final var reopenedStore = new JdbcFixDeliveryStore(new JdbcTemplate(dataSource),
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)), profile);
    final var recoveredDispatcher =
        FixDeliveryDispatcher.builder(reopenedStore, sender, registry)
            .clock(CLOCK)
            .maximumBatchSize(10)
            .build();
    recoveredDispatcher.dispatchPendingIntents();

    assertThat(reopenedStore.countPendingIntents()).isZero();
    assertThat(attempts[0]).isEqualTo(2);
    assertThat(recipients).containsExactly(sessionId(), sessionId());
    assertThat(sent).hasSize(2).allSatisfy(message -> assertThat(
        FixMessageSnapshot.snapshot(message, 35, 17, 150, 39, 38, 151, 14, 6, 32, 31))
        .isEqualTo("35=8|17=trade-id-maker|150=F|39=2|38=100|151=0|14=100|6=100|32=100|31=100"));
    assertThat(new JdbcTemplate(dataSource).queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.fix_delivery_intents", Integer.class)).isEqualTo(1);
    assertThat(registry.find(ORDER_ID.toString()).orElseThrow().currentOrdStatus())
        .isEqualTo('2');
  }

  @Test
  void durableOrderQuantityRehydratesAsCanonicalIntegerText() {
    store.recordDeliveryIntents(List.of(intent()));
    assertThat(store.findPending(1).getFirst().recipient().order().quantity().value())
        .isEqualTo("100");
  }

  @Test
  void completeSessionIdBeyond256CharactersRoundTripsThroughDurableStore() {
    final SessionID longSessionId = new SessionID(
        "FIX.4.4", "S".repeat(64), "U".repeat(64), "L".repeat(64),
        "T".repeat(64), "V".repeat(64), "M".repeat(64), "Q".repeat(64));
    assertThat(longSessionId.toString().length()).isGreaterThan(256);
    final FixDeliveryIntent original = intent();
    final FixDeliveryIntent longIntent = new FixDeliveryIntent(
        original.identity(),
        new FixDeliveryRecipient(ORDER_ID, longSessionId, original.recipient().order()),
        original.report(), original.sourcePartition(), original.sourceOffset(),
        original.createdAtUnixMs());

    store.recordDeliveryIntents(List.of(longIntent));

    assertThat(store.findPending(1).getFirst().recipient().sessionId()).isEqualTo(longSessionId);
    assertThat(store.findPending(1).getFirst().recipient().sessionId().toString())
        .isEqualTo(longSessionId.toString());
  }

  private FixDeliveryIntent intent() {
    return intent(0);
  }

  private FixDeliveryIntent intent(int partition) {
    final FixOrderSnapshot order =
        new FixOrderSnapshot(
            new FixOrderSnapshot.OrderId(ORDER_ID.toString()),
            new FixOrderSnapshot.ClientOrderId("C-1"),
            new FixOrderSnapshot.Symbol("2330"),
            OrderSide.BUY,
            new FixOrderSnapshot.Quantity("100.00"));
    return new FixDeliveryIntent(
        new FixDeliveryIdentity("e".repeat(40), 0),
        new FixDeliveryRecipient(ORDER_ID, sessionId(), order),
        FixDeliveryReport.trade(
            new FixDeliveryReport.ReportHeader("trade-id-maker", 'F', '2', ""),
            new FixDeliveryReport.FillDetails(100, 1_000_000, 1_786_410_000_123L),
            new FixDeliveryReport.OrderProgress(100, 0, 1_000_000)),
        partition,
        42L,
        CLOCK.millis());
  }

  private SessionID sessionId() {
    return new SessionID("FIX.4.4", "XTAI", "T123401");
  }
}
