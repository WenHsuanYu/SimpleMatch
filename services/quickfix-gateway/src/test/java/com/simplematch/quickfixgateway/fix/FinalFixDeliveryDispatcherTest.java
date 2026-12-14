package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.contracts.common.v2.OrderType;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TimeInForce;
import com.simplematch.quickfixgateway.store.JdbcFinalFixDeliveryStore;
import com.simplematch.quickfixgateway.support.QuickFixGatewayTestDatabase;
import com.simplematch.quickfixgateway.test.FixMessageSnapshot;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.RawFixMessage;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import quickfix.Message;
import quickfix.SessionID;

/** Verifies socket uncertainty leaves the durable report intent pending for same-ExecID replay. */
class FinalFixDeliveryDispatcherTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final UUID ORDER_ID = UUID.fromString("0198a001-0000-7000-8000-000000000011");

  private DriverManagerDataSource dataSource;
  private QuickFixGatewayTestDatabase database;
  private JdbcFinalFixDeliveryStore store;
  private OrderSessionRegistry registry;

  @BeforeEach
  void setUp() throws Exception {
    database = new QuickFixGatewayTestDatabase();
    assertThat(database.install()).isEqualTo(2);
    dataSource = database.source(Principal.QUICKFIX_RUNTIME);
    store = new JdbcFinalFixDeliveryStore(new JdbcTemplate(dataSource));
    registry = new OrderSessionRegistry();
    registry.registerAcceptedOrder(
        sessionId(),
        new WalRecord(
            new WalMetadata(
                WalMetadata.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID().toString(),
                1L,
                "quickfix-gateway"),
            new FixSessionIdentity("CLIENT", "SIMPLEMATCH", "FIX.4.4:SIMPLEMATCH->CLIENT"),
            new WalOrderReference(
                ORDER_ID.toString(), "C-1", "", "0198a001-0000-7000-8000-0000000000aa"),
            new WalCommand.NewOrder(
                new WalOrderTerms(
                    "2330",
                    Side.SIDE_BUY,
                    "100",
                    "100",
                    OrderType.ORDER_TYPE_LIMIT,
                    TimeInForce.TIME_IN_FORCE_ROD)),
            new RawFixMessage("raw")),
        'A');
  }

  @AfterEach
  void closeDatabase() {
    if (database != null) {
      database.close();
    }
  }

  @Test
  void failedSendRemainsPendingAndReplayUsesTheSameStableExecId() {
    store.recordDeliveryIntents(List.of(intent()));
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
    final FinalFixDeliveryDispatcher dispatcher =
        new FinalFixDeliveryDispatcher(
            store, new FinalFixExecutionReportMapper(), sender, registry, CLOCK, 10);

    dispatcher.dispatchPending();
    assertThat(store.pendingIntentCount()).isEqualTo(1L);
    assertThat(store.findPending(1).getFirst().identity()).isEqualTo(intent().identity());

    final var reopenedStore = new JdbcFinalFixDeliveryStore(new JdbcTemplate(dataSource));
    final var recoveredDispatcher = new FinalFixDeliveryDispatcher(
        reopenedStore, new FinalFixExecutionReportMapper(), sender, registry, CLOCK, 10);
    recoveredDispatcher.dispatchPending();

    assertThat(reopenedStore.pendingIntentCount()).isZero();
    assertThat(attempts[0]).isEqualTo(2);
    assertThat(recipients).containsExactly(sessionId(), sessionId());
    assertThat(sent).hasSize(2).allSatisfy(message -> assertThat(
        FixMessageSnapshot.snapshot(message, 35, 17, 150, 39, 38, 151, 14, 6, 32, 31))
        .isEqualTo("35=8|17=trade-id-maker|150=F|39=2|38=100|151=0|14=100|6=100|32=100|31=100"));
    assertThat(new JdbcTemplate(dataSource).queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.fix_delivery_intents", Integer.class)).isEqualTo(1);
    assertThat(registry.find(ORDER_ID.toString()).orElseThrow().lifecycle().currentOrdStatus())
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
    final FinalFixDeliveryIntent original = intent();
    final FinalFixDeliveryIntent longIntent = new FinalFixDeliveryIntent(
        original.identity(),
        new FinalFixDeliveryRecipient(ORDER_ID, longSessionId, original.recipient().order()),
        original.report(), original.sourcePartition(), original.sourceOffset(),
        original.createdAtUnixMs());

    store.recordDeliveryIntents(List.of(longIntent));

    assertThat(store.findPending(1).getFirst().recipient().sessionId()).isEqualTo(longSessionId);
    assertThat(store.findPending(1).getFirst().recipient().sessionId().toString())
        .isEqualTo(longSessionId.toString());
  }

  private FinalFixDeliveryIntent intent() {
    final FixOrderSnapshot order =
        new FixOrderSnapshot(
            new FixOrderSnapshot.OrderId(ORDER_ID.toString()),
            new FixOrderSnapshot.ClientOrderId("C-1"),
            new FixOrderSnapshot.Symbol("2330"),
            Side.SIDE_BUY,
            new FixOrderSnapshot.Quantity("100.00"));
    return new FinalFixDeliveryIntent(
        new FinalFixDeliveryIdentity("d".repeat(64), "e".repeat(64), 0),
        new FinalFixDeliveryRecipient(ORDER_ID, sessionId(), order),
        new FinalFixDeliveryReport(
            "trade-id-maker", 'F', '2', 100, 1_000_000, 100, 0, 1_000_000, ""),
        0,
        42L,
        CLOCK.millis());
  }

  private SessionID sessionId() {
    return new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT");
  }
}
