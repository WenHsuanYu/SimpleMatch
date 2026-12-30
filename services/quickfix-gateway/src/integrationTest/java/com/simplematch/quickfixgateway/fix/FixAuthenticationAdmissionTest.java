package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.IntentStoreTestDatabase;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import quickfix.IncorrectTagValue;
import quickfix.Message;
import quickfix.RejectLogon;
import quickfix.SessionID;
import quickfix.field.Account;
import quickfix.field.Password;
import quickfix.field.Username;
import quickfix.fix44.Logon;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;

/** Exercises the live FIX callback seam before commands can reach durable admission. */
class FixAuthenticationAdmissionTest {
  private static final SessionID SESSION = new SessionID("FIX.4.4", "XTAI", "T123401");
  private static final LocalDate TRADING_DAY = LocalDate.of(2024, 3, 27);
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2024-03-27T08:09:10.123Z"), ZoneOffset.UTC);
  private static final String OWN_ACCOUNT = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String OTHER_ACCOUNT = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";

  @Nested
  class LogonAndCredentials {
    @Test
    void anonymousLogonCannotDispatchApplicationMessage() {
      final InboundFixMessageHandler handler = mock(InboundFixMessageHandler.class);
      final QuickFixApplicationAdapter adapter =
          new QuickFixApplicationAdapter(
              handler,
              new FixSessionOwnership(),
              "anonymous-test",
              new FixSessionAccess(List.of(), List.of(), mock(DurableIntentStore.class)));

      assertThatThrownBy(() -> adapter.fromAdmin(new Logon(), SESSION))
          .isInstanceOf(RejectLogon.class);
      verifyNoInteractions(handler);
    }

    @ParameterizedTest
    @CsvSource(
        value = {
          "NULL,NULL",
          "trader,NULL",
          "NULL,secret",
          "wrong,secret",
          "trader,wrong",
          "trader,secret "
        },
        nullValues = "NULL",
        ignoreLeadingAndTrailingWhitespace = false)
    void missingOrInvalidCredentialsNeverReachWalOrRisk(String username, String password)
        throws Exception {
      try (Boundary fixture = boundary()) {
        assertThatThrownBy(() -> fixture.adapter().fromAdmin(logon(username, password), SESSION))
            .isInstanceOf(RejectLogon.class);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        assertUnwritten(fixture);
      }
    }

    @Test
    void completeSessionIdentityCannotBeReplacedByMatchingCompIds() throws Exception {
      try (Boundary fixture = boundary()) {
        final SessionID alias =
            new SessionID(
                "FIX.4.4", "XTAI", "DESK", "LOCAL", "T123401", "REMOTE", "BRANCH", "Q");
        assertThatThrownBy(() -> fixture.adapter().fromAdmin(logon("trader", "secret"), alias))
            .isInstanceOf(RejectLogon.class);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), alias))
            .isInstanceOf(IncorrectTagValue.class);
        assertUnwritten(fixture);
      }
    }

    @Test
    void processOwnershipAndLogonCallbacksCannotAuthenticatePeer() throws Exception {
      try (Boundary fixture = boundary()) {
        fixture.adapter().onCreate(SESSION);
        fixture.adapter().onLogon(SESSION);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        assertUnwritten(fixture);
      }
    }
  }

  @Nested
  class AccountAuthorization {
    @ParameterizedTest
    @ValueSource(strings = {OTHER_ACCOUNT, "0194A8F0-7C77-7B38-9E2D-2A5FDD0F7C14"})
    void authenticatedPeerCannotAdmitAnotherAccountsOrder(String accountId) throws Exception {
      try (Boundary fixture = boundary()) {
        authenticate(fixture.adapter());
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(accountId), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        assertUnwritten(fixture);
      }
    }

    @Test
    void authenticationRequiresProtocolLogonAndClearsOnLogoutAndFailedReauth() throws Exception {
      try (Boundary fixture = boundary()) {
        fixture.adapter().fromAdmin(logon("trader", "secret"), SESSION);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        fixture.adapter().onLogon(SESSION);
        fixture.adapter().onLogout(SESSION);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        authenticate(fixture.adapter());
        assertThatThrownBy(() -> fixture.adapter().fromAdmin(logon("trader", "wrong"), SESSION))
            .isInstanceOf(RejectLogon.class);
        fixture.adapter().onLogon(SESSION);
        assertThatThrownBy(() -> fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        assertUnwritten(fixture);
      }
    }

    @Test
    void authorizedAccountsAndCanonicalUuidVariantsReachDurableRiskPath() throws Exception {
      try (Boundary fixture = boundary(OWN_ACCOUNT, OTHER_ACCOUNT)) {
        authenticate(fixture.adapter());
        fixture.adapter().fromApp(order(OWN_ACCOUNT.toUpperCase(Locale.ROOT)), SESSION);
        final Message secondOrder = order(OTHER_ACCOUNT);
        secondOrder.setString(11, "AUTH-SECOND");
        fixture.adapter().fromApp(secondOrder, SESSION);

        assertThat(QuickFixIngressTestFixture.records(fixture.wal()))
            .extracting(WalRecord::accountId)
            .containsExactly(OWN_ACCOUNT, OTHER_ACCOUNT);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal()))
            .allSatisfy(
                record ->
                    assertThat(record.session().authenticatedSessionId())
                        .isEqualTo(SESSION.toString()));
      }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not-a-uuid"})
    void malformedAccountsKeepExecutionReportRejection(String accountId) throws Exception {
      try (Boundary fixture = boundary()) {
        authenticate(fixture.adapter());
        fixture.adapter().fromApp(order(accountId), SESSION);
        assertUnwritten(fixture);
        final var report = ArgumentCaptor.forClass(Message.class);
        verify(fixture.sender()).send(eq(SESSION), report.capture());
        assertThat(report.getValue().getString(58)).contains("INVALID_NEW_ORDER");
      }
    }
  }

  @Nested
  class CancelOwnershipAndRevocation {
    @Test
    void revokedAccountCannotCancelRetainedOrdersByOmittingAccount() throws Exception {
      try (Boundary fixture = boundary(OWN_ACCOUNT, OTHER_ACCOUNT)) {
        authenticate(fixture.adapter());
        fixture.adapter().fromApp(order(OTHER_ACCOUNT), SESSION);
        fixture.adapter().onLogout(SESSION);
        clearInvocations(fixture.risk());
        final var revoked =
            new FixCounterparty(SESSION.toString(), "trader", "secret", "firm");
        final var reconnected =
            new QuickFixApplicationAdapter(
                fixture.handler(),
                new FixSessionOwnership(),
                "after-policy-rotation",
                new FixSessionAccess(
                    List.of(revoked),
                    List.of(new FixClient("firm", Set.of("1234"), Set.of(OWN_ACCOUNT))),
                    fixture.wal()));
        authenticate(reconnected);
        final var cancel = cancel("1234", "REVOKED-CANCEL", "AUTH-ORDER");

        assertThatThrownBy(() -> reconnected.fromApp(cancel, SESSION))
            .isInstanceOf(IncorrectTagValue.class);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal())).hasSize(1);
        verifyNoInteractions(fixture.risk());
      }
    }

    @Test
    void authorizedSessionCanCancelWithoutRepeatingAccount() throws Exception {
      try (Boundary fixture = boundary()) {
        authenticate(fixture.adapter());
        fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION);
        fixture.adapter().fromApp(cancel("5678", "WRONG-BRANCH", "AUTH-ORDER"), SESSION);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal())).hasSize(1);
        verify(fixture.risk(), never()).submitCancel(any(WalRecord.class), any());

        fixture.adapter().fromApp(cancel("1234", "AUTHORIZED-CANCEL", "AUTH-ORDER"), SESSION);

        assertThat(QuickFixIngressTestFixture.records(fixture.wal())).hasSize(2);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal()).getLast().accountId())
            .isEqualTo(OWN_ACCOUNT);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal()).getLast().brokerCode())
            .isEqualTo("1234");
        verify(fixture.risk()).submitCancel(any(WalRecord.class), any());
      }
    }

    @Test
    void sameClientCannotCancelFromAnotherAuthenticatedSession() throws Exception {
      try (Boundary fixture = boundary()) {
        authenticate(fixture.adapter());
        fixture.adapter().fromApp(order(OWN_ACCOUNT), SESSION);
        final SessionID secondSession = new SessionID("FIX.4.4", "XTAI", "T123402");
        final var second =
            new QuickFixApplicationAdapter(
                fixture.handler(),
                new FixSessionOwnership(),
                "second-session",
                new FixSessionAccess(
                    List.of(new FixCounterparty(
                        secondSession.toString(), "trader", "secret", "firm")),
                    List.of(new FixClient("firm", Set.of("1234"), Set.of(OWN_ACCOUNT))),
                    fixture.wal()));
        second.fromAdmin(logon("trader", "secret"), secondSession);
        second.onLogon(secondSession);
        second.fromApp(cancel("1234", "WRONG-SESSION", "AUTH-ORDER"), secondSession);
        assertThat(QuickFixIngressTestFixture.records(fixture.wal())).hasSize(1);
        verify(fixture.risk(), never()).submitCancel(any(WalRecord.class), any());
      }
    }
  }

  @Nested
  class BrokerValidation {
    private Boundary fixture;

    @BeforeEach
    void setUp() throws Exception {
      fixture = boundary();
      authenticate(fixture.adapter());
    }

    @AfterEach
    void tearDown() throws IOException {
      if (fixture != null) {
        fixture.close();
      }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "0000", "123", "12345", "abcd"})
    void unknownOrInvalidBrokerCannotReachDurableAdmission(String brokerCode) throws Exception {
      final NewOrderSingle order = order(OWN_ACCOUNT);
      order.getHeader().setString(50, brokerCode);
      assertThatThrownBy(() -> fixture.adapter().fromApp(order, SESSION))
          .isInstanceOf(IncorrectTagValue.class);
      assertUnwritten(fixture);
    }
  }

  private Boundary boundary(String... accounts) {
    final DurableIntentStore wal = new IntentStoreTestDatabase().open(TRADING_DAY, VenueMic.XTAI);
    final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
    when(risk.submitNewOrder(any(WalRecord.class)))
        .thenAnswer(
            invocation -> {
              assertThat(QuickFixIngressTestFixture.records(wal)).isNotEmpty();
              return new RiskSubmissionResult(
                  "accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", "");
            });
    when(risk.submitCancel(any(WalRecord.class), any()))
        .thenReturn(
            new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
    final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final InboundFixMessageHandler handler =
        QuickFixIngressTestFixture.composer(wal, risk, sender)
            .registry(registry)
            .clock(CLOCK)
            .build();
    final Set<String> allowed = accounts.length == 0 ? Set.of(OWN_ACCOUNT) : Set.of(accounts);
    final FixCounterparty peer =
        new FixCounterparty(SESSION.toString(), "trader", "secret", "firm");
    return new Boundary(
        wal,
        risk,
        sender,
        registry,
        handler,
        new QuickFixApplicationAdapter(
            handler,
            new FixSessionOwnership(),
            "security-test",
            new FixSessionAccess(
                List.of(peer),
                List.of(new FixClient("firm", Set.of("1234", "5678"), allowed)),
                wal)));
  }

  private static void authenticate(QuickFixApplicationAdapter adapter) throws Exception {
    adapter.fromAdmin(logon("trader", "secret"), SESSION);
    adapter.onLogon(SESSION);
  }

  private static Logon logon(String username, String password) {
    final Logon logon = new Logon();
    if (username != null) {
      logon.setString(Username.FIELD, username);
    }
    if (password != null) {
      logon.setString(Password.FIELD, password);
    }
    return logon;
  }

  private static NewOrderSingle order(String accountId) {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(50, "1234");
    order.setString(11, "AUTH-ORDER");
    order.setString(Account.FIELD, accountId);
    order.setString(55, "2330");
    order.setChar(54, '1');
    order.setString(38, "100");
    order.setString(44, "101.25");
    order.setChar(40, '2');
    return order;
  }

  private static OrderCancelRequest cancel(
      String brokerCode, String clOrdId, String origClOrdId) {
    final var cancel = new OrderCancelRequest();
    cancel.getHeader().setString(50, brokerCode);
    cancel.setString(11, clOrdId);
    cancel.setString(41, origClOrdId);
    return cancel;
  }

  private static void assertUnwritten(Boundary fixture) {
    assertThat(QuickFixIngressTestFixture.records(fixture.wal())).isEmpty();
    verifyNoInteractions(fixture.risk());
  }

  private record Boundary(
      DurableIntentStore wal,
      RiskSubmissionClient risk,
      FixSessionMessageSender sender,
      OrderSessionRegistry registry,
      InboundFixMessageHandler handler,
      QuickFixApplicationAdapter adapter)
      implements AutoCloseable {
    @Override
    public void close() throws IOException {
      wal.close();
    }
  }
}
