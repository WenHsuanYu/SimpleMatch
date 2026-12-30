package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class OperationalCommandHandlerTest {
  @Test
  void exposesOnlyTheFiveAcceptedOperatorCommands() {
    final AdmissionGate gate = new AdmissionGate();
    final GatewayOperationalController controller =
        new GatewayOperationalController(
            new GatewayAdmissionAutomation(
                gate,
                new OperationalPolicy(
                    new OperationalPolicy.AdmissionThresholds(
                        3, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2))),
                tradingSessionId -> {},
                Clock.fixed(Instant.parse("2026-08-11T01:00:00Z"), ZoneId.of("UTC"))),
            new TradingSystemStatusEvaluator(
                MatchingTopologyProfile.FIVE_PARTITIONS,
                Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
            new InMemoryAuditStore(),
            org.mockito.Mockito.mock(DurableIntentReplayService.class));
    final OperationalCommandHandler handler =
        new OperationalCommandHandler(controller);

    final OperationResult status =
        handler.execute(new OperationalCommand(GatewayOperation.STATUS, "operator-1", "inspect"));
    final OperationResult pause =
        handler.execute(new OperationalCommand(
            GatewayOperation.PAUSE_NEW_ORDERS, "operator-1", "maintenance"));
    final OperationResult interrupt =
        handler.execute(new OperationalCommand(
            GatewayOperation.INTERRUPT_MARKET, "operator-1", "integrity investigation"));
    final OperationResult close =
        handler.execute(new OperationalCommand(GatewayOperation.CLOSE_DAY, "operator-1", "session end"));

    assertThat(status.operation()).isEqualTo(GatewayOperation.STATUS);
    assertThat(pause.operation()).isEqualTo(GatewayOperation.PAUSE_NEW_ORDERS);
    assertThat(interrupt.operation()).isEqualTo(GatewayOperation.INTERRUPT_MARKET);
    assertThat(close.gateState()).isEqualTo(AdmissionGate.State.CLOSED);
    assertThat(
            handler.execute(new OperationalCommand(
                GatewayOperation.OPEN, "operator-1", "late reopen"))
                .accepted())
        .isFalse();
  }

  private static final class InMemoryAuditStore implements OperationAuditStore {
    private final List<OperationAudit> entries = new ArrayList<>();

    @Override
    public void append(OperationAudit audit) {
      entries.add(audit);
    }
  }
}
