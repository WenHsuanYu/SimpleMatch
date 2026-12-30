package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.SimpleMatchUuids;
import java.util.List;
import org.junit.jupiter.api.Test;
import quickfix.field.ClOrdID;
import quickfix.field.ExecID;
import quickfix.field.ExecType;
import quickfix.field.MsgSeqNum;
import quickfix.field.OrdStatus;
import quickfix.field.OrderID;
import quickfix.fix44.ExecutionReport;

/** Verifies independent FIX replies are not lost while awaiting another order. */
class PreparedFixSubmissionReportOrderTest {
  @Test
  void collectsEveryRealIocReplyWithinOneWaveAndRejectsWrongTerminalOutcome() throws Exception {
    final var account = SimpleMatchUuids.uuidV7();
    final var first = new PreparedFixSubmission.IocOrder("first", account, "2330", 1000, 10000);
    final var second = new PreparedFixSubmission.IocOrder("second", account, "2317", 1000, 10000);
    final var client = new PreparedFixSubmission.PreparedInitiatorApplication();
    client.fromApp(iocReport("second", "pending-2", 'A', 1), null);
    client.fromApp(iocReport("first", "pending-1", 'A', 2), null);
    client.fromApp(iocReport("second", "cancel-2", '4', 3), null);
    client.fromApp(iocReport("first", "cancel-1", '4', 4), null);
    final var receipts = client.collectIocWave(List.of(first, second),
        System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos());
    assertThat(receipts).extracting(PreparedFixSubmission.IocReceipt::terminalExecId)
        .containsExactly("cancel-1", "cancel-2");
    client.fromApp(iocReport("first", "pending-3", 'A', 5), null);
    client.fromApp(iocReport("first", "rejected-3", '8', 6), null);
    assertThatThrownBy(() -> client.collectIocWave(List.of(first),
        System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos()))
        .isInstanceOf(AssertionError.class);
  }

  @Test
  void rejectsInitialIocDenialWithoutAwaitingSecondReport() throws Exception {
    final var order = new PreparedFixSubmission.IocOrder(
        "first", SimpleMatchUuids.uuidV7(), "2330", 1000, 10000);
    final var client = new PreparedFixSubmission.PreparedInitiatorApplication();
    client.fromApp(iocReport("first", "rejected", '8', 1), null);

    assertThatThrownBy(() -> client.collectIocWave(List.of(order),
        System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos()))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("Expected pending-new IOC report")
        .hasMessageContaining("'8'");
  }

  @Test
  void preservesEarlierTerminalReplyWhileWaitingForPausedOrderRejection() throws Exception {
    final var client = new PreparedFixSubmission.PreparedInitiatorApplication();
    client.fromApp(report("original", "terminal"), null);
    client.fromApp(report("REJ-original", "rejected"), null);

    assertThat(client.awaitExecutionReport("REJ-original", 1).getString(ExecID.FIELD))
        .isEqualTo("rejected");
    assertThat(client.awaitExecutionReport("original", 1).getString(ExecID.FIELD))
        .isEqualTo("terminal");
  }

  @Test
  void selectsOnlyTheOriginalOrderTerminalCancellationAndPreservesUnmatchedReports()
      throws Exception {
    final var client = new PreparedFixSubmission.PreparedInitiatorApplication();
    client.fromApp(iocReport("original", "pending", '6', 1), null);
    client.fromApp(iocReport("other", "other-cancel", '4', 2), null);
    client.fromApp(iocReport("original", "terminal", '4', 3), null);

    assertThat(client.awaitCancellation("original", 1)
        .getString(ExecID.FIELD)).isEqualTo("terminal");
    assertThat(client.awaitExecutionReport("original", 1).getString(ExecID.FIELD))
        .isEqualTo("pending");
    assertThat(client.awaitExecutionReport("other", 1).getString(ExecID.FIELD))
        .isEqualTo("other-cancel");
  }

  @Test
  void rejectsOverflowRatherThanDroppingAnUnmatchedPhysicalExecutionReport()
      throws Exception {
    final var client = new PreparedFixSubmission.PreparedInitiatorApplication();
    for (int i = 0; i <= 64; i++) {
      client.fromApp(report("other-" + i, "report-" + i), null);
    }
    assertThatThrownBy(() -> client.awaitExecutionReport("missing", 1))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Too many unmatched FIX ExecutionReports");
  }

  private static ExecutionReport report(String clOrdId, String execId) {
    final var report = new ExecutionReport();
    report.setString(ClOrdID.FIELD, clOrdId);
    report.setString(ExecID.FIELD, execId);
    return report;
  }

  private static ExecutionReport iocReport(String key, String execId, char status, int sequence) {
    final var report = report(key, execId);
    report.setString(OrderID.FIELD, "O-" + key);
    report.setChar(ExecType.FIELD, status);
    report.setChar(OrdStatus.FIELD, status);
    report.getHeader().setInt(MsgSeqNum.FIELD, sequence);
    return report;
  }
}
