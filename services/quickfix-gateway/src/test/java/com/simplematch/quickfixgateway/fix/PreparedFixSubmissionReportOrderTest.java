package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import quickfix.field.ClOrdID;
import quickfix.field.ExecID;
import quickfix.fix44.ExecutionReport;

/** Verifies independent FIX replies are not lost while awaiting another order. */
class PreparedFixSubmissionReportOrderTest {
  @Test
  void preservesEarlierTerminalReplyWhileWaitingForPausedOrderRejection() throws Exception {
    final var client = new PreparedFixSubmission().new PreparedInitiatorApplication();
    client.fromApp(report("original", "terminal"), null);
    client.fromApp(report("REJ-original", "rejected"), null);

    assertThat(client.awaitExecutionReport("REJ-original", 1).getString(ExecID.FIELD))
        .isEqualTo("rejected");
    assertThat(client.awaitExecutionReport("original", 1).getString(ExecID.FIELD))
        .isEqualTo("terminal");
  }

  @Test
  void preservesUnmatchedStatusForLaterPredicateWithoutReusingTheMatchingReport()
      throws Exception {
    final var client = new PreparedFixSubmission().new PreparedInitiatorApplication();
    client.fromApp(report("original", "pending"), null);
    client.fromApp(report("original", "terminal"), null);

    assertThat(client.awaitExecutionReport("original", 1,
        report -> "terminal".equals(report.getOptionalString(ExecID.FIELD).orElse("")))
        .getString(ExecID.FIELD)).isEqualTo("terminal");
    assertThat(client.awaitExecutionReport("original", 1).getString(ExecID.FIELD))
        .isEqualTo("pending");
  }

  @Test
  void rejectsOverflowRatherThanDroppingAnUnmatchedPhysicalExecutionReport()
      throws Exception {
    final var client = new PreparedFixSubmission().new PreparedInitiatorApplication();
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
}
