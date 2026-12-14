package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class GatewayLiveObservationReporterTest {
  @Test
  void collectorFailureInvalidatesReadinessWithoutHidingTheCause() {
    final TradingSystemObservationCollector collector =
        mock(TradingSystemObservationCollector.class);
    final GatewayOperationalController controller = mock(GatewayOperationalController.class);
    final RuntimeException failure = new IllegalStateException("source unavailable");
    when(collector.collect()).thenThrow(failure);

    assertWarning(
        () -> new GatewayLiveObservationReporter(collector, controller).report(), failure);
    verify(controller).reportCollectionFailure();
  }

  @Test
  void controllerFailureDoesNotClaimTheGateImmediatelyFailedClosed() {
    final TradingSystemObservation observation = mock(TradingSystemObservation.class);
    final TradingSystemObservationCollector collector =
        mock(TradingSystemObservationCollector.class);
    final GatewayOperationalController controller = mock(GatewayOperationalController.class);
    final RuntimeException failure = new IllegalStateException("apply interrupted");
    when(collector.collect()).thenReturn(observation);
    when(controller.report(observation)).thenThrow(failure);

    assertWarning(
        () -> new GatewayLiveObservationReporter(collector, controller).report(), failure);
    verify(controller).report(observation);
    verify(controller).reportCollectionFailure();
  }

  private static void assertWarning(Runnable report, RuntimeException failure) {
    final Logger logger = (Logger) LoggerFactory.getLogger(GatewayLiveObservationReporter.class);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      report.run();

      assertThat(appender.list).hasSize(1);
      final ILoggingEvent warning = appender.list.getFirst();
      assertThat(warning.getLevel()).isEqualTo(Level.WARN);
      assertThat(warning.getMessage())
          .isEqualTo("Gateway did not complete live trading-system observation processing");
      assertThat(warning.getArgumentArray()).isNullOrEmpty();
      assertThat(warning.getThrowableProxy()).isInstanceOf(ThrowableProxy.class);
      assertThat(((ThrowableProxy) warning.getThrowableProxy()).getThrowable()).isSameAs(failure);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }
}
