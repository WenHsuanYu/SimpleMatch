package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

class LiveObservationReporterTest {
  @Test
  void collectorFailureInvalidatesReadinessWithoutHidingTheCause() {
    final ObservationCollector collector =
        mock(ObservationCollector.class);
    final GatewayOperationalController controller = mock(GatewayOperationalController.class);
    final RuntimeException failure = new IllegalStateException("source unavailable");
    when(collector.collect()).thenThrow(failure);

    assertWarning(
        () -> new LiveObservationReporter(collector, controller).report(),
        failure,
        "LIVE_COLLECTION_UNAVAILABLE");
    verify(controller).reportCollectionFailure("LIVE_COLLECTION_UNAVAILABLE");
  }

  @Test
  void controllerFailureDoesNotClaimTheGateImmediatelyFailedClosed() {
    final TradingSystemObservation observation = mock(TradingSystemObservation.class);
    final ObservationCollector collector =
        mock(ObservationCollector.class);
    final GatewayOperationalController controller = mock(GatewayOperationalController.class);
    final RuntimeException failure = new IllegalStateException("apply interrupted");
    when(collector.collect()).thenReturn(observation);
    when(controller.report(observation)).thenThrow(failure);

    assertWarning(
        () -> new LiveObservationReporter(collector, controller).report(),
        failure,
        "LIVE_COLLECTION_UNAVAILABLE");
    verify(controller).report(observation);
    verify(controller).reportCollectionFailure("LIVE_COLLECTION_UNAVAILABLE");
  }

  @Test
  void classifiedPrefixFailureForwardsDedicatedAuditReasonCode() {
    final ObservationCollector collector =
        mock(ObservationCollector.class);
    final GatewayOperationalController controller = mock(GatewayOperationalController.class);
    final RuntimeException failure = new IllegalStateException(
        "wrapped",
        new ObservationCollectionFailureException(
            "KAFKA_PREFIX_TRUNCATED", "Matching visible history has a truncated prefix"));
    when(collector.collect()).thenThrow(failure);

    assertWarning(
        () -> new LiveObservationReporter(collector, controller).report(),
        failure,
        "KAFKA_PREFIX_TRUNCATED");
    verify(controller).reportCollectionFailure("KAFKA_PREFIX_TRUNCATED");
  }

  private static void assertWarning(
      Runnable report, RuntimeException failure, String expectedReason) {
    final Logger logger = (Logger) LogManager.getLogger(LiveObservationReporter.class);
    final List<LogEvent> events = new CopyOnWriteArrayList<>();
    final AbstractAppender appender =
        new AbstractAppender("test-capture", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    final Level previousLevel = logger.getLevel();
    Configurator.setLevel(logger.getName(), Level.ALL);
    logger.addAppender(appender);
    try {
      report.run();

      assertThat(events).hasSize(1);
      final LogEvent warning = events.getFirst();
      assertThat(warning.getLevel()).isEqualTo(Level.WARN);
      assertThat(warning.getMessage().getFormattedMessage())
          .isEqualTo(
              "Gateway did not complete live trading-system observation processing reason="
                  + expectedReason);
      assertThat(warning.getThrown()).isSameAs(failure);
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
  }
}
