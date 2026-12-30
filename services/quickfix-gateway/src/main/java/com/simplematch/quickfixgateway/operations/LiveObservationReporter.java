package com.simplematch.quickfixgateway.operations;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/** Scheduled adapter that publishes only complete live observations to the admission controller. */
public final class LiveObservationReporter {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(LiveObservationReporter.class);

  private final ObservationCollector collector;
  private final GatewayOperationalController controller;
  private final Supplier<Optional<RiskStatus>> riskStatusForClose;

  /** Creates the scheduled reporting boundary; the controller owns admission protection. */
  public LiveObservationReporter(
      ObservationCollector collector, GatewayOperationalController controller) {
    this(collector, controller, Optional::empty);
  }

  /** Allows an independent bounded Risk status lookup after admission has been interrupted. */
  public LiveObservationReporter(
      ObservationCollector collector, GatewayOperationalController controller,
      Supplier<Optional<RiskStatus>> riskStatusForClose) {
    this.collector = Objects.requireNonNull(collector, "collector");
    this.controller = Objects.requireNonNull(controller, "controller");
    this.riskStatusForClose = Objects.requireNonNull(riskStatusForClose, "riskStatusForClose");
  }

  /** Attempts one complete observation and reports failures without claiming a gate transition. */
  @Scheduled(
      fixedDelayString =
          "${simplematch.quickfix-gateway.live-observation.interval-millis:1000}")
  public void report() {
    try {
      controller.report(collector.collect());
    } catch (KnownCriticalConsumerQuarantineException failure) {
      try {
        controller.interruptForDurableQuarantine(failure.component());
        if (controller.status().tradingSystemStatus().identity().isEmpty()) {
          riskStatusForClose.get().ifPresent(controller::rememberRiskStatusForClose);
        }
      } catch (RuntimeException interruptionFailure) {
        failure.addSuppressed(interruptionFailure);
      }
      LOGGER.warn("Gateway observation incomplete after confirmed durable quarantine", failure);
    } catch (RuntimeException failure) {
      final String reasonCode = ObservationCollectionFailureException.reasonCodeOrDefault(
          failure, "LIVE_COLLECTION_UNAVAILABLE");
      try {
        controller.reportCollectionFailure(reasonCode);
      } catch (RuntimeException protectionFailure) {
        failure.addSuppressed(protectionFailure);
      }
      LOGGER.warn(
          "Gateway did not complete live trading-system observation processing reason={}",
          reasonCode,
          failure);
    }
  }
}
