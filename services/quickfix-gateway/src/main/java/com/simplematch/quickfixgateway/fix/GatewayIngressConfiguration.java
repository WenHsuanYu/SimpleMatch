package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Composes the gateway's concrete new-order, cancel, and dispatch modules. */
@Configuration(proxyBeanMethods = false)
public class GatewayIngressConfiguration {
  private final Clock quickFixGatewayClock;
  private final DailyFixSessionBoundary dailyFixSessionBoundary;

  /** Creates ingress composition bound to the gateway's shared clock and daily FIX boundary. */
  public GatewayIngressConfiguration(
      Clock quickFixGatewayClock, DailyFixSessionBoundary dailyFixSessionBoundary) {
    this.quickFixGatewayClock = quickFixGatewayClock;
    this.dailyFixSessionBoundary = dailyFixSessionBoundary;
  }

  @Bean
  RiskSubmissionResponder riskSubmissionResponder(
      RiskCommandSubmitter riskCommandSubmitter,
      FixSessionMessageSender fixSessionMessageSender,
      FixMessageMapper fixMessageMapper,
      DurableIntentStore intentStore) {
    return new RiskSubmissionResponder(
        riskCommandSubmitter, fixSessionMessageSender, fixMessageMapper, intentStore);
  }

  @Bean
  NewOrderCommandPreparer newOrderCommandPreparer() {
    return new NewOrderCommandPreparer(
        quickFixGatewayClock, dailyFixSessionBoundary::isStalePriorSessionResend);
  }

  @Bean
  NewOrderDurableAdmission newOrderDurableAdmission(
      DurableIntentStore intentStore,
      RiskSubmissionResponder riskSubmissionResponder,
      AcceptedNewOrderResponder acceptedResponder,
      OrderSessionRegistry orderSessionRegistry) {
    return new NewOrderDurableAdmission(
        intentStore, riskSubmissionResponder, acceptedResponder, orderSessionRegistry);
  }

  @Bean
  AcceptedNewOrderResponder acceptedNewOrderResponder(
      FixSessionMessageSender fixSessionMessageSender,
      FixMessageMapper fixMessageMapper) {
    return new AcceptedNewOrderResponder(
        fixSessionMessageSender, fixMessageMapper);
  }

  @Bean
  NewOrderRejectionResponder newOrderRejectionResponder(
      FixSessionMessageSender fixSessionMessageSender,
      FixMessageMapper fixMessageMapper) {
    return new NewOrderRejectionResponder(
        fixSessionMessageSender, fixMessageMapper);
  }

  @Bean
  NewOrderFixMessageHandler newOrderFixMessageHandler(
      NewOrderCommandPreparer commandPreparer,
      NewOrderDurableAdmission durableAdmission,
      NewOrderRejectionResponder rejectionResponder,
      AdmissionGate admissionGate) {
    return new NewOrderFixMessageHandler(
        commandPreparer,
        durableAdmission,
        rejectionResponder,
        admissionGate);
  }

  @Bean
  CancelOrderFixMessageHandler cancelOrderFixMessageHandler(
      DurableIntentStore intentStore,
      OrderSessionRegistry orderSessionRegistry,
      RiskSubmissionResponder riskSubmissionResponder,
      AdmissionGate admissionGate) {
    return CancelOrderFixMessageHandler.builder(
            intentStore, orderSessionRegistry, riskSubmissionResponder, admissionGate)
        .clock(quickFixGatewayClock)
        .staleResendDetector(dailyFixSessionBoundary::isStalePriorSessionResend)
        .build();
  }

  @Bean
  InboundFixMessageHandler inboundFixMessageHandler(
      NewOrderFixMessageHandler newOrderHandler, CancelOrderFixMessageHandler cancelOrderHandler) {
    return new InboundFixMessageHandler(newOrderHandler, cancelOrderHandler);
  }
}
