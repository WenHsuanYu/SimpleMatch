package com.simplematch.riskservice.config;

import com.simplematch.config.KafkaProperties;
import com.simplematch.riskservice.admission.AccountReservationClient;
import com.simplematch.riskservice.admission.AdmissionJournalRepository;
import com.simplematch.riskservice.admission.AdmissionLifecycleTransactions;
import com.simplematch.riskservice.admission.AdmissionOutboxFactory;
import com.simplematch.riskservice.admission.AdmissionOutboxPublisher;
import com.simplematch.riskservice.admission.BackpressurePolicy;
import com.simplematch.riskservice.admission.CdcLagBackpressurePolicy;
import com.simplematch.riskservice.admission.CdcLagReader;
import com.simplematch.riskservice.admission.GrpcAccountReservationClient;
import com.simplematch.riskservice.admission.NoopBackpressurePolicy;
import com.simplematch.riskservice.admission.RoutingPolicyResolver;
import com.simplematch.riskservice.admission.TradingSessionBarrierService;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.time.Clock;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.grpc.client.ChannelBuilderOptions;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.transaction.support.TransactionTemplate;

/** Composes Risk Admission and submission collaborators over shared local infrastructure. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
  RiskProperties.class,
  RiskMatchingTopologyProperties.class
})
@Import(RiskPersistenceConfiguration.class)
public class RiskAdmissionConfiguration {
  private final Clock riskServiceClock;
  private final TradingSessionBarrierService tradingSessionBarrierService;

  /** Creates admission wiring over the shared Risk service clock and session barrier gate. */
  public RiskAdmissionConfiguration(
      Clock riskServiceClock, TradingSessionBarrierService tradingSessionBarrierService) {
    this.riskServiceClock = riskServiceClock;
    this.tradingSessionBarrierService = tradingSessionBarrierService;
  }

  @Bean
  AccountReservationClient accountReservationClient(
      GrpcChannelFactory channels, RiskProperties properties) {
    final var client = properties.accountClient();
    final var options =
        ChannelBuilderOptions.defaults().withShutdownGracePeriod(client.shutdownGracePeriod());
    return new GrpcAccountReservationClient(
        channels.createChannel("account", options), client.deadline());
  }

  @Bean
  BackpressurePolicy admissionBackpressurePolicy(
      CdcLagReader cdcLagReader, RiskProperties properties) {
    final RiskProperties.AdmissionProperties admission = properties.admission();

    if (!admission.cdcBackpressureEnabled()) {
      return new NoopBackpressurePolicy();
    }

    return new CdcLagBackpressurePolicy(
        cdcLagReader,
        new CdcLagBackpressurePolicy.Threshold(
            admission.cdcMetricName(),
            admission.maximumCdcLagEvents(),
            admission.maximumMetricAge()),
        riskServiceClock);
  }

  @Bean
  AdmissionOutboxFactory admissionOutboxFactory(KafkaProperties properties) {
    return new AdmissionOutboxFactory(properties.topics().matchingCommands(), riskServiceClock);
  }

  @Bean
  AdmissionOutboxPublisher admissionOutboxPublisher(
      OutboxRepository outbox, AdmissionOutboxFactory events) {
    return new AdmissionOutboxPublisher(outbox, events);
  }

  @Bean
  AdmissionLifecycleTransactions admissionLifecycleTransactions(
      AdmissionJournalRepository journal,
      AdmissionOutboxPublisher outbox,
      RoutingPolicyResolver routingPolicyResolver,
      TransactionTemplate riskTransactionTemplate) {
    return AdmissionLifecycleTransactions.builder(
            journal, outbox, routingPolicyResolver, riskTransactionTemplate)
        .clock(riskServiceClock)
        .sessionGate(tradingSessionBarrierService)
        .build();
  }
}
