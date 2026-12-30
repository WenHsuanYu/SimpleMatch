package com.simplematch.quickfixgateway.config;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.fix.FixMessageMapper;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.operations.TradingSessionClosePort;
import com.simplematch.quickfixgateway.risk.GrpcRiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.GrpcRiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.GrpcTradingSessionCloseClient;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import io.grpc.Channel;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.grpc.client.ChannelBuilderOptions;
import org.springframework.grpc.client.GrpcChannelFactory;

/** Wires external Risk adapters and state-aware intent recovery for the QuickFIX gateway. */
@Configuration(proxyBeanMethods = false)
public class GatewayIntegrationConfiguration {
  @Bean
  FixMessageMapper fixMessageMapper() {
    return new FixMessageMapper();
  }

  @Bean(destroyMethod = "")
  Channel riskServiceChannel(
      GrpcChannelFactory channelFactory,
      GatewayRiskClientProperties riskClient) {
    final var retry = riskClient.retry();
    return channelFactory.createChannel(
        "risk", ChannelBuilderOptions.defaults()
            .withShutdownGracePeriod(riskClient.shutdownGracePeriod())
            .withCustomizer((name, builder) -> builder.enableRetry()
                .disableServiceConfigLookUp()
                .defaultServiceConfig(Map.of("methodConfig", List.of(Map.of(
                    "name", List.of(
                        Map.of("service", GrpcRiskSubmissionClient.ADMISSION_SERVICE_NAME,
                            "method", "SubmitNewOrder"),
                        Map.of("service", GrpcRiskSubmissionClient.ADMISSION_SERVICE_NAME,
                            "method", "SubmitCancel")),
                    "retryPolicy", Map.of(
                        "maxAttempts", retry.maxAttempts(),
                        "initialBackoff", formatGrpcDuration(retry.initialBackoff()),
                        "maxBackoff", formatGrpcDuration(retry.maxBackoff()),
                        "backoffMultiplier", retry.backoffMultiplier(),
                        "retryableStatusCodes", retry.retryableStatusCodes())))))));
  }

  private static String formatGrpcDuration(Duration duration) {
    final long seconds = duration.toSeconds();
    final int nanos = duration.toNanosPart();
    return nanos == 0 ? seconds + "s" : String.format("%d.%09ds", seconds, nanos);
  }

  @Bean
  RiskSubmissionClient riskSubmissionClient(
      Channel riskServiceChannel,
      GatewayRiskClientProperties riskClient,
      GatewayIngressProperties ingressProperties) {
    return new GrpcRiskSubmissionClient(
        riskServiceChannel,
        riskClient.deadlineMillis(),
        VenueMic.parse(ingressProperties.venueMic()),
        ingressProperties.tradingDay());
  }

  @Bean
  RiskCommandSubmitter riskCommandSubmitter(RiskSubmissionClient submissionClient) {
    return new RiskCommandSubmitter(submissionClient);
  }

  @Bean
  RiskReconciliationClient riskReconciliationClient(
      Channel riskServiceChannel, GatewayRiskClientProperties riskClient) {
    return new GrpcRiskReconciliationClient(riskServiceChannel, riskClient.deadlineMillis());
  }

  /** Reuses the Risk channel for idempotent trading-session Close Barrier publication. */
  @Bean
  TradingSessionClosePort tradingSessionClosePort(
      Channel riskServiceChannel, GatewayRiskClientProperties riskClient) {
    return new GrpcTradingSessionCloseClient(riskServiceChannel, riskClient.deadlineMillis());
  }

  @Bean
  DurableIntentReplayService durableIntentReplayService(
      DurableIntentStore intentStore,
      RiskCommandSubmitter riskCommandSubmitter,
      RiskReconciliationClient reconciliationClient,
      OrderSessionRegistry orderSessionRegistry) {
    return new DurableIntentReplayService(
        intentStore,
        riskCommandSubmitter,
        reconciliationClient,
        orderSessionRegistry);
  }
}
