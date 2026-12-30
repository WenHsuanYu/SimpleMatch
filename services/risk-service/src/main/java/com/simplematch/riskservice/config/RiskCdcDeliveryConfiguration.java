package com.simplematch.riskservice.config;

import com.simplematch.config.KafkaProperties;
import com.simplematch.riskservice.cdc.CdcDeliveryMonitor;
import com.simplematch.riskservice.cdc.CdcDeliveryMonitorContext;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressProbe;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressStore;
import com.simplematch.riskservice.cdc.KafkaCdcDeliveryListener;
import com.simplematch.riskservice.cdc.KafkaCdcDeliveryProgressProbe;
import com.simplematch.riskservice.store.JdbcCdcDeliveryProgressStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.HashMap;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.transaction.support.TransactionTemplate;

/** Wires the Risk-owned Kafka delivery observer and durable lag producer. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties(CdcDeliveryProperties.class)
@ConditionalOnProperty(
    name = "simplematch.risk-service.cdc-delivery.enabled",
    havingValue = "true")
class RiskCdcDeliveryConfiguration {
  private final ObjectProvider<MeterRegistry> meterRegistryProvider;

  RiskCdcDeliveryConfiguration(ObjectProvider<MeterRegistry> meterRegistryProvider) {
    this.meterRegistryProvider = meterRegistryProvider;
  }
  @Bean(destroyMethod = "close")
  Admin riskCdcDeliveryAdmin(
      org.springframework.boot.kafka.autoconfigure.KafkaProperties bootKafka,
      CdcDeliveryProperties properties) {
    final var adminProperties = new HashMap<>(KafkaConfigBuilder.of(bootKafka).admin().build());
    adminProperties.put(
        AdminClientConfig.CLIENT_ID_CONFIG,
        properties.consumerGroup() + "-progress");
    return Admin.create(adminProperties);
  }

  @Bean
  CdcDeliveryProgressStore cdcDeliveryProgressStore(JdbcClient jdbcClient, DataSource dataSource) {
    return new JdbcCdcDeliveryProgressStore(jdbcClient, dataSource);
  }

  @Bean
  CdcDeliveryProgressProbe cdcDeliveryProgressProbe(
      Admin riskCdcDeliveryAdmin, CdcDeliveryProperties properties) {
    return new KafkaCdcDeliveryProgressProbe(
        riskCdcDeliveryAdmin, properties.consumerGroup(), properties.queryTimeout());
  }

  @Bean
  CdcDeliveryMonitorContext cdcDeliveryMonitorContext(
      RiskProperties risk, KafkaProperties kafka, Clock riskServiceClock) {
    return new CdcDeliveryMonitorContext(
        risk.admission().cdcMetricName(), kafka.topics().matchingCommands(), riskServiceClock);
  }

  @Bean
  KafkaCdcDeliveryListener kafkaCdcDeliveryListener(
      CdcDeliveryProgressStore store,
      Clock riskServiceClock) {
    return new KafkaCdcDeliveryListener(store, riskServiceClock);
  }

  @Bean
  CdcDeliveryMonitor cdcDeliveryMonitor(
      CdcDeliveryProgressStore store,
      CdcDeliveryProgressProbe probe,
      CdcDeliveryMonitorContext context,
      TransactionTemplate riskTransactionTemplate) {
    final MeterRegistry registry =
        meterRegistryProvider.getIfAvailable(
            io.micrometer.core.instrument.composite.CompositeMeterRegistry::new);
    return CdcDeliveryMonitor.builder(store, probe, context, riskTransactionTemplate)
        .meterRegistry(registry)
        .build();
  }
}
