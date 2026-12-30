package com.simplematch.quickfixgateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.KafkaProperties;
import com.simplematch.quickfixgateway.config.GatewayFileProperties;
import com.simplematch.quickfixgateway.config.GatewayRuntime;
import com.simplematch.quickfixgateway.config.GatewayRuntimeProperties;
import com.simplematch.quickfixgateway.fix.InboundFixMessageHandler;
import com.simplematch.quickfixgateway.fix.QuickFixApplicationAdapter;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(
    properties = {
      "spring.datasource.url=jdbc:postgresql://configuration.invalid:5432/quickfix_gateway",
      "simplematch.quickfix-gateway.acceptor-enabled=false",
      "simplematch.quickfix-gateway.data-plane-enabled=false",
      "simplematch.quickfix-gateway.replay-enabled=false",
      "spring.flyway.enabled=false",
      "spring.kafka.listener.auto-startup=false",
      "spring.task.scheduling.enabled=false",
      "simplematch.quickfix-gateway.operations.monitor.enabled=false",
      "spring.main.web-application-type=none"
    })
@ActiveProfiles("test")
class QuickFixGatewayApplicationTest {
  private final ApplicationContext applicationContext;

  @Autowired
  QuickFixGatewayApplicationTest(ApplicationContext applicationContext) {
    this.applicationContext = applicationContext;
  }

  @DisplayName("Spring composes both durable paths behind the two-handler ingress dispatcher")
  @Test
  void springComposesTheFinalIngressSeam() {
    assertThat(applicationContext.getBean("newOrderFixMessageHandler").getClass().getSimpleName())
        .isEqualTo("NewOrderFixMessageHandler");
    assertThat(applicationContext.getBean("cancelOrderFixMessageHandler").getClass().getSimpleName())
        .isEqualTo("CancelOrderFixMessageHandler");
    assertThat(applicationContext.getBean(InboundFixMessageHandler.class)).isNotNull();
    assertThat(applicationContext.getBean(QuickFixApplicationAdapter.class)).isNotNull();
  }

  @DisplayName("Gateway final-event consumer configures Kafka read_committed isolation")
  @Test
  void finalEventConsumerUsesReadCommittedIsolation() {
    final ConsumerFactory<?, ?> consumerFactory =
        applicationContext.getBean(ConsumerFactory.class);
    assertThat(consumerFactory.getConfigurationProperties())
        .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
  }

  // Verify that quickfix-gateway loads its runtime and required path settings on startup.
  // Scenario: start the Spring context with the acceptor, data plane, and replay disabled, then
  // confirm the settings are bound correctly.
  @DisplayName("quickfix-gateway loads runtime and path settings on startup")
  @Test
  void contextLoadsWithQuickFixRuntime() {
    final GatewayFileProperties fileProperties =
        applicationContext.getBean(GatewayFileProperties.class);
    final GatewayRuntimeProperties runtimeProperties =
        applicationContext.getBean(GatewayRuntimeProperties.class);
    final GatewayRuntime runtime =
        applicationContext.getBean(GatewayRuntime.class);
    final KafkaProperties kafkaProperties =
        applicationContext.getBean(KafkaProperties.class);
    final Environment environment = applicationContext.getEnvironment();
    final HikariDataSource dataSource =
        applicationContext.getBean(HikariDataSource.class);
    assertThat(fileProperties.quickfixConfigPath()).isEqualTo("config/quickfix/acceptor.cfg");
    assertThat(runtime.quickfixConfigPath().toString()).endsWith("config/quickfix/acceptor.cfg");
    assertThat(runtimeProperties.ownerId()).isEqualTo("quickfix-gateway-0");
    assertThat(runtime.ownerId()).isEqualTo("quickfix-gateway-0");
    assertThat(kafkaProperties.topics().matchingEvents()).isEqualTo("matching.events");
    assertThat(dataSource.getJdbcUrl())
        .isEqualTo("jdbc:postgresql://configuration.invalid:5432/quickfix_gateway");
    assertThat(dataSource.getSchema()).isEqualTo("quickfix_gateway");
    assertThat(environment.getProperty("spring.kafka.consumer.group-id"))
        .isEqualTo("quickfix-gateway-0");
  }
}
