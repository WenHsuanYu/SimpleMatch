package com.simplematch.marketdataprojection.unified.kafka;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

/** Isolates the Unified source's exact wire bytes from the legacy String-key consumer. */
public final class UnifiedRawKafkaConsumers {
  private final Map<String, Object> configuration;

  /** Preserves broker/security settings while replacing both source deserializers. */
  public UnifiedRawKafkaConsumers(ConsumerFactory<Object, Object> applicationFactory) {
    final Map<String, Object> configuration =
        new HashMap<>(Objects.requireNonNull(applicationFactory).getConfigurationProperties());
    configuration.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    configuration.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    configuration.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    configuration.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    this.configuration = Map.copyOf(configuration);
  }

  /** Returns the dedicated source factory; never used by Standard consumers. */
  public ConsumerFactory<Object, Object> factory() {
    return new DefaultKafkaConsumerFactory<>(new HashMap<>(configuration));
  }
}
