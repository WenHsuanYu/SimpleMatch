package com.simplematch.config;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.ConfigurableEnvironment;

/** Installs shared typed configuration and derives the validated environment from Spring. */
@AutoConfiguration
@EnableConfigurationProperties(KafkaProperties.class)
public final class SimpleMatchAutoConfiguration {
  @Bean
  EnvironmentProperties environmentProperties(ConfigurableEnvironment environment) {
    return new EnvironmentProperties(
        new EnvironmentValidator().resolveAndValidate(environment));
  }
}
