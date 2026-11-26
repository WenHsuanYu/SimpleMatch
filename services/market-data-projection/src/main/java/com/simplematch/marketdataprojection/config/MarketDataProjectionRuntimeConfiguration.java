package com.simplematch.marketdataprojection.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Enables Matching Event consumption and independent Redis cache scheduling. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableScheduling
@EnableConfigurationProperties(MarketDataProjectionProperties.class)
public class MarketDataProjectionRuntimeConfiguration {}
