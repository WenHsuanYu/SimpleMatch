package com.simplematch.queryservice.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.queryservice.runtime.QueryMarketReferenceArtifactLoader;
import com.simplematch.queryservice.runtime.QueryMarketReferenceInstallationService;
import com.simplematch.queryservice.runtime.QueryMarketReferenceStartupInstaller;
import com.simplematch.queryservice.runtime.QueryProjectionRebuildService;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;

/** Wires artifact installation. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(QueryServiceProperties.class)
public class QueryServiceRuntimeConfiguration {
  /** Supplies a module-aware Jackson mapper for the shared artifact codec. */
  @Bean
  ObjectMapper queryServiceObjectMapper() {
    return new ObjectMapper()
        .findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
  }

  /** Creates the verified mounted-artifact loader used by the active reference model. */
  @Bean
  QueryMarketReferenceArtifactLoader queryMarketReferenceArtifactLoader(
      ResourceLoader resourceLoader, ObjectMapper objectMapper, QueryServiceProperties properties,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile) {
    return new QueryMarketReferenceArtifactLoader(
        resourceLoader, objectMapper, properties, topologyProfile);
  }

  /** Creates the explicit artifact installation operation. */
  @Bean
  QueryMarketReferenceInstallationService queryMarketReferenceInstallationService(
      QueryMarketReferenceArtifactLoader loader,
      QueryProjectionRebuildService rebuildService,
      Clock queryServiceClock) {
    return new QueryMarketReferenceInstallationService(loader, rebuildService, queryServiceClock);
  }

  /** Registers the opt-in startup cutover for production's mounted final artifact. */
  @Bean
  QueryMarketReferenceStartupInstaller queryMarketReferenceStartupInstaller(
      QueryMarketReferenceInstallationService installationService,
      QueryServiceProperties properties) {
    return new QueryMarketReferenceStartupInstaller(installationService, properties);
  }

}
