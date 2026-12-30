package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Exposes the gateway admission state shared by the new and cancel FIX paths. */
@Configuration(proxyBeanMethods = false)
public class GatewayAdmissionConfiguration {
  @Bean
  AdmissionGate gatewayAdmissionGate(DurableIntentStore store) {
    return new AdmissionGate(store::isAvailable);
  }
}
