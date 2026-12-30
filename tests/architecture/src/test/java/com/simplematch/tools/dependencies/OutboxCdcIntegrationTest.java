package com.simplematch.tools.dependencies;

import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Retains exact outbox publication, dependency outages and actual crash-induced redelivery. */
@Tag("live")
class OutboxCdcIntegrationTest {
  @Test
  @ResourceLock("cdc-cluster")
  @Timeout(value = 8, unit = TimeUnit.MINUTES)
  void dedicatedCriticalCdcLoginsCaptureAndReplayOnRealPostgresConnectKafka()
      throws Exception {
    new CriticalCdcPublication().verify();
  }

  @ParameterizedTest(name = "critical connector startup refuses {0}")
  @EnumSource(
      value = CriticalCdcProvisioner.Drift.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = "NONE")
  @Timeout(value = 4, unit = TimeUnit.MINUTES)
  void criticalConnectorStartupRefusesMissingPublicationOrRevokedSelect(
      CriticalCdcProvisioner.Drift drift) throws Exception {
    new CriticalCdcPublication().verifyFailClosedBeforeStartingConnect(drift);
  }

  @Test
  @Timeout(value = 8, unit = TimeUnit.MINUTES)
  void riskObserverDurablyRecordsBeforeKafkaAckAndReplaysWithoutSkippingConflicts()
      throws Exception {
    new RiskCdcObserverTransport().verify();
  }

  @Test
  @ResourceLock("cdc-cluster")
  @Timeout(value = 6, unit = TimeUnit.MINUTES)
  void dailyOutboxRetirementAndTopicRotationPreserveSlotsAndPreventStalePublication()
      throws Exception {
    new DailyCdcRotationVerification().verify();
  }
}
