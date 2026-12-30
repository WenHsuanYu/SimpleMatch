package com.simplematch.riskservice.cdc;

/** Durable port for exact Kafka observations and admission-lag refreshes. */
public interface CdcDeliveryProgressStore {
  /**
   * Records a Kafka observation when it belongs to this service's outbox.
   *
   * @param observation exact event and Kafka position observed by the consumer
   * @return whether the observation was newly recorded, already recorded, conflicting, or not
   *     correlated
   */
  CdcDeliveryObservationResult recordObservation(CdcDeliveryObservation observation);

  /**
   * Refreshes the admission metric from durable outbox and observation state.
   *
   * <p>The caller must hold a transaction on the store's PostgreSQL datasource, at READ COMMITTED
   * isolation, across this operation. The implementation verifies both requirements and locks the
   * durable metric row before measuring so competing replicas serialize their snapshots and
   * updates. An equal or older measuring timestamp fails closed without extending freshness.
   *
   * @param metricName durable metric row to update
   * @param topic outbox topic whose undelivered events are measured
   * @param measuredAtUnixMs timestamp assigned to the refresh
   * @return measured backlog and oldest-undelivered age
   * @throws IllegalStateException if the transaction, isolation, metric row, or strictly newer
   *     measurement timestamp requirement is not satisfied
   */
  CdcDeliverySnapshot refreshLag(String metricName, String topic, long measuredAtUnixMs);
}
