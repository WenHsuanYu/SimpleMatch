package com.simplematch.riskservice.store;

import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_INVALID;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_MISSING;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_UNAVAILABLE;

import com.simplematch.riskservice.admission.AdmissionBackpressureException;
import com.simplematch.riskservice.admission.CdcLagReader;
import com.simplematch.riskservice.admission.CdcLagSnapshot;
import java.time.Instant;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.dao.IncorrectResultSizeDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** JDBC adapter that reads CDC delivery-lag metrics owned by risk-service. */
public class JdbcCdcLagReader implements CdcLagReader {
  private static final String READ_LAG_SQL =
      """
      SELECT lag_events, updated_at_unix_ms
      FROM risk_service.cdc_delivery_lag
      WHERE metric_name = :metricName
      """;

  private final JdbcClient jdbcClient;

  /** Creates the reader over Spring Boot's auto-configured JdbcClient. */
  public JdbcCdcLagReader(JdbcClient jdbcClient) {
    this.jdbcClient = jdbcClient;
  }

  /** Convenience constructor wrapping a caller-supplied JdbcTemplate. */
  public JdbcCdcLagReader(JdbcTemplate jdbcTemplate) {
    this(JdbcClient.create(jdbcTemplate));
  }

  @Override
  public CdcLagSnapshot read(String metricName) {
    if (metricName == null || metricName.isBlank()) {
      throw new IllegalArgumentException("metricName must not be blank");
    }
    try {
      return jdbcClient
          .sql(READ_LAG_SQL)
          .param("metricName", metricName)
          .query(
              (resultSet, rowNumber) ->
                  mapSnapshot(
                      resultSet.getObject("lag_events", Long.class),
                      resultSet.getObject("updated_at_unix_ms", Long.class),
                      metricName))
          .single();
    } catch (EmptyResultDataAccessException missingMetric) {
      throw new AdmissionBackpressureException(
          METRIC_MISSING, "CDC lag metric does not exist: " + metricName, missingMetric);
    } catch (IncorrectResultSizeDataAccessException invalidSize) {
      throw new AdmissionBackpressureException(
          METRIC_INVALID,
          "CDC lag metric query did not return exactly one row: " + metricName,
          invalidSize);
    } catch (DataAccessException unavailable) {
      throw new AdmissionBackpressureException(
          METRIC_UNAVAILABLE, "CDC lag metric cannot be read: " + metricName, unavailable);
    }
  }

  static CdcLagSnapshot mapSnapshot(Long lagEvents, Long updatedAtUnixMs, String metricName) {
    if (lagEvents == null || updatedAtUnixMs == null) {
      throw new AdmissionBackpressureException(
          METRIC_INVALID,
          "CDC metric lag_events or updated_at_unix_ms is null: " + metricName);
    }
    if (lagEvents < 0 || updatedAtUnixMs < 0) {
      throw new AdmissionBackpressureException(
          METRIC_INVALID,
          "CDC metric lag_events or updated_at_unix_ms is negative: " + metricName);
    }
    return new CdcLagSnapshot(lagEvents, Instant.ofEpochMilli(updatedAtUnixMs));
  }
}
