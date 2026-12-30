package com.simplematch.riskservice.store;

import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_INVALID;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_MISSING;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_UNAVAILABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.riskservice.admission.AdmissionBackpressureException;
import com.simplematch.riskservice.admission.CdcLagSnapshot;
import java.sql.ResultSet;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Verifies JDBC mapping and stable CDC lag read failures. */
class JdbcCdcLagReaderTest {

  @Test
  void readsLagAndUpdateTimestamp() throws Exception {
    final JdbcClient jdbcClient = stubSingleRow(12L, 1_000L);

    final CdcLagSnapshot snapshot = new JdbcCdcLagReader(jdbcClient).read("matching.commands");

    assertThat(snapshot.lagEvents()).isEqualTo(12L);
    assertThat(snapshot.updatedAt()).isEqualTo(Instant.ofEpochMilli(1_000L));
  }

  @Test
  void rejectsNullLagValue() throws Exception {
    final JdbcClient jdbcClient = stubSingleRow(null, 1_000L);

    assertThatThrownBy(() -> new JdbcCdcLagReader(jdbcClient).read("matching.commands"))
        .isInstanceOf(AdmissionBackpressureException.class)
        .satisfies(
            error ->
                assertThat(((AdmissionBackpressureException) error).reason())
                    .isEqualTo(METRIC_INVALID));
  }

  @Test
  void mapsMissingMetricToStableFailure() {
    final JdbcClient jdbcClient = stubFailure(new EmptyResultDataAccessException(1));

    assertThatThrownBy(() -> new JdbcCdcLagReader(jdbcClient).read("matching.commands"))
        .isInstanceOf(AdmissionBackpressureException.class)
        .satisfies(
            error ->
                assertThat(((AdmissionBackpressureException) error).reason())
                    .isEqualTo(METRIC_MISSING));
  }

  @Test
  void mapsDatabaseFailureToUnavailable() {
    final JdbcClient jdbcClient =
        stubFailure(new DataAccessResourceFailureException("database unavailable"));

    assertThatThrownBy(() -> new JdbcCdcLagReader(jdbcClient).read("matching.commands"))
        .isInstanceOf(AdmissionBackpressureException.class)
        .satisfies(
            error ->
                assertThat(((AdmissionBackpressureException) error).reason())
                    .isEqualTo(METRIC_UNAVAILABLE));
  }

  @SuppressWarnings("unchecked")
  private static JdbcClient stubSingleRow(Long lagEvents, Long updatedAtUnixMs) throws Exception {
    final JdbcClient jdbcClient = mock(JdbcClient.class);
    final JdbcClient.StatementSpec statement = mock(JdbcClient.StatementSpec.class);
    final JdbcClient.MappedQuerySpec<CdcLagSnapshot> query =
        mock(JdbcClient.MappedQuerySpec.class);
    final ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.getObject("lag_events", Long.class)).thenReturn(lagEvents);
    when(resultSet.getObject("updated_at_unix_ms", Long.class)).thenReturn(updatedAtUnixMs);
    when(jdbcClient.sql(anyString())).thenReturn(statement);
    when(statement.param(eq("metricName"), eq("matching.commands"))).thenReturn(statement);
    when(statement.query(any(RowMapper.class)))
        .thenAnswer(
            invocation -> {
              final RowMapper<CdcLagSnapshot> mapper = invocation.getArgument(0);
              when(query.single()).thenAnswer(ignored -> mapper.mapRow(resultSet, 0));
              return query;
            });
    return jdbcClient;
  }

  @SuppressWarnings("unchecked")
  private static JdbcClient stubFailure(RuntimeException failure) {
    final JdbcClient jdbcClient = mock(JdbcClient.class);
    final JdbcClient.StatementSpec statement = mock(JdbcClient.StatementSpec.class);
    final JdbcClient.MappedQuerySpec<CdcLagSnapshot> query =
        mock(JdbcClient.MappedQuerySpec.class);
    when(jdbcClient.sql(anyString())).thenReturn(statement);
    when(statement.param(eq("metricName"), eq("matching.commands"))).thenReturn(statement);
    when(statement.query(any(RowMapper.class))).thenReturn(query);
    when(query.single()).thenThrow(failure);
    return jdbcClient;
  }
}
