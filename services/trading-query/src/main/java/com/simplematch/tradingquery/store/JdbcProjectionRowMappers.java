package com.simplematch.tradingquery.store;

import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSource;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.model.QueryOrderIdentity;
import com.simplematch.tradingquery.model.QueryOrderView;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.UUID;

/** Maps JDBC rows into immutable query read models. */
final class JdbcProjectionRowMappers {
  private JdbcProjectionRowMappers() {}

  static QueryOrderView order(ResultSet resultSet, int ignored) throws SQLException {
    return new QueryOrderView(
        new QueryOrderIdentity(
            resultSet.getObject(1, UUID.class).toString(),
            resultSet.getObject(2, UUID.class).toString(),
            new InstrumentRef(resultSet.getString(3), resultSet.getString(4)),
            resultSet.getString(5)),
        resultSet.getString(6),
        resultSet.getLong(7),
        new QueryOrderView.SourceStamp(
            resultSet.getString(8),
            resultSet.getLong(9),
            resultSet.getObject(10, LocalDate.class)));
  }

  static QueryExecutionView execution(ResultSet resultSet, int ignored) throws SQLException {
    return new QueryExecutionView(
        HexFormat.of().formatHex(resultSet.getBytes(1)),
        new QueryOrderIdentity(
            resultSet.getObject(2, UUID.class).toString(),
            resultSet.getObject(3, UUID.class).toString(),
            new InstrumentRef(resultSet.getString(4), resultSet.getString(5)),
            resultSet.getString(6)),
        new QueryExecutionView.FillTerms(
            resultSet.getLong(7),
            resultSet.getLong(8),
            resultSet.getLong(9),
            resultSet.getLong(10),
            resultSet.getLong(11)),
        new QueryExecutionView.ExecutionSource(
            resultSet.getString(12),
            resultSet.getLong(13),
            resultSet.getObject(14, LocalDate.class)));
  }

  static QueryAccountSummaryView account(ResultSet resultSet, int ignored) throws SQLException {
    return new QueryAccountSummaryView(
        resultSet.getObject(1, UUID.class).toString(),
        resultSet.getString(2),
        new QueryAccountSummaryView.ReservedExposure(
            resultSet.getLong(3), resultSet.getLong(4)),
        QueryAccountSummaryView.StatusReason.ofNullable(
            resultSet.getString(5), resultSet.getString(6)),
        new QueryAccountSource(resultSet.getString(7), resultSet.getLong(8)));
  }

  static QueryAccountCapacityView capacity(ResultSet rows, int ignored) throws SQLException {
    return new QueryAccountCapacityView(
        rows.getObject(1, UUID.class).toString(),
        rows.getObject(2, LocalDate.class),
        rows.getLong(3),
        new QueryAccountCapacityView.NotionalLimits(
            rows.getBigDecimal(4).toPlainString(),
            rows.getBigDecimal(5).toPlainString(),
            rows.getBigDecimal(6).toPlainString(),
            rows.getBigDecimal(7).toPlainString()),
        new QueryAccountSource(
            rows.getObject(8, UUID.class).toString(), rows.getLong(9)));
  }

  static QueryFreshness.PartitionFreshness freshness(ResultSet resultSet, int ignored)
      throws SQLException {
    return new QueryFreshness.PartitionFreshness(
        resultSet.getString(1),
        resultSet.getInt(2),
        resultSet.getLong(3),
        resultSet.getString(4),
        resultSet.getLong(5));
  }
}
