package com.simplematch.tools.dependencies;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.simplematch.tools.recovery.CdcOutboxProbe;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** Reads real durable outbox rows and delegates transition selection to the shared verifier. */
final class CdcOutbox {
  private final JdbcClient db;
  private final JdbcTemplate jdbc;
  private final ObjectMapper mapper = new ObjectMapper();

  CdcOutbox(DataSource source) {
    this.jdbc = new JdbcTemplate(source);
    this.db = JdbcClient.create(jdbc);
  }

  JsonNode insert(CdcOwner owner, String identity, int version) {
    final UUID event = UUID.randomUUID();
    final long timestamp = System.currentTimeMillis();
    final byte[] payload =
        (owner.name() + "-private-payload-" + version).getBytes(StandardCharsets.UTF_8);
    final String sql =
        "INSERT INTO "
            + owner.schema()
            + ".outbox"
            + " (" + owner.outboxIdColumn() + ",topic,message_key,kafka_partition_id,payload,"
            + "payload_type,headers_json,aggregate_type,aggregate_id,"
            + "created_at_unix_ms,created_at)"
            + " VALUES (?,?,?,?,?,?,?,?,?,?,?)";
    var statement =
        db.sql(sql)
            .param(1, event)
            .param(2, owner.topic())
            .param(3, owner.name().toLowerCase(Locale.ROOT) + "-account");
    if (owner == CdcOwner.RISK) {
      statement = statement.param(4, version % 3);
    } else {
      statement = statement.param(4, null, Types.INTEGER);
    }
    statement
        .param(5, payload)
        .param(6, owner.payloadType)
        .param(7, "{\"trace-id\":\"" + event + "\"}")
        .param(8, owner.aggregateType)
        .param(9, identity)
        .param(10, timestamp)
        .param(
            11,
            Timestamp.valueOf(
                LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneOffset.UTC)))
        .update();
    return eventScope(owner, identity).put("inserted_event_id", event.toString());
  }

  void assertRiskAppendOnlyBeforeObservation(UUID event) {
    assertEquals(
        0L,
        db.sql("SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE command_id = ?")
            .param(event)
            .query(Long.class)
            .single());
    for (String sql : List.of(
        "UPDATE risk_service.outbox SET payload = decode('ff', 'hex') WHERE command_id = ?",
        "DELETE FROM risk_service.outbox WHERE command_id = ?")) {
      assertThatThrownBy(() -> db.sql(sql).param(event).update())
          .isInstanceOf(DataAccessException.class)
          .rootCause()
          .isInstanceOf(SQLException.class)
          .extracting(error -> ((SQLException) error).getSQLState())
          .isEqualTo("42501");
    }
    assertThatThrownBy(() -> jdbc.execute("TRUNCATE risk_service.outbox CASCADE"))
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

  JsonNode baseline(CdcOwner owner, String identity) {
    final ObjectNode result = eventScope(owner, identity).put("schema_version", 1);
    final var ids = result.putArray("event_ids");
    db.sql(
            "SELECT " + owner.outboxIdColumn() + "::text FROM "
                + owner.schema()
                + ".outbox WHERE aggregate_type = ? AND aggregate_id = ?")
        .params(owner.aggregateType, identity)
        .query(String.class)
        .list()
        .forEach(ids::add);
    return result;
  }

  JsonNode probe(CdcOwner owner, String identity, JsonNode baseline) {
    final ObjectNode request = eventScope(owner, identity);
    if (baseline != null) {
      request.set("baseline", baseline);
    }
    final var observed = request.putArray("rows");
    db.sql(
            "SELECT "
                + owner.outboxIdColumn() + "::text,topic,message_key,kafka_partition_id,payload,"
                + "payload_type,headers_json,aggregate_type,aggregate_id,"
                + "round(extract(epoch from created_at)*1000)::bigint FROM "
                + owner.schema()
                + ".outbox WHERE aggregate_type = ? AND aggregate_id = ? ORDER BY"
                + " created_at," + owner.outboxIdColumn())
        .params(owner.aggregateType, identity)
        .query(rows -> {
          final ObjectNode row = observed.addObject();
          row.put("event_id", rows.getString(1))
              .put("topic", rows.getString(2))
              .put("message_key", rows.getString(3));
          final Integer partition = (Integer) rows.getObject(4);
          if (partition == null) {
            row.putNull("explicit_partition");
          } else {
            row.put("explicit_partition", partition);
          }
          row.put("payload_hex", HexFormat.of().formatHex(rows.getBytes(5)));
          row.put("payload_type", rows.getString(6))
              .put("headers_json", rows.getString(7))
              .put("aggregate_type", rows.getString(8))
              .put("aggregate_id", rows.getString(9))
              .put("created_at_unix_ms", rows.getLong(10));
        });
    return CdcOutboxProbe.select(request);
  }

  private ObjectNode eventScope(CdcOwner owner, String identity) {
    return mapper
        .createObjectNode()
        .put("schema", owner.schema())
        .put("aggregate_type", owner.aggregateType)
        .put("aggregate_id", identity);
  }
}
