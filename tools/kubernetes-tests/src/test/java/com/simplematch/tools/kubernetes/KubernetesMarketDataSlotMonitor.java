package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.Set;

/** Reads slot checkpoint and streaming state without altering shared PostgreSQL ownership. */
final class KubernetesMarketDataSlotMonitor {
  private final KubernetesPostgres postgres;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataSlotMonitor(KubernetesPostgres postgres) {
    this.postgres = postgres;
  }

  JsonNode slot(String name) throws Exception {
    return json.readTree(
        postgres.execute(
            """
            SELECT COALESCE((SELECT json_build_object('name', s.slot_name, 'active', s.active,
              'plugin', s.plugin, 'database', s.database, 'activePid', s.active_pid,
              'restartLsn', s.restart_lsn::text, 'confirmedLsn', s.confirmed_flush_lsn::text,
              'restartBytes', pg_wal_lsn_diff(s.restart_lsn, '0/0')::bigint,
              'confirmedBytes', pg_wal_lsn_diff(s.confirmed_flush_lsn, '0/0')::bigint,
              'walStatus', s.wal_status, 'invalidationReason', s.invalidation_reason, 'state', r.state)
              FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON s.active_pid = r.pid
              WHERE s.slot_name = :'slot'), 'null'::json)::text;
            """,
            Map.of("slot", name)));
  }

  boolean streaming(String name) throws Exception {
    final var current = slot(name);
    return current.path("active").asBoolean()
        && current.path("activePid").asLong(-1) > 0
        && "pgoutput".equals(current.path("plugin").asText())
        && "simplematch".equals(current.path("database").asText())
        && Set.of("reserved", "extended").contains(current.path("walStatus").asText())
        && current.path("invalidationReason").isNull()
        && "streaming".equals(current.path("state").asText());
  }
}
