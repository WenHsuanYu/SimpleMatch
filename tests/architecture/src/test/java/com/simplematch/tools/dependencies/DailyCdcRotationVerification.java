package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.jdbc.JdbcTestUtils;

/**
 * Verifies #382 daily CDC outbox retirement and Kafka topic recreation on real PostgreSQL 18.4,
 * Debezium Connect 3.6, and Kafka 4.4 without resetting slots, publications, or Connect offsets.
 */
final class DailyCdcRotationVerification {
  void verify() throws Exception {
    try (var environment = CdcEnvironment.criticalCdc();
        var credentials = new CriticalCdcProvisioner()) {
      environment.start(credentials);
      final var riskRuntime = new JdbcTemplate(
          credentials.runtimeSource(environment.postgres, CdcOwner.RISK));
      final var accountRuntime = new JdbcTemplate(
          credentials.runtimeSource(environment.postgres, CdcOwner.ACCOUNT));
      final var riskMigrator = new JdbcTemplate(
          credentials.migratorSource(environment.postgres, CdcOwner.RISK));
      final var accountMigrator = new JdbcTemplate(
          credentials.migratorSource(environment.postgres, CdcOwner.ACCOUNT));
      final var riskOutbox = new CdcOutbox(
          credentials.runtimeSource(environment.postgres, CdcOwner.RISK));
      final var accountOutbox = new CdcOutbox(
          credentials.runtimeSource(environment.postgres, CdcOwner.ACCOUNT));

      final String bootstrap = environment.bootstrap();
      final String oldCmdTopicId = topicId(bootstrap, "matching.commands");
      final String oldAcctTopicId = topicId(bootstrap, "account.lifecycle");

      // 1. Publish Day-1 events and record Risk CDC first-observation evidence.
      final UUID day1RiskId = UUID.fromString(
          riskOutbox.insert(CdcOwner.RISK, "day1-risk", 1).path("inserted_event_id").asString());
      final UUID day1AcctId = UUID.fromString(
          accountOutbox.insert(CdcOwner.ACCOUNT, "day1-acct", 1)
              .path("inserted_event_id").asString());
      awaitEventId(bootstrap, "matching.commands", day1RiskId.toString());
      awaitEventId(bootstrap, "account.lifecycle", day1AcctId.toString());

      riskRuntime.update(
          """
          INSERT INTO risk_service.cdc_delivery_observation
            (command_id, topic, partition_id, kafka_offset, observed_at_unix_ms, envelope_sha256)
          SELECT command_id, topic, COALESCE(kafka_partition_id, 0), 0, 100,
                 risk_service.cdc_outbox_envelope_sha256(o)
          FROM risk_service.outbox o WHERE command_id = ?
          """,
          day1RiskId);

      // 2. Runtime roles remain strictly append-only (no DELETE on outbox).
      assertThrows(
          DataAccessException.class,
          () -> riskRuntime.update("DELETE FROM risk_service.outbox"));
      assertThrows(
          DataAccessException.class,
          () -> accountRuntime.update("DELETE FROM account_service.outbox"));

      // 3. Stop connectors (KIP-875), verify replication slots become inactive, retire completed
      //    Day-1 outboxes under migrator/maintenance role, and recreate topics with fresh IDs.
      environment.connect.stop(CdcOwner.RISK);
      environment.connect.stop(CdcOwner.ACCOUNT);
      final var adminJdbc = new JdbcTemplate(environment.database);
      awaitReplicationSlotsInactive(adminJdbc);
      assertEquals(1, riskMigrator.update(
          "DELETE FROM risk_service.outbox WHERE command_id = ?", day1RiskId));
      assertEquals(1, accountMigrator.update(
          "DELETE FROM account_service.outbox WHERE event_id = ?", day1AcctId));
      assertEquals(
          1,
          JdbcTestUtils.countRowsInTableWhere(
              riskRuntime,
              "risk_service.cdc_delivery_observation",
              "command_id = '" + day1RiskId + "'"));

      recreateBusinessTopics(bootstrap);
      assertNotEquals(oldCmdTopicId, topicId(bootstrap, "matching.commands"));
      assertNotEquals(oldAcctTopicId, topicId(bootstrap, "account.lifecycle"));

      // 4. Resume connectors without resetting slots or publications; Day-2 publishes cleanly
      //    with zero stale Day-1 records re-emitted.
      environment.connect.resume(CdcOwner.RISK);
      environment.connect.resume(CdcOwner.ACCOUNT);

      assertEquals(
          2,
          JdbcTestUtils.countRowsInTableWhere(
              adminJdbc,
              "pg_replication_slots",
              "slot_name IN ('risk_service_outbox', 'account_service_outbox')"));
      assertEquals(
          2,
          JdbcTestUtils.countRowsInTableWhere(
              adminJdbc,
              "pg_publication",
              "pubname IN ('dbz_risk_service_outbox', 'dbz_account_service_outbox')"));

      final UUID day2RiskId = UUID.fromString(
          riskOutbox.insert(CdcOwner.RISK, "day2-risk", 1).path("inserted_event_id").asString());
      final UUID day2AcctId = UUID.fromString(
          accountOutbox.insert(CdcOwner.ACCOUNT, "day2-acct", 1)
              .path("inserted_event_id").asString());

      final List<String> day2RiskIds =
          awaitEventId(bootstrap, "matching.commands", day2RiskId.toString());
      final List<String> day2AcctIds =
          awaitEventId(bootstrap, "account.lifecycle", day2AcctId.toString());
      assertEquals(List.of(day2RiskId.toString()), day2RiskIds);
      assertEquals(List.of(day2AcctId.toString()), day2AcctIds);
    }
  }

  private static void awaitReplicationSlotsInactive(JdbcTemplate adminJdbc)
      throws InterruptedException {
    final Instant deadline = Instant.now().plusSeconds(30);
    while (Instant.now().isBefore(deadline)) {
      if (JdbcTestUtils.countRowsInTableWhere(
              adminJdbc,
              "pg_replication_slots",
              "slot_name IN ('risk_service_outbox', 'account_service_outbox') AND active = true")
          == 0) {
        return;
      }
      Thread.sleep(200);
    }
    throw new IllegalStateException("Debezium replication slots remained active after pause");
  }

  private static String topicId(String bootstrap, String topic) throws Exception {
    final Instant deadline = Instant.now().plusSeconds(30);
    try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
      while (true) {
        try {
          return admin.describeTopics(List.of(topic)).allTopicNames()
              .get(15, TimeUnit.SECONDS).get(topic).topicId().toString();
        } catch (ExecutionException retryable) {
          if (!Instant.now().isBefore(deadline)) {
            throw retryable;
          }
          Thread.sleep(200);
        }
      }
    }
  }

  private static void recreateBusinessTopics(String bootstrap) throws Exception {
    final List<String> names = List.of("matching.commands", "account.lifecycle");
    try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
      admin.deleteTopics(names).all().get(15, TimeUnit.SECONDS);
      final Instant deadline = Instant.now().plusSeconds(30);
      while (Instant.now().isBefore(deadline)) {
        final Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
        if (names.stream().noneMatch(existing::contains)) {
          break;
        }
        Thread.sleep(200);
      }
      admin.createTopics(List.of(
          new NewTopic("matching.commands", 5, (short) 1),
          new NewTopic("account.lifecycle", 5, (short) 1))).all().get(15, TimeUnit.SECONDS);
    }
  }

  private static List<String> awaitEventId(String bootstrap, String topic, String expectedId) {
    try (var consumer = new KafkaConsumer<String, byte[]>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.GROUP_ID_CONFIG, "rotation-check-" + UUID.randomUUID(),
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
      final List<TopicPartition> partitions = new ArrayList<>();
      for (int p = 0; p < 5; p++) {
        partitions.add(new TopicPartition(topic, p));
      }
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      final List<String> seen = new ArrayList<>();
      final Instant deadline = Instant.now().plusSeconds(60);
      while (Instant.now().isBefore(deadline)) {
        for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
          final var header = record.headers().lastHeader("id");
          if (header != null) {
            final String id = new String(header.value(), StandardCharsets.UTF_8);
            seen.add(id);
            if (expectedId.equals(id)) {
              return seen;
            }
          }
        }
      }
      assertTrue(seen.contains(expectedId),
          "Expected CDC event " + expectedId + " on " + topic + ", saw " + seen);
      return seen;
    }
  }
}
