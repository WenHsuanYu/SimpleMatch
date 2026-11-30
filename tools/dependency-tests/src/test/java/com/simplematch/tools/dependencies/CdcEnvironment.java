package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.github.dockerjava.api.model.RestartPolicy;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Node;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Owns only one disposable PostgreSQL, Kafka and Connect environment and its fault targets. */
final class CdcEnvironment implements AutoCloseable {
  private static final String KAFKA_OPTS = "KAFKA_OPTS";
  private static final String NMT_SUMMARY = "-XX:NativeMemoryTracking=summary";
  private static final Pattern NMT_OPTION =
      Pattern.compile("(?<!\\S)-XX:NativeMemoryTracking=(?:off|summary|detail)(?:\\s+|$)");

  final String runId = UUID.randomUUID().toString();
  final int replication;
  final Network network = Network.newNetwork();
  final PostgreSQLContainer postgres;
  final List<KafkaContainer> brokers = new ArrayList<>();
  final GenericContainer<?> worker;
  final List<GenericContainer<?>> workers;
  private final boolean marketData;
  private final Map<String, Integer> initialPorts = new HashMap<>();
  CdcConnect connect;
  DriverManagerDataSource database;

  CdcEnvironment(int replication) throws IOException {
    this(replication, false);
  }

  static CdcEnvironment marketData() throws IOException {
    return new CdcEnvironment(1, true);
  }

  static CdcEnvironment marketDataRecovery() throws IOException {
    return new CdcEnvironment(3, true);
  }

  private CdcEnvironment(int replication, boolean marketData) throws IOException {
    this(replication, marketData, System.getenv(KAFKA_OPTS));
  }

  /** Prepares the fixture with an explicit caller JVM option string. */
  CdcEnvironment(int replication, boolean marketData, String inheritedKafkaOptions)
      throws IOException {
    this.replication = replication;
    this.marketData = marketData;
    final String kafkaOptions = summaryOptions(inheritedKafkaOptions);
    postgres =
        new PostgreSQLContainer("postgres:18.4")
            .withNetwork(network)
            .withNetworkAliases("postgres")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withLabel("simplematch.run", runId)
            .withLabel("simplematch.test", "s2-cdc")
            .withStartupTimeout(Duration.ofSeconds(90));
    if (marketData) {
      postgres.withCreateContainerCmdModifier(
          command -> command.getHostConfig().withMemory(768L * 1024 * 1024));
    }
    final String voters =
        IntStream.range(0, replication)
            .mapToObj(i -> (i + 1) + "@kafka-" + i + ":9094")
            .collect(Collectors.joining(","));
    for (int index = 0; index < replication; index++) {
      final String hostname = "kafka-" + index;
      final int hostPort = availablePort();
      brokers.add(
          new KafkaContainer("apache/kafka:4.4.0")
              .withEnv(KAFKA_OPTS, kafkaOptions)
              .withNetwork(network)
              .withCreateContainerCmdModifier(
                  command -> {
                    command.withHostName(hostname);
                    command
                        .getHostConfig()
                        .withPortBindings(
                            new PortBinding(
                                Ports.Binding.bindIpAndPort("127.0.0.1", hostPort),
                                ExposedPort.tcp(9092)));
                    if (marketData) {
                      command.getHostConfig().withMemory(1024L * 1024 * 1024);
                    }
                  })
              .withListener(hostname + ":19092")
              .withEnv("KAFKA_NODE_ID", Integer.toString(index + 1))
              .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", voters)
              .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
              .withEnv("KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE", "false")
              .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
              .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", Integer.toString(replication))
              .withEnv(
                  "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", Integer.toString(replication))
              .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", replication == 3 ? "2" : "1")
              .withLabel("simplematch.test", "s2-cdc")
              .withLabel("simplematch.run", runId)
              .withStartupTimeout(Duration.ofMinutes(2)));
    }
    final String internalBootstrap =
        IntStream.range(0, replication)
            .mapToObj(i -> "kafka-" + i + ":19092")
            .collect(Collectors.joining(","));
    worker = newWorker(internalBootstrap, "connect", kafkaOptions);
    workers = marketData
        ? List.of(worker, newWorker(internalBootstrap, "connect-peer", kafkaOptions))
        : List.of(worker);
  }

  private static String summaryOptions(String inherited) {
    final String otherOptions =
        inherited == null ? "" : NMT_OPTION.matcher(inherited).replaceAll("").strip();
    return otherOptions.isEmpty() ? NMT_SUMMARY : otherOptions + " " + NMT_SUMMARY;
  }

  private GenericContainer<?> newWorker(String internalBootstrap, String hostname,
      String kafkaOptions) throws IOException {
    final int workerPort = availablePort();
    final String prefix = marketData ? "simplematch-market-data-connect" : "s2";
    final var container =
        new GenericContainer<>("quay.io/debezium/connect:3.6.0.Final")
            .withEnv(KAFKA_OPTS, kafkaOptions)
            .withNetwork(network)
            .withEnv("BOOTSTRAP_SERVERS", internalBootstrap)
            .withEnv("GROUP_ID", marketData ? prefix + "-local" : prefix + "-" + runId)
            // This single-worker fixture has no absent peer to await after a broker outage.
            .withEnv("CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS", "0")
            .withEnv("CONFIG_STORAGE_TOPIC", marketData ? prefix + "-configs" : prefix + "-config")
            .withEnv("OFFSET_STORAGE_TOPIC", prefix + "-offsets")
            .withEnv("STATUS_STORAGE_TOPIC", prefix + "-status")
            .withEnv("CONFIG_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("OFFSET_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("STATUS_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("OFFSET_FLUSH_INTERVAL_MS", marketData ? "1000" : "60000")
            .withEnv("HEAP_OPTS", "-Xms256m -Xmx512m")
            .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
            .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.converters.ByteArrayConverter")
            .withEnv("REST_ADVERTISED_HOST_NAME", hostname)
            .withNetworkAliases(hostname)
            .withExposedPorts(8083)
            .withCreateContainerCmdModifier(
                command ->
                    command
                        .getHostConfig()
                        .withPortBindings(
                            new PortBinding(
                                Ports.Binding.bindIpAndPort("127.0.0.1", workerPort),
                                ExposedPort.tcp(8083)))
                        .withRestartPolicy(
                            marketData && replication == 3
                                ? RestartPolicy.noRestart()
                                : RestartPolicy.onFailureRestart(0)))
            .waitingFor(Wait.forHttp("/connectors").forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(2))
            .withLabel("simplematch.test", "s2-cdc")
            .withLabel("simplematch.run", runId);
    if (marketData) {
      container
          .withCreateContainerCmdModifier(
              command -> command.getHostConfig().withMemory(1024L * 1024 * 1024))
          .withEnv("CONNECT_PRODUCER_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION", "1")
          .withEnv("CONNECT_PRODUCER_ACKS", "all")
          .withEnv("CONNECT_PRODUCER_ENABLE_IDEMPOTENCE", "true");
    }
    return container;
  }

  /** Selects a private ephemeral port; a competing bind makes container startup fail closed. */
  private static int availablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  void start() throws Exception {
    postgres.start();
    database =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    if (marketData) {
      FlywayOwners.connect("market-data-projection", database).migrate();
    } else {
      for (CdcOwner owner : CdcOwner.values()) {
        FlywayOwners.connect(owner.service, database).migrate();
      }
    }
    Startables.deepStart(brokers.stream()).join();
    for (var broker : brokers) {
      initialPorts.put(broker.getContainerId(), broker.getMappedPort(9092));
    }
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap()))) {
      if (marketData) {
        final var topics = new ArrayList<>(List.of(
            new NewTopic("marketdata.events", 15, (short) replication)
                .configs(Map.of(
                    "min.insync.replicas", replication == 3 ? "2" : "1",
                    "unclean.leader.election.enable", "false")),
            new NewTopic("matching.events", 15, (short) replication)));
        if (replication == 3) {
          topics.add(new NewTopic("cdc-recovery-probe", 1, (short) replication)
              .configs(Map.of("min.insync.replicas", "2")));
        }
        admin
            .createTopics(topics)
            .all()
            .get(30, java.util.concurrent.TimeUnit.SECONDS);
      } else {
        admin
          .createTopics(
              List.of(
                  new NewTopic("matching.commands", 15, (short) replication)
                      .configs(
                          Map.of(
                              "min.insync.replicas",
                              replication == 3 ? "2" : "1",
                              "unclean.leader.election.enable",
                              "false")),
                  new NewTopic("account.lifecycle", 3, (short) replication)))
          .all()
          .get(30, java.util.concurrent.TimeUnit.SECONDS);
      }
    }
    Startables.deepStart(workers.stream()).join();
    for (var connectWorker : workers) {
      initialPorts.put(connectWorker.getContainerId(), connectWorker.getMappedPort(8083));
    }
    connect = new CdcConnect("http://" + worker.getHost() + ":" + worker.getMappedPort(8083));
    if (marketData) {
      connect.register("market-data-projection", postgres);
    } else {
      for (CdcOwner owner : CdcOwner.values()) {
        connect.register(owner, postgres);
      }
    }
  }

  String bootstrap() {
    return brokers.stream()
        .map(KafkaContainer::getBootstrapServers)
        .collect(Collectors.joining(","));
  }

  private void assertBinding(GenericContainer<?> container, int port) {
    final var binding =
        container
            .getDockerClient()
            .inspectContainerCmd(container.getContainerId())
            .exec()
            .getNetworkSettings()
            .getPorts()
            .getBindings()
            .get(ExposedPort.tcp(port));
    assertEquals(
        Integer.toString(initialPorts.get(container.getContainerId())),
        binding[0].getHostPortSpec(),
        "Run-owned port binding changed");
  }

  void stopBrokers() {
    for (var broker : brokers) {
      assertOwned(broker);
      assertBinding(broker, 9092);
      broker.getDockerClient().stopContainerCmd(broker.getContainerId()).withTimeout(10).exec();
    }
  }

  void startBrokers() throws Exception {
    for (var broker : brokers) {
      assertOwned(broker);
      broker.getDockerClient().startContainerCmd(broker.getContainerId()).exec();
    }
    awaitBrokers();
    if (marketData) {
      connect.awaitState("market-data-projection-outbox", "RUNNING");
    } else {
      connect.awaitAll();
    }
  }

  private void awaitBrokers() throws Exception {
    final Instant deadline = Instant.now().plusSeconds(90);
    boolean ready = false;
    while (Instant.now().isBefore(deadline) && !ready) {
      try (Admin admin =
          Admin.create(
              Map.of(
                  "bootstrap.servers",
                  bootstrap(),
                  "default.api.timeout.ms",
                  "5000",
                  "request.timeout.ms",
                  "5000"))) {
        ready =
            admin.describeCluster().nodes().get(5, java.util.concurrent.TimeUnit.SECONDS).size()
                == replication;
      } catch (java.util.concurrent.ExecutionException
          | java.util.concurrent.TimeoutException unavailable) {
        Thread.sleep(250);
      }
    }
    assertTrue(ready, "Kafka brokers did not recover");
    for (var broker : brokers) {
      assertBinding(broker, 9092);
    }
  }

  /** Resolves an observed task address to one of this run's exact live worker containers. */
  GenericContainer<?> workerForTask(String address) {
    final var matches = workers.stream().filter(candidate -> workerAddress(candidate).equals(address))
        .toList();
    assertEquals(1, matches.size(), "Task worker_id must identify one owned worker");
    return matches.getFirst();
  }

  String workerAddress(GenericContainer<?> candidate) {
    assertOwned(candidate);
    final var networks = candidate.getDockerClient().inspectContainerCmd(candidate.getContainerId())
        .exec().getNetworkSettings().getNetworks();
    final var matches = networks.values().stream()
        .filter(current -> network.getId().equals(current.getNetworkID())).toList();
    assertEquals(1, matches.size());
    return matches.getFirst().getIpAddress() + ":8083";
  }

  CdcConnect endpoint(GenericContainer<?> candidate) {
    assertOwned(candidate);
    assertBinding(candidate, 8083);
    return new CdcConnect("http://" + candidate.getHost() + ":" + initialPorts.get(candidate.getContainerId()));
  }

  ProcessIdentity process(GenericContainer<?> candidate) {
    assertOwned(candidate);
    final var state = candidate.getDockerClient().inspectContainerCmd(candidate.getContainerId())
        .exec().getState();
    return new ProcessIdentity(candidate.getContainerId(), state.getStartedAt(), state.getPidLong(),
        Boolean.TRUE.equals(state.getRunning()), state.getExitCodeLong());
  }

  /** Leaves the exact active worker stopped so that only its existing peer can take over. */
  ProcessIdentity killMarketDataWorker(GenericContainer<?> candidate) throws Exception {
    assertTrue(marketData && replication == 3 && workers.contains(candidate));
    assertBinding(candidate, 8083);
    assertTrue(process(candidate).running());
    candidate.getDockerClient().killContainerCmd(candidate.getContainerId()).withSignal("KILL").exec();
    final Instant deadline = Instant.now().plusSeconds(10);
    while (Instant.now().isBefore(deadline)) {
      final var current = process(candidate);
      if (!current.running()) {
        assertEquals(137L, current.exitCode());
        return current;
      }
      Thread.sleep(50);
    }
    throw new IllegalStateException("Killed worker did not stop");
  }

  ProcessIdentity restartMarketDataWorker(GenericContainer<?> candidate) throws Exception {
    assertTrue(marketData && replication == 3 && workers.contains(candidate));
    final var previous = process(candidate);
    assertTrue(!previous.running());
    candidate.getDockerClient().startContainerCmd(candidate.getContainerId()).exec();
    final Instant deadline = Instant.now().plusSeconds(90);
    while (Instant.now().isBefore(deadline)) {
      final var current = process(candidate);
      if (current.running() && !previous.startedAt().equals(current.startedAt())
          && endpoint(candidate).status("market-data-projection-outbox").has("tasks")) {
        return current;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Worker process did not restart");
  }

  /** Matches broker metadata to both configured node ID and frozen host port before stopping. */
  KafkaContainer brokerForLeader(Node leader) {
    assertTrue(marketData && replication == 3);
    final int index = leader.id() - 1;
    assertTrue(index >= 0 && index < brokers.size());
    final var candidate = brokers.get(index);
    assertOwned(candidate);
    assertBinding(candidate, 9092);
    assertEquals(leader.port(), initialPorts.get(candidate.getContainerId()).intValue());
    return candidate;
  }

  ProcessIdentity stopLeader(KafkaContainer candidate) {
    assertTrue(marketData && replication == 3 && brokers.contains(candidate));
    assertOwned(candidate);
    assertBinding(candidate, 9092);
    assertTrue(process(candidate).running());
    candidate.getDockerClient().stopContainerCmd(candidate.getContainerId()).withTimeout(10).exec();
    final var stopped = process(candidate);
    assertTrue(!stopped.running());
    return stopped;
  }

  ProcessIdentity restartLeader(KafkaContainer candidate) throws Exception {
    assertTrue(marketData && replication == 3 && brokers.contains(candidate));
    final var previous = process(candidate);
    assertTrue(!previous.running());
    candidate.getDockerClient().startContainerCmd(candidate.getContainerId()).exec();
    awaitBrokers();
    final var current = process(candidate);
    assertTrue(current.running() && !previous.startedAt().equals(current.startedAt()));
    return current;
  }

  record ProcessIdentity(String containerId, String startedAt, long pid, boolean running, long exitCode) {}

  void crashWorker() throws Exception {
    assertOwned(worker);
    assertBinding(worker, 8083);
    final var docker = worker.getDockerClient();
    final String id = worker.getContainerId();
    final var before = docker.inspectContainerCmd(id).exec();
    docker.killContainerCmd(id).withSignal("KILL").exec();
    final Instant deadline = Instant.now().plusSeconds(90);
    boolean replaced = false;
    while (Instant.now().isBefore(deadline) && !replaced) {
      final var current = docker.inspectContainerCmd(id).exec();
      if (!Boolean.TRUE.equals(current.getState().getRunning())) {
        assertEquals(137L, current.getState().getExitCodeLong());
        docker.startContainerCmd(id).exec();
      } else {
        replaced = !before.getState().getStartedAt().equals(current.getState().getStartedAt());
      }
      if (!replaced) {
        Thread.sleep(100);
      }
    }
    assertTrue(replaced, "Connect did not expose a new process incarnation");
    assertBinding(worker, 8083);
    connect.awaitAll();
  }

  private void assertOwned(GenericContainer<?> container) {
    final var actual =
        container.getDockerClient().inspectContainerCmd(container.getContainerId()).exec();
    assertEquals(runId, actual.getConfig().getLabels().get("simplematch.run"));
  }

  /** Removes every owned container and then the network, preserving all cleanup failures. */
  @Override
  public void close() {
    RuntimeException failure = null;
    final List<AutoCloseable> owned = new ArrayList<>();
    owned.addAll(workers);
    owned.addAll(brokers);
    owned.add(postgres);
    owned.add(network);
    for (AutoCloseable resource : owned) {
      try {
        resource.close();
      } catch (Exception error) {
        if (failure == null) {
          failure = new IllegalStateException("Owned CDC cleanup failed");
        }
        failure.addSuppressed(error);
      }
    }
    if (failure != null) {
      throw failure;
    }
  }
}
