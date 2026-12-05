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
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.jdbc.core.JdbcTemplate;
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
  final Network network;
  final PostgreSQLContainer postgres;
  final List<KafkaContainer> brokers = new ArrayList<>();
  final GenericContainer<?> worker;
  final List<GenericContainer<?>> workers;
  private final Map<String, Integer> initialPorts = new HashMap<>();
  private CdcRunEvidence.SourceIdentity sourceIdentity;
  CdcConnect connect;
  DriverManagerDataSource database;

  static CdcEnvironment criticalCdc() throws IOException {
    return new CdcEnvironment(1);
  }

  CdcEnvironment(int replication) throws IOException {
    this(replication, System.getenv(KAFKA_OPTS));
  }

  /** Prepares the selected fixture with an explicit caller JVM option string. */
  CdcEnvironment(int replication, String inheritedKafkaOptions)
      throws IOException {
    this.replication = replication;
    network = Network.newNetwork();
    final String kafkaOptions = summaryOptions(inheritedKafkaOptions);
    postgres = new PostgreSQLContainer("postgres:18.4")
            .withNetwork(network)
            .withNetworkAliases("postgres")
            .withDatabaseName("simplematch_run_" + runId.replace("-", ""))
            .withCommand("postgres", "-c", "wal_level=logical", "-c",
                "cluster_name=simplematch_run_" + runId.replace("-", ""))
            .withLabel("simplematch.run", runId)
            .withLabel("simplematch.test", "s2-cdc")
            .withStartupTimeout(Duration.ofSeconds(90));
    final String voters =
        IntStream.range(0, replication)
            .mapToObj(i -> (i + 1) + "@kafka-" + i + ":9094")
            .collect(Collectors.joining(","));
    for (int index = 0; index < replication; index++) {
      final String hostname = "kafka-" + index;
      final int hostPort = availablePort();
      brokers.add(
          new KafkaContainer("apache/kafka:4.4.0")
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
                  })
              .withListener(hostname + ":19092")
              .withEnv("KAFKA_NODE_ID", Integer.toString(index + 1))
              .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", voters)
              .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
              .withEnv("KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE", "false")
              .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
              .withEnv(KAFKA_OPTS, kafkaOptions)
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
    worker = newWorker(internalBootstrap, kafkaOptions);
    workers = List.of(worker);
  }

  private static String summaryOptions(String inherited) {
    final String otherOptions =
        inherited == null ? "" : NMT_OPTION.matcher(inherited).replaceAll("").strip();
    return otherOptions.isEmpty() ? NMT_SUMMARY : otherOptions + " " + NMT_SUMMARY;
  }

  private GenericContainer<?> newWorker(String internalBootstrap, String kafkaOptions)
      throws IOException {
    final int workerPort = availablePort();
    final String prefix = "s2";
    final var container =
        new GenericContainer<>("quay.io/debezium/connect:3.6.0.Final")
            .withNetwork(network)
            .withEnv("BOOTSTRAP_SERVERS", internalBootstrap)
            .withEnv("GROUP_ID", prefix + "-" + runId)
            // This single-worker fixture has no absent peer to await after a broker outage.
            .withEnv("CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS", "0")
            .withEnv(
                "CONFIG_STORAGE_TOPIC", prefix + "-config")
            .withEnv("OFFSET_STORAGE_TOPIC", prefix + "-offsets")
            .withEnv("STATUS_STORAGE_TOPIC", prefix + "-status")
            // Debezium's entrypoint passes CONNECT_* properties to the worker configuration.
            .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("OFFSET_FLUSH_INTERVAL_MS", "60000")
            .withEnv("HEAP_OPTS", "-Xms256m -Xmx512m")
            .withEnv(KAFKA_OPTS, kafkaOptions)
            .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
            .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.converters.ByteArrayConverter")
            .withEnv("ADVERTISED_HOST_NAME", "connect")
            .withNetworkAliases("connect")
            .withExposedPorts(8083)
            .withCreateContainerCmdModifier(command ->
                command
                    .getHostConfig()
                    .withPortBindings(
                        new PortBinding(
                            Ports.Binding.bindIpAndPort("127.0.0.1", workerPort),
                            ExposedPort.tcp(8083)))
                    .withRestartPolicy(RestartPolicy.onFailureRestart(0)))
            .waitingFor(Wait.forHttp("/connectors").forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(2))
            .withLabel("simplematch.test", "s2-cdc")
            .withLabel("simplematch.run", runId);
    return container;
  }

  /** Selects a private ephemeral port; a competing bind makes container startup fail closed. */
  private static int availablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  void start() throws Exception {
    try (var provisioner = new CriticalCdcProvisioner()) {
      start(provisioner);
    }
  }

  void start(CriticalCdcProvisioner provisioner) throws Exception {
    if (provisioner == null) {
      throw new IllegalArgumentException("Critical CDC startup needs its provisioning gate");
    }
    sourceIdentity = CdcRunEvidence.captureSource();
    postgres.start();
    database =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    provisioner.install(postgres, runId);
    Startables.deepStart(brokers.stream()).join();
    for (var broker : brokers) {
      initialPorts.put(broker.getContainerId(), broker.getMappedPort(9092));
    }
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap()))) {
      final var topics = new ArrayList<NewTopic>();
      topics.addAll(List.of(
          new NewTopic("matching.commands", 5, (short) replication)
              .configs(Map.of("min.insync.replicas", replication == 3 ? "2" : "1",
                  "unclean.leader.election.enable", "false")),
          new NewTopic("account.lifecycle", 5, (short) replication)));
      admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);
    }
    Startables.deepStart(allWorkers().stream()).join();
    for (var connectWorker : allWorkers()) {
      initialPorts.put(connectWorker.getContainerId(), connectWorker.getMappedPort(8083));
    }
    connect = new CdcConnect("http://" + worker.getHost() + ":" + worker.getMappedPort(8083));
    for (CdcOwner owner : CdcOwner.values()) {
      connect.register(owner, postgres, provisioner.login(owner), provisioner.password(owner));
    }
  }

  CdcRunEvidence.SourceIdentity sourceIdentity() {
    return Objects.requireNonNull(sourceIdentity, "CDC startup has not begun");
  }

  /** Returns the sole run-owned Connect worker. */
  List<GenericContainer<?>> allWorkers() {
    return workers;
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
    connect.awaitAll();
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
            admin.describeCluster().nodes().get(5, TimeUnit.SECONDS).size()
                == replication;
      } catch (ExecutionException
          | TimeoutException unavailable) {
        Thread.sleep(250);
      }
    }
    assertTrue(ready, "Kafka brokers did not recover");
    for (var broker : brokers) {
      assertBinding(broker, 9092);
    }
  }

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
    final List<AutoCloseable> owned = new ArrayList<>();
    owned.addAll(allWorkers());
    owned.addAll(brokers);
    owned.add(postgres);
    owned.add(network);
    RuntimeException failure = null;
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
