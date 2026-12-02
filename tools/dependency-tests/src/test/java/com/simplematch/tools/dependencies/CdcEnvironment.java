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
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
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
  final Network network;
  final PostgreSQLContainer postgres;
  final List<KafkaContainer> brokers = new ArrayList<>();
  final GenericContainer<?> worker;
  final List<GenericContainer<?>> workers;
  private final List<GenericContainer<?>> sharedCriticalWorkers;
  private final boolean marketData;
  private final boolean criticalCdc;
  private final Map<String, Integer> initialPorts = new HashMap<>();
  private final List<String> stableBrokerAddresses = new ArrayList<>();
  CdcConnect connect;
  DriverManagerDataSource database;

  CdcEnvironment(int replication) throws IOException {
    this(replication, CaptureProfile.CRITICAL);
  }

  static CdcEnvironment criticalCdc() throws IOException {
    return new CdcEnvironment(1, CaptureProfile.CRITICAL, System.getenv(KAFKA_OPTS), true);
  }

  static CdcEnvironment marketData() throws IOException {
    return new CdcEnvironment(1, CaptureProfile.MARKET_DATA);
  }

  static CdcEnvironment marketDataRecovery() throws IOException {
    return new CdcEnvironment(3, CaptureProfile.MARKET_DATA);
  }

  /** Shares the physical dependencies while keeping critical and Market Data capture groups distinct. */
  static CdcEnvironment marketDataPressure() throws IOException {
    return new CdcEnvironment(3, CaptureProfile.SHARED_PRESSURE);
  }

  /** Selects the Connect groups in the disposable fixture. */
  enum CaptureProfile { CRITICAL, MARKET_DATA, SHARED_PRESSURE }

  private CdcEnvironment(int replication, CaptureProfile profile) throws IOException {
    this(replication, profile, System.getenv(KAFKA_OPTS));
  }

  /** Prepares the selected fixture with an explicit caller JVM option string. */
  CdcEnvironment(int replication, CaptureProfile profile, String inheritedKafkaOptions)
      throws IOException {
    this(replication, profile, inheritedKafkaOptions, false);
  }

  private CdcEnvironment(int replication, CaptureProfile profile, String inheritedKafkaOptions,
      boolean criticalCdc) throws IOException {
    if (criticalCdc && profile != CaptureProfile.CRITICAL) {
      throw new IllegalArgumentException("Critical CDC startup requires the critical capture profile");
    }
    this.replication = replication;
    this.marketData = profile != CaptureProfile.CRITICAL;
    this.criticalCdc = criticalCdc;
    // Docker requires a user-configured subnet for explicit broker IPv4 addresses.
    // The lower half is reserved for Docker's dynamic assignments, so stopped brokers
    // keep their high-half addresses available when other containers start.
    network = marketData && replication == 3
        ? Network.builder().createNetworkCmdModifier(
            command -> command.withIpam(brokerNetworkIpam(UUID.fromString(runId)))).build()
        : Network.newNetwork();
    final String kafkaOptions = summaryOptions(inheritedKafkaOptions);
    final PostgreSQLContainer pg =
        new PostgreSQLContainer("postgres:18.4")
            .withNetwork(network)
            .withNetworkAliases("postgres")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withLabel("simplematch.run", runId)
            .withLabel("simplematch.test", "s2-cdc")
            .withStartupTimeout(Duration.ofSeconds(90));
    if (criticalCdc) {
      final String runDatabase = "simplematch_run_" + runId.replace("-", "");
      pg.withDatabaseName(runDatabase)
          .withCommand("postgres", "-c", "wal_level=logical", "-c",
              "cluster_name=" + runDatabase);
    }
    postgres = pg;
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
    worker = newWorker(internalBootstrap, "connect", marketData, kafkaOptions);
    workers = marketData
        ? List.of(worker, newWorker(internalBootstrap, "connect-peer", true, kafkaOptions))
        : List.of(worker);
    sharedCriticalWorkers = profile == CaptureProfile.SHARED_PRESSURE
        ? List.of(newWorker(internalBootstrap, "connect-critical", false, kafkaOptions))
        : List.of();
  }

  private static String summaryOptions(String inherited) {
    final String otherOptions =
        inherited == null ? "" : NMT_OPTION.matcher(inherited).replaceAll("").strip();
    return otherOptions.isEmpty() ? NMT_SUMMARY : otherOptions + " " + NMT_SUMMARY;
  }

  /** Gives each run a small, isolated subnet without reserving a single global fixture CIDR. */
  private static com.github.dockerjava.api.model.Network.Ipam brokerNetworkIpam(UUID identity) {
    // 198.18.0.0/15 is reserved for isolated benchmarking; /28 yields 8192 run choices.
    final int slot = identity.hashCode() & 0x1fff;
    final String base = "198." + (18 + (slot >>> 12)) + "." + ((slot >>> 4) & 0xff)
        + "." + ((slot & 0xf) << 4);
    return new com.github.dockerjava.api.model.Network.Ipam().withConfig(
        new com.github.dockerjava.api.model.Network.Ipam.Config()
            .withSubnet(base + "/28").withIpRange(base + "/29"));
  }

  private GenericContainer<?> newWorker(String internalBootstrap, String hostname,
      boolean marketDataGroup, String kafkaOptions) throws IOException {
    final int workerPort = availablePort();
    final String prefix = marketDataGroup ? "simplematch-market-data-connect" : "s2";
    final var container =
        new GenericContainer<>("quay.io/debezium/connect:3.6.0.Final")
            .withNetwork(network)
            .withEnv("BOOTSTRAP_SERVERS", internalBootstrap)
            .withEnv("GROUP_ID", marketDataGroup ? prefix + "-local" : prefix + "-" + runId)
            // This single-worker fixture has no absent peer to await after a broker outage.
            .withEnv("CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS", "0")
            .withEnv("CONFIG_STORAGE_TOPIC", marketDataGroup ? prefix + "-configs" : prefix + "-config")
            .withEnv("OFFSET_STORAGE_TOPIC", prefix + "-offsets")
            .withEnv("STATUS_STORAGE_TOPIC", prefix + "-status")
            // Debezium's entrypoint passes CONNECT_* properties to the worker configuration.
            .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", Integer.toString(replication))
            .withEnv("OFFSET_FLUSH_INTERVAL_MS", marketDataGroup ? "1000" : "60000")
            .withEnv("HEAP_OPTS", "-Xms256m -Xmx512m")
            .withEnv(KAFKA_OPTS, kafkaOptions)
            .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
            .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.converters.ByteArrayConverter")
            .withEnv("ADVERTISED_HOST_NAME", hostname)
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
                            marketDataGroup && replication == 3
                                ? RestartPolicy.noRestart()
                                : RestartPolicy.onFailureRestart(0)))
            .waitingFor(Wait.forHttp("/connectors").forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(2))
            .withLabel("simplematch.test", "s2-cdc")
            .withLabel("simplematch.run", runId);
    if (marketData) {
      container.withCreateContainerCmdModifier(
          command -> command.getHostConfig().withMemory(1024L * 1024 * 1024));
    }
    if (marketDataGroup) {
      container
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
    if (criticalCdc) {
      try (var provisioner = new CriticalCdcProvisioner()) {
        start(provisioner);
      }
    } else {
      start(null);
    }
  }

  void start(CriticalCdcProvisioner provisioner) throws Exception {
    if (criticalCdc != (provisioner != null)) {
      throw new IllegalArgumentException("Critical CDC startup needs its provisioning gate");
    }
    postgres.start();
    database =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    if (provisioner != null) {
      provisioner.install(postgres, runId);
    } else if (marketData) {
      FlywayOwners.connect("market-data-projection", database).migrate();
    }
    if (provisioner == null && (!marketData || !sharedCriticalWorkers.isEmpty())) {
      for (CdcOwner owner : CdcOwner.values()) {
        FlywayOwners.connect(owner.service, database).migrate();
      }
    }
    if (marketData && replication == 3) {
      pinBrokerAddresses();
    }
    Startables.deepStart(brokers.stream()).join();
    if (marketData && replication == 3) {
      brokerAddresses();
    }
    for (var broker : brokers) {
      initialPorts.put(broker.getContainerId(), broker.getMappedPort(9092));
    }
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap()))) {
      final var topics = new ArrayList<NewTopic>();
      if (marketData) {
        topics.addAll(List.of(
            new NewTopic("marketdata.events", 15, (short) replication)
                .configs(Map.of(
                    "min.insync.replicas", replication == 3 ? "2" : "1",
                    "unclean.leader.election.enable", "false")),
            new NewTopic("matching.events", 15, (short) replication)));
        if (replication == 3) {
          topics.add(new NewTopic("cdc-recovery-probe", 1, (short) replication)
              .configs(Map.of("min.insync.replicas", "2")));
        }
      }
      if (!marketData || !sharedCriticalWorkers.isEmpty()) {
        topics.addAll(List.of(
                  new NewTopic("matching.commands", 15, (short) replication)
                      .configs(
                          Map.of(
                              "min.insync.replicas",
                              replication == 3 ? "2" : "1",
                              "unclean.leader.election.enable",
                              "false")),
                    new NewTopic("account.lifecycle", 3, (short) replication)));
      }
      admin.createTopics(topics).all().get(30, java.util.concurrent.TimeUnit.SECONDS);
    }
    Startables.deepStart(allWorkers().stream()).join();
    for (var connectWorker : allWorkers()) {
      initialPorts.put(connectWorker.getContainerId(), connectWorker.getMappedPort(8083));
    }
    connect = new CdcConnect("http://" + worker.getHost() + ":" + worker.getMappedPort(8083));
    if (marketData) {
      connect.register("market-data-projection", postgres);
    } else {
      for (CdcOwner owner : CdcOwner.values()) {
        if (provisioner == null) {
          connect.register(owner, postgres);
        } else {
          connect.register(owner, postgres, provisioner.login(owner), provisioner.password(owner));
        }
      }
    }
    if (!sharedCriticalWorkers.isEmpty()) {
      final var critical = criticalConnect();
      for (CdcOwner owner : CdcOwner.values()) {
        critical.register(owner, postgres);
      }
    }
  }

  /** Returns every worker owned by this fixture, including the optional shared critical group. */
  List<GenericContainer<?>> allWorkers() {
    return java.util.stream.Stream.concat(workers.stream(), sharedCriticalWorkers.stream()).toList();
  }

  CdcConnect criticalConnect() {
    assertEquals(1, sharedCriticalWorkers.size());
    return endpoint(sharedCriticalWorkers.getFirst());
  }

  GenericContainer<?> criticalWorker() {
    assertEquals(1, sharedCriticalWorkers.size());
    return sharedCriticalWorkers.getFirst();
  }

  String bootstrap() {
    return brokers.stream()
        .map(KafkaContainer::getBootstrapServers)
        .collect(Collectors.joining(","));
  }

  /** Keeps a broker's internal endpoint identity stable across real container stop/start. */
  private void pinBrokerAddresses() throws IOException {
    assertOwned(postgres);
    final var actual = postgres.getDockerClient().inspectNetworkCmd()
        .withNetworkId(network.getId()).exec();
    final var configs = actual.getIpam().getConfig().stream()
        .filter(config -> !config.getSubnet().contains(":"))
        .toList();
    assertEquals(1, configs.size(), "CDC network must have one IPv4 subnet");
    final var config = configs.getFirst();
    final var cidr = config.getSubnet().split("/", 2);
    assertEquals(2, cidr.length);
    final int prefix = Integer.parseInt(cidr[1]);
    assertTrue(prefix >= 0 && prefix <= 28, "CDC network has insufficient IPv4 capacity");
    final long hostMask = 0xffff_ffffL >>> prefix;
    final long first = Integer.toUnsignedLong(ByteBuffer.wrap(
        InetAddress.ofLiteral(cidr[0]).getAddress()).getInt()) & ~hostMask;
    final long broadcast = first | hostMask;
    final var occupied = new HashSet<String>();
    occupied.add(config.getGateway());
    actual.getContainers().values().forEach(container ->
        occupied.add(container.getIpv4Address().split("/", 2)[0]));
    // Allocate from the high end of the explicitly configured run-owned subnet,
    // outside the dynamic /29 pool. Docker rejects any conflicting reservation.
    long candidate = broadcast - 1;
    for (var broker : brokers) {
      String address;
      do {
        assertTrue(candidate > first, "No free broker address in CDC network");
        address = InetAddress.getByAddress(ByteBuffer.allocate(Integer.BYTES)
            .putInt((int) candidate--).array()).getHostAddress();
      } while (!occupied.add(address));
      final String pinned = address;
      stableBrokerAddresses.add(pinned);
      broker.withCreateContainerCmdModifier(command -> command.withIpv4Address(pinned));
    }
  }

  /** Returns the verified internal addresses in broker node-ID order. */
  List<String> brokerAddresses() {
    assertTrue(marketData && replication == 3);
    final var observed = brokers.stream().map(this::internalAddress).toList();
    assertEquals(stableBrokerAddresses, observed, "Run-owned broker internal address changed");
    return observed;
  }

  /** Fault injection only: destroys the stopped, run-owned Market Data capture history. */
  void simulateMarketDataSlotLoss() throws Exception {
    assertTrue(marketData);
    assertOwned(postgres);
    connect.requireStopped(MarketDataCdcPublication.CONNECTOR);
    final var jdbc = new org.springframework.jdbc.core.JdbcTemplate(database);
    final String slot = MarketDataCdcPublication.SLOT;
    assertEquals(1L, jdbc.queryForObject("""
        SELECT count(*) FROM pg_replication_slots
        WHERE slot_name = ? AND database = current_database() AND NOT active
        """, Long.class, slot));
    jdbc.queryForList("SELECT pg_drop_replication_slot(?)", slot);
    assertEquals(0L, jdbc.queryForObject(
        "SELECT count(*) FROM pg_replication_slots WHERE slot_name = ?", Long.class, slot));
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
    if (marketData && replication == 3) {
      brokerAddresses();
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
    final String advertised = candidate.getEnvMap().get("ADVERTISED_HOST_NAME");
    assertTrue(advertised != null && matches.getFirst().getAliases().contains(advertised),
        "Connect REST must advertise a hostname routable on the run-owned Docker network");
    return advertised + ":8083";
  }

  /** Records the actual bridge IP for stable broker endpoint checks across container restarts. */
  private String internalAddress(GenericContainer<?> candidate) {
    assertOwned(candidate);
    final var networks = candidate.getDockerClient().inspectContainerCmd(candidate.getContainerId())
        .exec().getNetworkSettings().getNetworks();
    final var matches = networks.values().stream()
        .filter(current -> network.getId().equals(current.getNetworkID())).toList();
    assertEquals(1, matches.size());
    return matches.getFirst().getIpAddress();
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
    owned.addAll(allWorkers());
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
