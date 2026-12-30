package com.simplematch.tools.kubernetes;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.api.model.Status;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.ExecListener;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.readiness.Readiness;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * 單一 E2E 場景的 K8s 邊界環境：透過 Fabric8 原生管理 Secret、Pod 查詢、
 * LocalPortForward 與標準 JDBC 連線，並在 close() 時統一釋放所有轉發資源.
 */
public final class KubernetesScenarioContext implements AutoCloseable {

  public static final String OWNER_LABEL = "simplematch.io/run-id";

  private final KubernetesClient k8s;
  private final ScenarioRun run;
  private final List<Closeable> resources = new ArrayList<>();

  /** Defines ScenarioRun. */
  public record ScenarioRun(String namespace, String runId) {
    /** Defines ScenarioRun. */
    public ScenarioRun {
      if (namespace == null || namespace.isBlank()) {
        throw new IllegalArgumentException("namespace must not be blank");
      }
      if (runId == null || runId.isBlank()) {
        throw new IllegalArgumentException("runId must not be blank");
      }
    }
  }

  /** Defines SecretSpec. */
  public record SecretSpec(String name, Map<String, String> stringData) {
    /** Defines SecretSpec. */
    public SecretSpec {
      if (name == null || name.isBlank()) {
        throw new IllegalArgumentException("secret name must not be blank");
      }
      stringData = Map.copyOf(Objects.requireNonNull(stringData, "stringData"));
    }
  }

  /** Defines KubernetesScenarioContext. */
  public KubernetesScenarioContext(KubernetesClient k8s, ScenarioRun run) {
    this.k8s = Objects.requireNonNull(k8s, "k8s");
    this.run = Objects.requireNonNull(run, "run");
  }

  /** Defines client. */
  public KubernetesClient client() {
    return k8s;
  }

  /** Defines namespace. */
  public String namespace() {
    return run.namespace();
  }

  /** Defines runId. */
  public String runId() {
    return run.runId();
  }

  /** Defines upsertSecret. */
  public void upsertSecret(SecretSpec spec) {
    final Secret secret = new SecretBuilder()
        .withNewMetadata()
          .withName(spec.name())
          .withNamespace(run.namespace())
          .addToLabels(OWNER_LABEL, run.runId())
        .endMetadata()
        .withStringData(spec.stringData())
        .build();
    k8s.secrets().inNamespace(run.namespace())
        .resource(secret)
        .createOr(NonDeletingOperation::update);
  }

  /** Reads a ConfigMap's data entries from the scenario namespace. */
  public Map<String, String> readConfigMap(String name) {
    final var configMap = k8s.configMaps().inNamespace(run.namespace()).withName(name).get();
    if (configMap == null || configMap.getData() == null) {
      throw new IllegalStateException("ConfigMap not found or empty: " + name);
    }
    return Map.copyOf(configMap.getData());
  }

  /** Defines readSecret. */
  public Map<String, String> readSecret(String name) {
    final Secret secret = k8s.secrets().inNamespace(run.namespace()).withName(name).get();
    if (secret == null || secret.getData() == null) {
      throw new IllegalStateException("Secret not found or empty: " + name);
    }
    final var decoder = Base64.getDecoder();
    return secret.getData().entrySet().stream()
        .collect(Collectors.toUnmodifiableMap(
            Map.Entry::getKey,
            e -> new String(decoder.decode(e.getValue()), StandardCharsets.UTF_8)));
  }

  /** Defines requireSingleReadyPod. */
  public Pod requireSingleReadyPod(String appName) {
    final List<Pod> readyPods = k8s.pods().inNamespace(run.namespace())
        .withLabel("app.kubernetes.io/name", appName)
        .list()
        .getItems()
        .stream()
        .filter(Readiness::isPodReady)
        .toList();
    if (readyPods.size() != 1) {
      throw new IllegalStateException(
          "Expected exactly 1 ready Pod for " + appName + ", found " + readyPods.size());
    }
    return readyPods.getFirst();
  }

  /** Defines forwardService. */
  public LocalPortForward forwardService(String serviceName, int remotePort) {
    final LocalPortForward forward = k8s.services()
        .inNamespace(run.namespace())
        .withName(serviceName)
        .portForward(remotePort);
    resources.add(forward);
    return forward;
  }

  /** Defines forwardService. */
  public LocalPortForward forwardService(String serviceName, int remotePort, int localPort) {
    final LocalPortForward forward = k8s.services()
        .inNamespace(run.namespace())
        .withName(serviceName)
        .portForward(remotePort, localPort);
    resources.add(forward);
    return forward;
  }

  /** Defines forwardPod. */
  public LocalPortForward forwardPod(String podName, int remotePort) {
    final LocalPortForward forward = k8s.pods()
        .inNamespace(run.namespace())
        .withName(podName)
        .portForward(remotePort);
    resources.add(forward);
    return forward;
  }

  /** Defines readSecretBytes. */
  public Map<String, byte[]> readSecretBytes(String name) {
    final Secret secret = k8s.secrets().inNamespace(run.namespace()).withName(name).get();
    if (secret == null || secret.getData() == null) {
      throw new IllegalStateException("Secret not found or empty: " + name);
    }
    final var decoder = Base64.getDecoder();
    return secret.getData().entrySet().stream()
        .collect(Collectors.toUnmodifiableMap(
            Map.Entry::getKey,
            e -> decoder.decode(e.getValue())));
  }

  /** Executes a command inside a pod container via the Kubernetes exec API and returns stdout. */
  public String execInPod(String podName, String containerName, Duration budget, String... command)
      throws Exception {
    final var stdout = new ByteArrayOutputStream();
    final var stderr = new ByteArrayOutputStream();
    final var finished = new CountDownLatch(1);
    final var exitCode = new AtomicInteger(-1);
    final var failure = new AtomicReference<Throwable>();
    try (ExecWatch _ = k8s.pods()
        .inNamespace(run.namespace())
        .withName(podName)
        .inContainer(containerName)
        .writingOutput(stdout)
        .writingError(stderr)
        .usingListener(new ExecListener() {
          @Override
          public void onFailure(Throwable t, Response failureResponse) {
            failure.compareAndSet(null, t);
            finished.countDown();
          }

          @Override
          public void onClose(int code, String reason) {
            exitCode.compareAndSet(-1, code);
            finished.countDown();
          }

          @Override
          public void onExit(int code, Status status) {
            exitCode.set(code);
            finished.countDown();
          }
        })
        .exec(command)) {
      if (!finished.await(budget.toMillis(), TimeUnit.MILLISECONDS)) {
        throw new IllegalStateException("Timed out executing command in pod " + podName);
      }
    }
    if (failure.get() != null) {
      throw new IllegalStateException("Exec failed in pod " + podName, failure.get());
    }
    final String errText = stderr.toString(StandardCharsets.UTF_8);
    if (exitCode.get() != 0) {
      throw new IllegalStateException(
          "Exec exited with code " + exitCode.get() + " in pod " + podName + ": " + errText);
    }
    return stdout.toString(StandardCharsets.UTF_8);
  }

  /** Defines openPostgresConnection. */
  public Connection openPostgresConnection(String database, String user, String password)
      throws SQLException {
    final LocalPortForward pgForward = forwardService("postgres", 5432);
    final String jdbcUrl =
        "jdbc:postgresql://127.0.0.1:" + pgForward.getLocalPort() + "/" + database;
    final Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
    resources.add(() -> {
      try {
        conn.close();
      } catch (SQLException e) {
        throw new IOException("Failed to close PostgreSQL connection", e);
      }
    });
    return conn;
  }

  @Override
  public void close() throws IOException {
    IOException firstFailure = null;
    for (int i = resources.size() - 1; i >= 0; i--) {
      try {
        resources.get(i).close();
      } catch (IOException e) {
        if (firstFailure == null) {
          firstFailure = e;
        } else {
          firstFailure.addSuppressed(e);
        }
      }
    }
    resources.clear();
    if (firstFailure != null) {
      throw firstFailure;
    }
  }
}
