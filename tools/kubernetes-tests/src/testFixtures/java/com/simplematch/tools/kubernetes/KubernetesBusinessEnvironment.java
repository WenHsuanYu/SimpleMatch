package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Owns a fresh business state independently of the selected cluster lifetime. */
final class KubernetesBusinessEnvironment implements VerificationResources {
  private final KubernetesSettings settings = KubernetesSettings.selected();
  private KubernetesPrerequisites inputs;
  private KubernetesImages images;
  private KindEnvironment kind;
  private KubernetesNamespace namespace;
  private KubernetesScenarioTarget target;
  private JsonNode generatedRiskSecret;

  private final KubernetesFixCredentials credentials;
  private final KubernetesGatewayAdmission admission;
  private final KubernetesQueryCredentials queryCredentials;

  KubernetesBusinessEnvironment() {
    credentials = null;
    admission = null;
    queryCredentials = null;
  }

  KubernetesBusinessEnvironment(KubernetesFixCredentials credentials, UUID account) {
    this(credentials, account, UUID.randomUUID());
  }

  KubernetesBusinessEnvironment(KubernetesFixCredentials credentials, UUID account, UUID seller) {
    this.credentials = Objects.requireNonNull(credentials);
    admission = new KubernetesGatewayAdmission();
    queryCredentials = new KubernetesQueryCredentials(account, seller);
  }

  PublicOrder publicOrder() {
    return new PublicOrder(
        settings, inputs.input(), target, admission, queryCredentials);
  }

  void verify(VerificationRun.Scenario scenario) throws Exception {
    VerificationRun.verify(new VerificationRequest(settings.evidence()), this, scenario);
  }

  RiskCommandProbe.Facts submitAndObserve() throws Exception {
    return new RiskCommandProbe(settings, inputs, target).execute();
  }

  void verifyMissingRiskCredentialBlocksRestart() throws Exception {
    new KubernetesRiskCredentialDenial(target).verify();
  }

  /** Proves credential denial and restores the original run-generated Secret. */
  void verifyRiskCredentialDenialAndRestore() throws Exception {
    new KubernetesRiskCredentialDenial(target).verifyAndRestore(
        Objects.requireNonNull(generatedRiskSecret, "No Risk credential retained for restoration"));
    generatedRiskSecret = null;
  }

  void verifyInitialMatchingFleet() throws Exception {
    kind.client().requireMatchingFleet(kind.namespace(),
        images.replacements().get("simplematch-matching:local"),
        target.run().evidence().resolve("matching-fleet-initial.log"));
  }

  @Override
  public void preflight() throws Exception {
    final String expected = credentials == null ? "risk-command" : "backend-acceptance";
    if (!expected.equals(settings.scenario())) {
      throw new IllegalArgumentException(
          "selected Jupiter scenario differs from the build profile");
    }
    inputs = KubernetesPrerequisites.observe(settings);
    images = KubernetesImages.observe(settings, inputs.profile());
  }

  @Override
  public void create(VerificationContext run) throws Exception {
    kind = new KindEnvironment(settings, run);
    kind.prepare();
    final var workers = KubernetesImages.workerNodes(kind.client(), kind.nodeNames());
    requireStorageClass();
    namespace = new KubernetesNamespace(kind.client(), kind.namespace(), run.runId());
    namespace.create();
    final long acquisitionStarted = System.nanoTime();
    images.load(kind, run, workers);
    System.getLogger(KubernetesBusinessEnvironment.class.getName()).log(
        System.Logger.Level.INFO, "Image acquisition: {0} ms",
        Duration.ofNanos(System.nanoTime() - acquisitionStarted).toMillis());
    target =
        new KubernetesScenarioTarget(
            kind.client(),
            kind.namespace(),
            run,
            namespace.uid(),
            images.replacements());
    final var riskSecret = new KubernetesBackendDeployment(
            settings,
            inputs,
            images,
            target,
            KindApiEgress.controlPlaneIp(kind.client(), kind.cluster()))
        .start(credentials, admission, queryCredentials);
    if (inputs.profile().runsMatching()) {
      generatedRiskSecret = riskSecret;
    }
  }

  private void requireStorageClass() throws Exception {
    final var expected =
        new ObjectMapper(new YAMLFactory())
            .readTree(
                settings.root().resolve("deploy/kind/local-storageclass.yaml").toFile());
    if (kind.client()
        .find("get", "storageclass", "simplematch-rwo-pod", "--ignore-not-found", "-o", "json")
        .isEmpty()) {
      if (!kind.ownsCluster()) {
        throw new IllegalStateException("Local verification requires preinstalled StorageClass");
      }
      kind.client().create(expected);
    }
    final var current =
        kind.client().read("get", "storageclass", "simplematch-rwo-pod", "-o", "json");
    for (String key : List.of("provisioner", "reclaimPolicy", "volumeBindingMode")) {
      if (!expected.path(key).equals(current.path(key))) {
        throw new IllegalStateException("canonical StorageClass differs: " + key);
      }
    }
  }

  @Override
  public void diagnose(VerificationContext run) throws Exception {
    if (kind == null) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "No cluster creation was attempted. See the original JUnit failure.\n");
    } else if (!kind.prepared()) {
      kind.diagnoseSetup();
    } else if (!kind.ownsCluster()
        && (namespace == null || !namespace.ownsCurrent())) {
      Files.writeString(run.evidence().resolve("diagnostics-setup.txt"),
          "No confirmed run-owned namespace; refusing namespace diagnostics.\n");
    } else {
      KubernetesDiagnostics.collect(kind.client(), run);
    }
  }

  @Override
  public void cleanup(VerificationContext run) throws Exception {
    generatedRiskSecret = null;
    if (kind != null) {
      if (!kind.ownsCluster() && namespace != null) {
        KubernetesTeardown.clean(namespace::cleanup, kind::cleanup);
      } else {
        kind.cleanup();
      }
    }
  }

  record PublicOrder(
      KubernetesSettings settings,
      KubernetesInput input,
      KubernetesScenarioTarget target,
      KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials) {}
}
