package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.util.List;
import java.util.UUID;

/** Owns a fresh business environment for one verification run. */
final class KubernetesBusinessEnvironment implements VerificationResources {
  private final KubernetesSettings settings = KubernetesSettings.selected();
  private KubernetesPrerequisites inputs;
  private KubernetesImages images;
  private KindEnvironment kind;
  private KubernetesScenarioTarget target;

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
    this.credentials = java.util.Objects.requireNonNull(credentials);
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
    final var facts = new RiskCommandProbe(settings, inputs, target).execute();
    verifyBusinessTopics();
    return facts;
  }

  void verifyMissingRiskCredentialBlocksRestart() throws Exception {
    new KubernetesRiskCredentialDenial(target).verify();
  }

  @Override
  public void preflight() throws Exception {
    final String expected = credentials == null ? "risk-command" : "resting-buy";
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
    final var namespace =
        new KubernetesNamespace(kind.client(), kind.namespace(), run.runId());
    namespace.create();
    images.load(kind, run);
    requireStorageClass();
    target =
        new KubernetesScenarioTarget(
            kind.client(),
            kind.namespace(),
            run,
            namespace.uid(),
            images.replacements());
    new RiskCommandDeployment(
            settings,
            inputs,
            images,
            target,
            KindApiEgress.controlPlaneIp(kind.client(), kind.cluster()))
        .start(credentials, admission, queryCredentials);
    if (inputs.profile().runsMatching()) {
      kind.client().requireMatchingFleet(kind.namespace(),
          images.replacements().get("simplematch-matching:local"),
          run.evidence().resolve("matching-fleet-initial.log"));
    }
  }

  private void requireStorageClass() throws Exception {
    final var expected =
        new ObjectMapper(new YAMLFactory())
            .readTree(
                settings.root().resolve("deploy/kind/simplematch-live-storageclass.yaml").toFile());
    if (kind.client()
        .find("get", "storageclass", "simplematch-rwo-pod", "--ignore-not-found", "-o", "json")
        .isEmpty()) {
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
    } else {
      KubernetesDiagnostics.collect(kind.client(), run);
    }
  }

  @Override
  public void cleanup(VerificationContext run) throws Exception {
    if (kind != null) {
      kind.cleanup();
    }
  }

  void verifyBusinessTopics() throws Exception {
    RiskCommandDeployment.requireBusinessTopicsUnchanged(target, "after-business");
  }

  record PublicOrder(
      KubernetesSettings settings,
      KubernetesInput input,
      KubernetesScenarioTarget target,
      KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials) {}
}
