package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Owns a fresh business environment and its independent namespace/node cleanup boundaries. */
final class KubernetesBusinessEnvironment implements VerificationResources {
  private final KubernetesSettings settings = KubernetesSettings.selected();
  private final BoundedCommand commands = settings.dockerContext().commands(settings.root());
  private KubernetesPrerequisites inputs;
  private KubernetesImages images;
  private KubernetesWorkloadImages workloadImages;
  private KindEnvironment kind;
  private KubernetesNamespace namespace;
  private KubernetesScenarioTarget target;
  private Optional<LocalMemoryEvidence> memory = Optional.empty();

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
        settings, inputs.input(), target, admission, queryCredentials, workloadImages);
  }

  VerificationRequest request() {
    return new VerificationRequest(settings.evidence(), settings.coordination());
  }

  RiskCommandProbe.Facts submitAndObserve(VerificationContext run) throws Exception {
    final var facts = new RiskCommandProbe(settings, inputs, target).execute();
    verifyRuntime(run);
    return facts;
  }

  void verifyMissingRiskCredentialBlocksRestart() throws Exception {
    new KubernetesRiskCredentialDenial(target).verify();
  }

  @Override
  public String preflight() throws Exception {
    final String expected = credentials == null ? "risk-command" : "resting-buy";
    if (!expected.equals(settings.scenario())) {
      throw new IllegalArgumentException(
          "selected Jupiter scenario differs from the build profile");
    }
    inputs = KubernetesPrerequisites.observe(settings);
    // A Local-only UMD candidate cannot consume the old shared PostgreSQL
    // superuser fixture. Refuse before image loading or kind creation.
    RiskCommandDeployment.requireSourceIdentityAndCredentials(inputs.profile());
    images = KubernetesImages.observe(settings, inputs.profile());
    KubernetesBuildInputs.requireCurrent(inputs, images);
    return "docker:" + inputs.daemonId();
  }

  @Override
  public void create(VerificationContext run) throws Exception {
    inputs.docker().requireCurrent(commands);
    requireVerificationSource();
    kind = new KindEnvironment(settings, run, inputs.docker());
    kind.prepare();
    namespace =
        new KubernetesNamespace(kind.client(), kind.namespace(), run.runId(), kind.state().uid());
    namespace.create();
    workloadImages = images.loadAndProbe(kind, run);
    requireStorageClass();
    target =
        new KubernetesScenarioTarget(
            kind.client(),
            kind.namespace(),
            run,
            kind.ownership(namespace.uid()),
            images.replacements(settings.tag()));
    if (settings.topologyProfile() == MatchingTopologyProfile.LOCAL_5_400) {
      if (inputs.memoryPlan().isEmpty()) {
        throw new IllegalStateException("Local memory plan was not established during preflight");
      }
      memory = Optional.of(new LocalMemoryEvidence(settings, target));
    }
    final RiskCommandDeployment.MemoryPhaseObserver phaseObserver =
        memory.isPresent() ? memory.orElseThrow()::sample : phase -> {};
    new RiskCommandDeployment(
            settings,
            inputs,
            images,
            target,
            KindApiEgress.controlPlaneIp(kind.client(), kind.cluster()),
            phaseObserver)
        .start(credentials, admission, queryCredentials);
    workloadImages.verify(kind.client(), run, "before-admission");
    if (inputs.profile().runsMatching()) {
      kind.client().requireMatchingFleet(kind.namespace(),
          images.replacements(settings.tag()).get("simplematch-matching:local"),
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
    inputs.docker().requireCurrent(commands);
    if (kind == null) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "No cluster creation was attempted. See the original JUnit failure.\n");
    } else if (!kind.state().prepared()) {
      kind.diagnoseSetup();
    } else {
      KubernetesDiagnostics.collect(kind.client(), run);
    }
  }

  @Override
  public void cleanup(VerificationContext run) throws Exception {
    inputs.docker().requireCurrent(commands);
    final var cluster = kind == null ? Optional.<OwnedKindCluster>empty() : kind.cleanupTarget();
    if (cluster.isPresent() && cluster.orElseThrow().isGone()) {
      kind.releasePrivateFiles();
      return;
    }
    KubernetesTeardown.clean(
        () -> {
          if (namespace != null) {
            namespace.cleanup(run.evidence());
          }
        },
        () -> {
          if (cluster.isPresent()) {
            final var owned = cluster.orElseThrow();
            deleteAndConfirmGone(owned::delete, owned::isGone, kind::releasePrivateFiles);
          }
        });
  }

  static void deleteAndConfirmGone(
      KubernetesTeardown.Step delete, AbsenceObservation absent, KubernetesTeardown.Step release)
      throws Exception {
    delete.clean();
    if (!absent.isGone()) {
      throw new IllegalStateException(
          "Disposable kind cluster still has Docker nodes after cleanup");
    }
    release.clean();
  }

  @FunctionalInterface
  interface AbsenceObservation {
    boolean isGone() throws Exception;
  }

  void verifyRuntime(VerificationContext run) throws Exception {
    workloadImages.verify(kind.client(), run, "after-business");
    RiskCommandDeployment.requireBusinessTopicsUnchanged(target, "after-business");
    if (memory.isPresent()) {
      memory.orElseThrow().sample("after-business");
    }
    requireVerificationSource();
  }

  private void requireVerificationSource() throws Exception {
    if (!inputs
        .verificationFingerprint()
        .equals(KubernetesSource.verificationFingerprint(settings.root(), commands))) {
      throw new IllegalStateException("verification source changed during the run");
    }
  }

  record PublicOrder(
      KubernetesSettings settings,
      KubernetesInput input,
      KubernetesScenarioTarget target,
      KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials,
      KubernetesWorkloadImages workloadImages) {}
}
