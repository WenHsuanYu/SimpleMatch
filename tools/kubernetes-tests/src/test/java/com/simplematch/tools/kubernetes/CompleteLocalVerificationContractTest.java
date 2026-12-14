package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Verifies the public complete-local Gradle entry point without deploying resources. */
class CompleteLocalVerificationContractTest {
  @TempDir Path temporary;

  @Test
  void completeLocalScopeRejectsDedicatedKindSelection() throws Exception {
    final var result = run("mode", "verifyAllScope", "-PkubernetesMode=dedicated");
    assertEquals(1, result.exitCode(), result.output());
    assertTrue(
        result.output().contains("Complete verification supports disposable Kubernetes runs only"),
        result.output());
  }

  @Test
  void completeLocalBuildRequiresJavaGatesBeforeKubernetesImageAcquisition() throws Exception {
    final Path graphCheck = temporary.resolve("check-verify-all-graph.init.gradle");
    Files.writeString(
        graphCheck,
        """
        gradle.projectsEvaluated {
          def owner = gradle.rootProject.findProject(':tools:kubernetes-tests')
          if (owner != null) {
            def preflight = owner.tasks.named('kubernetesBuildPreflight').get()
            def dependencies = preflight.getDependsOn().collect { it.toString() }
            if (!dependencies.contains(':services:query-service:test') ||
                !dependencies.contains(':staticAnalysis')) {
              throw new GradleException('Kubernetes image preflight lacks required Java gates')
            }
            println('COMPLETE_LOCAL_JAVA_GATE_PRESENT')
          }
        }
        gradle.taskGraph.whenReady { graph ->
          if (graph.allTasks.any { it.name == 'sourceLint' ||
              it.name == 'sourceLintFixtures' }) {
            throw new GradleException('Complete Local verification must not implicitly run ast-grep')
          }
          println('COMPLETE_LOCAL_AST_GREP_OPT_IN')
        }
        """);
    final var result = run("graph", "verifyAll", "--dry-run", "--init-script",
        graphCheck.toString());
    assertEquals(0, result.exitCode(), result.output());
    assertTrue(result.output().contains("COMPLETE_LOCAL_JAVA_GATE_PRESENT"), result.output());
    assertTrue(result.output().contains("COMPLETE_LOCAL_AST_GREP_OPT_IN"), result.output());
  }

  private RunResult run(String label, String... arguments) throws Exception {
    final Path repository = Path.of(System.getProperty("verificationRepoRoot"));
    final List<String> command = new ArrayList<>();
    command.add(repository.resolve("gradlew").toString());
    command.add("--no-daemon");
    // These tests check Gradle task contracts, not configuration-cache support.
    // A globally enabled cache must not mask the contract's own rejection reason.
    command.add("--no-configuration-cache");
    command.add("--console=plain");
    command.addAll(List.of(arguments));
    final Path output = temporary.resolve(label + ".log");
    final ProcessBuilder builder = new ProcessBuilder(command).directory(repository.toFile())
        .redirectErrorStream(true).redirectOutput(output.toFile());
    final Process process = builder.start();
    final boolean completed = process.waitFor(180, TimeUnit.SECONDS);
    if (!completed) {
      process.descendants().forEach(ProcessHandle::destroyForcibly);
      process.destroyForcibly();
      process.waitFor(5, TimeUnit.SECONDS);
    }
    assertTrue(completed, "Gradle contract verification exceeded its 180-second bound");
    return new RunResult(process.exitValue(), Files.readString(output));
  }

  private record RunResult(int exitCode, String output) {}
}
