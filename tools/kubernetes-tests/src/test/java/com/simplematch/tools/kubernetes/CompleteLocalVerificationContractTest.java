package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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

  @Test
  void completeLocalScopeRejectsDirtyTrackedSourceBeforeDependencyProbes() throws Exception {
    final var result = runWithGitState("tracked", 1, "",
        "Complete verification requires a committed, unchanged tracked source tree.");
    assertEquals(1, result.exitCode(), result.output());
    assertTrue(
        result
            .output()
            .contains("Complete verification requires a committed, unchanged tracked source tree."),
        result.output());
  }

  @Test
  void completeLocalScopeRejectsUntrackedBuildInputBeforeDependencyProbes() throws Exception {
    final var result = runWithGitState("untracked", 0, "untracked-build-input.txt",
        "Complete verification requires committed or ignored build inputs.");
    assertEquals(1, result.exitCode(), result.output());
    assertTrue(
        result
            .output()
            .contains("Complete verification requires committed or ignored build inputs."),
        result.output());
  }

  private RunResult runWithGitState(String label, int trackedDiffExit, String untrackedPath,
      String expectedFailure) throws Exception {
    final Path bin = Files.createDirectory(temporary.resolve(label + "-bin"));
    final Path git = bin.resolve("git");
    final Path trace = temporary.resolve(label + "-git-trace.txt");
    Files.writeString(
        git,
        """
        #!/bin/sh
        if [ "$1" = "diff" ] && [ "$2" = "--quiet" ] && [ "$3" = "HEAD" ]; then
          printf 'diff\\n' >> "$PREFLIGHT_GIT_TRACE"
          exit "$PREFLIGHT_GIT_DIFF_EXIT"
        fi
        if [ "$1" = "ls-files" ] && [ "$2" = "--others" ]; then
          printf 'untracked\\n' >> "$PREFLIGHT_GIT_TRACE"
          if [ -n "$PREFLIGHT_GIT_UNTRACKED" ]; then
            printf '%s\\0' "$PREFLIGHT_GIT_UNTRACKED"
          fi
          exit 0
        fi
        exec /usr/bin/git "$@"
        """);
    assertTrue(git.toFile().setExecutable(true), "Cannot execute temporary Git fixture");
    final var environment = Map.of(
        "PATH", bin + ":" + System.getenv("PATH"),
        "VCPKG_ROOT", temporary.resolve(label + "-absent-vcpkg").toString(),
        "PREFLIGHT_GIT_TRACE", trace.toString(),
        "PREFLIGHT_GIT_DIFF_EXIT", Integer.toString(trackedDiffExit),
        "PREFLIGHT_GIT_UNTRACKED", untrackedPath);
    final var result = run(label, environment, "verifyAllScope");
    if (result.output().contains(expectedFailure)) {
      final String expectedTrace = trackedDiffExit == 0 ? "diff\nuntracked\n" : "diff\n";
      assertTrue(
          Files.exists(trace), "The real Gradle source guard did not invoke the Git fixture");
      assertEquals(expectedTrace, Files.readString(trace),
          "The real Gradle source guard did not follow the controlled Git state");
    }
    return result;
  }

  private RunResult run(String label, String... arguments) throws Exception {
    return run(label, Map.of(), arguments);
  }

  private RunResult run(String label, Map<String, String> environment, String... arguments)
      throws Exception {
    final Path repository = Path.of(System.getProperty("verificationRepoRoot"));
    final List<String> command = new ArrayList<>();
    command.add(repository.resolve("gradlew").toString());
    command.add("--no-daemon");
    command.add("--console=plain");
    command.addAll(List.of(arguments));
    final Path output = temporary.resolve(label + ".log");
    final ProcessBuilder builder = new ProcessBuilder(command).directory(repository.toFile())
        .redirectErrorStream(true).redirectOutput(output.toFile());
    builder.environment().putAll(environment);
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
