package com.simplematch.gradle

import java.nio.file.Files
import java.nio.file.Path
import org.yaml.snakeyaml.LoaderOptions
import org.yaml.snakeyaml.Yaml
import org.yaml.snakeyaml.constructor.SafeConstructor
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * CI workflow contracts use the same tracked YAML that GitHub executes.
 *
 * This is an intentionally small structural check, not a replacement for
 * GitHub's YAML/Actions expression validation.
 */
class GithubCiWorkflowContractTest {
    private val yaml = Yaml(SafeConstructor(LoaderOptions().apply { isAllowDuplicateKeys = false }))
    private val repositoryRoot = Path.of(System.getProperty("simplematch.repositoryRoot"))
    private val workflows = repositoryRoot.resolve(".github/workflows")

    @Test
    fun `service changes trigger their owning focused checks on push and pull request`() {
        val required = mapOf(
            "ci-java.yml" to setOf("services/**", "tools/**", "config/**", "gradle/**", "build-logic/**"),
            "ci-flyway.yml" to setOf(
                "services/**",
                "deploy/k8s/**",
                "deploy/docker/**",
                "deploy/compose/**",
                "scripts/**",
                "proto/**",
                "tools/postgresql-bootstrap/**",
                "tools/postgresql-migration/**"
            ),
            "ci-cdc.yml" to setOf("services/**", "deploy/k8s/**", "deploy/compose/**", "config/**"),
            "ci-business-kind.yml" to setOf("services/**", "tools/**", "deploy/k8s/**", "scripts/**",
                "cmake/**"),
            "ci-native.yml" to setOf(
                "matching-engine/**",
                "tools/native/**",
                "cmake/**",
                "config/market-reference/approved/local/**",
                "proto/**",
                "vcpkg.json",
                "vcpkg-configuration.json",
                "triplets/**",
                "shared-java/market-reference-contract/src/test/resources/market-reference-fixtures/**"
            ),
            "ci-native-clang-tidy.yml" to setOf(
                "vcpkg-configuration.json",
                "cmake/**",
                "third_party/**",
                "tools/native/**",
                "matching-engine/**"
            )
        )
        for ((filename, mandatory) in required) {
            val source = Files.readString(workflows.resolve(filename))
            for (event in listOf("push", "pull_request")) {
                val paths = eventPaths(source, event)
                assertTrue(paths.containsAll(mandatory), "$filename $event lacks ${mandatory - paths}")
            }
        }
    }

    @Test
    fun `resource lifecycle also verifies direct pushes`() {
        val source = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        assertTrue(eventPaths(source, "push").contains("deploy/k8s/**"))
        assertTrue(eventPaths(source, "pull_request").contains("deploy/k8s/**"))
    }

    @Test
    fun `lifecycle negative fixtures install the repository Java toolchain first`() {
        val source = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        assertTrue(runsAllLifecycleContractsFrom(source), "All lifecycle fixtures require Java setup first")
        val disabled = source.replace("bash scripts/test-local-image-rendering.sh", "echo fixture-skipped")
        assertFalse(runsAllLifecycleContractsFrom(disabled), "Dropping one lifecycle fixture must fail")
        val earlyExit = source.replace("bash scripts/test-local-image-rendering.sh",
            "exit 0\n          bash scripts/test-local-image-rendering.sh")
        assertFalse(runsAllLifecycleContractsFrom(earlyExit),
            "A fixture after an unconditional early exit was never exercised")
        val separateStep = source.replace("          bash scripts/test-local-image-rendering.sh\n", "")
            .replace("      - name: Validate hosted capacity sampling and evidence\n",
                "      - name: Validate rendering separately\n" +
                    "        run: bash scripts/test-local-image-rendering.sh\n" +
                    "      - name: Validate hosted capacity sampling and evidence\n")
        assertTrue(runsAllLifecycleContractsFrom(separateStep),
            "Moving a required fixture into another enabled step must remain valid")
        val action = document(Files.readString(repositoryRoot.resolve(".github/actions/setup-java-gradle/action.yml")))
        val java = mapping(mapping(action?.get("inputs"))?.get("java-version"))
        assertEquals("25", java?.get("default")?.toString(), "The shared setup must install Java 25")
    }

    @Test
    fun `disposable Kubernetes Java images omit unused Paketo cloud bindings`() {
        val registration = kubernetesImageRegistration()
        assertTrue(registration.isNotEmpty(), "Kubernetes image task registration was not found")
        assertTrue(
            registration.contains("environment.put(\"BP_SPRING_CLOUD_BINDINGS_DISABLED\", \"true\")"),
            "Owned Kubernetes image builds must not fetch the unused Spring Cloud Bindings layer"
        )
    }

    @Test
    fun `disposable Kubernetes Java image builder is pinned by immutable digest`() {
        val registration = kubernetesImageRegistration()
        assertTrue(registration.isNotEmpty(), "Kubernetes image task registration was not found")
        val builder = Regex("""\bbuilder\.set\("([^"]+)"\)""")
            .find(registration)?.groupValues?.get(1)
        assertTrue(isPinnedPaketo(builder), "Owned Kubernetes builders require a SHA-256 manifest reference")
        assertTrue(isPinnedPaketo(builder?.replaceAfter("@sha256:", "a".repeat(64))),
            "Reviewable digest rotation must not fail due to an old literal")
        assertFalse(isPinnedPaketo(builder?.substringBefore('@')?.plus(":latest")),
            "Mutable builder tags must remain rejected")
    }

    @Test
    fun `focused CI preserves the project verification owners`() {
        val checks = mapOf(
            "ci-java.yml" to listOf("manifestCheck", "staticAnalysis", ":build-logic:test", "certificationTest", "redisSecurityTest"),
            "ci-flyway.yml" to listOf(":tools:dependency-tests:test", "verifyPostgres"),
            "ci-cdc.yml" to listOf("manifestCheck", "verifyCdc"),
            "ci-business-kind.yml" to listOf("verifyKubernetes")
        )
        for ((name, contracts) in checks) {
            for (contract in contracts) {
                assertTrue(invokesGradleTask(name, contract), "$name lost required Gradle task $contract")
            }
            assertFalse(invokesGradleTask(name, "verifyAll"), "$name must not claim complete Local certification")
            assertFalse(ignoresFailures(name), "$name must fail on required verification")
        }
        assertTrue(executesNativeCommand("ci-native.yml", "cmake --preset"))
        assertTrue(executesNativeCommand("ci-native.yml", "cmake --build --preset"))
        assertTrue(executesNativeCommand("ci-native.yml", "ctest --preset"))
        assertFalse(ignoresFailures("ci-native.yml"))
        val businessSource = Files.readString(workflows.resolve("ci-business-kind.yml"))
        assertTrue(invokesGradleTaskWithPropertiesFrom(businessSource, "verifyKubernetes",
            setOf("-PkubernetesRetain=false", "-PkubernetesMode=disposable")))
        val business = commands("ci-business-kind.yml")
        assertTrue(business.any(::requiresSelectedRunVerdict))
    }

    @Test
    fun `native and Kubernetes verification parameters must belong to executable commands`() {
        val native = Files.readString(workflows.resolve("ci-native.yml"))
        assertFalse(executesNativeCommandFrom(native.replace("run: cmake --preset",
            "run: echo cmake --preset"), "cmake --preset"))
        for (option in listOf("-N", "--show-only", "--show-only=json-v1")) {
            assertFalse(executesNativeCommandFrom(native.replace("ctest --preset \"\$NATIVE_PRESET\"",
                "ctest --preset \"\$NATIVE_PRESET\" $option"), "ctest --preset"),
                "CTest listing mode must not count as executing tests: $option")
        }
        assertFalse(executesNativeCommandFrom(native.replace("cmake --build --preset \"\$NATIVE_PRESET\"",
            "cmake --build --preset \"\$NATIVE_PRESET\" --target help"), "cmake --build --preset"),
            "CMake help target cannot satisfy the required Native compilation")
        val business = Files.readString(workflows.resolve("ci-business-kind.yml"))
        val altered = business.replace("-PkubernetesMode=disposable", "-PkubernetesMode=dedicated") +
            "\n# -PkubernetesMode=disposable\n"
        assertFalse(invokesGradleTaskWithPropertiesFrom(altered, "verifyKubernetes",
            setOf("-PkubernetesRetain=false", "-PkubernetesMode=disposable")))
        val combined = """
            jobs:
              risk-command:
                steps:
                  - run: ./gradlew verifyKubernetes && echo -PkubernetesRetain=false -PkubernetesMode=disposable
        """.trimIndent()
        assertFalse(invokesGradleTaskWithPropertiesFrom(combined, "verifyKubernetes",
            setOf("-PkubernetesRetain=false", "-PkubernetesMode=disposable")))
    }

    @Test
    fun `failed database and CDC jobs retain JUnit evidence`() {
        for (name in listOf("ci-flyway.yml", "ci-cdc.yml", "ci-java.yml")) {
            assertTrue(retainsFailureArtifact(name, "build/test-results/"),
                "$name must upload JUnit XML when prior steps fail")
        }
    }

    @Test
    fun `JUnit evidence fails its contract when upload is success only`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val altered = source.replace("if: always()", "if: success()")
        assertFalse(retainsFailureArtifactFrom(altered, "build/test-results/"))
    }

    @Test
    fun `equivalent explicit always expression retains failure reports`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val rewritten = source.replace("if: always()", "if: \u0024{{ always() }}")
        assertTrue(retainsFailureArtifactFrom(rewritten, "build/test-results/"))
    }

    @Test
    fun `reports from other jobs or before verification cannot satisfy failure evidence`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val withoutOwnerUpload = source.replace("if: always()", "if: success()")
        val unrelatedUpload = "  unrelated:\n    runs-on: ubuntu-latest\n    steps:\n" +
            "      - uses: actions/upload-artifact@" + "a".repeat(40) + "\n" +
            "        if: always()\n        with:\n          path: '**/build/test-results/**'\n"
        assertFalse(retainsFailureArtifactFrom(withoutOwnerUpload + "\n" + unrelatedUpload,
            "build/test-results/"))
        val earlyUpload = "    steps:\n      - uses: actions/upload-artifact@" + "a".repeat(40) +
            "\n        if: always()\n        with:\n          path: '**/build/test-results/**'\n"
        assertFalse(retainsFailureArtifactFrom(withoutOwnerUpload.replace("    steps:\n", earlyUpload),
            "build/test-results/"))
    }

    @Test
    fun `missing Flyway verification task cannot pass workflow contract`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val altered = source.replace("verifyPostgres", "help")
        assertFalse(invokesGradleTaskFrom(altered, "verifyPostgres"))
    }

    @Test
    fun `disabled verification step cannot satisfy required task`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val altered = source.replace(
            "        run: ./gradlew --no-daemon --stacktrace verifyPostgres",
            "        if: false\n        run: ./gradlew --no-daemon --stacktrace verifyPostgres"
        )
        assertFalse(invokesGradleTaskFrom(altered, "verifyPostgres"))
    }

    @Test
    fun `disabled verification job cannot satisfy required task`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        assertFalse(invokesGradleTaskFrom(source.replace("  flyway:\n", "  flyway:\n    if: false\n"), "verifyPostgres"))
        assertFalse(invokesGradleTaskFrom(source.replace("  flyway:\n",
            "  flyway:\n    needs: skipped-setup\n"), "verifyPostgres"),
            "A job requiring an unverified upstream job cannot establish execution")
    }

    @Test
    fun `nonexecuting and failure masked shell lines cannot satisfy Gradle task`() {
        val source = Files.readString(workflows.resolve("ci-flyway.yml"))
        val invocation = "./gradlew --no-daemon --stacktrace verifyPostgres"
        for (replacement in listOf(
            "echo $invocation",
            "./gradlew --no-daemon --stacktrace help # verifyPostgres",
            "./gradlew --no-daemon --stacktrace help --tests verifyPostgres",
            "./gradlew --dry-run --no-daemon --stacktrace verifyPostgres",
            "./gradlew -m --no-daemon --stacktrace verifyPostgres",
            "$invocation -x verifyPostgres",
            "$invocation -x :verifyPostgres",
            "$invocation --exclude-task verifyPostgres",
            "$invocation --exclude-task=verifyPostgres",
            "$invocation --exclude-task=:verifyPostgres",
            "$invocation || true"
        )) {
            assertFalse(invokesGradleTaskFrom(source.replace(invocation, replacement), "verifyPostgres"),
                "Must reject $replacement")
        }
        val business = Files.readString(workflows.resolve("ci-business-kind.yml"))
        assertFalse(invokesGradleTaskFrom(business.replace("./gradlew verifyKubernetes",
            "echo ./gradlew verifyKubernetes"), "verifyKubernetes"),
            "A timeout wrapping echo must not count as Gradle verification")
    }

    @Test
    fun `quoted true and conditional continue on error cannot bypass mandatory jobs`() {
        val source = Files.readString(workflows.resolve("ci-java.yml"))
        val quoted = source.replace("    steps:\n", "    continue-on-error: 'true'\n    steps:\n")
        assertTrue(ignoresFailuresFrom(quoted))
        val conditional = source.replace("    steps:\n", "    continue-on-error: \u0024{{ always() }}\n    steps:\n")
        assertTrue(ignoresFailuresFrom(conditional))
    }

    @Test
    fun `missing cleanup PASS check cannot pass selected run verdict`() {
        val command = commands("ci-business-kind.yml").first { it.contains("jq --exit-status") }
        val altered = command.replace(".cleanup == \"PASS\"", ".cleanup == \"FAIL\"")
        assertFalse(requiresSelectedRunVerdict(altered))
    }

    @Test
    fun `cleanup success must require every PASS field rather than any PASS field`() {
        val command = commands("ci-business-kind.yml").first { it.contains("jq --exit-status") }
        assertFalse(requiresSelectedRunVerdict(command.replace("\"PASS\" and", "\"PASS\" or")))
        assertFalse(requiresSelectedRunVerdict(command.replace("jq --exit-status", "echo jq --exit-status")))
        assertFalse(requiresSelectedRunVerdict(command + " || true"),
            "A masked jq exit status must not satisfy the cleanup gate")
        assertFalse(requiresSelectedRunVerdict("exit 0\n" + command),
            "Cleanup verification placed after an early exit cannot execute")
        val source = Files.readString(workflows.resolve("ci-business-kind.yml"))
        val disabled = source.replace("      - name: Require complete selected-run verdict\n",
            "      - name: Require complete selected-run verdict\n        if: false\n")
        assertFalse(stepsFrom(disabled).mapNotNull { it["run"] as? String }
            .any(::requiresSelectedRunVerdict), "A disabled cleanup verdict cannot satisfy the gate")
    }

    @Test
    fun `Kafka verification jobs preserve native memory tracking configuration`() {
        for ((name, owner) in mapOf("ci-cdc.yml" to "cdc", "ci-business-kind.yml" to "risk-command")) {
            val source = Files.readString(workflows.resolve(name))
            assertTrue(hasEffectiveKafkaNmt(source, owner), "$name must configure Kafka NMT on $owner")
            val incorrect = source.replace("KAFKA_OPTS: -XX:NativeMemoryTracking=summary",
                "KAFKA_OPTS: disabled")
            assertFalse(hasEffectiveKafkaNmt(incorrect, owner), "An owning job override cannot be ignored")
            val verificationStep = if (owner == "cdc") {
                "      - name: Run live CDC contract check\n"
            } else {
                "      - name: Verify focused risk command in run-owned kind\n"
            }
            val overridden = source.replace(verificationStep,
                verificationStep + "        env:\n          KAFKA_OPTS: disabled\n")
            assertFalse(hasEffectiveKafkaNmt(overridden, owner), "Step env overrides owning job NMT")
        }
    }

    @Test
    fun `CI implementation and host evidence contract tests remain selected`() {
        val lifecycle = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        assertTrue(commands("ci-java.yml").any { it.contains("com.simplematch.gradle.GithubCiWorkflowContractTest") })
        assertTrue(commands("ci-local-resource-lifecycle.yml").any { it.contains("python3 -m unittest discover -s tools/ci") })
        assertTrue(eventPaths(lifecycle, "push").contains("tools/ci/**"))
        assertTrue(commands("ci-business-kind.yml").any { it.contains("tools/ci/host_capacity.py sample") })
        assertTrue(commands("ci-business-kind.yml").any { it.contains("tools/ci/host_capacity.py finalise") })
    }

    @Test
    fun `third party actions are pinned and CI jobs have bounded authority`() {
        for (file in yamlFiles(workflows)) {
            val source = Files.readString(file)
            assertTrue(hasBoundedPermissions(source, file.fileName.toString()), "$file has missing or elevated permissions")
            assertTrue(actionsArePinned(source), "$file references a mutable remote Action")
        }
        for (file in yamlFiles(repositoryRoot.resolve(".github/actions"))) {
            assertTrue(actionsArePinned(Files.readString(file)), "$file references a mutable nested Action")
        }
    }

    @Test
    fun `mutable nested YAML action is rejected and reviewed SHA rotation is accepted`() {
        val composite = Files.readString(repositoryRoot.resolve(".github/actions/setup-java-gradle/action.yml"))
        val original = Regex("""gradle/actions/setup-gradle@[0-9a-f]{40}""")
        assertTrue(original.containsMatchIn(composite))
        assertFalse(actionsArePinned(composite.replace(original, "gradle/actions/setup-gradle@v6")))
        assertTrue(actionsArePinned(composite.replace(original, "gradle/actions/setup-gradle@" + "a".repeat(40))))
    }

    @Test
    fun `alternate yaml extension is inspected for nested remote references`() {
        val directory = Files.createTempDirectory("simplematch-workflow-")
        val action = directory.resolve("nested.yaml")
        try {
            Files.writeString(action, "runs:\n  using: composite\n  steps:\n    - uses: owner/action@v1\n")
            val loaded = yamlFiles(directory)
            assertEquals(listOf(action), loaded)
            assertFalse(actionsArePinned(Files.readString(loaded.single())))
        } finally {
            Files.deleteIfExists(action)
            Files.deleteIfExists(directory)
        }
    }

    @Test
    fun `job permissions cannot override a read-only workflow token`() {
        val source = Files.readString(workflows.resolve("ci-java.yml"))
        val elevated = source.replace(
            "    steps:\n",
            "    permissions:\n      contents: write\n    steps:\n"
        )
        assertFalse(hasBoundedPermissions(elevated, "ci-java.yml"))
    }

    @Test
    fun `equivalent inline YAML permissions preserve least privilege`() {
        val source = Files.readString(workflows.resolve("ci-java.yml"))
        val reorganized = source.replace(
            "permissions:\n  contents: read",
            "permissions: {contents: read}"
        )
        assertTrue(hasBoundedPermissions(reorganized, "ci-java.yml"))
    }

    @Test
    fun `inline path filters still select mandatory lifecycle inputs`() {
        val source = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        val reorganized = source.replace(
            "  pull_request:\n    paths: *resource_paths",
            "  pull_request:\n    paths: ['deploy/k8s/**', 'tools/ci/**']"
        )
        assertTrue(eventPaths(reorganized, "pull_request").contains("deploy/k8s/**"))
    }

    @Test
    fun `missing shared input trigger does not satisfy lifecycle ownership`() {
        val source = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        val altered = source.replace("      - 'tools/ci/**'\n", "")
        assertFalse(eventPaths(altered, "push").contains("tools/ci/**"))
        assertFalse(eventPaths(altered, "pull_request").contains("tools/ci/**"))
    }

    @Test
    fun `negative path and branch filters cannot cancel mandatory triggers`() {
        val source = Files.readString(workflows.resolve("ci-java.yml"))
        val excluded = source.replace("      - 'services/**'\n", "      - 'services/**'\n      - '!services/**'\n")
        for (event in listOf("push", "pull_request")) {
            assertFalse(eventPaths(excluded, event).contains("services/**"), "$event negative filter")
        }
        val partiallyExcluded = source.replace("      - 'services/**'\n",
            "      - 'services/**'\n      - '!services/**/src/**'\n")
        assertFalse(eventPaths(partiallyExcluded, "push").contains("services/**"),
            "Excluding service source subtrees must invalidate owning check coverage")
        val nonMasterPush = source.replace("      - master\n", "      - feature\n")
        assertFalse(eventPaths(nonMasterPush, "push").contains("services/**"))
        val wildcardExclude = source.replace("  pull_request:\n", "  pull_request:\n    branches-ignore: ['m*']\n")
        assertFalse(eventPaths(wildcardExclude, "pull_request").contains("services/**"))
    }

    @Test
    fun `dependency publication only receives its declared write scope`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        val elevated = source.replace(
            "      contents: write\n",
            "      contents: write\n      actions: write\n"
        )
        assertFalse(hasBoundedPermissions(elevated, "dependency-submission.yml"))
    }

    @Test
    fun `unrelated jobs cannot inherit dependency publication authority`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        val extraJob = "  unrelated:\n    runs-on: ubuntu-latest\n    steps:\n      - run: ./gradlew help\n"
        val separate = source.replace("  submit:\n", extraJob + "  submit:\n")
        assertTrue(hasBoundedPermissions(separate, "dependency-submission.yml"))
        assertFalse(hasBoundedPermissions(separate.replace("permissions:\n  contents: read",
            "permissions:\n  contents: write"), "dependency-submission.yml"))
    }

    @Test
    fun `least privilege accepts explicitly empty job permissions`() {
        val source = Files.readString(workflows.resolve("ci-java.yml"))
        val restricted = source.replace("    steps:\n", "    permissions: {}\n    steps:\n")
        assertTrue(hasBoundedPermissions(restricted, "ci-java.yml"))
    }

    @Test
    fun `dependency publication retains its narrow scope after YAML extension change`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        assertTrue(hasBoundedPermissions(source, "dependency-submission.yaml"))
        assertFalse(hasBoundedPermissions(source.replace("  submit:\n", "  submit:\n    if: false\n"),
            "dependency-submission.yml"))
        val skippedAction = source.replace("      - name: Submit Gradle dependency graph\n",
            "      - name: Submit Gradle dependency graph\n        if: false\n")
        assertFalse(hasBoundedPermissions(skippedAction, "dependency-submission.yml"))
    }

    @Test
    fun `native dependency caches include registry configuration`() {
        for (name in listOf("ci-native.yml", "ci-native-clang-tidy.yml")) {
            val cache = steps(name).filter { (it["uses"] as? String)?.startsWith("actions/cache@") == true }
            val keys = cache.mapNotNull { mapping(it["with"])?.get("key") as? String }
            for (purpose in listOf("vcpkg-binary-", "vcpkg-downloads-")) {
                assertTrue(keys.any { it.contains(purpose) && it.contains("vcpkg-configuration.json") },
                    "$name lacks $purpose cache invalidation for vcpkg registry configuration")
            }
        }
    }

    @Test
    fun `native workflows notice pinned builder recipe and tool extraction changes`() {
        val inputs = listOf(
            "deploy/docker/Dockerfile.vcpkg-builder",
            "tools/ci/vcpkg_tool_image.py",
            "tools/ci/test_vcpkg_tool_image.py",
        )
        for (name in listOf("ci-native.yml", "ci-native-clang-tidy.yml")) {
            val source = Files.readString(workflows.resolve(name))
            for (event in listOf("push", "pull_request")) {
                val paths = eventPaths(source, event)
                assertTrue(paths.containsAll(inputs), "$name $event does not watch builder/tool changes")
            }
        }
    }

    @Test
    fun `native advisory retains failure diagnostics`() {
        assertTrue(retainsFailureArtifact("ci-native-clang-tidy.yml", "native-tidy-report.json"))
    }

    private fun kubernetesImageRegistration(): String =
        Files.readString(repositoryRoot.resolve("tools/kubernetes-tests/build.gradle.kts"))
            .substringAfter("register<BootBuildImage>(\"bootBuildKubernetesImage\") {", "")
            .substringBefore("\n    }\n}")

    private fun isPinnedPaketo(reference: String?): Boolean = reference != null &&
        Regex("""docker\.io/paketobuildpacks/[\w./-]+@sha256:[0-9a-f]{64}""").matches(reference)

    private fun steps(filename: String): List<Map<String, Any?>> =
        stepsFrom(Files.readString(workflows.resolve(filename)))

    private data class WorkflowJob(val name: String, val body: Map<String, Any?>, val steps: List<Map<String, Any?>>)

    private fun activeJobsFrom(source: String): List<WorkflowJob> {
        val jobs = mapping(document(source)?.get("jobs")) ?: return emptyList()
        return jobs.mapNotNull { (name, value) ->
            val body = mapping(value) ?: return@mapNotNull null
            if (!isUnconditionallyEnabled(body["if"]) || failureIgnored(body["continue-on-error"]) ||
                body.containsKey("needs")) {
                return@mapNotNull null
            }
            val steps = (body["steps"] as? List<*>)?.mapNotNull(::mapping) ?: emptyList()
            WorkflowJob(name, body, steps)
        }
    }

    private fun stepsFrom(source: String): List<Map<String, Any?>> =
        activeJobsFrom(source).flatMap { it.steps }.filter { step ->
            isUnconditionallyEnabled(step["if"]) && !failureIgnored(step["continue-on-error"])
        }

    private fun isUnconditionallyEnabled(condition: Any?): Boolean = condition == null ||
        condition == true || condition == "true" || condition == "success()" ||
        condition == "always()" || condition == "\u0024{{ success() }}" ||
        condition == "\u0024{{ always() }}"

    private fun failureIgnored(value: Any?): Boolean = value != null && value != false

    private fun commands(filename: String): List<String> =
        steps(filename).mapNotNull { it["run"] as? String }

    private fun reachedShellLines(script: String): Sequence<String> =
        script.lineSequence().map { it.trim() }.takeWhile { line ->
            line != "exit" && !line.startsWith("exit ") &&
                line != "return" && !line.startsWith("return ")
        }

    private fun executesNativeCommand(filename: String, command: String): Boolean =
        executesNativeCommandFrom(Files.readString(workflows.resolve(filename)), command)

    private fun executesNativeCommandFrom(source: String, command: String): Boolean =
        stepsFrom(source).mapNotNull { it["run"] as? String }.any { script ->
            reachedShellLines(script).any { line ->
                val tokens = line.split(Regex("""\s+"""))
                val targetIndex = tokens.indexOfFirst { it in setOf("--target", "-t") }
                val target = if (targetIndex >= 0) tokens.getOrNull(targetIndex + 1) else
                    tokens.firstOrNull { it.startsWith("--target=") }?.substringAfter('=')
                line.startsWith("$command ") && !line.contains("||") &&
                    !line.contains("&&") && !line.contains(" | ") && !line.contains(';') &&
                    !(command == "cmake --build --preset" && target in setOf("help", "clean")) &&
                    tokens.none { token ->
                        token == "-N" || token.startsWith("--show-only")
                    }
            }
        }

    private fun invokesGradleTaskWithPropertiesFrom(source: String, task: String,
                                                   properties: Set<String>): Boolean =
        activeJobsFrom(source).any { job ->
            job.steps.any { step ->
                if (!isUnconditionallyEnabled(step["if"]) || failureIgnored(step["continue-on-error"])) {
                    return@any false
                }
                val script = (step["run"] as? String)?.replace(Regex("""\\\r?\n\s*"""), " ")
                    ?: return@any false
                script.lineSequence().any { line ->
                    val executable = line.trim().substringBefore(" #")
                    invokedGradleTasks(executable).contains(task) &&
                        properties.all { property ->
                            executable.split(Regex("""\s+""")).contains(property)
                        }
                }
            }
        }

    private fun runsAllLifecycleContractsFrom(source: String): Boolean =
        activeJobsFrom(source).any { job ->
            val setup = job.steps.indexOfFirst { step ->
                isUnconditionallyEnabled(step["if"]) &&
                    step["uses"] == "./.github/actions/setup-java-gradle"
            }
            val fixtures = listOf(
                "scripts/test-local-image-transport.sh",
                "scripts/test-local-image-rendering.sh",
                "scripts/test-local-resource-report.sh",
                "scripts/test-local-resilience-dependencies.sh"
            )
            setup >= 0 && fixtures.all { fixture ->
                job.steps.drop(setup + 1).any { step ->
                    isUnconditionallyEnabled(step["if"]) &&
                        !failureIgnored(step["continue-on-error"]) &&
                        (step["run"] as? String)?.let(::reachedShellLines)?.any { line ->
                            line.trim() == "bash $fixture"
                        } == true
                }
            }
        }

    private fun hasEffectiveKafkaNmt(source: String, owningJob: String): Boolean {
        val root = document(source) ?: return false
        val job = mapping(mapping(root["jobs"])?.get(owningJob)) ?: return false
        if (!isUnconditionallyEnabled(job["if"])) return false
        val expected = "-XX:NativeMemoryTracking=summary"
        val jobEnvironment = mapping(job["env"])
        val defaultSetting = if (jobEnvironment?.containsKey("KAFKA_OPTS") == true) {
            jobEnvironment["KAFKA_OPTS"]
        } else {
            mapping(root["env"])?.get("KAFKA_OPTS")
        }
        val requiredTask = if (owningJob == "cdc") "verifyCdc" else "verifyKubernetes"
        val steps = job["steps"] as? List<*> ?: return false
        val verificationSteps = steps.mapNotNull(::mapping).filter { step ->
            isUnconditionallyEnabled(step["if"]) && !failureIgnored(step["continue-on-error"]) &&
                invokedGradleTasks(step["run"] as? String).contains(requiredTask)
        }
        return verificationSteps.isNotEmpty() && verificationSteps.all { step ->
            val environment = mapping(step["env"])
            val effective = if (environment?.containsKey("KAFKA_OPTS") == true) {
                environment["KAFKA_OPTS"]
            } else {
                defaultSetting
            }
            effective == expected
        }
    }

    private fun invokesGradleTask(filename: String, task: String): Boolean {
        return invokesGradleTaskFrom(Files.readString(workflows.resolve(filename)), task)
    }

    private fun invokesGradleTaskFrom(source: String, task: String): Boolean {
        return activeJobsFrom(source).any { job ->
            job.steps.any { step ->
                isUnconditionallyEnabled(step["if"]) && !failureIgnored(step["continue-on-error"]) &&
                    invokedGradleTasks(step["run"] as? String).any { token ->
                        token == task || token.endsWith(":$task")
                    }
            }
        }
    }

    private fun invokedGradleTasks(script: String?): List<String> {
        if (script == null) return emptyList()
        // This contract covers the repository's direct Gradle and bounded timeout
        // invocations. It intentionally does not interpret arbitrary shell programs.
        val joined = script.replace(Regex("""\\\r?\n\s*"""), " ")
        return reachedShellLines(joined).mapNotNull { line ->
            val arguments = when {
                line.startsWith("./gradlew ") -> line.removePrefix("./gradlew ")
                Regex("""^timeout\s+(?:--[a-z-]+=\S+\s+)*\d+[smh]\s+\./gradlew\s+""")
                    .containsMatchIn(line) ->
                    line.substringAfter(" ./gradlew ")
                else -> return@mapNotNull null
            }
            if (arguments.contains("||") || arguments.contains("&&") ||
                arguments.contains(" | ") || arguments.contains(';')) {
                return@mapNotNull null
            }
            val tokens = arguments.substringBefore(" #").split(Regex("""\s+"""))
            if (tokens.any { it in setOf("--dry-run", "-m") }) {
                return@mapNotNull null
            }
            val exclusions = tokens.windowed(2).filter { it[0] in setOf("-x", "--exclude-task") }
                .map { it[1] } + tokens.filter { it.startsWith("--exclude-task=") }
                .map { it.substringAfter('=') }
            val optionArguments = setOf("--tests", "--exclude-task", "-x", "--project-dir", "-p",
                "--settings-file", "-c", "--init-script", "-I", "--max-workers", "--console")
            var skipNext = false
            tokens.mapNotNull { token ->
                when {
                    skipNext -> { skipNext = false; null }
                    token in optionArguments -> { skipNext = true; null }
                    token.isEmpty() || token.startsWith('-') -> null
                    else -> token
                }
            }.filterNot { task -> exclusions.any { excluded ->
                if (excluded.startsWith(":")) {
                    task == excluded || task == excluded.removePrefix(":")
                } else {
                    task == excluded || task.endsWith(":$excluded")
                }
            } }
        }.flatten().toList()
    }

    private fun ignoresFailures(filename: String): Boolean {
        return ignoresFailuresFrom(Files.readString(workflows.resolve(filename)))
    }

    private fun ignoresFailuresFrom(source: String): Boolean {
        val root = document(source)
        val jobs = mapping(root?.get("jobs")) ?: return true
        return jobs.values.any { job ->
            val value = mapping(job) ?: return@any true
            (value.containsKey("continue-on-error") && value["continue-on-error"] != false) ||
                ((value["steps"] as? List<*>)?.any { step ->
                    val setting = mapping(step)
                    setting?.containsKey("continue-on-error") == true &&
                        setting["continue-on-error"] != false
                } == true)
        }
    }

    private fun retainsFailureArtifact(filename: String, requiredPath: String): Boolean =
        retainsFailureArtifactFrom(Files.readString(workflows.resolve(filename)), requiredPath,
            requiredArtifactVerification(filename))

    private fun requiredArtifactVerification(filename: String): String = when (filename) {
        "ci-java.yml" -> "redisSecurityTest"
        "ci-flyway.yml" -> "verifyPostgres"
        "ci-cdc.yml" -> "verifyCdc"
        "ci-native-clang-tidy.yml" -> "tools/native/clang_tidy_ci.py"
        else -> error("Unknown failure evidence owner $filename")
    }

    private fun retainsFailureArtifactFrom(source: String, requiredPath: String,
                                           verification: String = "verifyPostgres"): Boolean =
        activeJobsFrom(source).any { job ->
            val verificationIndex = job.steps.indexOfLast { step ->
                val run = step["run"] as? String
                isUnconditionallyEnabled(step["if"]) && !failureIgnored(step["continue-on-error"]) &&
                    (if (verification.endsWith(".py")) run?.lineSequence()?.any {
                        it.trim().startsWith("python3 $verification")
                    } == true else invokedGradleTasks(run).any {
                        it == verification || it.endsWith(":$verification")
                    })
            }
            verificationIndex >= 0 && job.steps.drop(verificationIndex + 1).any { step ->
                (step["uses"] as? String)?.startsWith("actions/upload-artifact@") == true &&
                    (step["if"] == "always()" || step["if"] == "\u0024{{ always() }}") &&
                    (mapping(step["with"])?.get("path") as? String)?.contains(requiredPath) == true
            }
        }

    private fun requiresSelectedRunVerdict(command: String): Boolean {
        val reached = reachedShellLines(command).joinToString("\n")
        if (!reached.contains("summary.json") || reached.contains("||")) return false
        if (reached.lineSequence().none { it.startsWith("jq --exit-status") }) return false
        val predicate = Regex("""jq\s+--exit-status\s*\\?\s*'([^']+)'""",
            RegexOption.DOT_MATCHES_ALL).find(reached)?.groupValues?.get(1) ?: return false
        val comparison = Regex("""\.([a-z]+)\s*==\s*"PASS"""")
        val fields = comparison.findAll(predicate).map { it.groupValues[1] }.toList()
        if (fields.size != 4 || fields.toSet() != setOf("status", "assertions", "diagnostics", "cleanup")) {
            return false
        }
        val conjunction = comparison.replace(predicate.replace("(", " ").replace(")", " "), "MATCH")
        return Regex("""\s*MATCH(?:\s+and\s+MATCH){3}\s*""").matches(conjunction)
    }

    private fun yamlFiles(directory: Path): List<Path> = Files.walk(directory).use { files ->
        files.filter { Files.isRegularFile(it) &&
            (it.fileName.toString().endsWith(".yml") || it.fileName.toString().endsWith(".yaml")) }
            .sorted().toList()
    }

    private fun actionsArePinned(source: String): Boolean {
        val references = mutableListOf<String>()
        var valid = true
        fun collect(value: Any?) {
            when (value) {
                is Map<*, *> -> value.forEach { (key, entry) ->
                    if (key == "uses") {
                        if (entry is String) references.add(entry) else valid = false
                    } else {
                        collect(entry)
                    }
                }
                is List<*> -> value.forEach(::collect)
            }
        }
        collect(document(source))
        val immutable = Regex("""[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+@[a-f0-9]{40}""")
        return valid && references.all { it.startsWith("./") || immutable.matches(it) }
    }

    private fun hasBoundedPermissions(source: String, filename: String): Boolean {
        val root = document(source) ?: return false
        val workflow = permissions(root["permissions"]) ?: return false
        val publisher = filename.removeSuffix(".yaml").removeSuffix(".yml") == "dependency-submission"
        if (workflow["contents"] != "read" || workflow.values.any { it != "read" && it != "none" }) {
            return false
        }
        val jobs = mapping(root["jobs"]) ?: return false
        if (jobs.isEmpty()) return false
        val publicationJobs = jobs.filter { (_, value) ->
            val job = mapping(value) ?: return@filter false
            val steps = job["steps"] as? List<*> ?: emptyList<Any>()
            isUnconditionallyEnabled(job["if"]) && !failureIgnored(job["continue-on-error"]) &&
                steps.any { item ->
                    val step = mapping(item) ?: return@any false
                    isUnconditionallyEnabled(step["if"]) &&
                        !failureIgnored(step["continue-on-error"]) &&
                        (step["uses"] as? String)?.startsWith(
                            "gradle/actions/dependency-submission@") == true
                }
        }.keys
        if ((publisher && publicationJobs.size != 1) || (!publisher && publicationJobs.isNotEmpty())) {
            return false
        }
        return jobs.all { (name, jobValue) ->
            val job = mapping(jobValue) ?: return@all false
            val granted = if (job.containsKey("permissions")) {
                permissions(job["permissions"]) ?: return@all false
            } else {
                workflow
            }
            if (publisher && name in publicationJobs) granted == mapOf("contents" to "write")
            else granted.values.all { it == "read" || it == "none" }
        }
    }

    private fun permissions(node: Any?): Map<String, String>? {
        val values = mapping(node) ?: return null
        val result = mutableMapOf<String, String>()
        for ((scope, access) in values) {
            if (!scope.matches(Regex("[a-z-]+")) || access !is String) {
                return null
            }
            result[scope] = access
        }
        return result
    }

    private fun eventPaths(source: String, event: String): Set<String> {
        val root = document(source) ?: return emptySet()
        val on = mapping(root["on"]) ?: return emptySet()
        val settings = mapping(on[event]) ?: return emptySet()
        if (settings.containsKey("paths-ignore")) return emptySet()
        val branches = settings["branches"]
        if (branches != null && (branches as? List<*>)?.containsAll(listOf("master", "main")) != true) {
            return emptySet()
        }
        val excludedBranches = (settings["branches-ignore"] as? List<*>) ?: emptyList<Any>()
        if (excludedBranches.any { entry ->
                val exclusion = entry as? String ?: return emptySet()
                val prefix = exclusion.takeWhile { it != '*' && it != '?' && it != '[' }
                listOf("master", "main").any { branch ->
                    branch == exclusion || (prefix.length < exclusion.length && branch.startsWith(prefix))
                }
            }) return emptySet()
        val paths = settings["paths"] as? List<*> ?: return emptySet()
        val selected = mutableSetOf<String>()
        for (entry in paths) {
            val path = entry as? String ?: return emptySet()
            if (path.startsWith("!")) {
                val excluded = path.removePrefix("!").replace("/**/*", "/**")
                selected.removeIf { included ->
                    excluded == included || excluded in setOf("*", "**") ||
                        (excluded.endsWith("/**") &&
                            included.startsWith(excluded.removeSuffix("/**") + "/")) ||
                        (included.endsWith("/**") && excluded.startsWith(
                            included.removeSuffix("/**") + "/") && !excluded.endsWith(".md"))
                }
            } else {
                selected.add(path)
            }
        }
        return selected
    }

    // SnakeYAML follows YAML 1.1, whose boolean resolver treats unquoted `on`
    // as true. GitHub Actions defines `on` as an event mapping key.
    private fun document(source: String): Map<String, Any?>? = mapping(yaml.load<Any>(source))

    private fun mapping(value: Any?): Map<String, Any?>? {
        val entries = value as? Map<*, *> ?: return null
        return entries.entries.associate { (key, child) ->
            (if (key == true) "on" else key.toString()) to child
        }
    }
}
