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
            "ci-business-kind.yml" to setOf("services/**", "tools/**", "deploy/k8s/**", "scripts/**"),
            "ci-native.yml" to setOf(
                "matching-engine/**",
                "tools/native/**",
                "proto/**",
                "vcpkg.json",
                "vcpkg-configuration.json",
                "triplets/**",
                "shared-java/market-reference-contract/src/test/resources/market-reference-fixtures/**"
            ),
            "ci-native-clang-tidy.yml" to setOf(
                "vcpkg-configuration.json",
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
        val steps = steps("ci-local-resource-lifecycle.yml")
        val setup = steps.indexOfFirst { it["uses"] == "./.github/actions/setup-java-gradle" }
        val tests = steps.indexOfFirst { (it["run"] as? String)?.contains("scripts/test-local-image-transport.sh") == true }
        assertTrue(setup >= 0 && tests > setup, "Lifecycle tests require the Java/Gradle action first")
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
        val native = commands("ci-native.yml")
        assertTrue(native.any { it.contains("cmake --preset") })
        assertTrue(native.any { it.contains("cmake --build --preset") })
        assertTrue(native.any { it.contains("ctest --preset") })
        assertFalse(ignoresFailures("ci-native.yml"))
        val business = commands("ci-business-kind.yml")
        assertTrue(business.any { it.contains("-PkubernetesRetain=false") })
        assertTrue(business.any { it.contains("-PkubernetesMode=disposable") })
        assertTrue(business.any(::requiresSelectedRunVerdict))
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
    fun `Kafka verification jobs preserve native memory tracking configuration`() {
        for (name in listOf("ci-cdc.yml", "ci-business-kind.yml")) {
            val workflow = document(Files.readString(workflows.resolve(name)))
            val shared = mapping(workflow?.get("env"))?.get("KAFKA_OPTS")
            val jobs = mapping(workflow?.get("jobs"))?.values ?: emptyList()
            assertTrue(jobs.any { mapping(mapping(it)?.get("env"))?.get("KAFKA_OPTS") ==
                "-XX:NativeMemoryTracking=summary" } || shared == "-XX:NativeMemoryTracking=summary",
                "$name must enable Kafka NMT without treating its presence as NMT evidence"
            )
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
    fun `dependency publication only receives its declared write scope`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        val elevated = source.replace(
            "  contents: write\n",
            "  contents: write\n  actions: write\n"
        )
        assertFalse(hasBoundedPermissions(elevated, "dependency-submission.yml"))
    }

    @Test
    fun `dependency publication retains its narrow scope after YAML extension change`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        assertTrue(hasBoundedPermissions(source, "dependency-submission.yaml"))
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

    private fun stepsFrom(source: String): List<Map<String, Any?>> {
        val jobs = mapping(document(source)?.get("jobs")) ?: return emptyList()
        return jobs.values.flatMap { job ->
            (mapping(job)?.get("steps") as? List<*>)?.mapNotNull { mapping(it) } ?: emptyList()
        }
    }

    private fun commands(filename: String): List<String> =
        steps(filename).mapNotNull { it["run"] as? String }

    private fun invokesGradleTask(filename: String, task: String): Boolean {
        return invokesGradleTaskFrom(Files.readString(workflows.resolve(filename)), task)
    }

    private fun invokesGradleTaskFrom(source: String, task: String): Boolean {
        val invocation = Regex("""(?:^|\s)(?:\./)?gradlew\s+([^\n]+)""")
        val requested = Regex("""(?<![\w-])${Regex.escape(task)}(?![\w:-])""")
        val unconditional = setOf(null, true, "true", "success()", "always()",
            "\u0024{{ success() }}", "\u0024{{ always() }}")
        return stepsFrom(source).filter { it["if"] in unconditional }
            .mapNotNull { it["run"] as? String }.any { script ->
            invocation.findAll(script).any { requested.containsMatchIn(it.groupValues[1]) }
        }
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
        retainsFailureArtifactFrom(Files.readString(workflows.resolve(filename)), requiredPath)

    private fun retainsFailureArtifactFrom(source: String, requiredPath: String): Boolean =
        stepsFrom(source).any { step ->
            (step["uses"] as? String)?.startsWith("actions/upload-artifact@") == true &&
                (step["if"] == "always()" || step["if"] == "\u0024{{ always() }}") &&
                (mapping(step["with"])?.get("path") as? String)?.contains(requiredPath) == true
        }

    private fun requiresSelectedRunVerdict(command: String): Boolean =
        command.contains("jq --exit-status") && command.contains("summary.json") &&
            listOf("status", "assertions", "diagnostics", "cleanup").all { field ->
                Regex("""\.$field\s*==\s*"PASS"""").containsMatchIn(command)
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
        if (publisher && workflow != mapOf("contents" to "write")) {
            return false
        }
        if (!publisher && (workflow["contents"] != "read" ||
                workflow.values.any { it != "read" && it != "none" })) {
            return false
        }
        val jobs = mapping(root["jobs"]) ?: return false
        if (jobs.isEmpty()) {
            return false
        }
        return jobs.values.all { jobValue ->
            val job = mapping(jobValue) ?: return@all false
            if (!job.containsKey("permissions")) {
                true
            } else {
                val granted = permissions(job["permissions"]) ?: return@all false
                granted.all { (scope, access) ->
                    access == "read" || access == "none" ||
                        (publisher && scope == "contents" && access == "write")
                }
            }
        }
    }

    private fun permissions(node: Any?): Map<String, String>? {
        val values = mapping(node)?.takeIf { it.isNotEmpty() } ?: return null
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
        val paths = mapping(on[event])?.get("paths") as? List<*> ?: return emptySet()
        return paths.filterIsInstance<String>().toSet()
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
