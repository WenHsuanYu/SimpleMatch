package com.simplematch.gradle

import java.nio.file.Files
import java.nio.file.Path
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
    private val workflows = Path.of(System.getProperty("simplematch.repositoryRoot"))
        .resolve(".github/workflows")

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
        val workflow = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        val setup = workflow.indexOf("      - name: Configure Java and Gradle")
        val test = workflow.indexOf("      - name: Validate shell lifecycle contracts")
        assertTrue(setup > 0 && setup < test, "Lifecycle tests must have Java 25 before verifier installDist")
        assertTrue(
            workflow.substring(setup, test).contains("uses: ./.github/actions/setup-java-gradle"),
            "Lifecycle setup must reuse the pinned Java 25/Gradle action"
        )
    }

    @Test
    fun `disposable Kubernetes Java images omit unused Paketo cloud bindings`() {
        val root = Path.of(System.getProperty("simplematch.repositoryRoot"))
        val source = Files.readString(root.resolve("tools/kubernetes-tests/build.gradle.kts"))
        val registration = source.substringAfter(
            "previous = owner.tasks.register<BootBuildImage>(\"bootBuildKubernetesImage\") {",
            missingDelimiterValue = ""
        ).substringBefore("\n    }\n}")
        assertTrue(registration.isNotEmpty(), "Kubernetes image task registration was not found")
        assertTrue(
            registration.contains("environment.put(\"BP_SPRING_CLOUD_BINDINGS_DISABLED\", \"true\")"),
            "Owned Kubernetes image builds must not fetch the unused Spring Cloud Bindings layer"
        )
    }

    @Test
    fun `disposable Kubernetes Java image builder is pinned by immutable digest`() {
        val root = Path.of(System.getProperty("simplematch.repositoryRoot"))
        val source = Files.readString(root.resolve("tools/kubernetes-tests/build.gradle.kts"))
        val registration = source.substringAfter(
            "previous = owner.tasks.register<BootBuildImage>(\"bootBuildKubernetesImage\") {",
            missingDelimiterValue = ""
        ).substringBefore("\n    }\n}")
        assertTrue(registration.isNotEmpty(), "Kubernetes image task registration was not found")
        assertTrue(
            registration.contains(
                "builder.set(\"docker.io/paketobuildpacks/builder-noble-java-tiny@sha256:" +
                    "0f0f579dc8d5aacdb93694e95eb9bb11f7b8441c0ff6e36137a82d3e104ed909\")"
            ),
            "Owned Kubernetes image builds must pin the previously verified Paketo Builder digest"
        )
    }

    @Test
    fun `focused CI preserves the project verification owners`() {
        val checks = mapOf(
            "ci-java.yml" to listOf("manifestCheck", "staticAnalysis", ":build-logic:test", "certificationTest", "redisSecurityTest"),
            "ci-flyway.yml" to listOf(":tools:dependency-tests:test", "verifyPostgres"),
            "ci-cdc.yml" to listOf("manifestCheck", "verifyCdc"),
            "ci-native.yml" to listOf("cmake --preset", "cmake --build --preset", "ctest --preset"),
            "ci-business-kind.yml" to listOf("verifyKubernetes", "kubernetesRetain=false", ".cleanup == \"PASS\"")
        )
        for ((name, contracts) in checks) {
            val source = Files.readString(workflows.resolve(name))
            for (contract in contracts) {
                assertTrue(source.contains(contract), "$name lost $contract")
            }
            assertFalse(source.contains("verifyAll"), "$name must not claim complete Local certification")
            assertFalse(source.contains("continue-on-error: true"), "$name must fail on required verification")
        }
    }

    @Test
    fun `failed database and CDC jobs retain JUnit evidence`() {
        for (name in listOf("ci-flyway.yml", "ci-cdc.yml", "ci-java.yml")) {
            val source = Files.readString(workflows.resolve(name))
            assertTrue(source.contains("actions/upload-artifact@"), "$name must upload test evidence")
            assertTrue(source.contains("if: always()"), "$name must retain evidence on failure")
            assertTrue(source.contains("build/test-results/"), "$name must include JUnit XML")
        }
    }

    @Test
    fun `Kafka verification jobs preserve native memory tracking configuration`() {
        for (name in listOf("ci-cdc.yml", "ci-business-kind.yml")) {
            assertTrue(
                Files.readString(workflows.resolve(name))
                    .contains("KAFKA_OPTS: -XX:NativeMemoryTracking=summary"),
                "$name must enable Kafka NMT without treating its presence as NMT evidence"
            )
        }
    }

    @Test
    fun `CI implementation and host evidence contract tests remain selected`() {
        val java = Files.readString(workflows.resolve("ci-java.yml"))
        val lifecycle = Files.readString(workflows.resolve("ci-local-resource-lifecycle.yml"))
        val business = Files.readString(workflows.resolve("ci-business-kind.yml"))
        assertTrue(java.contains("com.simplematch.gradle.GithubCiWorkflowContractTest"))
        assertTrue(lifecycle.contains("python3 -m unittest discover -s tools/ci"))
        assertTrue(eventPaths(lifecycle, "push").contains("tools/ci/**"))
        assertTrue(business.contains("tools/ci/host_capacity.py sample"))
        assertTrue(business.contains("tools/ci/host_capacity.py finalise"))
    }

    @Test
    fun `CDC checks the complete push or pull request range`() {
        val source = Files.readString(workflows.resolve("ci-cdc.yml"))
        assertTrue(source.contains("tools/ci/check_diff.py"))
        assertTrue(source.contains("fetch-depth: 0"))
        assertFalse(source.contains("git diff --check HEAD^1 HEAD"))
        assertTrue(eventPaths(source, "push").contains("tools/ci/check_diff.py"))
        assertTrue(eventPaths(source, "pull_request").contains("tools/ci/check_diff.py"))
    }

    @Test
    fun `third party actions are pinned and CI jobs have bounded authority`() {
        val external = Regex("""(?m)^\s*-?\s*uses:\s*([^\s#]+)(?:\s+#.*)?$""")
        val pinned = Regex("""[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+@[a-f0-9]{40}""")
        val all = Files.list(workflows).use { stream ->
            stream.filter { it.toString().endsWith(".yml") }.sorted().toList()
        }
        assertEquals(8, all.size, "Review and update the CI contract when adding or retiring workflows")
        for (file in all) {
            val source = Files.readString(file)
            assertTrue(hasBoundedPermissions(source, file.fileName.toString()), "$file has missing or elevated permissions")
            if (file.fileName.toString() == "dependency-submission.yml") {
                assertTrue(source.contains("contents: write"))
            } else {
                assertTrue(source.contains("contents: read"), "$file must use a read-only token")
            }
            for (match in external.findAll(source)) {
                val reference = match.groupValues[1]
                if (reference.startsWith("./")) {
                    continue
                }
                assertTrue(pinned.matches(reference), "$file has an unpinned external action: $reference")
            }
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
    fun `dependency publication only receives its declared write scope`() {
        val source = Files.readString(workflows.resolve("dependency-submission.yml"))
        val elevated = source.replace(
            "  contents: write\n",
            "  contents: write\n  actions: write\n"
        )
        assertFalse(hasBoundedPermissions(elevated, "dependency-submission.yml"))
    }

    @Test
    fun `native dependency caches include registry configuration`() {
        for (name in listOf("ci-native.yml", "ci-native-clang-tidy.yml")) {
            val source = Files.readString(workflows.resolve(name))
            val cacheKeys = source.lines().filter { it.trimStart().startsWith("key: ") }
            assertEquals(2, cacheKeys.size, "$name must retain both vcpkg caches")
            assertTrue(cacheKeys.all { it.contains("'vcpkg-configuration.json'") }, "$name cache keys omit vcpkg configuration")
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
        val source = Files.readString(workflows.resolve("ci-native-clang-tidy.yml"))
        assertTrue(source.contains("      - name: Upload redacted analyzer evidence\n        if: always()"))
    }

    private fun hasBoundedPermissions(source: String, filename: String): Boolean {
        val lines = source.lines()
        val declaration = Regex("""^( *)permissions:(.*)$""")
        val setting = Regex("""^([a-z-]+):\s*([a-z-]+)\s*(?:#.*)?$""")
        var hasWorkflowPermissions = false
        for ((index, line) in lines.withIndex()) {
            val match = declaration.matchEntire(line) ?: continue
            val indentation = match.groupValues[1].length
            if (indentation != 0 && indentation != 4) {
                return false
            }
            val suffix = match.groupValues[2].trim()
            if (suffix.isNotEmpty() && !suffix.startsWith("#")) {
                return false
            }
            val entries = mutableMapOf<String, String>()
            for (child in lines.drop(index + 1)) {
                if (child.isBlank() || child.trimStart().startsWith("#")) {
                    continue
                }
                val childIndent = child.length - child.trimStart().length
                if (childIndent <= indentation) {
                    break
                }
                if (childIndent != indentation + 2) {
                    return false
                }
                val pair = setting.matchEntire(child.trim()) ?: return false
                if (entries.put(pair.groupValues[1], pair.groupValues[2]) != null) {
                    return false
                }
            }
            if (entries.isEmpty()) {
                return false
            }
            if (indentation == 0) {
                hasWorkflowPermissions = true
                val required = if (filename == "dependency-submission.yml") "write" else "read"
                if (entries["contents"] != required) {
                    return false
                }
            }
            if (filename == "dependency-submission.yml" && indentation == 0 &&
                entries != mapOf("contents" to "write")
            ) {
                return false
            }
            if ((filename != "dependency-submission.yml" || indentation != 0) &&
                entries.values.any { it != "read" && it != "none" }
            ) {
                return false
            }
        }
        return hasWorkflowPermissions
    }

    private fun eventPaths(source: String, event: String): Set<String> {
        val lines = source.lines()
        val onLine = lines.indexOfFirst { it == "on:" }
        if (onLine < 0) {
            return emptySet()
        }
        val onBlock = lines.drop(onLine + 1).takeWhile { it.isBlank() || it.startsWith(" ") }
        val eventLine = onBlock.indexOfFirst { it == "  $event:" }
        if (eventLine < 0) {
            return emptySet()
        }
        val eventBlock = onBlock.drop(eventLine + 1)
            .takeWhile { it.isBlank() || !it.matches(Regex("""^  [a-z_]+:.*""")) }
        val pathsLine = eventBlock.firstOrNull { it.startsWith("    paths:") } ?: return emptySet()
        val anchor = pathsLine.substringAfter("paths:", "").trim()
        if (anchor.startsWith("*")) {
            val anchorDeclaration = onBlock.indexOfFirst { it.trim() == "paths: &${anchor.drop(1)}" }
            if (anchorDeclaration < 0) {
                return emptySet()
            }
            return readPaths(onBlock.drop(anchorDeclaration + 1))
        }
        return readPaths(eventBlock.drop(eventBlock.indexOf(pathsLine) + 1))
    }

    private fun readPaths(lines: List<String>): Set<String> = lines
        .takeWhile { it.startsWith("      - ") }
        .map { it.substringAfter("- ").trim().trim('\'', '"') }
        .toSet()
}
