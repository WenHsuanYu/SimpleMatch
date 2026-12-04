package com.simplematch.gradle

import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.gradle.testkit.runner.GradleRunner
import org.junit.jupiter.api.io.TempDir

class JavaQualityScopeTest {
    @Test
    fun `Checkstyle loads generated-path suppression without exempting handwritten Java`(
        @TempDir directory: Path
    ) {
        val repositoryRoot = Path.of(System.getProperty("simplematch.repositoryRoot"))
        val pluginDir = repositoryRoot.resolve("build-logic").toGradlePath()
        val catalog = repositoryRoot.resolve("gradle/libs.versions.toml").toGradlePath()
        Files.writeString(directory.resolve("settings.gradle.kts"), """
            pluginManagement {
                includeBuild("$pluginDir")
                repositories { gradlePluginPortal(); mavenCentral() }
            }
            dependencyResolutionManagement {
                repositories { mavenCentral() }
                versionCatalogs { create("libs") { from(files("$catalog")) } }
            }
            rootProject.name = "checkstyle-suppression-fixture"
        """.trimIndent())
        Files.writeString(directory.resolve("build.gradle.kts"), """
            import org.gradle.api.plugins.quality.Checkstyle

            plugins {
                java
                id("simplematch.java-conventions")
                id("simplematch.java-quality")
            }
            tasks.named<Checkstyle>("checkstyleMain") {
                source = fileTree("build/generated/sources/java")
            }
        """.trimIndent())
        val configDir = directory.resolve("config/checkstyle")
        Files.createDirectories(configDir)
        Files.copy(repositoryRoot.resolve("config/checkstyle/checkstyle.xml"), configDir.resolve("checkstyle.xml"))
        Files.copy(repositoryRoot.resolve("config/checkstyle/suppressions.xml"), configDir.resolve("suppressions.xml"))
        val generated = directory.resolve("build/generated/sources/java/Violating.java")
        Files.createDirectories(generated.parent)
        Files.writeString(generated, "public class Violating { public void bad_name() {} }")
        val runner = GradleRunner.create().withProjectDir(directory.toFile()).withPluginClasspath()
        val suppressed = runner.withArguments("checkstyleMain", "--rerun-tasks", "--stacktrace").build()
        assertContains(suppressed.output, "BUILD SUCCESSFUL")

        val handwritten = directory.resolve("src/main/java/Violating.java")
        Files.createDirectories(handwritten.parent)
        Files.writeString(handwritten, Files.readString(generated))
        Files.writeString(directory.resolve("build.gradle.kts"),
            Files.readString(directory.resolve("build.gradle.kts"))
                .replace("fileTree(\"build/generated/sources/java\")", "fileTree(\"src/main/java\")"))
        val rejected = runner.withArguments("checkstyleMain", "--rerun-tasks", "--stacktrace").buildAndFail()
        assertContains(rejected.output, "checkstyleMain")
        assertContains(rejected.output, "BUILD FAILED")
    }

    @Test
    fun `Checkstyle suppression property matches the XML filter and generated-only file`() {
        val repositoryRoot = Path.of(System.getProperty("simplematch.repositoryRoot"))
        val checkstyleConfig = Files.readString(repositoryRoot.resolve("config/checkstyle/checkstyle.xml"))
        val suppressionConfig = Files.readString(repositoryRoot.resolve("config/checkstyle/suppressions.xml"))
        val convention = Files.readString(
            repositoryRoot.resolve("build-logic/src/main/kotlin/com/simplematch/gradle/SimpleMatchJavaQualityPlugin.kt")
        )
        val property = "org.checkstyle.google.suppressionfilter.config"

        assertContains(checkstyleConfig, "\${$property}")
        assertContains(convention, "configProperties[\"$property\"]")
        assertContains(convention, ".file(\"config/checkstyle/suppressions.xml\")")
        assertTrue(suppressionConfig.contains("<suppress files=\".*/build/generated/.*\" checks=\".*\"/>"))
        assertEquals(1, Regex("<suppress\\s+files=").findAll(suppressionConfig).count())
    }

    @Test
    fun `quality tasks include handwritten source sets and exclude generated and vendored Java`(
        @TempDir directory: Path
    ) {
        val repositoryRoot = Path.of(System.getProperty("simplematch.repositoryRoot"))
        val pluginDir = repositoryRoot.resolve("build-logic").toGradlePath()
        val catalog = repositoryRoot.resolve("gradle/libs.versions.toml").toGradlePath()
        Files.writeString(
            directory.resolve("settings.gradle.kts"),
            """
            pluginManagement {
                includeBuild("$pluginDir")
                repositories {
                    gradlePluginPortal()
                    mavenCentral()
                }
            }
            dependencyResolutionManagement {
                repositories { mavenCentral() }
                versionCatalogs {
                    create("libs") { from(files("$catalog")) }
                }
            }
            rootProject.name = "java-quality-scope-fixture"
            """.trimIndent()
        )
        Files.writeString(
            directory.resolve("build.gradle.kts"),
            """
            import com.github.spotbugs.snom.SpotBugsTask
            import org.gradle.api.plugins.quality.Checkstyle
            import org.gradle.api.plugins.quality.Pmd

            plugins {
                `java-test-fixtures`
                id("simplematch.java-conventions")
                id("simplematch.java-quality")
            }

            sourceSets.getByName("test").java.srcDir("extra-tests/java")
            sourceSets.getByName("test").java.exclude("**/ExplicitlyExcluded.java")
            sourceSets.create("integrationTest")

            tasks.register("assertQualitySources") {
                dependsOn("testClasses", "testFixturesClasses", "integrationTestClasses")
                doLast {
                    check(project.extensions.getByType(org.gradle.api.plugins.quality.PmdExtension::class.java)
                        .rulesMinimumPriority.get() == 2) { "PMD minimum priority must be 2" }
                    val spotbugsOptions = project.extensions
                        .getByType(com.github.spotbugs.snom.SpotBugsExtension::class.java)
                        .extraArgs.get()
                    check(spotbugsOptions.windowed(2).contains(listOf("-maxRank", "10"))) {
                        "SpotBugs must use the supported -maxRank option with rank 10"
                    }
                    for (setName in listOf("main", "test", "testFixtures", "integrationTest")) {
                        val suffix = setName.replaceFirstChar(Char::uppercaseChar)
                        val handwritten = file("src/${'$'}setName/java/fixture/Owned.java")
                        val generated = file("src/${'$'}setName/java/generated/Generated.java")
                        val vendor = file("src/${'$'}setName/java/vendor/Vendored.java")
                        val extra = file("extra-tests/java/fixture/Additional.java")
                        for (task in listOf(
                            tasks.named<Checkstyle>("checkstyle${'$'}suffix").get(),
                            tasks.named<Pmd>("pmd${'$'}suffix").get()
                        )) {
                            check(task.enabled) { "${'$'}{task.name} is disabled" }
                            check(handwritten in task.source.files) { "${'$'}{task.name} misses handwritten Java" }
                            check(generated !in task.source.files) { "${'$'}{task.name} scans generated Java" }
                            check(vendor !in task.source.files) { "${'$'}{task.name} scans vendor Java" }
                            if (setName == "test") {
                                check(extra in task.source.files) { "${'$'}{task.name} misses added owned root" }
                            check(file("src/test/java/noncanonical/Clash.java") in task.source.files) {
                                "${'$'}{task.name} misses owned source with nonstandard package path"
                            }
                            check(file("src/test/java/fixture/ExplicitlyExcluded.java") !in task.source.files) {
                                "${'$'}{task.name} ignores the SourceSet Java exclusion pattern"
                            }
                            }
                        }
                        val spotbugs = tasks.named<SpotBugsTask>("spotbugs${'$'}suffix").get()
                        check(spotbugs.enabled) { "spotbugs${'$'}suffix is disabled" }
                        val classFiles = requireNotNull(spotbugs.classes).files
                        check(file("build/classes/java/${'$'}setName/fixture/Owned.class") in classFiles) {
                            "spotbugs${'$'}suffix misses handwritten Java"
                        }
                        check(file("build/classes/java/${'$'}setName/fixture/Generated.class") !in classFiles) {
                            "spotbugs${'$'}suffix scans generated Java"
                        }
                        check(file("build/classes/java/${'$'}setName/fixture/Vendored.class") !in classFiles) {
                            "spotbugs${'$'}suffix scans vendor Java"
                        }
                        check(file("build/classes/java/${'$'}setName/fixture/VendorCollision.class") !in classFiles) {
                            "spotbugs${'$'}suffix mistakes duplicate source filename for owned Java"
                        }
                        check(file("build/classes/java/${'$'}setName/fixture/Owned\${'$'}Vendor.class") !in classFiles) {
                            "spotbugs${'$'}suffix mistakes a dollar-containing vendor type for a nested class"
                        }
                        check(file("build/classes/java/${'$'}setName/fixture/Owned\${'$'}Vendor\${'$'}Nested.class") !in classFiles) {
                            "spotbugs${'$'}suffix follows a vendor nested class into an owned prefix"
                        }
                        if (setName == "test") {
                            check(file("build/classes/java/test/fixture/Additional.class") in classFiles) {
                                "spotbugsTest misses added owned root"
                            }
                            check(file("build/classes/java/test/fixture/OwnedOdd.class") in classFiles) {
                                "spotbugsTest misses noncanonical owned source with colliding basename"
                            }
                            check(file("build/classes/java/test/fixture/VendorOdd.class") !in classFiles) {
                                "spotbugsTest includes vendor class with colliding basename"
                            }
                        }
                        if (setName == "main") {
                            check(file("build/classes/java/main/fixture/Sibling.class") in classFiles) {
                                "spotbugsMain misses secondary top-level class"
                            }
                            check(file("build/classes/java/main/fixture/Owned\${'$'}Inner.class") in classFiles) {
                                "spotbugsMain misses handwritten nested class"
                            }
                            check(file("build/classes/java/main/fixture/Owned\${'$'}Inner\${'$'}Deep.class") in classFiles) {
                                "spotbugsMain misses nested class inside another owned nested class"
                            }
                            check(file("build/classes/java/main/fixture/Owned\${'$'}1.class") in classFiles) {
                                "spotbugsMain misses handwritten anonymous class"
                            }
                            check(file("build/classes/java/main/fixture/Owned\${'$'}1\${'$'}1.class") in classFiles) {
                                "spotbugsMain misses an anonymous class inside another anonymous class"
                            }
                            val localTypes = file("build/classes/java/main/fixture").listFiles()
                                ?.filter { it.name.startsWith("Owned\${'$'}") && it.name.endsWith("Local.class") }
                                ?: emptyList()
                            check(localTypes.isNotEmpty() && localTypes.all { it in classFiles }) {
                                "spotbugsMain misses handwritten local class"
                            }
                        }
                        for (lifecycleName in listOf("check", "staticAnalysis")) {
                            val lifecycle = tasks.named(lifecycleName).get()
                            val dependencies = lifecycle.taskDependencies.getDependencies(lifecycle).map { it.name }
                            for (prefix in listOf("checkstyle", "pmd", "spotbugs")) {
                                check("${'$'}prefix${'$'}suffix" in dependencies) {
                                    "${'$'}lifecycleName omits ${'$'}prefix${'$'}suffix"
                                }
                            }
                        }
                    }
                    println("QUALITY_SCOPE_OK")
                }
            }
            """.trimIndent()
        )
        for (setName in listOf("main", "test", "testFixtures", "integrationTest")) {
            for ((folder, className) in listOf(
                "fixture" to "Owned", "generated" to "Generated", "vendor" to "Vendored"
            )) {
                val source = directory.resolve("src/$setName/java/$folder/$className.java")
                Files.createDirectories(source.parent)
                Files.writeString(
                    source,
                    "package fixture; class $className { " +
                        (if (setName == "main" && folder == "fixture") {
                            "static class Inner { static class Deep {} } " +
                                "Runnable anonymous() { return new Runnable() { @Override public void run() { " +
                                "Runnable nested = new Runnable() { @Override public void run() {} }; nested.run(); " +
                                "} }; } " +
                                "void local() { class Local {} new Local(); } }"
                        } else "}") +
                        (if (setName == "main" && folder == "fixture") " class Sibling {}" else "")
                )
            }
        }
        val extraSource = directory.resolve("extra-tests/java/fixture/Additional.java")
        Files.createDirectories(extraSource.parent)
        Files.writeString(extraSource, "package fixture; class Additional {}")
        for (setName in listOf("main", "test", "testFixtures", "integrationTest")) {
            val collidingVendor = directory.resolve("src/$setName/java/vendor/Owned.java")
            Files.writeString(
                collidingVendor,
                "package fixture; class VendorCollision {} class Owned${'$'}Vendor { static class Nested {} }"
            )
        }
        val ownedCollision = directory.resolve("src/test/java/noncanonical/Clash.java")
        Files.createDirectories(ownedCollision.parent)
        Files.writeString(ownedCollision, "package fixture; class OwnedOdd {}")
        Files.writeString(
            directory.resolve("src/test/java/fixture/ExplicitlyExcluded.java"),
            "package fixture; class ExplicitlyExcluded {}"
        )
        val excludedCollision = directory.resolve("src/test/java/vendor/Clash.java")
        Files.writeString(excludedCollision, "package fixture; class VendorOdd {}")

        val result = GradleRunner.create()
            .withProjectDir(directory.toFile())
            .withPluginClasspath()
            .withArguments("assertQualitySources", "--stacktrace")
            .build()

        assertContains(result.output, "QUALITY_SCOPE_OK")
    }

    private fun Path.toGradlePath(): String =
        toAbsolutePath().toString().replace("\\", "\\\\").replace("\"", "\\\"")
}
