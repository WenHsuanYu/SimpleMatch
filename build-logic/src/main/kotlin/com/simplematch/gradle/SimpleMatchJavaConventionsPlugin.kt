package com.simplematch.gradle

import net.ltgt.gradle.errorprone.errorprone
import java.io.File
import java.util.regex.Pattern
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.plugins.JavaPluginExtension
import org.gradle.api.tasks.Classpath
import org.gradle.api.tasks.compile.JavaCompile
import org.gradle.api.tasks.testing.Test
import org.gradle.jvm.toolchain.JavaLanguageVersion
import org.gradle.kotlin.dsl.getByType
import org.gradle.process.CommandLineArgumentProvider

/** Applies Java compilation, test-runtime, and Error Prone policy shared by Java modules. */
class SimpleMatchJavaConventionsPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        project.pluginManager.apply("java")

        val catalog = project.extensions.getByType<VersionCatalogsExtension>().named("libs")
        project.extensions.getByType<JavaPluginExtension>().toolchain {
            languageVersion.set(JavaLanguageVersion.of(25))
        }
        project.dependencyLocking {
            lockAllConfigurations()
        }

        val mockitoCore = catalog.findLibrary("mockito-core").get().get().module
        val mockitoAgent = project.configurations.getByName("testRuntimeClasspath")
            .incoming.artifactView {
                componentFilter { id ->
                    id is ModuleComponentIdentifier &&
                        id.group == mockitoCore.group && id.module == mockitoCore.name
                }
            }.files
        project.tasks.withType(Test::class.java).configureEach {
            useJUnitPlatform()
            jvmArgumentProviders.add(MockitoAgentArgumentProvider(mockitoAgent))
        }

        project.pluginManager.apply("net.ltgt.errorprone")
        project.dependencies.add("errorprone", catalog.findLibrary("errorprone-core").get())
        project.tasks.withType(JavaCompile::class.java).configureEach {
            options.encoding = "UTF-8"
            options.errorprone {
                allErrorsAsWarnings.set(false)
                disableWarningsInGeneratedCode.set(true)
                val root = project.rootProject.projectDir.canonicalPath.replace(File.separatorChar, '/')
                excludedPaths.set(
                    "^(?!${Pattern.quote(root)}/).*|" +
                        "^${Pattern.quote(root)}/(?:[^/]+/)*(?:build|out|\\.gradle|generated|vendor|third_party|third-party)/.*"
                )
                enabled.set(name != "compileGeneratedJava")
                errorproneArgs.addAll(
                    listOf(
                        "-Xep:MissingOverride:ERROR",
                        "-Xep:EqualsGetClass:ERROR",
                        "-Xep:FutureReturnValueIgnored:ERROR"
                    )
                )
            }
        }
    }

    private class MockitoAgentArgumentProvider(
        @get:Classpath private val mockitoAgentClasspath: org.gradle.api.file.FileCollection
    ) :
        CommandLineArgumentProvider {
        override fun asArguments(): Iterable<String> =
            if (mockitoAgentClasspath.isEmpty) emptyList()
            else listOf("-javaagent:${mockitoAgentClasspath.singleFile.absolutePath}")
    }
}
