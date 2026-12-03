package com.simplematch.gradle

import com.github.spotbugs.snom.SpotBugsTask
import com.google.protobuf.gradle.ProtobufExtension
import com.google.protobuf.gradle.proto
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalog
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.JavaPluginExtension
import org.gradle.api.tasks.SourceSetContainer
import org.gradle.kotlin.dsl.configure
import org.gradle.kotlin.dsl.getByType

/** Applies the repository's stable protobuf and gRPC Java generation contract. */
class SimpleMatchProtobufContractsPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        project.pluginManager.apply("simplematch.java-conventions")
        project.pluginManager.apply("simplematch.java-quality")
        project.pluginManager.apply("java-library")
        project.pluginManager.apply("com.google.protobuf")

        project.tasks.named("spotbugsMain", SpotBugsTask::class.java) {
            val sourceSet = project.extensions.getByType<SourceSetContainer>().getByName("main")
            val handwritten = JavaQualitySources(project, sourceSet)
            // Protobuf types share packages with handwritten contracts. Keep generated
            // bytecode available for type resolution, but analyze only classes whose
            // SourceFile belongs to an owned Java source file.
            classes = project.files(sourceSet.output.classesDirs)
            onlyIf { handwritten.classNames().isNotEmpty() }
            onlyAnalyze.set(project.provider { handwritten.classNames() })
            sourceDirs.setFrom(project.projectDir.resolve("src/main/java"))
        }

        val catalog = project.extensions.getByType<VersionCatalogsExtension>().named("libs")
        project.extensions.configure<JavaPluginExtension> {
            withSourcesJar()
        }
        project.extensions.configure<SourceSetContainer> {
            named("main") {
                proto {
                    srcDir("../../proto")
                    include("common_v2.proto")
                    include("orders_v2.proto")
                    include("matching_v2.proto")
                    include("matching_runtime_v1.proto")
                    include("marketdata_runtime_v1.proto")
                    include("account_v2.proto")
                    include("risk_v2.proto")
                    include("marketdata_service.proto")
                }
            }
        }
        project.extensions.configure<ProtobufExtension> {
            protoc {
                artifact = catalog.coordinate("protobuf-protoc")
            }
            plugins {
                create("grpc") {
                    artifact = catalog.coordinate("grpc-protoc-gen-java")
                }
            }
            generateProtoTasks {
                all().configureEach {
                    plugins {
                        create("grpc")
                    }
                }
            }
        }
        project.dependencies.apply {
            add("api", platform(catalog.findLibrary("spring-boot-bom").get()))
            add("api", catalog.findLibrary("protobuf-java").get())
            add("api", catalog.findLibrary("grpc-protobuf").get())
            add("api", catalog.findLibrary("grpc-stub").get())
            add("compileOnly", catalog.findLibrary("jakarta-annotation-api").get())
            add("testImplementation", catalog.findLibrary("junit-jupiter").get())
            add("testRuntimeOnly", catalog.findLibrary("junit-jupiter-engine").get())
            add("testRuntimeOnly", catalog.findLibrary("junit-platform-launcher").get())
        }
    }

    private fun VersionCatalog.coordinate(alias: String): String {
        val dependency = findLibrary(alias).get().get()
        val module = "${dependency.module.group}:${dependency.module.name}"
        return dependency.versionConstraint.requiredVersion.takeIf(String::isNotBlank)
            ?.let { "$module:$it" } ?: module
    }
}
