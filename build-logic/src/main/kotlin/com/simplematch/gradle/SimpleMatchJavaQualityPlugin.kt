package com.simplematch.gradle

import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsExtension
import com.github.spotbugs.snom.SpotBugsTask
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.quality.Checkstyle
import org.gradle.api.plugins.quality.CheckstyleExtension
import org.gradle.api.plugins.quality.Pmd
import org.gradle.api.plugins.quality.PmdExtension
import org.gradle.kotlin.dsl.getByType

/** Adds the repository's blocking Java quality policy to a Java module. */
class SimpleMatchJavaQualityPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        project.pluginManager.apply("checkstyle")
        project.pluginManager.apply("pmd")
        project.pluginManager.apply("com.github.spotbugs")

        val catalog = project.extensions.getByType<VersionCatalogsExtension>().named("libs")
        project.extensions.getByType<CheckstyleExtension>().apply {
            toolVersion = catalog.findVersion("checkstyle").get().requiredVersion
            configDirectory.set(project.rootProject.layout.projectDirectory.dir("config/checkstyle"))
            configProperties["org.checkstyle.google.suppressionfilter.config"] =
                project.rootProject.layout.projectDirectory
                    .file("config/checkstyle/suppressions.xml")
                    .asFile
                    .absolutePath
            maxWarnings = 0
        }
        project.extensions.getByType<PmdExtension>().apply {
            toolVersion = catalog.findVersion("pmd").get().requiredVersion
            ruleSets = emptyList()
            ruleSetFiles =
                project.files(project.rootProject.layout.projectDirectory.file("config/pmd/simplematch-design.xml"))
        }
        project.extensions.getByType<SpotBugsExtension>().apply {
            toolVersion.set(catalog.findVersion("spotbugs-tool").get().requiredVersion)
            effort.set(Effort.MAX)
            reportLevel.set(Confidence.MEDIUM)
            showProgress.set(false)
            excludeFilter.set(project.rootProject.layout.projectDirectory.file("config/spotbugs/exclude.xml"))
        }

        // Load the FindSecBugs detectors through SpotBugs native plugin configuration.
        project.dependencies.add("spotbugsPlugins", catalog.findLibrary("findsecbugs-plugin").get())

        project.tasks.withType(Checkstyle::class.java).configureEach {
            source =
                project.fileTree(project.projectDir.resolve("src/main/java")) { include("**/*.java") }
            exclude("**/build/generated/**")
            exclude("**/generated/**")
            reports {
                xml.required.set(true)
                html.required.set(true)
            }
        }
        project.tasks.withType(Pmd::class.java).configureEach {
            source =
                project.fileTree(project.projectDir.resolve("src/main/java")) { include("**/*.java") }
            exclude("**/build/generated/**")
            exclude("**/generated/**")

            reports {
                xml.required.set(true)
                html.required.set(true)
            }
        }
        project.tasks
            .matching { it.name == "checkstyleTest" || it.name == "pmdTest" || it.name == "spotbugsTest" }
            .configureEach {
                enabled = false
            }
        project.tasks.withType(SpotBugsTask::class.java).configureEach {
            reports {
                create("xml") {
                    required.set(true)
                }
                create("html") {
                    required.set(true)
                }
            }
        }
        project.tasks.named("check") {
            dependsOn("checkstyleMain", "pmdMain", "spotbugsMain")
        }
        project.rootProject.tasks.named("staticAnalysis") {
            dependsOn(
                "${project.path}:checkstyleMain",
                "${project.path}:pmdMain",
                "${project.path}:spotbugsMain"
            )
        }

    }
}
