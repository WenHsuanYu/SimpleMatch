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
import org.gradle.api.tasks.SourceSetContainer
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
            rulesMinimumPriority.set(2)
            ruleSets = emptyList()
            ruleSetFiles =
                project.files(project.rootProject.layout.projectDirectory.file("config/pmd/simplematch-design.xml"))
        }
        project.extensions.getByType<SpotBugsExtension>().apply {
            toolVersion.set(catalog.findVersion("spotbugs-tool").get().requiredVersion)
            effort.set(Effort.MAX)
            reportLevel.set(Confidence.MEDIUM)
            extraArgs.addAll("-maxRank", "10")
            showProgress.set(false)
            excludeFilter.set(project.rootProject.layout.projectDirectory.file("config/spotbugs/exclude.xml"))
        }
        // Load the FindSecBugs detectors through SpotBugs' native plugin configuration;
        // do not enumerate or disable individual security detector IDs.
        project.dependencies.add("spotbugsPlugins", catalog.findLibrary("findsecbugs-plugin").get())

        project.tasks.withType(Checkstyle::class.java).configureEach {
            reports {
                xml.required.set(true)
                html.required.set(true)
            }
        }
        project.tasks.withType(Pmd::class.java).configureEach {
            reports {
                xml.required.set(true)
                html.required.set(true)
            }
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
        project.extensions.getByType<SourceSetContainer>().configureEach {
            val sourceSetName = name
            val taskSuffix = sourceSetName.replaceFirstChar(Char::uppercaseChar)
            val sourceSetRuntimeClasspath = project.provider { runtimeClasspath }
            val sourceSetClassesTask = classesTaskName
            val handwritten = JavaQualitySources(project, this)
            project.tasks.named("checkstyle$taskSuffix", Checkstyle::class.java) {
                source = handwritten.sourceFiles
            }
            project.tasks.named("pmd$taskSuffix", Pmd::class.java) {
                source = handwritten.sourceFiles
            }
            project.tasks.named("spotbugs$taskSuffix", SpotBugsTask::class.java) {
                dependsOn(project.tasks.named(sourceSetClassesTask))
                classes = handwritten.classFiles
                sourceDirs.setFrom(project.extensions.getByType<SourceSetContainer>()
                    .getByName(sourceSetName).java.srcDirs)
                auxClassPaths.from(sourceSetRuntimeClasspath)
            }
            if (sourceSetName == "main") {
                val mainClasses = output.classesDirs
                project.pluginManager.withPlugin("com.google.protobuf") {
                    project.tasks.named("spotbugsMain", SpotBugsTask::class.java) {
                        // Generated types share packages with owned Java; include them for
                        // resolution, but analyze only the attributed handwritten classes.
                        classes = project.files(mainClasses)
                        onlyIf { handwritten.classNames().isNotEmpty() }
                        onlyAnalyze.set(project.provider { handwritten.classNames() })
                        sourceDirs.setFrom(project.projectDir.resolve("src/main/java"))
                    }
                }
            }
            val qualityTasks = listOf("checkstyle$taskSuffix", "pmd$taskSuffix", "spotbugs$taskSuffix")
            project.tasks.named("check") {
                dependsOn(qualityTasks)
            }
        }
    }
}
