import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsTask

plugins {
  java
  checkstyle
  pmd
  id("com.github.spotbugs")
}

val catalog = versionCatalogs.named("libs")
val rootDir = isolated.rootProject.projectDirectory

checkstyle {
  toolVersion = catalog.findVersion("checkstyle").get().requiredVersion
  configDirectory = rootDir.dir("config/checkstyle")
  maxWarnings = 0
}

pmd {
  toolVersion = catalog.findVersion("pmd").get().requiredVersion
  rulesMinimumPriority = 2
  ruleSets = emptyList()
  ruleSetFiles = files(rootDir.file("config/pmd/simplematch-design.xml"))
}

spotbugs {
  toolVersion = catalog.findVersion("spotbugs-tool").get().requiredVersion
  effort = Effort.MAX
  reportLevel = Confidence.MEDIUM
  extraArgs.addAll("-maxRank", "10")
  showProgress = false
  excludeFilter = rootDir.file("config/spotbugs/exclude.xml")
}

dependencies {
  spotbugsPlugins(catalog.findLibrary("findsecbugs-plugin").get())
}

tasks.withType<Checkstyle>().configureEach {
  reports {
    xml.required = true
    html.required = true
  }
}

val pmdJrtFsJar = javaToolchains.launcherFor(java.toolchain)
  .map { it.metadata.installationPath.file("lib/jrt-fs.jar") }

tasks.withType<Pmd>().configureEach {
  classpath = files(pmdJrtFsJar) + (classpath ?: files())
  reports {
    xml.required = true
    html.required = true
  }
}

tasks.withType<SpotBugsTask>().configureEach {
  reports {
    create("xml") { required = true }
    create("html") { required = true }
  }
}

sourceSets.configureEach {
  val spotbugsTaskName = "spotbugs" + name.replaceFirstChar { it.uppercaseChar() }
  val runtimeCp = runtimeClasspath
  tasks.matching { it.name == spotbugsTaskName }
    .withType<SpotBugsTask>()
    .configureEach {
      auxClassPaths.from(runtimeCp)
    }
}
