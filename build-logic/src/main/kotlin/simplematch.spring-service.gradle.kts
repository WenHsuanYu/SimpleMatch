import org.gradle.api.plugins.jvm.JvmTestSuite
import org.springframework.boot.gradle.tasks.bundling.BootBuildImage
import org.springframework.boot.gradle.tasks.bundling.BootJar

plugins {
  id("simplematch.java-conventions")
  id("simplematch.java-quality")
  id("org.springframework.boot")
  `jvm-test-suite`
}

val catalog = versionCatalogs.named("libs")
val springBootBom = catalog.findLibrary("spring-boot-bom").get()
val springCloudBom = catalog.findLibrary("spring-cloud-bom").get()


dependencies {
  implementation(platform(springBootBom))
  implementation(platform(springCloudBom))
  implementation("org.springframework.boot:spring-boot-starter-webmvc")
  implementation("org.springframework.boot:spring-boot-starter-actuator")
  implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
  implementation("io.micrometer:micrometer-registry-prometheus")
  implementation("org.springframework.boot:spring-boot-starter-log4j2")


  implementation(project(":shared-java:simplematch-config"))
  implementation(project(":shared-java:simplematch-contracts"))
  annotationProcessor(platform(springBootBom))
  testAnnotationProcessor(platform(springBootBom))
  compileOnly("org.projectlombok:lombok")
  testCompileOnly("org.projectlombok:lombok")
  annotationProcessor("org.projectlombok:lombok")
  testAnnotationProcessor("org.projectlombok:lombok")

  runtimeOnly("org.postgresql:postgresql")

  testImplementation("org.springframework.boot:spring-boot-starter-test")
  testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

testing {
  suites {
    register<JvmTestSuite>("integrationTest") {
      useJUnitJupiter()
      dependencies {
        implementation(project())
        implementation(testFixtures(project(":tools:postgresql-bootstrap")))
      }
      /*targets.all {
        testTask.configure {
          shouldRunAfter(tasks.named("test"))
        }
      }*/
    }
  }
}

tasks.named<Test>("integrationTest") {
  shouldRunAfter(tasks.named("test"))
}


configurations.named("integrationTestImplementation") {
  extendsFrom(configurations.implementation.get(), configurations.testImplementation.get())
}
configurations.named("integrationTestRuntimeOnly") {
  extendsFrom(configurations.runtimeOnly.get(), configurations.testRuntimeOnly.get())
}
configurations.named("integrationTestCompileOnly") {
  extendsFrom(configurations.compileOnly.get(), configurations.testCompileOnly.get())
}
configurations.named("integrationTestAnnotationProcessor") {
  extendsFrom(configurations.annotationProcessor.get(), configurations.testAnnotationProcessor.get())
}

val dockerContext = providers.gradleProperty("kubernetesDockerContext")

tasks.register<BootBuildImage>("bootBuildKubernetesImage") {
  group = "verification"
  archiveFile = tasks.named<BootJar>("bootJar").flatMap { it.archiveFile }
  imageName = "simplematch/${project.name}:local"
  docker {
    context = dockerContext
  }
}
