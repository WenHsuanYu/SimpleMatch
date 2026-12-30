import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("simplematch.spring-service")
}

dependencies {
  implementation(projects.sharedJava.marketReferenceContract)
  implementation("org.springframework.boot:spring-boot-starter-jdbc")
  implementation("org.springframework.boot:spring-boot-starter-kafka")
  implementation("org.springframework.boot:spring-boot-starter-grpc-server")

  testImplementation(testFixtures(projects.sharedJava.simplematchContracts))
}

testing {
  suites {
    named<JvmTestSuite>("integrationTest") {
      dependencies {
        implementation(testFixtures(projects.sharedJava.simplematchContracts))
        implementation("org.testcontainers:testcontainers-kafka")
      }
    }
  }
}
