import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
    `java-test-fixtures`
  id("simplematch.spring-service")
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(testFixtures(projects.tools.postgresqlBootstrap))
    testFixturesApi("org.springframework:spring-jdbc")
  implementation(projects.sharedJava.marketReferenceContract)
  implementation("org.springframework.boot:spring-boot-starter-jdbc")
  implementation("org.springframework.boot:spring-boot-starter-kafka")

}

testing {
  suites {
    named<JvmTestSuite>("integrationTest") {
      dependencies {
                implementation(testFixtures(project()))
                implementation("io.opentelemetry:opentelemetry-sdk-testing")
        implementation(testFixtures(projects.sharedJava.simplematchContracts))
        implementation("org.springframework.boot:spring-boot-starter-opentelemetry-test")
        implementation("org.springframework.kafka:spring-kafka-test")
      }
    }
  }
}
