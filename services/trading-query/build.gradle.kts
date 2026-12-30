import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("simplematch.spring-service")
}

dependencies {
  implementation(projects.sharedJava.marketReferenceContract)
  implementation("org.springframework.boot:spring-boot-starter-jdbc")
  implementation("org.springframework.boot:spring-boot-starter-kafka")
  implementation("org.springframework.boot:spring-boot-starter-security")
  implementation("org.springframework.boot:spring-boot-starter-grpc-server")
  implementation("org.springframework.security:spring-security-oauth2-resource-server")
  testImplementation("org.springframework.security:spring-security-test")
}

testing {
  suites {
    named<JvmTestSuite>("integrationTest") {
      dependencies {
                implementation("io.opentelemetry:opentelemetry-sdk-testing")
                implementation(sourceSets["test"].output)
        implementation("org.springframework.security:spring-security-test")
        implementation("org.springframework.boot:spring-boot-starter-opentelemetry-test")
        implementation("org.springframework.kafka:spring-kafka-test")
      }
    }
  }
}
