import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("simplematch.spring-service")
}

dependencies {
  implementation(projects.sharedJava.marketReferenceContract)
  implementation("org.springframework.boot:spring-boot-starter-jdbc")
  implementation("org.apache.kafka:kafka-clients")
  implementation("org.springframework.boot:spring-boot-starter-grpc-server")
  implementation("org.springframework.boot:spring-boot-starter-validation")
  annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")
}

testing {
  suites {
    named<JvmTestSuite>("integrationTest") {
      dependencies {
        implementation("org.testcontainers:testcontainers-kafka")
        implementation("org.springframework.boot:spring-boot-starter-opentelemetry-test")
      }
    }
  }
}
