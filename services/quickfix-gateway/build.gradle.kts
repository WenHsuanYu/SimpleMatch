import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("simplematch.spring-service")
  `java-test-fixtures`
}


dependencies {
  implementation(projects.sharedJava.marketReferenceContract)
  implementation("org.springframework.boot:spring-boot-starter-jdbc")
  implementation("org.springframework.boot:spring-boot-starter-kafka")
  implementation("org.springframework.boot:spring-boot-starter-grpc-client")
  implementation("org.springframework.boot:spring-boot-starter-validation")
  implementation(libs.quickfixj.core)
  implementation(libs.quickfixj.messages.fix44)
  implementation(libs.bouncycastle.bcprov)
  annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")

  testImplementation(testFixtures(projects.sharedJava.simplematchContracts))
  testImplementation(testFixtures(projects.tools.postgresqlBootstrap))
  testImplementation("org.flywaydb:flyway-core")
  testRuntimeOnly("org.flywaydb:flyway-database-postgresql")
  testFixturesImplementation(platform(libs.spring.boot.bom))
  testFixturesApi(projects.sharedJava.marketReferenceContract)
  testFixturesImplementation(projects.sharedJava.simplematchContracts)
  testFixturesImplementation(libs.quickfixj.core)
  testFixturesImplementation(libs.quickfixj.messages.fix44)
  testFixturesImplementation("org.assertj:assertj-core")
}

testing {
    suites {
        named<JvmTestSuite>("integrationTest") {
            dependencies {
                implementation(testFixtures(projects.sharedJava.simplematchContracts))
                implementation("org.springframework.kafka:spring-kafka-test")
                implementation("org.testcontainers:testcontainers-kafka")
                implementation("io.opentelemetry:opentelemetry-sdk-testing")
                implementation("io.opentelemetry.instrumentation:opentelemetry-grpc-1.6:2.34.0-alpha")
            }
        }
    }
}
