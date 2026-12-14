plugins {
    id("simplematch.spring-service")
    id("simplematch.flyway-service")
    id("simplematch.contract-test-fixtures")
}

dependencies {
    implementation(project(":shared-java:market-reference-contract"))
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.cloud:spring-cloud-starter")
    implementation(libs.grpc.netty.shaded)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.stub)
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation(libs.otel.grpc)

    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testImplementation("org.springframework:spring-jdbc")
}

simpleMatchFlyway {
    serviceId.set("account-service")
    schemaName.set("account_service")
}
