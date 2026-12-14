plugins {
    application
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
    id("simplematch.flyway-service")
}

// The PostgreSQL owner is independently buildable while the source-backed
// Kafka/gRPC runtime is migrated from the historical Projection module.
dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":shared-java:simplematch-contracts"))
    implementation(project(":shared-java:simplematch-config"))
    implementation("com.zaxxer:HikariCP")
    implementation("org.apache.kafka:kafka-clients")
    implementation(libs.grpc.stub)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.netty.shaded)
    implementation(libs.flyway.core)
    runtimeOnly(libs.flyway.database.postgresql)
    implementation("org.postgresql:postgresql")
    // Resolve pgjdbc's classfile annotations without adding a runtime dependency.
    compileOnly(libs.checker.qual)

    testCompileOnly(libs.checker.qual)
    // Resolve HikariCP's optional health-check types during test analysis.
    testCompileOnly(libs.metrics.healthchecks)
    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework:spring-jdbc")
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly(libs.junit.platform.launcher)
}

application {
    mainClass.set("com.simplematch.unifiedmarketdata.store.UnifiedMarketDataApplication")
}

simpleMatchFlyway {
    serviceId.set("unified-market-data")
    schemaName.set("unified_market_data")
}
