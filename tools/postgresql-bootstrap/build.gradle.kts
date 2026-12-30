plugins {
    `java-library`
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi("org.testcontainers:testcontainers-postgresql")
    testFixturesApi("org.flywaydb:flyway-core")
    testFixturesApi("org.springframework:spring-jdbc")
    testFixturesRuntimeOnly("org.flywaydb:flyway-database-postgresql")
    testFixturesRuntimeOnly("org.postgresql:postgresql")

    testImplementation(platform(libs.spring.boot.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

sourceSets.testFixtures {
    resources.srcDir(isolated.rootProject.projectDirectory.dir("deploy/k8s/components/local-infra/postgresql"))
}
