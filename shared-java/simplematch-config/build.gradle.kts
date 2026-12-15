plugins {
    `java-library`
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = configurations.testCompileClasspath.get()
    runtimeClasspath = output + configurations.testRuntimeClasspath.get()
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api("org.springframework.boot:spring-boot")
    api("org.springframework.boot:spring-boot-autoconfigure")
    api("org.springframework.boot:spring-boot-jdbc")
    api("io.micrometer:micrometer-core")
    compileOnly("org.springframework.kafka:spring-kafka")
    compileOnly("com.zaxxer:HikariCP")
    implementation(libs.uuid.creator)
    compileOnly(libs.errorprone.annotations)
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi("org.springframework:spring-jdbc")
    testFixturesImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testFixturesImplementation(libs.testcontainers.postgresql)
    testFixturesRuntimeOnly("org.postgresql:postgresql")
    testFixturesRuntimeOnly(libs.flyway.database.postgresql)
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}
