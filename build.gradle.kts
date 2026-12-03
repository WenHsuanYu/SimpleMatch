plugins {
    base
}

apply(from = "gradle/native-verification.gradle.kts")
apply(from = "gradle/complete-verification.gradle.kts")

val sourceLintPrecisionFixtures = tasks.register<Exec>("sourceLintPrecisionFixtures") {
    group = "verification"
    description = "Verify exact ast-grep Java FQN diagnostic counts and spans."
    commandLine("python3", "scripts/verify-ast-grep-java-fqn.py")
}

val sourceLintFixtures = tasks.register<Exec>("sourceLintFixtures") {
    group = "verification"
    description = "Verify custom source-lint rules against accepted and rejected examples."
    dependsOn(sourceLintPrecisionFixtures)
    commandLine("ast-grep", "test", "--config", "config/ast-grep/sgconfig.yml", "--skip-snapshot-tests")
    doFirst {
        val version = providers.exec { commandLine("ast-grep", "--version") }
            .standardOutput.asText.get().trim()
        check(version == "ast-grep 0.45.0") {
            "Install the pinned ast-grep with cargo install --locked ast-grep --version 0.45.0."
        }
    }
}

tasks.register<Exec>("sourceLint") {
    group = "verification"
    description = "Reject known deprecated APIs and source anti-patterns across the repository."
    dependsOn(sourceLintFixtures)
    commandLine("ast-grep", "scan", "--config", "config/ast-grep/sgconfig.yml", "--error", ".")
}

allprojects {
    group = "com.simplematch"
    version = "0.1.0-SNAPSHOT"

    repositories {
        mavenCentral()
    }
}
