pluginManagement {
    includeBuild("build-logic")
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}



dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
    }
}
enableFeaturePreview("TYPESAFE_PROJECT_ACCESSORS")

rootProject.name = "SimpleMatch"

include(
    ":shared-java:simplematch-config",
    ":shared-java:simplematch-contracts",
    ":shared-java:market-reference-contract",
    ":services:account-service",
    ":services:market-data-service",
    ":services:trading-query",
    ":services:trade-ledger",
    ":services:quickfix-gateway",
    ":services:risk-service",
    ":tools:postgresql-bootstrap",
    ":tools:market-reference-builder",
    ":tools:recovery-evidence-verifier",
    ":tests:e2e",
    ":tests:kubernetes",
    ":tests:architecture",
)
