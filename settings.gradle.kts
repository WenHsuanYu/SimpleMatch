pluginManagement {
    includeBuild("build-logic")
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

//dependencyResolutionManagement {
//    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
//
//    repositories {
//        mavenCentral()
//    }
//}

rootProject.name = "SimpleMatch"

include(
    ":shared-java:simplematch-config",
    ":shared-java:simplematch-contracts",
    ":shared-java:market-reference-contract",
    ":services:account-service",
    ":services:market-data-projection",
    ":services:unified-market-data",
    ":services:marketdata-streamer",
    ":services:query-service",
    ":services:persistence",
    ":services:quickfix-gateway",
    ":services:risk-service",
    ":tools:market-reference-builder",
    ":tools:risk-matching-e2e-verifier",
    ":tools:query-evidence-verifier",
    ":tools:recovery-evidence-verifier",
    ":tools:dependency-tests",
    ":tools:postgresql-bootstrap",
    ":tools:postgresql-migration",
    ":tools:kubernetes-tests",
)

project(":shared-java:simplematch-config").projectDir = file("shared-java/simplematch-config")
project(":shared-java:simplematch-contracts").projectDir = file("shared-java/simplematch-contracts")
project(":shared-java:market-reference-contract").projectDir = file("shared-java/market-reference-contract")
project(":services:account-service").projectDir = file("services/account-service")
project(":services:market-data-projection").projectDir = file("services/market-data-projection")
project(":services:unified-market-data").projectDir = file("services/unified-market-data")
project(":services:marketdata-streamer").projectDir = file("services/marketdata-streamer")
project(":services:query-service").projectDir = file("services/query-service")
project(":services:persistence").projectDir = file("services/persistence")
project(":services:quickfix-gateway").projectDir = file("services/quickfix-gateway")
project(":services:risk-service").projectDir = file("services/risk-service")
project(":tools:market-reference-builder").projectDir = file("tools/market-reference-builder")
project(":tools:risk-matching-e2e-verifier").projectDir = file("tools/risk-matching-e2e-verifier")
project(":tools:query-evidence-verifier").projectDir = file("tools/query-evidence-verifier")
project(":tools:recovery-evidence-verifier").projectDir = file("tools/recovery-evidence-verifier")

project(":tools:dependency-tests").projectDir = file("tools/dependency-tests")
project(":tools:postgresql-bootstrap").projectDir = file("tools/postgresql-bootstrap")
project(":tools:postgresql-migration").projectDir = file("tools/postgresql-migration")

project(":tools:kubernetes-tests").projectDir = file("tools/kubernetes-tests")
