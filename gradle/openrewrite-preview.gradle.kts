// Loaded only when -PrewritePreview=true is supplied to the selected Java module.
// Keep OpenRewrite out of normal builds, CI and the existing verification gates.
val requestedTask = gradle.startParameter.taskNames.singleOrNull()
require(requestedTask in setOf(
    "${project.path}:rewriteDiscover",
    "${project.path}:rewriteDryRun"
)) {
    "OpenRewrite preview permits only this module's rewriteDiscover/rewriteDryRun"
}
if (requestedTask?.endsWith(":rewriteDryRun") == true) {
    require(providers.gradleProperty("rewriteIsolatedCopyApproved").orNull == "true") {
        "rewriteDryRun requires a sanitized disposable project copy and -PrewriteIsolatedCopyApproved=true"
    }
}
require(System.getProperties().stringPropertyNames().none {
    it.startsWith("rewrite.") || it in setOf("activeRecipe", "activeRecipes", "activeStyle", "activeStyles")
}) {
    "OpenRewrite recipe/style overrides are not permitted in the restricted preview"
}
require(gradle.startParameter.excludedTaskNames.isEmpty() &&
    !gradle.startParameter.isDryRun &&
    !gradle.startParameter.isWriteDependencyLocks &&
    gradle.startParameter.lockedDependenciesToUpdate.isEmpty() &&
    gradle.startParameter.writeDependencyVerifications.isEmpty()
) {
    "Preview must not skip tasks or modify dependency lock/verification metadata"
}

buildscript {
    repositories {
        mavenCentral()
        maven {
            name = "codegenome"
            url = uri("https://artifacts.codegenomeproject.org/maven")
            credentials(PasswordCredentials::class)
            content {
                includeGroupByRegex("org\\.openrewrite(\\..*)?")
                includeModule("io.moderne", "jsonrpc")
            }
        }
    }
    dependencies {
        classpath("org.openrewrite:plugin:7.44.1")
    }
}

apply<org.openrewrite.gradle.RewritePlugin>()

val rewriteProfile = providers.gradleProperty("rewriteProfile").orElse("imports").get()
val activeRecipe = when (rewriteProfile) {
    "imports" -> "com.simplematch.rewrite.Imports"
    "apache-bootstrap-literal" -> "com.simplematch.rewrite.BootstrapServerVersionLiteral"
    "msal-method-arguments" -> "com.simplematch.rewrite.FinalizeMethodArguments"
    "msal-local-variables" -> "com.simplematch.rewrite.FinalizeLocalVariables"
    else -> error("Unsupported rewriteProfile: $rewriteProfile")
}
if (rewriteProfile.startsWith("msal-")) {
    require(providers.gradleProperty("rewriteMsalOwnCodeApproved").orNull == "true") {
        "MSAL profiles require confirmation of own-code use under the MSAL terms"
    }
    // MSAL: not a proprietary module. Precompiled artifact download may still
    // require Moderne customer access; non-commercial use can build from source.
    dependencies.add("rewrite", "org.openrewrite.recipe:rewrite-static-analysis:2.77.0")
}

repositories {
    maven {
        name = "codegenome"
        url = uri("https://artifacts.codegenomeproject.org/maven")
        credentials(PasswordCredentials::class)
        content {
            includeGroupByRegex("org\\.openrewrite(\\..*)?")
            includeModule("io.moderne", "jsonrpc")
        }
    }
}

// Preserve the production lock policy; exclude only the tool's isolated classpath.
configurations.named("rewrite") {
    resolutionStrategy.deactivateDependencyLocking()
}

extensions.configure<org.openrewrite.gradle.RewriteExtension> {
    configFile = rootProject.file("config/openrewrite/recipes.yml")
    activeRecipe(activeRecipe)
    failOnInvalidActiveRecipes = true
    throwOnParseFailures = true
    logCompilationWarningsAndErrors = true
    isEnableExperimentalGradleBuildScriptParsing = false
    exclusion("**/build/**", "**/generated/**", "**/vendor/**",
        "**/third_party/**", "**/third-party/**")
}
