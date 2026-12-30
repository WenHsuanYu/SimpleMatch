import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    id("net.ltgt.errorprone")
}

val catalog = versionCatalogs.named("libs")

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}


configurations.configureEach {
    exclude(group = "org.springframework.boot", module = "spring-boot-starter-logging")
    exclude(group = "org.apache.logging.log4j", module = "log4j-to-slf4j")
}

dependencyLocking {
    lockAllConfigurations()
}

val mockitoAgentFiles = configurations.named("testRuntimeClasspath").map { config ->
    config.incoming.artifactView {
        componentFilter { id ->
            id is ModuleComponentIdentifier &&
                id.group == "org.mockito" &&
                id.module == "mockito-core"
        }
    }.files
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    jvmArgs(
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
    )
    jvmArgumentProviders.add(MockitoAgentArgumentProvider(files(mockitoAgentFiles)))
}

dependencies {
    errorprone(catalog.findLibrary("errorprone-core").get())
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.add("-parameters")
    if (name != "compileGeneratedJava") {
        options.compilerArgs.addAll(
            listOf(
                "-Xlint:all",
                "-Xlint:-serial",
                "-Xlint:-processing",
                "-Werror"
            )
        )
    }
    options.errorprone {
        allErrorsAsWarnings = false
        disableWarningsInGeneratedCode = true
        excludedPaths = ".*/(build|out|\\.gradle|generated|vendor|third_party|third-party)/.*"
        enabled = (name != "compileGeneratedJava")
        errorproneArgs.addAll(
            "-Xep:MissingOverride:ERROR",
            "-Xep:EqualsGetClass:ERROR",
            "-Xep:FutureReturnValueIgnored:ERROR"
        )
    }

}
