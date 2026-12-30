import org.gradle.api.plugins.quality.Pmd

plugins {
    `java-library`
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
    alias(libs.plugins.protobuf)
}

java {
    withSourcesJar()
}

sourceSets.named("main") {
    proto {
        srcDir("../../proto")
    }
}

protobuf {
    protoc {
        artifact = libs.protobuf.protoc.get().toString()
    }
    plugins {
        create("grpc") {
            artifact = libs.grpc.protoc.gen.java.get().toString()
        }
    }
    generateProtoTasks {
        all().configureEach {
            plugins {
                create("grpc")
            }
        }
    }
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api("com.google.protobuf:protobuf-java")
    api("io.grpc:grpc-protobuf")
    api("io.grpc:grpc-stub")

    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi("io.grpc:grpc-stub")

    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.named<JavaCompile>("compileJava") {
    options.compilerArgs.removeAll(
        listOf("-Xlint:all", "-Xlint:-serial", "-Xlint:-processing")
    )
}

tasks.named<Pmd>("pmdMain") {
    setSource(fileTree("src/main/java"))
}
