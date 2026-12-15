import com.google.protobuf.gradle.ProtobufExtension
import com.google.protobuf.gradle.proto

plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
    `java-library`
}

apply(plugin = "com.google.protobuf")

java {
    withSourcesJar()
}

sourceSets.named("main") {
    proto {
        srcDir("../../proto")
        include("common_v2.proto")
        include("orders_v2.proto")
        include("matching_v2.proto")
        include("matching_runtime_v1.proto")
        include("marketdata_runtime_v1.proto")
        include("account_v2.proto")
        include("risk_v2.proto")
        include("marketdata_service.proto")
    }
}

configure<ProtobufExtension> {
    protoc {
        artifact = libs.protobuf.protoc.get().let {
            "${it.module.group}:${it.module.name}:${it.versionConstraint.requiredVersion}"
        }
    }
    plugins {
        create("grpc") {
            artifact = libs.grpc.protoc.gen.java.get().let {
                "${it.module.group}:${it.module.name}:${it.versionConstraint.requiredVersion}"
            }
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
    api(libs.protobuf.java)
    api(libs.grpc.protobuf)
    api(libs.grpc.stub)
    compileOnly(libs.jakarta.annotation.api)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}
