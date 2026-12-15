import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    `kotlin-dsl`
}

java {
    sourceCompatibility = JavaVersion.VERSION_23
    targetCompatibility = JavaVersion.VERSION_23
}

kotlin {
    compilerOptions {
        jvmTarget.set(JvmTarget.JVM_23)
    }
}

repositories {
    gradlePluginPortal()
    mavenCentral()
}

dependencyLocking {
    lockAllConfigurations()
}

dependencies {
    implementation(libs.asm)
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.flyway.gradle.plugin)
    implementation(libs.flyway.database.postgresql)
    implementation(libs.errorprone.gradle.plugin)
    implementation(libs.protobuf.gradle.plugin)
    implementation(libs.spring.boot.gradle.plugin)
    implementation(libs.spotbugs.gradle.plugin)
}

gradlePlugin {
    plugins {
        register("simpleMatchSpringService") {
            id = "simplematch.spring-service"
            implementationClass = "com.simplematch.gradle.SimpleMatchSpringServicePlugin"
        }
        register("simpleMatchJavaConventions") {
            id = "simplematch.java-conventions"
            implementationClass = "com.simplematch.gradle.SimpleMatchJavaConventionsPlugin"
        }
        register("simpleMatchJavaQuality") {
            id = "simplematch.java-quality"
            implementationClass = "com.simplematch.gradle.SimpleMatchJavaQualityPlugin"
        }
    }
}
