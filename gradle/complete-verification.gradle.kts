// Let Gradle and CTest own test selection and failure propagation.
val complete = tasks.register("verifyAll") {
    group = "verification"
    description = "Runs complete local verification, including mandatory Kubernetes cleanup."
    dependsOn("staticAnalysis", "nativeTest", "manifestCheck", "verifyDependencies",
        "verifyKubernetes", ":services:quickfix-gateway:certificationTest",
        ":services:risk-service:approvedLocalArtifactTest")
}

allprojects {
    plugins.withId("java") {
        complete.configure { dependsOn(tasks.named("test")) }
    }
}

if (gradle.startParameter.taskNames.any { it.substringAfterLast(':') == "verifyAll" }) {
    // A hard dependency, rather than dry-run task ordering, prevents image pulls/builds
    // while the fast Java and static-analysis gates can still invalidate the run.
    project(":tools:kubernetes-tests").tasks.configureEach {
        if (name == "prepareKubernetesImageInputs") {
            dependsOn(":services:query-service:test", ":staticAnalysis")
        }
    }
}
