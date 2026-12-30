import org.gradle.api.file.FileCollection
import org.gradle.api.tasks.Classpath
import org.gradle.process.CommandLineArgumentProvider

class MockitoAgentArgumentProvider(
    @get:Classpath val agentClasspath: FileCollection,
) : CommandLineArgumentProvider {
    override fun asArguments(): Iterable<String> =
        if (agentClasspath.isEmpty) {
            emptyList()
        } else {
            listOf("-javaagent:${agentClasspath.singleFile.absolutePath}")
        }
}
