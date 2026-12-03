package com.simplematch.gradle

import com.sun.source.tree.ClassTree
import com.sun.source.util.JavacTask
import java.io.File
import java.nio.charset.StandardCharsets
import javax.tools.Diagnostic
import javax.tools.DiagnosticCollector
import javax.tools.JavaFileObject
import javax.tools.ToolProvider
import org.gradle.api.Project
import org.gradle.api.file.FileTree
import org.gradle.api.tasks.SourceSet
import org.objectweb.asm.ClassReader
import org.objectweb.asm.ClassVisitor
import org.objectweb.asm.Opcodes

/** Selects only repository-authored Java and the bytecode originating from those source files. */
internal class JavaQualitySources(private val project: Project, private val sourceSet: SourceSet) {
    private companion object {
        val OMITTED_DIRECTORIES = setOf("build", "generated", "vendor", "third_party", "third-party", ".gradle", "out")
    }

    private val repositoryRoot = project.rootProject.projectDir.canonicalFile.toPath()

    private fun ownedSourceRoots(): List<File> = sourceSet.java.srcDirs.filter { root ->
        val path = root.canonicalFile.toPath()
        path.startsWith(repositoryRoot) &&
            repositoryRoot.relativize(path).none { it.toString() in OMITTED_DIRECTORIES }
    }

    val sourceFiles: FileTree
        get() = project.files(project.provider {
            val configuredJava = sourceSet.java.files
            ownedSourceRoots().flatMap { root ->
                project.fileTree(root) {
                    include("**/*.java")
                    exclude(
                        "**/build/**", "**/out/**", "**/.gradle/**", "**/generated/**",
                        "**/vendor/**", "**/third_party/**", "**/third-party/**"
                    )
                }.files.filter { it in configuredJava }
            }
        }).asFileTree

    // A class file records only the source basename, not its physical path. Parse owned
    // sources to attribute each top-level binary name, including secondary declarations;
    // this distinguishes an excluded vendor/Owned.java from owned fixture/Owned.java
    // even when both declare the same Java package.
    private val ownedTypes by lazy {
        val files = sourceFiles.files
        if (files.isEmpty()) {
            emptyMap()
        } else {
            val compiler = requireNotNull(ToolProvider.getSystemJavaCompiler()) {
                "Java quality analysis needs a JDK to parse owned source declarations"
            }
            val diagnostics = DiagnosticCollector<JavaFileObject>()
            compiler.getStandardFileManager(diagnostics, null, StandardCharsets.UTF_8).use { manager ->
                val sourceUnits = manager.getJavaFileObjectsFromFiles(files)
                val parser = compiler.getTask(null, manager, diagnostics, listOf("-proc:none"), null, sourceUnits)
                    as JavacTask
                val owners = parser.parse().flatMap { unit ->
                    val prefix = unit.packageName?.toString()?.takeIf { it.isNotEmpty() }
                        ?.plus(".") ?: ""
                    val sourceFile = File(unit.sourceFile.name).name
                    val declared = unit.typeDecls.filterIsInstance<ClassTree>()
                        .map { "$prefix${it.simpleName}" to sourceFile }
                    when (sourceFile) {
                        "package-info.java" -> declared + ("${prefix}package-info" to sourceFile)
                        "module-info.java" -> declared + ("module-info" to sourceFile)
                        else -> declared
                    }
                }.toMap()
                check(diagnostics.diagnostics.none { it.kind == Diagnostic.Kind.ERROR }) {
                    "Cannot determine Java source ownership: parse errors in ${sourceSet.name}"
                }
                owners
            }
        }
    }

    private fun isHandwrittenClass(file: File): Boolean {
        val reader = file.inputStream().use(::ClassReader)
        var sourceName: String? = null
        var nestHost: String? = null
        var enclosingMethodOwner: String? = null
        val innerParents = mutableMapOf<String, String?>()
        reader.accept(object : ClassVisitor(Opcodes.ASM9) {
            override fun visitSource(source: String?, debug: String?) {
                sourceName = source
            }

            override fun visitNestHost(nestHostName: String?) {
                nestHost = nestHostName
            }

            override fun visitInnerClass(name: String?, outerName: String?, innerName: String?, access: Int) {
                if (name != null) innerParents[name] = outerName
            }

            override fun visitOuterClass(owner: String?, name: String?, descriptor: String?) {
                enclosingMethodOwner = owner
            }
        }, ClassReader.SKIP_CODE or ClassReader.SKIP_FRAMES)
        // Java 25 marks every member of a nest with its top-level host, including
        // anonymous classes declared inside other anonymous/local classes. Follow
        // this explicit identity instead of stopping at an intermediate owner.
        nestHost?.let { host ->
            ownedTypes[host.replace('/', '.')]?.let { originalSource ->
                check(sourceName != null) {
                    "No SourceFile attribute for handwritten Java bytecode: ${file.path}"
                }
                return originalSource == sourceName
            }
        }
        var binaryName = reader.className
        while (true) {
            val originalSource = ownedTypes[binaryName.replace('/', '.')]
            if (originalSource != null) {
                check(sourceName != null) {
                    "No SourceFile attribute for handwritten Java bytecode: ${file.path}"
                }
                return originalSource == sourceName
            }
            // A '$' in a binary name does not prove nesting. Follow only actual
            // InnerClasses/EnclosingMethod ownership; otherwise excluded top-level
            // types such as Owned$Vendor$Nested can appear owned by Owned.
            binaryName = innerParents[binaryName]
                ?: if (binaryName == reader.className && binaryName in innerParents) {
                    enclosingMethodOwner ?: return false
                } else {
                    return false
                }
        }
    }

    val classFiles: FileTree
        get() = project.files(sourceSet.output.classesDirs).asFileTree.matching {
            include("**/*.class")
            exclude { !it.isDirectory && !isHandwrittenClass(it.file) }
        }

    fun classNames(): List<String> = classFiles.files.map { file ->
        file.inputStream().use(::ClassReader).className.replace('/', '.')
    }.sorted()
}
