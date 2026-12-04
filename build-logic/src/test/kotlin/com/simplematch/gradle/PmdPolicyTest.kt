package com.simplematch.gradle

import java.nio.file.Files
import java.nio.file.Path
import javax.xml.parsers.DocumentBuilderFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import org.junit.jupiter.api.io.TempDir

class PmdPolicyTest {
    @Test
    fun `structural policy rejects foreign-namespace rules`(@TempDir directory: Path) {
        val fixture = directory.resolve("foreign-rule.xml")
        Files.writeString(
            fixture,
            """
            <ruleset xmlns="http://pmd.sourceforge.net/ruleset/2.0.0" xmlns:foreign="urn:untrusted">
              <rule ref="category/java/design.xml"/>
              <foreign:rule ref="category/java/errorprone.xml"/>
            </ruleset>
            """.trimIndent()
        )
        assertFailsWith<AssertionError> { assertCanonicalStructure(fixture) }
    }

    @Test
    fun `canonical ruleset imports Java categories rather than individual rules`() {
        assertCanonicalStructure(Path.of("../config/pmd/simplematch-design.xml"))
    }

    private fun assertCanonicalStructure(ruleset: Path) {
        val factory = DocumentBuilderFactory.newInstance()
        factory.isNamespaceAware = true
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        val document = factory.newDocumentBuilder().parse(ruleset.toFile())
        val namespace = "http://pmd.sourceforge.net/ruleset/2.0.0"
        val root = document.documentElement
        assertEquals("ruleset", root.localName)
        assertEquals(namespace, root.namespaceURI)
        val rules = root.getElementsByTagNameNS(namespace, "rule")
        val descendants = root.getElementsByTagName("*")
        val everyRule = (0 until descendants.length).count { descendants.item(it).localName == "rule" }
        assertEquals(everyRule, rules.length, "all rule elements must use the canonical PMD namespace")
        val references = (0 until rules.length).map { index -> rules.item(index).attributes.getNamedItem("ref")?.nodeValue }
        val javaCategory = Regex("""category/java/[a-z]+\.xml""")

        val expectedCategories = setOf(
            "errorprone", "bestpractices", "multithreading", "performance",
            "security", "codestyle", "design"
        ).map { "category/java/$it.xml" }.toSet()
        assertEquals(references.size, references.toSet().size)
        assertTrue(references.all { it != null && javaCategory.matches(it) })
        assertEquals(expectedCategories, references.toSet())
        val authorizedExclusions = mapOf(
            "category/java/codestyle.xml" to setOf(
                "CommentDefaultAccessModifier", "UseExplicitTypes",
                "LocalVariableCouldBeFinal", "MethodArgumentCouldBeFinal"
            ),
            "category/java/design.xml" to setOf("LawOfDemeter", "InvalidJavaBean", "LoosePackageCoupling")
        )
        for (index in 0 until rules.length) {
            val rule = rules.item(index)
            val ref = rule.attributes.getNamedItem("ref")?.nodeValue
            val exceptions = mutableSetOf<String>()
            for (childIndex in 0 until rule.childNodes.length) {
                val child = rule.childNodes.item(childIndex)
                if (child.nodeType != org.w3c.dom.Node.ELEMENT_NODE) continue
                assertEquals(namespace, child.namespaceURI)
                assertEquals("exclude", child.localName, "individual rule overrides are not authorized")
                val exclusion = child.attributes.getNamedItem("name")?.nodeValue
                assertTrue(exclusion != null && exceptions.add(exclusion), "duplicate or unnamed exclusion")
            }
            assertEquals(authorizedExclusions[ref].orEmpty(), exceptions, "unexpected PMD exclusion")
        }
    }

}
