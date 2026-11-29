package com.simplematch.gradle

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertFailsWith

class FlywayDsnParserTest {
    @Test
    fun `preserves PostgreSQL URI query parameters when normalizing to JDBC`() {
        val connection = FlywayDsnParser.parse(
            "postgresql://user:password@db.example:5433/simplematch"
                + "?sslmode=verify-full&sslrootcert=%2Fetc%2Fsimplematch%2Fca.crt"
        )

        assertEquals(
            "jdbc:postgresql://db.example:5433/simplematch"
                + "?sslmode=verify-full&sslrootcert=%2Fetc%2Fsimplematch%2Fca.crt",
            connection.jdbcUrl
        )
        assertEquals("user", connection.username)
        assertEquals("password", connection.password)
    }

    @Test
    fun `invalid DSN diagnostics do not reveal credentials or raw input`() {
        val invalidInputs = listOf(
            "https://user:ste100SensitiveValue@example.net/database",
            "postgresql:///database?token=ste100SensitiveValue",
            "postgresql://user:ste100SensitiveValue@example.net",
            "postgresql://user:ste100SensitiveValue@example.net/database name"
        )
        for (input in invalidInputs) {
            val exception = assertFailsWith<IllegalStateException> {
                FlywayDsnParser.parse(input)
            }
            assertFalse(exception.stackTraceToString().contains("ste100SensitiveValue"))
            assertFalse(exception.stackTraceToString().contains(input))
        }
    }
}
