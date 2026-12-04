/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package sirius.db

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class KeyGeneratorTest {

    private val keyGen = KeyGenerator()

    @Test
    fun `generateId yields distinct base32hex ids of 26 characters`() {
        val ids = List(1000) { keyGen.generateId() }

        ids.forEach { assertTrue(it.matches(Regex("[0-9A-V]{26}")), it) }
        assertEquals(ids.size, ids.toSet().size)
    }

    @Test
    fun `generateSecureId yields distinct lowercase hex ids of 64 characters`() {
        val ids = List(1000) { keyGen.generateSecureId() }

        ids.forEach { assertTrue(it.matches(Regex("[0-9a-f]{64}")), it) }
        assertEquals(ids.size, ids.toSet().size)
    }
}
