package me.zhanghai.android.files.provider.sftp.client

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.security.KeyPairGenerator

class TofuHostKeyVerifierTest {
    private class InMemoryHostKeyStorage : SftpHostKeyStorage {
        private val entries = mutableMapOf<String, SftpHostKeyEntry>()

        override fun get(host: String, port: Int): SftpHostKeyEntry? =
            entries[SftpHostKeyStore.hostPortKey(host, port)]

        override fun put(host: String, port: Int, entry: SftpHostKeyEntry) {
            entries[SftpHostKeyStore.hostPortKey(host, port)] = entry
        }

        override fun remove(host: String, port: Int) {
            entries.remove(SftpHostKeyStore.hostPortKey(host, port))
        }
    }

    private fun generateRsaPublicKey() =
        KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair().public

    @Test
    fun firstConnectionPinsKeyAndMatchingKeySucceeds() {
        val storage = InMemoryHostKeyStorage()
        val verifier = TofuHostKeyVerifier(storage)
        val key = generateRsaPublicKey()

        assertTrue(verifier.verify("NAS.Example.COM", 22, key))
        assertNull(verifier.mismatchMessage)

        val stored = storage.get("nas.example.com", 22)
        assertNotNull(stored)
        assertEquals(listOf(stored!!.algorithm), verifier.findExistingAlgorithms("nas.example.com", 22))
        assertTrue(verifier.verify("nas.example.com", 22, key))
        assertNull(verifier.mismatchMessage)
    }

    @Test
    fun changedHostKeyIsRejectedWithoutOverwritingPinnedKey() {
        val storage = InMemoryHostKeyStorage()
        val verifier = TofuHostKeyVerifier(storage)
        val originalKey = generateRsaPublicKey()
        val rotatedKey = generateRsaPublicKey()

        assertTrue(verifier.verify("server.local", 2222, originalKey))
        val pinnedEntry = storage.get("server.local", 2222)!!

        assertFalse(verifier.verify("server.local", 2222, rotatedKey))
        val mismatch = verifier.mismatchMessage
        assertNotNull(mismatch)
        assertTrue(mismatch!!.contains(pinnedEntry.sha256Fingerprint()))
        assertEquals(pinnedEntry, storage.get("server.local", 2222))
    }

    @Test
    fun removingPinnedKeyAllowsTrustingNewKey() {
        val storage = InMemoryHostKeyStorage()
        val originalKey = generateRsaPublicKey()
        val newKey = generateRsaPublicKey()

        val firstVerifier = TofuHostKeyVerifier(storage)
        assertTrue(firstVerifier.verify("server.local", 22, originalKey))

        storage.remove("server.local", 22)
        val secondVerifier = TofuHostKeyVerifier(storage)
        assertTrue(secondVerifier.verify("server.local", 22, newKey))
        assertNull(secondVerifier.mismatchMessage)
        assertEquals(SftpHostKeyEntry.fromPublicKey(newKey), storage.get("server.local", 22))
    }

    @Test
    fun hostKeyEntryParseAndSerializeRoundTrip() {
        val entry = SftpHostKeyEntry.fromPublicKey(generateRsaPublicKey())
        assertEquals(entry, SftpHostKeyEntry.parse(entry.serialize()))
        assertTrue(entry.sha256Fingerprint().startsWith("SHA256:"))
        assertNull(SftpHostKeyEntry.parse(null))
        assertNull(SftpHostKeyEntry.parse(""))
        assertNull(SftpHostKeyEntry.parse("ssh-rsa"))
        assertNull(SftpHostKeyEntry.parse(" AAAA"))
    }
}
