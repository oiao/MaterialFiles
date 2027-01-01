package me.zhanghai.android.files.util

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import javax.crypto.KeyGenerator

class PreferenceEncryptionTest {
    private fun generateKey() = KeyGenerator.getInstance("AES").apply { init(256) }.generateKey()

    @Test
    fun encryptAndDecryptBytesRoundTrip() {
        val key = generateKey()
        val plaintext = "s3cr3t-password-with-unicode-🔑".toByteArray()

        val encrypted = encryptPreferenceBytes(plaintext, key)
        assertTrue(encrypted.isEncryptedForPreferenceStorage())
        assertFalse(encrypted.contentEquals(plaintext))

        val decrypted = decryptPreferenceBytes(encrypted, key)
        assertArrayEquals(plaintext, decrypted)
    }

    @Test
    fun decryptReturnsNullForTamperedCiphertext() {
        val key = generateKey()
        val encrypted = encryptPreferenceBytes("sensitive".toByteArray(), key)
        encrypted[encrypted.lastIndex] = (encrypted[encrypted.lastIndex].toInt() xor 0xFF).toByte()

        assertNull(decryptPreferenceBytes(encrypted, key))
    }

    @Test
    fun decryptPassesThroughLegacyPlaintextBytes() {
        val key = generateKey()
        val legacyPlaintext = "legacy-unencrypted-parcel".toByteArray()

        assertFalse(legacyPlaintext.isEncryptedForPreferenceStorage())
        assertArrayEquals(legacyPlaintext, decryptPreferenceBytes(legacyPlaintext, key))
    }
}
