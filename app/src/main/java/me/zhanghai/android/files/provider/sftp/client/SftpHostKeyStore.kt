/*
 * Copyright (c) 2025 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.sftp.client

import android.content.Context
import android.content.SharedPreferences
import com.google.common.io.BaseEncoding
import me.zhanghai.android.files.app.application
import net.schmizz.sshj.common.Buffer
import net.schmizz.sshj.common.KeyType
import net.schmizz.sshj.transport.verification.HostKeyVerifier
import java.security.MessageDigest
import java.security.PublicKey
import java.util.Locale

data class SftpHostKeyEntry(
    val algorithm: String,
    val encodedKey: String
) {
    fun serialize(): String = "$algorithm $encodedKey"

    fun sha256Fingerprint(): String {
        val keyBytes = try {
            BaseEncoding.base64().decode(encodedKey)
        } catch (e: IllegalArgumentException) {
            return "unknown"
        }
        return sha256FingerprintFromBlob(keyBytes)
    }

    companion object {
        fun parse(value: String?): SftpHostKeyEntry? {
            if (value.isNullOrBlank()) {
                return null
            }
            val spaceIndex = value.indexOf(' ')
            if (spaceIndex <= 0 || spaceIndex >= value.length - 1) {
                return null
            }
            return SftpHostKeyEntry(
                algorithm = value.substring(0, spaceIndex),
                encodedKey = value.substring(spaceIndex + 1)
            )
        }

        fun fromPublicKey(key: PublicKey): SftpHostKeyEntry {
            val algorithm = KeyType.fromKey(key).toString()
            val blob = encodePublicKeyBlob(key)
            val encodedKey = BaseEncoding.base64().encode(blob)
            return SftpHostKeyEntry(algorithm, encodedKey)
        }

        fun encodePublicKeyBlob(key: PublicKey): ByteArray =
            Buffer.PlainBuffer().putPublicKey(key).compactData

        fun sha256FingerprintFromBlob(blob: ByteArray): String {
            val digest = MessageDigest.getInstance("SHA-256").digest(blob)
            return "SHA256:${BaseEncoding.base64().omitPadding().encode(digest)}"
        }
    }
}

interface SftpHostKeyStorage {
    fun get(host: String, port: Int): SftpHostKeyEntry?
    fun put(host: String, port: Int, entry: SftpHostKeyEntry)
    fun remove(host: String, port: Int)
}

object SftpHostKeyStore : SftpHostKeyStorage {
    private const val PREFERENCES_NAME = "sftp_known_hosts"

    private val lock = Any()

    private val preferences: SharedPreferences by lazy {
        application.getSharedPreferences(PREFERENCES_NAME, Context.MODE_PRIVATE)
    }

    internal fun hostPortKey(host: String, port: Int): String =
        "${host.lowercase(Locale.ROOT)}:$port"

    override fun get(host: String, port: Int): SftpHostKeyEntry? =
        synchronized(lock) {
            SftpHostKeyEntry.parse(preferences.getString(hostPortKey(host, port), null))
        }

    override fun put(host: String, port: Int, entry: SftpHostKeyEntry) {
        synchronized(lock) {
            preferences.edit()
                .putString(hostPortKey(host, port), entry.serialize())
                .apply()
        }
    }

    override fun remove(host: String, port: Int) {
        synchronized(lock) {
            preferences.edit()
                .remove(hostPortKey(host, port))
                .apply()
        }
    }

    fun clearHostKey(host: String, port: Int) {
        remove(host, port)
    }
}

class TofuHostKeyVerifier(
    private val storage: SftpHostKeyStorage = SftpHostKeyStore
) : HostKeyVerifier {
    @Volatile
    var mismatchMessage: String? = null
        private set

    override fun verify(hostname: String, port: Int, key: PublicKey): Boolean {
        val keyType = KeyType.fromKey(key)
        if (keyType == KeyType.UNKNOWN) {
            mismatchMessage = "Unsupported SSH host key type from $hostname:$port"
            return false
        }
        val presented = SftpHostKeyEntry.fromPublicKey(key)
        synchronized(storage) {
            val stored = storage.get(hostname, port)
            if (stored == null) {
                storage.put(hostname, port, presented)
                return true
            }
            if (stored.algorithm == presented.algorithm && stored.encodedKey == presented.encodedKey) {
                return true
            }
            mismatchMessage = "SSH host key for $hostname:$port has changed " +
                "(expected ${stored.algorithm} ${stored.sha256Fingerprint()}, " +
                "got ${presented.algorithm} ${presented.sha256Fingerprint()}). " +
                "Edit and save the SFTP server configuration to trust the new host key."
            return false
        }
    }

    override fun findExistingAlgorithms(hostname: String, port: Int): List<String> {
        val stored = storage.get(hostname, port) ?: return emptyList()
        return listOf(stored.algorithm)
    }
}
