/*
 * Copyright (c) 2021 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.ftp.client

import me.zhanghai.android.files.compat.nullInputStream
import me.zhanghai.android.files.provider.common.AbstractFileByteChannel
import me.zhanghai.android.files.provider.common.ByteBufferInputStream
import me.zhanghai.android.files.provider.common.readFully
import org.apache.commons.net.ftp.FTPClient
import java.io.IOException
import java.io.InputStream
import java.nio.ByteBuffer

class FileByteChannel(
    private val client: FTPClient,
    private val releaseClient: (FTPClient, Boolean) -> Unit,
    private val invalidateCache: () -> Unit,
    private val path: String,
    isAppend: Boolean
) : AbstractFileByteChannel(isAppend, joinCancelledRead = true) {
    private val clientLock = Any()

    private var readStream: InputStream? = null
    private var readStreamPosition: Long = -1L
    private var clientBroken = false

    private fun closeReadStreamLocked(skipPendingCommand: Boolean = false) {
        val stream = readStream ?: return
        readStream = null
        readStreamPosition = -1L
        try {
            stream.close()
        } catch (e: IOException) {
            e.printStackTrace()
        }
        if (skipPendingCommand || clientBroken) {
            clientBroken = true
            return
        }
        try {
            // Closing before EOF often returns false (426/450), which is expected on FTP.
            client.completePendingCommand()
        } catch (e: IOException) {
            clientBroken = true
            e.printStackTrace()
        }
    }

    @Throws(IOException::class)
    private fun skipForwardLocked(stream: InputStream, bytesToSkip: Long): Boolean {
        var remaining = bytesToSkip
        val discard = ByteArray(minOf(remaining, 8192L).toInt())
        while (remaining > 0L) {
            val read = stream.read(discard, 0, minOf(remaining, discard.size.toLong()).toInt())
            if (read == -1) {
                return false
            }
            remaining -= read
            readStreamPosition += read
        }
        return true
    }

    @Throws(IOException::class)
    override fun onRead(position: Long, size: Int): ByteBuffer {
        val destination = ByteBuffer.allocate(size)
        synchronized(clientLock) {
            try {
                if (readStream != null && readStreamPosition != position) {
                    val forwardDelta = position - readStreamPosition
                    if (forwardDelta in 1..MAX_SEQUENTIAL_SKIP_BYTES) {
                        if (!skipForwardLocked(readStream!!, forwardDelta)) {
                            closeReadStreamLocked()
                            destination.limit(0)
                            return destination
                        }
                    } else {
                        closeReadStreamLocked()
                    }
                }
                val stream = readStream ?: run {
                    client.restartOffset = position
                    val opened = client.retrieveFileStream(path)
                        ?: client.throwNegativeReplyCodeException()
                    readStream = opened
                    readStreamPosition = position
                    opened
                }
                val limit = stream.readFully(destination.array(), destination.arrayOffset(), size)
                destination.limit(limit)
                if (limit < size) {
                    closeReadStreamLocked()
                } else {
                    readStreamPosition += limit
                }
            } catch (e: NegativeReplyCodeException) {
                client.restartOffset = 0L
                throw e
            } catch (e: IOException) {
                client.restartOffset = 0L
                clientBroken = true
                closeReadStreamLocked(skipPendingCommand = true)
                throw e
            }
        }
        return destination
    }

    @Throws(IOException::class)
    override fun onWrite(position: Long, source: ByteBuffer) {
        synchronized(clientLock) {
            closeReadStreamLocked()
            try {
                client.restartOffset = position
                ByteBufferInputStream(source).use {
                    if (!client.storeFile(path, it)) {
                        client.throwNegativeReplyCodeException()
                    }
                }
                invalidateCache()
            } catch (e: NegativeReplyCodeException) {
                throw e
            } catch (e: IOException) {
                clientBroken = true
                throw e
            } finally {
                client.restartOffset = 0L
            }
        }
    }

    @Throws(IOException::class)
    override fun onAppend(source: ByteBuffer) {
        synchronized(clientLock) {
            closeReadStreamLocked()
            try {
                client.restartOffset = 0L
                ByteBufferInputStream(source).use {
                    if (!client.appendFile(path, it)) {
                        client.throwNegativeReplyCodeException()
                    }
                }
                invalidateCache()
            } catch (e: NegativeReplyCodeException) {
                throw e
            } catch (e: IOException) {
                clientBroken = true
                throw e
            }
        }
    }

    @Throws(IOException::class)
    override fun onTruncate(size: Long) {
        synchronized(clientLock) {
            closeReadStreamLocked()
            try {
                client.restartOffset = size
                InputStream::class.nullInputStream().use {
                    if (!client.storeFile(path, it)) {
                        client.throwNegativeReplyCodeException()
                    }
                }
                invalidateCache()
            } catch (e: NegativeReplyCodeException) {
                throw e
            } catch (e: IOException) {
                clientBroken = true
                throw e
            } finally {
                client.restartOffset = 0L
            }
        }
    }

    @Throws(IOException::class)
    override fun onSize(): Long {
        val sizeString = synchronized(clientLock) {
            closeReadStreamLocked()
            try {
                client.getSize(path) ?: client.throwNegativeReplyCodeException()
            } catch (e: NegativeReplyCodeException) {
                throw e
            } catch (e: IOException) {
                clientBroken = true
                throw e
            }
        }
        return sizeString.toLongOrNull() ?: throw IOException("Invalid size $sizeString")
    }

    @Throws(IOException::class)
    override fun onClose() {
        synchronized(clientLock) {
            closeReadStreamLocked()
            releaseClient(client, clientBroken)
        }
    }

    companion object {
        private const val MAX_SEQUENTIAL_SKIP_BYTES = 64 * 1024L
    }
}
