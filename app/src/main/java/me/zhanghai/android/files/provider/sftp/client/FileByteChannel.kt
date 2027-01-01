/*
 * Copyright (c) 2021 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.sftp.client

import me.zhanghai.android.files.provider.common.AbstractFileByteChannel
import me.zhanghai.android.files.provider.common.EMPTY
import me.zhanghai.android.files.provider.common.asFuture
import me.zhanghai.android.files.provider.common.map
import me.zhanghai.android.files.util.closeSafe
import me.zhanghai.android.files.util.findCauseByClass
import net.schmizz.sshj.sftp.PacketType
import net.schmizz.sshj.sftp.RemoteFile
import net.schmizz.sshj.sftp.RemoteFileAccessor
import net.schmizz.sshj.sftp.Response
import net.schmizz.sshj.sftp.SFTPException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.AsynchronousCloseException
import java.nio.channels.ClosedByInterruptException
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeoutException

class FileByteChannel(
    private val file: RemoteFile,
    isAppend: Boolean,
    private val maxReadLength: Int = DEFAULT_CHUNK_SIZE,
    private val maxWriteLength: Int = DEFAULT_CHUNK_SIZE
) : AbstractFileByteChannel(isAppend) {
    private var writeScratch: ByteArray? = null

    override fun onReadAsync(position: Long, size: Int, timeoutMillis: Long): Future<ByteBuffer> {
        val requestSize = size.coerceAtMost(maxReadLength)
        return try {
            RemoteFileAccessor.asyncRead(file, position, requestSize)
        } catch (e: IOException) {
            throw e.maybeToSpecificException()
        }
            .asFuture()
            .map(
                { response ->
                    val dataLength: Int
                    when (response.type) {
                        PacketType.STATUS -> {
                            response.ensureStatusIs(Response.StatusCode.EOF)
                            return@map ByteBuffer::class.EMPTY
                        }
                        PacketType.DATA -> {
                            dataLength = response.readUInt32AsInt()
                        }
                        else -> throw SFTPException("Unexpected packet type ${response.type}")
                    }
                    if (dataLength == 0) {
                        return@map ByteBuffer::class.EMPTY
                    }
                    val length = dataLength.coerceAtMost(requestSize)
                    ByteBuffer.wrap(response.array(), response.rpos(), length)
                }, { e ->
                    ((e as? ExecutionException)?.cause as? IOException)?.maybeToSpecificException()
                        ?.let { ExecutionException(it) } ?: e
                }
            )
    }

    @Throws(IOException::class)
    override fun onWrite(position: Long, source: ByteBuffer) {
        var currentPosition = position
        if (source.hasArray() && !source.isReadOnly) {
            val array = source.array()
            val arrayOffset = source.arrayOffset()
            while (source.hasRemaining()) {
                val chunkSize = source.remaining().coerceAtMost(maxWriteLength)
                try {
                    file.write(currentPosition, array, arrayOffset + source.position(), chunkSize)
                } catch (e: IOException) {
                    throw e.maybeToSpecificException()
                }
                source.position(source.position() + chunkSize)
                currentPosition += chunkSize
            }
        } else {
            val scratchSize = source.remaining().coerceAtMost(maxWriteLength)
            val scratch = writeScratch?.takeIf { it.size >= scratchSize }
                ?: ByteArray(scratchSize).also { writeScratch = it }
            while (source.hasRemaining()) {
                val chunkSize = source.remaining().coerceAtMost(maxWriteLength)
                source.get(scratch, 0, chunkSize)
                try {
                    file.write(currentPosition, scratch, 0, chunkSize)
                } catch (e: IOException) {
                    throw e.maybeToSpecificException()
                }
                currentPosition += chunkSize
            }
        }
    }

    @Throws(IOException::class)
    override fun onTruncate(size: Long) {
        try {
            file.setLength(size)
        } catch (e: IOException) {
            throw e.maybeToSpecificException()
        }
    }

    @Throws(IOException::class)
    override fun onSize(): Long =
        try {
            file.length()
        } catch (e: IOException) {
            throw e.maybeToSpecificException()
        }

    private fun IOException.maybeToSpecificException(): IOException =
        when {
            this is SFTPException && statusCode == Response.StatusCode.INVALID_HANDLE -> {
                setClosed()
                AsynchronousCloseException().apply { initCause(this@maybeToSpecificException) }
            }
            findCauseByClass<InterruptedException>() != null -> {
                closeSafe()
                ClosedByInterruptException().apply { initCause(this@maybeToSpecificException) }
            }
            findCauseByClass<TimeoutException>() != null ->
                IOException("SFTP operation timed out", this)
            else -> this
        }

    @Throws(IOException::class)
    override fun onClose() {
        try {
            file.close()
        } catch (e: SFTPException) {
            // NO_SUCH_FILE is returned when canceling an in-progress copy to SFTP server.
            if (e.statusCode != Response.StatusCode.NO_SUCH_FILE) {
                throw e
            }
        }
    }

    companion object {
        const val DEFAULT_CHUNK_SIZE = 32 * 1024
    }
}
