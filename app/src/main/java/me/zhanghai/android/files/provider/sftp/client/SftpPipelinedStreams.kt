/*
 * Copyright (c) 2025 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.sftp.client

import me.zhanghai.android.files.provider.common.LocalWatchService
import me.zhanghai.android.files.provider.common.TrackedUploadOutputStream
import me.zhanghai.android.files.util.closeSafe
import me.zhanghai.android.files.util.findCauseByClass
import net.schmizz.concurrent.Promise
import net.schmizz.sshj.sftp.PacketType
import net.schmizz.sshj.sftp.RemoteFile
import net.schmizz.sshj.sftp.RemoteFileAccessor
import net.schmizz.sshj.sftp.Response
import net.schmizz.sshj.sftp.SFTPClient
import net.schmizz.sshj.sftp.SFTPException
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.util.ArrayDeque
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java8.nio.file.Path as Java8Path

internal class SftpPipelinedInputStream(
    private val file: RemoteFile,
    private val ownedSftpClient: SFTPClient?,
    maxReadLength: Int,
    private val knownFileSize: Long?,
    private val onTransportError: (IOException) -> Unit
) : InputStream() {
    private class PendingRead(
        val offset: Long,
        val requestedLength: Int,
        val promise: Promise<Response, SFTPException>
    )

    private val engine = RemoteFileAccessor.getRequester(file)
    private var chunkSize = maxReadLength.coerceAtLeast(MIN_CHUNK_SIZE)
    private val inFlight = ArrayDeque<PendingRead>(MAX_IN_FLIGHT_REQUESTS)

    private var readOffset = 0L
    private var nextRequestOffset = 0L
    private var eof = false
    private var closed = false

    private var pendingBuffer: ByteArray? = null
    private var pendingOffset = 0
    private var pendingLength = 0

    private val singleByte = ByteArray(1)

    @Throws(IOException::class)
    override fun read(): Int {
        val count = read(singleByte, 0, 1)
        return if (count == -1) -1 else singleByte[0].toInt() and 0xFF
    }

    @Throws(IOException::class)
    override fun read(b: ByteArray, off: Int, len: Int): Int {
        if (off < 0 || len < 0 || len > b.size - off) {
            throw IndexOutOfBoundsException()
        }
        if (len == 0) {
            return 0
        }
        if (closed) {
            throw IOException("Stream closed")
        }
        while (pendingLength == 0) {
            if (eof) {
                return -1
            }
            if (Thread.interrupted()) {
                throw InterruptedIOException()
            }
            refillPipeline()
            if (inFlight.isEmpty()) {
                eof = true
                return -1
            }
            receiveNextChunk()
        }
        val toCopy = len.coerceAtMost(pendingLength)
        System.arraycopy(pendingBuffer!!, pendingOffset, b, off, toCopy)
        pendingOffset += toCopy
        pendingLength -= toCopy
        if (pendingLength == 0) {
            pendingBuffer = null
        }
        return toCopy
    }

    @Throws(IOException::class)
    private fun refillPipeline() {
        while (inFlight.size < MAX_IN_FLIGHT_REQUESTS) {
            val fileSize = knownFileSize
            if (fileSize != null && nextRequestOffset >= fileSize) {
                break
            }
            val reqLen = if (fileSize != null) {
                minOf(chunkSize.toLong(), fileSize - nextRequestOffset).toInt()
            } else {
                chunkSize
            }
            if (reqLen <= 0) {
                break
            }
            val promise = try {
                RemoteFileAccessor.asyncRead(file, nextRequestOffset, reqLen)
            } catch (e: IOException) {
                handleIoException(e)
            }
            inFlight.addLast(PendingRead(nextRequestOffset, reqLen, promise))
            nextRequestOffset += reqLen
        }
    }

    @Throws(IOException::class)
    private fun receiveNextChunk() {
        val pending = inFlight.removeFirst()
        val response = try {
            pending.promise.retrieve(engine.timeoutMs.toLong(), TimeUnit.MILLISECONDS)
        } catch (e: IOException) {
            handleIoException(e)
        }
        when (response.type) {
            PacketType.DATA -> {
                val recvLen = response.readUInt32AsInt()
                if (recvLen == 0) {
                    eof = true
                    inFlight.clear()
                    return
                }
                readOffset += recvLen
                pendingBuffer = response.array()
                pendingOffset = response.rpos()
                pendingLength = recvLen
                if (recvLen < pending.requestedLength) {
                    // Server returned fewer bytes than requested (e.g., server read size cap or
                    // EOF). Discard queued requests at misaligned offsets and resume cleanly from
                    // readOffset using the server's preferred chunk size.
                    val fileSize = knownFileSize
                    if (fileSize == null || readOffset < fileSize) {
                        chunkSize = recvLen.coerceAtLeast(MIN_CHUNK_SIZE)
                    }
                    inFlight.clear()
                    nextRequestOffset = readOffset
                }
            }
            PacketType.STATUS -> {
                try {
                    response.ensureStatusIs(Response.StatusCode.EOF)
                } catch (e: IOException) {
                    handleIoException(e)
                }
                eof = true
                inFlight.clear()
            }
            else -> throw SFTPException("Unexpected packet type ${response.type}")
        }
    }

    private fun handleIoException(e: IOException): Nothing {
        if (e.findCauseByClass<InterruptedException>() != null) {
            throw InterruptedIOException().apply { initCause(e) }
        }
        if (e.findCauseByClass<TimeoutException>() != null) {
            onTransportError(e)
            throw IOException("SFTP read timed out", e)
        }
        if (e !is SFTPException) {
            onTransportError(e)
        }
        throw e
    }

    override fun close() {
        if (closed) {
            return
        }
        closed = true
        val hadPendingInFlight = !eof && inFlight.isNotEmpty()
        inFlight.clear()
        pendingBuffer = null
        pendingLength = 0
        if (hadPendingInFlight && ownedSftpClient != null) {
            // Closing our dedicated subsystem channel cancels in-flight DATA packets immediately
            // without blocking on draining queued responses.
            ownedSftpClient.closeSafe()
            return
        }
        try {
            file.close()
        } catch (e: SFTPException) {
            if (e.statusCode != Response.StatusCode.NO_SUCH_FILE) {
                throw e
            }
        } finally {
            ownedSftpClient?.closeSafe()
        }
    }

    companion object {
        private const val MAX_IN_FLIGHT_REQUESTS = 16
        private const val MIN_CHUNK_SIZE = 4 * 1024
    }
}

internal class SftpPipelinedOutputStream(
    private val file: RemoteFile,
    private val path: Java8Path,
    private val ownedSftpClient: SFTPClient?,
    maxWriteLength: Int,
    initialOffset: Long,
    private val onTransportError: (IOException) -> Unit
) : OutputStream(), TrackedUploadOutputStream {
    private class PendingWrite(
        val fileOffset: Long,
        val length: Long,
        val promise: Promise<Response, SFTPException>
    )

    private val engine = RemoteFileAccessor.getRequester(file)
    private val chunkSize = maxWriteLength.coerceAtLeast(MIN_CHUNK_SIZE)
    private val inFlight = ArrayDeque<PendingWrite>(MAX_IN_FLIGHT_REQUESTS)
    private val chunkBuffer = ByteArray(chunkSize)
    private var chunkBuffered = 0
    private var writeOffset = initialOffset
    private var closed = false
    @Volatile
    private var aborted = false
    @Volatile
    override var verifiedContiguousOffset: Long = initialOffset
        private set
    @Volatile
    override var hasUncertainWrites: Boolean = false
        private set
    private val singleByte = ByteArray(1)

    @Throws(IOException::class)
    override fun write(b: Int) {
        singleByte[0] = b.toByte()
        write(singleByte, 0, 1)
    }

    @Throws(IOException::class)
    override fun write(b: ByteArray, off: Int, len: Int) {
        if (off < 0 || len < 0 || len > b.size - off) {
            throw IndexOutOfBoundsException()
        }
        if (len == 0) {
            return
        }
        if (closed || aborted) {
            throw IOException("Stream closed")
        }
        var offset = off
        var remaining = len
        while (remaining > 0) {
            if (chunkBuffered == 0 && remaining >= chunkSize) {
                submitWrite(b, offset, chunkSize)
                offset += chunkSize
                remaining -= chunkSize
            } else {
                val space = chunkSize - chunkBuffered
                val toCopy = remaining.coerceAtMost(space)
                System.arraycopy(b, offset, chunkBuffer, chunkBuffered, toCopy)
                chunkBuffered += toCopy
                offset += toCopy
                remaining -= toCopy
                if (chunkBuffered == chunkSize) {
                    submitWrite(chunkBuffer, 0, chunkSize)
                    chunkBuffered = 0
                }
            }
        }
    }

    @Throws(IOException::class)
    private fun submitWrite(data: ByteArray, off: Int, len: Int) {
        if (Thread.interrupted()) {
            hasUncertainWrites = true
            throw InterruptedIOException()
        }
        while (inFlight.size >= MAX_IN_FLIGHT_REQUESTS) {
            awaitOldestWrite()
        }
        val fileOffset = writeOffset
        val promise = try {
            RemoteFileAccessor.asyncWrite(file, fileOffset, data, off, len)
        } catch (e: IOException) {
            hasUncertainWrites = true
            handleIoException(e)
        }
        inFlight.addLast(PendingWrite(fileOffset, len.toLong(), promise))
        writeOffset = fileOffset + len
    }

    @Throws(IOException::class)
    private fun awaitOldestWrite() {
        val pending = inFlight.removeFirst()
        try {
            pending.promise.retrieve(engine.timeoutMs.toLong(), TimeUnit.MILLISECONDS)
                .ensureStatusPacketIsOK()
        } catch (e: IOException) {
            hasUncertainWrites = true
            handleIoException(e)
        }
        verifiedContiguousOffset = pending.fileOffset + pending.length
    }

    @Throws(IOException::class)
    override fun flush() {
        if (closed || aborted) {
            return
        }
        if (chunkBuffered > 0) {
            submitWrite(chunkBuffer, 0, chunkBuffered)
            chunkBuffered = 0
        }
        while (inFlight.isNotEmpty()) {
            awaitOldestWrite()
        }
    }

    override fun abort() {
        if (inFlight.isNotEmpty()) {
            hasUncertainWrites = true
        }
        aborted = true
        if (closed) {
            return
        }
        closed = true
        chunkBuffered = 0
        inFlight.clear()
        // If we own a dedicated SFTPClient subsystem channel, closing it immediately cancels any
        // queued packets without waiting for round-trip ACKs.
        if (ownedSftpClient != null) {
            ownedSftpClient.closeSafe()
        } else {
            file.closeSafe()
        }
    }

    @Throws(IOException::class)
    override fun close() {
        if (closed) {
            return
        }
        var primaryError: Throwable? = null
        try {
            if (!aborted) {
                flush()
            }
        } catch (e: Throwable) {
            primaryError = e
        } finally {
            closed = true
            chunkBuffered = 0
            inFlight.clear()
            try {
                file.close()
            } catch (e: SFTPException) {
                if (e.statusCode != Response.StatusCode.NO_SUCH_FILE) {
                    if (primaryError != null) {
                        primaryError.addSuppressed(e)
                    } else {
                        primaryError = e
                    }
                }
            } catch (e: Throwable) {
                if (primaryError != null) {
                    primaryError.addSuppressed(e)
                } else {
                    primaryError = e
                }
            } finally {
                ownedSftpClient?.closeSafe()
            }
        }
        if (primaryError != null) {
            when (primaryError) {
                is IOException -> throw primaryError
                is RuntimeException -> throw primaryError
                is Error -> throw primaryError
                else -> throw IOException(primaryError)
            }
        }
        if (!aborted) {
            LocalWatchService.onEntryModified(path)
        }
    }

    private fun handleIoException(e: IOException): Nothing {
        if (e.findCauseByClass<InterruptedException>() != null) {
            throw InterruptedIOException().apply { initCause(e) }
        }
        if (e.findCauseByClass<TimeoutException>() != null) {
            onTransportError(e)
            throw IOException("SFTP write timed out", e)
        }
        if (e !is SFTPException) {
            onTransportError(e)
        }
        throw e
    }

    companion object {
        private const val MAX_IN_FLIGHT_REQUESTS = 16
        private const val MIN_CHUNK_SIZE = 4 * 1024
    }
}
