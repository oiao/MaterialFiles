/*
 * Copyright (c) 2026 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.smb.client

import com.hierynomus.mserref.NtStatus
import com.hierynomus.mssmb2.SMBApiException
import com.hierynomus.mssmb2.messages.SMB2ReadResponse
import com.hierynomus.smbj.common.SMBRuntimeException
import com.hierynomus.smbj.share.File
import com.hierynomus.smbj.share.FileAccessor
import com.hierynomus.smbj.share.ShareAccessor
import me.zhanghai.android.files.provider.common.TrackedUploadOutputStream
import me.zhanghai.android.files.util.closeSafe
import me.zhanghai.android.files.util.findCauseByClass
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.util.ArrayDeque
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean

private const val MIN_CHUNK_SIZE = 64 * 1024
private const val MAX_CHUNK_SIZE = 1024 * 1024
private const val TARGET_PIPELINE_BYTES = 4 * 1024 * 1024
private const val MIN_IN_FLIGHT = 4
private const val MAX_IN_FLIGHT = 16
private const val DEFAULT_IO_TIMEOUT_MILLIS = 30_000L

internal class SmbPipelinedInputStream(
    private val file: File,
    initialOffset: Long = 0L,
    private val closeFileOnClose: Boolean = true,
    private val onError: ((Throwable) -> Unit)? = null
) : InputStream() {
    private var effectiveChunkSize = ShareAccessor.getReadBufferSize(file.diskShare)
        .coerceIn(MIN_CHUNK_SIZE, MAX_CHUNK_SIZE)
    private val maxInFlight = (TARGET_PIPELINE_BYTES / effectiveChunkSize)
        .coerceIn(MIN_IN_FLIGHT, MAX_IN_FLIGHT)
    private val readTimeoutMillis = ShareAccessor.getReadTimeout(file.diskShare)
        .takeIf { it > 0L } ?: DEFAULT_IO_TIMEOUT_MILLIS

    private val pending = ArrayDeque<PendingRead>(maxInFlight)
    private var nextReadOffset = initialOffset
    private var eofReached = false

    private var currentData: ByteArray? = null
    private var currentOffset = 0
    private var currentEnd = 0

    private val closed = AtomicBoolean(false)

    private class PendingRead(
        val offset: Long,
        val requestedLength: Int,
        val future: Future<SMB2ReadResponse>
    )

    @Throws(IOException::class)
    override fun read(): Int {
        val singleByte = ByteArray(1)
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
        if (closed.get()) {
            throw IOException("Stream is closed")
        }
        if (currentOffset >= currentEnd) {
            if (!readNextChunk()) {
                return -1
            }
        }
        val data = currentData ?: return -1
        val available = currentEnd - currentOffset
        val count = len.coerceAtMost(available)
        System.arraycopy(data, currentOffset, b, off, count)
        currentOffset += count
        return count
    }

    @Throws(IOException::class)
    override fun skip(n: Long): Long {
        if (n <= 0L) {
            return 0L
        }
        if (closed.get()) {
            throw IOException("Stream is closed")
        }
        val buffered = (currentEnd - currentOffset).toLong()
        if (n <= buffered) {
            currentOffset += n.toInt()
            return n
        }
        val consumedFromBuffer = buffered
        currentData = null
        currentOffset = 0
        currentEnd = 0
        val currentStreamOffset = if (pending.isNotEmpty()) {
            pending.first.offset
        } else {
            nextReadOffset
        }
        // Discard speculative read futures without sending SMB2_CANCEL (unreliable on some servers).
        pending.clear()
        eofReached = false
        val remaining = n - consumedFromBuffer
        nextReadOffset = currentStreamOffset + remaining
        return n
    }

    @Throws(IOException::class)
    private fun readNextChunk(): Boolean {
        while (true) {
            if (Thread.interrupted()) {
                close()
                throw InterruptedIOException()
            }
            if (pending.isEmpty() && eofReached) {
                return false
            }
            fillPipeline()
            if (pending.isEmpty()) {
                return false
            }
            val request = pending.removeFirst()
            val response = try {
                request.future.get(readTimeoutMillis, TimeUnit.MILLISECONDS)
            } catch (e: TimeoutException) {
                val ioException = IOException("SMB read timed out", e)
                onError?.invoke(ioException)
                throw ioException
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                close()
                throw InterruptedIOException().apply { initCause(e) }
            } catch (e: ExecutionException) {
                val cause = e.cause ?: e
                onError?.invoke(cause)
                throw cause.toReadIOException()
            } catch (e: SMBRuntimeException) {
                onError?.invoke(e)
                throw e.toReadIOException()
            }

            when (response.header.statusCode) {
                NtStatus.STATUS_END_OF_FILE.value -> {
                    eofReached = true
                    pending.clear()
                    return false
                }
                NtStatus.STATUS_SUCCESS.value -> {}
                else -> {
                    val apiException = SMBApiException(response.header, "SMB read failed")
                    onError?.invoke(apiException)
                    throw IOException(apiException)
                }
            }

            val data = response.data
            if (data == null || data.isEmpty()) {
                eofReached = true
                pending.clear()
                return false
            }

            val length = data.size.coerceAtMost(request.requestedLength)
            if (length < request.requestedLength) {
                // Short read (e.g. dynamic credit scaling or approaching EOF): discard queued reads
                // issued at stale offsets and continue cleanly from the actual next offset.
                pending.clear()
                nextReadOffset = request.offset + length
                effectiveChunkSize = length.coerceAtLeast(MIN_CHUNK_SIZE)
            } else if (!eofReached) {
                fillPipeline()
            }

            currentData = data
            currentOffset = 0
            currentEnd = length
            return true
        }
    }

    @Throws(IOException::class)
    private fun fillPipeline() {
        while (!eofReached && pending.size < maxInFlight) {
            val offset = nextReadOffset
            val size = effectiveChunkSize
            val future = try {
                FileAccessor.readAsync(file, offset, size)
            } catch (e: SMBRuntimeException) {
                onError?.invoke(e)
                throw e.toReadIOException()
            }
            pending.addLast(PendingRead(offset, size, future))
            nextReadOffset = offset + size
        }
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) {
            return
        }
        pending.clear()
        currentData = null
        currentOffset = 0
        currentEnd = 0
        if (closeFileOnClose) {
            file.closeSafe()
        }
    }
}

internal class SmbPipelinedOutputStream(
    private val file: File,
    initialOffset: Long = 0L,
    private val closeFileOnClose: Boolean = true,
    private val onError: ((Throwable) -> Unit)? = null
) : OutputStream(), TrackedUploadOutputStream {
    private val writeChunkSize = ShareAccessor.getWriteBufferSize(file.diskShare)
        .coerceIn(MIN_CHUNK_SIZE, MAX_CHUNK_SIZE)
    private val maxInFlight = (TARGET_PIPELINE_BYTES / writeChunkSize)
        .coerceIn(MIN_IN_FLIGHT, MAX_IN_FLIGHT)
    private val writeTimeoutMillis = ShareAccessor.getWriteTimeout(file.diskShare)
        .takeIf { it > 0L } ?: DEFAULT_IO_TIMEOUT_MILLIS

    private val stagingBuffer = ByteArray(writeChunkSize)
    private var stagingLength = 0
    private var nextWriteOffset = initialOffset

    @Volatile
    override var verifiedContiguousOffset: Long = initialOffset
        private set

    @Volatile
    override var hasUncertainWrites: Boolean = false
        private set

    private val pending = ArrayDeque<PendingWrite>(maxInFlight)
    private val aborted = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)

    private class PendingWrite(
        val fileOffset: Long,
        val expectedBytes: Long,
        val future: Future<Long>
    )

    @Throws(IOException::class)
    override fun write(b: Int) {
        if (closed.get() || aborted.get()) {
            throw IOException("Stream is closed")
        }
        stagingBuffer[stagingLength++] = b.toByte()
        if (stagingLength == writeChunkSize) {
            flushStagingBuffer()
        }
    }

    @Throws(IOException::class)
    override fun write(b: ByteArray, off: Int, len: Int) {
        if (off < 0 || len < 0 || len > b.size - off) {
            throw IndexOutOfBoundsException()
        }
        if (len == 0) {
            return
        }
        if (closed.get() || aborted.get()) {
            throw IOException("Stream is closed")
        }
        var remaining = len
        var srcOffset = off
        while (remaining > 0) {
            if (stagingLength == 0 && remaining >= writeChunkSize) {
                submitWrite(b, srcOffset, writeChunkSize)
                srcOffset += writeChunkSize
                remaining -= writeChunkSize
            } else {
                val space = writeChunkSize - stagingLength
                val toCopy = remaining.coerceAtMost(space)
                System.arraycopy(b, srcOffset, stagingBuffer, stagingLength, toCopy)
                stagingLength += toCopy
                srcOffset += toCopy
                remaining -= toCopy
                if (stagingLength == writeChunkSize) {
                    flushStagingBuffer()
                }
            }
        }
    }

    @Throws(IOException::class)
    override fun flush() {
        if (closed.get() || aborted.get()) {
            throw IOException("Stream is closed")
        }
        if (stagingLength > 0) {
            flushStagingBuffer()
        }
        drainPending()
    }

    override fun abort() {
        if (pending.isNotEmpty()) {
            hasUncertainWrites = true
        }
        aborted.set(true)
        pending.clear()
        stagingLength = 0
        if (closeFileOnClose && closed.compareAndSet(false, true)) {
            file.closeSafe()
        }
    }

    @Throws(IOException::class)
    override fun close() {
        if (!closed.compareAndSet(false, true)) {
            return
        }
        var failure: IOException? = null
        if (!aborted.get()) {
            try {
                if (stagingLength > 0) {
                    flushStagingBuffer()
                }
                drainPending()
            } catch (e: IOException) {
                failure = e
            }
        } else {
            pending.clear()
            stagingLength = 0
        }
        if (closeFileOnClose) {
            try {
                file.close()
            } catch (e: SMBRuntimeException) {
                if (!aborted.get()) {
                    val closeIo = e.toWriteIOException()
                    if (failure == null) {
                        failure = closeIo
                    } else {
                        failure.addSuppressed(closeIo)
                    }
                }
            }
        }
        failure?.let { throw it }
    }

    @Throws(IOException::class)
    private fun flushStagingBuffer() {
        val length = stagingLength
        if (length == 0) {
            return
        }
        stagingLength = 0
        submitWrite(stagingBuffer, 0, length)
    }

    @Throws(IOException::class)
    private fun submitWrite(buffer: ByteArray, offset: Int, length: Int) {
        if (Thread.interrupted()) {
            aborted.set(true)
            throw InterruptedIOException()
        }
        while (pending.size >= maxInFlight) {
            awaitOldestWrite()
        }
        val fileOffset = nextWriteOffset
        // DirectTcpTransport.write() serializes the SMB2_WRITE payload synchronously onto the
        // socket before returning the Future, so the caller buffer may be reused immediately.
        val future = try {
            file.writeAsync(buffer, fileOffset, offset, length)
        } catch (e: SMBRuntimeException) {
            hasUncertainWrites = true
            onError?.invoke(e)
            throw e.toWriteIOException()
        }
        nextWriteOffset = fileOffset + length
        pending.addLast(PendingWrite(fileOffset, length.toLong(), future))
    }

    @Throws(IOException::class)
    private fun drainPending() {
        while (pending.isNotEmpty()) {
            awaitOldestWrite()
        }
    }

    @Throws(IOException::class)
    private fun awaitOldestWrite() {
        if (Thread.interrupted()) {
            hasUncertainWrites = true
            aborted.set(true)
            throw InterruptedIOException()
        }
        val request = pending.removeFirst()
        val bytesWritten = try {
            request.future.get(writeTimeoutMillis, TimeUnit.MILLISECONDS)
        } catch (e: TimeoutException) {
            hasUncertainWrites = true
            val ioException = IOException("SMB write timed out", e)
            onError?.invoke(ioException)
            throw ioException
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            hasUncertainWrites = true
            aborted.set(true)
            throw InterruptedIOException().apply { initCause(e) }
        } catch (e: ExecutionException) {
            hasUncertainWrites = true
            val cause = e.cause ?: e
            onError?.invoke(cause)
            throw cause.toWriteIOException()
        } catch (e: SMBRuntimeException) {
            hasUncertainWrites = true
            onError?.invoke(e)
            throw e.toWriteIOException()
        }
        if (bytesWritten != request.expectedBytes) {
            hasUncertainWrites = true
            throw IOException(
                "Short SMB write: wrote $bytesWritten bytes, expected ${request.expectedBytes}"
            )
        }
        verifiedContiguousOffset = request.fileOffset + bytesWritten
    }
}

private fun Throwable.toReadIOException(): IOException =
    when {
        this is InterruptedIOException -> this
        this is IOException -> this
        findCauseByClass<InterruptedException>() != null ->
            InterruptedIOException().apply { initCause(this@toReadIOException) }
        else -> IOException(this)
    }

private fun Throwable.toWriteIOException(): IOException =
    when {
        this is InterruptedIOException -> this
        this is IOException -> this
        findCauseByClass<InterruptedException>() != null ->
            InterruptedIOException().apply { initCause(this@toWriteIOException) }
        else -> IOException(this)
    }
