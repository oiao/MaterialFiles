/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

private class BufferChunk(val bytes: ByteArray, val size: Int)

private val EOF_CHUNK = BufferChunk(ByteArray(0), -1)

private val copyReaderExecutor = ThreadPoolExecutor(
    0,
    16,
    30L,
    TimeUnit.SECONDS,
    SynchronousQueue(),
    object : ThreadFactory {
        private val threadId = AtomicInteger()

        override fun newThread(r: Runnable): Thread =
            Thread(r, "CopyStreamReader-${threadId.getAndIncrement()}").apply {
                isDaemon = true
            }
    }
)

// Can handle ProgressCopyOption.
@Throws(IOException::class)
fun InputStream.copyTo(
    outputStream: OutputStream,
    intervalMillis: Long,
    listener: ((Long) -> Unit)?
): Long {
    val firstBuffer = ByteArray(BUFFER_SIZE)
    var lastProgressMillis = System.currentTimeMillis()
    var copiedSize = 0L
    var totalCopiedSize = 0L

    fun recordWritten(size: Int) {
        val delta = size.toLong()
        copiedSize += delta
        totalCopiedSize += delta
        throwIfInterrupted()
        val currentTimeMillis = System.currentTimeMillis()
        if (listener != null && currentTimeMillis >= lastProgressMillis + intervalMillis) {
            listener(copiedSize)
            lastProgressMillis = currentTimeMillis
            copiedSize = 0
        }
    }

    val firstRead = read(firstBuffer)
    if (firstRead == -1) {
        listener?.invoke(0)
        return 0L
    }
    outputStream.write(firstBuffer, 0, firstRead)
    recordWritten(firstRead)

    val secondRead = read(firstBuffer)
    if (secondRead == -1) {
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }

    // Stream has multiple chunks: overlap subsequent source reads with destination writes.
    val emptyQueue = ArrayBlockingQueue<ByteArray>(2)
    val filledQueue = ArrayBlockingQueue<BufferChunk>(2)
    emptyQueue.put(ByteArray(BUFFER_SIZE))
    val cancelled = AtomicBoolean(false)
    val readError = AtomicReference<Throwable?>(null)

    val readerFuture = try {
        copyReaderExecutor.submit {
            try {
                while (!cancelled.get() && !Thread.currentThread().isInterrupted) {
                    val buf = emptyQueue.take()
                    val size = read(buf)
                    if (size == -1) {
                        if (!cancelled.get()) {
                            filledQueue.put(EOF_CHUNK)
                        }
                        return@submit
                    }
                    if (cancelled.get()) {
                        return@submit
                    }
                    filledQueue.put(BufferChunk(buf, size))
                }
            } catch (e: InterruptedException) {
                if (!cancelled.get()) {
                    readError.compareAndSet(null, InterruptedIOException().apply { initCause(e) })
                    filledQueue.offer(EOF_CHUNK)
                }
            } catch (t: Throwable) {
                if (!cancelled.get()) {
                    readError.compareAndSet(null, t)
                    if (!filledQueue.offer(EOF_CHUNK)) {
                        filledQueue.clear()
                        filledQueue.offer(EOF_CHUNK)
                    }
                }
            }
        }
    } catch (e: RejectedExecutionException) {
        null
    }

    if (readerFuture == null) {
        // Fallback to synchronous loop if reader pool is saturated.
        outputStream.write(firstBuffer, 0, secondRead)
        recordWritten(secondRead)
        while (true) {
            val readSize = read(firstBuffer)
            if (readSize == -1) {
                break
            }
            outputStream.write(firstBuffer, 0, readSize)
            recordWritten(readSize)
        }
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }

    var eofReached = false
    try {
        outputStream.write(firstBuffer, 0, secondRead)
        recordWritten(secondRead)
        emptyQueue.put(firstBuffer)

        while (true) {
            val chunk = try {
                filledQueue.take()
            } catch (e: InterruptedException) {
                throw InterruptedIOException().apply { initCause(e) }
            }
            if (chunk === EOF_CHUNK) {
                eofReached = true
                break
            }
            outputStream.write(chunk.bytes, 0, chunk.size)
            recordWritten(chunk.size)
            emptyQueue.put(chunk.bytes)
        }
        val error = readError.get()
        if (error != null) {
            when (error) {
                is IOException -> throw error
                is Error -> throw error
                else -> throw IOException(error)
            }
        }
        listener?.invoke(copiedSize)
        return totalCopiedSize
    } finally {
        cancelled.set(true)
        filledQueue.clear()
        if (!eofReached) {
            readerFuture.cancel(true)
            // Offer a spare buffer in case the reader was waiting on emptyQueue before seeing cancel.
            emptyQueue.offer(ByteArray(0))
            try {
                readerFuture.get(50, TimeUnit.MILLISECONDS)
            } catch (ignored: Exception) {
                // Caller's InputStream.close() will unblock any non-interruptible native read.
            }
        } else {
            try {
                readerFuture.get()
            } catch (ignored: Exception) {
            }
        }
    }
}

private const val BUFFER_SIZE = 512 * 1024

@Throws(IOException::class)
fun InputStream.skipFully(count: Long) {
    var remaining = count
    var skipBuffer: ByteArray? = null
    while (remaining > 0L) {
        val skipped = skip(remaining)
        if (skipped > 0L) {
            remaining -= skipped
            continue
        }
        val buffer = skipBuffer ?: ByteArray(minOf(remaining, 64L * 1024L).toInt()).also {
            skipBuffer = it
        }
        val readSize = read(buffer, 0, minOf(remaining, buffer.size.toLong()).toInt())
        if (readSize == -1) {
            throw IOException("Unexpected end of stream while skipping $count bytes")
        }
        remaining -= readSize.toLong()
    }
}

@Throws(IOException::class)
fun InputStream.readFully(buffer: ByteArray, offset: Int, length: Int): Int {
    var totalReadSize = 0
    while (totalReadSize < length) {
        val readSize = read(buffer, offset + totalReadSize, length - totalReadSize)
        if (readSize == -1) {
            break
        }
        totalReadSize += readSize
    }
    return totalReadSize
}

@Throws(InterruptedIOException::class)
private fun throwIfInterrupted() {
    if (Thread.interrupted()) {
        throw InterruptedIOException()
    }
}
