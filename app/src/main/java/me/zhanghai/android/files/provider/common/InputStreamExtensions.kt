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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Marker for [InputStream] implementations backed by non-thread-safe or non-interruptible native
 * sessions (such as libarchive) that must be read synchronously on the caller thread.
 */
internal interface SynchronousReadInputStream

internal fun InputStream.requiresSynchronousRead(): Boolean {
    var current: InputStream = this
    while (true) {
        if (current is SynchronousReadInputStream) {
            return true
        }
        if (current is DelegateInputStream) {
            current = current.delegateInputStream
        } else {
            return false
        }
    }
}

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
    val initialBuffer = ByteArray(INITIAL_BUFFER_SIZE)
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

    // Copy small payloads (<= 32 KiB) using only the 16 KiB buffer.
    while (totalCopiedSize <= LARGE_BUFFER_PROMOTE_THRESHOLD) {
        val readSize = read(initialBuffer)
        if (readSize == -1) {
            listener?.invoke(copiedSize)
            return totalCopiedSize
        }
        outputStream.write(initialBuffer, 0, readSize)
        recordWritten(readSize)
    }

    // Stream exceeds 32 KiB; promote to a 512 KiB buffer for throughput.
    val firstLargeBuffer = ByteArray(BUFFER_SIZE)
    if (requiresSynchronousRead()) {
        while (true) {
            val readSize = read(firstLargeBuffer)
            if (readSize == -1) {
                break
            }
            outputStream.write(firstLargeBuffer, 0, readSize)
            recordWritten(readSize)
        }
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }

    val firstLargeRead = read(firstLargeBuffer)
    if (firstLargeRead == -1) {
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }
    outputStream.write(firstLargeBuffer, 0, firstLargeRead)
    recordWritten(firstLargeRead)

    // Read one more chunk synchronously before allocating a second 512 KiB buffer and starting
    // the background reader so medium copies stay single-buffered.
    val secondLargeRead = read(firstLargeBuffer)
    if (secondLargeRead == -1) {
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }

    // Stream is large enough to benefit from overlapping source reads with destination writes.
    val emptyQueue = ArrayBlockingQueue<ByteArray>(2)
    val filledQueue = ArrayBlockingQueue<BufferChunk>(2)
    emptyQueue.put(ByteArray(BUFFER_SIZE))
    val cancelled = AtomicBoolean(false)
    val readError = AtomicReference<Throwable?>(null)
    val readerDone = CountDownLatch(1)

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
            } finally {
                readerDone.countDown()
            }
        }
    } catch (e: RejectedExecutionException) {
        null
    }

    if (readerFuture == null) {
        // Fallback to synchronous loop if reader pool is saturated.
        outputStream.write(firstLargeBuffer, 0, secondLargeRead)
        recordWritten(secondLargeRead)
        while (true) {
            val readSize = read(firstLargeBuffer)
            if (readSize == -1) {
                break
            }
            outputStream.write(firstLargeBuffer, 0, readSize)
            recordWritten(readSize)
        }
        listener?.invoke(copiedSize)
        return totalCopiedSize
    }

    var eofReached = false
    try {
        outputStream.write(firstLargeBuffer, 0, secondLargeRead)
        recordWritten(secondLargeRead)
        emptyQueue.put(firstLargeBuffer)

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
            awaitLatchUninterruptibly(readerDone, READER_EXIT_WAIT_MILLIS)
        } else {
            awaitLatchUninterruptibly(readerDone, Long.MAX_VALUE)
        }
    }
}

private fun awaitLatchUninterruptibly(latch: CountDownLatch, timeoutMillis: Long) {
    var interrupted = false
    try {
        if (timeoutMillis == Long.MAX_VALUE) {
            while (true) {
                try {
                    latch.await()
                    return
                } catch (e: InterruptedException) {
                    interrupted = true
                }
            }
        } else {
            val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
            while (true) {
                val remainingNanos = deadlineNanos - System.nanoTime()
                if (remainingNanos <= 0L) {
                    return
                }
                try {
                    latch.await(remainingNanos, TimeUnit.NANOSECONDS)
                    return
                } catch (e: InterruptedException) {
                    interrupted = true
                }
            }
        }
    } finally {
        if (interrupted) {
            Thread.currentThread().interrupt()
        }
    }
}

private const val INITIAL_BUFFER_SIZE = 16 * 1024
private const val LARGE_BUFFER_PROMOTE_THRESHOLD = 32L * 1024L
private const val BUFFER_SIZE = 512 * 1024
private const val READER_EXIT_WAIT_MILLIS = 500L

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
