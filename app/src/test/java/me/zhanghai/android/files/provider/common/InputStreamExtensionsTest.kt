package me.zhanghai.android.files.provider.common

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.util.concurrent.atomic.AtomicBoolean

class InputStreamExtensionsTest {
    @Test
    fun copyToPipelinedCopiesMultiMegabytePayloadAndReportsExactProgress() {
        val payloadSize = 2 * 1024 * 1024 + 13_337
        val payload = ByteArray(payloadSize) { index -> (index * 31 + 7).toByte() }
        val output = ByteArrayOutputStream(payloadSize)
        var reportedBytes = 0L

        val copied = ByteArrayInputStream(payload).copyTo(output, intervalMillis = 0L) { delta ->
            reportedBytes += delta
        }

        assertArrayEquals(payload, output.toByteArray())
        assertEquals(payloadSize.toLong(), copied)
        assertEquals(payloadSize.toLong(), reportedBytes)
    }

    @Test
    fun copyToHandlesEmptyAndSingleChunkStreams() {
        val emptyOut = ByteArrayOutputStream()
        var emptyReported = -1L
        val emptyCopied = ByteArrayInputStream(ByteArray(0)).copyTo(emptyOut, 100L) {
            emptyReported = it
        }
        assertEquals(0L, emptyCopied)
        assertEquals(0, emptyOut.size())
        assertEquals(0L, emptyReported)

        val small = ByteArray(1024) { it.toByte() }
        val smallOut = ByteArrayOutputStream()
        var smallReported = 0L
        val smallCopied = ByteArrayInputStream(small).copyTo(smallOut, 100L) {
            smallReported += it
        }
        assertEquals(small.size.toLong(), smallCopied)
        assertArrayEquals(small, smallOut.toByteArray())
        assertEquals(small.size.toLong(), smallReported)

        val medium = ByteArray(100 * 1024) { (it * 13).toByte() }
        val mediumOut = ByteArrayOutputStream()
        val mediumCopied = ByteArrayInputStream(medium).copyTo(mediumOut, 100L, null)
        assertEquals(medium.size.toLong(), mediumCopied)
        assertArrayEquals(medium, mediumOut.toByteArray())
    }

    @Test
    fun copyToReadsSynchronousReadInputStreamOnCallerThread() {
        val callerThread = Thread.currentThread()
        val payload = ByteArray(1536 * 1024) { (it * 17).toByte() }
        val readOnDifferentThread = AtomicBoolean(false)
        val syncStream = object : ByteArrayInputStream(payload), SynchronousReadInputStream {
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (Thread.currentThread() !== callerThread) {
                    readOnDifferentThread.set(true)
                }
                return super.read(b, off, len)
            }
        }
        val output = ByteArrayOutputStream(payload.size)
        val copied = syncStream.copyTo(output, 100L, null)
        assertEquals(payload.size.toLong(), copied)
        assertArrayEquals(payload, output.toByteArray())
        assertFalse(readOnDifferentThread.get())
    }

    @Test
    fun copyToPreservesSynchronousReadThroughDelegateWrappers() {
        val callerThread = Thread.currentThread()
        val payload = ByteArray(1536 * 1024) { (it * 23).toByte() }
        val readOnDifferentThread = AtomicBoolean(false)
        val syncStream = object : ByteArrayInputStream(payload), SynchronousReadInputStream {
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (Thread.currentThread() !== callerThread) {
                    readOnDifferentThread.set(true)
                }
                return super.read(b, off, len)
            }
        }
        // Mirror Path.newInputStream() wrapping an ArchiveExceptionInputStream in DelegateInputStream.
        val wrapped = object : DelegateInputStream(object : DelegateInputStream(syncStream) {}) {}
        val output = ByteArrayOutputStream(payload.size)
        val copied = wrapped.copyTo(output, 100L, null)
        assertEquals(payload.size.toLong(), copied)
        assertArrayEquals(payload, output.toByteArray())
        assertFalse(readOnDifferentThread.get())
    }

    @Test
    fun copyToKeepsMediumPayloadsSingleThreadedAndExact() {
        val callerThread = Thread.currentThread()
        for (size in intArrayOf(17 * 1024, 32 * 1024, 64 * 1024, 100 * 1024, 512 * 1024)) {
            val payload = ByteArray(size) { (it * 19 + 3).toByte() }
            val readOnDifferentThread = AtomicBoolean(false)
            val stream = object : ByteArrayInputStream(payload) {
                override fun read(b: ByteArray, off: Int, len: Int): Int {
                    if (Thread.currentThread() !== callerThread) {
                        readOnDifferentThread.set(true)
                    }
                    return super.read(b, off, len)
                }
            }
            val output = ByteArrayOutputStream(size)
            val copied = stream.copyTo(output, 100L, null)
            assertEquals(size.toLong(), copied)
            assertArrayEquals(payload, output.toByteArray())
            assertFalse("Payload $size should not spawn background reader", readOnDifferentThread.get())
        }
    }

    @Test
    fun copyToWaitsForBackgroundReaderExitOnWriterFailure() {
        val readerInProgress = AtomicBoolean(false)
        val source = object : InputStream() {
            private var emitted = 0

            override fun read(): Int = throw UnsupportedOperationException()

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                readerInProgress.set(true)
                try {
                    if (emitted >= 4 * 1024 * 1024) {
                        return -1
                    }
                    val count = minOf(len, 64 * 1024)
                    emitted += count
                    return count
                } finally {
                    readerInProgress.set(false)
                }
            }
        }
        val failingOutput = object : OutputStream() {
            private var written = 0

            override fun write(b: Int) {
                written += 1
            }

            override fun write(b: ByteArray, off: Int, len: Int) {
                written += len
                if (written >= 512 * 1024) {
                    throw IOException("Simulated sink failure")
                }
            }
        }

        val exception = assertThrows(IOException::class.java) {
            source.copyTo(failingOutput, 100L, null)
        }
        assertEquals("Simulated sink failure", exception.message)
        assertFalse(readerInProgress.get())
    }

    @Test
    fun copyToPropagatesReaderIoExceptionWithoutHanging() {
        val failingStream = object : InputStream() {
            private var emitted = 0

            override fun read(): Int = throw UnsupportedOperationException()

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (emitted >= 1024 * 1024 + 1) {
                    throw IOException("Simulated source read failure")
                }
                val count = minOf(len, 256 * 1024)
                emitted += count
                return count
            }
        }

        val exception = assertThrows(IOException::class.java) {
            failingStream.copyTo(ByteArrayOutputStream(), 100L, null)
        }
        assertEquals("Simulated source read failure", exception.message)
    }

    @Test
    fun copyToThrowsInterruptedIoExceptionWhenThreadInterrupted() {
        val payload = ByteArray(600 * 1024)
        Thread.currentThread().interrupt()
        try {
            assertThrows(InterruptedIOException::class.java) {
                ByteArrayInputStream(payload).copyTo(ByteArrayOutputStream(), 100L, null)
            }
        } finally {
            Thread.interrupted()
        }
    }

    @Test
    fun skipFullyFallsBackToReadWhenSkipReturnsZeroAndFailsOnEof() {
        val data = ByteArray(10_000) { it.toByte() }
        val zeroSkipStream = object : InputStream() {
            private var index = 0

            override fun skip(n: Long): Long = 0L

            override fun read(): Int =
                if (index < data.size) data[index++].toInt() and 0xFF else -1

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (index >= data.size) {
                    return -1
                }
                val count = minOf(len, data.size - index, 128)
                System.arraycopy(data, index, b, off, count)
                index += count
                return count
            }
        }

        zeroSkipStream.skipFully(4_321L)
        assertEquals(data[4_321].toInt() and 0xFF, zeroSkipStream.read())

        assertThrows(IOException::class.java) {
            ByteArrayInputStream(ByteArray(10)).skipFully(11L)
        }
    }
}
