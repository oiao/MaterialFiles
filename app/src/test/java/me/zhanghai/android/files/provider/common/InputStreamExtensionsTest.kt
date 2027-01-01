package me.zhanghai.android.files.provider.common

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException

class InputStreamExtensionsTest {
    @Test
    fun copyToPipelinedCopiesMultiMegabytePayloadAndReportsExactProgress() {
        val payloadSize = 2 * 1024 * 1024 + 13_337
        val payload = ByteArray(payloadSize) { index -> (index * 31 + 7).toByte() }
        val output = ByteArrayOutputStream(payloadSize)
        var reportedBytes = 0L

        ByteArrayInputStream(payload).copyTo(output, intervalMillis = 0L) { delta ->
            reportedBytes += delta
        }

        assertArrayEquals(payload, output.toByteArray())
        assertEquals(payloadSize.toLong(), reportedBytes)
    }

    @Test
    fun copyToHandlesEmptyAndSingleChunkStreams() {
        val emptyOut = ByteArrayOutputStream()
        var emptyReported = -1L
        ByteArrayInputStream(ByteArray(0)).copyTo(emptyOut, 100L) { emptyReported = it }
        assertEquals(0, emptyOut.size())
        assertEquals(0L, emptyReported)

        val small = ByteArray(1024) { it.toByte() }
        val smallOut = ByteArrayOutputStream()
        var smallReported = 0L
        ByteArrayInputStream(small).copyTo(smallOut, 100L) { smallReported += it }
        assertArrayEquals(small, smallOut.toByteArray())
        assertEquals(small.size.toLong(), smallReported)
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
