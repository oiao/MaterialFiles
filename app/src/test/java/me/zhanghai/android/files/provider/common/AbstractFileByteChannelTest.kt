package me.zhanghai.android.files.provider.common

import kotlinx.coroutines.CompletableDeferred
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class AbstractFileByteChannelTest {
    private class InMemoryFileByteChannel(
        initialData: ByteArray = ByteArray(0),
        isAppend: Boolean = false
    ) : AbstractFileByteChannel(isAppend) {
        private var data = initialData.copyOf()

        override fun onRead(position: Long, size: Int): ByteBuffer {
            val start = position.toInt().coerceAtMost(data.size)
            val end = (start + size).coerceAtMost(data.size)
            return ByteBuffer.wrap(data.copyOfRange(start, end))
        }

        override fun onWrite(position: Long, source: ByteBuffer) {
            val start = position.toInt()
            val length = source.remaining()
            if (start + length > data.size) {
                data = data.copyOf(start + length)
            }
            source.get(data, start, length)
        }

        override fun onTruncate(size: Long) {
            val newSize = size.toInt()
            if (newSize < data.size) {
                data = data.copyOf(newSize)
            }
        }

        override fun onSize(): Long = data.size.toLong()

        fun snapshot(): ByteArray = data.copyOf()
    }

    @Test
    fun readWriteSeekAndTruncateMaintainConsistentPositionAndContents() {
        val channel = InMemoryFileByteChannel()
        channel.use { ch ->
            val first = ByteBuffer.wrap("hello ".toByteArray())
            val second = ByteBuffer.wrap("world!".toByteArray())

            assertEquals(6, ch.write(first))
            assertEquals(6L, ch.position())
            assertEquals(6, ch.write(second))
            assertEquals(12L, ch.position())
            assertEquals(12L, ch.size())

            ch.position(6L)
            val readBuf = ByteBuffer.allocate(6)
            assertEquals(6, ch.read(readBuf))
            assertArrayEquals("world!".toByteArray(), readBuf.array())
            assertEquals(12L, ch.position())

            ch.truncate(5L)
            assertEquals(5L, ch.size())
            assertEquals(5L, ch.position())
            assertArrayEquals("hello".toByteArray(), channel.snapshot())
        }
    }

    @Test
    fun writeInvalidatesPrefetchedReadBuffer() {
        val channel = InMemoryFileByteChannel("abcdefghij".toByteArray())
        channel.use { ch ->
            // Initial small read triggers readahead buffering of the rest of the file.
            val first = ByteBuffer.allocate(2)
            assertEquals(2, ch.read(first))
            assertArrayEquals("ab".toByteArray(), first.array())

            // Overwrite bytes that were already prefetched into the read buffer.
            ch.position(4L)
            assertEquals(4, ch.write(ByteBuffer.wrap("WXYZ".toByteArray())))

            // Re-reading that region must return the written bytes, not stale cached data.
            ch.position(4L)
            val reread = ByteBuffer.allocate(4)
            assertEquals(4, ch.read(reread))
            assertArrayEquals("WXYZ".toByteArray(), reread.array())
        }
    }

    @Test
    fun truncateInvalidatesPrefetchedReadBuffer() {
        val channel = InMemoryFileByteChannel("0123456789".toByteArray())
        channel.use { ch ->
            val first = ByteBuffer.allocate(2)
            assertEquals(2, ch.read(first))
            assertArrayEquals("01".toByteArray(), first.array())

            ch.truncate(4L)
            ch.position(2L)
            val tail = ByteBuffer.allocate(8)
            assertEquals(2, ch.read(tail))
            assertArrayEquals("23".toByteArray(), tail.array().copyOf(2))
            assertEquals(-1, ch.read(ByteBuffer.allocate(4)))
        }
    }

    @Test
    fun negativePositionThrowsIllegalArgumentException() {
        val channel = InMemoryFileByteChannel("abc".toByteArray())
        channel.use { ch ->
            assertThrows(IllegalArgumentException::class.java) {
                ch.position(-1L)
            }
            assertEquals(0L, ch.position())
        }
    }

    @Test
    fun readTimeoutThrowsPlainIoExceptionInsteadOfAssertionError() {
        val timeoutFuture = object : Future<ByteBuffer> {
            override fun cancel(mayInterruptIfRunning: Boolean): Boolean = true
            override fun isCancelled(): Boolean = false
            override fun isDone(): Boolean = false
            override fun get(): ByteBuffer = throw TimeoutException("timed out")
            override fun get(timeout: Long, unit: TimeUnit): ByteBuffer =
                throw TimeoutException("timed out")
        }
        val channel = object : AbstractFileByteChannel(isAppend = false) {
            override fun onReadAsync(
                position: Long,
                size: Int,
                timeoutMillis: Long
            ): Future<ByteBuffer> = timeoutFuture

            override fun onWrite(position: Long, source: ByteBuffer) {}
            override fun onTruncate(size: Long) {}
            override fun onSize(): Long = 100L
        }

        channel.use { ch ->
            val exception = assertThrows(IOException::class.java) {
                ch.read(ByteBuffer.allocate(16))
            }
            assertEquals(TimeoutException::class.java, exception.cause?.javaClass)
        }
    }

    @Test
    fun futureExtensionsMapAndDeferredAsFutureWork() {
        val completed = CompletableFuture.completedFuture(21)
        val mapped = completed.map(transform = { it * 2 })
        assertEquals(42, mapped.get())

        val deferred = CompletableDeferred<String>()
        val future = deferred.asFuture()
        assertThrows(TimeoutException::class.java) {
            future.get(10, TimeUnit.MILLISECONDS)
        }
        deferred.complete("ok")
        assertEquals("ok", future.get(1, TimeUnit.SECONDS))
    }
}
