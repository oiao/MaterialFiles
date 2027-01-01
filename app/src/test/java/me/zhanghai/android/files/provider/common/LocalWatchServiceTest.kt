package me.zhanghai.android.files.provider.common

import java8.nio.channels.SeekableByteChannel
import java8.nio.file.FileSystem
import java8.nio.file.LinkOption
import java8.nio.file.Path
import java8.nio.file.StandardWatchEventKinds
import java8.nio.file.WatchEvent
import java8.nio.file.WatchKey
import java8.nio.file.WatchService
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.OutputStream
import java.net.URI
import java.nio.ByteBuffer

class LocalWatchServiceTest {
    private data class FakePath(private val fullPath: String) : Path {
        override fun toString(): String = fullPath

        override fun getParent(): Path? {
            val trimmed = fullPath.trimEnd('/')
            val slash = trimmed.lastIndexOf('/')
            return when {
                slash < 0 -> null
                slash == 0 -> FakePath("/")
                else -> FakePath(trimmed.substring(0, slash))
            }
        }

        override fun getFileName(): Path? = throw UnsupportedOperationException()
        override fun getFileSystem(): FileSystem = throw UnsupportedOperationException()
        override fun isAbsolute(): Boolean = fullPath.startsWith("/")
        override fun getRoot(): Path = throw UnsupportedOperationException()
        override fun getNameCount(): Int = throw UnsupportedOperationException()
        override fun getName(index: Int): Path = throw UnsupportedOperationException()
        override fun subpath(beginIndex: Int, endIndex: Int): Path = throw UnsupportedOperationException()
        override fun startsWith(other: Path): Boolean = throw UnsupportedOperationException()
        override fun startsWith(other: String): Boolean = throw UnsupportedOperationException()
        override fun endsWith(other: Path): Boolean = throw UnsupportedOperationException()
        override fun endsWith(other: String): Boolean = throw UnsupportedOperationException()
        override fun normalize(): Path = throw UnsupportedOperationException()
        override fun resolve(other: Path): Path = throw UnsupportedOperationException()
        override fun resolve(other: String): Path = throw UnsupportedOperationException()
        override fun resolveSibling(other: Path): Path = throw UnsupportedOperationException()
        override fun resolveSibling(other: String): Path = throw UnsupportedOperationException()
        override fun relativize(other: Path): Path = throw UnsupportedOperationException()
        override fun toUri(): URI = throw UnsupportedOperationException()
        override fun toAbsolutePath(): Path = throw UnsupportedOperationException()
        override fun toRealPath(vararg options: LinkOption): Path = throw UnsupportedOperationException()
        override fun toFile(): File = throw UnsupportedOperationException()
        override fun register(
            watcher: WatchService,
            events: Array<out WatchEvent.Kind<*>>,
            vararg modifiers: WatchEvent.Modifier
        ): WatchKey = throw UnsupportedOperationException()

        override fun register(watcher: WatchService, vararg events: WatchEvent.Kind<*>): WatchKey =
            throw UnsupportedOperationException()

        override fun iterator(): MutableIterator<Path> = throw UnsupportedOperationException()
        override fun compareTo(other: Path): Int = fullPath.compareTo(other.toString())
    }

    private open class FakeSeekableByteChannel(
        initialContent: ByteArray = ByteArray(16)
    ) : SeekableByteChannel {
        private var content = initialContent.copyOf()
        private var pos = 0L
        private var open = true

        override fun read(dst: ByteBuffer): Int {
            if (pos >= content.size) {
                return -1
            }
            val count = minOf(dst.remaining(), (content.size - pos).toInt())
            dst.put(content, pos.toInt(), count)
            pos += count
            return count
        }

        override fun write(src: ByteBuffer): Int {
            val count = src.remaining()
            if (count == 0) {
                return 0
            }
            val end = (pos + count).toInt()
            if (end > content.size) {
                content = content.copyOf(end)
            }
            src.get(content, pos.toInt(), count)
            pos += count
            return count
        }

        override fun position(): Long = pos

        override fun position(newPosition: Long): SeekableByteChannel {
            pos = newPosition
            return this
        }

        override fun size(): Long = content.size.toLong()

        override fun truncate(size: Long): SeekableByteChannel {
            if (size < content.size) {
                content = content.copyOf(size.toInt())
            }
            if (pos > size) {
                pos = size
            }
            return this
        }

        override fun isOpen(): Boolean = open

        override fun close() {
            open = false
        }
    }

    private class FakeForceableSeekableByteChannel : FakeSeekableByteChannel(), ForceableChannel {
        override fun force(metaData: Boolean) {}
    }

    private class FakeAbortableOutputStream : OutputStream(), AbortableOutputStream {
        private val buffer = ByteArrayOutputStream()
        var aborted = false
            private set

        override fun write(b: Int) {
            buffer.write(b)
        }

        override fun write(b: ByteArray, off: Int, len: Int) {
            buffer.write(b, off, len)
        }

        override fun abort() {
            aborted = true
        }
    }

    private val directory = FakePath("/Movies")
    private val file = FakePath("/Movies/video.mkv")

    private fun LocalWatchService.registerDirectory(): LocalWatchKey =
        register(
            directory,
            arrayOf(
                StandardWatchEventKinds.ENTRY_CREATE,
                StandardWatchEventKinds.ENTRY_DELETE,
                StandardWatchEventKinds.ENTRY_MODIFY
            )
        )

    private fun pollEventKinds(watchService: LocalWatchService): List<WatchEvent.Kind<*>> {
        val key = watchService.poll() ?: return emptyList()
        val kinds = key.pollEvents().map { it.kind() }
        key.reset()
        return kinds
    }

    @Test
    fun readOnlyNonForceableChannelEmitsNoEventsOnReadSeekOrClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            val channel = NotifyEntryModifiedSeekableByteChannel(FakeSeekableByteChannel(), file)
            val buffer = ByteBuffer.allocate(8)
            assertEquals(8, channel.read(buffer))
            channel.position(0)
            assertEquals(16L, channel.size())
            channel.close()
            channel.close()

            assertNull(watchService.poll())
        }
    }

    @Test
    fun readOnlyForceableChannelEmitsNoEventsOnReadForceOrClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            val channel = NotifyEntryModifiedSeekableByteChannel(
                FakeForceableSeekableByteChannel(), file
            )
            assertTrue(channel is ForceableChannel)
            val buffer = ByteBuffer.allocate(4)
            assertEquals(4, channel.read(buffer))
            (channel as ForceableChannel).force(true)
            channel.close()
            channel.close()

            assertNull(watchService.poll())
        }
    }

    @Test
    fun zeroByteWriteDoesNotNotifyAndPositiveWriteNotifiesOnceOnClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            NotifyEntryModifiedSeekableByteChannel(FakeSeekableByteChannel(), file).use { channel ->
                assertEquals(0, channel.write(ByteBuffer.allocate(0)))
            }
            assertNull(watchService.poll())

            val channel = NotifyEntryModifiedSeekableByteChannel(FakeSeekableByteChannel(), file)
            assertEquals(3, channel.write(ByteBuffer.wrap(byteArrayOf(1, 2, 3))))
            assertEquals(listOf(StandardWatchEventKinds.ENTRY_MODIFY), pollEventKinds(watchService))

            channel.close()
            assertEquals(listOf(StandardWatchEventKinds.ENTRY_MODIFY), pollEventKinds(watchService))

            channel.close()
            assertNull(watchService.poll())
        }
    }

    @Test
    fun truncateAndInitiallyModifiedChannelsNotifyOnClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            val truncated = NotifyEntryModifiedSeekableByteChannel(FakeSeekableByteChannel(), file)
            truncated.truncate(4)
            assertEquals(listOf(StandardWatchEventKinds.ENTRY_MODIFY), pollEventKinds(watchService))
            truncated.close()
            assertEquals(listOf(StandardWatchEventKinds.ENTRY_MODIFY), pollEventKinds(watchService))

            val createdEmpty = NotifyEntryModifiedSeekableByteChannel(
                FakeForceableSeekableByteChannel(),
                file,
                isModifiedInitially = true
            )
            assertNull(watchService.poll())
            createdEmpty.close()
            assertEquals(listOf(StandardWatchEventKinds.ENTRY_MODIFY), pollEventKinds(watchService))
            createdEmpty.close()
            assertNull(watchService.poll())
        }
    }

    @Test
    fun outputStreamNotifiesOnlyOnceOnNonAbortedClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            val delegate = FakeAbortableOutputStream()
            val stream = NotifyEntryModifiedOutputStream(delegate, file)
            stream.write(1)
            stream.write(byteArrayOf(2, 3, 4))
            stream.flush()
            assertNull(watchService.poll())

            stream.close()
            val key = watchService.poll()
            assertNotNull(key)
            assertEquals(
                listOf(StandardWatchEventKinds.ENTRY_MODIFY),
                key!!.pollEvents().map { it.kind() }
            )
            key.reset()

            stream.close()
            assertNull(watchService.poll())
        }
    }

    @Test
    fun abortedOutputStreamEmitsNoEventsOnClose() {
        LocalWatchService().use { watchService ->
            watchService.registerDirectory()
            val delegate = FakeAbortableOutputStream()
            val stream = NotifyEntryModifiedOutputStream(delegate, file)
            stream.write(byteArrayOf(1, 2, 3))
            stream.abort()
            assertTrue(delegate.aborted)
            stream.close()

            assertNull(watchService.poll())
        }
    }
}
