package me.zhanghai.android.files.provider.common

import java8.nio.file.FileSystem
import java8.nio.file.LinkOption
import java8.nio.file.Path
import java8.nio.file.WatchEvent
import java8.nio.file.WatchKey
import java8.nio.file.WatchService
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test
import java.io.File
import java.net.URI

class ForeignCopyMovePartPathTest {
    private class FakePath(private val fullPath: String) : Path {
        override fun toString(): String = fullPath

        override fun getFileName(): Path? {
            val trimmed = fullPath.trimEnd('/')
            if (trimmed.isEmpty()) {
                return null
            }
            val slash = trimmed.lastIndexOf('/')
            return FakePath(if (slash >= 0) trimmed.substring(slash + 1) else trimmed)
        }

        override fun resolveSibling(other: String): Path {
            val trimmed = fullPath.trimEnd('/')
            val slash = trimmed.lastIndexOf('/')
            return if (slash >= 0) {
                FakePath("${trimmed.substring(0, slash + 1)}$other")
            } else {
                FakePath(other)
            }
        }

        override fun getFileSystem(): FileSystem = throw UnsupportedOperationException()
        override fun isAbsolute(): Boolean = fullPath.startsWith("/")
        override fun getRoot(): Path = throw UnsupportedOperationException()
        override fun getParent(): Path = throw UnsupportedOperationException()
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

    @Test
    fun buildPartPathBuildsUniqueHiddenSiblingForNormalName() {
        val target = FakePath("/Movies/Big Buck Bunny.mkv")
        val part1 = ForeignCopyMove.buildPartPath(target)
        val part2 = ForeignCopyMove.buildPartPath(target)
        val explicit = ForeignCopyMove.buildPartPath(target, token = "a1b2c3d4")
        assertEquals(
            "/Movies/.Big Buck Bunny.mkv.a1b2c3d4${ForeignCopyMove.PART_FILE_SUFFIX}",
            explicit.toString()
        )
        org.junit.Assert.assertNotEquals(part1.toString(), part2.toString())
    }

    @Test
    fun buildPartPathReturnsNullWhenNameExceeds255Utf8Bytes() {
        val token = "01234567"
        val overhead = 1 + 1 + token.length + ForeignCopyMove.PART_FILE_SUFFIX.length
        val maxAsciiName = "a".repeat(255 - overhead)
        assertEquals(
            "/dir/.$maxAsciiName.$token${ForeignCopyMove.PART_FILE_SUFFIX}",
            ForeignCopyMove.buildPartPath(FakePath("/dir/$maxAsciiName"), token).toString()
        )

        val tooLongAscii = "a".repeat(255 - overhead + 1)
        assertNull(ForeignCopyMove.buildPartPath(FakePath("/dir/$tooLongAscii"), token))

        // Multi-byte UTF-8 characters (3 bytes each) exceeding 255 bytes despite <255 chars.
        val tooLongUtf8 = "映".repeat(85)
        assertNull(ForeignCopyMove.buildPartPath(FakePath("/dir/$tooLongUtf8"), token))
    }

    @Test
    fun buildPartPathReturnsNullForRootPath() {
        assertNull(ForeignCopyMove.buildPartPath(FakePath("/")))
    }
}
