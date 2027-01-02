package me.zhanghai.android.files.provider.common

import java8.nio.channels.SeekableByteChannel
import java8.nio.file.AccessMode
import java8.nio.file.CopyOption
import java8.nio.file.DirectoryStream
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.FileStore
import java8.nio.file.FileSystem
import java8.nio.file.LinkOption
import java8.nio.file.NoSuchFileException
import java8.nio.file.OpenOption
import java8.nio.file.Path
import java8.nio.file.PathMatcher
import java8.nio.file.StandardCopyOption
import java8.nio.file.StandardOpenOption
import java8.nio.file.WatchEvent
import java8.nio.file.WatchKey
import java8.nio.file.WatchService
import java8.nio.file.attribute.BasicFileAttributeView
import java8.nio.file.attribute.BasicFileAttributes
import java8.nio.file.attribute.FileAttribute
import java8.nio.file.attribute.FileAttributeView
import java8.nio.file.attribute.FileTime
import java8.nio.file.attribute.UserPrincipalLookupService
import java8.nio.file.spi.FileSystemProvider
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.URI

class ForeignCopyMovePartPathTest {
    private class MemoryEntry(
        var content: ByteArray,
        var reportedSize: Long = content.size.toLong(),
        var sizeKnown: Boolean = true,
        var lastModifiedMillis: Long = 1_700_000_000_000L,
        var fileKey: Any = Any()
    )

    private class MemoryFileSystemProvider(
        private val schemeName: String = "mem"
    ) : FileSystemProvider() {
        val files = linkedMapOf<String, MemoryEntry>()
        var failReadAttributesAfterCount: Int? = null
        var readAttributesCount = 0
        var failDeleteWith: IOException? = null
        var failOutputCloseWith: IOException? = null
        var failMoveWith: IOException? = null

        val fs: FileSystem = object : FileSystem() {
            override fun provider(): FileSystemProvider = this@MemoryFileSystemProvider
            override fun close() {}
            override fun isOpen(): Boolean = true
            override fun isReadOnly(): Boolean = false
            override fun getSeparator(): String = "/"
            override fun getRootDirectories(): Iterable<Path> = emptyList()
            override fun getFileStores(): Iterable<FileStore> = emptyList()
            override fun supportedFileAttributeViews(): Set<String> = setOf("basic")
            override fun getPath(first: String, vararg more: String): Path =
                MemoryPath(this, first)
            override fun getPathMatcher(syntaxAndPattern: String): PathMatcher =
                throw UnsupportedOperationException()
            override fun getUserPrincipalLookupService(): UserPrincipalLookupService =
                throw UnsupportedOperationException()
            override fun newWatchService(): WatchService = throw UnsupportedOperationException()
        }

        fun path(path: String): Path = MemoryPath(fs, path)

        fun putFile(
            path: String,
            content: ByteArray,
            reportedSize: Long = content.size.toLong(),
            sizeKnown: Boolean = true,
            lastModifiedMillis: Long = 1_700_000_000_000L
        ): Path {
            files[path] = MemoryEntry(content, reportedSize, sizeKnown, lastModifiedMillis)
            return path(path)
        }

        override fun getScheme(): String = schemeName
        override fun newFileSystem(uri: URI, env: Map<String, *>): FileSystem = fs
        override fun getFileSystem(uri: URI): FileSystem = fs
        override fun getPath(uri: URI): Path = path(uri.path)

        override fun newInputStream(file: Path, vararg options: OpenOption): InputStream {
            val entry = files[file.toString()] ?: throw NoSuchFileException(file.toString())
            return ByteArrayInputStream(entry.content)
        }

        override fun newOutputStream(file: Path, vararg options: OpenOption): OutputStream {
            val key = file.toString()
            val optionSet = options.toSet()
            if (StandardOpenOption.CREATE_NEW in optionSet && files.containsKey(key)) {
                throw FileAlreadyExistsException(key)
            }
            files[key] = MemoryEntry(ByteArray(0))
            val buffer = ByteArrayOutputStream()
            return object : OutputStream() {
                override fun write(b: Int) {
                    buffer.write(b)
                }

                override fun write(b: ByteArray, off: Int, len: Int) {
                    buffer.write(b, off, len)
                }

                override fun close() {
                    failOutputCloseWith?.let { throw it }
                    files[key] = MemoryEntry(buffer.toByteArray())
                }
            }
        }

        override fun newByteChannel(
            file: Path,
            options: Set<OpenOption>,
            vararg attributes: FileAttribute<*>
        ): SeekableByteChannel = throw UnsupportedOperationException()

        override fun newDirectoryStream(
            dir: Path,
            filter: DirectoryStream.Filter<in Path>
        ): DirectoryStream<Path> = throw UnsupportedOperationException()

        override fun createDirectory(dir: Path, vararg attributes: FileAttribute<*>) =
            throw UnsupportedOperationException()

        override fun delete(path: Path) {
            failDeleteWith?.let { throw it }
            if (files.remove(path.toString()) == null) {
                throw NoSuchFileException(path.toString())
            }
        }

        override fun copy(source: Path, target: Path, vararg options: CopyOption) =
            throw UnsupportedOperationException()

        override fun move(source: Path, target: Path, vararg options: CopyOption) {
            failMoveWith?.let { throw it }
            val replaceExisting = StandardCopyOption.REPLACE_EXISTING in options
            val sourceKey = source.toString()
            val targetKey = target.toString()
            val entry = files[sourceKey] ?: throw NoSuchFileException(sourceKey)
            if (!replaceExisting && files.containsKey(targetKey)) {
                throw FileAlreadyExistsException(targetKey)
            }
            files.remove(sourceKey)
            files[targetKey] = entry
        }

        override fun isSameFile(path: Path, path2: Path): Boolean = path == path2
        override fun isHidden(path: Path): Boolean = false
        override fun getFileStore(path: Path): FileStore = throw UnsupportedOperationException()

        override fun checkAccess(path: Path, vararg modes: AccessMode) {
            if (!files.containsKey(path.toString())) {
                throw NoSuchFileException(path.toString())
            }
        }

        override fun <V : FileAttributeView> getFileAttributeView(
            path: Path,
            type: Class<V>,
            vararg options: LinkOption
        ): V? {
            if (!type.isAssignableFrom(BasicFileAttributeView::class.java)) {
                return null
            }
            val view = object : BasicFileAttributeView {
                override fun name(): String = "basic"
                override fun readAttributes(): BasicFileAttributes =
                    this@MemoryFileSystemProvider.readAttributes(
                        path, BasicFileAttributes::class.java, *options
                    )

                override fun setTimes(
                    lastModifiedTime: FileTime?,
                    lastAccessTime: FileTime?,
                    createTime: FileTime?
                ) {
                    if (lastModifiedTime != null) {
                        files[path.toString()]?.lastModifiedMillis = lastModifiedTime.toMillis()
                    }
                }
            }
            @Suppress("UNCHECKED_CAST")
            return view as V
        }

        override fun <A : BasicFileAttributes> readAttributes(
            path: Path,
            type: Class<A>,
            vararg options: LinkOption
        ): A {
            readAttributesCount++
            val limit = failReadAttributesAfterCount
            if (limit != null && readAttributesCount > limit) {
                throw IOException("Simulated metadata failure")
            }
            val entry = files[path.toString()] ?: throw NoSuchFileException(path.toString())
            val attrs = object : SizeAwareFileAttributes {
                override fun lastModifiedTime(): FileTime =
                    FileTime.fromMillis(entry.lastModifiedMillis)
                override fun lastAccessTime(): FileTime = lastModifiedTime()
                override fun creationTime(): FileTime = lastModifiedTime()
                override fun isRegularFile(): Boolean = true
                override fun isDirectory(): Boolean = false
                override fun isSymbolicLink(): Boolean = false
                override fun isOther(): Boolean = false
                override fun size(): Long = entry.reportedSize
                override fun isSizeKnown(): Boolean = entry.sizeKnown
                override fun fileKey(): Any = entry.fileKey
            }
            @Suppress("UNCHECKED_CAST")
            return attrs as A
        }

        override fun readAttributes(
            path: Path,
            attributes: String,
            vararg options: LinkOption
        ): Map<String, Any> = throw UnsupportedOperationException()

        override fun setAttribute(
            path: Path,
            attribute: String,
            value: Any,
            vararg options: LinkOption
        ) = throw UnsupportedOperationException()
    }

    private class MemoryPath(
        private val fileSystem: FileSystem,
        private val fullPath: String
    ) : Path {
        override fun toString(): String = fullPath

        override fun equals(other: Any?): Boolean =
            other is MemoryPath && fileSystem === other.fileSystem && fullPath == other.fullPath

        override fun hashCode(): Int = fullPath.hashCode()

        override fun getFileSystem(): FileSystem = fileSystem

        override fun getFileName(): Path? {
            val trimmed = fullPath.trimEnd('/')
            if (trimmed.isEmpty()) {
                return null
            }
            val slash = trimmed.lastIndexOf('/')
            return MemoryPath(fileSystem, if (slash >= 0) trimmed.substring(slash + 1) else trimmed)
        }

        override fun resolveSibling(other: String): Path {
            val trimmed = fullPath.trimEnd('/')
            val slash = trimmed.lastIndexOf('/')
            val sibling = if (slash >= 0) {
                "${trimmed.substring(0, slash + 1)}$other"
            } else {
                other
            }
            return MemoryPath(fileSystem, sibling)
        }

        override fun isAbsolute(): Boolean = fullPath.startsWith("/")
        override fun getRoot(): Path = MemoryPath(fileSystem, "/")
        override fun getParent(): Path? {
            val trimmed = fullPath.trimEnd('/')
            if (trimmed.isEmpty()) {
                return null
            }
            val slash = trimmed.lastIndexOf('/')
            return when {
                slash < 0 -> null
                slash == 0 -> MemoryPath(fileSystem, "/")
                else -> MemoryPath(fileSystem, trimmed.substring(0, slash))
            }
        }
        override fun getNameCount(): Int = throw UnsupportedOperationException()
        override fun getName(index: Int): Path = throw UnsupportedOperationException()
        override fun subpath(beginIndex: Int, endIndex: Int): Path =
            throw UnsupportedOperationException()
        override fun startsWith(other: Path): Boolean = throw UnsupportedOperationException()
        override fun startsWith(other: String): Boolean = throw UnsupportedOperationException()
        override fun endsWith(other: Path): Boolean = throw UnsupportedOperationException()
        override fun endsWith(other: String): Boolean = throw UnsupportedOperationException()
        override fun normalize(): Path = this
        override fun resolve(other: Path): Path = throw UnsupportedOperationException()
        override fun resolve(other: String): Path = throw UnsupportedOperationException()
        override fun resolveSibling(other: Path): Path = resolveSibling(other.toString())
        override fun relativize(other: Path): Path = throw UnsupportedOperationException()
        override fun toUri(): URI = URI(fileSystem.provider().scheme, null, fullPath, null)
        override fun toAbsolutePath(): Path = this
        override fun toRealPath(vararg options: LinkOption): Path = this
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
        val provider = MemoryFileSystemProvider()
        val target = provider.path("/Movies/Big Buck Bunny.mkv")
        val part1 = ForeignCopyMove.buildPartPath(target)
        val part2 = ForeignCopyMove.buildPartPath(target)
        val explicit = ForeignCopyMove.buildPartPath(target, token = "a1b2c3d4")
        assertEquals(
            "/Movies/.Big Buck Bunny.mkv.a1b2c3d4${ForeignCopyMove.PART_FILE_SUFFIX}",
            explicit.toString()
        )
        assertNotEquals(part1.toString(), part2.toString())
    }

    @Test
    fun buildPartPathReturnsNullWhenNameExceeds255Utf8Bytes() {
        val provider = MemoryFileSystemProvider()
        val token = "01234567"
        val overhead = 1 + 1 + token.length + ForeignCopyMove.PART_FILE_SUFFIX.length
        val maxAsciiName = "a".repeat(255 - overhead)
        assertEquals(
            "/dir/.$maxAsciiName.$token${ForeignCopyMove.PART_FILE_SUFFIX}",
            ForeignCopyMove.buildPartPath(provider.path("/dir/$maxAsciiName"), token).toString()
        )

        val tooLongAscii = "a".repeat(255 - overhead + 1)
        assertNull(ForeignCopyMove.buildPartPath(provider.path("/dir/$tooLongAscii"), token))

        // Multi-byte UTF-8 characters (3 bytes each) exceeding 255 bytes despite <255 chars.
        val tooLongUtf8 = "映".repeat(85)
        assertNull(ForeignCopyMove.buildPartPath(provider.path("/dir/$tooLongUtf8"), token))
    }

    @Test
    fun buildPartPathReturnsNullForRootAndParentlessPaths() {
        val provider = MemoryFileSystemProvider()
        assertNull(ForeignCopyMove.buildPartPath(provider.path("/")))
        assertNull(ForeignCopyMove.buildPartPath(provider.path("content-only")))
    }

    @Test
    fun knownSizeOrMinusOneRespectsSizeAwareFileAttributes() {
        val provider = MemoryFileSystemProvider()
        val unknown = provider.putFile(
            "/src/unknown.bin", "real data".toByteArray(), reportedSize = 0L, sizeKnown = false
        )
        val empty = provider.putFile(
            "/src/empty.bin", ByteArray(0), reportedSize = 0L, sizeKnown = true
        )
        assertEquals(
            -1L,
            unknown.readAttributes(BasicFileAttributes::class.java).knownSizeOrMinusOne()
        )
        assertEquals(
            0L,
            empty.readAttributes(BasicFileAttributes::class.java).knownSizeOrMinusOne()
        )
    }

    @Test
    fun copyWithUnknownSizeSucceedsAndReplacesExistingTarget() {
        val srcProvider = MemoryFileSystemProvider("src")
        val dstProvider = MemoryFileSystemProvider("dst")
        val source = srcProvider.putFile(
            "/src/file.txt", "real data".toByteArray(), reportedSize = 0L, sizeKnown = false
        )
        val target = dstProvider.putFile("/dst/file.txt", "old data".toByteArray())

        ForeignCopyMove.copy(source, target, StandardCopyOption.REPLACE_EXISTING)

        assertArrayEquals("real data".toByteArray(), dstProvider.files["/dst/file.txt"]?.content)
        assertEquals(setOf("/dst/file.txt"), dstProvider.files.keys)
    }

    @Test
    fun copyPreservesExistingTargetOnShortReadCloseFailureAndPromoteFailure() {
        val srcProvider = MemoryFileSystemProvider("src")
        val dstProvider = MemoryFileSystemProvider("dst")
        val oldData = "old data".toByteArray()

        // Short read (reported 10 bytes, actual 4 bytes) preserves old destination.
        val shortSource = srcProvider.putFile(
            "/src/short.txt", "four".toByteArray(), reportedSize = 10L, sizeKnown = true
        )
        val target = dstProvider.putFile("/dst/file.txt", oldData)
        assertThrows(IOException::class.java) {
            ForeignCopyMove.copy(shortSource, target, StandardCopyOption.REPLACE_EXISTING)
        }
        assertArrayEquals(oldData, dstProvider.files["/dst/file.txt"]?.content)
        assertEquals(setOf("/dst/file.txt"), dstProvider.files.keys)

        // Close failure preserves old destination and cleans up staging file.
        val validSource = srcProvider.putFile("/src/valid.txt", "new data!".toByteArray())
        dstProvider.failOutputCloseWith = IOException("close failed")
        assertThrows(IOException::class.java) {
            ForeignCopyMove.copy(validSource, target, StandardCopyOption.REPLACE_EXISTING)
        }
        dstProvider.failOutputCloseWith = null
        assertArrayEquals(oldData, dstProvider.files["/dst/file.txt"]?.content)
        assertEquals(setOf("/dst/file.txt"), dstProvider.files.keys)

        // Generic move failure during promotion must not delete the pre-existing destination.
        dstProvider.failMoveWith = IOException("rename unsupported")
        assertThrows(IOException::class.java) {
            ForeignCopyMove.copy(validSource, target, StandardCopyOption.REPLACE_EXISTING)
        }
        dstProvider.failMoveWith = null
        assertArrayEquals(oldData, dstProvider.files["/dst/file.txt"]?.content)
        assertEquals(setOf("/dst/file.txt"), dstProvider.files.keys)
    }

    @Test
    fun shouldRetryReplaceAfterDeleteOnlyMatchesFileAlreadyExistsException() {
        val provider = MemoryFileSystemProvider()
        val part = provider.putFile("/dst/.file.txt.12345678.mfpart", "new".toByteArray())
        val target = provider.putFile("/dst/file.txt", "old".toByteArray())

        assertTrue(
            ForeignCopyMove.shouldRetryReplaceAfterDelete(
                FileAlreadyExistsException(target.toString()), part, target
            )
        )
        assertFalse(
            ForeignCopyMove.shouldRetryReplaceAfterDelete(
                IOException("rename unsupported"), part, target
            )
        )
    }

    @Test
    fun moveFailsClosedWhenPostCopyMetadataReadThrows() {
        val srcProvider = MemoryFileSystemProvider("src")
        val dstProvider = MemoryFileSystemProvider("dst")
        val source = srcProvider.putFile("/src/file.txt", "payload".toByteArray())
        val target = dstProvider.path("/dst/file.txt")
        // 1st read = preMoveIdentity, 2nd read = copy(), 3rd read = postMoveIdentity (fails).
        srcProvider.failReadAttributesAfterCount = 2

        assertThrows(IOException::class.java) {
            ForeignCopyMove.move(source, target)
        }
        // Source must NOT be deleted when verification fails; target is preserved too.
        assertTrue(srcProvider.files.containsKey("/src/file.txt"))
        assertArrayEquals("payload".toByteArray(), dstProvider.files["/dst/file.txt"]?.content)
    }

    @Test
    fun movePreservesTargetWhenSourceDeleteFails() {
        val srcProvider = MemoryFileSystemProvider("src")
        val dstProvider = MemoryFileSystemProvider("dst")
        val source = srcProvider.putFile("/src/file.txt", "payload".toByteArray())
        val target = dstProvider.path("/dst/file.txt")
        srcProvider.failDeleteWith = IOException("lost delete ack")

        assertThrows(IOException::class.java) {
            ForeignCopyMove.move(source, target)
        }
        assertArrayEquals("payload".toByteArray(), dstProvider.files["/dst/file.txt"]?.content)
    }
}
