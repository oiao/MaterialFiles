package me.zhanghai.android.files.filelist

import androidx.recyclerview.widget.DiffUtil
import androidx.recyclerview.widget.ListUpdateCallback
import java8.nio.file.FileSystem
import java8.nio.file.LinkOption
import java8.nio.file.Path
import java8.nio.file.WatchEvent
import java8.nio.file.WatchKey
import java8.nio.file.WatchService
import java8.nio.file.attribute.BasicFileAttributes
import java8.nio.file.attribute.FileTime
import me.zhanghai.android.files.file.FileItem
import me.zhanghai.android.files.file.MimeType
import me.zhanghai.android.files.filelist.FileSortOptions.By
import me.zhanghai.android.files.filelist.FileSortOptions.Order
import me.zhanghai.android.files.ui.ListDiffer
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertSame
import org.junit.Test
import java.io.File
import java.net.URI
import java.util.Locale

class FileSortAndDiffTest {
    private class TestPath(private val name: String) : Path {
        override fun toString(): String = "/$name"
        override fun getFileName(): Path = this
        override fun getFileSystem(): FileSystem = throw UnsupportedOperationException()
        override fun isAbsolute(): Boolean = true
        override fun getRoot(): Path = throw UnsupportedOperationException()
        override fun getParent(): Path = throw UnsupportedOperationException()
        override fun getNameCount(): Int = 1
        override fun getName(index: Int): Path = this
        override fun subpath(beginIndex: Int, endIndex: Int): Path = throw UnsupportedOperationException()
        override fun startsWith(other: Path): Boolean = false
        override fun startsWith(other: String): Boolean = false
        override fun endsWith(other: Path): Boolean = false
        override fun endsWith(other: String): Boolean = false
        override fun normalize(): Path = this
        override fun resolve(other: Path): Path = throw UnsupportedOperationException()
        override fun resolve(other: String): Path = throw UnsupportedOperationException()
        override fun resolveSibling(other: Path): Path = throw UnsupportedOperationException()
        override fun resolveSibling(other: String): Path = throw UnsupportedOperationException()
        override fun relativize(other: Path): Path = throw UnsupportedOperationException()
        override fun toUri(): URI = throw UnsupportedOperationException()
        override fun toAbsolutePath(): Path = this
        override fun toRealPath(vararg options: LinkOption): Path = this
        override fun toFile(): File = throw UnsupportedOperationException()
        override fun register(
            watcher: WatchService,
            events: Array<out WatchEvent.Kind<*>>,
            vararg modifiers: WatchEvent.Modifier
        ): WatchKey = throw UnsupportedOperationException()
        override fun register(
            watcher: WatchService,
            vararg events: WatchEvent.Kind<*>
        ): WatchKey = throw UnsupportedOperationException()
        override fun iterator(): MutableIterator<Path> = throw UnsupportedOperationException()
        override fun compareTo(other: Path): Int = toString().compareTo(other.toString())
    }

    private class TestAttributes(
        private val dir: Boolean,
        private val fileSize: Long,
        private val modifiedMillis: Long
    ) : BasicFileAttributes {
        override fun lastModifiedTime(): FileTime = FileTime.fromMillis(modifiedMillis)
        override fun lastAccessTime(): FileTime = FileTime.fromMillis(modifiedMillis)
        override fun creationTime(): FileTime = FileTime.fromMillis(modifiedMillis)
        override fun isRegularFile(): Boolean = !dir
        override fun isDirectory(): Boolean = dir
        override fun isSymbolicLink(): Boolean = false
        override fun isOther(): Boolean = false
        override fun size(): Long = fileSize
        override fun fileKey(): Any = this
    }

    private fun item(
        name: String,
        isDir: Boolean = false,
        size: Long = 0L,
        modifiedMillis: Long = 0L
    ): FileItem {
        val key = getFileNameCollator().getCollationKeyForFileName(name)
        return FileItem(
            path = TestPath(name),
            nameCollationKey = key,
            attributesNoFollowLinks = TestAttributes(isDir, size, modifiedMillis),
            symbolicLinkTarget = null,
            symbolicLinkTargetAttributes = null,
            isHidden = name.startsWith("."),
            mimeType = MimeType("application/octet-stream")
        )
    }

    @Test
    fun fileNameCollator_cachesPerThreadAndInvalidatesOnLocaleChange() {
        val originalLocale = Locale.getDefault()
        try {
            Locale.setDefault(Locale.US)
            val first = getFileNameCollator()
            val second = getFileNameCollator()
            assertSame(first, second)

            Locale.setDefault(Locale.GERMANY)
            val third = getFileNameCollator()
            assertNotSame(first, third)
            assertSame(third, getFileNameCollator())
        } finally {
            Locale.setDefault(originalLocale)
        }
    }

    @Test
    fun sortOptions_nameNaturalSortUnimportantPrefixesAndDirectoriesFirst() {
        val items = listOf(
            item(".hidden"),
            item("#temp"),
            item("file10.txt"),
            item("file2.txt"),
            item("dir_b", isDir = true),
            item("dir_a", isDir = true)
        )
        val asc = items.sortedWith(FileSortOptions(By.NAME, Order.ASCENDING, true).createComparator())
        assertEquals(
            listOf("dir_a", "dir_b", "file2.txt", "file10.txt", "#temp", ".hidden"),
            asc.map { it.nameCollationKey.sourceString }
        )

        val desc = items.sortedWith(FileSortOptions(By.NAME, Order.DESCENDING, true).createComparator())
        assertEquals(
            listOf("dir_b", "dir_a", ".hidden", "#temp", "file10.txt", "file2.txt"),
            desc.map { it.nameCollationKey.sourceString }
        )
    }

    @Test
    fun sortOptions_typeSizeAndLastModified() {
        val items = listOf(
            item("a.txt", size = 300, modifiedMillis = 1000),
            item("b.jpg", size = 100, modifiedMillis = 3000),
            item("c.TXT", size = 200, modifiedMillis = 2000),
            item("folder", isDir = true, size = 4096, modifiedMillis = 500)
        )

        val byType = items.sortedWith(FileSortOptions(By.TYPE, Order.ASCENDING, false).createComparator())
        assertEquals(
            listOf("folder", "b.jpg", "a.txt", "c.TXT"),
            byType.map { it.nameCollationKey.sourceString }
        )

        val bySizeDesc = items.sortedWith(FileSortOptions(By.SIZE, Order.DESCENDING, true).createComparator())
        assertEquals(
            listOf("folder", "a.txt", "c.TXT", "b.jpg"),
            bySizeDesc.map { it.nameCollationKey.sourceString }
        )

        val byModifiedAsc = items.sortedWith(
            FileSortOptions(By.LAST_MODIFIED, Order.ASCENDING, false).createComparator()
        )
        assertEquals(
            listOf("folder", "a.txt", "c.TXT", "b.jpg"),
            byModifiedAsc.map { it.nameCollationKey.sourceString }
        )
    }

    @Test
    fun listDiffer_prefixAppendFastPathSkipsFullDiff() {
        val events = mutableListOf<String>()
        var diffCalls = 0
        val differ = ListDiffer(
            object : ListUpdateCallback {
                override fun onInserted(position: Int, count: Int) {
                    events += "insert:$position:$count"
                }
                override fun onRemoved(position: Int, count: Int) {
                    events += "remove:$position:$count"
                }
                override fun onMoved(fromPosition: Int, toPosition: Int) {
                    events += "move:$fromPosition:$toPosition"
                }
                override fun onChanged(position: Int, count: Int, payload: Any?) {
                    events += "change:$position:$count"
                }
            },
            object : DiffUtil.ItemCallback<String>() {
                override fun areItemsTheSame(oldItem: String, newItem: String): Boolean {
                    diffCalls++
                    return oldItem == newItem
                }
                override fun areContentsTheSame(oldItem: String, newItem: String): Boolean =
                    oldItem == newItem
            }
        )

        val a = "a"
        val b = "b"
        val c = "c"
        val d = "d"
        differ.list = listOf(a, b)
        assertEquals(listOf("insert:0:2"), events)
        assertEquals(0, diffCalls)

        // Append-only update uses O(N) prefix fast path without invoking DiffUtil.
        differ.list = listOf(a, b, c, d)
        assertEquals(listOf("insert:0:2", "insert:2:2"), events)
        assertEquals(0, diffCalls)

        // Non-prefix change still falls back to full DiffUtil.
        differ.list = listOf(b, d)
        assertEquals(listOf(b, d), differ.list)
        assert(diffCalls > 0)
    }
}
