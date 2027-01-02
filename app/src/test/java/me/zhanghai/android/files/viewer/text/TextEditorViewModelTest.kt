package me.zhanghai.android.files.viewer.text

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream

class TextEditorViewModelTest {
    @Test
    fun readBytesUpToReadsEmptyAndExactLimitStreams() {
        assertArrayEquals(
            ByteArray(0),
            TextEditorViewModel.readBytesUpTo(ByteArrayInputStream(ByteArray(0)), 16L)
        )

        val exact = ByteArray(16) { it.toByte() }
        assertArrayEquals(
            exact,
            TextEditorViewModel.readBytesUpTo(ByteArrayInputStream(exact), 16L)
        )
    }

    @Test
    fun readBytesUpToRejectsOversizedStreamWithoutReadingWholeStream() {
        var totalBytesServed = 0
        val hugeStream = object : InputStream() {
            override fun read(): Int = 0

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                totalBytesServed += len
                return len
            }
        }

        assertThrows(IOException::class.java) {
            TextEditorViewModel.readBytesUpTo(hugeStream, 1024L)
        }
        assertEquals(1025, totalBytesServed)
    }
}
