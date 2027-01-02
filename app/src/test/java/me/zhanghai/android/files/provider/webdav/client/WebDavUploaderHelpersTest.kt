package me.zhanghai.android.files.provider.webdav.client

import at.bitfire.dav4jvm.exception.HttpException
import java8.nio.file.FileSystemException
import me.zhanghai.android.files.provider.ftp.toFileSystemExceptionForFtp
import me.zhanghai.android.files.provider.webdav.toFileSystemException
import okhttp3.HttpUrl.Companion.toHttpUrl
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.InterruptedIOException
import java.net.SocketTimeoutException

class WebDavUploaderHelpersTest {
    @Test
    fun parseNextcloudUploadsRootHandlesRootAndSubpathInstalls() {
        val rootTarget = "https://cloud.example.com/remote.php/dav/files/alice/Movies/film.mkv"
            .toHttpUrl()
        assertEquals(
            "https://cloud.example.com/remote.php/dav/uploads/alice",
            WebDavUploader.parseNextcloudUploadsRoot(rootTarget).toString()
        )

        val subpathTarget =
            "https://example.com:8443/nextcloud/remote.php/dav/files/user%40example.com/dir/video.mp4"
                .toHttpUrl()
        assertEquals(
            "https://example.com:8443/nextcloud/remote.php/dav/uploads/user%40example.com",
            WebDavUploader.parseNextcloudUploadsRoot(subpathTarget).toString()
        )
    }

    @Test
    fun parseNextcloudUploadsRootReturnsNullForGenericWebDavOrMissingFilePath() {
        val genericDav = "https://dav.example.com/webdav/movies/film.mkv".toHttpUrl()
        assertNull(WebDavUploader.parseNextcloudUploadsRoot(genericDav))

        val userRootOnly = "https://cloud.example.com/remote.php/dav/files/alice".toHttpUrl()
        assertNull(WebDavUploader.parseNextcloudUploadsRoot(userRootOnly))
    }

    @Test
    fun computeNextcloudChunkSizeStaysWithinMaxChunkCount() {
        assertEquals(
            WebDavUploader.NEXTCLOUD_DEFAULT_CHUNK_SIZE_BYTES,
            WebDavUploader.computeNextcloudChunkSize(500L * 1024L * 1024L)
        )

        val hugeFile = 200L * 1024L * 1024L * 1024L // 200 GiB
        val chunkSize = WebDavUploader.computeNextcloudChunkSize(hugeFile)
        assertTrue(chunkSize > WebDavUploader.NEXTCLOUD_DEFAULT_CHUNK_SIZE_BYTES)
        val chunkCount = (hugeFile + chunkSize - 1) / chunkSize
        assertTrue(chunkCount <= WebDavUploader.NEXTCLOUD_MAX_CHUNKS)
    }

    @Test
    fun formatNextcloudChunkNameUsesOneBasedNumericZeroPaddedNames() {
        assertEquals("00001", WebDavUploader.formatNextcloudChunkName(1))
        assertEquals("00042", WebDavUploader.formatNextcloudChunkName(42))
        assertEquals("10000", WebDavUploader.formatNextcloudChunkName(10_000))

        assertThrows(IllegalArgumentException::class.java) {
            WebDavUploader.formatNextcloudChunkName(0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            WebDavUploader.formatNextcloudChunkName(10_001)
        }
    }

    @Test
    fun isOverwriteConflictOnlyMatches409And412() {
        assertTrue(WebDavUploader.isOverwriteConflict(HttpException(409, "Conflict")))
        assertTrue(WebDavUploader.isOverwriteConflict(HttpException(412, "Precondition Failed")))
        assertFalse(WebDavUploader.isOverwriteConflict(HttpException(404, "Not Found")))
        assertFalse(WebDavUploader.isOverwriteConflict(HttpException(500, "Internal Server Error")))
        assertFalse(
            WebDavUploader.isOverwriteConflict(DavIOException(SocketTimeoutException("timeout")))
        )
    }

    @Test
    fun socketTimeoutExceptionIsNotTreatedAsCancellationByWebDavOrFtpMappers() {
        val davTimeout = DavIOException(SocketTimeoutException("read timed out"))
            .toFileSystemException("/remote/file.bin")
        assertTrue(davTimeout is FileSystemException)
        assertFalse(davTimeout is InterruptedIOException)

        val davCancelled = DavIOException(InterruptedIOException("cancelled"))
            .toFileSystemException("/remote/file.bin")
        assertTrue(davCancelled is InterruptedIOException)

        val ftpTimeout = SocketTimeoutException("read timed out")
            .toFileSystemExceptionForFtp("/remote/file.bin")
        assertTrue(ftpTimeout is FileSystemException)
        assertFalse(ftpTimeout is InterruptedIOException)

        val ftpCancelled = InterruptedIOException("cancelled")
            .toFileSystemExceptionForFtp("/remote/file.bin")
        assertTrue(ftpCancelled is InterruptedIOException)
    }
}
