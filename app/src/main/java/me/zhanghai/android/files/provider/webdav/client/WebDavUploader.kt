/*
 * Copyright (c) 2026 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.webdav.client

import at.bitfire.dav4jvm.DavCollection
import at.bitfire.dav4jvm.DavResource
import at.bitfire.dav4jvm.Response
import at.bitfire.dav4jvm.exception.DavException
import at.bitfire.dav4jvm.exception.HttpException
import at.bitfire.dav4jvm.property.webdav.GetContentLength
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.LinkOption
import java8.nio.file.OpenOption
import java8.nio.file.Path
import java8.nio.file.StandardOpenOption
import java8.nio.file.attribute.BasicFileAttributes
import me.zhanghai.android.files.provider.common.CopyOptions
import me.zhanghai.android.files.provider.common.LocalWatchService
import me.zhanghai.android.files.provider.common.newByteChannel
import me.zhanghai.android.files.provider.common.newInputStream
import me.zhanghai.android.files.provider.common.readAttributes
import me.zhanghai.android.files.provider.common.skipFully
import me.zhanghai.android.files.provider.webdav.WebDavPath
import me.zhanghai.android.files.provider.webdav.toFileSystemException
import okhttp3.Call
import okhttp3.Headers
import okhttp3.HttpUrl
import okhttp3.MediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okio.BufferedSink
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.net.HttpURLConnection
import java.nio.channels.ClosedByInterruptException
import java.util.Locale
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

internal object WebDavUploader {
    private const val STREAM_BUFFER_SIZE = 256 * 1024
    private const val PART_UPLOAD_THRESHOLD_BYTES = 256L * 1024L
    private const val PART_FILE_SUFFIX = ".mfpart"
    internal const val NEXTCLOUD_CHUNKED_THRESHOLD_BYTES = 16L * 1024L * 1024L
    internal const val NEXTCLOUD_DEFAULT_CHUNK_SIZE_BYTES = 10L * 1024L * 1024L
    internal const val NEXTCLOUD_MAX_CHUNKS = 10_000
    private const val ASSEMBLY_READ_TIMEOUT_SECONDS = 300L

    private data class ChunkedUploadKey(
        val sourceUri: String,
        val targetUri: String
    )

    private data class ChunkedUploadState(
        val authority: Authority,
        val sourceSize: Long,
        val sourceLastModifiedMillis: Long,
        val uploadFolderUrl: HttpUrl,
        val destinationUrl: HttpUrl
    )

    private val chunkedUploadSupported = ConcurrentHashMap<Authority, Boolean>()
    private val resumableChunkedUploads = ConcurrentHashMap<ChunkedUploadKey, ChunkedUploadState>()

    private val cleanupExecutor = Executors.newCachedThreadPool { runnable ->
        Thread(runnable, "WebDavUploadCleanup").apply { isDaemon = true }
    }

    internal fun clearAuthorityState(authority: Authority) {
        chunkedUploadSupported.remove(authority)
        val iterator = resumableChunkedUploads.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next()
            if (entry.value.authority == authority) {
                iterator.remove()
            }
        }
    }

    internal fun discardResumable(source: Path, target: Path) {
        val key = ChunkedUploadKey(source.toUri().toString(), target.toUri().toString())
        val state = resumableChunkedUploads.remove(key) ?: return
        scheduleDeleteUploadFolder(state.authority, state.uploadFolderUrl, state.destinationUrl)
    }

    internal fun parseNextcloudUploadsRoot(targetUrl: HttpUrl): HttpUrl? {
        val segments = targetUrl.encodedPathSegments
        for (i in 0..segments.size - 5) {
            if (segments[i] == "remote.php"
                && segments[i + 1] == "dav"
                && segments[i + 2] == "files"
                && segments[i + 3].isNotEmpty()
            ) {
                val davUser = segments[i + 3]
                val builder = HttpUrl.Builder()
                    .scheme(targetUrl.scheme)
                    .host(targetUrl.host)
                    .port(targetUrl.port)
                for (j in 0 until i) {
                    if (segments[j].isNotEmpty()) {
                        builder.addEncodedPathSegment(segments[j])
                    }
                }
                builder.addEncodedPathSegment("remote.php")
                builder.addEncodedPathSegment("dav")
                builder.addEncodedPathSegment("uploads")
                builder.addEncodedPathSegment(davUser)
                return builder.build()
            }
        }
        return null
    }

    internal fun computeNextcloudChunkSize(totalSize: Long): Long {
        if (totalSize <= 0L) {
            return NEXTCLOUD_DEFAULT_CHUNK_SIZE_BYTES
        }
        val minChunkSize = (totalSize + NEXTCLOUD_MAX_CHUNKS - 1) / NEXTCLOUD_MAX_CHUNKS
        return maxOf(NEXTCLOUD_DEFAULT_CHUNK_SIZE_BYTES, minChunkSize)
    }

    internal fun formatNextcloudChunkName(oneBasedIndex: Int): String {
        require(oneBasedIndex in 1..NEXTCLOUD_MAX_CHUNKS) {
            "Chunk index $oneBasedIndex out of range 1..$NEXTCLOUD_MAX_CHUNKS"
        }
        return String.format(Locale.ROOT, "%05d", oneBasedIndex)
    }

    @Throws(IOException::class)
    fun uploadFromSource(
        source: Path,
        target: WebDavPath,
        size: Long,
        copyOptions: CopyOptions
    ): Boolean {
        if (size < 0L) {
            return false
        }
        if (!copyOptions.replaceExisting) {
            val existing = try {
                Client.findPropertiesOrNull(target, true)
            } catch (e: DavException) {
                throw e.toFileSystemException(target.toString())
            }
            if (existing != null) {
                throw FileAlreadyExistsException(target.toString())
            }
        }

        val openOptions = if (copyOptions.noFollowLinks) {
            arrayOf(LinkOption.NOFOLLOW_LINKS)
        } else {
            emptyArray()
        }
        val sourceLastModifiedMillis = try {
            source.readAttributes(BasicFileAttributes::class.java, *openOptions)
                .lastModifiedTime()
                .toMillis()
        } catch (e: IOException) {
            0L
        }

        val httpClient = Client.getHttpClient(target.authority)
        val uploadsRoot = if (size >= NEXTCLOUD_CHUNKED_THRESHOLD_BYTES
            && chunkedUploadSupported[target.authority] != false
        ) {
            parseNextcloudUploadsRoot(target.url)
        } else {
            null
        }
        if (uploadsRoot != null) {
            val uploaded = tryNextcloudChunkedUpload(
                httpClient, source, target, uploadsRoot, size, sourceLastModifiedMillis,
                copyOptions, openOptions
            )
            if (uploaded) {
                return true
            }
        }

        uploadWithRepeatablePut(httpClient, source, target, size, copyOptions, openOptions)
        return true
    }

    @Throws(IOException::class)
    private fun tryNextcloudChunkedUpload(
        httpClient: OkHttpClient,
        source: Path,
        target: WebDavPath,
        uploadsRoot: HttpUrl,
        totalSize: Long,
        sourceLastModifiedMillis: Long,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ): Boolean {
        val key = ChunkedUploadKey(source.toUri().toString(), target.toUri().toString())
        val existingState = resumableChunkedUploads[key]
        var uploadFolderUrl: HttpUrl? = null
        val existingChunks = mutableMapOf<String, Long>()

        if (existingState != null) {
            if (existingState.sourceSize == totalSize
                && existingState.sourceLastModifiedMillis == sourceLastModifiedMillis
            ) {
                val probed = probeExistingChunks(httpClient, existingState.uploadFolderUrl)
                if (probed != null) {
                    uploadFolderUrl = existingState.uploadFolderUrl
                    existingChunks.putAll(probed)
                } else {
                    resumableChunkedUploads.remove(key)
                }
            } else {
                resumableChunkedUploads.remove(key)
                scheduleDeleteUploadFolder(
                    existingState.authority, existingState.uploadFolderUrl,
                    existingState.destinationUrl
                )
            }
        }

        if (uploadFolderUrl == null) {
            val uploadId = "mf-${UUID.randomUUID()}"
            val candidateFolderUrl = uploadsRoot.newBuilder()
                .addPathSegment(uploadId)
                .build()
            try {
                DavResource(httpClient, candidateFolderUrl).mkCol(
                    null,
                    "MKCOL",
                    Headers.headersOf("Destination", target.url.toString())
                ) {}
                chunkedUploadSupported[target.authority] = true
                uploadFolderUrl = candidateFolderUrl
            } catch (e: HttpException) {
                if (e.code == HttpURLConnection.HTTP_NOT_FOUND
                    || e.code == HttpURLConnection.HTTP_BAD_METHOD
                    || e.code == HttpURLConnection.HTTP_FORBIDDEN
                    || e.code == HttpURLConnection.HTTP_NOT_IMPLEMENTED
                ) {
                    chunkedUploadSupported[target.authority] = false
                    return false
                }
                throw e.toFileSystemException(target.toString())
            } catch (e: DavException) {
                throw e.toFileSystemException(target.toString())
            }
            resumableChunkedUploads[key] = ChunkedUploadState(
                target.authority, totalSize, sourceLastModifiedMillis, uploadFolderUrl, target.url
            )
        }

        val chunkSize = computeNextcloudChunkSize(totalSize)
        var offset = 0L
        var chunkIndex = 1
        try {
            while (offset < totalSize) {
                if (Thread.interrupted()) {
                    throw InterruptedIOException()
                }
                val thisChunkSize = minOf(chunkSize, totalSize - offset)
                val chunkName = formatNextcloudChunkName(chunkIndex)
                if (existingChunks[chunkName] == thisChunkSize) {
                    copyOptions.progressListener?.invoke(thisChunkSize)
                } else {
                    val chunkUrl = uploadFolderUrl.newBuilder()
                        .addPathSegment(chunkName)
                        .build()
                    val chunkHeaders = mapOf(
                        "Destination" to target.url.toString(),
                        "OC-Total-Length" to totalSize.toString()
                    )
                    executeRepeatablePut(
                        httpClient, chunkUrl, source, offset, thisChunkSize, openOptions,
                        chunkHeaders, copyOptions.progressIntervalMillis,
                        copyOptions.progressListener
                    )
                }
                offset += thisChunkSize
                chunkIndex++
            }

            val dotFileUrl = uploadFolderUrl.newBuilder()
                .addPathSegment(".file")
                .build()
            val lastModifiedSeconds = if (sourceLastModifiedMillis > 0L) {
                sourceLastModifiedMillis / 1000L
            } else {
                null
            }
            assembleNextcloudChunks(
                httpClient, dotFileUrl, target.url, totalSize, copyOptions.replaceExisting,
                lastModifiedSeconds
            )
            resumableChunkedUploads.remove(key)
            Client.onExternalEntryCreated(target)
            return true
        } catch (e: InterruptedIOException) {
            resumableChunkedUploads.remove(key)
            scheduleDeleteUploadFolder(target.authority, uploadFolderUrl, target.url)
            throw e
        } catch (e: DavException) {
            val mapped = e.toFileSystemException(target.toString())
            if (mapped is InterruptedIOException) {
                resumableChunkedUploads.remove(key)
                scheduleDeleteUploadFolder(target.authority, uploadFolderUrl, target.url)
            }
            throw mapped
        }
    }

    private fun probeExistingChunks(
        httpClient: OkHttpClient,
        uploadFolderUrl: HttpUrl
    ): Map<String, Long>? {
        val chunks = mutableMapOf<String, Long>()
        return try {
            DavCollection(httpClient, uploadFolderUrl).propfind(1, GetContentLength.NAME) {
                response, relation ->
                if (relation == Response.HrefRelation.MEMBER && response.isSuccess()) {
                    val name = response.hrefName()
                    val contentLength = response[GetContentLength::class.java]?.contentLength
                    if (contentLength != null) {
                        chunks[name] = contentLength
                    }
                }
            }
            chunks
        } catch (e: Exception) {
            null
        }
    }

    @Throws(DavException::class, IOException::class)
    private fun assembleNextcloudChunks(
        httpClient: OkHttpClient,
        dotFileUrl: HttpUrl,
        destinationUrl: HttpUrl,
        totalSize: Long,
        overwrite: Boolean,
        lastModifiedSeconds: Long?
    ) {
        val assemblyClient = httpClient.newBuilder()
            .readTimeout(ASSEMBLY_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .build()
        val resource = DavResource(assemblyClient, dotFileUrl)
        val requestBuilder = Request.Builder()
            .method("MOVE", null)
            .header("Content-Length", "0")
            .header("Destination", destinationUrl.toString())
            .header("Overwrite", if (overwrite) "T" else "F")
            .header("OC-Total-Length", totalSize.toString())
        if (lastModifiedSeconds != null) {
            requestBuilder.header("X-OC-MTime", lastModifiedSeconds.toString())
        }
        val activeCall = AtomicReference<Call?>(null)
        resource.followRedirectsCompat {
            if (Thread.interrupted()) {
                throw InterruptedIOException()
            }
            val call = assemblyClient.newCall(requestBuilder.url(resource.location).build())
            activeCall.set(call)
            try {
                call.execute()
            } finally {
                activeCall.set(null)
            }
        }.use { response ->
            resource.checkStatusCompat(response)
            if (response.code == DavResource.HTTP_MULTISTATUS) {
                throw HttpException(response)
            }
        }
    }

    @Throws(IOException::class)
    private fun uploadWithRepeatablePut(
        httpClient: OkHttpClient,
        source: Path,
        target: WebDavPath,
        size: Long,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ) {
        val partPath = if (size >= PART_UPLOAD_THRESHOLD_BYTES) buildPartPath(target) else null
        var highWaterMark = 0L
        fun createAttemptProgressListener(): ((Long) -> Unit)? {
            val baseListener = copyOptions.progressListener ?: return null
            var attemptBytes = 0L
            return { delta ->
                attemptBytes += delta
                if (attemptBytes > highWaterMark) {
                    val netDelta = attemptBytes - highWaterMark
                    highWaterMark = attemptBytes
                    baseListener(netDelta)
                }
            }
        }
        if (partPath != null) {
            val uploadedToPart = try {
                executeRepeatablePut(
                    httpClient, partPath.url, source, 0L, size, openOptions, emptyMap(),
                    copyOptions.progressIntervalMillis, createAttemptProgressListener()
                )
                true
            } catch (e: HttpException) {
                if (e.code == HttpURLConnection.HTTP_BAD_REQUEST
                    || e.code == HttpURLConnection.HTTP_FORBIDDEN
                    || e.code == HttpURLConnection.HTTP_BAD_METHOD
                    || e.code == 422
                ) {
                    // Server may reject hidden dotfiles; fall back to direct PUT to target.
                    false
                } else {
                    tryDeleteQuietly(httpClient, partPath.url)
                    throw e.toFileSystemException(target.toString())
                }
            } catch (e: DavException) {
                tryDeleteQuietly(httpClient, partPath.url)
                throw e.toFileSystemException(target.toString())
            } catch (e: IOException) {
                tryDeleteQuietly(httpClient, partPath.url)
                throw e
            }
            if (uploadedToPart) {
                try {
                    promotePartFile(partPath, target, copyOptions.replaceExisting)
                } catch (e: IOException) {
                    tryDeleteQuietly(httpClient, partPath.url)
                    throw e
                }
                return
            }
        }

        try {
            executeRepeatablePut(
                httpClient, target.url, source, 0L, size, openOptions, emptyMap(),
                copyOptions.progressIntervalMillis, createAttemptProgressListener()
            )
            Client.onExternalEntryCreated(target)
        } catch (e: DavException) {
            throw e.toFileSystemException(target.toString())
        }
    }

    @Throws(IOException::class)
    private fun promotePartFile(
        partPath: WebDavPath,
        target: WebDavPath,
        replaceExisting: Boolean
    ) {
        try {
            Client.move(partPath, target, replaceExisting)
        } catch (e: DavException) {
            val mapped = e.toFileSystemException(partPath.toString(), target.toString())
            if (!replaceExisting || mapped is InterruptedIOException) {
                throw mapped
            }
            // Some servers reject MOVE with Overwrite: T when destination exists.
            try {
                Client.delete(target)
            } catch (deleteException: DavException) {
                // Ignore if already absent; let the subsequent MOVE surface real errors.
            }
            try {
                Client.move(partPath, target, false)
            } catch (e2: DavException) {
                throw e2.toFileSystemException(partPath.toString(), target.toString())
            }
        }
    }

    @Throws(DavException::class, IOException::class)
    private fun executeRepeatablePut(
        httpClient: OkHttpClient,
        url: HttpUrl,
        source: Path,
        offset: Long,
        length: Long,
        openOptions: Array<LinkOption>,
        headers: Map<String, String>,
        progressIntervalMillis: Long,
        progressListener: ((Long) -> Unit)?
    ) {
        val resource = DavResource(httpClient, url)
        val activeCall = AtomicReference<Call?>(null)
        val requestBody: RequestBody = if (length == 0L) {
            progressListener?.invoke(0L)
            byteArrayOf().toRequestBody()
        } else {
            PathSliceRequestBody(
                source, offset, length, openOptions, progressIntervalMillis, progressListener,
                activeCall
            )
        }
        resource.followRedirectsCompat {
            if (Thread.interrupted()) {
                throw InterruptedIOException()
            }
            val builder = Request.Builder()
                .put(requestBody)
                .url(resource.location)
            for ((key, value) in headers) {
                builder.header(key, value)
            }
            val call = httpClient.newCall(builder.build())
            activeCall.set(call)
            try {
                call.execute()
            } finally {
                activeCall.set(null)
            }
        }.use { response ->
            resource.checkStatusCompat(response)
        }
    }

    private fun buildPartPath(target: WebDavPath): WebDavPath? {
        val fileName = target.fileName?.toString() ?: return null
        val partName = ".$fileName$PART_FILE_SUFFIX"
        if (partName.toByteArray(Charsets.UTF_8).size > 255) {
            return null
        }
        return target.resolveSibling(partName)
    }

    private fun tryDeleteQuietly(httpClient: OkHttpClient, url: HttpUrl) {
        try {
            DavResource(httpClient, url).delete {}
        } catch (e: Exception) {
            // Best-effort cleanup of staging file.
        }
    }

    private fun scheduleDeleteUploadFolder(
        authority: Authority,
        uploadFolderUrl: HttpUrl,
        destinationUrl: HttpUrl
    ) {
        cleanupExecutor.execute {
            try {
                val httpClient = Client.getHttpClient(authority)
                DavResource(httpClient, uploadFolderUrl).delete(
                    headers = mapOf("Destination" to destinationUrl.toString())
                ) {}
            } catch (e: Exception) {
                // Best-effort cleanup of Nextcloud upload directory.
            }
        }
    }

    private class PathSliceRequestBody(
        private val source: Path,
        private val offset: Long,
        private val length: Long,
        private val openOptions: Array<LinkOption>,
        private val progressIntervalMillis: Long,
        private val progressListener: ((Long) -> Unit)?,
        private val activeCall: AtomicReference<Call?>
    ) : RequestBody() {
        @Volatile
        private var maxReportedBytes = 0L

        override fun contentType(): MediaType? = null

        override fun contentLength(): Long = length

        override fun isOneShot(): Boolean = false

        @Throws(IOException::class)
        override fun writeTo(sink: BufferedSink) {
            val buffer = ByteArray(STREAM_BUFFER_SIZE)
            var written = 0L
            var remaining = length
            var pendingProgress = 0L
            var lastProgressMillis = System.currentTimeMillis()
            try {
                openSourceAtOffset().use { inputStream ->
                    while (remaining > 0L) {
                        if (Thread.interrupted()) {
                            activeCall.get()?.cancel()
                            throw InterruptedIOException()
                        }
                        val toRead = minOf(buffer.size.toLong(), remaining).toInt()
                        val readSize = inputStream.read(buffer, 0, toRead)
                        if (readSize == -1) {
                            throw IOException(
                                "Unexpected end of stream while uploading (expected $length bytes, got $written)"
                            )
                        }
                        sink.write(buffer, 0, readSize)
                        written += readSize.toLong()
                        remaining -= readSize.toLong()
                        val newlyUploaded = written - maxReportedBytes
                        if (newlyUploaded > 0L) {
                            maxReportedBytes = written
                            pendingProgress += newlyUploaded
                            val now = System.currentTimeMillis()
                            if (progressListener != null
                                && now >= lastProgressMillis + progressIntervalMillis
                            ) {
                                progressListener.invoke(pendingProgress)
                                pendingProgress = 0L
                                lastProgressMillis = now
                            }
                        }
                    }
                    sink.flush()
                    if (pendingProgress > 0L) {
                        progressListener?.invoke(pendingProgress)
                    }
                }
            } catch (e: ClosedByInterruptException) {
                activeCall.get()?.cancel()
                throw InterruptedIOException().apply { initCause(e) }
            } catch (e: InterruptedIOException) {
                activeCall.get()?.cancel()
                throw e
            }
        }

        @Throws(IOException::class)
        private fun openSourceAtOffset(): InputStream {
            if (offset <= 0L) {
                return source.newInputStream(*openOptions)
            }
            val channelOptions = mutableSetOf<OpenOption>(StandardOpenOption.READ).apply {
                addAll(openOptions)
            }
            val channel = try {
                source.newByteChannel(channelOptions)
            } catch (e: InterruptedIOException) {
                throw e
            } catch (e: ClosedByInterruptException) {
                throw InterruptedIOException().apply { initCause(e) }
            } catch (e: IOException) {
                null
            } catch (e: UnsupportedOperationException) {
                null
            }
            if (channel != null) {
                try {
                    channel.position(offset)
                    return channel.newInputStream()
                } catch (e: InterruptedIOException) {
                    try {
                        channel.close()
                    } catch (e2: IOException) {
                        e.addSuppressed(e2)
                    }
                    throw e
                } catch (e: ClosedByInterruptException) {
                    try {
                        channel.close()
                    } catch (e2: IOException) {
                        e.addSuppressed(e2)
                    }
                    throw InterruptedIOException().apply { initCause(e) }
                } catch (e: IOException) {
                    try {
                        channel.close()
                    } catch (e2: IOException) {
                        e.addSuppressed(e2)
                    }
                }
            }
            val inputStream = source.newInputStream(*openOptions)
            try {
                inputStream.skipFully(offset)
                return inputStream
            } catch (t: Throwable) {
                try {
                    inputStream.close()
                } catch (e: IOException) {
                    t.addSuppressed(e)
                }
                if (t is ClosedByInterruptException) {
                    throw InterruptedIOException().apply { initCause(t) }
                }
                throw t
            }
        }
    }
}
