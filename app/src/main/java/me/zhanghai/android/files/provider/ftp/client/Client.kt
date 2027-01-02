/*
 * Copyright (c) 2022 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.ftp.client

import java8.nio.file.Path as Java8Path
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.chrono.IsoChronology
import java.time.format.DateTimeFormatter
import java.util.Collections
import java.util.Locale
import java.util.WeakHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java8.nio.channels.SeekableByteChannel
import me.zhanghai.android.files.provider.common.AbortableOutputStream
import me.zhanghai.android.files.provider.common.DelegateInputStream
import me.zhanghai.android.files.provider.common.DelegateOutputStream
import me.zhanghai.android.files.provider.common.LocalWatchService
import me.zhanghai.android.files.provider.common.NotifyEntryModifiedOutputStream
import me.zhanghai.android.files.provider.common.NotifyEntryModifiedSeekableByteChannel
import org.apache.commons.net.ftp.FTPClient
import org.apache.commons.net.ftp.FTPClientConfig
import org.apache.commons.net.ftp.FTPCmd
import org.apache.commons.net.ftp.FTPFile
import org.apache.commons.net.ftp.FTPReply
import org.apache.commons.net.ftp.FTPSClient

object Client {
    private const val CONNECT_TIMEOUT_MILLIS = 15_000
    private const val SOCKET_TIMEOUT_MILLIS = 30_000
    private const val DATA_TIMEOUT_MILLIS = 60_000L
    private const val CONTROL_KEEP_ALIVE_SECONDS = 60L
    private const val CONTROL_KEEP_ALIVE_REPLY_TIMEOUT_SECONDS = 10L
    private const val TRANSFER_BUFFER_SIZE = 256 * 1024
    private const val DATA_SOCKET_BUFFER_SIZE = 512 * 1024
    private const val MAX_IDLE_CLIENTS_PER_AUTHORITY = 4
    private const val IDLE_CLIENT_TIMEOUT_NANOS = 60_000_000_000L
    private const val IDLE_EVICTION_INTERVAL_SECONDS = 30L

    private val TIMESTAMP_FORMATTER =
        DateTimeFormatter.ofPattern("yyyyMMddHHmmss", Locale.ROOT)
            .withChronology(IsoChronology.INSTANCE)
            .withZone(ZoneOffset.UTC)

    @Volatile
    lateinit var authenticator: Authenticator

    private data class PooledClient(
        val client: FTPClient,
        val idleSinceNanos: Long
    )

    private val clientPool = mutableMapOf<Authority, ArrayDeque<PooledClient>>()

    private val directoryFilesCache = Collections.synchronizedMap(WeakHashMap<Path, FTPFile>())

    private val cleanupExecutor = Executors.newSingleThreadScheduledExecutor { runnable ->
        Thread(runnable, "FtpClient-Cleanup").apply { isDaemon = true }
    }

    init {
        cleanupExecutor.scheduleWithFixedDelay(
            ::evictIdleClients,
            IDLE_EVICTION_INTERVAL_SECONDS,
            IDLE_EVICTION_INTERVAL_SECONDS,
            TimeUnit.SECONDS
        )
    }

    private fun evictIdleClients() {
        val now = System.nanoTime()
        val expired = mutableListOf<FTPClient>()
        synchronized(clientPool) {
            val iterator = clientPool.entries.iterator()
            while (iterator.hasNext()) {
                val queue = iterator.next().value
                while (queue.isNotEmpty() &&
                    now - queue.first().idleSinceNanos >= IDLE_CLIENT_TIMEOUT_NANOS
                ) {
                    expired += queue.removeFirst().client
                }
                if (queue.isEmpty()) {
                    iterator.remove()
                }
            }
        }
        for (client in expired) {
            closeClient(client)
        }
    }

    fun disconnect(authority: Authority) {
        val removed = synchronized(clientPool) {
            clientPool.remove(authority)?.map { it.client }.orEmpty()
        }
        synchronized(directoryFilesCache) {
            directoryFilesCache.keys.removeAll { it.authority == authority }
        }
        if (removed.isNotEmpty()) {
            cleanupExecutor.execute {
                for (client in removed) {
                    closeClient(client)
                }
            }
        }
    }

    @Throws(IOException::class)
    private fun acquireClient(authority: Authority): FTPClient {
        while (true) {
            val client = acquireClientUnchecked(authority) ?: break
            if (!client.isConnected) {
                closeClientAsync(client)
                continue
            }
            val isAlive = try {
                client.sendNoOp()
            } catch (e: IOException) {
                e.printStackTrace()
                false
            }
            if (!isAlive) {
                closeClientAsync(client)
                continue
            }
            return client
        }
        return createClient(authority)
    }

    private fun acquireClientUnchecked(authority: Authority): FTPClient? {
        val now = System.nanoTime()
        val expired = mutableListOf<FTPClient>()
        val selected = synchronized(clientPool) {
            val queue = clientPool[authority] ?: return null
            while (queue.isNotEmpty() &&
                now - queue.first().idleSinceNanos >= IDLE_CLIENT_TIMEOUT_NANOS
            ) {
                expired += queue.removeFirst().client
            }
            val pooled = queue.removeLastOrNull()
            if (queue.isEmpty()) {
                clientPool -= authority
            }
            pooled?.client
        }
        if (expired.isNotEmpty()) {
            cleanupExecutor.execute {
                for (client in expired) {
                    closeClient(client)
                }
            }
        }
        return selected
    }

    @Throws(IOException::class)
    private fun createClient(authority: Authority): FTPClient {
        val password = authenticator.getPassword(authority)
            ?: throw IOException("No password found for $authority")
        return authority.protocol.createClient().apply {
            configure(FTPClientConfig(""))
            connectTimeout = CONNECT_TIMEOUT_MILLIS
            defaultTimeout = SOCKET_TIMEOUT_MILLIS
            setDataTimeout(Duration.ofMillis(DATA_TIMEOUT_MILLIS))
            setControlKeepAliveTimeout(Duration.ofSeconds(CONTROL_KEEP_ALIVE_SECONDS))
            setControlKeepAliveReplyTimeout(
                Duration.ofSeconds(CONTROL_KEEP_ALIVE_REPLY_TIMEOUT_SECONDS)
            )
            bufferSize = TRANSFER_BUFFER_SIZE
            setSendDataSocketBufferSize(DATA_SOCKET_BUFFER_SIZE)
            setReceieveDataSocketBufferSize(DATA_SOCKET_BUFFER_SIZE)
            // This has to be set before connect().
            controlEncoding = authority.encoding
            listHiddenFiles = true
            connect(authority.host, authority.port)
            try {
                soTimeout = SOCKET_TIMEOUT_MILLIS
                keepAlive = true
                tcpNoDelay = true
                if (!FTPReply.isPositiveCompletion(replyCode)) {
                    throwNegativeReplyCodeException()
                }
                if (!login(authority.username, password)) {
                    throwNegativeReplyCodeException()
                }
            } catch (t: Throwable) {
                disconnectQuietly(this)
                throw t
            }
            // This has to be called after connect() despite being entirely local.
            if (authority.mode == Mode.PASSIVE) {
                enterLocalPassiveMode()
            }
            try {
                if (this is FTPSClient) {
                    // @see https://datatracker.ietf.org/doc/html/rfc4217#section-9
                    execPBSZ(0)
                    execPROT("P")
                }
                if (!setFileType(FTPClient.BINARY_FILE_TYPE)) {
                    throwNegativeReplyCodeException()
                }
            } catch (t: Throwable) {
                closeClient(this)
                throw t
            }
        }
    }

    private fun releaseClient(authority: Authority, client: FTPClient) {
        client.restartOffset = 0L
        if (!client.isConnected) {
            closeClientAsync(client)
            return
        }
        val evicted = synchronized(clientPool) {
            val queue = clientPool.getOrPut(authority) { ArrayDeque() }
            queue.addLast(PooledClient(client, System.nanoTime()))
            if (queue.size > MAX_IDLE_CLIENTS_PER_AUTHORITY) {
                queue.removeFirst().client
            } else {
                null
            }
        }
        if (evicted != null) {
            closeClientAsync(evicted)
        }
    }

    private fun closeClientAsync(client: FTPClient) {
        cleanupExecutor.execute { closeClient(client) }
    }

    private fun closeClient(client: FTPClient) {
        try {
            if (client.isConnected) {
                client.logout()
            }
        } catch (_: Throwable) {
        }
        disconnectQuietly(client)
    }

    private fun disconnectQuietly(client: FTPClient) {
        try {
            client.disconnect()
        } catch (_: Throwable) {
        }
    }

    private inline fun <R> useClient(authority: Authority, block: (FTPClient) -> R): R {
        val client = acquireClient(authority)
        var keepClient = false
        try {
            return block(client).also { keepClient = true }
        } catch (e: NegativeReplyCodeException) {
            keepClient = true
            throw e
        } finally {
            if (keepClient) {
                releaseClient(authority, client)
            } else {
                closeClientAsync(client)
            }
        }
    }

    @Throws(IOException::class)
    fun createDirectory(path: Path) {
        useClient(path.authority) { client ->
            if (!client.makeDirectory(path.remotePath)) {
                client.throwNegativeReplyCodeException()
            }
        }
        LocalWatchService.onEntryCreated(path as Java8Path)
    }

    @Throws(IOException::class)
    fun createFile(path: Path) {
        storeFile(path).close()
        LocalWatchService.onEntryCreated(path as Java8Path)
    }

    @Throws(IOException::class)
    fun delete(path: Path) {
        val file = listFile(path, true)
        delete(path, file.isDirectory)
    }

    @Throws(IOException::class)
    fun delete(path: Path, isDirectory: Boolean) {
        if (isDirectory) {
            deleteDirectory(path)
        } else {
            deleteFile(path)
        }
    }

    @Throws(IOException::class)
    fun deleteFile(path: Path) {
        useClient(path.authority) { client ->
            if (!client.deleteFile(path.remotePath)) {
                client.throwNegativeReplyCodeException()
            }
        }
        directoryFilesCache -= path
        LocalWatchService.onEntryDeleted(path as Java8Path)
    }

    @Throws(IOException::class)
    fun deleteDirectory(path: Path) {
        useClient(path.authority) { client ->
            if (!client.removeDirectory(path.remotePath)) {
                client.throwNegativeReplyCodeException()
            }
        }
        directoryFilesCache -= path
        LocalWatchService.onEntryDeleted(path as Java8Path)
    }

    @Throws(IOException::class)
    fun renameFile(source: Path, target: Path) {
        if (source.authority != target.authority) {
            throw IOException("Paths aren't on the same authority")
        }
        useClient(source.authority) { client ->
            if (!client.rename(source.remotePath, target.remotePath)) {
                client.throwNegativeReplyCodeException()
            }
        }
        directoryFilesCache -= source
        directoryFilesCache -= target
        LocalWatchService.onEntryDeleted(source as Java8Path)
        LocalWatchService.onEntryCreated(target as Java8Path)
    }

    @Throws(IOException::class)
    fun retrieveFile(path: Path): InputStream {
        val authority = path.authority
        val client = acquireClient(authority)
        val inputStream = try {
            client.restartOffset = 0L
            client.retrieveFileStream(path.remotePath) ?: client.throwNegativeReplyCodeException()
        } catch (t: Throwable) {
            if (t is NegativeReplyCodeException) {
                releaseClient(authority, client)
            } else {
                closeClientAsync(client)
            }
            throw t
        }
        return CompletePendingCommandInputStream(inputStream, authority, client)
    }

    @Throws(IOException::class)
    fun listDirectory(path: Path): List<Path> {
        useClient(path.authority) { client ->
            val files = client.mlistDirCompat(path.remotePath)
                ?: client.throwNegativeReplyCodeException()
            return files.mapNotNull { file ->
                if (file.name == "." || file.name == "..") {
                    return@mapNotNull null
                }
                path.resolve(file.name).also { directoryFilesCache[it] = file }
            }
        }
    }

    @Throws(IOException::class)
    fun listFileOrNull(path: Path, noFollowLinks: Boolean): FTPFile? =
        try {
            listFile(path, noFollowLinks)
        } catch (e: NegativeReplyCodeException) {
            null
        }

    @Throws(IOException::class)
    fun listFile(path: Path, noFollowLinks: Boolean): FTPFile {
        val file = listFileNoFollowLinks(path, noFollowLinks)
        if (!file.isSymbolicLink || noFollowLinks) {
            return file
        }
        val targetString = file.link ?: throw IOException("FTPFile.getLink() returned null: $file")
        val target = path.resolve(targetString)
        return listFileNoFollowLinks(target, false)
    }

    @Throws(IOException::class)
    private fun listFileNoFollowLinks(path: Path, preserveCacheForSymbolicLink: Boolean): FTPFile {
        synchronized(directoryFilesCache) {
            directoryFilesCache[path]?.let {
                if (!(it.isSymbolicLink && preserveCacheForSymbolicLink)) {
                    directoryFilesCache -= path
                }
                return it
            }
        }
        useClient(path.authority) { client ->
            return client.mlistFileCompat(path.remotePath)
                ?: client.throwNegativeReplyCodeException()
        }
    }

    @Throws(IOException::class)
    fun openByteChannel(
        path: Path,
        isAppend: Boolean,
        isWritable: Boolean
    ): SeekableByteChannel {
        val authority = path.authority
        val client = acquireClient(authority)
        val hasRest = try {
            client.hasFeature(FTPCmd.REST)
        } catch (t: Throwable) {
            closeClientAsync(client)
            throw t
        }
        if (!hasRest) {
            releaseClient(authority, client)
            throw IOException("Missing feature ${FTPCmd.REST.command}")
        }
        val channel = FileByteChannel(
            client = client,
            releaseClient = { ftpClient, broken ->
                if (broken) {
                    closeClientAsync(ftpClient)
                } else {
                    releaseClient(authority, ftpClient)
                }
            },
            invalidateCache = { directoryFilesCache -= path },
            path = path.remotePath,
            isAppend = isAppend
        )
        return if (isWritable) {
            NotifyEntryModifiedSeekableByteChannel(channel, path as Java8Path)
        } else {
            channel
        }
    }

    @Throws(IOException::class)
    fun setLastModifiedTime(path: Path, lastModifiedTime: Instant) {
        val lastModifiedTimeString = TIMESTAMP_FORMATTER.format(lastModifiedTime)
        useClient(path.authority) { client ->
            if (!client.setModificationTimeCompat(path.remotePath, lastModifiedTimeString)) {
                client.throwNegativeReplyCodeException()
            }
        }
        directoryFilesCache -= path
        LocalWatchService.onEntryModified(path as Java8Path)
    }

    @Throws(IOException::class)
    fun storeFile(path: Path, appendOffset: Long = 0L): OutputStream {
        val authority = path.authority
        val client = acquireClient(authority)
        val outputStream = try {
            if (appendOffset > 0L) {
                val restStream = if (client.hasFeature(FTPCmd.REST)) {
                    client.restartOffset = appendOffset
                    client.storeFileStream(path.remotePath)
                } else {
                    null
                }
                if (restStream != null) {
                    restStream
                } else {
                    client.restartOffset = 0L
                    client.appendFileStream(path.remotePath)
                        ?: client.throwNegativeReplyCodeException()
                }
            } else {
                client.restartOffset = 0L
                client.storeFileStream(path.remotePath)
                    ?: client.throwNegativeReplyCodeException()
            }
        } catch (t: Throwable) {
            client.restartOffset = 0L
            if (t is NegativeReplyCodeException) {
                releaseClient(authority, client)
            } else {
                closeClientAsync(client)
            }
            throw t
        }
        directoryFilesCache -= path
        return NotifyEntryModifiedOutputStream(
            CompletePendingCommandOutputStream(outputStream, authority, client, path),
            path as Java8Path
        )
    }

    interface Path {
        val authority: Authority
        val remotePath: String
        fun resolve(other: String): Path
    }

    private class CompletePendingCommandInputStream(
        inputStream: InputStream,
        private val authority: Authority,
        private val client: FTPClient
    ) : DelegateInputStream(inputStream) {
        private val closed = AtomicBoolean(false)
        @Volatile
        private var eofReached = false

        @Throws(IOException::class)
        override fun read(): Int {
            val result = super.read()
            if (result == -1) {
                eofReached = true
            }
            return result
        }

        @Throws(IOException::class)
        override fun read(b: ByteArray): Int {
            val result = super.read(b)
            if (result == -1) {
                eofReached = true
            }
            return result
        }

        @Throws(IOException::class)
        override fun read(b: ByteArray, off: Int, len: Int): Int {
            val result = super.read(b, off, len)
            if (result == -1) {
                eofReached = true
            }
            return result
        }

        @Throws(IOException::class)
        override fun close() {
            if (!closed.compareAndSet(false, true)) {
                return
            }
            var broken = false
            try {
                super.close()
                if (Thread.currentThread().isInterrupted) {
                    broken = true
                } else if (!client.completePendingCommand()) {
                    broken = true
                    val replyException = client.createNegativeReplyCodeException()
                    if (eofReached) {
                        throw replyException
                    }
                    // Stream was closed before reaching EOF (e.g. image header decoding); tolerate
                    // the negative reply while still discarding the client so the pool stays clean.
                    replyException.printStackTrace()
                }
            } catch (e: IOException) {
                broken = true
                throw e
            } finally {
                if (broken) {
                    closeClientAsync(client)
                } else {
                    releaseClient(authority, client)
                }
            }
        }
    }

    private class CompletePendingCommandOutputStream(
        outputStream: OutputStream,
        private val authority: Authority,
        private val client: FTPClient,
        private val path: Path
    ) : DelegateOutputStream(outputStream), AbortableOutputStream {
        private val aborted = AtomicBoolean(false)
        private val closed = AtomicBoolean(false)

        override fun abort() {
            if (aborted.compareAndSet(false, true)) {
                if (closed.compareAndSet(false, true)) {
                    try {
                        super.close()
                    } catch (_: IOException) {
                    }
                    directoryFilesCache -= path
                    closeClientAsync(client)
                }
            }
        }

        @Throws(IOException::class)
        override fun close() {
            if (!closed.compareAndSet(false, true)) {
                return
            }
            directoryFilesCache -= path
            if (aborted.get()) {
                try {
                    super.close()
                } catch (_: IOException) {
                }
                closeClientAsync(client)
                return
            }
            var broken = false
            try {
                super.close()
                if (!client.completePendingCommand()) {
                    client.throwNegativeReplyCodeException()
                }
            } catch (e: NegativeReplyCodeException) {
                throw e
            } catch (e: IOException) {
                broken = true
                throw e
            } finally {
                if (broken) {
                    closeClientAsync(client)
                } else {
                    releaseClient(authority, client)
                }
            }
        }
    }
}
