/*
 * Copyright (c) 2021 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.sftp.client

import com.hierynomus.sshj.transport.cipher.BlockCiphers
import com.hierynomus.sshj.transport.cipher.ChachaPolyCiphers
import com.hierynomus.sshj.transport.cipher.GcmCiphers
import com.hierynomus.sshj.transport.cipher.StreamCiphers
import com.hierynomus.sshj.transport.mac.Macs
import java8.nio.channels.SeekableByteChannel
import me.zhanghai.android.files.provider.common.LocalWatchService
import me.zhanghai.android.files.provider.common.NotifyEntryModifiedSeekableByteChannel
import me.zhanghai.android.files.util.closeSafe
import net.schmizz.keepalive.KeepAliveProvider
import net.schmizz.sshj.DefaultConfig
import net.schmizz.sshj.SSHClient
import net.schmizz.sshj.common.Factory
import net.schmizz.sshj.sftp.FileAttributes
import net.schmizz.sshj.sftp.FileMode
import net.schmizz.sshj.sftp.OpenMode
import net.schmizz.sshj.sftp.PacketType
import net.schmizz.sshj.sftp.RemoteFile
import net.schmizz.sshj.sftp.RemoteFileAccessor
import net.schmizz.sshj.sftp.RenameFlags
import net.schmizz.sshj.sftp.Response
import net.schmizz.sshj.sftp.SFTPClient
import net.schmizz.sshj.sftp.SFTPException
import net.schmizz.sshj.transport.TransportException
import net.schmizz.sshj.transport.cipher.Cipher
import net.schmizz.sshj.userauth.UserAuthException
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.net.InetAddress
import java.net.Socket
import java.net.SocketException
import java.util.Collections
import java.util.EnumSet
import java.util.LinkedList
import java.util.WeakHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory
import java8.nio.file.Path as Java8Path

object Client {
    private const val CONNECT_TIMEOUT_MILLIS = 15_000
    private const val SOCKET_TIMEOUT_MILLIS = 30_000
    private const val KEEP_ALIVE_INTERVAL_SECONDS = 15
    private const val CHANNEL_WINDOW_SIZE = 8L * 1024 * 1024
    private const val SOCKET_BUFFER_SIZE = 512 * 1024
    private const val DEFAULT_CHUNK_SIZE = FileByteChannel.DEFAULT_CHUNK_SIZE
    private const val MIN_NEGOTIATED_CHUNK_SIZE = 16 * 1024
    private const val MAX_NEGOTIATED_CHUNK_SIZE = 128 * 1024
    private const val COPY_DATA_CHUNK_SIZE = 16L * 1024 * 1024

    private data class SftpLimits(
        val maxReadLength: Int,
        val maxWriteLength: Int
    ) {
        companion object {
            val DEFAULT = SftpLimits(DEFAULT_CHUNK_SIZE, DEFAULT_CHUNK_SIZE)
        }
    }

    private class ClientSession(
        val sshClient: SSHClient,
        val sftpClient: SFTPClient,
        val limits: SftpLimits
    ) {
        val isOpen: Boolean
            get() = sshClient.isConnected && sftpClient.sftpEngine.subsystem.isOpen

        fun closeSafe() {
            sftpClient.closeSafe()
            sshClient.closeSafe()
        }
    }

    @Volatile
    lateinit var authenticator: Authenticator

    private val sessions = ConcurrentHashMap<Authority, ClientSession>()
    private val authorityLocks = ConcurrentHashMap<Authority, Any>()

    private val directoryFileAttributesCache =
        Collections.synchronizedMap(WeakHashMap<Path, FileAttributes>())

    private val tunedSocketFactory = TunedSocketFactory()

    private fun getAuthorityLock(authority: Authority): Any =
        authorityLocks[authority] ?: Any().let { authorityLocks.putIfAbsent(authority, it) ?: it }

    fun disconnect(authority: Authority) {
        val removed = synchronized(getAuthorityLock(authority)) {
            sessions.remove(authority)
        } ?: return
        Thread(
            { removed.closeSafe() },
            "SftpDisconnect-${authority.host}:${authority.port}"
        ).apply {
            isDaemon = true
            start()
        }
    }

    private fun evictSessionIfDead(authority: Authority, session: ClientSession, error: IOException) {
        if (error !is SFTPException || !session.isOpen) {
            synchronized(getAuthorityLock(authority)) {
                if (sessions[authority] === session) {
                    sessions.remove(authority)
                    session.closeSafe()
                }
            }
        }
    }

    @Throws(ClientException::class)
    private inline fun <T> withSession(authority: Authority, block: (ClientSession) -> T): T {
        val session = getSession(authority)
        return try {
            block(session)
        } catch (e: IOException) {
            evictSessionIfDead(authority, session, e)
            throw ClientException(e)
        }
    }

    @Throws(ClientException::class)
    fun access(path: Path, flags: Set<OpenMode>) {
        withSession(path.authority) { session ->
            val file = session.sftpClient.open(path.remotePath, flags, FileAttributes.EMPTY)
            file.close()
        }
    }

    @Throws(ClientException::class)
    fun lstat(path: Path): FileAttributes {
        synchronized(directoryFileAttributesCache) {
            directoryFileAttributesCache[path]?.let {
                return it.also { directoryFileAttributesCache -= path }
            }
        }
        return withSession(path.authority) { session ->
            session.sftpClient.lstat(path.remotePath)
        }
    }

    @Throws(ClientException::class)
    fun mkdir(path: Path, attributes: FileAttributes) {
        withSession(path.authority) { session ->
            session.sftpClient.sftpEngine.makeDir(path.remotePath, attributes)
        }
        LocalWatchService.onEntryCreated(path as Java8Path)
    }

    @Throws(ClientException::class)
    fun openByteChannel(
        path: Path,
        flags: Set<OpenMode>,
        attributes: FileAttributes
    ): SeekableByteChannel {
        val session = getSession(path.authority)
        val file = try {
            session.sftpClient.open(path.remotePath, flags, attributes)
        } catch (e: IOException) {
            evictSessionIfDead(path.authority, session, e)
            throw ClientException(e)
        }
        val channel = FileByteChannel(
            file,
            flags.contains(OpenMode.APPEND),
            session.limits.maxReadLength,
            session.limits.maxWriteLength
        )
        val isWritable = flags.contains(OpenMode.WRITE)
            || flags.contains(OpenMode.APPEND)
            || flags.contains(OpenMode.CREAT)
            || flags.contains(OpenMode.TRUNC)
        return if (isWritable) {
            NotifyEntryModifiedSeekableByteChannel(
                channel,
                path as Java8Path,
                isModifiedInitially = flags.contains(OpenMode.CREAT)
                    || flags.contains(OpenMode.TRUNC)
            )
        } else {
            channel
        }
    }

    @Throws(ClientException::class)
    fun openPipelinedInputStream(path: Path): InputStream {
        val session = getSession(path.authority)
        var ownedClient: SFTPClient? = null
        val transferClient = try {
            session.sshClient.newSFTPClient().also {
                it.sftpEngine.timeoutMs = SOCKET_TIMEOUT_MILLIS
                ownedClient = it
            }
        } catch (e: IOException) {
            // Fall back to the shared SFTP subsystem channel if server limits concurrent channels.
            session.sftpClient
        }
        val file = try {
            transferClient.open(path.remotePath, EnumSet.of(OpenMode.READ), FileAttributes.EMPTY)
        } catch (e: IOException) {
            ownedClient?.closeSafe()
            evictSessionIfDead(path.authority, session, e)
            throw ClientException(e)
        }
        val knownSize = try {
            val attrs = file.fetchAttributes()
            if (attrs.has(FileAttributes.Flag.SIZE)) attrs.size else null
        } catch (e: IOException) {
            null
        }
        return SftpPipelinedInputStream(
            file = file,
            ownedSftpClient = ownedClient,
            maxReadLength = session.limits.maxReadLength,
            knownFileSize = knownSize,
            onTransportError = { error -> evictSessionIfDead(path.authority, session, error) }
        )
    }

    @Throws(ClientException::class)
    fun openPipelinedOutputStream(
        path: Path,
        flags: Set<OpenMode>,
        attributes: FileAttributes,
        initialOffset: Long = 0L
    ): OutputStream {
        val session = getSession(path.authority)
        var ownedClient: SFTPClient? = null
        val transferClient = try {
            session.sshClient.newSFTPClient().also {
                it.sftpEngine.timeoutMs = SOCKET_TIMEOUT_MILLIS
                ownedClient = it
            }
        } catch (e: IOException) {
            session.sftpClient
        }
        val file = try {
            transferClient.open(path.remotePath, flags, attributes)
        } catch (e: IOException) {
            ownedClient?.closeSafe()
            evictSessionIfDead(path.authority, session, e)
            throw ClientException(e)
        }
        val startOffset = if (initialOffset > 0L) {
            initialOffset
        } else if (flags.contains(OpenMode.APPEND)) {
            try {
                file.length()
            } catch (e: IOException) {
                file.closeSafe()
                ownedClient?.closeSafe()
                evictSessionIfDead(path.authority, session, e)
                throw ClientException(e)
            }
        } else {
            0L
        }
        return SftpPipelinedOutputStream(
            file = file,
            path = path as Java8Path,
            ownedSftpClient = ownedClient,
            maxWriteLength = session.limits.maxWriteLength,
            initialOffset = startOffset,
            onTransportError = { error -> evictSessionIfDead(path.authority, session, error) }
        )
    }

    @Throws(ClientException::class, InterruptedIOException::class)
    fun tryCopyData(
        source: Path,
        target: Path,
        sourceSize: Long,
        targetFlags: Set<OpenMode>,
        targetAttributes: FileAttributes,
        progressIntervalMillis: Long,
        progressListener: ((Long) -> Unit)?
    ): Boolean {
        if (source.authority != target.authority) {
            return false
        }
        val session = getSession(source.authority)
        val engine = session.sftpClient.sftpEngine
        if (!RemoteFileAccessor.hasServerExtension(engine, "copy-data")) {
            return false
        }
        var sourceFile: RemoteFile? = null
        var targetFile: RemoteFile? = null
        var copiedAny = false
        try {
            sourceFile = session.sftpClient.open(
                source.remotePath, EnumSet.of(OpenMode.READ), FileAttributes.EMPTY
            )
            targetFile = session.sftpClient.open(
                target.remotePath, targetFlags, targetAttributes
            )
            if (sourceSize == 0L) {
                progressListener?.invoke(0L)
                return true
            }
            val sourceHandle = RemoteFileAccessor.getHandle(sourceFile)
            val targetHandle = RemoteFileAccessor.getHandle(targetFile)
            var offset = 0L
            var lastProgressTimeMillis = System.currentTimeMillis()
            var copiedSinceLastProgress = 0L
            while (offset < sourceSize) {
                if (Thread.interrupted()) {
                    throw InterruptedIOException()
                }
                val chunkSize = minOf(COPY_DATA_CHUNK_SIZE, sourceSize - offset)
                val request = engine.newExtendedRequest("copy-data")
                    .putString(sourceHandle)
                    .putUInt64(offset)
                    .putUInt64(chunkSize)
                    .putString(targetHandle)
                    .putUInt64(offset)
                engine.request(request)
                    .retrieve(engine.timeoutMs.toLong(), TimeUnit.MILLISECONDS)
                    .ensureStatusPacketIsOK()
                copiedAny = true
                offset += chunkSize
                copiedSinceLastProgress += chunkSize
                val currentTimeMillis = System.currentTimeMillis()
                if (progressListener != null &&
                    (currentTimeMillis >= lastProgressTimeMillis + progressIntervalMillis ||
                        offset >= sourceSize)
                ) {
                    progressListener(copiedSinceLastProgress)
                    copiedSinceLastProgress = 0L
                    lastProgressTimeMillis = currentTimeMillis
                }
            }
            LocalWatchService.onEntryModified(target as Java8Path)
            return true
        } catch (e: SFTPException) {
            if (!copiedAny && e.statusCode == Response.StatusCode.OP_UNSUPPORTED) {
                return false
            }
            throw ClientException(e)
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: IOException) {
            evictSessionIfDead(source.authority, session, e)
            throw ClientException(e)
        } finally {
            targetFile?.closeSafe()
            sourceFile?.closeSafe()
        }
    }

    @Throws(ClientException::class)
    fun readlink(path: Path): String =
        withSession(path.authority) { session ->
            session.sftpClient.readlink(path.remotePath)
        }

    @Throws(ClientException::class)
    fun realpath(path: Path): Path {
        val realPath = withSession(path.authority) { session ->
            session.sftpClient.canonicalize(path.remotePath)
        }
        return path.resolve(realPath)
    }

    @Throws(ClientException::class)
    fun remove(path: Path) {
        val attributes = lstat(path)
        val isDirectory = attributes.type == FileMode.Type.DIRECTORY
        if (isDirectory) {
            rmdir(path)
        } else {
            unlink(path)
        }
    }

    // Note that unlike POSIX rename(), without replaceExisting this won't overwrite an existing
    // file. When replaceExisting is true and the server supports posix-rename@openssh.com, this
    // performs an atomic overwrite rename.
    @Throws(ClientException::class)
    fun rename(path: Path, newPath: Path, replaceExisting: Boolean = false) {
        if (newPath.authority != path.authority) {
            throw ClientException(
                SFTPException(Response.StatusCode.FAILURE, "Paths aren't on the same authority")
            )
        }
        withSession(path.authority) { session ->
            if (replaceExisting &&
                RemoteFileAccessor.hasServerExtension(
                    session.sftpClient.sftpEngine, "posix-rename@openssh.com"
                )
            ) {
                session.sftpClient.rename(
                    path.remotePath, newPath.remotePath, EnumSet.of(RenameFlags.OVERWRITE)
                )
            } else {
                session.sftpClient.rename(path.remotePath, newPath.remotePath)
            }
        }
        directoryFileAttributesCache -= path
        directoryFileAttributesCache -= newPath
        LocalWatchService.onEntryDeleted(path as Java8Path)
        LocalWatchService.onEntryCreated(newPath as Java8Path)
    }

    @Throws(ClientException::class)
    fun rmdir(path: Path) {
        withSession(path.authority) { session ->
            session.sftpClient.rmdir(path.remotePath)
        }
        directoryFileAttributesCache -= path
        LocalWatchService.onEntryDeleted(path as Java8Path)
    }

    @Throws(ClientException::class)
    fun scandir(path: Path): List<Path> {
        val files = withSession(path.authority) { session ->
            session.sftpClient.ls(path.remotePath)
        }
        return files.map { file ->
            // The attributes here are from lstat().
            // https://github.com/openssh/openssh-portable/blob/71241fc05db4bbb11bb29340b44b92e2575373d8/sftp-server.c#L1110
            path.resolve(file.name).also { directoryFileAttributesCache[it] = file.attributes }
        }
    }

    @Throws(ClientException::class)
    fun setstat(path: Path, attributes: FileAttributes) {
        withSession(path.authority) { session ->
            session.sftpClient.setattr(path.remotePath, attributes)
        }
        directoryFileAttributesCache -= path
        LocalWatchService.onEntryModified(path as Java8Path)
    }

    @Throws(ClientException::class)
    fun stat(path: Path): FileAttributes {
        synchronized(directoryFileAttributesCache) {
            directoryFileAttributesCache[path]?.let {
                if (it.type != FileMode.Type.SYMLINK) {
                    return it.also { directoryFileAttributesCache -= path }
                }
            }
        }
        return withSession(path.authority) { session ->
            session.sftpClient.stat(path.remotePath)
        }
    }

    @Throws(ClientException::class)
    fun symlink(link: Path, target: String) {
        withSession(link.authority) { session ->
            session.sftpClient.symlink(link.remotePath, target)
        }
        LocalWatchService.onEntryCreated(link as Java8Path)
    }

    @Throws(ClientException::class)
    fun unlink(path: Path) {
        withSession(path.authority) { session ->
            session.sftpClient.rm(path.remotePath)
        }
        directoryFileAttributesCache -= path
        LocalWatchService.onEntryDeleted(path as Java8Path)
    }

    @Throws(ClientException::class)
    private fun getSession(authority: Authority): ClientSession {
        sessions[authority]?.let { existing ->
            if (existing.isOpen) {
                return existing
            }
        }
        synchronized(getAuthorityLock(authority)) {
            val existing = sessions[authority]
            if (existing != null) {
                if (existing.isOpen) {
                    return existing
                } else {
                    existing.closeSafe()
                    sessions.remove(authority)
                }
            }
            val authentication = authenticator.getAuthentication(authority)
                ?: throw ClientException("No authentication found for $authority")
            val hostKeyVerifier = TofuHostKeyVerifier()
            val sshClient = SSHClient(SftpConfig()).apply {
                socketFactory = tunedSocketFactory
                connectTimeout = CONNECT_TIMEOUT_MILLIS
                timeout = SOCKET_TIMEOUT_MILLIS
                connection.windowSize = CHANNEL_WINDOW_SIZE
                connection.timeoutMs = SOCKET_TIMEOUT_MILLIS
                connection.keepAlive.keepAliveInterval = KEEP_ALIVE_INTERVAL_SECONDS
                addHostKeyVerifier(hostKeyVerifier)
            }
            try {
                sshClient.connect(authority.host, authority.port)
            } catch (e: IOException) {
                sshClient.closeSafe()
                val mismatch = hostKeyVerifier.mismatchMessage
                if (mismatch != null) {
                    throw ClientException(mismatch, e)
                }
                throw ClientException(e)
            }
            try {
                sshClient.auth(authority.username, authentication.toAuthMethod())
            } catch (e: UserAuthException) {
                sshClient.closeSafe()
                throw ClientException(e)
            } catch (e: TransportException) {
                sshClient.closeSafe()
                throw ClientException(e)
            }
            val sftpClient = try {
                sshClient.newSFTPClient().apply {
                    sftpEngine.timeoutMs = SOCKET_TIMEOUT_MILLIS
                }
            } catch (e: IOException) {
                sshClient.closeSafe()
                throw ClientException(e)
            }
            val limits = querySftpLimits(sftpClient)
            val session = ClientSession(sshClient, sftpClient, limits)
            sessions[authority] = session
            return session
        }
    }

    private fun querySftpLimits(sftpClient: SFTPClient): SftpLimits {
        val engine = sftpClient.sftpEngine
        if (!RemoteFileAccessor.hasServerExtension(engine, "limits@openssh.com")) {
            return SftpLimits.DEFAULT
        }
        return try {
            val response = engine.request(engine.newExtendedRequest("limits@openssh.com"))
                .retrieve(engine.timeoutMs.toLong(), TimeUnit.MILLISECONDS)
            if (response.type != PacketType.EXTENDED_REPLY) {
                return SftpLimits.DEFAULT
            }
            val maxPacketLen = response.readUInt64()
            val maxReadLen = response.readUInt64()
            val maxWriteLen = response.readUInt64()
            val packetCap = if (maxPacketLen > 2048L) {
                (maxPacketLen - 1024L).coerceAtMost(MAX_NEGOTIATED_CHUNK_SIZE.toLong()).toInt()
            } else {
                MAX_NEGOTIATED_CHUNK_SIZE
            }
            val effectiveRead = if (maxReadLen > 0L) {
                maxReadLen.coerceAtMost(packetCap.toLong()).toInt()
                    .coerceAtLeast(MIN_NEGOTIATED_CHUNK_SIZE)
            } else {
                DEFAULT_CHUNK_SIZE
            }
            val effectiveWrite = if (maxWriteLen > 0L) {
                maxWriteLen.coerceAtMost(packetCap.toLong()).toInt()
                    .coerceAtLeast(MIN_NEGOTIATED_CHUNK_SIZE)
            } else {
                DEFAULT_CHUNK_SIZE
            }
            SftpLimits(effectiveRead, effectiveWrite)
        } catch (e: Exception) {
            SftpLimits.DEFAULT
        }
    }

    private class SftpConfig : DefaultConfig() {
        init {
            keepAliveProvider = KeepAliveProvider.HEARTBEAT
        }

        override fun initCipherFactories() {
            val candidates = LinkedList<Factory.Named<Cipher>>(
                listOf(
                    GcmCiphers.AES128GCM(),
                    GcmCiphers.AES256GCM(),
                    BlockCiphers.AES128CTR(),
                    BlockCiphers.AES256CTR(),
                    BlockCiphers.AES192CTR(),
                    ChachaPolyCiphers.CHACHA_POLY_OPENSSH(),
                    BlockCiphers.AES128CBC(),
                    BlockCiphers.AES192CBC(),
                    BlockCiphers.AES256CBC(),
                    BlockCiphers.BlowfishCBC(),
                    BlockCiphers.BlowfishCTR(),
                    BlockCiphers.Cast128CBC(),
                    BlockCiphers.Cast128CTR(),
                    BlockCiphers.IDEACBC(),
                    BlockCiphers.IDEACTR(),
                    BlockCiphers.Serpent128CBC(),
                    BlockCiphers.Serpent128CTR(),
                    BlockCiphers.Serpent192CBC(),
                    BlockCiphers.Serpent192CTR(),
                    BlockCiphers.Serpent256CBC(),
                    BlockCiphers.Serpent256CTR(),
                    BlockCiphers.TripleDESCBC(),
                    BlockCiphers.TripleDESCTR(),
                    BlockCiphers.Twofish128CBC(),
                    BlockCiphers.Twofish128CTR(),
                    BlockCiphers.Twofish192CBC(),
                    BlockCiphers.Twofish192CTR(),
                    BlockCiphers.Twofish256CBC(),
                    BlockCiphers.Twofish256CTR(),
                    BlockCiphers.TwofishCBC(),
                    StreamCiphers.Arcfour(),
                    StreamCiphers.Arcfour128(),
                    StreamCiphers.Arcfour256()
                )
            )
            val iterator = candidates.listIterator()
            while (iterator.hasNext()) {
                val factory = iterator.next()
                try {
                    val cipher = factory.create()
                    val key = ByteArray(cipher.blockSize)
                    val iv = ByteArray(cipher.ivSize)
                    cipher.init(Cipher.Mode.Encrypt, key, iv)
                } catch (e: Exception) {
                    iterator.remove()
                }
            }
            cipherFactories = candidates
        }

        override fun initMACFactories() {
            setMACFactories(
                Macs.HMACSHA2256Etm(),
                Macs.HMACSHA2256(),
                Macs.HMACSHA2512Etm(),
                Macs.HMACSHA2512(),
                Macs.HMACSHA1Etm(),
                Macs.HMACSHA1(),
                Macs.HMACSHA196Etm(),
                Macs.HMACSHA196(),
                Macs.HMACMD5Etm(),
                Macs.HMACMD5(),
                Macs.HMACMD596Etm(),
                Macs.HMACMD596(),
                Macs.HMACRIPEMD160Etm(),
                Macs.HMACRIPEMD160(),
                Macs.HMACRIPEMD16096(),
                Macs.HMACRIPEMD160OpenSsh()
            )
        }
    }

    private class TunedSocketFactory : SocketFactory() {
        private val delegate = getDefault()

        private fun Socket.tune(): Socket = apply {
            try {
                tcpNoDelay = true
            } catch (_: SocketException) {
            }
            try {
                receiveBufferSize = SOCKET_BUFFER_SIZE
            } catch (_: SocketException) {
            }
            try {
                sendBufferSize = SOCKET_BUFFER_SIZE
            } catch (_: SocketException) {
            }
        }

        override fun createSocket(): Socket = delegate.createSocket().tune()

        override fun createSocket(host: String, port: Int): Socket =
            delegate.createSocket(host, port).tune()

        override fun createSocket(
            host: String,
            port: Int,
            localHost: InetAddress,
            localPort: Int
        ): Socket = delegate.createSocket(host, port, localHost, localPort).tune()

        override fun createSocket(host: InetAddress, port: Int): Socket =
            delegate.createSocket(host, port).tune()

        override fun createSocket(
            address: InetAddress,
            port: Int,
            localAddress: InetAddress,
            localPort: Int
        ): Socket = delegate.createSocket(address, port, localAddress, localPort).tune()
    }

    interface Path {
        val authority: Authority
        val remotePath: String
        fun resolve(other: String): Path
    }
}
