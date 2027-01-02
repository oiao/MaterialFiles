/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.smb.client

import com.hierynomus.msdtyp.AccessMask
import com.hierynomus.mserref.NtStatus
import com.hierynomus.msfscc.FileAttributes
import com.hierynomus.msfscc.fileinformation.FileAllocationInformation
import com.hierynomus.msfscc.fileinformation.FileBasicInformation
import com.hierynomus.msfscc.fileinformation.FileIdFullDirectoryInformation
import com.hierynomus.msfscc.fileinformation.FileSettableInformation
import com.hierynomus.msfscc.fileinformation.FileStandardInformation
import com.hierynomus.mssmb2.SMB2CompletionFilter
import com.hierynomus.mssmb2.SMB2CreateDisposition
import com.hierynomus.mssmb2.SMB2CreateOptions
import com.hierynomus.mssmb2.SMB2MessageCommandCode
import com.hierynomus.mssmb2.SMB2ShareAccess
import com.hierynomus.mssmb2.SMBApiException
import com.hierynomus.mssmb2.messages.SMB2ChangeNotifyResponse
import com.hierynomus.protocol.commons.EnumWithValue
import com.hierynomus.protocol.transport.TransportException
import com.hierynomus.security.AEADBlockCipher
import com.hierynomus.security.Cipher
import com.hierynomus.security.DerivationFunction
import com.hierynomus.security.Mac
import com.hierynomus.security.MessageDigest
import com.hierynomus.security.SecurityException as SmbSecurityException
import com.hierynomus.security.SecurityProvider
import com.hierynomus.security.bc.BCSecurityProvider
import com.hierynomus.security.jce.JceSecurityProvider
import com.hierynomus.smbj.ProgressListener
import com.hierynomus.smbj.SMBClient
import com.hierynomus.smbj.SmbConfig
import com.hierynomus.smbj.auth.AuthenticationContext
import com.hierynomus.smbj.common.SMBRuntimeException
import com.hierynomus.smbj.session.Session
import com.hierynomus.smbj.share.Directory
import com.hierynomus.smbj.share.DiskShare
import com.hierynomus.smbj.share.File
import com.hierynomus.smbj.share.PipeShare
import com.hierynomus.smbj.share.PrinterShare
import com.hierynomus.smbj.share.Share
import com.rapid7.client.dcerpc.mssrvs.ServerService
import com.rapid7.client.dcerpc.transport.SMBTransportFactories
import java8.nio.channels.SeekableByteChannel
import jcifs.context.SingletonContext
import me.zhanghai.android.files.provider.common.CloseableIterator
import me.zhanghai.android.files.provider.common.copyTo
import me.zhanghai.android.files.util.closeSafe
import me.zhanghai.android.files.util.enumSetOf
import me.zhanghai.android.files.util.findCauseByClass
import me.zhanghai.android.files.util.hasBits
import java.io.Closeable
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.net.UnknownHostException
import java.util.Collections
import java.util.WeakHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory

object Client {
    private const val CONNECT_TIMEOUT_MILLIS = 15_000
    private const val RPC_TIMEOUT_SECONDS = 30L
    private const val BUFFER_SIZE = 1024 * 1024
    private const val SOCKET_BUFFER_SIZE = 512 * 1024

    @Volatile
    lateinit var authenticator: Authenticator

    private val client = SMBClient(
        SmbConfig.builder()
            .withSecurityProvider(AndroidSecurityProvider())
            .withSocketFactory(TunedSocketFactory())
            .withBufferSize(BUFFER_SIZE)
            .withTimeout(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            // Keep idle packet reader alive; per-RPC timeouts and TCP keepalive detect dead peers.
            .withSoTimeout(0, TimeUnit.SECONDS)
            .withDfsEnabled(true)
            .withMultiProtocolNegotiate(true)
            .build()
    )

    private val sessions = ConcurrentHashMap<Authority, Session>()
    private val authorityLocks = ConcurrentHashMap<Authority, Any>()

    private val directoryFileInformationCache =
        Collections.synchronizedMap(WeakHashMap<Path, FileInformation>())

    private fun getAuthorityLock(authority: Authority): Any {
        val existing = authorityLocks[authority]
        if (existing != null) {
            return existing
        }
        val created = Any()
        return authorityLocks.putIfAbsent(authority, created) ?: created
    }

    fun disconnect(authority: Authority) {
        val removed = synchronized(getAuthorityLock(authority)) {
            sessions.remove(authority)
        } ?: return
        closeSessionAsync(removed)
    }

    private fun closeSessionAsync(session: Session) {
        Thread({
            session.closeSafe()
            session.connection.closeSafe()
        }, "SmbClient-Close").apply {
            isDaemon = true
            start()
        }
    }

    private fun evictSessionIfStale(authority: Authority, session: Session, error: Throwable) {
        if (!isSessionStale(session, error)) {
            return
        }
        val removed = synchronized(getAuthorityLock(authority)) {
            if (sessions[authority] === session) {
                sessions.remove(authority)
            } else {
                null
            }
        }
        if (removed != null) {
            closeSessionAsync(removed)
        }
    }

    private fun isSessionStale(session: Session, error: Throwable): Boolean {
        if (!session.connection.isConnected) {
            return true
        }
        if (error.findCauseByClass<TransportException>() != null) {
            return true
        }
        val apiException = error.findCauseByClass<SMBApiException>() ?: return false
        return when (apiException.status) {
            NtStatus.STATUS_NETWORK_SESSION_EXPIRED,
            NtStatus.STATUS_USER_SESSION_DELETED,
            NtStatus.STATUS_CONNECTION_DISCONNECTED,
            NtStatus.STATUS_CONNECTION_RESET,
            NtStatus.STATUS_NETWORK_NAME_DELETED -> true
            else -> false
        }
    }

    @Throws(ClientException::class)
    fun openInputStream(path: Path, openReparsePoint: Boolean): InputStream {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val file = try {
            share.openFile(
                sharePath.path,
                enumSetOf(AccessMask.FILE_READ_DATA),
                null,
                SMB2ShareAccess.ALL,
                SMB2CreateDisposition.FILE_OPEN,
                if (openReparsePoint) {
                    enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                } else {
                    null
                }
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        return SmbPipelinedInputStream(
            file,
            onError = { evictSessionIfStale(path.authority, session, it) }
        )
    }

    @Throws(ClientException::class)
    fun openOutputStream(
        path: Path,
        desiredAccess: Set<AccessMask>,
        fileAttributes: Set<FileAttributes>,
        shareAccess: Set<SMB2ShareAccess>,
        createDisposition: SMB2CreateDisposition,
        createOptions: Set<SMB2CreateOptions>,
        initialOffset: Long = 0L,
        appendToEnd: Boolean = false,
        expectedSize: Long = -1L
    ): OutputStream {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val effectiveAccess = if (appendToEnd) {
            enumSetOf<AccessMask>().apply {
                addAll(desiredAccess)
                this += AccessMask.FILE_READ_ATTRIBUTES
            }
        } else {
            desiredAccess
        }
        val file = try {
            share.openFile(
                sharePath.path, effectiveAccess, fileAttributes, shareAccess, createDisposition,
                createOptions
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        val startOffset = if (appendToEnd && initialOffset == 0L) {
            try {
                file.length
            } catch (e: SMBRuntimeException) {
                file.closeSafe()
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
        } else {
            initialOffset
        }
        if (startOffset == 0L && expectedSize > 0L) {
            preallocateBestEffort(file, expectedSize, path.authority, session)
        }
        return SmbPipelinedOutputStream(
            file,
            initialOffset = startOffset,
            onError = { evictSessionIfStale(path.authority, session, it) }
        )
    }

    @Throws(ClientException::class)
    private fun preallocateBestEffort(
        file: File,
        expectedSize: Long,
        authority: Authority,
        session: Session
    ) {
        try {
            // FileAllocationInformation reserves disk space without altering EndOfFile, so
            // resumable .mfpart uploads still observe accurate written byte counts on failure.
            file.setFileInformation(FileAllocationInformation(expectedSize))
        } catch (e: SMBApiException) {
            if (e.status == NtStatus.STATUS_DISK_FULL) {
                file.closeSafe()
                throw ClientException(e)
            }
            evictSessionIfStale(authority, session, e)
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(authority, session, e)
        }
    }

    @Throws(ClientException::class)
    fun openByteChannel(
        path: Path,
        desiredAccess: Set<AccessMask>,
        fileAttributes: Set<FileAttributes>,
        shareAccess: Set<SMB2ShareAccess>,
        createDisposition: SMB2CreateDisposition,
        createOptions: Set<SMB2CreateOptions>,
        isAppend: Boolean
    ): SeekableByteChannel {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val file = try {
            share.openFile(
                sharePath.path, desiredAccess, fileAttributes, shareAccess, createDisposition,
                createOptions
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        return FileByteChannel(file, isAppend)
    }

    @Throws(ClientException::class)
    fun openDirectoryIterator(path: Path): CloseableIterator<Path> {
        val session = getSession(path.authority)
        val sharePath = path.sharePath
        if (sharePath == null) {
            val transport = try {
                SMBTransportFactories.SRVSVC.getTransport(session)
            } catch (e: IOException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            } catch (e: SMBRuntimeException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
            val serverService = ServerService(transport)
            val netShareInfos = try {
                serverService.shares1
            } catch (e: IOException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            } catch (e: SMBRuntimeException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
            val sharePaths = netShareInfos.mapNotNull {
                if (!(it.type.hasBits(ShareTypes.STYPE_PRINTQ.value)
                        || it.type.hasBits(ShareTypes.STYPE_DEVICE.value)
                        || it.type.hasBits(ShareTypes.STYPE_IPC.value))) {
                    path.resolve(it.netName)
                } else {
                    null
                }
            }
            return object : CloseableIterator<Path>, Iterator<Path> by sharePaths.iterator() {
                override fun close() {}
            }
        } else {
            val share = getDiskShare(path.authority, session, sharePath.name)
            val directory = try {
                share.openDirectory(
                    sharePath.path, enumSetOf(
                        AccessMask.FILE_LIST_DIRECTORY, AccessMask.FILE_READ_ATTRIBUTES,
                        AccessMask.FILE_READ_EA
                    ), null, SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN, null
                )
            } catch (e: SMBRuntimeException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
            val directoryIterator = directory.iterator(FileIdFullDirectoryInformation::class.java)
                .asSequence()
                .filter { fileInformation ->
                    !fileInformation.fileName.let { it == "." || it == ".." }
                }
                .map { fileInformation ->
                    path.resolve(fileInformation.fileName).also {
                        directoryFileInformationCache[it] = fileInformation.toFileInformation()
                    }
                }
                .iterator()
            return object : CloseableIterator<Path>, Iterator<Path> by directoryIterator,
                Closeable by directory {}
        }
    }

    // @see https://gitlab.com/samba-team/devel/samba/-/blob/master/source3/libsmb/cli_smb2_fnum.c
    // cli_smb2_mkdir_send
    @Throws(ClientException::class)
    fun createDirectory(path: Path, fileAttributes: Set<FileAttributes>? = null) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val directory = try {
            share.openDirectory(
                sharePath.path,
                enumSetOf(AccessMask.FILE_READ_ATTRIBUTES, AccessMask.FILE_READ_EA),
                enumSetOf(FileAttributes.FILE_ATTRIBUTE_DIRECTORY)
                    .apply { fileAttributes?.let { addAll(it) } }, SMB2ShareAccess.ALL,
                SMB2CreateDisposition.FILE_CREATE,
                enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            directory.close()
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    // @see https://gitlab.com/samba-team/devel/samba/-/blob/master/source3/libsmb/clisymlink.c
    //      cli_symlink_send
    @Throws(ClientException::class)
    fun createSymbolicLink(
        path: Path,
        reparseData: SymbolicLinkReparseData,
        fileAttributes: Set<FileAttributes>? = null
    ) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path, enumSetOf(
                    AccessMask.FILE_READ_ATTRIBUTES, AccessMask.FILE_WRITE_ATTRIBUTES,
                    AccessMask.FILE_READ_EA, AccessMask.FILE_WRITE_EA, AccessMask.DELETE,
                    AccessMask.SYNCHRONIZE
                ), enumSetOf<FileAttributes>().apply {
                    fileAttributes?.let { addAll(it) }
                    this -= FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT
                    if (isEmpty()) {
                        this += FileAttributes.FILE_ATTRIBUTE_NORMAL
                    }
                }, null, SMB2CreateDisposition.FILE_CREATE, enumSetOf(
                    SMB2CreateOptions.FILE_NON_DIRECTORY_FILE,
                    SMB2CreateOptions.FILE_OPEN_REPARSE_POINT
                )
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.use {
                var successful = false
                try {
                    it.setSymbolicLinkReparseData(reparseData)
                    successful = true
                } finally {
                    if (!successful) {
                        try {
                            it.deleteOnClose()
                        } catch (e: SMBRuntimeException) {
                            e.printStackTrace()
                        }
                    }
                }
            }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    // @see https://gitlab.com/samba-team/devel/samba/-/blob/master/source3/libsmb/clifile.c
    //      cli_smb2_hardlink_send
    @Throws(ClientException::class)
    fun createLink(path: Path, link: Path, openReparsePoint: Boolean) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val linkSharePath = link.sharePath
            ?: throw ClientException("$link does not have a share path")
        if (link.authority != path.authority || linkSharePath.name != sharePath.name) {
            throw ClientException(
                SMBApiException(
                    NtStatus.STATUS_NOT_SAME_DEVICE.value, SMB2MessageCommandCode.SMB2_SET_INFO,
                    null
                )
            )
        }
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path,
                enumSetOf(AccessMask.FILE_WRITE_ATTRIBUTES, AccessMask.FILE_WRITE_EA),
                null, SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN,
                // CreateHardLink doesn't work for directories.
                enumSetOf(SMB2CreateOptions.FILE_NON_DIRECTORY_FILE).apply {
                    if (openReparsePoint) {
                        this += SMB2CreateOptions.FILE_OPEN_REPARSE_POINT
                    }
                }
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.use { it.createHardlink(linkSharePath.path, false) }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    @Throws(ClientException::class)
    fun delete(path: Path) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path, enumSetOf(AccessMask.DELETE), null, SMB2ShareAccess.ALL,
                SMB2CreateDisposition.FILE_OPEN, enumSetOf(
                    SMB2CreateOptions.FILE_DELETE_ON_CLOSE,
                    SMB2CreateOptions.FILE_OPEN_REPARSE_POINT
                )
            )
        } catch (e: SMBRuntimeException) {
            if (e is SMBApiException && e.status == NtStatus.STATUS_DELETE_PENDING) {
                return
            }
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.close()
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        directoryFileInformationCache -= path
    }

    // @see https://gitlab.com/samba-team/devel/samba/-/blob/master/source3/libsmb/clisymlink.c
    //      cli_readlink_send
    @Throws(ClientException::class)
    fun readSymbolicLink(path: Path): SymbolicLinkReparseData {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path,
                enumSetOf(AccessMask.FILE_READ_ATTRIBUTES, AccessMask.FILE_READ_EA), null,
                SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN,
                enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        return try {
            diskEntry.use { it.getSymbolicLinkReparseData() }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    // @see https://docs.microsoft.com/en-us/openspecs/windows_protocols/ms-smb2/cd0162e4-7650-4293-8a2a-d696923203ef
    @Throws(ClientException::class)
    fun copyFile(
        source: Path,
        target: Path,
        copyAttributes: Boolean,
        openReparsePoint: Boolean,
        intervalMillis: Long,
        listener: ((Long) -> Unit)?
    ) {
        val sourceSharePath = source.sharePath
            ?: throw ClientException("$source does not have a share path")
        val targetSharePath = target.sharePath
            ?: throw ClientException("$target does not have a share path")
        val sourceSession = getSession(source.authority)
        val sourceShare = getDiskShare(source.authority, sourceSession, sourceSharePath.name)
        val targetSession = getSession(target.authority)
        val targetShare = getDiskShare(target.authority, targetSession, targetSharePath.name)
        val sourceFile = try {
            sourceShare.openFile(
                sourceSharePath.path, enumSetOf(
                    AccessMask.FILE_READ_DATA, AccessMask.FILE_READ_ATTRIBUTES,
                    AccessMask.FILE_READ_EA
                ), null, SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN,
                if (openReparsePoint) {
                    enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                } else {
                    null
                }
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(source.authority, sourceSession, e)
            throw ClientException(e)
        }
        try {
            sourceFile.use {
                val sourceLength = try {
                    sourceFile.getFileInformation(FileStandardInformation::class.java).endOfFile
                } catch (e: SMBRuntimeException) {
                    evictSessionIfStale(source.authority, sourceSession, e)
                    throw ClientException(e)
                }
                val attributesToCopy = if (copyAttributes) {
                    val sourceAttributes = try {
                        sourceFile.getFileInformation(FileBasicInformation::class.java)
                    } catch (e: SMBRuntimeException) {
                        evictSessionIfStale(source.authority, sourceSession, e)
                        throw ClientException(e)
                    }.fileAttributes
                    EnumWithValue.EnumUtils.toEnumSet(sourceAttributes, FileAttributes::class.java)
                } else {
                    enumSetOf(FileAttributes.FILE_ATTRIBUTE_NORMAL)
                }
                val targetFile = try {
                    targetShare.openFile(
                        targetSharePath.path, enumSetOf(
                            AccessMask.FILE_WRITE_DATA, AccessMask.FILE_WRITE_ATTRIBUTES,
                            AccessMask.FILE_WRITE_EA, AccessMask.DELETE
                        ), attributesToCopy, SMB2ShareAccess.ALL,
                        SMB2CreateDisposition.FILE_CREATE,
                        enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                    )
                } catch (e: SMBRuntimeException) {
                    evictSessionIfStale(target.authority, targetSession, e)
                    throw ClientException(e)
                }
                targetFile.use {
                    var successful = false
                    try {
                        var copiedOnServer = false
                        if (sourceSession == targetSession) {
                            var serverCopiedSize = 0L
                            val progressListener = ProgressListener { copiedSize, _ ->
                                val delta = copiedSize - serverCopiedSize
                                serverCopiedSize = copiedSize
                                listener?.invoke(delta)
                            }
                            try {
                                sourceFile.serverCopy(
                                    0, targetFile, 0, sourceLength, progressListener
                                )
                                copiedOnServer = true
                            } catch (e: InterruptedIOException) {
                                throw ClientException(e)
                            } catch (e: SMBRuntimeException) {
                                if (serverCopiedSize > 0L || !shouldFallbackFromServerCopy(e)) {
                                    evictSessionIfStale(target.authority, targetSession, e)
                                    throw ClientException(e)
                                }
                                // Server does not support FSCTL_SRV_COPYCHUNK for this copy
                                // (e.g. older NAS or cross-share); fall back to pipelined copy.
                            }
                        }
                        if (!copiedOnServer) {
                            if (sourceLength > 0L) {
                                preallocateBestEffort(
                                    targetFile, sourceLength, target.authority, targetSession
                                )
                            }
                            val sourceInputStream = SmbPipelinedInputStream(
                                sourceFile,
                                closeFileOnClose = false,
                                onError = { evictSessionIfStale(source.authority, sourceSession, it) }
                            )
                            val targetOutputStream = SmbPipelinedOutputStream(
                                targetFile,
                                closeFileOnClose = false,
                                onError = { evictSessionIfStale(target.authority, targetSession, it) }
                            )
                            try {
                                sourceInputStream.use { input ->
                                    targetOutputStream.use { output ->
                                        input.copyTo(output, intervalMillis, listener)
                                    }
                                }
                            } catch (e: IOException) {
                                targetOutputStream.abort()
                                throw ClientException(e)
                            }
                        }
                        successful = true
                    } finally {
                        if (!successful) {
                            try {
                                targetFile.deleteOnClose()
                            } catch (e: SMBRuntimeException) {
                                e.printStackTrace()
                            }
                        }
                    }
                }
            }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(source.authority, sourceSession, e)
            throw ClientException(e)
        }
    }

    private fun shouldFallbackFromServerCopy(e: SMBRuntimeException): Boolean {
        if (e.findCauseByClass<TransportException>() != null) {
            return false
        }
        val apiException = e as? SMBApiException ?: return true
        return when {
            apiException.status == NtStatus.STATUS_NOT_SUPPORTED
                || apiException.status == NtStatus.STATUS_NOT_IMPLEMENTED
                || apiException.status == NtStatus.STATUS_NOT_SAME_DEVICE
                || apiException.status == NtStatus.STATUS_INVALID_PARAMETER
                || apiException.status == NtStatus.STATUS_OBJECT_NAME_NOT_FOUND
                || apiException.status == NtStatus.STATUS_ACCESS_DENIED
                || apiException.statusCode == NtStatuses.STATUS_INVALID_DEVICE_REQUEST -> true
            else -> false
        }
    }

    // @see https://gitlab.com/samba-team/devel/samba/-/blob/master/source3/libsmb/cli_smb2_fnum.c
    //      cli_smb2_rename
    @Throws(ClientException::class)
    fun rename(path: Path, newPath: Path) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val newSharePath = newPath.sharePath
            ?: throw ClientException("$newPath does not have a share path")
        if (newPath.authority != path.authority || newSharePath.name != sharePath.name) {
            throw ClientException(
                SMBApiException(
                    NtStatus.STATUS_NOT_SAME_DEVICE.value, SMB2MessageCommandCode.SMB2_SET_INFO,
                    null
                )
            )
        }
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path, enumSetOf(AccessMask.DELETE), null, SMB2ShareAccess.ALL,
                SMB2CreateDisposition.FILE_OPEN,
                enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.use { it.rename(newSharePath.path, true) }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        directoryFileInformationCache -= path
        directoryFileInformationCache -= newPath
    }

    @Throws(ClientException::class)
    fun getPathInformation(path: Path, openReparsePoint: Boolean): PathInformation {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        if (sharePath.path.isEmpty()) {
            return when (val share = getShare(path.authority, session, sharePath.name)) {
                is DiskShare -> {
                    val shareInfo = try {
                        share.shareInformation
                    } catch (e: SMBRuntimeException) {
                        e.printStackTrace()
                        null
                    }
                    ShareInformation(ShareType.DISK, shareInfo)
                    // Don't close the disk share, because it might still be in use, or might become
                    // in use shortly. All shares are automatically closed when the session is
                    // closed anyway.
                }
                is PipeShare -> ShareInformation(ShareType.PIPE, null).also { share.closeSafe() }
                is PrinterShare -> ShareInformation(ShareType.PRINTER, null)
                    .also { share.closeSafe() }
                else -> throw AssertionError(share)
            }
        } else {
            synchronized(directoryFileInformationCache) {
                directoryFileInformationCache[path]?.let {
                    if (openReparsePoint || !it.fileAttributes.hasBits(
                            FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT.value
                        )) {
                        return it.also { directoryFileInformationCache -= path }
                    }
                }
            }
            val share = getDiskShare(path.authority, session, sharePath.name)
            val diskEntry = try {
                share.open(
                    sharePath.path,
                    enumSetOf(AccessMask.FILE_READ_ATTRIBUTES, AccessMask.FILE_READ_EA),
                    null, SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN,
                    if (openReparsePoint) {
                        enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                    } else {
                        null
                    }
                )
            } catch (e: SMBRuntimeException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
            val fileAllInformation = try {
                diskEntry.use { it.fileInformation }
            } catch (e: SMBRuntimeException) {
                evictSessionIfStale(path.authority, session, e)
                throw ClientException(e)
            }
            return fileAllInformation.toFileInformation()
        }
    }

    @Throws(ClientException::class)
    fun setFileInformation(
        path: Path,
        openReparsePoint: Boolean,
        fileInformation: FileSettableInformation
    ) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path,
                enumSetOf(AccessMask.FILE_WRITE_ATTRIBUTES, AccessMask.FILE_WRITE_EA),
                null, SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN,
                if (openReparsePoint) {
                    enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                } else {
                    null
                }
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.use { it.setFileInformation(fileInformation) }
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        directoryFileInformationCache -= path
    }

    @Throws(ClientException::class)
    fun checkAccess(path: Path, desiredAccess: Set<AccessMask>, openReparsePoint: Boolean) {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        val diskEntry = try {
            share.open(
                sharePath.path, desiredAccess, null, SMB2ShareAccess.ALL,
                SMB2CreateDisposition.FILE_OPEN, if (openReparsePoint) {
                    enumSetOf(SMB2CreateOptions.FILE_OPEN_REPARSE_POINT)
                } else {
                    null
                }
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
        try {
            diskEntry.close()
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    // @see https://docs.microsoft.com/en-us/openspecs/windows_protocols/ms-smb2/05869c32-39f0-4726-afc9-671b76ae5ca7
    @Throws(ClientException::class)
    fun openDirectoryForChangeNotification(path: Path): Directory {
        val sharePath = path.sharePath ?: throw ClientException("$path does not have a share path")
        val session = getSession(path.authority)
        val share = getDiskShare(path.authority, session, sharePath.name)
        return try {
            share.openDirectory(
                sharePath.path, enumSetOf(AccessMask.FILE_LIST_DIRECTORY), null,
                SMB2ShareAccess.ALL, SMB2CreateDisposition.FILE_OPEN, null
            )
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(path.authority, session, e)
            throw ClientException(e)
        }
    }

    @Throws(ClientException::class)
    fun requestDirectoryChangeNotification(
        directory: Directory,
        completionFilter: Set<SMB2CompletionFilter>
    ): Future<SMB2ChangeNotifyResponse> {
        return try {
            directory.watchAsync(completionFilter, false)
        } catch (e: SMBRuntimeException) {
            throw ClientException(e)
        }
    }

    @Throws(ClientException::class)
    private fun getSession(authority: Authority): Session {
        val existing = sessions[authority]
        if (existing != null && existing.connection.isConnected) {
            return existing
        }
        synchronized(getAuthorityLock(authority)) {
            var session = sessions[authority]
            if (session != null) {
                val connection = session.connection
                if (connection.isConnected) {
                    return session
                } else {
                    sessions.remove(authority)
                    session.closeSafe()
                    connection.closeSafe()
                }
            }
            val password = authenticator.getPassword(authority)
                ?: throw ClientException("No password found for $authority")
            val hostAddress = resolveHostName(authority.host)
            val connection = try {
                client.connect(hostAddress, authority.port)
            } catch (e: IOException) {
                throw ClientException(e)
            }
            val authenticationContext =
                AuthenticationContext(authority.username, password.toCharArray(), authority.domain)
            session = try {
                connection.authenticate(authenticationContext)
            } catch (e: SMBRuntimeException) {
                // We need to close the connection here, otherwise future authentications reusing it
                // will receive an exception about no available credits.
                connection.closeSafe()
                throw ClientException(e)
            }!!
            sessions[authority] = session
            return session
        }
    }

    @Throws(ClientException::class)
    private fun resolveHostName(hostName: String): String {
        JcifsInitializer.ensureInitialized()
        val nameServiceClient = SingletonContext.getInstance().nameServiceClient
        val addresses = try {
            nameServiceClient.getAllByName(hostName, false).mapNotNull { it.toInetAddress() }
        } catch (e: UnknownHostException) {
            throw ClientException(e)
        }
        val address = addresses.firstOrNull { it is Inet4Address } ?: addresses.first()
        return address.hostAddress!!
    }

    @Throws(ClientException::class)
    private fun getShare(authority: Authority, session: Session, shareName: String): Share {
        return try {
            session.connectShare(shareName)
        } catch (e: SMBRuntimeException) {
            evictSessionIfStale(authority, session, e)
            throw ClientException(e)
        }
    }

    @Throws(ClientException::class)
    private fun getDiskShare(authority: Authority, session: Session, shareName: String): DiskShare =
        getShare(authority, session, shareName) as? DiskShare
            ?: throw ClientException("$shareName is not a DiskShare")

    /**
     * Prefers Android's hardware-accelerated JCE provider (Conscrypt) for AES-GCM, SHA, and HMAC,
     * falling back to BouncyCastle for SMB-specific algorithms not provided by JCE (such as
     * AES-CMAC and AES-CCM).
     */
    private class AndroidSecurityProvider : SecurityProvider {
        private val jce = JceSecurityProvider()
        private val bc = BCSecurityProvider()

        override fun getDigest(name: String): MessageDigest =
            try {
                jce.getDigest(name)
            } catch (_: SmbSecurityException) {
                bc.getDigest(name)
            }

        override fun getMac(name: String): Mac =
            try {
                jce.getMac(name)
            } catch (_: SmbSecurityException) {
                bc.getMac(name)
            }

        override fun getCipher(name: String): Cipher =
            try {
                jce.getCipher(name)
            } catch (_: SmbSecurityException) {
                bc.getCipher(name)
            }

        override fun getAEADBlockCipher(name: String): AEADBlockCipher =
            try {
                jce.getAEADBlockCipher(name)
            } catch (_: SmbSecurityException) {
                bc.getAEADBlockCipher(name)
            }

        override fun getDerivationFunction(name: String): DerivationFunction =
            try {
                jce.getDerivationFunction(name)
            } catch (_: SmbSecurityException) {
                bc.getDerivationFunction(name)
            }
    }

    private class TunedSocketFactory : SocketFactory() {
        override fun createSocket(): Socket = Socket().also(::configureSocket)

        override fun createSocket(host: String, port: Int): Socket =
            Socket().also { socket ->
                configureSocket(socket)
                socket.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MILLIS)
            }

        override fun createSocket(
            host: String,
            port: Int,
            localHost: InetAddress,
            localPort: Int
        ): Socket =
            Socket().also { socket ->
                configureSocket(socket)
                socket.bind(InetSocketAddress(localHost, localPort))
                socket.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MILLIS)
            }

        override fun createSocket(host: InetAddress, port: Int): Socket =
            Socket().also { socket ->
                configureSocket(socket)
                socket.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MILLIS)
            }

        override fun createSocket(
            address: InetAddress,
            port: Int,
            localAddress: InetAddress,
            localPort: Int
        ): Socket =
            Socket().also { socket ->
                configureSocket(socket)
                socket.bind(InetSocketAddress(localAddress, localPort))
                socket.connect(InetSocketAddress(address, port), CONNECT_TIMEOUT_MILLIS)
            }

        private fun configureSocket(socket: Socket) {
            try {
                socket.tcpNoDelay = true
            } catch (_: IOException) {
                // Best effort.
            }
            try {
                socket.keepAlive = true
            } catch (_: IOException) {
                // Best effort.
            }
            try {
                socket.sendBufferSize = SOCKET_BUFFER_SIZE
            } catch (_: IOException) {
                // Best effort.
            }
            try {
                socket.receiveBufferSize = SOCKET_BUFFER_SIZE
            } catch (_: IOException) {
                // Best effort.
            }
        }
    }

    interface Path {
        val authority: Authority
        val sharePath: SharePath?
        fun resolve(other: String): Path

        data class SharePath(
            val name: String,
            val path: String
        )
    }
}
