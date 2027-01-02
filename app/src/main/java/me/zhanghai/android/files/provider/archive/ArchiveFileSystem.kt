/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.archive

import android.os.Parcel
import android.os.Parcelable
import java8.nio.file.ClosedFileSystemException
import java8.nio.file.FileStore
import java8.nio.file.FileSystem
import java8.nio.file.NoSuchFileException
import java8.nio.file.NotDirectoryException
import java8.nio.file.NotLinkException
import java8.nio.file.Path
import java8.nio.file.PathMatcher
import java8.nio.file.WatchService
import java8.nio.file.attribute.UserPrincipalLookupService
import java8.nio.file.spi.FileSystemProvider
import me.zhanghai.android.files.provider.archive.archiver.ArchiveReader
import me.zhanghai.android.files.provider.archive.archiver.ReadArchive
import me.zhanghai.android.files.provider.common.ByteString
import me.zhanghai.android.files.provider.common.ByteStringBuilder
import me.zhanghai.android.files.provider.common.ByteStringListPathCreator
import me.zhanghai.android.files.provider.common.DelegateInputStream
import me.zhanghai.android.files.provider.common.IsDirectoryException
import me.zhanghai.android.files.provider.common.SynchronousReadInputStream
import me.zhanghai.android.files.provider.common.toByteString
import me.zhanghai.android.libarchive.ArchiveException
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

internal class ArchiveFileSystem(
    private val provider: ArchiveFileSystemProvider,
    val archiveFile: Path
) : FileSystem(), ByteStringListPathCreator, Parcelable {
    val rootDirectory = ArchivePath(this, SEPARATOR_BYTE_STRING)

    init {
        if (!rootDirectory.isAbsolute) {
            throw AssertionError("Root directory $rootDirectory must be absolute")
        }
        if (rootDirectory.nameCount != 0) {
            throw AssertionError("Root directory $rootDirectory must contain no names")
        }
    }

    val defaultDirectory: ArchivePath
        get() = rootDirectory

    private val lock = Any()

    @Volatile
    private var isOpen = true

    private var passwords = listOf<String>()

    private var isRefreshNeeded = true

    private var entries: Map<Path, ReadArchive.Entry>? = null

    private var tree: Map<Path, List<Path>>? = null

    private val sessionLock = Any()

    private var cachedSession: ArchiveReader.Session? = null

    private var sessionCloseFuture: ScheduledFuture<*>? = null

    private var sessionGeneration: Long = 0

    @Throws(IOException::class)
    fun getEntry(path: Path): ReadArchive.Entry =
        synchronized(lock) {
            ensureEntriesLocked(path)
            getEntryLocked(path)
        }

    @Throws(IOException::class)
    private fun getEntryLocked(path: Path): ReadArchive.Entry =
        synchronized(lock) {
            entries!![path] ?: throw NoSuchFileException(path.toString())
        }

    @Throws(IOException::class)
    fun newInputStream(file: Path): InputStream {
        val (entry, currentPasswords) = synchronized(lock) {
            ensureEntriesLocked(file)
            val entry = getEntryLocked(file)
            if (entry.isDirectory) {
                throw IsDirectoryException(file.toString())
            }
            entry to passwords
        }
        val (borrowedSession, generation) = borrowSession(entry.index)
        if (borrowedSession != null) {
            val stream = try {
                borrowedSession.advanceTo(entry)
            } catch (e: InterruptedIOException) {
                closeSessionQuietly(borrowedSession)
                throw e
            } catch (e: ArchiveException) {
                closeSessionQuietly(borrowedSession)
                val mapped = e.toFileSystemOrInterruptedIOException(file)
                if (mapped is InterruptedIOException) {
                    throw mapped
                }
                null
            } catch (e: Exception) {
                closeSessionQuietly(borrowedSession)
                null
            }
            if (stream != null) {
                return ArchiveExceptionInputStream(
                    ReusableSessionInputStream(stream, borrowedSession, generation), file
                )
            }
            closeSessionQuietly(borrowedSession)
        }
        val freshGeneration = synchronized(sessionLock) { sessionGeneration }
        val session = try {
            ArchiveReader.openSession(archiveFile, currentPasswords)
        } catch (e: ArchiveException) {
            throw e.toFileSystemOrInterruptedIOException(file)
        }
        var successful = false
        val stream = try {
            val dataStream = try {
                session.advanceTo(entry)
            } catch (e: ArchiveException) {
                throw e.toFileSystemOrInterruptedIOException(file)
            } ?: throw NoSuchFileException(file.toString())
            successful = true
            dataStream
        } finally {
            if (!successful) {
                closeSessionQuietly(session)
            }
        }
        return ArchiveExceptionInputStream(
            ReusableSessionInputStream(stream, session, freshGeneration), file
        )
    }

    private fun borrowSession(targetEntryIndex: Int): Pair<ArchiveReader.Session?, Long> {
        var staleSession: ArchiveReader.Session? = null
        val result = synchronized(sessionLock) {
            val session = cachedSession
            if (session != null) {
                sessionCloseFuture?.cancel(false)
                sessionCloseFuture = null
                cachedSession = null
                if (targetEntryIndex >= 0 && session.nextEntryIndex <= targetEntryIndex) {
                    session to sessionGeneration
                } else {
                    staleSession = session
                    null to sessionGeneration
                }
            } else {
                null to sessionGeneration
            }
        }
        staleSession?.let { closeSessionQuietly(it) }
        return result
    }

    private fun returnSession(session: ArchiveReader.Session, generation: Long) {
        val shouldCloseImmediately = synchronized(sessionLock) {
            if (!isOpen || generation != sessionGeneration || cachedSession != null) {
                true
            } else {
                cachedSession = session
                sessionCloseFuture?.cancel(false)
                sessionCloseFuture = sessionCloseExecutor.schedule({
                    val sessionToClose = synchronized(sessionLock) {
                        if (cachedSession === session) {
                            cachedSession = null
                            sessionCloseFuture = null
                            session
                        } else {
                            null
                        }
                    }
                    sessionToClose?.let { closeSessionQuietly(it) }
                }, SESSION_IDLE_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                false
            }
        }
        if (shouldCloseImmediately) {
            closeSessionQuietly(session)
        }
    }

    fun closeCachedSession() {
        val sessionToClose = synchronized(sessionLock) {
            sessionCloseFuture?.cancel(false)
            sessionCloseFuture = null
            cachedSession.also { cachedSession = null }
        }
        sessionToClose?.let { closeSessionQuietly(it) }
    }

    private fun invalidateSessions() {
        val sessionToClose = synchronized(sessionLock) {
            ++sessionGeneration
            sessionCloseFuture?.cancel(false)
            sessionCloseFuture = null
            cachedSession.also { cachedSession = null }
        }
        sessionToClose?.let { closeSessionQuietly(it) }
    }

    private fun closeSessionQuietly(session: ArchiveReader.Session) {
        try {
            session.close()
        } catch (e: IOException) {
            e.printStackTrace()
        }
    }

    private inner class ReusableSessionInputStream(
        inputStream: InputStream,
        private val session: ArchiveReader.Session,
        private val generation: Long
    ) : DelegateInputStream(inputStream), SynchronousReadInputStream {
        private var failed = false
        private var eofReached = false
        private var closed = false

        @Throws(IOException::class)
        override fun read(): Int =
            try {
                super.read().also {
                    if (it == -1) {
                        eofReached = true
                    }
                }
            } catch (e: Exception) {
                failed = true
                throw e
            }

        @Throws(IOException::class)
        override fun read(b: ByteArray): Int =
            try {
                super.read(b).also {
                    if (it == -1) {
                        eofReached = true
                    }
                }
            } catch (e: Exception) {
                failed = true
                throw e
            }

        @Throws(IOException::class)
        override fun read(b: ByteArray, off: Int, len: Int): Int =
            try {
                super.read(b, off, len).also {
                    if (it == -1) {
                        eofReached = true
                    }
                }
            } catch (e: Exception) {
                failed = true
                throw e
            }

        @Throws(IOException::class)
        override fun skip(n: Long): Long =
            try {
                super.skip(n)
            } catch (e: Exception) {
                failed = true
                throw e
            }

        @Throws(IOException::class)
        override fun close() {
            if (closed) {
                return
            }
            closed = true
            try {
                super.close()
            } catch (e: Exception) {
                failed = true
                closeSessionQuietly(session)
                throw e
            }
            if (failed || !eofReached) {
                closeSessionQuietly(session)
            } else {
                returnSession(session, generation)
            }
        }
    }

    @Throws(IOException::class)
    fun getDirectoryChildren(directory: Path): List<Path> =
        synchronized(lock) {
            ensureEntriesLocked(directory)
            val entry = getEntryLocked(directory)
            if (!entry.isDirectory) {
                throw NotDirectoryException(directory.toString())
            }
            tree!![directory]!!
        }

    @Throws(IOException::class)
    fun readSymbolicLink(link: Path): String =
        synchronized(lock) {
            ensureEntriesLocked(link)
            val entry = getEntryLocked(link)
            if (!entry.isSymbolicLink) {
                throw NotLinkException(link.toString())
            }
            entry.symbolicLinkTarget.orEmpty()
        }

    fun addPassword(password: String) {
        synchronized(lock) {
            if (!isOpen) {
                throw ClosedFileSystemException()
            }
            passwords += password
        }
        invalidateSessions()
    }

    fun refresh() {
        synchronized(lock) {
            if (!isOpen) {
                throw ClosedFileSystemException()
            }
            isRefreshNeeded = true
        }
        invalidateSessions()
    }

    @Throws(IOException::class)
    private fun ensureEntriesLocked(file: Path) {
        if (!isOpen) {
            throw ClosedFileSystemException()
        }
        if (isRefreshNeeded) {
            val entriesAndTree = try {
                ArchiveReader.readEntries(archiveFile, passwords, rootDirectory)
            } catch (e: ArchiveException) {
                throw e.toFileSystemOrInterruptedIOException(file)
            }
            entries = entriesAndTree.first
            tree = entriesAndTree.second
            isRefreshNeeded = false
        }
    }

    override fun provider(): FileSystemProvider = provider

    override fun close() {
        val wasOpen = synchronized(lock) {
            if (!isOpen) {
                return
            }
            provider.removeFileSystem(this)
            isRefreshNeeded = false
            entries = null
            tree = null
            isOpen = false
            true
        }
        if (wasOpen) {
            invalidateSessions()
        }
    }

    override fun isOpen(): Boolean = synchronized(lock) { isOpen }

    override fun isReadOnly(): Boolean = true

    override fun getSeparator(): String = SEPARATOR_STRING

    override fun getRootDirectories(): Iterable<Path> = listOf(rootDirectory)

    override fun getFileStores(): Iterable<FileStore> {
        // TODO
        throw UnsupportedOperationException()
    }

    override fun supportedFileAttributeViews(): Set<String> =
        ArchiveFileAttributeView.SUPPORTED_NAMES

    override fun getPath(first: String, vararg more: String): ArchivePath {
        val path = ByteStringBuilder(first.toByteString())
            .apply { more.forEach { append(SEPARATOR).append(it.toByteString()) } }
            .toByteString()
        return ArchivePath(this, path)
    }

    override fun getPath(first: ByteString, vararg more: ByteString): ArchivePath {
        val path = ByteStringBuilder(first)
            .apply { more.forEach { append(SEPARATOR).append(it) } }
            .toByteString()
        return ArchivePath(this, path)
    }

    override fun getPathMatcher(syntaxAndPattern: String): PathMatcher {
        throw UnsupportedOperationException()
    }

    override fun getUserPrincipalLookupService(): UserPrincipalLookupService {
        throw UnsupportedOperationException()
    }

    @Throws(IOException::class)
    override fun newWatchService(): WatchService {
        // TODO
        throw UnsupportedOperationException()
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) {
            return true
        }
        if (javaClass != other?.javaClass) {
            return false
        }
        other as ArchiveFileSystem
        return archiveFile == other.archiveFile
    }

    override fun hashCode(): Int = archiveFile.hashCode()

    override fun describeContents(): Int = 0

    override fun writeToParcel(dest: Parcel, flags: Int) {
        dest.writeParcelable(archiveFile as Parcelable, flags)
    }

    companion object {
        const val SEPARATOR = '/'.code.toByte()
        private val SEPARATOR_BYTE_STRING = SEPARATOR.toByteString()
        private const val SEPARATOR_STRING = SEPARATOR.toInt().toChar().toString()
        private const val SESSION_IDLE_TIMEOUT_MILLIS = 2_000L

        private val sessionCloseExecutor = ScheduledThreadPoolExecutor(1) { runnable ->
            Thread(runnable, "ArchiveSessionCloser").apply { isDaemon = true }
        }.apply {
            setKeepAliveTime(5, TimeUnit.SECONDS)
            allowCoreThreadTimeOut(true)
            removeOnCancelPolicy = true
        }

        @JvmField
        val CREATOR = object : Parcelable.Creator<ArchiveFileSystem> {
            override fun createFromParcel(source: Parcel): ArchiveFileSystem {
                val archiveFile = source.readParcelable<Parcelable>(Path::class.java.classLoader)
                    as Path
                return ArchiveFileSystemProvider.getOrNewFileSystem(archiveFile)
            }

            override fun newArray(size: Int): Array<ArchiveFileSystem?> = arrayOfNulls(size)
        }
    }
}
