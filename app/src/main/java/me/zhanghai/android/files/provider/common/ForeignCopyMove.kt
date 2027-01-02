/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.file.AccessDeniedException
import java8.nio.file.AtomicMoveNotSupportedException
import java8.nio.file.CopyOption
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.LinkOption
import java8.nio.file.OpenOption
import java8.nio.file.Path
import java8.nio.file.StandardCopyOption
import java8.nio.file.StandardOpenOption
import java8.nio.file.attribute.BasicFileAttributeView
import java8.nio.file.attribute.BasicFileAttributes
import java8.nio.file.attribute.FileTime
import java.io.FilterOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.net.SocketTimeoutException
import java.nio.channels.ClosedByInterruptException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

internal object ForeignCopyMove {
    private const val ATOMIC_PART_THRESHOLD_BYTES = 256L * 1024L
    internal const val PART_FILE_SUFFIX = ".mfpart"
    private const val PART_TOKEN_LENGTH = 8

    private data class ResumableTransferKey(
        val sourceUri: String,
        val targetUri: String
    )

    private data class ResumableTransferState(
        val sourceSize: Long,
        val sourceLastModifiedMillis: Long,
        val partPath: Path,
        val verifiedContiguousBytes: Long,
        val isPipelined: Boolean
    )

    private data class RegularFileIdentity(
        val knownSize: Long,
        val lastModifiedTime: FileTime,
        val fileKey: Any?
    )

    private val resumableTransfers =
        ConcurrentHashMap<ResumableTransferKey, ResumableTransferState>()

    private val targetCommitLocks = Array(64) { Any() }

    private fun targetCommitLock(target: Path): Any =
        targetCommitLocks[target.toUri().toString().hashCode() and (targetCommitLocks.size - 1)]

    private fun generatePartToken(): String =
        UUID.randomUUID().toString().replace("-", "").substring(0, PART_TOKEN_LENGTH)

    fun discardResumable(source: Path, target: Path) {
        (target.provider as? RemoteTransferProvider)?.discardResumable(source, target)
        val key = ResumableTransferKey(source.toUri().toString(), target.toUri().toString())
        val state = resumableTransfers.remove(key) ?: return
        try {
            state.partPath.deleteIfExists()
        } catch (e: IOException) {
            e.printStackTrace()
        } catch (e: UnsupportedOperationException) {
            e.printStackTrace()
        }
    }

    @Throws(IOException::class)
    fun copy(source: Path, target: Path, vararg options: CopyOption) {
        val copyOptions = options.toCopyOptions()
        if (copyOptions.atomicMove) {
            throw UnsupportedOperationException(StandardCopyOption.ATOMIC_MOVE.toString())
        }
        val linkOptions = if (copyOptions.noFollowLinks) {
            arrayOf(LinkOption.NOFOLLOW_LINKS)
        } else {
            emptyArray()
        }
        val sourceAttributes = source.readAttributes(BasicFileAttributes::class.java, *linkOptions)
        if (!(sourceAttributes.isRegularFile || sourceAttributes.isDirectory
                || sourceAttributes.isSymbolicLink)) {
            throw IOException("Cannot copy special file to foreign provider")
        }
        if (!copyOptions.replaceExisting && target.exists(LinkOption.NOFOLLOW_LINKS)) {
            throw FileAlreadyExistsException(source.toString(), target.toString(), null)
        }
        when {
            sourceAttributes.isRegularFile -> {
                copyRegularFile(source, target, sourceAttributes, copyOptions, linkOptions)
            }
            sourceAttributes.isDirectory -> {
                if (copyOptions.replaceExisting) {
                    target.deleteIfExists()
                }
                target.createDirectory()
                copyOptions.progressListener?.invoke(sourceAttributes.size())
            }
            sourceAttributes.isSymbolicLink -> {
                val sourceTarget = source.readSymbolicLink()
                try {
                    // Might throw UnsupportedOperationException, so we cannot delete beforehand.
                    target.createSymbolicLink(sourceTarget)
                } catch (e: FileAlreadyExistsException) {
                    if (!copyOptions.replaceExisting) {
                        throw e
                    }
                    target.deleteIfExists()
                    target.createSymbolicLink(sourceTarget)
                }
                copyOptions.progressListener?.invoke(sourceAttributes.size())
            }
            else -> throw AssertionError()
        }
        // We don't take error when copying attribute fatal, so errors will only be logged from
        // now on.
        val targetAttributeView = target.getFileAttributeView(BasicFileAttributeView::class.java)!!
        val lastModifiedTime = sourceAttributes.lastModifiedTime()
            .takeIf { it != FileTime::class.EPOCH }
        val lastAccessTime = if (copyOptions.copyAttributes) {
            sourceAttributes.lastAccessTime().takeIf { it != FileTime::class.EPOCH }
        } else {
            null
        }
        val creationTime = if (copyOptions.copyAttributes) {
            sourceAttributes.creationTime().takeIf { it != FileTime::class.EPOCH }
        } else {
            null
        }
        try {
            targetAttributeView.setTimes(lastModifiedTime, lastAccessTime, creationTime)
        } catch (e: IOException) {
            e.printStackTrace()
        } catch (e: UnsupportedOperationException) {
            e.printStackTrace()
        }
    }

    @Throws(IOException::class)
    private fun copyRegularFile(
        source: Path,
        target: Path,
        sourceAttributes: BasicFileAttributes,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ) {
        val knownSize = sourceAttributes.knownSizeOrMinusOne()
        val targetProvider = target.provider as? RemoteTransferProvider
        if (targetProvider != null
            && targetProvider.uploadFromSource(source, target, knownSize, copyOptions)) {
            return
        }
        var allowPartStaging = true
        if (targetProvider != null
            && targetProvider.supportsAtomicPartUpload()
            && knownSize >= ATOMIC_PART_THRESHOLD_BYTES) {
            if (copyRegularFileViaPart(
                    source, target, targetProvider, sourceAttributes, knownSize, copyOptions,
                    openOptions
                )) {
                return
            }
            allowPartStaging = false
        }
        copyRegularFileDirect(
            source, target, targetProvider, knownSize, copyOptions, openOptions, allowPartStaging
        )
    }

    @Throws(IOException::class)
    private fun copyRegularFileViaPart(
        source: Path,
        target: Path,
        targetProvider: RemoteTransferProvider,
        sourceAttributes: BasicFileAttributes,
        knownSize: Long,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ): Boolean {
        val sourceLastModifiedMillis = sourceAttributes.lastModifiedTime().toMillis()
        val key = ResumableTransferKey(source.toUri().toString(), target.toUri().toString())
        // Claim any parked resumable state exclusively so concurrent transfers for the same
        // source/target pair never interfere with each other's active part file.
        val existingState = resumableTransfers.remove(key)

        var resumeOffset = 0L
        var partPath: Path? = null
        if (existingState != null) {
            val canTryResume = existingState.sourceSize == knownSize
                && existingState.sourceLastModifiedMillis == sourceLastModifiedMillis
                && existingState.verifiedContiguousBytes in 1 until knownSize
                && targetProvider.supportsResumeUpload()
            if (canTryResume) {
                val existingPartSize = try {
                    existingState.partPath.size(LinkOption.NOFOLLOW_LINKS)
                } catch (e: IOException) {
                    -1L
                }
                val isConsistent = if (existingState.isPipelined) {
                    existingPartSize == existingState.verifiedContiguousBytes
                } else {
                    existingPartSize in 1 until knownSize
                        && existingPartSize <= existingState.verifiedContiguousBytes
                }
                if (isConsistent) {
                    resumeOffset = existingPartSize
                    partPath = existingState.partPath
                }
            }
            if (partPath == null) {
                deletePartQuietly(existingState.partPath)
            }
        }
        if (partPath == null) {
            partPath = buildPartPath(target) ?: return false
        }

        val outputStream: OutputStream = try {
            if (resumeOffset > 0L) {
                targetProvider.newUploadOutputStream(
                    partPath, knownSize, resumeOffset, StandardOpenOption.WRITE
                )
            } else {
                targetProvider.newUploadOutputStream(
                    partPath, knownSize, 0L, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
                )
            }
        } catch (e: InterruptedIOException) {
            if (resumeOffset > 0L) {
                deletePartQuietly(partPath)
            }
            throw e
        } catch (e: IOException) {
            if (resumeOffset > 0L) {
                deletePartQuietly(partPath)
            }
            // Server may reject hidden dotfiles; gracefully fall back to direct upload.
            return false
        }

        val isPipelinedStream = outputStream is TrackedUploadOutputStream
        val countingOutput = if (isPipelinedStream) null else CountingOutputStream(outputStream)
        val writeTarget = countingOutput ?: outputStream

        var successful = false
        var cancelled = false
        var discardPart = false
        try {
            val copiedBytes = openSourceAtOffset(source, resumeOffset, openOptions).use {
                inputStream ->
                if (resumeOffset > 0L) {
                    copyOptions.progressListener?.invoke(resumeOffset)
                }
                inputStream.copyTo(
                    writeTarget, copyOptions.progressIntervalMillis,
                    copyOptions.progressListener
                )
            }
            if (resumeOffset + copiedBytes != knownSize) {
                discardPart = true
                throw IOException(
                    "Incomplete copy: expected $knownSize bytes, copied " +
                        "${resumeOffset + copiedBytes}"
                )
            }
            successful = true
        } catch (e: InterruptedIOException) {
            if (e !is SocketTimeoutException) {
                cancelled = true
            }
            (outputStream as? AbortableOutputStream)?.abort()
            throw e
        } catch (t: Throwable) {
            (outputStream as? AbortableOutputStream)?.abort()
            throw t
        } finally {
            try {
                outputStream.close()
            } catch (e: IOException) {
                if (successful) {
                    successful = false
                    throw e
                }
                e.printStackTrace()
            } finally {
                if (!successful) {
                    val resumableState = when {
                        cancelled || discardPart -> null
                        outputStream is TrackedUploadOutputStream -> {
                            val verified = outputStream.verifiedContiguousOffset
                            if (!outputStream.hasUncertainWrites && verified in 1 until knownSize) {
                                ResumableTransferState(
                                    knownSize, sourceLastModifiedMillis, partPath, verified,
                                    isPipelined = true
                                )
                            } else {
                                null
                            }
                        }
                        targetProvider.supportsResumeUpload() -> {
                            val maxWritten = resumeOffset + (countingOutput?.bytesWritten ?: 0L)
                            if (maxWritten in 1 until knownSize) {
                                ResumableTransferState(
                                    knownSize, sourceLastModifiedMillis, partPath, maxWritten,
                                    isPipelined = false
                                )
                            } else {
                                null
                            }
                        }
                        else -> null
                    }
                    if (resumableState != null) {
                        val displaced = resumableTransfers.put(key, resumableState)
                        if (displaced != null && displaced.partPath != partPath) {
                            deletePartQuietly(displaced.partPath)
                        }
                    } else {
                        deletePartQuietly(partPath)
                    }
                }
            }
        }

        try {
            promotePartFile(partPath, target, copyOptions.replaceExisting)
        } catch (t: Throwable) {
            try {
                partPath.deleteIfExists()
            } catch (e2: IOException) {
                t.addSuppressed(e2)
            } catch (e2: UnsupportedOperationException) {
                t.addSuppressed(e2)
            }
            throw t
        }
        return true
    }

    private fun deletePartQuietly(partPath: Path) {
        try {
            partPath.deleteIfExists()
        } catch (e: IOException) {
            e.printStackTrace()
        } catch (e: UnsupportedOperationException) {
            e.printStackTrace()
        }
    }

    @Throws(IOException::class)
    private fun promotePartFile(partPath: Path, target: Path, replaceExisting: Boolean) {
        synchronized(targetCommitLock(target)) {
            val moveOptions = if (replaceExisting) {
                arrayOf<CopyOption>(StandardCopyOption.REPLACE_EXISTING)
            } else {
                emptyArray()
            }
            try {
                partPath.moveTo(target, *moveOptions)
            } catch (e: IOException) {
                if (!replaceExisting || !shouldRetryReplaceAfterDelete(e, partPath, target)) {
                    throw e
                }
                // Some servers (e.g., older SFTP/FTP) reject rename-over-existing even with replace
                // flag.
                target.deleteIfExists()
                partPath.moveTo(target)
            }
        }
    }

    internal fun shouldRetryReplaceAfterDelete(
        error: IOException,
        partPath: Path,
        target: Path
    ): Boolean {
        if (error !is FileAlreadyExistsException) {
            return false
        }
        return try {
            partPath.exists(LinkOption.NOFOLLOW_LINKS) && target.exists(LinkOption.NOFOLLOW_LINKS)
        } catch (e: IOException) {
            false
        }
    }

    @Throws(IOException::class)
    private fun openNewOutputStream(
        path: Path,
        targetProvider: RemoteTransferProvider?,
        knownSize: Long
    ): OutputStream =
        if (targetProvider != null) {
            targetProvider.newUploadOutputStream(
                path, knownSize, 0L, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE
            )
        } else {
            path.newOutputStream(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
        }

    @Throws(IOException::class)
    private fun writeAndVerifyStream(
        inputStream: InputStream,
        outputStream: OutputStream,
        destination: Path,
        knownSize: Long,
        copyOptions: CopyOptions
    ) {
        var successful = false
        try {
            val copiedBytes = inputStream.copyTo(
                outputStream, copyOptions.progressIntervalMillis, copyOptions.progressListener
            )
            if (knownSize >= 0L && copiedBytes != knownSize) {
                throw IOException(
                    "Incomplete copy: expected $knownSize bytes, copied $copiedBytes"
                )
            }
            successful = true
        } catch (t: Throwable) {
            (outputStream as? AbortableOutputStream)?.abort()
            throw t
        } finally {
            try {
                outputStream.close()
            } catch (e: IOException) {
                if (successful) {
                    successful = false
                    throw e
                }
                e.printStackTrace()
            } finally {
                if (!successful) {
                    deletePartQuietly(destination)
                }
            }
        }
    }

    @Throws(IOException::class)
    private fun tryCopyToEphemeralPartAndPromote(
        inputStream: InputStream,
        target: Path,
        targetProvider: RemoteTransferProvider?,
        knownSize: Long,
        copyOptions: CopyOptions
    ): Boolean {
        val partPath = buildPartPath(target) ?: return false
        val outputStream = try {
            openNewOutputStream(partPath, targetProvider, knownSize)
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: AccessDeniedException) {
            throw e
        } catch (e: UnsupportedOperationException) {
            return false
        } catch (e: IOException) {
            // Remote servers may reject hidden dotfiles; fall back to direct copy only for remote
            // providers so local errors like ENOSPC never delete the existing target.
            if (targetProvider != null) {
                return false
            }
            throw e
        }
        writeAndVerifyStream(inputStream, outputStream, partPath, knownSize, copyOptions)
        try {
            promotePartFile(partPath, target, copyOptions.replaceExisting)
        } catch (t: Throwable) {
            deletePartQuietly(partPath)
            throw t
        }
        return true
    }

    @Throws(IOException::class)
    private fun copyRegularFileDirect(
        source: Path,
        target: Path,
        targetProvider: RemoteTransferProvider?,
        knownSize: Long,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>,
        allowPartStaging: Boolean = true
    ) {
        source.newInputStream(*openOptions).use { inputStream ->
            if (allowPartStaging && copyOptions.replaceExisting
                && target.exists(LinkOption.NOFOLLOW_LINKS)
            ) {
                val staged = tryCopyToEphemeralPartAndPromote(
                    inputStream, target, targetProvider, knownSize, copyOptions
                )
                if (staged) {
                    return
                }
            }
            if (copyOptions.replaceExisting) {
                target.deleteIfExists()
            }
            val outputStream = openNewOutputStream(target, targetProvider, knownSize)
            writeAndVerifyStream(inputStream, outputStream, target, knownSize, copyOptions)
        }
    }

    internal fun buildPartPath(target: Path, token: String = generatePartToken()): Path? {
        if (target.parent == null) {
            return null
        }
        val fileName = target.fileName?.toString() ?: return null
        val partName = ".$fileName.$token$PART_FILE_SUFFIX"
        if (partName.toByteArray(Charsets.UTF_8).size > 255) {
            return null
        }
        return target.resolveSibling(partName)
    }

    @Throws(IOException::class)
    private fun openSourceAtOffset(
        source: Path,
        offset: Long,
        openOptions: Array<LinkOption>
    ): InputStream {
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
                return InterruptTranslatingInputStream(channel.newInputStream())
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

    private class InterruptTranslatingInputStream(
        inputStream: InputStream
    ) : DelegateInputStream(inputStream) {
        @Throws(IOException::class)
        override fun read(): Int =
            try {
                super.read()
            } catch (e: ClosedByInterruptException) {
                throw InterruptedIOException().apply { initCause(e) }
            }

        @Throws(IOException::class)
        override fun read(b: ByteArray): Int =
            try {
                super.read(b)
            } catch (e: ClosedByInterruptException) {
                throw InterruptedIOException().apply { initCause(e) }
            }

        @Throws(IOException::class)
        override fun read(b: ByteArray, off: Int, len: Int): Int =
            try {
                super.read(b, off, len)
            } catch (e: ClosedByInterruptException) {
                throw InterruptedIOException().apply { initCause(e) }
            }
    }

    private class CountingOutputStream(
        outputStream: OutputStream
    ) : FilterOutputStream(outputStream) {
        var bytesWritten: Long = 0L
            private set

        @Throws(IOException::class)
        override fun write(b: Int) {
            out.write(b)
            bytesWritten += 1L
        }

        @Throws(IOException::class)
        override fun write(b: ByteArray, off: Int, len: Int) {
            out.write(b, off, len)
            bytesWritten += len.toLong()
        }
    }

    @Throws(IOException::class)
    private fun readRegularFileIdentity(path: Path): RegularFileIdentity? {
        val attributes = path.readAttributes(
            BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS
        )
        if (!attributes.isRegularFile) {
            return null
        }
        return RegularFileIdentity(
            attributes.knownSizeOrMinusOne(), attributes.lastModifiedTime(), attributes.fileKey()
        )
    }

    @Throws(IOException::class)
    fun move(source: Path, target: Path, vararg options: CopyOption) {
        val copyOptions = options.toCopyOptions()
        if (copyOptions.atomicMove) {
            throw AtomicMoveNotSupportedException(
                source.toString(), target.toString(),
                "Cannot move file atomically to foreign provider"
            )
        }
        val preMoveIdentity = readRegularFileIdentity(source)
        val optionsForCopy = if (copyOptions.copyAttributes && copyOptions.noFollowLinks) {
            options
        } else {
            CopyOptions(
                copyOptions.replaceExisting, true, false, true, copyOptions.progressIntervalMillis,
                copyOptions.progressListener
            ).toArray()
        }
        copy(source, target, *optionsForCopy)
        if (preMoveIdentity != null) {
            val postMoveIdentity = try {
                readRegularFileIdentity(source)
            } catch (e: IOException) {
                if (e is InterruptedIOException && e !is SocketTimeoutException) {
                    throw e
                }
                throw IOException("Failed to verify source file after copy: $source", e)
            }
            if (postMoveIdentity != preMoveIdentity) {
                throw IOException("Source file changed during move: $source")
            }
        }
        // Preserve target if deleting source fails so an ambiguous remote delete failure or
        // overwrite cannot lose both copies.
        source.delete()
    }
}
