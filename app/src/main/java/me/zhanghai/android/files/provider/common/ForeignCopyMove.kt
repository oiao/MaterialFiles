/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.file.AtomicMoveNotSupportedException
import java8.nio.file.CopyOption
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.LinkOption
import java8.nio.file.NoSuchFileException
import java8.nio.file.OpenOption
import java8.nio.file.Path
import java8.nio.file.StandardCopyOption
import java8.nio.file.StandardOpenOption
import java8.nio.file.attribute.BasicFileAttributeView
import java8.nio.file.attribute.BasicFileAttributes
import java8.nio.file.attribute.FileTime
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.nio.channels.ClosedByInterruptException
import java.util.concurrent.ConcurrentHashMap

internal object ForeignCopyMove {
    private const val ATOMIC_PART_THRESHOLD_BYTES = 256L * 1024L
    internal const val PART_FILE_SUFFIX = ".mfpart"

    private data class ResumableTransferKey(
        val sourceUri: String,
        val targetUri: String
    )

    private data class ResumableTransferState(
        val sourceSize: Long,
        val sourceLastModifiedMillis: Long,
        val partPath: Path
    )

    private val resumableTransfers =
        ConcurrentHashMap<ResumableTransferKey, ResumableTransferState>()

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
        val sourceSize = sourceAttributes.size()
        val targetProvider = target.provider as? RemoteTransferProvider
        if (targetProvider != null
            && targetProvider.uploadFromSource(source, target, sourceSize, copyOptions)) {
            return
        }
        val partPath = if (targetProvider != null
            && targetProvider.supportsAtomicPartUpload()
            && sourceSize >= ATOMIC_PART_THRESHOLD_BYTES) {
            buildPartPath(target)
        } else {
            null
        }
        if (partPath != null && targetProvider != null) {
            if (copyRegularFileViaPart(
                    source, target, partPath, targetProvider, sourceAttributes, copyOptions,
                    openOptions
                )) {
                return
            }
        }
        copyRegularFileDirect(
            source, target, targetProvider, sourceSize, copyOptions, openOptions
        )
    }

    @Throws(IOException::class)
    private fun copyRegularFileViaPart(
        source: Path,
        target: Path,
        partPath: Path,
        targetProvider: RemoteTransferProvider,
        sourceAttributes: BasicFileAttributes,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ): Boolean {
        val sourceSize = sourceAttributes.size()
        val sourceLastModifiedMillis = sourceAttributes.lastModifiedTime().toMillis()
        val key = ResumableTransferKey(source.toUri().toString(), target.toUri().toString())
        val existingState = resumableTransfers[key]

        var resumeOffset = 0L
        if (existingState != null
            && existingState.sourceSize == sourceSize
            && existingState.sourceLastModifiedMillis == sourceLastModifiedMillis
            && existingState.partPath == partPath
            && targetProvider.supportsResumeUpload()) {
            val existingPartSize = try {
                partPath.size(LinkOption.NOFOLLOW_LINKS)
            } catch (e: IOException) {
                -1L
            }
            if (existingPartSize in 1..sourceSize) {
                resumeOffset = existingPartSize
            } else if (existingPartSize >= 0L) {
                try {
                    partPath.deleteIfExists()
                } catch (e: IOException) {
                    e.printStackTrace()
                }
            }
        } else {
            try {
                partPath.deleteIfExists()
            } catch (e: IOException) {
                // Ignored; handled when creating part file below.
            }
        }

        if (resumeOffset == sourceSize) {
            copyOptions.progressListener?.invoke(resumeOffset)
            promotePartFile(partPath, target, copyOptions.replaceExisting)
            resumableTransfers.remove(key)
            return true
        }

        val outputStream: OutputStream = try {
            if (resumeOffset > 0L) {
                targetProvider.newUploadOutputStream(
                    partPath, sourceSize, resumeOffset, StandardOpenOption.WRITE
                )
            } else {
                targetProvider.newUploadOutputStream(
                    partPath, sourceSize, 0L, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
                )
            }
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: IOException) {
            if (resumeOffset > 0L) {
                // Resume open failed; start fresh via direct fallback or fresh part next time.
                try {
                    partPath.deleteIfExists()
                } catch (e2: IOException) {
                    e2.printStackTrace()
                }
            }
            resumableTransfers.remove(key)
            // Server may reject hidden dotfiles; gracefully fall back to direct upload.
            return false
        }

        resumableTransfers[key] = ResumableTransferState(
            sourceSize, sourceLastModifiedMillis, partPath
        )

        var successful = false
        var cancelled = false
        try {
            openSourceAtOffset(source, resumeOffset, openOptions).use { inputStream ->
                if (resumeOffset > 0L) {
                    copyOptions.progressListener?.invoke(resumeOffset)
                }
                inputStream.copyTo(
                    outputStream, copyOptions.progressIntervalMillis,
                    copyOptions.progressListener
                )
            }
            successful = true
        } catch (e: InterruptedIOException) {
            cancelled = true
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
                if (cancelled) {
                    resumableTransfers.remove(key)
                    try {
                        partPath.deleteIfExists()
                    } catch (e: IOException) {
                        e.printStackTrace()
                    } catch (e: UnsupportedOperationException) {
                        e.printStackTrace()
                    }
                }
            }
        }

        try {
            promotePartFile(partPath, target, copyOptions.replaceExisting)
            resumableTransfers.remove(key)
        } catch (e: IOException) {
            if (e is FileAlreadyExistsException && !copyOptions.replaceExisting) {
                resumableTransfers.remove(key)
                try {
                    partPath.deleteIfExists()
                } catch (e2: IOException) {
                    e.addSuppressed(e2)
                }
            }
            throw e
        }
        return true
    }

    @Throws(IOException::class)
    private fun promotePartFile(partPath: Path, target: Path, replaceExisting: Boolean) {
        val moveOptions = if (replaceExisting) {
            arrayOf<CopyOption>(StandardCopyOption.REPLACE_EXISTING)
        } else {
            emptyArray()
        }
        try {
            partPath.moveTo(target, *moveOptions)
        } catch (e: IOException) {
            if (!replaceExisting || e is InterruptedIOException) {
                throw e
            }
            // Some servers (e.g., older SFTP/FTP) reject rename-over-existing even with replace flag.
            target.deleteIfExists()
            partPath.moveTo(target)
        }
    }

    @Throws(IOException::class)
    private fun copyRegularFileDirect(
        source: Path,
        target: Path,
        targetProvider: RemoteTransferProvider?,
        sourceSize: Long,
        copyOptions: CopyOptions,
        openOptions: Array<LinkOption>
    ) {
        if (copyOptions.replaceExisting) {
            target.deleteIfExists()
        }
        source.newInputStream(*openOptions).use { inputStream ->
            val outputStream = if (targetProvider != null) {
                targetProvider.newUploadOutputStream(
                    target, sourceSize, 0L, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
                )
            } else {
                target.newOutputStream(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
            }
            var successful = false
            try {
                inputStream.copyTo(
                    outputStream, copyOptions.progressIntervalMillis,
                    copyOptions.progressListener
                )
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
                        try {
                            target.deleteIfExists()
                        } catch (e: IOException) {
                            e.printStackTrace()
                        } catch (e: UnsupportedOperationException) {
                            e.printStackTrace()
                        }
                    }
                }
            }
        }
    }

    internal fun buildPartPath(target: Path): Path? {
        val fileName = target.fileName?.toString() ?: return null
        val partName = ".$fileName$PART_FILE_SUFFIX"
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
    ) : FilterInputStream(inputStream) {
        @Throws(IOException::class)
        override fun read(): Int =
            try {
                super.read()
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

    @Throws(IOException::class)
    fun move(source: Path, target: Path, vararg options: CopyOption) {
        val copyOptions = options.toCopyOptions()
        if (copyOptions.atomicMove) {
            throw AtomicMoveNotSupportedException(
                source.toString(), target.toString(),
                "Cannot move file atomically to foreign provider"
            )
        }
        val optionsForCopy = if (copyOptions.copyAttributes && copyOptions.noFollowLinks) {
            options
        } else {
            CopyOptions(
                copyOptions.replaceExisting, true, false, true, copyOptions.progressIntervalMillis,
                copyOptions.progressListener
            ).toArray()
        }
        copy(source, target, *optionsForCopy)
        try {
            source.delete()
        } catch (e: IOException) {
            if (e !is NoSuchFileException) {
                try {
                    target.delete()
                } catch (e2: IOException) {
                    e.addSuppressed(e2)
                } catch (e2: UnsupportedOperationException) {
                    e.addSuppressed(e2)
                }
            }
            throw e
        } catch (e: UnsupportedOperationException) {
            try {
                target.delete()
            } catch (e2: IOException) {
                e.addSuppressed(e2)
            } catch (e2: UnsupportedOperationException) {
                e.addSuppressed(e2)
            }
            throw e
        }
    }
}
