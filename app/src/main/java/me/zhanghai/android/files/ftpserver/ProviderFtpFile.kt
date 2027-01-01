/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.ftpserver

import java8.nio.file.Path
import java8.nio.file.StandardOpenOption
import java8.nio.file.attribute.BasicFileAttributes
import java8.nio.file.attribute.FileTime
import java8.nio.file.attribute.PosixFileAttributeView
import java8.nio.file.attribute.PosixFileAttributes
import me.zhanghai.android.files.provider.common.createDirectory
import me.zhanghai.android.files.provider.common.delete
import me.zhanghai.android.files.provider.common.exists
import me.zhanghai.android.files.provider.common.getFileAttributeView
import me.zhanghai.android.files.provider.common.getLastModifiedTime
import me.zhanghai.android.files.provider.common.getOwner
import me.zhanghai.android.files.provider.common.isDirectory
import me.zhanghai.android.files.provider.common.isReadable
import me.zhanghai.android.files.provider.common.isRegularFile
import me.zhanghai.android.files.provider.common.isWritable
import me.zhanghai.android.files.provider.common.moveTo
import me.zhanghai.android.files.provider.common.newByteChannel
import me.zhanghai.android.files.provider.common.newDirectoryStream
import me.zhanghai.android.files.provider.common.newInputStream
import me.zhanghai.android.files.provider.common.newOutputStream
import me.zhanghai.android.files.provider.common.readAttributes
import me.zhanghai.android.files.provider.common.setLastModifiedTime
import me.zhanghai.android.files.provider.common.size
import org.apache.ftpserver.ftplet.FtpFile
import org.apache.ftpserver.ftplet.User
import org.apache.ftpserver.usermanager.impl.WriteRequest
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer

class ProviderFtpFile(
    private val path: Path,
    private val relativePath: Path,
    private val user: User,
    private val cacheAttributes: Boolean = false
) : Comparable<ProviderFtpFile>, FtpFile {
    @Volatile
    private var cachedAttributes: BasicFileAttributes? = null

    @Volatile
    private var attributesLoaded = false

    private fun getCachedAttributesOrNull(): BasicFileAttributes? {
        if (!cacheAttributes) {
            return null
        }
        if (attributesLoaded) {
            return cachedAttributes
        }
        val attributes = try {
            path.readAttributes(BasicFileAttributes::class.java)
        } catch (e: IOException) {
            null
        }
        cachedAttributes = attributes
        attributesLoaded = true
        return attributes
    }

    private fun invalidateCachedAttributes() {
        attributesLoaded = false
        cachedAttributes = null
    }

    override fun getAbsolutePath(): String {
        val path = relativePath.toString()
        return "/$path"
    }

    override fun getName(): String {
        val name = relativePath.fileName.toString()
        return if (name.isNotEmpty()) name else "/"
    }

    override fun isHidden(): Boolean = false

    override fun isDirectory(): Boolean =
        if (cacheAttributes) getCachedAttributesOrNull()?.isDirectory == true else path.isDirectory()

    override fun isFile(): Boolean =
        if (cacheAttributes) {
            getCachedAttributesOrNull()?.isRegularFile == true
        } else {
            path.isRegularFile()
        }

    override fun doesExist(): Boolean =
        if (cacheAttributes) getCachedAttributesOrNull() != null else path.exists()

    override fun isReadable(): Boolean = path.isReadable

    override fun isWritable(): Boolean {
        if (user.authorize(WriteRequest(absolutePath)) == null) {
            return false
        }
        return !doesExist() || path.isWritable
    }

    override fun isRemovable(): Boolean {
        if (relativePath.nameCount == 1 && relativePath.getName(0).toString().isEmpty()) {
            return false
        }
        if (user.authorize(WriteRequest(absolutePath)) == null) {
            return false
        }
        return path.parent.isWritable
    }

    override fun getOwnerName(): String {
        if (cacheAttributes) {
            (getCachedAttributesOrNull() as? PosixFileAttributes)?.owner()?.name?.let { return it }
        }
        return try {
            path.getOwner().name
        } catch (ignored: UnsupportedOperationException) {
            null
        } catch (e: IOException) {
            e.printStackTrace()
            null
        } ?: "user"
    }

    override fun getGroupName(): String {
        if (cacheAttributes) {
            (getCachedAttributesOrNull() as? PosixFileAttributes)?.group()?.name?.let { return it }
        }
        val attributeView = path.getFileAttributeView(PosixFileAttributeView::class.java)
        return if (attributeView != null) {
            try {
                attributeView.readAttributes().group().name
            } catch (e: IOException) {
                e.printStackTrace()
                null
            }
        } else {
            null
        } ?: "group"
    }

    override fun getLinkCount(): Int = if (isDirectory) 3 else 1

    override fun getLastModified(): Long {
        if (cacheAttributes) {
            return getCachedAttributesOrNull()?.lastModifiedTime()?.toMillis() ?: 0
        }
        return try {
            path.getLastModifiedTime().toMillis()
        } catch (e: IOException) {
            e.printStackTrace()
            0
        }
    }

    override fun setLastModified(time: Long): Boolean =
        if (!isWritable) {
            false
        } else {
            try {
                path.setLastModifiedTime(FileTime.fromMillis(time))
                invalidateCachedAttributes()
                true
            } catch (e: IOException) {
                e.printStackTrace()
                false
            }
        }

    override fun getSize(): Long {
        if (cacheAttributes) {
            return getCachedAttributesOrNull()?.size() ?: 0
        }
        return try {
            path.size()
        } catch (e: IOException) {
            e.printStackTrace()
            0
        }
    }

    override fun getPhysicalFile(): Path = path

    override fun mkdir(): Boolean =
        if (!isWritable) {
            false
        } else {
            try {
                path.createDirectory()
                invalidateCachedAttributes()
                true
            } catch (e: IOException) {
                e.printStackTrace()
                false
            }
        }

    override fun delete(): Boolean =
        if (!isRemovable) {
            false
        } else {
            try {
                path.delete()
                invalidateCachedAttributes()
                true
            } catch (e: IOException) {
                e.printStackTrace()
                false
            }
        }

    override fun move(destination: FtpFile): Boolean {
        if (!(isRemovable && destination.isWritable)) {
            return false
        }
        val targetFtpFile = destination as ProviderFtpFile
        return try {
            path.moveTo(targetFtpFile.path)
            invalidateCachedAttributes()
            targetFtpFile.invalidateCachedAttributes()
            true
        } catch (e: IOException) {
            e.printStackTrace()
            false
        }
    }

    override fun listFiles(): List<ProviderFtpFile>? {
        val directoryStream = try {
            path.newDirectoryStream()
        } catch (e: IOException) {
            e.printStackTrace()
            return null
        }
        return directoryStream.use { stream ->
            stream.map {
                val resolvedPath = path.resolve(it)
                val childName = resolvedPath.fileName ?: it
                ProviderFtpFile(
                    resolvedPath, relativePath.resolve(childName), user, cacheAttributes = true
                )
            }.sorted()
        }
    }

    @Throws(IOException::class)
    override fun createOutputStream(offset: Long): OutputStream {
        if (!isWritable) {
            throw IOException("Not writable: $absolutePath")
        }
        invalidateCachedAttributes()
        return if (offset == 0L) {
            path.newOutputStream()
        } else {
            val channel = path.newByteChannel(StandardOpenOption.WRITE)
            var successful = false
            try {
                val size = channel.size()
                if (offset <= size) {
                    if (offset < size) {
                        channel.truncate(offset)
                    }
                    channel.position(offset)
                } else {
                    channel.position(offset - 1)
                    channel.write(ByteBuffer.allocate(1))
                }
                val outputStream = channel.newOutputStream()
                successful = true
                outputStream
            } finally {
                if (!successful) {
                    channel.close()
                }
            }
        }
    }

    @Throws(IOException::class)
    override fun createInputStream(offset: Long): InputStream {
        return if (offset == 0L) {
            path.newInputStream()
        } else {
            val channel = path.newByteChannel()
            var successful = false
            try {
                channel.position(offset)
                val inputStream = channel.newInputStream()
                successful = true
                inputStream
            } finally {
                if (!successful) {
                    channel.close()
                }
            }
        }
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) {
            return true
        }
        if (javaClass != other?.javaClass) {
            return false
        }
        other as ProviderFtpFile
        return path == other.path
    }

    override fun hashCode(): Int = path.hashCode()

    override fun compareTo(other: ProviderFtpFile): Int = path.compareTo(other.path)
}
