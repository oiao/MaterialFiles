/*
 * Copyright (c) 2024 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.webdav

import at.bitfire.dav4jvm.exception.DavException
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.NoSuchFileException
import java8.nio.file.StandardCopyOption
import me.zhanghai.android.files.provider.common.AbortableOutputStream
import me.zhanghai.android.files.provider.common.CopyOptions
import me.zhanghai.android.files.provider.common.copyTo
import me.zhanghai.android.files.provider.webdav.client.Client
import me.zhanghai.android.files.provider.webdav.client.isDirectory
import me.zhanghai.android.files.provider.webdav.client.isSymbolicLink
import me.zhanghai.android.files.provider.webdav.client.lastModifiedTime
import me.zhanghai.android.files.provider.webdav.client.size
import java.io.IOException
import java.io.InterruptedIOException

internal object WebDavCopyMove {
    @Throws(IOException::class)
    fun copy(source: WebDavPath, target: WebDavPath, copyOptions: CopyOptions) {
        if (copyOptions.atomicMove) {
            throw UnsupportedOperationException(StandardCopyOption.ATOMIC_MOVE.toString())
        }
        val sourceResponse = try {
            Client.findProperties(source, copyOptions.noFollowLinks)
        } catch (e: DavException) {
            throw e.toFileSystemException(source.toString())
        }
        val targetFile = try {
            Client.findPropertiesOrNull(target, true)
        } catch (e: DavException) {
            throw e.toFileSystemException(target.toString())
        }
        val sourceSize = sourceResponse.size
        if (targetFile != null) {
            if (source == target) {
                copyOptions.progressListener?.invoke(sourceSize)
                return
            }
            if (!copyOptions.replaceExisting) {
                throw FileAlreadyExistsException(source.toString(), target.toString(), null)
            }
        }
        when {
            sourceResponse.isDirectory -> {
                if (targetFile != null) {
                    try {
                        Client.delete(target)
                    } catch (e: DavException) {
                        throw e.toFileSystemException(target.toString())
                    }
                }
                try {
                    Client.makeCollection(target)
                } catch (e: DavException) {
                    throw e.toFileSystemException(target.toString())
                }
                copyOptions.progressListener?.invoke(sourceSize)
            }
            sourceResponse.isSymbolicLink ->
                throw UnsupportedOperationException("Cannot copy symbolic links")
            else -> {
                var serverSideCopied = false
                if (source.authority == target.authority) {
                    try {
                        Client.copy(source, target, copyOptions.replaceExisting)
                        serverSideCopied = true
                    } catch (e: DavException) {
                        val mapped = e.toFileSystemException(source.toString(), target.toString())
                        if (mapped is InterruptedIOException) {
                            throw mapped
                        }
                        // Fall back to streaming copy if server doesn't support RFC 4918 COPY.
                    }
                }
                if (serverSideCopied) {
                    copyOptions.progressListener?.invoke(sourceSize)
                } else {
                    if (targetFile != null) {
                        try {
                            Client.delete(target)
                        } catch (e: DavException) {
                            throw e.toFileSystemException(target.toString())
                        }
                    }
                    val sourceInputStream = try {
                        Client.get(source)
                    } catch (e: DavException) {
                        throw e.toFileSystemException(source.toString())
                    }
                    try {
                        val targetOutputStream = try {
                            Client.put(target, sourceSize)
                        } catch (e: DavException) {
                            throw e.toFileSystemException(target.toString())
                        }
                        var successful = false
                        try {
                            sourceInputStream.copyTo(
                                targetOutputStream, copyOptions.progressIntervalMillis,
                                copyOptions.progressListener
                            )
                            successful = true
                        } catch (t: Throwable) {
                            (targetOutputStream as? AbortableOutputStream)?.abort()
                            throw t
                        } finally {
                            try {
                                targetOutputStream.close()
                            } catch (e: DavException) {
                                if (successful) {
                                    successful = false
                                    throw e.toFileSystemException(target.toString())
                                }
                                e.printStackTrace()
                            } catch (e: IOException) {
                                if (successful) {
                                    successful = false
                                    throw e
                                }
                                e.printStackTrace()
                            } finally {
                                if (!successful) {
                                    try {
                                        Client.delete(target)
                                    } catch (e: DavException) {
                                        e.printStackTrace()
                                    }
                                }
                            }
                        }
                    } finally {
                        try {
                            sourceInputStream.close()
                        } catch (e: DavException) {
                            throw e.toFileSystemException(source.toString())
                        }
                    }
                }
            }
        }
        // We don't take error when copying attribute fatal, so errors will only be logged from now
        // on.
        if (!sourceResponse.isSymbolicLink) {
            val lastModifiedTime = sourceResponse.lastModifiedTime
            if (lastModifiedTime != null) {
                try {
                    Client.setLastModifiedTime(target, lastModifiedTime)
                } catch (e: DavException) {
                    e.printStackTrace()
                }
            }
        }
    }

    @Throws(IOException::class)
    fun move(source: WebDavPath, target: WebDavPath, copyOptions: CopyOptions) {
        val sourceResponse = try {
            Client.findProperties(source, copyOptions.noFollowLinks)
        } catch (e: DavException) {
            throw e.toFileSystemException(source.toString())
        }
        val targetResponse = try {
            Client.findPropertiesOrNull(target, true)
        } catch (e: DavException) {
            throw e.toFileSystemException(target.toString())
        }
        val sourceSize = sourceResponse.size
        if (targetResponse != null) {
            if (source == target) {
                copyOptions.progressListener?.invoke(sourceSize)
                return
            }
            if (!copyOptions.replaceExisting) {
                throw FileAlreadyExistsException(source.toString(), target.toString(), null)
            }
        }
        var renameSuccessful = false
        var renameException: DavException? = null
        try {
            Client.move(source, target, copyOptions.replaceExisting)
            renameSuccessful = true
        } catch (e: DavException) {
            val mapped = e.toFileSystemException(source.toString(), target.toString())
            if (mapped is InterruptedIOException) {
                throw mapped
            }
            renameException = e
        }
        if (!renameSuccessful && targetResponse != null && copyOptions.replaceExisting) {
            try {
                Client.delete(target)
                Client.move(source, target, false)
                renameSuccessful = true
            } catch (e: DavException) {
                val mapped = e.toFileSystemException(source.toString(), target.toString())
                if (mapped is InterruptedIOException) {
                    throw mapped
                }
                renameException = e
            }
        }
        if (renameSuccessful) {
            copyOptions.progressListener?.invoke(sourceSize)
            return
        }
        if (copyOptions.atomicMove) {
            throw renameException?.toFileSystemException(source.toString(), target.toString())
                ?: AssertionError()
        }
        var copyOptions = copyOptions
        if (!copyOptions.copyAttributes || !copyOptions.noFollowLinks) {
            copyOptions = CopyOptions(
                copyOptions.replaceExisting, true, false, true, copyOptions.progressIntervalMillis,
                copyOptions.progressListener
            )
        }
        copy(source, target, copyOptions)
        try {
            Client.delete(source)
        } catch (e: DavException) {
            if (e.toFileSystemException(source.toString()) !is NoSuchFileException) {
                try {
                    Client.delete(target)
                } catch (e2: DavException) {
                    e.addSuppressed(e2.toFileSystemException(target.toString()))
                }
            }
            throw e.toFileSystemException(source.toString())
        }
    }
}
