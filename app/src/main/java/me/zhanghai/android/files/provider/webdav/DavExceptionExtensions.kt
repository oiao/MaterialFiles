package me.zhanghai.android.files.provider.webdav

import at.bitfire.dav4jvm.exception.DavException
import at.bitfire.dav4jvm.exception.ForbiddenException
import at.bitfire.dav4jvm.exception.NotFoundException
import at.bitfire.dav4jvm.exception.PreconditionFailedException
import at.bitfire.dav4jvm.exception.UnauthorizedException
import java8.nio.file.AccessDeniedException
import java8.nio.file.FileAlreadyExistsException
import java8.nio.file.FileSystemException
import java8.nio.file.NoSuchFileException
import me.zhanghai.android.files.provider.webdav.client.DavIOException
import java.io.IOException
import java.io.InterruptedIOException
import java.net.SocketTimeoutException

fun DavException.toFileSystemException(
    file: String?,
    other: String? = null
): IOException {
    return when (this) {
        is DavIOException -> {
            val ioCause = cause
            if (ioCause is InterruptedIOException && ioCause !is SocketTimeoutException) {
                return ioCause
            }
            return FileSystemException(file, other, message).apply { initCause(ioCause) }
        }
        is UnauthorizedException, is ForbiddenException ->
            AccessDeniedException(file, other, message)
        is NotFoundException -> NoSuchFileException(file, other, message)
        is PreconditionFailedException -> FileAlreadyExistsException(file, other, message)
        else -> FileSystemException(file, other, message)
    }.apply { initCause(this@toFileSystemException) }
}
