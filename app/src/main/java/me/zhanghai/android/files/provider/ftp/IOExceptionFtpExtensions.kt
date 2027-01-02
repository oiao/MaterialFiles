package me.zhanghai.android.files.provider.ftp

import java8.nio.file.FileSystemException
import me.zhanghai.android.files.provider.ftp.client.NegativeReplyCodeException
import java.io.IOException
import java.io.InterruptedIOException
import java.net.SocketTimeoutException

fun IOException.toFileSystemExceptionForFtp(
    file: String?,
    other: String? = null
): IOException =
    when (this) {
        is SocketTimeoutException ->
            FileSystemException(file, other, message)
                .apply { initCause(this@toFileSystemExceptionForFtp) }
        is InterruptedIOException -> this
        is NegativeReplyCodeException -> toFileSystemException(file, other)
        else ->
            FileSystemException(file, other, message)
                .apply { initCause(this@toFileSystemExceptionForFtp) }
    }
