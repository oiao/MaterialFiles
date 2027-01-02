/*
 * Copyright (c) 2026 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.file.OpenOption
import java8.nio.file.Path
import java.io.IOException
import java.io.OutputStream

interface AbortableOutputStream {
    fun abort()
}

interface TrackedUploadOutputStream : AbortableOutputStream {
    /** Highest contiguous file offset whose writes have all been acknowledged by the server. */
    val verifiedContiguousOffset: Long

    /** True if writes past [verifiedContiguousOffset] may have been submitted before a failure. */
    val hasUncertainWrites: Boolean
}

interface RemoteTransferProvider {
    fun supportsAtomicPartUpload(): Boolean = true

    fun supportsResumeUpload(): Boolean = true

    @Throws(IOException::class)
    fun newUploadOutputStream(
        file: Path,
        size: Long,
        appendOffset: Long = 0L,
        vararg options: OpenOption
    ): OutputStream

    @Throws(IOException::class)
    fun uploadFromSource(
        source: Path,
        target: Path,
        size: Long,
        copyOptions: CopyOptions
    ): Boolean = false

    fun discardResumable(source: Path, target: Path) {}
}
