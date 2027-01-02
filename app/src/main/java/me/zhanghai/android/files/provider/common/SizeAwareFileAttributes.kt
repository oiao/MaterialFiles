/*
 * Copyright (c) 2026 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.file.attribute.BasicFileAttributes

interface SizeAwareFileAttributes : BasicFileAttributes {
    fun isSizeKnown(): Boolean = true
}

fun BasicFileAttributes.knownSizeOrMinusOne(): Long {
    if (this is SizeAwareFileAttributes && !isSizeKnown()) {
        return -1L
    }
    return size().takeIf { it >= 0L } ?: -1L
}
