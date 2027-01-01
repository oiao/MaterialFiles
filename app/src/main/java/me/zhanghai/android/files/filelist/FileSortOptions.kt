/*
 * Copyright (c) 2018 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.filelist

import android.os.Parcelable
import kotlinx.parcelize.Parcelize
import me.zhanghai.android.files.file.FileItem
import me.zhanghai.android.files.util.asFileName

@Parcelize
data class FileSortOptions(
    val by: By,
    val order: Order,
    val isDirectoriesFirst: Boolean
) : Parcelable {
    fun createComparator(): Comparator<FileItem> = Comparator { a, b ->
        if (isDirectoriesFirst) {
            val dirA = a.attributes.isDirectory
            val dirB = b.attributes.isDirectory
            if (dirA != dirB) {
                return@Comparator if (dirA) -1 else 1
            }
        }
        var result = when (by) {
            By.NAME -> 0
            By.TYPE -> String.CASE_INSENSITIVE_ORDER.compare(extensionOf(a), extensionOf(b))
            By.SIZE -> a.attributes.size().compareTo(b.attributes.size())
            By.LAST_MODIFIED ->
                a.attributes.lastModifiedTime().compareTo(b.attributes.lastModifiedTime())
        }
        if (result == 0) {
            val nameA = a.nameCollationKey.sourceString
            val nameB = b.nameCollationKey.sourceString
            val unimportantA = isUnimportantPrefix(nameA)
            val unimportantB = isUnimportantPrefix(nameB)
            result = if (unimportantA != unimportantB) {
                if (unimportantA) 1 else -1
            } else {
                a.nameCollationKey.compareTo(b.nameCollationKey)
            }
        }
        if (order == Order.DESCENDING) {
            when {
                result < 0 -> 1
                result > 0 -> -1
                else -> 0
            }
        } else {
            result
        }
    }

    companion object {
        // Same behavior as Nautilus.
        private fun isUnimportantPrefix(name: String): Boolean =
            name.isNotEmpty() && (name[0] == '.' || name[0] == '#')

        private fun extensionOf(item: FileItem): String =
            if (item.attributes.isDirectory) {
                ""
            } else {
                item.nameCollationKey.sourceString.asFileName().extensions
            }
    }

    enum class By {
        NAME,
        TYPE,
        SIZE,
        LAST_MODIFIED
    }

    enum class Order {
        ASCENDING,
        DESCENDING
    }
}
