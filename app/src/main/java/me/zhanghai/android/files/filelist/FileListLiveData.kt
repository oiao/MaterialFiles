/*
 * Copyright (c) 2018 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.filelist

import java8.nio.file.DirectoryIteratorException
import java8.nio.file.Path
import me.zhanghai.android.files.app.AppExecutors
import me.zhanghai.android.files.file.FileItem
import me.zhanghai.android.files.file.loadFileItem
import me.zhanghai.android.files.provider.common.newDirectoryStream
import me.zhanghai.android.files.util.CloseableLiveData
import me.zhanghai.android.files.util.Failure
import me.zhanghai.android.files.util.Loading
import me.zhanghai.android.files.util.Stateful
import me.zhanghai.android.files.util.Success
import java.io.IOException
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.util.concurrent.Future
import java.util.concurrent.atomic.AtomicLong

class FileListLiveData(
    private val path: Path,
    private val sortOptionsProvider: () -> FileSortOptions? = { null }
) : CloseableLiveData<Stateful<List<FileItem>>>() {
    private var future: Future<Unit>? = null

    private val loadGeneration = AtomicLong()

    private val observer: PathObserver

    @Volatile
    private var isChangedWhileInactive = false

    @Volatile
    private var isClosed = false

    init {
        loadValue()
        observer = PathObserver(path) { onChangeObserved() }
    }

    fun loadValue() {
        if (isClosed) {
            return
        }
        val generation = loadGeneration.incrementAndGet()
        future?.cancel(true)
        val previousValue = value?.value
        val sortOptions = sortOptionsProvider()
        value = Loading(previousValue)
        future = AppExecutors.ioExecutor.submit<Unit> {
            if (Thread.currentThread().isInterrupted || loadGeneration.get() != generation) {
                return@submit
            }
            val result = try {
                path.newDirectoryStream().use { directoryStream ->
                    val fileList = mutableListOf<FileItem>()
                    for (childPath in directoryStream) {
                        if (Thread.currentThread().isInterrupted ||
                            loadGeneration.get() != generation) {
                            return@submit
                        }
                        try {
                            fileList.add(childPath.loadFileItem())
                        } catch (e: InterruptedIOException) {
                            if (e !is SocketTimeoutException) {
                                return@submit
                            }
                            e.printStackTrace()
                        } catch (e: DirectoryIteratorException) {
                            // TODO: Ignoring such a file can be misleading and we need to support
                            //  files without information.
                            e.printStackTrace()
                        } catch (e: IOException) {
                            e.printStackTrace()
                        }
                    }
                    if (Thread.currentThread().isInterrupted ||
                        loadGeneration.get() != generation) {
                        return@submit
                    }
                    if (sortOptions != null && fileList.size > 1) {
                        fileList.sortWith(sortOptions.createComparator())
                    }
                    Success(fileList as List<FileItem>)
                }
            } catch (e: InterruptedException) {
                return@submit
            } catch (e: Exception) {
                if ((e is InterruptedIOException && e !is SocketTimeoutException)
                    || Thread.currentThread().isInterrupted
                    || loadGeneration.get() != generation) {
                    return@submit
                }
                Failure(previousValue, e)
            }
            if (!Thread.currentThread().isInterrupted && loadGeneration.get() == generation) {
                postValue(result)
            }
        }
    }

    private fun onChangeObserved() {
        if (isClosed) {
            return
        }
        if (hasActiveObservers()) {
            loadValue()
        } else {
            isChangedWhileInactive = true
        }
    }

    override fun onActive() {
        if (isChangedWhileInactive) {
            loadValue()
            isChangedWhileInactive = false
        }
    }

    override fun close() {
        isClosed = true
        loadGeneration.incrementAndGet()
        observer.close()
        future?.cancel(true)
    }
}
