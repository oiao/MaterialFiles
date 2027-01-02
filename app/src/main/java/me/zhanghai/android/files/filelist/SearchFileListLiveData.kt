/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.filelist

import android.os.SystemClock
import java8.nio.file.Path
import me.zhanghai.android.files.app.AppExecutors
import me.zhanghai.android.files.file.FileItem
import me.zhanghai.android.files.file.loadFileItem
import me.zhanghai.android.files.provider.common.search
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

class SearchFileListLiveData(
    private val path: Path,
    private val query: String
) : CloseableLiveData<Stateful<List<FileItem>>>() {
    private var future: Future<Unit>? = null

    private val loadGeneration = AtomicLong()

    init {
        loadValue()
    }

    fun loadValue() {
        val generation = loadGeneration.incrementAndGet()
        future?.cancel(true)
        value = Loading(emptyList())
        future = AppExecutors.backgroundTaskExecutor.submit<Unit> {
            if (Thread.currentThread().isInterrupted || loadGeneration.get() != generation) {
                return@submit
            }
            val fileList = mutableListOf<FileItem>()
            var lastPostedCount = 0
            var lastPostTimeMillis = SystemClock.elapsedRealtime()
            try {
                path.search(query, INTERVAL_MILLIS) { paths: List<Path> ->
                    for (childPath in paths) {
                        if (Thread.currentThread().isInterrupted ||
                            loadGeneration.get() != generation) {
                            throw InterruptedIOException()
                        }
                        val fileItem = try {
                            childPath.loadFileItem()
                        } catch (e: InterruptedIOException) {
                            if (e !is SocketTimeoutException) {
                                throw e
                            }
                            e.printStackTrace()
                            continue
                        } catch (e: IOException) {
                            e.printStackTrace()
                            // TODO: Support file without information.
                            continue
                        }
                        fileList.add(fileItem)
                    }
                    if (fileList.size > lastPostedCount) {
                        val now = SystemClock.elapsedRealtime()
                        val minInterval = when {
                            fileList.size >= 4000 -> 1500L
                            fileList.size >= 1000 -> 1000L
                            else -> INTERVAL_MILLIS
                        }
                        if (lastPostedCount == 0 || now - lastPostTimeMillis >= minInterval) {
                            lastPostedCount = fileList.size
                            lastPostTimeMillis = now
                            if (!Thread.currentThread().isInterrupted &&
                                loadGeneration.get() == generation) {
                                postValue(Loading(fileList.toList()))
                            }
                        }
                    }
                }
                if (!Thread.currentThread().isInterrupted && loadGeneration.get() == generation) {
                    postValue(Success(fileList.toList()))
                }
            } catch (e: InterruptedException) {
                // Cancelled; do not publish a stale failure.
            } catch (e: Exception) {
                if (e is InterruptedIOException && e !is SocketTimeoutException) {
                    // Cancelled; do not publish a stale failure.
                } else if (!Thread.currentThread().isInterrupted
                    && loadGeneration.get() == generation) {
                    postValue(Failure(fileList.toList(), e))
                }
            }
        }
    }

    override fun close() {
        loadGeneration.incrementAndGet()
        future?.cancel(true)
    }

    companion object {
        private const val INTERVAL_MILLIS = 500L
    }
}
