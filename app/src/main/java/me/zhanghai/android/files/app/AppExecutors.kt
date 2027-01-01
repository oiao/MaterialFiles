/*
 * Copyright (c) 2026 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.app

import java.util.concurrent.ExecutorService
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

object AppExecutors {
    private val ioThreadCount =
        (Runtime.getRuntime().availableProcessors() * 2).coerceIn(4, 12)

    val ioExecutor: ExecutorService = createBoundedExecutor(
        namePrefix = "MaterialFiles-IO",
        maxThreads = ioThreadCount,
        keepAliveSeconds = 30L
    )

    val backgroundTaskExecutor: ExecutorService = createBoundedExecutor(
        namePrefix = "MaterialFiles-BG",
        maxThreads = 4,
        keepAliveSeconds = 30L
    )

    private fun createBoundedExecutor(
        namePrefix: String,
        maxThreads: Int,
        keepAliveSeconds: Long
    ): ExecutorService {
        val threadIndex = AtomicInteger(1)
        val threadFactory = ThreadFactory { runnable ->
            Thread(runnable, "$namePrefix-${threadIndex.getAndIncrement()}").apply {
                isDaemon = true
            }
        }
        return ThreadPoolExecutor(
            maxThreads,
            maxThreads,
            keepAliveSeconds,
            TimeUnit.SECONDS,
            LinkedBlockingQueue(),
            threadFactory
        ).apply {
            allowCoreThreadTimeOut(true)
        }
    }
}
