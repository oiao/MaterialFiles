/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.filejob

import me.zhanghai.android.files.util.showToast
import java.io.IOException
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

abstract class FileJob {
    val id = nextId()

    internal lateinit var service: FileJobService
        private set

    private val started = AtomicBoolean(false)

    fun runOn(service: FileJobService) {
        if (!started.compareAndSet(false, true)) {
            return
        }
        this.service = service
        try {
            run()
            // TODO: Toast
        } catch (e: InterruptedIOException) {
            if (e is SocketTimeoutException) {
                e.printStackTrace()
                service.showToast(e.toString())
            } else {
                // TODO
                e.printStackTrace()
            }
        } catch (e: Exception) {
            e.printStackTrace()
            service.showToast(e.toString())
        } finally {
            service.notificationManager.cancel(id)
        }
    }

    internal fun notifyCancelledBeforeStart() {
        if (started.compareAndSet(false, true)) {
            onCancelledBeforeStart()
        }
    }

    protected open fun onCancelledBeforeStart() {}

    @Throws(IOException::class)
    protected abstract fun run()

    companion object {
        private val idCounter = AtomicInteger(1)

        private fun nextId(): Int {
            while (true) {
                val id = idCounter.getAndIncrement()
                if (id > 0) {
                    return id
                }
                idCounter.compareAndSet(id + 1, 1)
            }
        }
    }
}
