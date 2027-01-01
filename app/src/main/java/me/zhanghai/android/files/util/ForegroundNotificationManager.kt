/*
 * Copyright (c) 2020 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.util

import android.annotation.SuppressLint
import android.app.Notification
import android.app.Service
import android.os.Build
import androidx.core.app.ServiceCompat
import me.zhanghai.android.files.app.notificationManager
import me.zhanghai.android.files.compat.stopForegroundCompat

class ForegroundNotificationManager(
    private val service: Service,
    private val foregroundServiceType: Int = 0
) {
    private val notifications = mutableMapOf<Int, Notification>()

    private var foregroundId = 0
    private var placeholderId: Int? = null

    val isForeground: Boolean
        get() = synchronized(notifications) { foregroundId != 0 }

    fun notifyPlaceholder(id: Int, notification: Notification) {
        synchronized(notifications) {
            if (foregroundId != 0) {
                return
            }
            startForegroundCompat(id, notification)
            notifications[id] = notification
            foregroundId = id
            placeholderId = id
        }
    }

    @SuppressLint("MissingPermission")
    fun notify(id: Int, notification: Notification) {
        synchronized(notifications) {
            val activePlaceholderId = placeholderId
            if (activePlaceholderId != null && id != activePlaceholderId) {
                startForegroundCompat(id, notification)
                notifications[id] = notification
                foregroundId = id
                notifications -= activePlaceholderId
                notificationManager.cancel(activePlaceholderId)
                placeholderId = null
                return
            }
            if (notifications.isEmpty()) {
                startForegroundCompat(id, notification)
                notifications[id] = notification
                foregroundId = id
            } else {
                if (id == foregroundId) {
                    startForegroundCompat(id, notification)
                } else {
                    notificationManager.notify(id, notification)
                }
                notifications[id] = notification
            }
        }
    }

    fun cancel(id: Int) {
        synchronized(notifications) {
            if (id !in notifications) {
                return
            }
            if (id == placeholderId) {
                placeholderId = null
            }
            if (id == foregroundId) {
                if (notifications.size == 1) {
                    service.stopForegroundCompat(ServiceCompat.STOP_FOREGROUND_REMOVE)
                    notifications -= id
                    foregroundId = 0
                } else {
                    notifications.entries.find { it.key != id }!!.let {
                        startForegroundCompat(it.key, it.value)
                        foregroundId = it.key
                    }
                    notificationManager.cancel(id)
                    notifications -= id
                }
            } else {
                notificationManager.cancel(id)
                notifications -= id
            }
        }
    }

    private fun startForegroundCompat(id: Int, notification: Notification) {
        val serviceType = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            foregroundServiceType
        } else {
            0
        }
        if (serviceType != 0) {
            ServiceCompat.startForeground(service, id, notification, serviceType)
        } else {
            service.startForeground(id, notification)
        }
    }
}
