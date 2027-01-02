/*
 * Copyright (c) 2019 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.filejob

import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import androidx.annotation.MainThread
import androidx.core.content.ContextCompat
import java8.nio.file.Path
import me.zhanghai.android.files.R
import me.zhanghai.android.files.compat.removeFirstCompat
import me.zhanghai.android.files.file.MimeType
import me.zhanghai.android.files.provider.common.PosixFileModeBit
import me.zhanghai.android.files.provider.common.PosixGroup
import me.zhanghai.android.files.provider.common.PosixUser
import me.zhanghai.android.files.util.ForegroundNotificationManager
import me.zhanghai.android.files.util.WakeWifiLock
import me.zhanghai.android.files.util.removeFirst
import java.util.concurrent.Future
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class FileJobService : Service() {
    private lateinit var wakeWifiLock: WakeWifiLock

    internal lateinit var notificationManager: ForegroundNotificationManager
        private set

    private val mainHandler = Handler(Looper.getMainLooper())

    private val executorService = ThreadPoolExecutor(
        MAX_CONCURRENT_JOBS,
        MAX_CONCURRENT_JOBS,
        60L,
        TimeUnit.SECONDS,
        LinkedBlockingQueue(),
        object : ThreadFactory {
            private val threadId = AtomicInteger()

            override fun newThread(r: Runnable): Thread =
                Thread(r, "FileJob-${threadId.getAndIncrement()}")
        }
    ).apply {
        allowCoreThreadTimeOut(true)
    }

    private val runningJobs = mutableMapOf<FileJob, Future<*>>()

    override fun onCreate() {
        super.onCreate()

        wakeWifiLock = WakeWifiLock(FileJobService::class.java.simpleName)
        val serviceType = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE
        } else {
            0
        }
        notificationManager = ForegroundNotificationManager(this, serviceType)
        instance = this

        ensureForegroundPlaceholder()
        while (pendingJobs.isNotEmpty()) {
            startJob(pendingJobs.removeFirstCompat())
        }
        stopIfIdle()
    }

    override fun onBind(intent: Intent): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        ensureForegroundPlaceholder()
        stopIfIdle()
        return START_NOT_STICKY
    }

    override fun onTimeout(startId: Int, fgsType: Int) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.VANILLA_ICE_CREAM) {
            super.onTimeout(startId, fgsType)
        }
        val cancelledJobs = mutableListOf<FileJob>()
        while (pendingJobs.isNotEmpty()) {
            cancelledJobs += pendingJobs.removeFirstCompat()
        }
        synchronized(runningJobs) {
            while (runningJobs.isNotEmpty()) {
                val (job, future) = runningJobs.removeFirst()
                future.cancel(true)
                cancelledJobs += job
            }
            updateWakeWifiLockLocked()
        }
        cancelledJobs.forEach { it.notifyCancelledBeforeStart() }
        notificationManager.cancel(FOREGROUND_PLACEHOLDER_NOTIFICATION_ID)
        stopSelf(startId)
        stopSelf()
    }

    private fun ensureForegroundPlaceholder() {
        if (!notificationManager.isForeground) {
            val notification = fileJobNotificationTemplate.createBuilder(this)
                .setContentTitle(getString(R.string.notification_channel_file_job_name))
                .setProgress(0, 0, true)
                .build()
            notificationManager.notifyPlaceholder(FOREGROUND_PLACEHOLDER_NOTIFICATION_ID, notification)
        }
    }

    private fun stopIfIdle() {
        mainHandler.post {
            if (instance === this && jobCount == 0 && pendingJobs.isEmpty()) {
                notificationManager.cancel(FOREGROUND_PLACEHOLDER_NOTIFICATION_ID)
                stopSelf()
            }
        }
    }

    private val jobCount: Int
        get() = synchronized(runningJobs) { runningJobs.size }

    private fun startJob(job: FileJob) {
        // Synchronize on runningJobs to prevent a job from removing itself before being added.
        synchronized(runningJobs) {
            val future = executorService.submit {
                try {
                    job.runOn(this)
                } finally {
                    val isIdle = synchronized(runningJobs) {
                        runningJobs.remove(job)
                        updateWakeWifiLockLocked()
                        runningJobs.isEmpty()
                    }
                    if (isIdle) {
                        stopIfIdle()
                    }
                }
            }
            runningJobs[job] = future
            updateWakeWifiLockLocked()
        }
    }

    private fun cancelJob(id: Int) {
        var cancelledJob: FileJob? = null
        val isIdle = synchronized(runningJobs) {
            runningJobs.removeFirst { it.key.id == id }?.let { (job, future) ->
                future.cancel(true)
                cancelledJob = job
            }
            updateWakeWifiLockLocked()
            runningJobs.isEmpty()
        }
        cancelledJob?.notifyCancelledBeforeStart()
        if (isIdle) {
            stopIfIdle()
        }
    }

    override fun onDestroy() {
        super.onDestroy()

        if (instance === this) {
            instance = null
        }

        val cancelledJobs = mutableListOf<FileJob>()
        synchronized(runningJobs) {
            while (runningJobs.isNotEmpty()) {
                val (job, future) = runningJobs.removeFirst()
                future.cancel(true)
                cancelledJobs += job
            }
            updateWakeWifiLockLocked()
        }
        cancelledJobs.forEach { it.notifyCancelledBeforeStart() }
        notificationManager.cancel(FOREGROUND_PLACEHOLDER_NOTIFICATION_ID)
        executorService.shutdownNow()
    }

    // Synchronize on runningJobs to avoid the potential race condition that the lock is
    // acquired after all jobs are finished in a very short time.
    private fun updateWakeWifiLockLocked() {
        wakeWifiLock.isAcquired = jobCount > 0
    }

    companion object {
        private const val MAX_CONCURRENT_JOBS = 4
        private const val FOREGROUND_PLACEHOLDER_NOTIFICATION_ID = -1

        private var instance: FileJobService? = null

        private val pendingJobs = mutableListOf<FileJob>()

        val runningJobCount: Int
            @MainThread
            get() = instance?.jobCount ?: 0

        @MainThread
        private fun startJob(job: FileJob, context: Context) {
            val instance = instance
            if (instance != null) {
                instance.startJob(job)
            } else {
                pendingJobs.add(job)
                ContextCompat.startForegroundService(
                    context, Intent(context, FileJobService::class.java)
                )
            }
        }

        fun archive(
            sources: List<Path>,
            archiveFile: Path,
            format: Int,
            filter: Int,
            password: String?,
            context: Context
        ) {
            startJob(ArchiveFileJob(sources, archiveFile, format, filter, password), context)
        }

        fun copy(sources: List<Path>, targetDirectory: Path, context: Context) {
            startJob(CopyFileJob(sources, targetDirectory), context)
        }

        fun create(path: Path, createDirectory: Boolean, context: Context) {
            startJob(CreateFileJob(path, createDirectory), context)
        }

        fun delete(paths: List<Path>, context: Context) {
            startJob(DeleteFileJob(paths), context)
        }

        fun move(sources: List<Path>, targetDirectory: Path, context: Context) {
            startJob(MoveFileJob(sources, targetDirectory), context)
        }

        fun installApk(file: Path, context: Context) {
            startJob(InstallApkJob(file), context)
        }

        fun open(file: Path, mimeType: MimeType, withChooser: Boolean, context: Context) {
            startJob(OpenFileJob(file, mimeType, withChooser), context)
        }

        fun rename(path: Path, newName: String, context: Context) {
            startJob(RenameFileJob(path, newName), context)
        }

        fun restoreSeLinuxContext(path: Path, recursive: Boolean, context: Context) {
            startJob(RestoreFileSeLinuxContextJob(path, recursive), context)
        }

        fun save(source: Path, target: Path, context: Context) {
            startJob(SaveFileJob(source, target), context)
        }

        fun setGroup(path: Path, group: PosixGroup, recursive: Boolean, context: Context) {
            startJob(SetFileGroupJob(path, group, recursive), context)
        }

        fun setMode(
            path: Path,
            mode: Set<PosixFileModeBit>,
            recursive: Boolean,
            uppercaseX: Boolean,
            context: Context
        ) {
            startJob(SetFileModeJob(path, mode, recursive, uppercaseX), context)
        }

        fun setOwner(path: Path, owner: PosixUser, recursive: Boolean, context: Context) {
            startJob(SetFileOwnerJob(path, owner, recursive), context)
        }

        fun setSeLinuxContext(
            path: Path,
            seLinuxContext: String,
            recursive: Boolean,
            context: Context
        ) {
            startJob(SetFileSeLinuxContextJob(path, seLinuxContext, recursive), context)
        }

        fun write(
            file: Path,
            content: ByteArray,
            context: Context,
            listener: ((Boolean) -> Unit)?
        ) {
            startJob(WriteFileJob(file, content, listener), context)
        }

        @MainThread
        fun cancelJob(id: Int) {
            pendingJobs.removeFirst { it.id == id }?.notifyCancelledBeforeStart()
            instance?.cancelJob(id)
        }
    }
}
