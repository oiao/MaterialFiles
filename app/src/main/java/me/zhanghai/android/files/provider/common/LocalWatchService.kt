/*
 * Copyright (c) 2022 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.common

import java8.nio.channels.SeekableByteChannel
import java8.nio.file.Path
import java8.nio.file.StandardWatchEventKinds
import java8.nio.file.WatchEvent
import me.zhanghai.android.files.provider.FileSystemProviders
import java.io.IOException
import java.io.OutputStream
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicBoolean

class LocalWatchService : AbstractWatchService<LocalWatchKey>() {
    private val keys = mutableMapOf<Path, LocalWatchKey>()

    init {
        synchronized(services) { services.add(this) }
    }

    @Throws(IOException::class)
    fun register(
        path: Path,
        kinds: Array<WatchEvent.Kind<*>>,
        vararg modifiers: WatchEvent.Modifier
    ): LocalWatchKey {
        val kindSet = mutableSetOf<WatchEvent.Kind<*>>()
        for (kind in kinds) {
            when (kind) {
                StandardWatchEventKinds.ENTRY_CREATE, StandardWatchEventKinds.ENTRY_DELETE,
                StandardWatchEventKinds.ENTRY_MODIFY -> kindSet += kind
                // Ignored.
                StandardWatchEventKinds.OVERFLOW -> {}
                else -> throw UnsupportedOperationException(kind.name())
            }
        }
        for (modifier in modifiers) {
            throw UnsupportedOperationException(modifier.name())
        }
        synchronized(keys) {
            var key = keys[path]
            if (key != null) {
                key.kinds = kindSet
            } else {
                key = LocalWatchKey(this, path, kindSet)
                keys[path] = key
            }
            return key
        }
    }

    override fun cancel(key: LocalWatchKey) {
        synchronized(keys) { keys.remove(key.watchable())!! }
    }

    @Throws(IOException::class)
    override fun onClose() {
        synchronized(keys) { keys.clear() }
        synchronized(services) { services.remove(this) }
    }

    private fun onWatchEvent(path: Path, kind: WatchEvent.Kind<Path>) {
        val pathParent = path.parent
        synchronized(keys) {
            for ((keyPath, key) in keys) {
                if (keyPath == path || keyPath == pathParent) {
                    if (kind !in key.kinds) {
                        continue
                    }
                    if (FileSystemProviders.overflowWatchEvents) {
                        key.addEvent(StandardWatchEventKinds.OVERFLOW, null)
                    } else {
                        key.addEvent(kind, path)
                    }
                }
            }
        }
    }

    companion object {
        private val services = mutableSetOf<LocalWatchService>()

        fun onEntryCreated(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_CREATE)
        }

        fun onEntryDeleted(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_DELETE)
        }

        fun onEntryModified(path: Path) {
            onWatchEvent(path, StandardWatchEventKinds.ENTRY_MODIFY)
        }

        private fun onWatchEvent(path: Path, kind: WatchEvent.Kind<Path>) {
            synchronized(services) {
                services.forEach { it.onWatchEvent(path, kind) }
            }
        }
    }
}

fun NotifyEntryModifiedSeekableByteChannel(
    channel: SeekableByteChannel,
    path: Path,
    isModifiedInitially: Boolean = false
): SeekableByteChannel =
    if (channel is ForceableChannel) {
        NotifyEntryModifiedForceableSeekableByteChannel(channel, path, isModifiedInitially)
    } else {
        NotifyEntryModifiedNonForceableSeekableByteChannel(channel, path, isModifiedInitially)
    }

private class NotifyEntryModifiedNonForceableSeekableByteChannel(
    channel: SeekableByteChannel,
    private val path: Path,
    isModifiedInitially: Boolean
) : DelegateNonForceableSeekableByteChannel(channel) {
    @Volatile
    private var isModified = isModifiedInitially

    private val isClosed = AtomicBoolean(false)

    override fun write(src: ByteBuffer): Int =
        super.write(src).also {
            if (it > 0) {
                isModified = true
                LocalWatchService.onEntryModified(path)
            }
        }

    override fun truncate(size: Long): SeekableByteChannel =
        super.truncate(size).also {
            isModified = true
            LocalWatchService.onEntryModified(path)
        }

    override fun close() {
        super.close()

        if (isClosed.compareAndSet(false, true) && isModified) {
            LocalWatchService.onEntryModified(path)
        }
    }
}

private class NotifyEntryModifiedForceableSeekableByteChannel(
    channel: SeekableByteChannel,
    private val path: Path,
    isModifiedInitially: Boolean
) : DelegateForceableSeekableByteChannel(channel) {
    @Volatile
    private var isModified = isModifiedInitially

    private val isClosed = AtomicBoolean(false)

    override fun write(src: ByteBuffer): Int =
        super.write(src).also {
            if (it > 0) {
                isModified = true
                LocalWatchService.onEntryModified(path)
            }
        }

    override fun truncate(size: Long): SeekableByteChannel =
        super.truncate(size).also {
            isModified = true
            LocalWatchService.onEntryModified(path)
        }

    override fun close() {
        super.close()

        if (isClosed.compareAndSet(false, true) && isModified) {
            LocalWatchService.onEntryModified(path)
        }
    }
}

class NotifyEntryModifiedOutputStream(
    private val outputStream: OutputStream,
    private val path: Path
) : DelegateOutputStream(outputStream), AbortableOutputStream {
    @Volatile
    private var isAborted = false

    private val isClosed = AtomicBoolean(false)

    override fun abort() {
        isAborted = true
        (outputStream as? AbortableOutputStream)?.abort()
    }

    override fun close() {
        super.close()

        if (isClosed.compareAndSet(false, true) && !isAborted) {
            LocalWatchService.onEntryModified(path)
        }
    }
}
