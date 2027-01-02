/*
 * Copyright (c) 2024 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.fileproperties.checksum

import java8.nio.file.Path
import me.zhanghai.android.files.app.AppExecutors
import me.zhanghai.android.files.fileproperties.PathObserverLiveData
import me.zhanghai.android.files.provider.common.newInputStream
import me.zhanghai.android.files.util.Failure
import me.zhanghai.android.files.util.Loading
import me.zhanghai.android.files.util.Stateful
import me.zhanghai.android.files.util.Success
import me.zhanghai.android.files.util.toHexString
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.util.concurrent.Future
import java.util.concurrent.atomic.AtomicLong

class ChecksumInfoLiveData(path: Path) : PathObserverLiveData<Stateful<ChecksumInfo>>(path) {
    private var future: Future<Unit>? = null

    private val loadGeneration = AtomicLong()

    init {
        loadValue()
        observe()
    }

    override fun loadValue() {
        val generation = loadGeneration.incrementAndGet()
        future?.cancel(true)
        val previousValue = value?.value
        value = Loading(previousValue)
        future = AppExecutors.backgroundTaskExecutor.submit<Unit> {
            if (Thread.currentThread().isInterrupted || loadGeneration.get() != generation) {
                return@submit
            }
            val result = try {
                val messageDigests =
                    ChecksumInfo.Algorithm.entries.associateWith { it.createMessageDigest() }
                val digestList = messageDigests.values.toList()
                path.newInputStream().use { inputStream ->
                    val buffer = ByteArray(CHECKSUM_BUFFER_SIZE)
                    while (true) {
                        if (Thread.currentThread().isInterrupted ||
                            loadGeneration.get() != generation) {
                            return@submit
                        }
                        val readSize = inputStream.read(buffer)
                        if (readSize == -1) {
                            break
                        }
                        for (digest in digestList) {
                            digest.update(buffer, 0, readSize)
                        }
                    }
                }
                if (Thread.currentThread().isInterrupted || loadGeneration.get() != generation) {
                    return@submit
                }
                val checksumInfo = ChecksumInfo(
                    messageDigests.mapValues { it.value.digest().toHexString() }
                )
                Success(checksumInfo)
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

    override fun close() {
        loadGeneration.incrementAndGet()
        super.close()

        future?.cancel(true)
    }

    companion object {
        private const val CHECKSUM_BUFFER_SIZE = 256 * 1024
    }
}
