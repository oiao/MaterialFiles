/*
 * Copyright (c) 2027 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.smb.client

import jcifs.context.SingletonContext
import java.util.Properties

object JcifsInitializer {
    @Volatile
    private var initialized = false

    fun ensureInitialized() {
        if (initialized) {
            return
        }
        synchronized(this) {
            if (initialized) {
                return
            }
            try {
                SingletonContext.init(
                    Properties().apply {
                        setProperty("jcifs.netbios.cachePolicy", "0")
                        setProperty("jcifs.smb.client.maxVersion", "SMB1")
                    }
                )
            } catch (e: Exception) {
                // SingletonContext.init() throws if already initialized elsewhere.
                e.printStackTrace()
            }
            initialized = true
        }
    }
}
