/*
 * Copyright (c) 2021 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.sftp.client

import android.os.Build
import net.schmizz.sshj.common.SecurityUtils
import org.bouncycastle.jce.provider.BouncyCastleProvider
import java.security.Security

// @see https://android-developers.googleblog.com/2018/03/cryptography-changes-in-android-p.html
// @see net.schmizz.sshj.common.SecurityUtils
// @see net.schmizz.sshj.DefaultConfig.DefaultConfig
// Keep BouncyCastle registered at the end of the JCE provider list as a fallback for algorithms
// that Android's platform provider doesn't support, while leaving SSHJ's explicit provider unset so
// standard ciphers/MACs (AES-GCM, AES-CTR, HMAC-SHA2) use Conscrypt's native hardware AES-CE.
object SecurityProviderHelper {
    @Volatile
    private var initialized = false

    fun init() {
        if (initialized) {
            return
        }
        synchronized(this) {
            if (initialized) {
                return
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.LOLLIPOP_MR1) {
                // On older Android versions, JarURLConnectionImpl.getInputStream() throws a
                // "SecurityException: Incorrect signature" when it's called by Apache FTPServer if
                // we replace Bouncy Castle. We are only required to replace Bouncy Castle on P and
                // above anyway, so don't do that before Lollipop MR1.
                val bouncyCastleProvider = BouncyCastleProvider()
                Security.removeProvider(bouncyCastleProvider.name)
                Security.addProvider(bouncyCastleProvider)
            }
            SecurityUtils.setRegisterBouncyCastle(false)
            SecurityUtils.setSecurityProvider(null)
            initialized = true
        }
    }
}
