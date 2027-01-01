/*
 * Copyright (c) 2024 Hai Zhang <dreaming.in.code.zh@gmail.com>
 * All Rights Reserved.
 */

package me.zhanghai.android.files.provider.webdav.client

import at.bitfire.dav4jvm.DavResource
import at.bitfire.dav4jvm.DavResourceAccessor
import at.bitfire.dav4jvm.QuotedStringUtils
import at.bitfire.dav4jvm.ResponseCallback
import at.bitfire.dav4jvm.exception.DavException
import at.bitfire.dav4jvm.exception.HttpException
import me.zhanghai.android.files.provider.common.AbortableOutputStream
import me.zhanghai.android.files.provider.common.DelegateOutputStream
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Headers
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.Response
import okio.BufferedSink
import okio.Pipe
import okio.buffer
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.OutputStream
import java.net.HttpURLConnection
import java.nio.ByteBuffer
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

private const val PUT_PIPE_BUFFER_SIZE = 512L * 1024L

private fun Headers?.withIdentityEncoding(): Headers =
    if (this?.get("Accept-Encoding") != null) {
        this
    } else {
        (this?.newBuilder() ?: Headers.Builder())
            .set("Accept-Encoding", "identity")
            .build()
    }

private class ResponseClosingInputStream(
    private val response: Response,
    inputStream: InputStream
) : FilterInputStream(inputStream) {
    override fun close() {
        try {
            super.close()
        } finally {
            response.close()
        }
    }
}

@Throws(DavException::class, IOException::class)
fun DavResource.getCompat(accept: String, headers: Headers?): InputStream {
    val response = get(accept, headers.withIdentityEncoding())
    try {
        checkStatus(response)
        val body = response.body ?: throw DavException("Empty response body")
        return ResponseClosingInputStream(response, body.byteStream())
    } catch (t: Throwable) {
        response.close()
        throw t
    }
}

@Throws(DavException::class, IOException::class)
fun DavResource.getRangeCompat(
    accept: String,
    offset: Long,
    size: Int,
    headers: Headers?
): InputStream {
    val response = followRedirects {
        val request = Request.Builder().get().url(location)
        request.headers(headers.withIdentityEncoding())
        request.header("Accept", accept)
        val lastIndex = offset + size - 1
        request.header("Range", "bytes=$offset-$lastIndex")
        httpClient.newCall(request.build()).execute()
    }
    try {
        checkStatus(response)
        if (response.code != HttpURLConnection.HTTP_PARTIAL) {
            throw HttpException(response)
        }
        val body = response.body ?: throw DavException("Empty response body")
        return ResponseClosingInputStream(response, body.byteStream())
    } catch (t: Throwable) {
        response.close()
        throw t
    }
}

// This doesn't follow redirects since the request body is one-shot anyway.
@Throws(DavException::class, IOException::class)
fun DavResource.putCompat(
    ifETag: String? = null,
    ifScheduleTag: String? = null,
    ifNoneMatch: Boolean = false,
    headers: Map<String, String> = emptyMap(),
    contentLength: Long = -1L
): OutputStream {
    val pipe = Pipe(PUT_PIPE_BUFFER_SIZE)
    val body = object : RequestBody() {
        override fun contentType(): MediaType? = null
        override fun contentLength(): Long = contentLength
        override fun isOneShot() = true
        override fun writeTo(sink: BufferedSink) {
            sink.writeAll(pipe.source)
        }
    }
    val builder = Request.Builder().put(body).url(location)
    if (ifETag != null) {
        // only overwrite specific version
        builder.header("If-Match", QuotedStringUtils.asQuotedString(ifETag))
    }
    if (ifScheduleTag != null) {
        // only overwrite specific version
        builder.header("If-Schedule-Tag-Match", QuotedStringUtils.asQuotedString(ifScheduleTag))
    }
    if (ifNoneMatch) {
        // don't overwrite anything existing
        builder.header("If-None-Match", "*")
    }
    // Add custom headers
    for ((key, value) in headers) {
        builder.header(key, value)
    }
    val exceptionRef = AtomicReference<IOException?>(null)
    val responseRef = AtomicReference<Response?>(null)
    val aborted = AtomicBoolean(false)
    val callbackLatch = CountDownLatch(1)
    val call = httpClient.newCall(builder.build())
    call.enqueue(
        object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                exceptionRef.compareAndSet(null, e)
                pipe.cancel()
                callbackLatch.countDown()
            }

            override fun onResponse(call: Call, response: Response) {
                if (aborted.get()) {
                    response.close()
                } else {
                    responseRef.set(response)
                }
                pipe.cancel()
                callbackLatch.countDown()
            }
        }
    )
    return object : DelegateOutputStream(pipe.sink.buffer().outputStream()), AbortableOutputStream {
        override fun abort() {
            aborted.set(true)
            call.cancel()
            pipe.cancel()
            responseRef.getAndSet(null)?.close()
        }

        override fun close() {
            var closeException: IOException? = null
            try {
                super.close()
            } catch (e: IOException) {
                closeException = e
            }
            if (aborted.get()) {
                call.cancel()
                pipe.cancel()
                responseRef.getAndSet(null)?.close()
                return
            }
            try {
                callbackLatch.await()
            } catch (e: InterruptedException) {
                abort()
                Thread.currentThread().interrupt()
                throw InterruptedIOException().apply { initCause(e) }
            }
            val response = responseRef.getAndSet(null)
            if (response != null) {
                response.use { checkStatus(it) }
            }
            exceptionRef.get()?.let { throw it }
            if (closeException != null) {
                throw closeException
            }
        }
    }
}

enum class PatchSupport {
    NONE,
    APACHE,
    SABRE
}

@Throws(DavException::class, IOException::class)
fun DavResource.getPatchSupport(): PatchSupport {
    lateinit var patchSupport: PatchSupport
    options { davCapabilities, response ->
        patchSupport = when {
            response.headers["Server"]?.contains("Apache") == true &&
                "<http://apache.org/dav/propset/fs/1>" in davCapabilities ->
                PatchSupport.APACHE

            "sabredav-partialupdate" in davCapabilities -> PatchSupport.SABRE
            else -> PatchSupport.NONE
        }
    }
    return patchSupport
}

// https://sabre.io/dav/http-patch/
@Throws(DavException::class, IOException::class)
fun DavResource.patchCompat(
    buffer: ByteBuffer,
    offset: Long,
    ifETag: String? = null,
    ifScheduleTag: String? = null,
    ifNoneMatch: Boolean = false,
    callback: ResponseCallback
) {
    if (!buffer.hasRemaining()) {
        return
    }
    followRedirects {
        val builder = Request.Builder()
            .patch(buffer.toRequestBody("application/x-sabredav-partialupdate".toMediaType()))
            .url(location)
        val lastIndex = offset + buffer.remaining() - 1
        builder.header("X-Update-Range", "bytes=$offset-$lastIndex")
        if (ifETag != null) {
            // only overwrite specific version
            builder.header("If-Match", QuotedStringUtils.asQuotedString(ifETag))
        }
        if (ifScheduleTag != null) {
            // only overwrite specific version
            builder.header("If-Schedule-Tag-Match", QuotedStringUtils.asQuotedString(ifScheduleTag))
        }
        if (ifNoneMatch) {
            // don't overwrite anything existing
            builder.header("If-None-Match", "*")
        }
        httpClient.newCall(builder.build()).execute()
    }.use { response ->
        checkStatus(response)
        callback.onResponse(response)
    }
}

@Throws(DavException::class, IOException::class)
fun DavResource.putRangeCompat(
    buffer: ByteBuffer,
    offset: Long,
    ifETag: String? = null,
    ifScheduleTag: String? = null,
    ifNoneMatch: Boolean = false,
    callback: ResponseCallback
) {
    if (!buffer.hasRemaining()) {
        return
    }
    followRedirects {
        val builder = Request.Builder()
            .put(buffer.toRequestBody())
            .url(location)
        val lastIndex = offset + buffer.remaining() - 1
        builder.header("Content-Range", "bytes=$offset-$lastIndex/*")
        if (ifETag != null) {
            // only overwrite specific version
            builder.header("If-Match", QuotedStringUtils.asQuotedString(ifETag))
        }
        if (ifScheduleTag != null) {
            // only overwrite specific version
            builder.header("If-Schedule-Tag-Match", QuotedStringUtils.asQuotedString(ifScheduleTag))
        }
        if (ifNoneMatch) {
            // don't overwrite anything existing
            builder.header("If-None-Match", "*")
        }
        httpClient.newCall(builder.build()).execute()
    }.use { response ->
        checkStatus(response)
        callback.onResponse(response)
    }
}

@Throws(HttpException::class)
internal fun DavResource.checkStatusCompat(response: Response) {
    checkStatus(response)
}

internal fun DavResource.followRedirectsCompat(sendRequest: () -> Response): Response =
    followRedirects(sendRequest)

@Throws(HttpException::class)
private fun DavResource.checkStatus(response: Response) {
    DavResourceAccessor.checkStatus(this, response)
}

private fun DavResource.followRedirects(sendRequest: () -> Response): Response =
    DavResourceAccessor.followRedirects(this, sendRequest)

private fun ByteBuffer.toRequestBody(contentType: MediaType? = null): RequestBody {
    val contentLength = remaining().toLong()
    mark()
    return object : RequestBody() {
        override fun contentType() = contentType

        override fun contentLength(): Long = contentLength

        override fun writeTo(sink: BufferedSink) {
            reset()
            sink.write(this@toRequestBody)
        }
    }
}
