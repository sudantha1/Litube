package com.hhst.youtubelite.player.datasource

import android.net.Uri
import android.os.SystemClock
import java.net.NoRouteToHostException
import java.util.concurrent.TimeUnit
import android.util.Log
import androidx.media3.common.C
import androidx.media3.common.PlaybackException
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.BaseDataSource
import androidx.media3.datasource.DataSourceException
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.HttpDataSource
import androidx.media3.datasource.HttpUtil
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.util.zip.GZIPInputStream
import okhttp3.Call
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import com.hhst.youtubelite.diagnostics.DiagnosticContext
import com.hhst.youtubelite.diagnostics.DiagnosticNetwork
import com.hhst.youtubelite.extractor.MediaRange
import com.hhst.youtubelite.extractor.MediaRequestPlan
import com.hhst.youtubelite.extractor.YoutubeMediaRequests

/** Local-only speculative-read budget, carried through cache misses and range reopens. */
internal data class PrefetchDeadline(val elapsedRealtimeMs: Long)

/** Time already spent joining a speculative manifest, charged to the normal open budget. */
internal data class ManifestJoinWait(val elapsedMs: Long, val customData: Any?)

@UnstableApi
class YoutubeHttpDataSource private constructor(
    private val callFactory: Call.Factory,
    private val rangeParameterEnabled: Boolean,
    private val rnParameterEnabled: Boolean,
    private val userAgent: String,
    private val mediaRequests: YoutubeMediaRequests?,
    private val inheritedPlan: MediaRequestPlan?,
    private val planResolver: ((String) -> MediaRequestPlan?)?,
    private val openTimeoutMs: Long,
    private val onSlowInitialRead: (() -> Unit)?,
    private val streamPool: SequentialRangeStreamPool?,
) : BaseDataSource(true), HttpDataSource {

    private val requestProperties = HttpDataSource.RequestProperties()
    private var dataSpec: DataSpec? = null
    private var response: Response? = null
    private var inputStream: InputStream? = null
    private var opened = false
    private var responseCode = 0
    private var bytesToRead = 0L
    private var bytesRead = 0L
    private var activePlan: MediaRequestPlan? = null
    private var windowRead = 0L
    private var windowLimit = 0L
    private var requestedWindow = -1L
    private var expectedWindow = -1L
    @Volatile private var activeCall: Call? = null
    private var effectiveRange = MediaRange.NONE
    /** True when this [open] put `&range=` on the request that produced [response]. */
    private var rangeQueryApplied = false
    /** True when this [open] adopted an already-open stream from [streamPool]. */
    private var adoptedFromPool = false
    private var readError = false

    override fun getUri(): Uri? =
        response?.request?.url?.toString()?.let(Uri::parse)

    override fun getResponseCode(): Int =
        if (response == null || responseCode <= 0) -1 else responseCode

    override fun getResponseHeaders(): Map<String, List<String>> =
        response?.headers?.toMultimap() ?: emptyMap()

    override fun setRequestProperty(name: String, value: String) {
        requestProperties.set(name, value)
    }

    override fun clearRequestProperty(name: String) {
        requestProperties.remove(name)
    }

    override fun clearAllRequestProperties() {
        requestProperties.clear()
    }

    override fun open(dataSpec: DataSpec): Long {
        this.dataSpec = dataSpec
        bytesRead = 0
        bytesToRead = 0
        windowRead = 0
        requestedWindow = -1L
        adoptedFromPool = false
        readError = false
        activePlan = planResolver?.invoke(dataSpec.uri.toString()) ?: inheritedPlan ?: mediaRequests?.plan(dataSpec.uri.toString())
        rangeQueryApplied = false
        transferInitializing(dataSpec)

        activePlan?.resourceLength?.takeIf { it > 0 }?.let { total ->
            if (dataSpec.position > total) throw HttpDataSource.HttpDataSourceException(
                DataSourceException(PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE), dataSpec,
                PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE, HttpDataSource.HttpDataSourceException.TYPE_OPEN)
            if (dataSpec.position == total) {
                opened = true
                responseCode = 200
                transferStarted(dataSpec)
                return 0
            }
        }

        val parked = tryAdoptParked(dataSpec)
        if (parked != null) {
            response = parked.response
            inputStream = parked.inputStream
            activeCall = parked.call
            responseCode = parked.responseCode
            activePlan = parked.plan
            windowRead = parked.windowRead
            windowLimit = parked.windowLimit
            requestedWindow = parked.requestedWindow
            expectedWindow = parked.expectedWindow
            effectiveRange = MediaRange.QUERY
            rangeQueryApplied = true
            adoptedFromPool = true
            val total = parked.plan.resourceLength.takeIf { it > 0 }
            bytesToRead = when {
                dataSpec.length != LENGTH_UNSET && total != null ->
                    minOf(dataSpec.length, (total - dataSpec.position).coerceAtLeast(0))
                dataSpec.length != LENGTH_UNSET -> dataSpec.length
                total != null -> (total - dataSpec.position).coerceAtLeast(0)
                else -> LENGTH_UNSET
            }
            opened = true
            transferStarted(dataSpec)
            return bytesToRead
        }

        return openFresh(dataSpec, emitTransferStarted = true)
    }

    private fun openFresh(dataSpec: DataSpec, emitTransferStarted: Boolean): Long {
        val resp = try {
            makeConnection(dataSpec).also { response = it }
        } catch (e: IOException) {
            closeQuietly()
            throw HttpDataSource.HttpDataSourceException.createForIOException(
                e, dataSpec, HttpDataSource.HttpDataSourceException.TYPE_OPEN,
            )
        }

        responseCode = resp.code
        val responseMessage = resp.message

        if (responseCode !in 200..299) {
            val headers = resp.headers.toMultimap()
            if (responseCode == 416) {
                val documentSize = HttpUtil.getDocumentSize(resp.header("Content-Range"))
                if (dataSpec.position == documentSize) {
                    opened = true
                    if (emitTransferStarted) transferStarted(dataSpec)
                    resp.close()
                    return 0L
                }
            }
            resp.close()
            closeQuietly()
            if (responseCode == 403) {
                Log.w(
                    TAG,
                    "HTTP 403 resource=${com.hhst.youtubelite.diagnostics.DiagnosticRedaction.resource(resp.request.url.toString())} " +
                        "rangeParam=$rangeParameterEnabled rnParam=$rnParameterEnabled " +
                        "pos=${dataSpec.position} len=${dataSpec.length}",
                )
            }
            val cause = if (responseCode == 416) {
                DataSourceException(PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE)
            } else null
            val failure = HttpDataSource.InvalidResponseCodeException(
                responseCode, responseMessage, cause, headers, dataSpec, ByteArray(0),
            )
            val readyAt = activePlan?.availableAtNanos ?: 0
            if (responseCode == 403 && readyAt > System.nanoTime()) {
                throw MediaNotReadyException(readyAt, failure)
            }
            throw failure
        }

        activePlan?.let { plan ->
            val window = requireNotNull(mediaRequests).window(resp, plan)
            expectedWindow = window.expectedBytes
            windowLimit = if (effectiveRange == MediaRange.NONE) Long.MAX_VALUE
                else window.expectedBytes.takeIf { it >= 0 } ?: plan.chunkLimit
        }

        // A 200 to a Range-header request is the full representation, so the body starts
        // at byte 0 and [dataSpec.position] still needs skipping — but the `&range=` query
        // already sliced that window; skipping again would drop its first bytes.
        val bytesToSkip = skipBytesOnOpen(
            responseCode,
            dataSpec.position,
            rangeQueryApplied,
        )

        val compressed = "gzip".equals(resp.header("Content-Encoding"), ignoreCase = true)
        bytesToRead = if (!compressed) {
            if (dataSpec.length != LENGTH_UNSET) dataSpec.length
            else {
                val contentLength = HttpUtil.getContentLength(
                    resp.header("Content-Length"),
                    resp.header("Content-Range"),
                )
                if (contentLength != LENGTH_UNSET) contentLength - bytesToSkip
                else LENGTH_UNSET
            }
        } else dataSpec.length

        activePlan?.let { plan ->
            mediaRequests?.window(resp, plan)?.total?.let { total ->
                val available = (total - dataSpec.position).coerceAtLeast(0)
                if (dataSpec.length != LENGTH_UNSET) bytesToRead = minOf(dataSpec.length, available)
            }
        }

        // An HLS server may ignore our optional Range header and return the entire object;
        // its Content-Length proves EOF even when the plan does not know the segment length.
        // Treating a larger prefetch budget as the response length reopens the same segment
        // at EOF (and can cache its prefix again as if it were the tail).
        if (activePlan?.range == MediaRange.NONE && responseCode == 200 && !rangeQueryApplied &&
            resp.header("Content-Range") == null && !compressed) {
            resp.body?.contentLength()?.takeIf { it >= 0 }?.let { total ->
                val available = (total - dataSpec.position).coerceAtLeast(0)
                bytesToRead = if (dataSpec.length == LENGTH_UNSET) available else minOf(dataSpec.length, available)
                expectedWindow = available
                windowLimit = available
            }
        }

        inputStream = try {
            resp.body?.byteStream()?.let { if (compressed) GZIPInputStream(it) else it }
                ?: throw IOException("Empty response body")
        } catch (e: IOException) {
            closeQuietly()
            throw HttpDataSource.HttpDataSourceException(
                e, dataSpec, PlaybackException.ERROR_CODE_IO_UNSPECIFIED,
                HttpDataSource.HttpDataSourceException.TYPE_OPEN,
            )
        }
        if (activePlan != null && effectiveRange != MediaRange.NONE && dataSpec.length == LENGTH_UNSET) {
            val total = activePlan?.resourceLength?.takeIf { it > 0 }
                ?: mediaRequests?.window(resp, requireNotNull(activePlan))?.total
            if (total != null) bytesToRead = total - dataSpec.position
            else if (resp.code == 200 && !rangeQueryApplied) bytesToRead = (resp.body?.contentLength() ?: LENGTH_UNSET).let { if (it < 0) it else it - dataSpec.position }
            else bytesToRead = LENGTH_UNSET
        }

        opened = true
        if (emitTransferStarted) transferStarted(dataSpec)

        try {
            skipFully(bytesToSkip, dataSpec)
        } catch (e: IOException) {
            closeQuietly()
            if (e is HttpDataSource.HttpDataSourceException) throw e
            throw HttpDataSource.HttpDataSourceException(
                e, dataSpec, PlaybackException.ERROR_CODE_IO_UNSPECIFIED,
                HttpDataSource.HttpDataSourceException.TYPE_OPEN,
            )
        }
        return bytesToRead
    }

    private fun tryAdoptParked(spec: DataSpec): SequentialRangeStreamPool.Parked? {
        val pool = streamPool ?: return null
        val plan = activePlan ?: return null
        if (spec.customData is PrefetchDeadline) return null
        if (!rangeParameterEnabled || spec.uri.encodedPath?.startsWith("/videoplayback") != true) return null
        val requests = mediaRequests ?: return null
        if (!requests.isCurrent(plan) || plan.expiresAtMillis <= System.currentTimeMillis()) return null
        return pool.take(spec.uri.toString(), plan.session.key, spec.position)
    }

    override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
        try {
            return readInternal(buffer, offset, length)
        } catch (e: IOException) {
            if (adoptedFromPool && bytesRead == 0L && dataSpec != null) {
                // Transparently recover if a parked HTTP stream went stale before delivering any bytes.
                adoptedFromPool = false
                try { inputStream?.close() } catch (_: IOException) {}
                inputStream = null
                closeQuietly()
                windowRead = 0
                try {
                    openFresh(dataSpec!!, emitTransferStarted = false)
                    return readInternal(buffer, offset, length)
                } catch (retryError: IOException) {
                    readError = true
                    if (retryError is HttpDataSource.HttpDataSourceException) throw retryError
                    throw HttpDataSource.HttpDataSourceException.createForIOException(
                        retryError, dataSpec!!, HttpDataSource.HttpDataSourceException.TYPE_READ,
                    )
                }
            }
            readError = true
            throw HttpDataSource.HttpDataSourceException.createForIOException(
                e, dataSpec!!, HttpDataSource.HttpDataSourceException.TYPE_READ,
            )
        }
    }

    override fun close() {
        val spec = dataSpec
        val plan = activePlan
        val resp = response
        val stream = inputStream
        val call = activeCall
        val canPark = streamPool != null && !readError && opened &&
            spec != null && spec.customData !is PrefetchDeadline &&
            plan != null && effectiveRange == MediaRange.QUERY &&
            bytesToRead != LENGTH_UNSET && bytesRead == bytesToRead &&
            windowLimit > windowRead && resp != null && stream != null &&
            call != null && !call.isCanceled() &&
            mediaRequests?.isCurrent(plan) != false &&
            plan.expiresAtMillis > System.currentTimeMillis()
        if (canPark) {
            val nextPosition = spec!!.position + bytesRead
            val parked = SequentialRangeStreamPool.Parked(
                url = spec.uri.toString(),
                sessionKey = plan!!.session.key,
                nextPosition = nextPosition,
                response = resp!!,
                inputStream = stream!!,
                call = call!!,
                responseCode = responseCode,
                windowRead = windowRead,
                windowLimit = windowLimit,
                requestedWindow = requestedWindow,
                expectedWindow = expectedWindow,
                plan = plan,
            )
            inputStream = null
            response = null
            activeCall = null
            opened = false
            adoptedFromPool = false
            transferEnded()
            streamPool!!.park(parked)
            return
        }
        activeCall?.cancel()
        try {
            inputStream?.close()
        } catch (_: IOException) {
        } finally {
            inputStream = null
            closeQuietly()
            adoptedFromPool = false
            if (opened) {
                opened = false
                transferEnded()
            }
        }
    }

    private fun makeConnection(spec: DataSpec): Response {
        val boundPlan = planResolver?.invoke(spec.uri.toString()) ?: inheritedPlan ?: mediaRequests?.plan(spec.uri.toString())
        if (boundPlan != null) return execute(spec.uri.toString(), spec.httpMethod, spec.position, spec.length,
            spec.isFlagSet(DataSpec.FLAG_ALLOW_GZIP), spec.httpRequestHeaders)
        var url = spec.uri.toString()
        var method = spec.httpMethod
        val allowGzip = spec.isFlagSet(DataSpec.FLAG_ALLOW_GZIP)

        var redirectCount = 0
        while (redirectCount++ <= MAX_REDIRECTS) {
            val resp = execute(url, method, spec.position, spec.length, allowGzip,
                spec.httpRequestHeaders)
            val code = resp.code
            val location = resp.header("Location")

            val redirect = when (method) {
                DataSpec.HTTP_METHOD_GET, DataSpec.HTTP_METHOD_HEAD -> code in REDIRECT_CODES
                DataSpec.HTTP_METHOD_POST -> code in REDIRECT_CODES_GET_FALLBACK
                else -> false
            }
            if (!redirect) return resp
            resp.close()
            if (location == null) {
                throw HttpDataSource.HttpDataSourceException(
                    "Null location redirect", spec,
                    PlaybackException.ERROR_CODE_IO_NETWORK_CONNECTION_FAILED,
                    HttpDataSource.HttpDataSourceException.TYPE_OPEN,
                )
            }
            if (method == DataSpec.HTTP_METHOD_POST) method = DataSpec.HTTP_METHOD_GET
            url = resolveRedirect(url, location) ?: throw HttpDataSource.HttpDataSourceException(
                "Unresolvable redirect location: $location", spec,
                PlaybackException.ERROR_CODE_IO_NETWORK_CONNECTION_FAILED,
                HttpDataSource.HttpDataSourceException.TYPE_OPEN,
            )
        }
        throw HttpDataSource.HttpDataSourceException(
            NoRouteToHostException("Too many redirects: $redirectCount"), spec,
            PlaybackException.ERROR_CODE_IO_NETWORK_CONNECTION_FAILED,
            HttpDataSource.HttpDataSourceException.TYPE_OPEN,
        )
    }

    /**
     * Resolves [location] against [baseUrl] per RFC 3986; OkHttp's `HttpUrl.resolve`
     * covers the forms googlevideo hands back, including query-only and dot-segment refs.
     */
    private fun resolveRedirect(baseUrl: String, location: String): String? =
        baseUrl.toHttpUrlOrNull()?.resolve(location.trim())?.toString()

    private fun coalescedFetchLength(
        url: String,
        plan: MediaRequestPlan,
        range: MediaRange,
        position: Long,
        length: Long,
    ): Long {
        if (streamPool == null || range != MediaRange.QUERY || plan.range != MediaRange.QUERY || length <= 0L) return length
        if (dataSpec?.customData is PrefetchDeadline) return length
        val knownTotal = plan.resourceLength.takeIf { it > 0L }
            ?: com.hhst.youtubelite.downloader.net.DownloadBitrate.queryParam(url, "clen")?.toLongOrNull()?.takeIf { it > 0L }
            ?: return length
        val available = (knownTotal - position).coerceAtLeast(0L)
        if (available <= 0L) return length
        val minWindow = if (position == 0L) INITIAL_COALESCE_BYTES else SEGMENT_COALESCE_BYTES
        return minOf(maxOf(length, minWindow).coerceAtMost(plan.chunkLimit), available)
    }

    private fun execute(
        url: String,
        method: Int,
        position: Long,
        length: Long,
        allowGzip: Boolean,
        requestParameters: Map<String, String>,
    ): Response {
        if (mediaRequests != null) {
            val plan = planResolver?.invoke(url) ?: inheritedPlan ?: mediaRequests.plan(url)
            if (plan != null) {
                activePlan = plan
                val range = when {
                    rangeParameterEnabled && url.toHttpUrlOrNull()?.encodedPath?.startsWith("/videoplayback") == true -> MediaRange.QUERY
                    plan.range != MediaRange.NONE -> plan.range
                    position > 0 || length >= 0 -> MediaRange.HEADER
                    else -> plan.range
                }
                effectiveRange = range
                rangeQueryApplied = range == MediaRange.QUERY
                val fetchLength = coalescedFetchLength(url, plan, range, position, length)
                requestedWindow = if (range == MediaRange.NONE) {
                    -1L
                } else {
                    var limit = if (fetchLength < 0) plan.chunkLimit else minOf(fetchLength, plan.chunkLimit)
                    if (plan.resourceLength > 0) limit = minOf(limit, (plan.resourceLength - position).coerceAtLeast(0))
                    limit
                }
                return executeCall(
                    mediaRequests.build(url, plan, position, fetchLength, requestParameters, range),
                    coalesced = fetchLength > length && length > 0L,
                )
            }
            val builder = Request.Builder().url(url).header("User-Agent", userAgent)
            requestParameters.filterKeys { it.lowercase() !in setOf("cookie", "authorization") }.forEach { (k, v) -> builder.header(k, v) }
            HttpUtil.buildRangeRequestHeader(position, length)?.let { builder.header("Range", it) }
            return executeCall(builder.get().build())
        }
        val builder = Request.Builder().url(url).header("User-Agent", userAgent)
            .header("Accept-Encoding", if (allowGzip) "gzip" else "identity")
        requestParameters.filterKeys { it.lowercase() !in setOf("authorization", "cookie") }
            .forEach { (k, v) -> builder.header(k, v) }
        HttpUtil.buildRangeRequestHeader(position, length)?.let { builder.header("Range", it) }
        if (method == DataSpec.HTTP_METHOD_HEAD) builder.head()
        return executeCall(builder.build())
    }

    private fun skipFully(bytesToSkip: Long, spec: DataSpec) {
        if (bytesToSkip == 0L) return
        val buffer = ByteArray(4096)
        var skipped = 0L
        while (skipped < bytesToSkip) {
            val read = (inputStream ?: throw IOException("InputStream is null"))
                .read(buffer, 0, minOf(bytesToSkip - skipped, buffer.size.toLong()).toInt())
            if (Thread.currentThread().isInterrupted) throw InterruptedIOException()
            if (read == -1) {
                throw HttpDataSource.HttpDataSourceException(
                    spec, PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE,
                    HttpDataSource.HttpDataSourceException.TYPE_OPEN,
                )
            }
            skipped += read
            bytesTransferred(read)
        }
    }

    private fun executeCall(request: Request, coalesced: Boolean = false): Response {
        val joinWait = dataSpec?.customData as? ManifestJoinWait
        val customData = if (joinWait != null) joinWait.customData else dataSpec?.customData
        val diagnostic = customData as? DiagnosticContext
        val tagged = if (diagnostic != null) DiagnosticNetwork.tag(request, diagnostic) else request
        val call = callFactory.newCall(tagged)
        // A tiny DASH init/index read cannot progress while its TLS handshake hangs:
        // bound only uncoalesced initial reads with a whole-call deadline; coalesced reads
        // still get the same 6 s open/header deadline via MediaOpenTimeout without cutting off
        // the prefetched media tail on slower links.
        val spec = dataSpec
        val prefetchDeadline = customData as? PrefetchDeadline
        val initialRead = spec != null && spec.position == 0L && spec.length in 1L..65_536L
        if (initialRead && !coalesced) {
            call.timeout().timeout(6_000L, TimeUnit.MILLISECONDS)
        }
        if (prefetchDeadline != null) {
            val remaining = prefetchDeadline.elapsedRealtimeMs - SystemClock.elapsedRealtime()
            if (remaining <= 0) throw InterruptedIOException("PREFETCH_DEADLINE")
            // Progress callbacks cannot bound DNS, TLS or waiting for response headers.
            // Keep the same absolute budget when a cache miss opens another byte range.
            call.timeout().deadline(remaining, TimeUnit.MILLISECONDS)
        }
        activeCall = call
        try {
            return if (prefetchDeadline == null) MediaOpenTimeout.execute(call,
                (openTimeoutMs - (joinWait?.elapsedMs ?: 0L)).coerceAtLeast(1L),
                onSlowInitialRead.takeIf { initialRead }) else call.execute()
        } catch (failure: InterruptedIOException) {
            // OkHttp's whole-call deadline uses InterruptedIOException, whereas a socket
            // timeout uses SocketTimeoutException. Keep both on the same finite recovery path;
            // explicit cancellation/interruption must retain its cancellation semantics.
            if (initialRead && prefetchDeadline == null && failure !is java.net.SocketTimeoutException && failure.message == "timeout") {
                throw java.net.SocketTimeoutException("MEDIA_INIT_TIMEOUT").apply { initCause(failure) }
            }
            throw failure
        }
    }

    private fun readInternal(buffer: ByteArray, offset: Int, length: Int): Int {
        if (length == 0) return 0
        if (bytesToRead != LENGTH_UNSET && bytesRead >= bytesToRead) return C.RESULT_END_OF_INPUT
        val plan = activePlan
        if (plan != null && effectiveRange != MediaRange.NONE && windowRead >= windowLimit) {
            // A short window with no proven total is the final query-cropped view.
            val targetWindow = if (requestedWindow > 0L) requestedWindow else plan.chunkLimit
            if (bytesToRead == LENGTH_UNSET && windowLimit < targetWindow) return C.RESULT_END_OF_INPUT
            inputStream?.close(); response?.close()
            val original = requireNotNull(dataSpec)
            val position = original.position + bytesRead
            val remaining = if (bytesToRead == LENGTH_UNSET) LENGTH_UNSET else bytesToRead - bytesRead
            val next = makeConnection(original.buildUpon().setPosition(position).setLength(remaining).build())
            response = next
            responseCode = next.code
            if (next.code == 416 && HttpUtil.getDocumentSize(next.header("Content-Range")) == position) return C.RESULT_END_OF_INPUT
            if (!next.isSuccessful) throw HttpDataSource.InvalidResponseCodeException(next.code, next.message, null, next.headers.toMultimap(), original, ByteArray(0))
            val window = requireNotNull(mediaRequests).window(next, plan)
            expectedWindow = window.expectedBytes
            windowLimit = window.expectedBytes.takeIf { it >= 0 } ?: minOf(plan.chunkLimit, if (remaining < 0) plan.chunkLimit else remaining)
            window.total?.let { if (bytesToRead == LENGTH_UNSET) bytesToRead = it - original.position }
            inputStream = next.body?.byteStream() ?: throw IOException("MEDIA_EMPTY_BODY")
            windowRead = 0
        }
        val stream = inputStream ?: return C.RESULT_END_OF_INPUT
        var count = if (bytesToRead == LENGTH_UNSET) length else minOf(length.toLong(), bytesToRead - bytesRead).toInt()
        if (plan != null && effectiveRange != MediaRange.NONE) count = minOf(count.toLong(), windowLimit - windowRead).toInt()
        if (count <= 0) return C.RESULT_END_OF_INPUT
        val read = stream.read(buffer, offset, count)
        if (read == -1) {
            if (expectedWindow >= 0 && windowRead < expectedWindow || bytesToRead != LENGTH_UNSET && bytesRead < bytesToRead) throw IOException("MEDIA_EARLY_EOF")
            return C.RESULT_END_OF_INPUT
        }
        bytesRead += read
        windowRead += read
        bytesTransferred(read)
        return read
    }

    private fun closeQuietly() {
        runCatching { response?.close() }
        response = null
        activeCall = null
    }

    class Factory(
        private val callFactory: Call.Factory,
        private val userAgent: String,
    ) : HttpDataSource.Factory {
        private var connectTimeoutMs = 20_000
        private var readTimeoutMs = 30_000
        private var rangeParameterEnabled = false
        private var rnParameterEnabled = false
        private var openTimeoutMs = 6_000L
        private var onSlowInitialRead: (() -> Unit)? = null
        private var streamPool: SequentialRangeStreamPool? = null
        private var preconfiguredClient = false

        fun setSlowInitialReadListener(value: (() -> Unit)?) = apply { onSlowInitialRead = value }

        fun setOpenTimeoutMs(value: Long) = apply { require(value > 0); openTimeoutMs = value }

        internal fun setSequentialRangePool(pool: SequentialRangeStreamPool?) = apply { streamPool = pool }

        internal fun setPreconfiguredCallFactory(value: Boolean) = apply { preconfiguredClient = value }

        // Required by the Factory interface but unused: every request's headers
        // come from DataSpec.httpRequestHeaders, so factory-level defaults have
        // no path into a request.
        override fun setDefaultRequestProperties(properties: Map<String, String>): Factory = this

        fun setConnectTimeoutMs(value: Int) = apply {
            connectTimeoutMs = value
            timedCallFactory = null
        }
        fun setReadTimeoutMs(value: Int) = apply {
            readTimeoutMs = value
            timedCallFactory = null
        }
        fun setRangeParameterEnabled(value: Boolean) = apply { rangeParameterEnabled = value }
        fun setRnParameterEnabled(value: Boolean) = apply { rnParameterEnabled = value }
        private var mediaRequests: YoutubeMediaRequests? = null
        private var inheritedPlan: MediaRequestPlan? = null
        private var planResolver: ((String) -> MediaRequestPlan?)? = null
        fun setPlanResolver(value: (String) -> MediaRequestPlan?) = apply { planResolver = value }
        fun setMediaRequests(value: YoutubeMediaRequests?, plan: MediaRequestPlan? = null) = apply {
            mediaRequests = value; inheritedPlan = plan; timedCallFactory = null
        }

        override fun createDataSource(): YoutubeHttpDataSource = YoutubeHttpDataSource(
            sharedCallFactory(), rangeParameterEnabled,
            rnParameterEnabled, userAgent, mediaRequests, inheritedPlan, planResolver, openTimeoutMs,
            onSlowInitialRead, streamPool,
        )

        @Volatile
        private var timedCallFactory: Call.Factory? = null

        /** One OkHttp client per factory so chunk loads share the connection pool. */
        private fun sharedCallFactory(): Call.Factory {
            if (preconfiguredClient) return callFactory
            timedCallFactory?.let { return it }
            synchronized(this) {
                timedCallFactory?.let { return it }
                val base = callFactory as? OkHttpClient ?: return callFactory
                return base.newBuilder()
                    .connectTimeout(connectTimeoutMs.toLong(), TimeUnit.MILLISECONDS)
                    .readTimeout(readTimeoutMs.toLong(), TimeUnit.MILLISECONDS)
                    .callTimeout(0L, TimeUnit.MILLISECONDS)
                    .apply { mediaRequests?.let { followRedirects(false); followSslRedirects(false); addInterceptor(it.interceptor()) } }
                    .build()
                    .also { timedCallFactory = it }
            }
        }
    }

    companion object {
        private const val TAG = "YoutubeHttpDataSource"
        private const val MAX_REDIRECTS = 20
        private val REDIRECT_CODES = setOf(300, 301, 302, 303, 307, 308)
        private val REDIRECT_CODES_GET_FALLBACK = setOf(300, 301, 302, 303)
        /** media3's C.LENGTH_UNSET is the int -1; this is the long form used by DataSpec lengths. */
        private const val LENGTH_UNSET: Long = C.LENGTH_UNSET.toLong()
        /** Initial DASH read covers init + sidx + first media chunk in one HTTP round-trip. */
        internal const val INITIAL_COALESCE_BYTES = 512L * 1024
        /** Subsequent contiguous DASH segments coalesce into 1 MiB windows to eliminate per-segment RTTs. */
        internal const val SEGMENT_COALESCE_BYTES = 1024L * 1024

        internal fun skipBytesOnOpen(
            responseCode: Int,
            position: Long,
            rangeQueryApplied: Boolean,
        ): Long {
            if (responseCode == 200 && position != 0L && !rangeQueryApplied) return position
            return 0L
        }
    }
}

/**
 * Bounded, idle-reaped handoff pool for contiguous DASH `range=` streams.
 * Keeps at most [MAX_PARKED] live HTTP streams (video + audio) briefly across adjacent
 * ExoPlayer `close()` -> `open(nextPosition)` boundaries so init, sidx, and sequential
 * segments stream continuously without extra HTTP round-trips.
 */
internal class SequentialRangeStreamPool(
    private val idleTimeoutMs: Long = IDLE_TIMEOUT_MS,
    private val clockMs: () -> Long = SystemClock::elapsedRealtime,
) {
    internal class Parked(
        val url: String,
        val sessionKey: String,
        val nextPosition: Long,
        val response: Response,
        val inputStream: InputStream,
        val call: Call,
        val responseCode: Int,
        val windowRead: Long,
        val windowLimit: Long,
        val requestedWindow: Long,
        val expectedWindow: Long,
        val plan: MediaRequestPlan,
        var parkedAtMs: Long = 0L,
        var cleanup: java.util.concurrent.ScheduledFuture<*>? = null,
    ) {
        fun closeQuietly() {
            cleanup?.cancel(false)
            cleanup = null
            runCatching { call.cancel() }
            runCatching { inputStream.close() }
            runCatching { response.close() }
        }
    }

    private val entries = LinkedHashMap<String, Parked>(4, 0.75f, true)

    fun take(url: String, sessionKey: String, position: Long): Parked? {
        val now = clockMs()
        var stale: Parked? = null
        val matched = synchronized(entries) {
            val existing = entries.remove(url) ?: return@synchronized null
            if (existing.sessionKey == sessionKey &&
                existing.nextPosition == position &&
                now - existing.parkedAtMs <= idleTimeoutMs &&
                !existing.call.isCanceled()
            ) {
                existing.cleanup?.cancel(false)
                existing.cleanup = null
                existing
            } else {
                stale = existing
                null
            }
        }
        stale?.closeQuietly()
        return matched
    }

    fun park(entry: Parked) {
        entry.parkedAtMs = clockMs()
        val evicted = mutableListOf<Parked>()
        synchronized(entries) {
            entries.remove(entry.url)?.let { evicted += it }
            entries[entry.url] = entry
            entry.cleanup = reaper.schedule({ evictIfSame(entry.url, entry) }, idleTimeoutMs, TimeUnit.MILLISECONDS)
            while (entries.size > MAX_PARKED) {
                val eldestKey = entries.keys.first()
                entries.remove(eldestKey)?.let { evicted += it }
            }
        }
        evicted.forEach(Parked::closeQuietly)
    }

    fun evictAll() {
        val toClose = synchronized(entries) {
            entries.values.toList().also { entries.clear() }
        }
        toClose.forEach(Parked::closeQuietly)
    }

    private fun evictIfSame(url: String, target: Parked) {
        val removed = synchronized(entries) {
            if (entries[url] === target) entries.remove(url) else null
        }
        removed?.closeQuietly()
    }

    private companion object {
        const val MAX_PARKED = 2
        const val IDLE_TIMEOUT_MS = 4_000L
        val reaper = java.util.concurrent.ScheduledThreadPoolExecutor(1) { task ->
            Thread(task, "youtube-range-pool-reaper").apply { isDaemon = true }
        }.apply { removeOnCancelPolicy = true }
    }
}
