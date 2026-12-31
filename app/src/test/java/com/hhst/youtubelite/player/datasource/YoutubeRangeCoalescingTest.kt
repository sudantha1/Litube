@file:androidx.annotation.OptIn(androidx.media3.common.util.UnstableApi::class)

package com.hhst.youtubelite.player.datasource

import android.net.TestUri
import androidx.media3.datasource.DataSpec
import com.hhst.youtubelite.extractor.ExtractionDiagnostics
import com.hhst.youtubelite.extractor.MediaProtocol
import com.hhst.youtubelite.extractor.MediaRange
import com.hhst.youtubelite.extractor.MediaRequestPlan
import com.hhst.youtubelite.extractor.StreamClient
import com.hhst.youtubelite.extractor.WebAccount
import com.hhst.youtubelite.extractor.YoutubeMediaRequests
import com.hhst.youtubelite.extractor.YoutubeWebSession
import kotlinx.serialization.json.JsonObject
import okhttp3.OkHttpClient
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import okio.Buffer
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class YoutubeRangeCoalescingTest {

    private fun testSession(key: String = "coalesce-test") = YoutubeWebSession(
        key, WebAccount.ANONYMOUS, 0, null, null, null,
        "visitor", "fixture-UA", 0, null, "fixture", JsonObject(emptyMap()), { "" },
    )

    private fun rangeDispatcher(payload: ByteArray) = object : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            val range = request.requestUrl?.queryParameter("range")
                ?: return MockResponse().setResponseCode(200).setBody(Buffer().write(payload))
            val parts = range.split('-')
            val start = parts[0].toInt()
            val end = parts[1].toInt().coerceAtMost(payload.lastIndex)
            val slice = payload.copyOfRange(start, end + 1)
            return MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "video/mp4")
                .setBody(Buffer().write(slice))
        }
    }

    private fun readRange(source: YoutubeHttpDataSource, url: String, position: Long, length: Long, customData: Any? = null): ByteArray {
        val spec = DataSpec.Builder()
            .setUri(TestUri.parse(url))
            .setPosition(position)
            .setLength(length)
            .setCustomData(customData)
            .build()
        try {
            source.open(spec)
            val out = ByteArray(length.toInt())
            var offset = 0
            while (offset < out.size) {
                val n = source.read(out, offset, out.size - offset)
                if (n == -1) break
                offset += n
            }
            return out.copyOf(offset)
        } finally {
            source.close()
        }
    }

    @Test
    fun contiguousDashInitIndexAndFirstSegmentCollapseIntoOneHttpRequest() {
        val payload = ByteArray(4096) { (it * 31 + 7).toByte() }
        val server = MockWebServer().apply {
            dispatcher = rangeDispatcher(payload)
            start()
        }
        val http = OkHttpClient()
        val pool = SequentialRangeStreamPool(idleTimeoutMs = 4_000L, clockMs = { 1_000L })
        val plans = YoutubeMediaRequests({ true }, ExtractionDiagnostics())
        val plan = MediaRequestPlan(
            testSession(), StreamClient.VISIONOS, MediaProtocol.HTTPS, MediaRange.QUERY,
            resourceLength = payload.size.toLong(),
        )
        val url = server.url("/videoplayback?itag=248&clen=${payload.size}").toString()
        plans.register(url, plan)
        val factory = YoutubeHttpDataSource.Factory(http, plan.userAgent)
            .setRangeParameterEnabled(true)
            .setMediaRequests(plans, plan)
            .setSequentialRangePool(pool)
        try {
            val init = readRange(factory.createDataSource(), url, 0L, 16L)
            val sidx = readRange(factory.createDataSource(), url, 16L, 32L)
            val seg0 = readRange(factory.createDataSource(), url, 48L, 200L)

            assertArrayEquals(payload.copyOfRange(0, 16), init)
            assertArrayEquals(payload.copyOfRange(16, 48), sidx)
            assertArrayEquals(payload.copyOfRange(48, 248), seg0)
            assertEquals("Init, sidx, and segment 0 should share a single HTTP request", 1, server.requestCount)
            val req = server.takeRequest()
            assertEquals("0-4095", req.requestUrl?.queryParameter("range"))
        } finally {
            pool.evictAll()
            http.connectionPool.evictAll()
            http.dispatcher.executorService.shutdown()
            server.shutdown()
        }
    }

    @Test
    fun nonSequentialSeekEvictsParkedStreamAndFetchesNewRange() {
        val payload = ByteArray(4096) { (it * 13 + 3).toByte() }
        val server = MockWebServer().apply {
            dispatcher = rangeDispatcher(payload)
            start()
        }
        val http = OkHttpClient()
        val pool = SequentialRangeStreamPool(idleTimeoutMs = 4_000L, clockMs = { 1_000L })
        val plans = YoutubeMediaRequests({ true }, ExtractionDiagnostics())
        val plan = MediaRequestPlan(
            testSession(), StreamClient.VISIONOS, MediaProtocol.HTTPS, MediaRange.QUERY,
            resourceLength = payload.size.toLong(),
        )
        val url = server.url("/videoplayback?itag=248&clen=${payload.size}").toString()
        plans.register(url, plan)
        val factory = YoutubeHttpDataSource.Factory(http, plan.userAgent)
            .setRangeParameterEnabled(true)
            .setMediaRequests(plans, plan)
            .setSequentialRangePool(pool)
        try {
            val init = readRange(factory.createDataSource(), url, 0L, 16L)
            val seeked = readRange(factory.createDataSource(), url, 512L, 100L)

            assertArrayEquals(payload.copyOfRange(0, 16), init)
            assertArrayEquals(payload.copyOfRange(512, 612), seeked)
            assertEquals(2, server.requestCount)
            assertEquals("0-4095", server.takeRequest().requestUrl?.queryParameter("range"))
            assertEquals("512-4095", server.takeRequest().requestUrl?.queryParameter("range"))
        } finally {
            pool.evictAll()
            http.connectionPool.evictAll()
            http.dispatcher.executorService.shutdown()
            server.shutdown()
        }
    }

    @Test
    fun staleParkedStreamFallsBackTransparentlyOnFirstRead() {
        val payload = ByteArray(4096) { (it * 17 + 11).toByte() }
        var attempt = 0
        val server = MockWebServer().apply {
            dispatcher = object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse {
                    attempt++
                    if (attempt == 1) {
                        // Deliver only the first 16 bytes while advertising a full 4096-byte window so
                        // read #1 succeeds and parks, then read #2 hits immediate EOF on the parked stream.
                        return MockResponse()
                            .setResponseCode(200)
                            .setHeader("Content-Type", "video/mp4")
                            .setBody(Buffer().write(payload, 0, 16))
                            .setHeader("Content-Length", payload.size.toString())
                    }
                    val range = request.requestUrl?.queryParameter("range")!!
                    val parts = range.split('-')
                    val start = parts[0].toInt()
                    val end = parts[1].toInt().coerceAtMost(payload.lastIndex)
                    return MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "video/mp4")
                        .setBody(Buffer().write(payload, start, end - start + 1))
                }
            }
            start()
        }
        val http = OkHttpClient()
        val pool = SequentialRangeStreamPool(idleTimeoutMs = 4_000L, clockMs = { 1_000L })
        val plans = YoutubeMediaRequests({ true }, ExtractionDiagnostics())
        val plan = MediaRequestPlan(
            testSession(), StreamClient.VISIONOS, MediaProtocol.HTTPS, MediaRange.QUERY,
            resourceLength = payload.size.toLong(),
        )
        val url = server.url("/videoplayback?itag=248&clen=${payload.size}").toString()
        plans.register(url, plan)
        val factory = YoutubeHttpDataSource.Factory(http, plan.userAgent)
            .setRangeParameterEnabled(true)
            .setMediaRequests(plans, plan)
            .setSequentialRangePool(pool)
        try {
            val init = readRange(factory.createDataSource(), url, 0L, 16L)
            val sidx = readRange(factory.createDataSource(), url, 16L, 64L)

            assertArrayEquals(payload.copyOfRange(0, 16), init)
            assertArrayEquals(payload.copyOfRange(16, 80), sidx)
            assertEquals("Broken parked stream should recover transparently via fresh request", 2, server.requestCount)
            assertEquals("0-4095", server.takeRequest().requestUrl?.queryParameter("range"))
            assertEquals("16-4095", server.takeRequest().requestUrl?.queryParameter("range"))
        } finally {
            pool.evictAll()
            http.connectionPool.evictAll()
            http.dispatcher.executorService.shutdown()
            server.shutdown()
        }
    }

    @Test
    fun prefetchDeadlineRequestsAreNotCoalescedOrParked() {
        val payload = ByteArray(4096) { (it * 5 + 1).toByte() }
        val server = MockWebServer().apply {
            dispatcher = rangeDispatcher(payload)
            start()
        }
        val http = OkHttpClient()
        val pool = SequentialRangeStreamPool(idleTimeoutMs = 4_000L, clockMs = { 1_000L })
        val plans = YoutubeMediaRequests({ true }, ExtractionDiagnostics())
        val plan = MediaRequestPlan(
            testSession(), StreamClient.VISIONOS, MediaProtocol.HTTPS, MediaRange.QUERY,
            resourceLength = payload.size.toLong(),
        )
        val url = server.url("/videoplayback?itag=248&clen=${payload.size}").toString()
        plans.register(url, plan)
        val factory = YoutubeHttpDataSource.Factory(http, plan.userAgent)
            .setRangeParameterEnabled(true)
            .setMediaRequests(plans, plan)
            .setSequentialRangePool(pool)
        try {
            val first = readRange(factory.createDataSource(), url, 0L, 16L, customData = PrefetchDeadline(60_000L))
            val second = readRange(factory.createDataSource(), url, 16L, 32L, customData = PrefetchDeadline(60_000L))

            assertArrayEquals(payload.copyOfRange(0, 16), first)
            assertArrayEquals(payload.copyOfRange(16, 48), second)
            assertEquals(2, server.requestCount)
            assertEquals("0-15", server.takeRequest().requestUrl?.queryParameter("range"))
            assertEquals("16-47", server.takeRequest().requestUrl?.queryParameter("range"))
        } finally {
            pool.evictAll()
            http.connectionPool.evictAll()
            http.dispatcher.executorService.shutdown()
            server.shutdown()
        }
    }

    @Test
    fun unknownLengthOrHeaderRangePlanIsNotCoalesced() {
        val payload = ByteArray(1024) { it.toByte() }
        val server = MockWebServer().apply {
            dispatcher = rangeDispatcher(payload)
            start()
        }
        val http = OkHttpClient()
        val pool = SequentialRangeStreamPool(idleTimeoutMs = 4_000L, clockMs = { 1_000L })
        val plans = YoutubeMediaRequests({ true }, ExtractionDiagnostics())
        val plan = MediaRequestPlan(
            testSession(), StreamClient.VISIONOS, MediaProtocol.HTTPS, MediaRange.HEADER,
            resourceLength = -1L,
        )
        val url = server.url("/videoplayback?itag=135&sig=abc").toString()
        plans.register(url, plan)
        val factory = YoutubeHttpDataSource.Factory(http, plan.userAgent)
            .setRangeParameterEnabled(true)
            .setMediaRequests(plans, plan)
            .setSequentialRangePool(pool)
        try {
            val init = readRange(factory.createDataSource(), url, 0L, 797L)
            assertEquals(797, init.size)
            assertTrue(init.contentEquals(payload.copyOfRange(0, 797)))
            assertEquals("0-796", server.takeRequest().requestUrl?.queryParameter("range"))
        } finally {
            pool.evictAll()
            http.connectionPool.evictAll()
            http.dispatcher.executorService.shutdown()
            server.shutdown()
        }
    }
}
