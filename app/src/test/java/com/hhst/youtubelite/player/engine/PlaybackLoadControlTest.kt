@file:androidx.annotation.OptIn(androidx.media3.common.util.UnstableApi::class)

package com.hhst.youtubelite.player.engine

import android.net.TestUri
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.exoplayer.LoadControl
import androidx.media3.exoplayer.analytics.PlayerId
import androidx.media3.exoplayer.source.MediaSource
import androidx.media3.exoplayer.source.SinglePeriodTimeline
import androidx.media3.exoplayer.upstream.Allocation
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class PlaybackLoadControlTest {

    private fun parameters(id: PlayerId, bufferedUs: Long, rebuffering: Boolean = false): LoadControl.Parameters {
        val timeline = SinglePeriodTimeline(
            60_000_000L, true, false, false, null,
            MediaItem.Builder().setUri(TestUri.parse("https://fixture.invalid/media")).build(),
        )
        return LoadControl.Parameters(
            id, timeline, MediaSource.MediaPeriodId(timeline.getUidOfPeriod(0)),
            0L, bufferedUs, 1f, true, rebuffering, C.TIME_UNSET, C.TIME_UNSET,
        )
    }

    @Test
    fun defaultLoadControlStartsFastKeepsBackBufferAndRespectsMemoryBudget() {
        val control = defaultLoadControl()
        val id = PlayerId("load-control-test")
        control.onPrepared(id)
        val allocator = control.getAllocator(id)
        val allocations = ArrayList<Allocation>()
        try {
            assertTrue("Back buffer should retain from keyframe for instant rewind", control.retainBackBufferFromKeyframe(id))
            assertEquals(15_000_000L, control.getBackBufferDurationUs(id))

            assertFalse(control.shouldStartPlayback(parameters(id, 100_000L, rebuffering = false)))
            assertTrue("Playback should start at 250 ms buffered", control.shouldStartPlayback(parameters(id, 250_000L, rebuffering = false)))

            assertFalse(control.shouldStartPlayback(parameters(id, 500_000L, rebuffering = true)))
            assertTrue("Rebuffer recovery should resume at 1500 ms buffered", control.shouldStartPlayback(parameters(id, 1_500_000L, rebuffering = true)))

            val budget = mediaBufferBudgetBytes(Runtime.getRuntime().maxMemory())
            assertTrue(control.shouldContinueLoading(parameters(id, 1_000_000L)))
            while (allocator.totalBytesAllocated < budget) allocations += allocator.allocate()
            assertFalse("LoadControl must stop loading at mediaBufferBudgetBytes", control.shouldContinueLoading(parameters(id, 1_000_000L)))
        } finally {
            allocations.forEach(allocator::release)
            allocations.clear()
            control.onReleased(id)
        }
    }
}
