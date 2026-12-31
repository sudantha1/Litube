package com.hhst.youtubelite.ui.design

import androidx.compose.animation.core.Animatable
import androidx.compose.animation.core.spring
import androidx.compose.animation.core.tween
import androidx.compose.foundation.layout.size
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.runtime.staticCompositionLocalOf
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.graphicsLayer
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.delay

/** Set by a host that likes the playing video on a center double tap. */
val LocalDoubleTapLike = staticCompositionLocalOf<(() -> Unit)?> { null }

/** Red thumb that pops over the video; each new [trigger] value replays it. */
@Composable
fun LikeBurst(trigger: Int, modifier: Modifier = Modifier) {
    var visible by remember { mutableStateOf(false) }
    val scale = remember { Animatable(0f) }
    LaunchedEffect(trigger) {
        if (trigger == 0) return@LaunchedEffect
        visible = true
        scale.snapTo(0.3f)
        scale.animateTo(1f, spring(dampingRatio = 0.45f))
        delay(250)
        scale.animateTo(0f, tween(150))
        visible = false
    }
    if (visible) AppIcon(AppIcon.Like, modifier.size(96.dp).graphicsLayer {
        scaleX = scale.value
        scaleY = scale.value
    }, color = DesignTokens.Red)
}
