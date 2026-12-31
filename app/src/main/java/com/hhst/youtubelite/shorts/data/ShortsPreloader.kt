package com.hhst.youtubelite.shorts.data

interface ShortsPreloader {
    fun select(videoId: String)
    fun preload(videoId: String?)
    /** Best-effort warm of the short after next. */
    fun preloadAhead(videoId: String) {}
    fun cancel()
}
