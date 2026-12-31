package com.hhst.youtubelite.core

import java.io.File
import java.security.MessageDigest

/** Small best-effort byte cache for artwork; entries expire after a day. */
internal class ThumbnailDiskCache(private val directory: File) {
    private var writes = 0

    fun read(url: String): ByteArray? = runCatching {
        file(url).takeIf { it.isFile && System.currentTimeMillis() - it.lastModified() < MAX_AGE_MS }?.readBytes()
    }.getOrNull()

    @Synchronized
    fun write(url: String, bytes: ByteArray) {
        runCatching {
            directory.mkdirs()
            val target = file(url)
            val pending = File(target.path + ".new")
            pending.writeBytes(bytes)
            if (!pending.renameTo(target)) pending.delete()
            if (++writes % TRIM_EVERY == 1) trim()
        }
    }

    @Synchronized
    fun clear() {
        directory.listFiles()?.forEach { it.delete() }
    }

    private fun trim() {
        var total = 0L
        directory.listFiles().orEmpty().sortedByDescending { it.lastModified() }.forEach {
            total += it.length()
            if (total > MAX_BYTES) it.delete()
        }
    }

    private fun file(url: String) = File(directory, MessageDigest.getInstance("SHA-256")
        .digest(url.toByteArray()).joinToString("") { "%02x".format(it) })

    private companion object {
        const val MAX_BYTES = 32L * 1024 * 1024
        const val MAX_AGE_MS = 24L * 60 * 60 * 1000
        const val TRIM_EVERY = 50
    }
}
