package io.wavebeans.lib.io

import java.io.FilterInputStream
import java.io.InputStream

internal class BoundedInputStream(
    inputStream: InputStream,
    limit: Int,
) : FilterInputStream(inputStream) {

    init {
        require(limit >= 0) { "Limit must be non-negative, but was $limit" }
    }

    private var remaining: Long = limit.toLong()

    override fun read(): Int {
        if (remaining == 0L) return -1
        val value = super.read()
        if (value != -1) remaining--
        return value
    }

    override fun read(b: ByteArray, off: Int, len: Int): Int {
        if (remaining == 0L) return -1
        val bytesToRead = minOf(len.toLong(), remaining).toInt()
        val read = super.read(b, off, bytesToRead)
        if (read != -1) remaining -= read
        return read
    }

    override fun skip(n: Long): Long {
        val bytesToSkip = minOf(n, remaining)
        val skipped = super.skip(bytesToSkip)
        remaining -= skipped
        return skipped
    }

    override fun available(): Int = minOf(super.available(), remaining.toInt())
}
