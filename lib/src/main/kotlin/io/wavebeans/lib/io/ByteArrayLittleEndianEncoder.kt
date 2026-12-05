package io.wavebeans.lib.io

import io.wavebeans.lib.*
import kotlin.math.round

fun ByteArray.encodeSampleLEBytes(
    at: Int,
    element: Sample,
    bitDepth: BitDepth,
    unsigned8Bit: Boolean = false,
) {
    require(this.size - at >= bitDepth.bytesPerSample) { "At least ${bitDepth.bytesPerSample} required but ${this.size - at} available" }
    if (bitDepth != BitDepth.BIT_8) {
        val bytesAsLong = when (bitDepth) {
            BitDepth.BIT_16 -> element.asShort().toLong()
            BitDepth.BIT_24 -> element.as24BitInt().toLong()
            BitDepth.BIT_32 -> element.asInt().toLong()
            BitDepth.BIT_64 -> element.asLong()
            BitDepth.BIT_8 -> throw UnsupportedOperationException("Unreachable branch")
        }

        (0 until bitDepth.bytesPerSample)
                .map { j -> ((bytesAsLong shr j * 8) and 0xFF).toByte() }
                .forEachIndexed { j: Int, v: Byte ->
                    this[at + j] = (v.toInt() and 0xFF).toByte()
                }
    } else {
        // WAV keeps 8-bit PCM unsigned. https://en.wikipedia.org/wiki/WAV#Description
        this[at] = if (unsigned8Bit) {
            val signedValue = round(element * Byte.MAX_VALUE).toInt().coerceIn(-128, 127)
            (signedValue + 128).toByte()
        } else {
            element.asByte()
        }
    }
}
