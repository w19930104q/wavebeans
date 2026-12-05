package io.wavebeans.lib.io

import io.wavebeans.lib.BitDepth
import io.wavebeans.lib.Sample
import io.wavebeans.lib.asUnsignedByte
import io.wavebeans.lib.sampleOf
import java.io.BufferedInputStream
import java.io.InputStream

class ByteArrayLittleEndianDecoder(
    val bitDepth: BitDepth,
    private val unsigned8Bit: Boolean = false,
) {

    fun sequence(stream: InputStream): Sequence<Sample> {
        val inputStream = BufferedInputStream(stream)
        val buffer = ByteArray(bitDepth.bytesPerSample)
        var readButNotReturned = 0
        return object : Iterator<Sample> {
            override fun hasNext(): Boolean {
                if (readButNotReturned == buffer.size) return true
                var totalRead = 0
                while (totalRead < buffer.size) {
                    val read = inputStream.read(buffer, totalRead, buffer.size - totalRead)
                    if (read == -1) {
                        readButNotReturned = totalRead
                        return false
                    }
                    totalRead += read
                }
                readButNotReturned = totalRead
                return true
            }

            override fun next(): Sample {
                check(readButNotReturned == buffer.size) { "Truncated sample while reading WAV data" }
                readButNotReturned = 0
                return buffer.decodeSampleLEBytes(0, bitDepth, unsigned8Bit)
            }

        }.asSequence()
    }

    fun sequence(buffer: ByteArray): Sequence<Sample> {
        var bufferPos = 0

        return object : Iterator<Sample> {
            override fun hasNext(): Boolean = bufferPos + bitDepth.bytesPerSample <= buffer.size

            override fun next(): Sample {
                val sample = buffer.decodeSampleLEBytes(bufferPos, bitDepth, unsigned8Bit)
                bufferPos += bitDepth.bytesPerSample
                return sample
            }

        }.asSequence()
    }
}

fun ByteArray.decodeSampleLEBytes(
    at: Int,
    bitDepth: BitDepth,
    unsigned8Bit: Boolean = false,
): Sample {
    require(at < this.size && at >= 0) { "Index at=$at is outside byte array boundaries (size=${this.size}" }
    return when (bitDepth) {
        BitDepth.BIT_8 -> {
            val value = this[at].toInt() and 0xFF
            if (unsigned8Bit) sampleOf((value - 128).coerceAtLeast(-127).toDouble() / Byte.MAX_VALUE)
            else sampleOf(value.toByte().asUnsignedByte().toByte())
        }
        BitDepth.BIT_16 -> sampleOf(
                ((this[at].toInt() and 0xFF) or
                        (this[at + 1].toInt() and 0xFF shl 8)
                        ).toShort()
        )
        BitDepth.BIT_24 -> sampleOf(
                ((this[at].toInt() and 0xFF) or
                        (this[at + 1].toInt() and 0xFF shl 8) or
                        (this[at + 2].toInt() and 0xFF shl 16)
                        ).let {
                            if (it and 0x800000 != 0) -(it.inv() and 0x7FFFFF)
                            else it and 0x7FFFFF
                        },
                as24bit = true
        )
        BitDepth.BIT_32 -> sampleOf(
                ((this[at].toInt() and 0xFF) or
                        (this[at + 1].toInt() and 0xFF shl 8) or
                        (this[at + 2].toInt() and 0xFF shl 16) or
                        (this[at + 3].toInt() and 0xFF shl 24)
                        )
        )
        BitDepth.BIT_64 -> sampleOf(
                ((this[at].toLong() and 0xFF) or
                        (this[at + 1].toLong() and 0xFF shl 8) or
                        (this[at + 2].toLong() and 0xFF shl 16) or
                        (this[at + 3].toLong() and 0xFF shl 24) or
                        (this[at + 4].toLong() and 0xFF shl 32) or
                        (this[at + 5].toLong() and 0xFF shl 40) or
                        (this[at + 6].toLong() and 0xFF shl 48) or
                        (this[at + 7].toLong() and 0xFF shl 46)
                        )
        )
    }
}
