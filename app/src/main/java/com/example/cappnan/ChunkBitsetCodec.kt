package com.example.cappnan

/**
 * Pure-Kotlin bitset codec for compactly persisting and transmitting chunk index sets.
 * Bit `i` (LSB-first within byte `i / 8`) represents whether chunk `i` has been received/ACKed.
 */
object ChunkBitsetCodec {

    fun bitsetByteSize(totalChunks: Int): Int {
        if (totalChunks <= 0) return 0
        return (totalChunks + 7) / 8
    }

    fun toByteArray(indices: Set<Int>, totalChunks: Int): ByteArray {
        val byteLen = bitsetByteSize(totalChunks)
        if (byteLen == 0) return ByteArray(0)
        val bytes = ByteArray(byteLen)
        for (index in indices) {
            if (index in 0 until totalChunks) {
                val byteIdx = index ushr 3
                val bitMask = 1 shl (index and 7)
                bytes[byteIdx] = (bytes[byteIdx].toInt() or bitMask).toByte()
            }
        }
        return bytes
    }

    fun fromByteArray(bytes: ByteArray, totalChunks: Int): Set<Int> {
        if (totalChunks <= 0 || bytes.isEmpty()) return emptySet()
        val result = mutableSetOf<Int>()
        val maxBits = minOf(totalChunks, bytes.size * 8)
        for (index in 0 until maxBits) {
            val byteVal = bytes[index ushr 3].toInt() and 0xFF
            if ((byteVal and (1 shl (index and 7))) != 0) {
                result.add(index)
            }
        }
        return result
    }

    fun encodeToHex(indices: Set<Int>, totalChunks: Int): String {
        val bytes = toByteArray(indices, totalChunks)
        if (bytes.isEmpty()) return ""
        val sb = StringBuilder(bytes.size * 2)
        for (b in bytes) {
            val v = b.toInt() and 0xFF
            sb.append(HEX_CHARS[v ushr 4])
            sb.append(HEX_CHARS[v and 0x0F])
        }
        return sb.toString()
    }

    fun decodeFromHex(hex: String, totalChunks: Int): Set<Int> {
        if (hex.isEmpty() || totalChunks <= 0 || hex.length % 2 != 0) return emptySet()
        val byteCount = hex.length / 2
        val bytes = ByteArray(byteCount)
        for (i in 0 until byteCount) {
            val hi = hexDigit(hex[i * 2])
            val lo = hexDigit(hex[i * 2 + 1])
            if (hi < 0 || lo < 0) return emptySet()
            bytes[i] = ((hi shl 4) or lo).toByte()
        }
        return fromByteArray(bytes, totalChunks)
    }

    private fun hexDigit(c: Char): Int = when (c) {
        in '0'..'9' -> c - '0'
        in 'a'..'f' -> c - 'a' + 10
        in 'A'..'F' -> c - 'A' + 10
        else -> -1
    }

    private val HEX_CHARS = "0123456789abcdef".toCharArray()
}
