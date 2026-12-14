package com.example.cappnan

import java.io.File
import java.io.FileInputStream
import java.io.InputStream
import java.security.MessageDigest

/**
 * Memory-efficient streaming SHA-256 hashing and constant-time comparison utilities.
 * Never loads full files into memory.
 */
object FileHashUtils {
    const val SHA256_BYTE_LENGTH = 32
    const val SHA256_HEX_LENGTH = 64
    private const val STREAM_BUFFER_SIZE = 8192

    private val HEX_CHARS = "0123456789abcdef".toCharArray()

    fun computeSha256Bytes(inputStream: InputStream): ByteArray {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(STREAM_BUFFER_SIZE)
        var bytesRead: Int
        while (inputStream.read(buffer).also { bytesRead = it } != -1) {
            if (bytesRead > 0) {
                digest.update(buffer, 0, bytesRead)
            }
        }
        return digest.digest()
    }

    fun computeSha256Hex(inputStream: InputStream): String {
        return bytesToHex(computeSha256Bytes(inputStream))
    }

    fun computeSha256Bytes(file: File): ByteArray {
        FileInputStream(file).use { fis ->
            return computeSha256Bytes(fis)
        }
    }

    fun computeSha256Hex(file: File): String {
        return bytesToHex(computeSha256Bytes(file))
    }

    fun bytesToHex(bytes: ByteArray): String {
        val sb = StringBuilder(bytes.size * 2)
        for (b in bytes) {
            val v = b.toInt() and 0xFF
            sb.append(HEX_CHARS[v ushr 4])
            sb.append(HEX_CHARS[v and 0x0F])
        }
        return sb.toString()
    }

    fun hexToBytes(hex: String?): ByteArray? {
        if (hex == null || hex.length != SHA256_HEX_LENGTH) return null
        val bytes = ByteArray(SHA256_BYTE_LENGTH)
        for (i in 0 until SHA256_BYTE_LENGTH) {
            val hi = hexDigit(hex[i * 2])
            val lo = hexDigit(hex[i * 2 + 1])
            if (hi < 0 || lo < 0) return null
            bytes[i] = ((hi shl 4) or lo).toByte()
        }
        return bytes
    }

    fun constantTimeEquals(a: ByteArray?, b: ByteArray?): Boolean {
        if (a == null || b == null) return false
        if (a.size != SHA256_BYTE_LENGTH || b.size != SHA256_BYTE_LENGTH) return false
        return MessageDigest.isEqual(a, b)
    }

    fun constantTimeHexEquals(hexA: String?, hexB: String?): Boolean {
        val bytesA = hexToBytes(hexA) ?: return false
        val bytesB = hexToBytes(hexB) ?: return false
        return MessageDigest.isEqual(bytesA, bytesB)
    }

    private fun hexDigit(c: Char): Int = when (c) {
        in '0'..'9' -> c - '0'
        in 'a'..'f' -> c - 'a' + 10
        in 'A'..'F' -> c - 'A' + 10
        else -> -1
    }
}
