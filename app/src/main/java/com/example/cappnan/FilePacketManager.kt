package com.example.cappnan

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

data class FileMetaPacket(
    val transferId: String,
    val fileName: String,
    val fileSize: Long,
    val totalChunks: Int,
    val mimeType: String
)

data class FileChunkPacket(
    val transferId: String,
    val chunkIndex: Int,
    val totalChunks: Int,
    val chunkSize: Int,
    val payload: ByteArray
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as FileChunkPacket
        if (transferId != other.transferId) return false
        if (chunkIndex != other.chunkIndex) return false
        if (totalChunks != other.totalChunks) return false
        if (chunkSize != other.chunkSize) return false
        if (!payload.contentEquals(other.payload)) return false
        return true
    }

    override fun hashCode(): Int {
        var result = transferId.hashCode()
        result = 31 * result + chunkIndex
        result = 31 * result + totalChunks
        result = 31 * result + chunkSize
        result = 31 * result + payload.contentHashCode()
        return result
    }
}

data class FileAckPacket(
    val transferId: String,
    val chunkIndex: Int,
    val status: Byte = ACK_SUCCESS
) {
    companion object {
        const val ACK_SUCCESS: Byte = 1
        const val ACK_REJECTED: Byte = 0
    }
}

data class FileResumeRequestPacket(
    val transferId: String,
    val totalChunks: Int,
    val fileSize: Long
)

data class FileResumeResponsePacket(
    val transferId: String,
    val status: Byte,
    val totalChunks: Int,
    val receivedChunkIndices: Set<Int> = emptySet()
) {
    companion object {
        const val RESUME_STATUS_UNKNOWN: Byte = 0
        const val RESUME_STATUS_FOUND_INCOMPLETE: Byte = 1
        const val RESUME_STATUS_ALREADY_COMPLETE: Byte = 2
    }
}

data class FileHashPacket(
    val transferId: String,
    val sha256Hash: ByteArray
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as FileHashPacket
        if (transferId != other.transferId) return false
        if (!sha256Hash.contentEquals(other.sha256Hash)) return false
        return true
    }

    override fun hashCode(): Int {
        var result = transferId.hashCode()
        result = 31 * result + sha256Hash.contentHashCode()
        return result
    }
}

data class FileVerifyAckPacket(
    val transferId: String,
    val status: Byte
) {
    companion object {
        const val VERIFY_SUCCESS: Byte = 1
        const val VERIFY_MISMATCH: Byte = 0
    }
}

object FilePacketManager {

    // --- TYPE_FILE_META SERIALIZATION ---
    fun serializeFileMeta(meta: FileMetaPacket): ByteArray {
        val transferIdBytes = meta.transferId.toByteArray(StandardCharsets.UTF_8)
        val fileNameBytes = meta.fileName.toByteArray(StandardCharsets.UTF_8)
        val mimeTypeBytes = meta.mimeType.toByteArray(StandardCharsets.UTF_8)

        val totalSize = 2 + transferIdBytes.size +
                        2 + fileNameBytes.size +
                        8 + // fileSize (Long)
                        4 + // totalChunks (Int)
                        2 + mimeTypeBytes.size

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)

        buffer.putShort(fileNameBytes.size.toShort())
        buffer.put(fileNameBytes)

        buffer.putLong(meta.fileSize)
        buffer.putInt(meta.totalChunks)

        buffer.putShort(mimeTypeBytes.size.toShort())
        buffer.put(mimeTypeBytes)

        return buffer.array()
    }

    fun deserializeFileMeta(bytes: ByteArray): FileMetaPacket? {
        if (bytes.size < 18) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (buffer.remaining() < transferIdLen + 2) return null
            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val fileNameLen = buffer.getShort().toInt() and 0xFFFF
            if (buffer.remaining() < fileNameLen + 12) return null
            val fileNameBytes = ByteArray(fileNameLen)
            buffer.get(fileNameBytes)
            val fileName = String(fileNameBytes, StandardCharsets.UTF_8)

            val fileSize = buffer.getLong()
            val totalChunks = buffer.getInt()

            if (buffer.remaining() < 2) return null
            val mimeTypeLen = buffer.getShort().toInt() and 0xFFFF
            if (buffer.remaining() < mimeTypeLen) return null
            val mimeTypeBytes = ByteArray(mimeTypeLen)
            buffer.get(mimeTypeBytes)
            val mimeType = String(mimeTypeBytes, StandardCharsets.UTF_8)

            FileMetaPacket(
                transferId = transferId,
                fileName = fileName,
                fileSize = fileSize,
                totalChunks = totalChunks,
                mimeType = mimeType
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_CHUNK SERIALIZATION ---
    fun serializeFileChunk(chunk: FileChunkPacket): ByteArray {
        val transferIdBytes = chunk.transferId.toByteArray(StandardCharsets.UTF_8)
        val totalSize = 2 + transferIdBytes.size +
                        4 + // chunkIndex (Int)
                        4 + // totalChunks (Int)
                        4 + // chunkSize (Int)
                        chunk.payload.size

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)

        buffer.putInt(chunk.chunkIndex)
        buffer.putInt(chunk.totalChunks)
        buffer.putInt(chunk.payload.size)
        buffer.put(chunk.payload)

        return buffer.array()
    }

    fun deserializeFileChunk(bytes: ByteArray): FileChunkPacket? {
        if (bytes.size < 14) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (buffer.remaining() < transferIdLen + 12) return null
            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val chunkIndex = buffer.getInt()
            val totalChunks = buffer.getInt()
            val chunkSize = buffer.getInt()

            if (buffer.remaining() < chunkSize || chunkSize < 0) return null
            val payload = ByteArray(chunkSize)
            buffer.get(payload)

            FileChunkPacket(
                transferId = transferId,
                chunkIndex = chunkIndex,
                totalChunks = totalChunks,
                chunkSize = chunkSize,
                payload = payload
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_ACK SERIALIZATION ---
    fun serializeFileAck(ack: FileAckPacket): ByteArray {
        val transferIdBytes = ack.transferId.toByteArray(StandardCharsets.UTF_8)
        val totalSize = 2 + transferIdBytes.size +
                        4 + // chunkIndex (Int)
                        1   // status (Byte)

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)
        buffer.putInt(ack.chunkIndex)
        buffer.put(ack.status)

        return buffer.array()
    }

    fun deserializeFileAck(bytes: ByteArray): FileAckPacket? {
        if (bytes.size < 8) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (transferIdLen <= 0 || buffer.remaining() != transferIdLen + 5) return null

            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val chunkIndex = buffer.getInt()
            val status = buffer.get()
            if (status != FileAckPacket.ACK_SUCCESS && status != FileAckPacket.ACK_REJECTED) {
                return null
            }

            FileAckPacket(
                transferId = transferId,
                chunkIndex = chunkIndex,
                status = status
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_RESUME_REQ SERIALIZATION ---
    fun serializeFileResumeRequest(req: FileResumeRequestPacket): ByteArray {
        val transferIdBytes = req.transferId.toByteArray(StandardCharsets.UTF_8)
        val totalSize = 2 + transferIdBytes.size +
                        4 + // totalChunks (Int)
                        8   // fileSize (Long)

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)
        buffer.putInt(req.totalChunks)
        buffer.putLong(req.fileSize)

        return buffer.array()
    }

    fun deserializeFileResumeRequest(bytes: ByteArray): FileResumeRequestPacket? {
        if (bytes.size < 15) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (transferIdLen <= 0 || buffer.remaining() != transferIdLen + 12) return null

            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val totalChunks = buffer.getInt()
            val fileSize = buffer.getLong()
            if (totalChunks < 0 || fileSize < 0L) return null

            FileResumeRequestPacket(
                transferId = transferId,
                totalChunks = totalChunks,
                fileSize = fileSize
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_RESUME_RESP SERIALIZATION ---
    fun serializeFileResumeResponse(resp: FileResumeResponsePacket): ByteArray {
        val transferIdBytes = resp.transferId.toByteArray(StandardCharsets.UTF_8)
        val bitsetBytes = if (resp.status == FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE) {
            ChunkBitsetCodec.toByteArray(resp.receivedChunkIndices, resp.totalChunks)
        } else {
            ByteArray(0)
        }

        val totalSize = 2 + transferIdBytes.size +
                        1 + // status (Byte)
                        4 + // totalChunks (Int)
                        4 + // bitsetLen (Int)
                        bitsetBytes.size

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)
        buffer.put(resp.status)
        buffer.putInt(resp.totalChunks)
        buffer.putInt(bitsetBytes.size)
        buffer.put(bitsetBytes)

        return buffer.array()
    }

    fun deserializeFileResumeResponse(bytes: ByteArray): FileResumeResponsePacket? {
        if (bytes.size < 12) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (transferIdLen <= 0 || buffer.remaining() < transferIdLen + 9) return null

            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val status = buffer.get()
            val isValidStatus = status == FileResumeResponsePacket.RESUME_STATUS_UNKNOWN ||
                status == FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE ||
                status == FileResumeResponsePacket.RESUME_STATUS_ALREADY_COMPLETE
            if (!isValidStatus) return null

            val totalChunks = buffer.getInt()
            val bitsetLen = buffer.getInt()
            if (totalChunks < 0 || bitsetLen < 0 || buffer.remaining() != bitsetLen) return null

            val expectedBitsetLen = if (status == FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE) {
                ChunkBitsetCodec.bitsetByteSize(totalChunks)
            } else {
                0
            }
            if (bitsetLen != expectedBitsetLen) return null

            val bitsetBytes = ByteArray(bitsetLen)
            buffer.get(bitsetBytes)
            val receivedIndices = if (status == FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE) {
                ChunkBitsetCodec.fromByteArray(bitsetBytes, totalChunks)
            } else {
                emptySet()
            }

            FileResumeResponsePacket(
                transferId = transferId,
                status = status,
                totalChunks = totalChunks,
                receivedChunkIndices = receivedIndices
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_HASH SERIALIZATION ---
    fun serializeFileHash(packet: FileHashPacket): ByteArray {
        require(packet.transferId.isNotEmpty()) { "transferId must not be empty" }
        require(packet.sha256Hash.size == FileHashUtils.SHA256_BYTE_LENGTH) {
            "SHA-256 hash must be exactly ${FileHashUtils.SHA256_BYTE_LENGTH} bytes"
        }
        val transferIdBytes = packet.transferId.toByteArray(StandardCharsets.UTF_8)
        val totalSize = 2 + transferIdBytes.size + FileHashUtils.SHA256_BYTE_LENGTH

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)
        buffer.put(packet.sha256Hash)

        return buffer.array()
    }

    fun deserializeFileHash(bytes: ByteArray): FileHashPacket? {
        if (bytes.size < 2 + 1 + FileHashUtils.SHA256_BYTE_LENGTH) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (transferIdLen <= 0 || buffer.remaining() != transferIdLen + FileHashUtils.SHA256_BYTE_LENGTH) {
                return null
            }

            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val sha256Hash = ByteArray(FileHashUtils.SHA256_BYTE_LENGTH)
            buffer.get(sha256Hash)

            FileHashPacket(
                transferId = transferId,
                sha256Hash = sha256Hash
            )
        } catch (e: Exception) {
            null
        }
    }

    // --- TYPE_FILE_VERIFY_ACK SERIALIZATION ---
    fun serializeFileVerifyAck(packet: FileVerifyAckPacket): ByteArray {
        require(packet.transferId.isNotEmpty()) { "transferId must not be empty" }
        val transferIdBytes = packet.transferId.toByteArray(StandardCharsets.UTF_8)
        val totalSize = 2 + transferIdBytes.size + 1

        val buffer = ByteBuffer.allocate(totalSize)
        buffer.putShort(transferIdBytes.size.toShort())
        buffer.put(transferIdBytes)
        buffer.put(packet.status)

        return buffer.array()
    }

    fun deserializeFileVerifyAck(bytes: ByteArray): FileVerifyAckPacket? {
        if (bytes.size < 4) return null
        return try {
            val buffer = ByteBuffer.wrap(bytes)

            val transferIdLen = buffer.getShort().toInt() and 0xFFFF
            if (transferIdLen <= 0 || buffer.remaining() != transferIdLen + 1) return null

            val transferIdBytes = ByteArray(transferIdLen)
            buffer.get(transferIdBytes)
            val transferId = String(transferIdBytes, StandardCharsets.UTF_8)

            val status = buffer.get()
            if (status != FileVerifyAckPacket.VERIFY_SUCCESS &&
                status != FileVerifyAckPacket.VERIFY_MISMATCH
            ) {
                return null
            }

            FileVerifyAckPacket(
                transferId = transferId,
                status = status
            )
        } catch (e: Exception) {
            null
        }
    }
}
