package com.example.cappnan

import java.io.File
import java.io.RandomAccessFile
import java.util.concurrent.ConcurrentHashMap

data class InboundTransferState(
    val transferId: String,
    val fileName: String,
    val fileSize: Long,
    val totalChunks: Int,
    val destinationFile: File,
    val receivedChunkIndices: MutableSet<Int> = mutableSetOf()
)

enum class ChunkWriteResult {
    WRITTEN_NEW,
    DUPLICATE,
    REJECTED
}

data class InboundTransferSnapshot(
    val transferId: String,
    val fileName: String,
    val fileSize: Long,
    val totalChunks: Int,
    val destinationFile: File,
    val receivedChunkIndices: Set<Int>
)

object FileReceiverStore {

    private const val DEFAULT_CHUNK_SIZE = 512
    private val activeInboundTransfers = ConcurrentHashMap<String, InboundTransferState>()

    fun sanitizeFileName(rawFileName: String): String {
        val baseOnly = rawFileName
            .substringAfterLast('/')
            .substringAfterLast('\\')
            .replace(Regex("[\\x00-\\x1F:*?\"<>|]"), "_")
            .trim()
        if (baseOnly.isEmpty() || baseOnly == "." || baseOnly == "..") {
            return "received_file"
        }
        val dotIndex = baseOnly.lastIndexOf('.')
        val hasExt = dotIndex in 1 until (baseOnly.length - 1)
        val ext = if (hasExt) baseOnly.substring(dotIndex).take(20) else ""
        val stem = if (hasExt) baseOnly.substring(0, dotIndex) else baseOnly
        val safeStem = stem.take(80).ifEmpty { "received_file" }
        return "$safeStem$ext"
    }

    fun sanitizeTransferId(transferId: String): String {
        val cleaned = transferId.replace(Regex("[^A-Za-z0-9_-]"), "_").trim('_')
        return cleaned.ifEmpty { "transfer" }
    }

    fun buildUniqueDestinationFile(destDir: File, transferId: String, fileName: String): File {
        val safeId = sanitizeTransferId(transferId)
        val safeName = sanitizeFileName(fileName)
        return File(destDir, "${safeId}_$safeName")
    }

    fun registerInboundTransfer(
        transferId: String,
        fileName: String,
        fileSize: Long,
        totalChunks: Int,
        destDir: File
    ): InboundTransferState {
        if (!destDir.exists()) {
            destDir.mkdirs()
        }
        return activeInboundTransfers.computeIfAbsent(transferId) {
            var candidate = buildUniqueDestinationFile(destDir, transferId, fileName)
            if (candidate.exists()) {
                val safeId = sanitizeTransferId(transferId)
                val safeName = sanitizeFileName(fileName)
                var suffix = 1
                while (candidate.exists()) {
                    candidate = File(destDir, "${safeId}_${suffix}_$safeName")
                    suffix++
                }
            }
            if (fileSize == 0L && totalChunks == 0 && !candidate.exists()) {
                try {
                    candidate.createNewFile()
                } catch (_: Exception) {
                }
            }
            InboundTransferState(
                transferId = transferId,
                fileName = fileName,
                fileSize = fileSize,
                totalChunks = totalChunks,
                destinationFile = candidate
            )
        }
    }

    fun restoreInboundTransfer(
        transferId: String,
        fileName: String,
        fileSize: Long,
        totalChunks: Int,
        destinationFile: File,
        persistedChunkIndices: Set<Int>,
        configuredChunkSize: Int = DEFAULT_CHUNK_SIZE
    ): InboundTransferState {
        destinationFile.parentFile?.let { parent ->
            if (!parent.exists()) parent.mkdirs()
        }

        val verifiedIndices = verifyPersistedChunksOnDisk(
            destinationFile = destinationFile,
            fileSize = fileSize,
            totalChunks = totalChunks,
            persistedChunkIndices = persistedChunkIndices,
            configuredChunkSize = configuredChunkSize
        )

        val existing = activeInboundTransfers[transferId]
        if (existing != null) {
            synchronized(existing) {
                existing.receivedChunkIndices.addAll(verifiedIndices)
                return existing
            }
        }

        val state = InboundTransferState(
            transferId = transferId,
            fileName = fileName,
            fileSize = fileSize,
            totalChunks = totalChunks,
            destinationFile = destinationFile,
            receivedChunkIndices = verifiedIndices.toMutableSet()
        )
        activeInboundTransfers[transferId] = state
        return state
    }

    private fun verifyPersistedChunksOnDisk(
        destinationFile: File,
        fileSize: Long,
        totalChunks: Int,
        persistedChunkIndices: Set<Int>,
        configuredChunkSize: Int
    ): Set<Int> {
        if (totalChunks <= 0) return emptySet()
        if (!destinationFile.exists()) return emptySet()
        val fileLen = destinationFile.length()
        if (fileSize > 0 && fileLen <= 0L) return emptySet()

        val valid = mutableSetOf<Int>()
        for (index in persistedChunkIndices) {
            if (index !in 0 until totalChunks) continue
            val expectedEndOffset = minOf((index + 1L) * configuredChunkSize, fileSize)
            if (fileLen >= expectedEndOffset) {
                valid.add(index)
            }
        }
        return valid
    }

    fun getInboundTransfer(transferId: String): InboundTransferState? {
        return activeInboundTransfers[transferId]
    }

    fun getReceivedChunkIndicesSnapshot(transferId: String): Set<Int> {
        val state = activeInboundTransfers[transferId] ?: return emptySet()
        synchronized(state) {
            return state.receivedChunkIndices.toSet()
        }
    }

    fun getTransferSnapshot(transferId: String): InboundTransferSnapshot? {
        val state = activeInboundTransfers[transferId] ?: return null
        synchronized(state) {
            return InboundTransferSnapshot(
                transferId = state.transferId,
                fileName = state.fileName,
                fileSize = state.fileSize,
                totalChunks = state.totalChunks,
                destinationFile = state.destinationFile,
                receivedChunkIndices = state.receivedChunkIndices.toSet()
            )
        }
    }

    fun processChunk(
        chunkPacket: FileChunkPacket,
        configuredChunkSize: Int = DEFAULT_CHUNK_SIZE
    ): ChunkWriteResult {
        val state = activeInboundTransfers[chunkPacket.transferId] ?: return ChunkWriteResult.REJECTED

        if (chunkPacket.chunkIndex < 0 || chunkPacket.chunkIndex >= state.totalChunks) {
            return ChunkWriteResult.REJECTED
        }
        if (chunkPacket.totalChunks != state.totalChunks ||
            chunkPacket.chunkSize <= 0 ||
            chunkPacket.chunkSize != chunkPacket.payload.size
        ) {
            return ChunkWriteResult.REJECTED
        }

        synchronized(state) {
            if (state.receivedChunkIndices.contains(chunkPacket.chunkIndex)) {
                return ChunkWriteResult.DUPLICATE
            }

            return try {
                val offset = chunkPacket.chunkIndex.toLong() * configuredChunkSize
                RandomAccessFile(state.destinationFile, "rw").use { raf ->
                    raf.seek(offset)
                    raf.write(chunkPacket.payload)
                }
                state.receivedChunkIndices.add(chunkPacket.chunkIndex)
                ChunkWriteResult.WRITTEN_NEW
            } catch (e: Exception) {
                ChunkWriteResult.REJECTED
            }
        }
    }

    fun writeChunk(
        chunkPacket: FileChunkPacket,
        configuredChunkSize: Int = DEFAULT_CHUNK_SIZE
    ): Boolean {
        return processChunk(chunkPacket, configuredChunkSize) == ChunkWriteResult.WRITTEN_NEW
    }

    fun isTransferComplete(transferId: String): Boolean {
        val state = activeInboundTransfers[transferId] ?: return false
        synchronized(state) {
            return state.receivedChunkIndices.size >= state.totalChunks
        }
    }

    fun clearTransfer(transferId: String) {
        activeInboundTransfers.remove(transferId)
    }
}
