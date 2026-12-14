package com.example.cappnan

import kotlinx.coroutines.flow.Flow
import java.util.UUID

class FileTransferManager(private val fileTransferDao: FileTransferDao) {

    suspend fun createOutboundTransfer(
        fileName: String,
        fileSize: Long,
        senderId: Int,
        receiverId: Int,
        totalChunks: Int,
        localFilePath: String? = null,
        mimeType: String? = null,
        transferId: String = UUID.randomUUID().toString()
    ): FileTransferEntity {
        val now = System.currentTimeMillis()
        val transfer = FileTransferEntity(
            transferId = transferId,
            fileName = fileName,
            fileSize = fileSize,
            senderId = senderId,
            receiverId = receiverId,
            totalChunks = totalChunks,
            transferredChunks = 0,
            status = "PENDING",
            localFilePath = localFilePath,
            timestamp = now,
            mimeType = mimeType,
            completedChunkIndices = "",
            lastUpdated = now
        )
        fileTransferDao.insertTransfer(transfer)
        return transfer
    }

    suspend fun createInboundTransfer(
        transferId: String,
        fileName: String,
        fileSize: Long,
        senderId: Int,
        receiverId: Int,
        totalChunks: Int,
        localFilePath: String? = null,
        mimeType: String? = null
    ): FileTransferEntity {
        val existing = fileTransferDao.getTransferById(transferId)
        if (existing != null) {
            return existing
        }
        val now = System.currentTimeMillis()
        val transfer = FileTransferEntity(
            transferId = transferId,
            fileName = fileName,
            fileSize = fileSize,
            senderId = senderId,
            receiverId = receiverId,
            totalChunks = totalChunks,
            transferredChunks = 0,
            status = "PENDING",
            localFilePath = localFilePath,
            timestamp = now,
            mimeType = mimeType,
            completedChunkIndices = "",
            lastUpdated = now
        )
        fileTransferDao.insertTransfer(transfer)
        return transfer
    }

    suspend fun updateProgress(
        transferId: String,
        transferredChunks: Int,
        status: String = "IN_PROGRESS",
        allowAutoComplete: Boolean = true
    ) {
        val existing = fileTransferDao.getTransferById(transferId) ?: return
        if (existing.status == "INTEGRITY_FAILED" || existing.integrityStatus == "MISMATCH") return
        val nextStatus = if (allowAutoComplete && transferredChunks >= existing.totalChunks) {
            "COMPLETED"
        } else {
            status
        }
        val updated = existing.copy(
            transferredChunks = transferredChunks,
            status = nextStatus,
            lastUpdated = System.currentTimeMillis()
        )
        fileTransferDao.updateTransfer(updated)
    }

    suspend fun updateChunkProgress(
        transferId: String,
        completedIndices: Set<Int>,
        status: String = "IN_PROGRESS",
        allowAutoComplete: Boolean = true
    ) {
        val existing = fileTransferDao.getTransferById(transferId) ?: return
        if (existing.status == "INTEGRITY_FAILED" || existing.integrityStatus == "MISMATCH") return
        val validIndices = completedIndices.filter { it in 0 until existing.totalChunks }.toSet()
        val encoded = ChunkBitsetCodec.encodeToHex(validIndices, existing.totalChunks)
        val count = validIndices.size
        val nextStatus = if (allowAutoComplete && count >= existing.totalChunks) {
            "COMPLETED"
        } else {
            status
        }
        val updated = existing.copy(
            transferredChunks = count,
            completedChunkIndices = encoded,
            status = nextStatus,
            lastUpdated = System.currentTimeMillis()
        )
        fileTransferDao.updateTransfer(updated)
    }

    suspend fun saveExpectedHash(transferId: String, expectedSha256: String) {
        val existing = fileTransferDao.getTransferById(transferId) ?: return
        val updated = existing.copy(
            expectedSha256 = expectedSha256,
            lastUpdated = System.currentTimeMillis()
        )
        fileTransferDao.updateTransfer(updated)
    }

    suspend fun updateIntegrityResult(
        transferId: String,
        integrityStatus: String,
        status: String
    ) {
        val existing = fileTransferDao.getTransferById(transferId) ?: return
        val updated = existing.copy(
            integrityStatus = integrityStatus,
            status = status,
            lastUpdated = System.currentTimeMillis()
        )
        fileTransferDao.updateTransfer(updated)
    }

    suspend fun updateStatus(transferId: String, status: String) {
        val existing = fileTransferDao.getTransferById(transferId) ?: return
        val updated = existing.copy(
            status = status,
            lastUpdated = System.currentTimeMillis()
        )
        fileTransferDao.updateTransfer(updated)
    }

    suspend fun getTransfer(transferId: String): FileTransferEntity? {
        return fileTransferDao.getTransferById(transferId)
    }

    fun observeTransfer(transferId: String): Flow<FileTransferEntity?> {
        return fileTransferDao.observeTransfer(transferId)
    }

    fun getAllTransfers(): Flow<List<FileTransferEntity>> {
        return fileTransferDao.getAllTransfers()
    }

    fun observeTransfersForPeer(myNodeId: Int, peerId: Int): Flow<List<FileTransferEntity>> {
        return fileTransferDao.observeTransfersForPeer(myNodeId, peerId)
    }

    suspend fun getPendingOrIncompleteTransfers(): List<FileTransferEntity> {
        return fileTransferDao.getIncompleteTransfers()
    }

    suspend fun getIncompleteOutboundTransfers(senderId: Int): List<FileTransferEntity> {
        return fileTransferDao.getIncompleteOutboundTransfers(senderId)
    }

    suspend fun getIncompleteInboundTransfers(receiverId: Int): List<FileTransferEntity> {
        return fileTransferDao.getIncompleteInboundTransfers(receiverId)
    }
}
