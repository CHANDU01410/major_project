package com.example.cappnan

import java.io.File
import java.io.InputStream
import java.util.concurrent.ConcurrentHashMap

object IntegrityStatus {
    const val PENDING = "PENDING"
    const val VERIFIED = "VERIFIED"
    const val MISMATCH = "MISMATCH"
}

enum class VerifyAckHandleResult {
    COMPLETED_VERIFIED,
    RECORDED_WAITING_FOR_CHUNKS,
    INTEGRITY_FAILED,
    DUPLICATE_VERIFY_ACK,
    IGNORED_ALREADY_TERMINAL,
    UNKNOWN_TRANSFER
}

enum class ReceiverHashAction {
    DEFERRED_NO_TRANSFER,
    STORED_WAITING_FOR_CHUNKS,
    VERIFIED_MATCH,
    VERIFIED_MISMATCH,
    IGNORED_INVALID
}

data class ReceiverVerificationOutcome(
    val action: ReceiverHashAction,
    val verifyAckToSend: FileVerifyAckPacket? = null
)

private class SenderIntegrityState(
    val targetId: Int,
    var expectedSha256Hex: String? = null,
    var allChunksAcked: Boolean = false,
    var verifyAckStatus: Byte? = null,
    var terminalStatus: String? = null
)

private class ReceiverIntegrityState(
    val transferId: String,
    var senderId: Int,
    var expectedSha256Hex: String? = null,
    var verificationResult: String = IntegrityStatus.PENDING,
    var verificationCompleted: Boolean = false
)

/**
 * Coordinates Phase 6 end-to-end SHA-256 integrity verification on both sender and receiver.
 * Keeps hashing, verification gating, out-of-order packet handling, and Room updates modular and testable.
 */
class FileIntegrityManager(
    private val fileTransferManager: FileTransferManager,
    private val reliabilityManager: FileTransferReliabilityManager? = null,
    private val onSenderCompleted: suspend (transferId: String) -> Unit = {},
    private val onSenderIntegrityFailed: suspend (transferId: String) -> Unit = {},
    private val onReceiverVerified: suspend (transferId: String) -> Unit = {},
    private val onReceiverIntegrityFailed: suspend (transferId: String) -> Unit = {}
) {
    private val senderStates = ConcurrentHashMap<String, SenderIntegrityState>()
    private val receiverStates = ConcurrentHashMap<String, ReceiverIntegrityState>()
    private val earlyHashes = ConcurrentHashMap<String, String>()

    // -------------------------------------------------------------------------
    // SENDER WORKFLOW
    // -------------------------------------------------------------------------

    suspend fun computeAndPersistOutboundHash(
        transferId: String,
        targetId: Int,
        inputStream: InputStream
    ): ByteArray {
        val hashBytes = FileHashUtils.computeSha256Bytes(inputStream)
        val hashHex = FileHashUtils.bytesToHex(hashBytes)
        val state = senderStates.compute(transferId) { _, existing ->
            existing?.apply {
                this.expectedSha256Hex = hashHex
                this.allChunksAcked = false
                this.verifyAckStatus = null
                this.terminalStatus = null
            } ?: SenderIntegrityState(
                targetId = targetId,
                expectedSha256Hex = hashHex
            )
        }!!
        synchronized(state) {
            state.expectedSha256Hex = hashHex
        }
        fileTransferManager.saveExpectedHash(transferId, hashHex)
        return hashBytes
    }

    fun restoreSenderState(entity: FileTransferEntity) {
        val existingVerifyStatus = when {
            entity.status == "INTEGRITY_FAILED" || entity.integrityStatus == IntegrityStatus.MISMATCH ->
                FileVerifyAckPacket.VERIFY_MISMATCH
            entity.integrityStatus == IntegrityStatus.VERIFIED ->
                FileVerifyAckPacket.VERIFY_SUCCESS
            else -> null
        }
        val existingTerminal = when {
            entity.status == "INTEGRITY_FAILED" || entity.integrityStatus == IntegrityStatus.MISMATCH -> "INTEGRITY_FAILED"
            entity.status == "COMPLETED" && entity.integrityStatus == IntegrityStatus.VERIFIED -> "COMPLETED"
            else -> null
        }
        senderStates[entity.transferId] = SenderIntegrityState(
            targetId = entity.receiverId,
            expectedSha256Hex = entity.expectedSha256,
            // Do not assume previously sent chunks were delivered until resume/ACKs confirm
            allChunksAcked = false,
            verifyAckStatus = existingVerifyStatus,
            terminalStatus = existingTerminal
        )
    }

    fun getSenderExpectedHashBytes(transferId: String): ByteArray? {
        val hex = senderStates[transferId]?.expectedSha256Hex ?: return null
        return FileHashUtils.hexToBytes(hex)
    }

    fun isSenderVerified(transferId: String): Boolean {
        val state = senderStates[transferId] ?: return false
        synchronized(state) {
            return state.verifyAckStatus == FileVerifyAckPacket.VERIFY_SUCCESS
        }
    }

    suspend fun onSenderAllChunksAcked(transferId: String) {
        val state = senderStates[transferId] ?: run {
            val entity = fileTransferManager.getTransfer(transferId) ?: return
            restoreSenderState(entity)
            senderStates[transferId] ?: return
        }

        var actionToTake = ""
        synchronized(state) {
            if (state.terminalStatus == "INTEGRITY_FAILED" || state.terminalStatus == "FAILED") {
                return
            }
            state.allChunksAcked = true
            when (state.verifyAckStatus) {
                FileVerifyAckPacket.VERIFY_SUCCESS -> {
                    if (state.terminalStatus != "COMPLETED") {
                        state.terminalStatus = "COMPLETED"
                        actionToTake = "COMPLETE"
                    }
                }
                FileVerifyAckPacket.VERIFY_MISMATCH -> {
                    state.terminalStatus = "INTEGRITY_FAILED"
                    actionToTake = "FAIL"
                }
                else -> {
                    actionToTake = "VERIFYING"
                }
            }
        }

        when (actionToTake) {
            "COMPLETE" -> {
                fileTransferManager.updateIntegrityResult(
                    transferId = transferId,
                    integrityStatus = IntegrityStatus.VERIFIED,
                    status = "COMPLETED"
                )
                onSenderCompleted(transferId)
            }
            "FAIL" -> {
                fileTransferManager.updateIntegrityResult(
                    transferId = transferId,
                    integrityStatus = IntegrityStatus.MISMATCH,
                    status = "INTEGRITY_FAILED"
                )
                onSenderIntegrityFailed(transferId)
            }
            "VERIFYING" -> {
                fileTransferManager.updateStatus(transferId, "VERIFYING")
            }
        }
    }

    suspend fun onSenderVerifyAckReceived(
        packet: FileVerifyAckPacket,
        fromPeerId: Int
    ): VerifyAckHandleResult {
        if (packet.transferId.isBlank()) return VerifyAckHandleResult.UNKNOWN_TRANSFER

        var state = senderStates[packet.transferId]
        if (state == null) {
            val dbEntity = fileTransferManager.getTransfer(packet.transferId)
                ?: return VerifyAckHandleResult.UNKNOWN_TRANSFER
            if (dbEntity.receiverId != fromPeerId) {
                return VerifyAckHandleResult.UNKNOWN_TRANSFER
            }
            restoreSenderState(dbEntity)
            state = senderStates[packet.transferId] ?: return VerifyAckHandleResult.UNKNOWN_TRANSFER
        }

        if (state.targetId != fromPeerId) {
            return VerifyAckHandleResult.UNKNOWN_TRANSFER
        }

        val outcome: VerifyAckHandleResult = synchronized(state) {
            if (state.terminalStatus == "INTEGRITY_FAILED" || state.terminalStatus == "FAILED") {
                return@synchronized VerifyAckHandleResult.IGNORED_ALREADY_TERMINAL
            }
            if (state.terminalStatus == "COMPLETED") {
                return@synchronized VerifyAckHandleResult.DUPLICATE_VERIFY_ACK
            }

            if (packet.status == FileVerifyAckPacket.VERIFY_MISMATCH) {
                state.verifyAckStatus = FileVerifyAckPacket.VERIFY_MISMATCH
                state.terminalStatus = "INTEGRITY_FAILED"
                VerifyAckHandleResult.INTEGRITY_FAILED
            } else {
                if (state.verifyAckStatus == FileVerifyAckPacket.VERIFY_SUCCESS && !state.allChunksAcked) {
                    return@synchronized VerifyAckHandleResult.RECORDED_WAITING_FOR_CHUNKS
                }
                state.verifyAckStatus = FileVerifyAckPacket.VERIFY_SUCCESS
                if (state.allChunksAcked) {
                    state.terminalStatus = "COMPLETED"
                    VerifyAckHandleResult.COMPLETED_VERIFIED
                } else {
                    VerifyAckHandleResult.RECORDED_WAITING_FOR_CHUNKS
                }
            }
        }

        when (outcome) {
            VerifyAckHandleResult.INTEGRITY_FAILED -> {
                reliabilityManager?.cancelTransfer(packet.transferId)
                fileTransferManager.updateIntegrityResult(
                    transferId = packet.transferId,
                    integrityStatus = IntegrityStatus.MISMATCH,
                    status = "INTEGRITY_FAILED"
                )
                onSenderIntegrityFailed(packet.transferId)
            }
            VerifyAckHandleResult.COMPLETED_VERIFIED -> {
                fileTransferManager.updateIntegrityResult(
                    transferId = packet.transferId,
                    integrityStatus = IntegrityStatus.VERIFIED,
                    status = "COMPLETED"
                )
                onSenderCompleted(packet.transferId)
            }
            VerifyAckHandleResult.RECORDED_WAITING_FOR_CHUNKS -> {
                // Record verified integrity flag without marking COMPLETED until final chunk ACK arrives
                val existing = fileTransferManager.getTransfer(packet.transferId)
                if (existing != null && existing.status != "COMPLETED" && existing.status != "INTEGRITY_FAILED") {
                    fileTransferManager.updateIntegrityResult(
                        transferId = packet.transferId,
                        integrityStatus = IntegrityStatus.VERIFIED,
                        status = existing.status
                    )
                }
            }
            VerifyAckHandleResult.DUPLICATE_VERIFY_ACK,
            VerifyAckHandleResult.IGNORED_ALREADY_TERMINAL,
            VerifyAckHandleResult.UNKNOWN_TRANSFER -> Unit
        }

        return outcome
    }

    // -------------------------------------------------------------------------
    // RECEIVER WORKFLOW
    // -------------------------------------------------------------------------

    suspend fun onReceiverMetaRegistered(transferId: String, senderId: Int) {
        val earlyHash = earlyHashes.remove(transferId)
        val state = receiverStates.computeIfAbsent(transferId) {
            ReceiverIntegrityState(transferId = transferId, senderId = senderId)
        }
        var hashToPersist: String? = null
        synchronized(state) {
            state.senderId = senderId
            if (earlyHash != null && state.expectedSha256Hex == null) {
                state.expectedSha256Hex = earlyHash
                hashToPersist = earlyHash
            }
        }
        val resolvedHash = hashToPersist
        if (resolvedHash != null) {
            fileTransferManager.saveExpectedHash(transferId, resolvedHash)
        }
    }

    fun restoreReceiverState(entity: FileTransferEntity) {
        val earlyHash = earlyHashes.remove(entity.transferId)
        val resolvedHash = entity.expectedSha256 ?: earlyHash
        val resolvedIntegrity = when (entity.integrityStatus) {
            IntegrityStatus.VERIFIED, IntegrityStatus.MISMATCH -> entity.integrityStatus
            else -> IntegrityStatus.PENDING
        }
        val completed = resolvedIntegrity == IntegrityStatus.VERIFIED || resolvedIntegrity == IntegrityStatus.MISMATCH
        receiverStates[entity.transferId] = ReceiverIntegrityState(
            transferId = entity.transferId,
            senderId = entity.senderId,
            expectedSha256Hex = resolvedHash,
            verificationResult = resolvedIntegrity,
            verificationCompleted = completed
        )
    }

    suspend fun onReceiverHashReceived(
        packet: FileHashPacket,
        senderId: Int,
        receiverId: Int
    ): ReceiverVerificationOutcome {
        if (packet.transferId.isBlank() || packet.sha256Hash.size != FileHashUtils.SHA256_BYTE_LENGTH) {
            return ReceiverVerificationOutcome(ReceiverHashAction.IGNORED_INVALID)
        }

        val hashHex = FileHashUtils.bytesToHex(packet.sha256Hash)
        var state = receiverStates[packet.transferId]

        if (state == null) {
            val dbEntity = fileTransferManager.getTransfer(packet.transferId)
            if (dbEntity != null) {
                if (dbEntity.receiverId != receiverId || dbEntity.senderId != senderId) {
                    return ReceiverVerificationOutcome(ReceiverHashAction.IGNORED_INVALID)
                }
                restoreReceiverState(dbEntity)
                state = receiverStates[packet.transferId]
            } else {
                val snapshot = FileReceiverStore.getTransferSnapshot(packet.transferId)
                if (snapshot != null) {
                    state = receiverStates.computeIfAbsent(packet.transferId) {
                        ReceiverIntegrityState(transferId = packet.transferId, senderId = senderId)
                    }
                }
            }
        }

        if (state == null) {
            // Transfer is unknown or FILE_META has not arrived yet; hold hash in memory without touching DB
            earlyHashes[packet.transferId] = hashHex
            return ReceiverVerificationOutcome(ReceiverHashAction.DEFERRED_NO_TRANSFER)
        }

        if (state.senderId != senderId) {
            return ReceiverVerificationOutcome(ReceiverHashAction.IGNORED_INVALID)
        }

        var alreadyCompletedStatus: String? = null
        synchronized(state) {
            if (state.verificationCompleted) {
                alreadyCompletedStatus = state.verificationResult
            } else {
                state.expectedSha256Hex = hashHex
            }
        }

        if (alreadyCompletedStatus != null) {
            val ackStatus = if (alreadyCompletedStatus == IntegrityStatus.VERIFIED) {
                FileVerifyAckPacket.VERIFY_SUCCESS
            } else {
                FileVerifyAckPacket.VERIFY_MISMATCH
            }
            val action = if (alreadyCompletedStatus == IntegrityStatus.VERIFIED) {
                ReceiverHashAction.VERIFIED_MATCH
            } else {
                ReceiverHashAction.VERIFIED_MISMATCH
            }
            return ReceiverVerificationOutcome(
                action = action,
                verifyAckToSend = FileVerifyAckPacket(packet.transferId, ackStatus)
            )
        }

        fileTransferManager.saveExpectedHash(packet.transferId, hashHex)

        if (FileReceiverStore.isTransferComplete(packet.transferId)) {
            return verifyInboundFileIfReady(packet.transferId)
        }

        return ReceiverVerificationOutcome(ReceiverHashAction.STORED_WAITING_FOR_CHUNKS)
    }

    suspend fun verifyInboundFileIfReady(transferId: String): ReceiverVerificationOutcome {
        var state = receiverStates[transferId]
        if (state == null) {
            val dbEntity = fileTransferManager.getTransfer(transferId)
                ?: return ReceiverVerificationOutcome(ReceiverHashAction.DEFERRED_NO_TRANSFER)
            restoreReceiverState(dbEntity)
            state = receiverStates[transferId] ?: return ReceiverVerificationOutcome(ReceiverHashAction.DEFERRED_NO_TRANSFER)
        }

        if (!FileReceiverStore.isTransferComplete(transferId)) {
            return ReceiverVerificationOutcome(ReceiverHashAction.STORED_WAITING_FOR_CHUNKS)
        }

        var expectedHex: String? = null
        var alreadyResult: String? = null
        synchronized(state) {
            if (state.verificationCompleted) {
                alreadyResult = state.verificationResult
            } else {
                expectedHex = state.expectedSha256Hex
            }
        }

        if (alreadyResult != null) {
            val ackStatus = if (alreadyResult == IntegrityStatus.VERIFIED) {
                FileVerifyAckPacket.VERIFY_SUCCESS
            } else {
                FileVerifyAckPacket.VERIFY_MISMATCH
            }
            val action = if (alreadyResult == IntegrityStatus.VERIFIED) {
                ReceiverHashAction.VERIFIED_MATCH
            } else {
                ReceiverHashAction.VERIFIED_MISMATCH
            }
            return ReceiverVerificationOutcome(
                action = action,
                verifyAckToSend = FileVerifyAckPacket(transferId, ackStatus)
            )
        }

        val resolvedExpectedHex = expectedHex ?: fileTransferManager.getTransfer(transferId)?.expectedSha256
        if (resolvedExpectedHex == null) {
            // All chunks written, but expected SHA-256 has not arrived yet
            fileTransferManager.updateStatus(transferId, "VERIFYING")
            return ReceiverVerificationOutcome(ReceiverHashAction.STORED_WAITING_FOR_CHUNKS)
        }

        val snapshot = FileReceiverStore.getTransferSnapshot(transferId)
        val destFile: File? = snapshot?.destinationFile ?: fileTransferManager.getTransfer(transferId)?.localFilePath?.let { File(it) }
        if (destFile == null || !destFile.exists()) {
            return markReceiverMismatch(state, transferId)
        }

        val expectedSize = snapshot?.fileSize ?: fileTransferManager.getTransfer(transferId)?.fileSize ?: -1L
        if (expectedSize >= 0L && destFile.length() != expectedSize) {
            return markReceiverMismatch(state, transferId)
        }

        val actualHashBytes = try {
            FileHashUtils.computeSha256Bytes(destFile)
        } catch (_: Exception) {
            return markReceiverMismatch(state, transferId)
        }

        val expectedHashBytes = FileHashUtils.hexToBytes(resolvedExpectedHex)
            ?: return markReceiverMismatch(state, transferId)

        val isMatch = FileHashUtils.constantTimeEquals(actualHashBytes, expectedHashBytes)
        return if (isMatch) {
            synchronized(state) {
                state.expectedSha256Hex = resolvedExpectedHex
                state.verificationResult = IntegrityStatus.VERIFIED
                state.verificationCompleted = true
            }
            fileTransferManager.updateIntegrityResult(
                transferId = transferId,
                integrityStatus = IntegrityStatus.VERIFIED,
                status = "COMPLETED"
            )
            onReceiverVerified(transferId)
            ReceiverVerificationOutcome(
                action = ReceiverHashAction.VERIFIED_MATCH,
                verifyAckToSend = FileVerifyAckPacket(transferId, FileVerifyAckPacket.VERIFY_SUCCESS)
            )
        } else {
            markReceiverMismatch(state, transferId)
        }
    }

    private suspend fun markReceiverMismatch(
        state: ReceiverIntegrityState,
        transferId: String
    ): ReceiverVerificationOutcome {
        synchronized(state) {
            state.verificationResult = IntegrityStatus.MISMATCH
            state.verificationCompleted = true
        }
        fileTransferManager.updateIntegrityResult(
            transferId = transferId,
            integrityStatus = IntegrityStatus.MISMATCH,
            status = "INTEGRITY_FAILED"
        )
        onReceiverIntegrityFailed(transferId)
        return ReceiverVerificationOutcome(
            action = ReceiverHashAction.VERIFIED_MISMATCH,
            verifyAckToSend = FileVerifyAckPacket(transferId, FileVerifyAckPacket.VERIFY_MISMATCH)
        )
    }

    fun clearEarlyHash(transferId: String) {
        earlyHashes.remove(transferId)
    }
}
