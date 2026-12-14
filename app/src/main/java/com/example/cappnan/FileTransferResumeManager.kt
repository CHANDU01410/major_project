package com.example.cappnan

import java.io.File
import java.io.InputStream
import java.util.concurrent.ConcurrentHashMap

data class SourceFileValidationResult(
    val isAccessible: Boolean,
    val actualFileSize: Long = -1L,
    val reason: String? = null
)

interface SourceFileAccess {
    fun validateSourceFile(entity: FileTransferEntity): SourceFileValidationResult
    fun openSourceInputStream(entity: FileTransferEntity): InputStream?
}

enum class OutboundResumePhase {
    AWAITING_ROUTE,
    RESUME_REQUESTED,
    RESUMING_ACTIVE,
    COMPLETED,
    FAILED,
    NEEDS_INTERVENTION
}

data class PendingOutboundResume(
    val entity: FileTransferEntity,
    var phase: OutboundResumePhase = OutboundResumePhase.AWAITING_ROUTE,
    var lastRequestSentAtMs: Long = 0L
)

enum class ResumeExecutionResult {
    RESUMED_MISSING_CHUNKS,
    RESTARTED_FROM_UNKNOWN,
    COMPLETED_NO_SEND,
    NEEDS_INTERVENTION,
    SEND_FAILED,
    IGNORED_UNKNOWN,
    IGNORED_MALFORMED,
    IGNORED_DUPLICATE_OR_TERMINATED
}

data class StartupRestoreSummary(
    val restoredInboundCount: Int,
    val restorableOutboundCount: Int,
    val needsInterventionOutboundCount: Int
)

/**
 * Coordinates Phase 5 resume recovery across application restarts for both sender and receiver.
 * Keeps resume protocol logic, source file validation, and missing-chunk calculation outside MainActivity.
 */
class FileTransferResumeManager(
    private val fileTransferManager: FileTransferManager,
    private val reliabilityManager: FileTransferReliabilityManager,
    private val sourceFileAccess: SourceFileAccess,
    private val sendMetaPacket: suspend (targetId: Int, metaPacket: FileMetaPacket) -> Boolean,
    private val sendChunkPacket: suspend (targetId: Int, chunkPacket: FileChunkPacket) -> Boolean,
    private val sendResumeRequestPacket: suspend (targetId: Int, requestPacket: FileResumeRequestPacket) -> Boolean,
    private val chunkSize: Int = FileChunker.DEFAULT_CHUNK_SIZE,
    private val resumeRequestCooldownMs: Long = FILE_ACK_TIMEOUT_MS,
    private val integrityManager: FileIntegrityManager? = null,
    private val sendHashPacket: suspend (targetId: Int, hashPacket: FileHashPacket) -> Boolean = { _, _ -> true },
    private val sendVerifyAckPacket: suspend (targetId: Int, verifyAckPacket: FileVerifyAckPacket) -> Boolean = { _, _ -> true }
) {
    private val outboundResumes = ConcurrentHashMap<String, PendingOutboundResume>()

    suspend fun restoreOnStartup(myNodeId: Int, defaultInboundDir: File): StartupRestoreSummary {
        var restoredInbound = 0
        var restorableOutbound = 0
        var needsIntervention = 0

        // 1. Restore incomplete inbound transfers on receiver
        val inboundTransfers = fileTransferManager.getIncompleteInboundTransfers(myNodeId)
        for (entity in inboundTransfers) {
            val destFile = if (!entity.localFilePath.isNullOrBlank()) {
                File(entity.localFilePath)
            } else {
                File(defaultInboundDir, "${entity.transferId}_${entity.fileName}")
            }
            val persistedIndices = ChunkBitsetCodec.decodeFromHex(
                hex = entity.completedChunkIndices,
                totalChunks = entity.totalChunks
            )
            val restoredState = FileReceiverStore.restoreInboundTransfer(
                transferId = entity.transferId,
                fileName = entity.fileName,
                fileSize = entity.fileSize,
                totalChunks = entity.totalChunks,
                destinationFile = destFile,
                persistedChunkIndices = persistedIndices,
                configuredChunkSize = chunkSize
            )
            val verifiedIndices = FileReceiverStore.getReceivedChunkIndicesSnapshot(entity.transferId)
            val isComplete = entity.totalChunks <= 0 || verifiedIndices.size >= entity.totalChunks
            if (integrityManager != null) {
                integrityManager.restoreReceiverState(entity)
                val nextStatus = when {
                    entity.integrityStatus == IntegrityStatus.MISMATCH -> "INTEGRITY_FAILED"
                    isComplete && entity.integrityStatus == IntegrityStatus.VERIFIED -> "COMPLETED"
                    isComplete -> "VERIFYING"
                    else -> "RECEIVING"
                }
                fileTransferManager.updateChunkProgress(
                    transferId = entity.transferId,
                    completedIndices = verifiedIndices,
                    status = nextStatus,
                    allowAutoComplete = false
                )
                if (isComplete && entity.integrityStatus == IntegrityStatus.PENDING) {
                    integrityManager.verifyInboundFileIfReady(entity.transferId)
                }
            } else {
                fileTransferManager.updateChunkProgress(
                    transferId = entity.transferId,
                    completedIndices = verifiedIndices,
                    status = if (isComplete) "COMPLETED" else "RECEIVING"
                )
            }
            if (restoredState.totalChunks >= 0) {
                restoredInbound++
            }
        }

        // 2. Restore incomplete outbound transfers on sender (verifying source file availability)
        val outboundTransfers = fileTransferManager.getIncompleteOutboundTransfers(myNodeId)
        for (entity in outboundTransfers) {
            if (entity.integrityStatus == IntegrityStatus.MISMATCH || entity.status == "INTEGRITY_FAILED") {
                continue
            }
            val expectedTotalChunks = FileMetadataUtils.calculateTotalChunks(entity.fileSize, chunkSize)
            val metadataValid = entity.fileSize >= 0 && entity.totalChunks == expectedTotalChunks
            val validation = if (metadataValid) {
                sourceFileAccess.validateSourceFile(entity)
            } else {
                SourceFileValidationResult(isAccessible = false, reason = "Inconsistent persisted metadata")
            }

            if (!validation.isAccessible) {
                fileTransferManager.updateStatus(entity.transferId, "NEEDS_INTERVENTION")
                outboundResumes[entity.transferId] = PendingOutboundResume(
                    entity = entity.copy(status = "NEEDS_INTERVENTION"),
                    phase = OutboundResumePhase.NEEDS_INTERVENTION
                )
                needsIntervention++
            } else {
                var preparedEntity = entity
                if (integrityManager != null) {
                    val currentHashHex = try {
                        sourceFileAccess.openSourceInputStream(entity)?.use { stream ->
                            FileHashUtils.computeSha256Hex(stream)
                        }
                    } catch (_: Exception) {
                        null
                    }
                    val hashConsistent = currentHashHex != null &&
                        (entity.expectedSha256 == null ||
                            FileHashUtils.constantTimeHexEquals(entity.expectedSha256, currentHashHex))
                    if (!hashConsistent) {
                        fileTransferManager.updateStatus(entity.transferId, "NEEDS_INTERVENTION")
                        outboundResumes[entity.transferId] = PendingOutboundResume(
                            entity = entity.copy(status = "NEEDS_INTERVENTION"),
                            phase = OutboundResumePhase.NEEDS_INTERVENTION
                        )
                        needsIntervention++
                        continue
                    }
                    if (entity.expectedSha256 == null) {
                        fileTransferManager.saveExpectedHash(entity.transferId, currentHashHex)
                        preparedEntity = entity.copy(expectedSha256 = currentHashHex)
                    }
                    integrityManager.restoreSenderState(preparedEntity)
                }

                outboundResumes.putIfAbsent(
                    entity.transferId,
                    PendingOutboundResume(
                        entity = preparedEntity,
                        phase = OutboundResumePhase.AWAITING_ROUTE
                    )
                )
                restorableOutbound++
            }
        }

        return StartupRestoreSummary(
            restoredInboundCount = restoredInbound,
            restorableOutboundCount = restorableOutbound,
            needsInterventionOutboundCount = needsIntervention
        )
    }

    fun getTargetIdsNeedingRoute(nowMs: Long = System.currentTimeMillis()): Set<Int> {
        val targets = mutableSetOf<Int>()
        for (pending in outboundResumes.values) {
            synchronized(pending) {
                val shouldRequestRoute = pending.phase == OutboundResumePhase.AWAITING_ROUTE ||
                    (pending.phase == OutboundResumePhase.RESUME_REQUESTED &&
                        (nowMs - pending.lastRequestSentAtMs) >= resumeRequestCooldownMs)
                if (shouldRequestRoute) {
                    targets.add(pending.entity.receiverId)
                }
            }
        }
        return targets
    }

    fun getOutboundResumePhase(transferId: String): OutboundResumePhase? {
        return outboundResumes[transferId]?.let { pending ->
            synchronized(pending) { pending.phase }
        }
    }

    suspend fun triggerResumeForPeer(targetId: Int, nowMs: Long = System.currentTimeMillis()): Int {
        var requestsSent = 0
        for (pending in outboundResumes.values) {
            if (pending.entity.receiverId != targetId) continue

            val requestToSend: FileResumeRequestPacket? = synchronized(pending) {
                when (pending.phase) {
                    OutboundResumePhase.RESUMING_ACTIVE,
                    OutboundResumePhase.COMPLETED,
                    OutboundResumePhase.FAILED,
                    OutboundResumePhase.NEEDS_INTERVENTION -> null
                    OutboundResumePhase.RESUME_REQUESTED -> {
                        if ((nowMs - pending.lastRequestSentAtMs) < resumeRequestCooldownMs) {
                            null
                        } else {
                            pending.lastRequestSentAtMs = nowMs
                            FileResumeRequestPacket(
                                transferId = pending.entity.transferId,
                                totalChunks = pending.entity.totalChunks,
                                fileSize = pending.entity.fileSize
                            )
                        }
                    }
                    OutboundResumePhase.AWAITING_ROUTE -> {
                        pending.phase = OutboundResumePhase.RESUME_REQUESTED
                        pending.lastRequestSentAtMs = nowMs
                        FileResumeRequestPacket(
                            transferId = pending.entity.transferId,
                            totalChunks = pending.entity.totalChunks,
                            fileSize = pending.entity.fileSize
                        )
                    }
                }
            }

            if (requestToSend != null) {
                val sent = try {
                    sendResumeRequestPacket(targetId, requestToSend)
                } catch (_: Exception) {
                    false
                }
                if (sent) {
                    requestsSent++
                } else {
                    synchronized(pending) {
                        if (pending.phase == OutboundResumePhase.RESUME_REQUESTED) {
                            pending.phase = OutboundResumePhase.AWAITING_ROUTE
                        }
                    }
                }
            }
        }
        return requestsSent
    }

    suspend fun handleIncomingResumeRequest(
        request: FileResumeRequestPacket,
        senderId: Int,
        receiverId: Int,
        defaultInboundDir: File
    ): FileResumeResponsePacket? {
        var snapshot = FileReceiverStore.getTransferSnapshot(request.transferId)

        if (snapshot == null) {
            val dbEntity = fileTransferManager.getTransfer(request.transferId)
            if (dbEntity != null && dbEntity.receiverId == receiverId && dbEntity.senderId == senderId) {
                if (dbEntity.totalChunks != request.totalChunks || dbEntity.fileSize != request.fileSize) {
                    return null
                }
                val destFile = if (!dbEntity.localFilePath.isNullOrBlank()) {
                    File(dbEntity.localFilePath)
                } else {
                    File(defaultInboundDir, "${dbEntity.transferId}_${dbEntity.fileName}")
                }
                val persistedIndices = ChunkBitsetCodec.decodeFromHex(
                    hex = dbEntity.completedChunkIndices,
                    totalChunks = dbEntity.totalChunks
                )
                FileReceiverStore.restoreInboundTransfer(
                    transferId = dbEntity.transferId,
                    fileName = dbEntity.fileName,
                    fileSize = dbEntity.fileSize,
                    totalChunks = dbEntity.totalChunks,
                    destinationFile = destFile,
                    persistedChunkIndices = persistedIndices,
                    configuredChunkSize = chunkSize
                )
                snapshot = FileReceiverStore.getTransferSnapshot(request.transferId)
            }
        }

        if (snapshot == null) {
            return FileResumeResponsePacket(
                transferId = request.transferId,
                status = FileResumeResponsePacket.RESUME_STATUS_UNKNOWN,
                totalChunks = request.totalChunks,
                receivedChunkIndices = emptySet()
            )
        }

        if (snapshot.totalChunks != request.totalChunks || snapshot.fileSize != request.fileSize) {
            return null
        }

        return if (snapshot.totalChunks <= 0 || snapshot.receivedChunkIndices.size >= snapshot.totalChunks) {
            if (integrityManager != null) {
                val outcome = integrityManager.verifyInboundFileIfReady(request.transferId)
                val verifyAck = outcome.verifyAckToSend
                if (verifyAck != null) {
                    try {
                        sendVerifyAckPacket(senderId, verifyAck)
                    } catch (_: Exception) {
                    }
                }
            }
            FileResumeResponsePacket(
                transferId = request.transferId,
                status = FileResumeResponsePacket.RESUME_STATUS_ALREADY_COMPLETE,
                totalChunks = snapshot.totalChunks,
                receivedChunkIndices = emptySet()
            )
        } else {
            FileResumeResponsePacket(
                transferId = request.transferId,
                status = FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE,
                totalChunks = snapshot.totalChunks,
                receivedChunkIndices = snapshot.receivedChunkIndices
            )
        }
    }

    suspend fun handleIncomingResumeResponse(
        response: FileResumeResponsePacket,
        fromPeerId: Int
    ): ResumeExecutionResult {
        val pending = outboundResumes[response.transferId]
            ?: return ResumeExecutionResult.IGNORED_UNKNOWN

        if (pending.entity.receiverId != fromPeerId) {
            return ResumeExecutionResult.IGNORED_UNKNOWN
        }

        var markNeedsIntervention = false
        val proceedStatus: Byte = synchronized(pending) {
            when (pending.phase) {
                OutboundResumePhase.RESUMING_ACTIVE,
                OutboundResumePhase.COMPLETED,
                OutboundResumePhase.FAILED,
                OutboundResumePhase.NEEDS_INTERVENTION -> {
                    return ResumeExecutionResult.IGNORED_DUPLICATE_OR_TERMINATED
                }
                OutboundResumePhase.AWAITING_ROUTE,
                OutboundResumePhase.RESUME_REQUESTED -> {
                    if (response.totalChunks != pending.entity.totalChunks) {
                        return ResumeExecutionResult.IGNORED_MALFORMED
                    }
                    if (response.status != FileResumeResponsePacket.RESUME_STATUS_ALREADY_COMPLETE) {
                        val validation = sourceFileAccess.validateSourceFile(pending.entity)
                        if (!validation.isAccessible) {
                            pending.phase = OutboundResumePhase.NEEDS_INTERVENTION
                            markNeedsIntervention = true
                        } else {
                            pending.phase = OutboundResumePhase.RESUMING_ACTIVE
                        }
                    } else {
                        pending.phase = OutboundResumePhase.RESUMING_ACTIVE
                    }
                    response.status
                }
            }
        }

        if (markNeedsIntervention) {
            fileTransferManager.updateStatus(pending.entity.transferId, "NEEDS_INTERVENTION")
            return ResumeExecutionResult.NEEDS_INTERVENTION
        }

        val transferId = pending.entity.transferId
        val totalChunks = pending.entity.totalChunks

        return when (proceedStatus) {
            FileResumeResponsePacket.RESUME_STATUS_ALREADY_COMPLETE -> {
                val allIndices = (0 until totalChunks).toSet()
                reliabilityManager.startResumedTransfer(
                    transferId = transferId,
                    targetId = fromPeerId,
                    totalChunks = totalChunks,
                    alreadyAckedChunks = allIndices
                )
                if (integrityManager != null) {
                    fileTransferManager.updateChunkProgress(
                        transferId = transferId,
                        completedIndices = allIndices,
                        status = "VERIFYING",
                        allowAutoComplete = false
                    )
                    if (!integrityManager.isSenderVerified(transferId)) {
                        integrityManager.getSenderExpectedHashBytes(transferId)?.let { hashBytes ->
                            try {
                                sendHashPacket(fromPeerId, FileHashPacket(transferId, hashBytes))
                            } catch (_: Exception) {
                            }
                        }
                    }
                    integrityManager.onSenderAllChunksAcked(transferId)
                    if (integrityManager.isSenderVerified(transferId)) {
                        synchronized(pending) {
                            pending.phase = OutboundResumePhase.COMPLETED
                        }
                    }
                } else {
                    fileTransferManager.updateChunkProgress(transferId, allIndices, "COMPLETED")
                    synchronized(pending) {
                        pending.phase = OutboundResumePhase.COMPLETED
                    }
                }
                ResumeExecutionResult.COMPLETED_NO_SEND
            }

            FileResumeResponsePacket.RESUME_STATUS_UNKNOWN -> {
                val metaPacket = FileMetaPacket(
                    transferId = transferId,
                    fileName = pending.entity.fileName,
                    fileSize = pending.entity.fileSize,
                    totalChunks = totalChunks,
                    mimeType = pending.entity.mimeType ?: "*/*"
                )
                val metaSent = try {
                    sendMetaPacket(fromPeerId, metaPacket)
                } catch (_: Exception) {
                    false
                }
                if (!metaSent) {
                    synchronized(pending) {
                        pending.phase = OutboundResumePhase.AWAITING_ROUTE
                    }
                    return ResumeExecutionResult.SEND_FAILED
                }

                if (integrityManager != null) {
                    integrityManager.getSenderExpectedHashBytes(transferId)?.let { hashBytes ->
                        try {
                            sendHashPacket(fromPeerId, FileHashPacket(transferId, hashBytes))
                        } catch (_: Exception) {
                        }
                    }
                }

                reliabilityManager.startTransfer(transferId, fromPeerId, totalChunks)
                fileTransferManager.updateChunkProgress(
                    transferId = transferId,
                    completedIndices = emptySet(),
                    status = "SENDING",
                    allowAutoComplete = (integrityManager == null)
                )

                val allIndices = (0 until totalChunks).toSet()
                val sentOk = sendSelectedChunks(pending, fromPeerId, allIndices)
                if (!sentOk) {
                    ResumeExecutionResult.NEEDS_INTERVENTION
                } else {
                    ResumeExecutionResult.RESTARTED_FROM_UNKNOWN
                }
            }

            FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE -> {
                val alreadyReceived = response.receivedChunkIndices
                    .filter { it in 0 until totalChunks }
                    .toSet()
                val missingIndices = (0 until totalChunks)
                    .filter { it !in alreadyReceived }
                    .toSet()

                if (integrityManager != null) {
                    integrityManager.getSenderExpectedHashBytes(transferId)?.let { hashBytes ->
                        try {
                            sendHashPacket(fromPeerId, FileHashPacket(transferId, hashBytes))
                        } catch (_: Exception) {
                        }
                    }
                }

                reliabilityManager.startResumedTransfer(
                    transferId = transferId,
                    targetId = fromPeerId,
                    totalChunks = totalChunks,
                    alreadyAckedChunks = alreadyReceived
                )
                fileTransferManager.updateChunkProgress(
                    transferId = transferId,
                    completedIndices = alreadyReceived,
                    status = "SENDING",
                    allowAutoComplete = (integrityManager == null)
                )

                if (missingIndices.isEmpty()) {
                    if (integrityManager != null) {
                        integrityManager.onSenderAllChunksAcked(transferId)
                        if (integrityManager.isSenderVerified(transferId)) {
                            synchronized(pending) {
                                pending.phase = OutboundResumePhase.COMPLETED
                            }
                        }
                    } else {
                        synchronized(pending) {
                            pending.phase = OutboundResumePhase.COMPLETED
                        }
                    }
                    return ResumeExecutionResult.COMPLETED_NO_SEND
                }

                val sentOk = sendSelectedChunks(pending, fromPeerId, missingIndices)
                if (!sentOk) {
                    ResumeExecutionResult.NEEDS_INTERVENTION
                } else {
                    ResumeExecutionResult.RESUMED_MISSING_CHUNKS
                }
            }

            else -> {
                synchronized(pending) {
                    pending.phase = OutboundResumePhase.AWAITING_ROUTE
                }
                ResumeExecutionResult.IGNORED_MALFORMED
            }
        }
    }

    fun onOutboundTransferTerminal(transferId: String, completed: Boolean) {
        val pending = outboundResumes[transferId] ?: return
        synchronized(pending) {
            pending.phase = if (completed) {
                OutboundResumePhase.COMPLETED
            } else {
                OutboundResumePhase.FAILED
            }
        }
    }

    private suspend fun sendSelectedChunks(
        pending: PendingOutboundResume,
        targetId: Int,
        indicesToSend: Set<Int>
    ): Boolean {
        val entity = pending.entity
        if (indicesToSend.isEmpty()) return true

        val inputStream = sourceFileAccess.openSourceInputStream(entity)
        if (inputStream == null) {
            markSourceUnavailable(pending)
            return false
        }

        val sentIndices = mutableSetOf<Int>()
        return try {
            inputStream.use { stream ->
                val chunks = FileChunker.readChunks(
                    inputStream = stream,
                    transferId = entity.transferId,
                    fileSize = entity.fileSize,
                    chunkSize = chunkSize
                )
                for (chunk in chunks) {
                    if (chunk.chunkIndex in indicesToSend) {
                        val packet = FileChunkPacket(
                            transferId = entity.transferId,
                            chunkIndex = chunk.chunkIndex,
                            totalChunks = chunk.totalChunks,
                            chunkSize = chunk.chunkSize,
                            payload = chunk.payload
                        )
                        reliabilityManager.trackSentChunk(entity.transferId, packet)
                        sendChunkPacket(targetId, packet)
                        sentIndices.add(chunk.chunkIndex)
                    }
                }
            }
            if (sentIndices != indicesToSend) {
                markSourceUnavailable(pending)
                false
            } else {
                true
            }
        } catch (_: Exception) {
            markSourceUnavailable(pending)
            false
        }
    }

    private suspend fun markSourceUnavailable(pending: PendingOutboundResume) {
        synchronized(pending) {
            pending.phase = OutboundResumePhase.NEEDS_INTERVENTION
        }
        reliabilityManager.failTransfer(pending.entity.transferId)
        fileTransferManager.updateStatus(pending.entity.transferId, "NEEDS_INTERVENTION")
    }
}
