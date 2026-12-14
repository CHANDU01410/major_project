package com.example.cappnan

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.ConcurrentHashMap

/**
 * Conservative initial ACK timeout for multi-hop Wi-Fi Aware NAN file transfers.
 * Accounts for multi-hop forwarding (A -> B -> C and C -> B -> A), discovery window scheduling,
 * and destination disk I/O before sending TYPE_FILE_ACK.
 */
const val FILE_ACK_TIMEOUT_MS = 3000L

/**
 * Maximum number of selective per-chunk retransmissions before marking the chunk and transfer FAILED.
 */
const val MAX_FILE_CHUNK_RETRIES = 3

enum class ChunkDeliveryState {
    PENDING,
    SENT,
    ACKED,
    FAILED
}

enum class TransferReliabilityStatus {
    ACTIVE,
    COMPLETED,
    FAILED
}

enum class AckHandleResult {
    ACKED_NEW,
    DUPLICATE_ACK,
    UNKNOWN_TRANSFER,
    INVALID_CHUNK_INDEX,
    REJECTED_ACK,
    IGNORED_TERMINATED
}

data class TransferProgressUpdate(
    val transferId: String,
    val ackedChunks: Int,
    val totalChunks: Int,
    val progressPercent: Int,
    val isCompleted: Boolean,
    val ackedChunkIndicesSnapshot: Set<Int> = emptySet()
)

class OutboundChunkEntry(
    var chunkPacket: FileChunkPacket?,
    var state: ChunkDeliveryState = ChunkDeliveryState.PENDING,
    var retryCount: Int = 0,
    var attemptGeneration: Long = 0L,
    var timeoutJob: Job? = null
)

class OutboundTransferState(
    val transferId: String,
    val targetId: Int,
    val totalChunks: Int,
    val chunks: ConcurrentHashMap<Int, OutboundChunkEntry> = ConcurrentHashMap(),
    val ackedChunkIndices: MutableSet<Int> = mutableSetOf(),
    var status: TransferReliabilityStatus = TransferReliabilityStatus.ACTIVE,
    var highestReportedAckCount: Int = 0
)

/**
 * Manages per-chunk ACK tracking, configurable timeouts, selective retransmission,
 * retry limits, and ACK-based progress/completion for outbound file transfers.
 * All tracking is isolated by (transferId, chunkIndex) to support concurrent transfers.
 */
class FileTransferReliabilityManager(
    private val scope: CoroutineScope,
    private val ackTimeoutMs: Long = FILE_ACK_TIMEOUT_MS,
    private val maxRetries: Int = MAX_FILE_CHUNK_RETRIES,
    private val onRetransmitChunk: suspend (targetId: Int, chunkPacket: FileChunkPacket) -> Unit,
    private val onProgressUpdated: suspend (TransferProgressUpdate) -> Unit = {},
    private val onTransferFailed: suspend (transferId: String, failedChunkIndex: Int) -> Unit = { _, _ -> }
) {
    private val transfers = ConcurrentHashMap<String, OutboundTransferState>()
    private val progressMutex = Mutex()

    fun startTransfer(transferId: String, targetId: Int, totalChunks: Int) {
        val existing = transfers.remove(transferId)
        if (existing != null) {
            synchronized(existing) {
                cancelAllJobsLocked(existing)
            }
        }

        val state = OutboundTransferState(
            transferId = transferId,
            targetId = targetId,
            totalChunks = totalChunks
        )
        transfers[transferId] = state

        if (totalChunks <= 0) {
            synchronized(state) {
                state.status = TransferReliabilityStatus.COMPLETED
            }
            scope.launch {
                notifyProgressMonotonic(
                    state,
                    TransferProgressUpdate(
                        transferId = transferId,
                        ackedChunks = 0,
                        totalChunks = 0,
                        progressPercent = 100,
                        isCompleted = true,
                        ackedChunkIndicesSnapshot = emptySet()
                    )
                )
            }
        }
    }

    fun startResumedTransfer(
        transferId: String,
        targetId: Int,
        totalChunks: Int,
        alreadyAckedChunks: Set<Int>
    ) {
        val existing = transfers.remove(transferId)
        if (existing != null) {
            synchronized(existing) {
                cancelAllJobsLocked(existing)
            }
        }

        val validAcked = alreadyAckedChunks.filter { it in 0 until totalChunks }.toSet()
        val state = OutboundTransferState(
            transferId = transferId,
            targetId = targetId,
            totalChunks = totalChunks
        )
        synchronized(state) {
            for (index in validAcked) {
                state.chunks[index] = OutboundChunkEntry(
                    chunkPacket = null,
                    state = ChunkDeliveryState.ACKED
                )
                state.ackedChunkIndices.add(index)
            }
            state.highestReportedAckCount = state.ackedChunkIndices.size
            if (totalChunks <= 0 || state.ackedChunkIndices.size >= totalChunks) {
                state.status = TransferReliabilityStatus.COMPLETED
            }
        }
        transfers[transferId] = state

        if (state.status == TransferReliabilityStatus.COMPLETED) {
            scope.launch {
                notifyProgressMonotonic(
                    state,
                    TransferProgressUpdate(
                        transferId = transferId,
                        ackedChunks = validAcked.size,
                        totalChunks = totalChunks,
                        progressPercent = 100,
                        isCompleted = true,
                        ackedChunkIndicesSnapshot = validAcked
                    )
                )
            }
        }
    }

    fun trackSentChunk(transferId: String, chunkPacket: FileChunkPacket) {
        val transfer = transfers[transferId] ?: return
        synchronized(transfer) {
            if (transfer.status != TransferReliabilityStatus.ACTIVE) return
            if (chunkPacket.chunkIndex < 0 || chunkPacket.chunkIndex >= transfer.totalChunks) return

            val existing = transfer.chunks[chunkPacket.chunkIndex]
            if (existing != null && existing.state == ChunkDeliveryState.ACKED) return

            existing?.timeoutJob?.cancel()
            val generation = (existing?.attemptGeneration ?: 0L) + 1L
            val entry = OutboundChunkEntry(
                chunkPacket = chunkPacket,
                state = ChunkDeliveryState.SENT,
                retryCount = existing?.retryCount ?: 0,
                attemptGeneration = generation
            )
            entry.timeoutJob = launchTimeoutJob(transferId, chunkPacket.chunkIndex, generation)
            transfer.chunks[chunkPacket.chunkIndex] = entry
        }
    }

    fun onAckReceived(ackPacket: FileAckPacket): AckHandleResult {
        val transfer = transfers[ackPacket.transferId] ?: return AckHandleResult.UNKNOWN_TRANSFER
        if (ackPacket.chunkIndex < 0 || ackPacket.chunkIndex >= transfer.totalChunks) {
            return AckHandleResult.INVALID_CHUNK_INDEX
        }
        if (ackPacket.status != FileAckPacket.ACK_SUCCESS) {
            return AckHandleResult.REJECTED_ACK
        }

        var progressUpdate: TransferProgressUpdate? = null

        val result = synchronized(transfer) {
            if (transfer.status == TransferReliabilityStatus.FAILED) {
                return@synchronized AckHandleResult.IGNORED_TERMINATED
            }

            val entry = transfer.chunks[ackPacket.chunkIndex]
                ?: return@synchronized AckHandleResult.INVALID_CHUNK_INDEX

            if (entry.state == ChunkDeliveryState.ACKED) {
                return@synchronized AckHandleResult.DUPLICATE_ACK
            }

            if (transfer.status != TransferReliabilityStatus.ACTIVE) {
                return@synchronized AckHandleResult.IGNORED_TERMINATED
            }

            if (entry.state == ChunkDeliveryState.FAILED) {
                return@synchronized AckHandleResult.IGNORED_TERMINATED
            }

            entry.state = ChunkDeliveryState.ACKED
            entry.timeoutJob?.cancel()
            entry.timeoutJob = null
            entry.chunkPacket = null

            transfer.ackedChunkIndices.add(ackPacket.chunkIndex)
            val ackedCount = transfer.ackedChunkIndices.size
            val isCompleted = ackedCount >= transfer.totalChunks
            if (isCompleted) {
                transfer.status = TransferReliabilityStatus.COMPLETED
                cancelAllJobsLocked(transfer)
            }

            val progressPercent = (ackedCount * 100) / transfer.totalChunks

            progressUpdate = TransferProgressUpdate(
                transferId = transfer.transferId,
                ackedChunks = ackedCount,
                totalChunks = transfer.totalChunks,
                progressPercent = progressPercent,
                isCompleted = isCompleted,
                ackedChunkIndicesSnapshot = transfer.ackedChunkIndices.toSet()
            )

            AckHandleResult.ACKED_NEW
        }

        val updateToSend = progressUpdate
        if (updateToSend != null) {
            scope.launch {
                notifyProgressMonotonic(transfer, updateToSend)
            }
        }

        return result
    }

    fun failTransfer(transferId: String, failedChunkIndex: Int = -1) {
        val transfer = transfers[transferId] ?: return
        val shouldNotify = synchronized(transfer) {
            if (transfer.status != TransferReliabilityStatus.ACTIVE) return@synchronized false
            transfer.status = TransferReliabilityStatus.FAILED
            if (failedChunkIndex >= 0) {
                transfer.chunks[failedChunkIndex]?.state = ChunkDeliveryState.FAILED
            }
            cancelAllJobsLocked(transfer)
            true
        }
        if (shouldNotify) {
            scope.launch {
                try {
                    onTransferFailed(transferId, failedChunkIndex)
                } catch (_: Exception) {
                }
            }
        }
    }

    fun cancelTransfer(transferId: String) {
        val transfer = transfers[transferId] ?: return
        synchronized(transfer) {
            if (transfer.status == TransferReliabilityStatus.ACTIVE) {
                transfer.status = TransferReliabilityStatus.FAILED
            }
            cancelAllJobsLocked(transfer)
        }
    }

    fun cancelAll() {
        transfers.values.forEach { transfer ->
            synchronized(transfer) {
                cancelAllJobsLocked(transfer)
            }
        }
        transfers.clear()
    }

    fun getAckedCount(transferId: String): Int {
        val transfer = transfers[transferId] ?: return 0
        synchronized(transfer) {
            return transfer.ackedChunkIndices.size
        }
    }

    fun getChunkState(transferId: String, chunkIndex: Int): ChunkDeliveryState? {
        val transfer = transfers[transferId] ?: return null
        synchronized(transfer) {
            return transfer.chunks[chunkIndex]?.state
        }
    }

    fun getChunkRetryCount(transferId: String, chunkIndex: Int): Int {
        val transfer = transfers[transferId] ?: return 0
        synchronized(transfer) {
            return transfer.chunks[chunkIndex]?.retryCount ?: 0
        }
    }

    fun getTransferStatus(transferId: String): TransferReliabilityStatus? {
        val transfer = transfers[transferId] ?: return null
        synchronized(transfer) {
            return transfer.status
        }
    }

    fun getProgressPercent(transferId: String): Int {
        val transfer = transfers[transferId] ?: return 0
        synchronized(transfer) {
            if (transfer.totalChunks <= 0) return 100
            return (transfer.ackedChunkIndices.size * 100) / transfer.totalChunks
        }
    }

    private fun launchTimeoutJob(transferId: String, chunkIndex: Int, generation: Long): Job {
        return scope.launch {
            delay(ackTimeoutMs)
            handleTimeout(transferId, chunkIndex, generation)
        }
    }

    private suspend fun handleTimeout(transferId: String, chunkIndex: Int, expectedGeneration: Long) {
        val transfer = transfers[transferId] ?: return

        var chunkToRetransmit: FileChunkPacket? = null
        var transferFailed = false

        synchronized(transfer) {
            if (transfer.status != TransferReliabilityStatus.ACTIVE) return

            val entry = transfer.chunks[chunkIndex] ?: return
            if (entry.state != ChunkDeliveryState.SENT) return
            if (entry.attemptGeneration != expectedGeneration) return

            if (entry.retryCount < maxRetries) {
                val packet = entry.chunkPacket
                if (packet == null) {
                    entry.state = ChunkDeliveryState.FAILED
                    transfer.status = TransferReliabilityStatus.FAILED
                    cancelAllJobsLocked(transfer)
                    transferFailed = true
                } else {
                    entry.retryCount++
                    entry.attemptGeneration++
                    val nextGen = entry.attemptGeneration
                    entry.timeoutJob = launchTimeoutJob(transferId, chunkIndex, nextGen)
                    chunkToRetransmit = packet
                }
            } else {
                entry.state = ChunkDeliveryState.FAILED
                entry.timeoutJob = null
                transfer.status = TransferReliabilityStatus.FAILED
                cancelAllJobsLocked(transfer)
                transferFailed = true
            }
        }

        val retransmitPacket = chunkToRetransmit
        if (retransmitPacket != null) {
            try {
                onRetransmitChunk(transfer.targetId, retransmitPacket)
            } catch (_: Exception) {
                // Next timeout or exhaustion will handle persistent send failure
            }
        } else if (transferFailed) {
            try {
                onTransferFailed(transferId, chunkIndex)
            } catch (_: Exception) {
            }
        }
    }

    private suspend fun notifyProgressMonotonic(
        transfer: OutboundTransferState,
        update: TransferProgressUpdate
    ) {
        progressMutex.withLock {
            val shouldReport = synchronized(transfer) {
                if (update.ackedChunks > transfer.highestReportedAckCount ||
                    (update.isCompleted && transfer.highestReportedAckCount == update.ackedChunks)
                ) {
                    transfer.highestReportedAckCount = update.ackedChunks
                    true
                } else {
                    false
                }
            }
            if (shouldReport) {
                try {
                    onProgressUpdated(update)
                } catch (_: Exception) {
                }
            }
        }
    }

    private fun cancelAllJobsLocked(transfer: OutboundTransferState) {
        transfer.chunks.values.forEach { entry ->
            entry.timeoutJob?.cancel()
            entry.timeoutJob = null
        }
    }
}
