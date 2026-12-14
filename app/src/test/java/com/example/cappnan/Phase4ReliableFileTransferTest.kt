package com.example.cappnan

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

class Phase4ReliableFileTransferTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    // -------------------------------------------------------------------------
    // 1. FILE_ACK SERIALIZATION TESTS
    // -------------------------------------------------------------------------

    @Test
    fun fileAckPacket_normalSerializationAndDeserialization() {
        val original = FileAckPacket(
            transferId = "transfer-uuid-1234-5678",
            chunkIndex = 17,
            status = FileAckPacket.ACK_SUCCESS
        )

        val bytes = FilePacketManager.serializeFileAck(original)
        assertTrue(bytes.isNotEmpty())

        val decoded = FilePacketManager.deserializeFileAck(bytes)
        assertNotNull(decoded)
        assertEquals(original.transferId, decoded!!.transferId)
        assertEquals(original.chunkIndex, decoded.chunkIndex)
        assertEquals(FileAckPacket.ACK_SUCCESS, decoded.status)
    }

    @Test
    fun fileAckPacket_rejectedStatusAndUtf8TransferIdPreserved() {
        val original = FileAckPacket(
            transferId = "xfer-αβγ-999",
            chunkIndex = 0,
            status = FileAckPacket.ACK_REJECTED
        )

        val bytes = FilePacketManager.serializeFileAck(original)
        val decoded = FilePacketManager.deserializeFileAck(bytes)

        assertNotNull(decoded)
        assertEquals(original.transferId, decoded!!.transferId)
        assertEquals(0, decoded.chunkIndex)
        assertEquals(FileAckPacket.ACK_REJECTED, decoded.status)
    }

    @Test
    fun fileAckPacket_malformedInputsReturnNull() {
        // Empty
        assertNull(FilePacketManager.deserializeFileAck(ByteArray(0)))
        // Truncated
        assertNull(FilePacketManager.deserializeFileAck(byteArrayOf(0x00, 0x03, 0x41, 0x42)))

        // Valid serialized packet, then corrupted in different ways
        val valid = FilePacketManager.serializeFileAck(FileAckPacket("abc", 4, FileAckPacket.ACK_SUCCESS))

        // Truncated by 1 byte
        assertNull(FilePacketManager.deserializeFileAck(valid.copyOf(valid.size - 1)))

        // Trailing garbage byte
        assertNull(FilePacketManager.deserializeFileAck(valid + byteArrayOf(0x7F)))

        // Invalid status byte
        val badStatus = valid.copyOf()
        badStatus[badStatus.size - 1] = 99.toByte()
        assertNull(FilePacketManager.deserializeFileAck(badStatus))

        // Zero-length transferId
        val zeroLenId = byteArrayOf(0x00, 0x00, 0x00, 0x00, 0x00, 0x01, FileAckPacket.ACK_SUCCESS)
        assertNull(FilePacketManager.deserializeFileAck(zeroLenId))
    }

    // -------------------------------------------------------------------------
    // 2. SENDER ACK TRACKING & DUPLICATE ACK TESTS
    // -------------------------------------------------------------------------

    @Test
    fun senderAckTracking_countsDistinctAcksAndComputesProgressAndCompletion() = runBlocking {
        val transferId = "xfer-tracking-001"
        val updates = Collections.synchronizedList(mutableListOf<TransferProgressUpdate>())

        val manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            maxRetries = 3,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { updates.add(it) }
        )

        manager.startTransfer(transferId, targetId = 2002, totalChunks = 3)
        for (i in 0 until 3) {
            manager.trackSentChunk(
                transferId,
                FileChunkPacket(transferId, i, 3, 4, byteArrayOf(1, 2, 3, 4))
            )
        }

        // Sending alone does not complete transfer
        assertEquals(0, manager.getAckedCount(transferId))
        assertEquals(TransferReliabilityStatus.ACTIVE, manager.getTransferStatus(transferId))

        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferId, 0)))
        assertEquals(1, manager.getAckedCount(transferId))
        assertEquals(33, manager.getProgressPercent(transferId))
        assertEquals(TransferReliabilityStatus.ACTIVE, manager.getTransferStatus(transferId))

        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferId, 1)))
        assertEquals(2, manager.getAckedCount(transferId))
        assertEquals(66, manager.getProgressPercent(transferId))
        assertEquals(TransferReliabilityStatus.ACTIVE, manager.getTransferStatus(transferId))

        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferId, 2)))
        assertEquals(3, manager.getAckedCount(transferId))
        assertEquals(100, manager.getProgressPercent(transferId))
        assertEquals(TransferReliabilityStatus.COMPLETED, manager.getTransferStatus(transferId))

        delay(50L)
        assertEquals(3, updates.size)
        assertTrue(updates.last().isCompleted)
        manager.cancelAll()
    }

    @Test
    fun senderAckTracking_duplicateAndInvalidAndRejectedAcksHandledSafely() = runBlocking {
        val transferId = "xfer-dup-ack"
        val manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            maxRetries = 3,
            onRetransmitChunk = { _, _ -> }
        )

        manager.startTransfer(transferId, targetId = 2002, totalChunks = 2)
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 0, 2, 3, byteArrayOf(1, 2, 3)))
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 1, 2, 3, byteArrayOf(4, 5, 6)))

        // Duplicate ACK for chunk 0 must count only once
        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferId, 0)))
        assertEquals(AckHandleResult.DUPLICATE_ACK, manager.onAckReceived(FileAckPacket(transferId, 0)))
        assertEquals(1, manager.getAckedCount(transferId))
        assertEquals(50, manager.getProgressPercent(transferId))
        assertEquals(TransferReliabilityStatus.ACTIVE, manager.getTransferStatus(transferId))

        // Unknown transfer, invalid chunkIndex, and rejected ACK
        assertEquals(AckHandleResult.UNKNOWN_TRANSFER, manager.onAckReceived(FileAckPacket("unknown-id", 0)))
        assertEquals(AckHandleResult.INVALID_CHUNK_INDEX, manager.onAckReceived(FileAckPacket(transferId, -1)))
        assertEquals(AckHandleResult.INVALID_CHUNK_INDEX, manager.onAckReceived(FileAckPacket(transferId, 5)))
        assertEquals(
            AckHandleResult.REJECTED_ACK,
            manager.onAckReceived(FileAckPacket(transferId, 1, FileAckPacket.ACK_REJECTED))
        )
        assertEquals(1, manager.getAckedCount(transferId))
        assertEquals(ChunkDeliveryState.SENT, manager.getChunkState(transferId, 1))

        manager.cancelAll()
    }

    @Test
    fun concurrentTransfers_isolatedByTransferIdAndChunkIndex() = runBlocking {
        val transferA = "transfer-A"
        val transferB = "transfer-B"

        val manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            maxRetries = 3,
            onRetransmitChunk = { _, _ -> }
        )

        manager.startTransfer(transferA, targetId = 1002, totalChunks = 6)
        manager.startTransfer(transferB, targetId = 1003, totalChunks = 6)

        manager.trackSentChunk(transferA, FileChunkPacket(transferA, 5, 6, 2, byteArrayOf(10, 11)))
        manager.trackSentChunk(transferB, FileChunkPacket(transferB, 5, 6, 2, byteArrayOf(20, 21)))

        // ACK Transfer A chunk 5 only
        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferA, 5)))

        assertEquals(ChunkDeliveryState.ACKED, manager.getChunkState(transferA, 5))
        assertEquals(ChunkDeliveryState.SENT, manager.getChunkState(transferB, 5))
        assertEquals(1, manager.getAckedCount(transferA))
        assertEquals(0, manager.getAckedCount(transferB))

        manager.cancelAll()
    }

    // -------------------------------------------------------------------------
    // 3. SELECTIVE RETRANSMISSION & RACE CONDITION TESTS
    // -------------------------------------------------------------------------

    @Test
    fun selectiveRetransmission_onlyTimedOutChunkIsRetransmitted() = runBlocking {
        val transferId = "xfer-selective-retransmit"
        val retransmittedIndices = Collections.synchronizedList(mutableListOf<Int>())

        lateinit var manager: FileTransferReliabilityManager
        manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 80L,
            maxRetries = 3,
            onRetransmitChunk = { _, chunk ->
                retransmittedIndices.add(chunk.chunkIndex)
                // Simulate receiver ACKing chunk 2 on retransmission
                if (chunk.chunkIndex == 2) {
                    manager.onAckReceived(FileAckPacket(transferId, 2))
                }
            }
        )

        manager.startTransfer(transferId, targetId = 3003, totalChunks = 4)
        for (i in 0 until 4) {
            manager.trackSentChunk(
                transferId,
                FileChunkPacket(transferId, i, 4, 4, byteArrayOf(i.toByte(), 1, 2, 3))
            )
        }

        // ACK chunks 0, 1, 3 immediately; leave chunk 2 unACKed to time out
        manager.onAckReceived(FileAckPacket(transferId, 0))
        manager.onAckReceived(FileAckPacket(transferId, 1))
        manager.onAckReceived(FileAckPacket(transferId, 3))

        // Wait enough for chunk 2 timeout (80ms) + retransmission ACK
        delay(220L)

        assertEquals(listOf(2), retransmittedIndices)
        assertEquals(4, manager.getAckedCount(transferId))
        assertEquals(TransferReliabilityStatus.COMPLETED, manager.getTransferStatus(transferId))
        assertEquals(1, manager.getChunkRetryCount(transferId, 2))
        assertEquals(0, manager.getChunkRetryCount(transferId, 0))
        assertEquals(0, manager.getChunkRetryCount(transferId, 1))
        assertEquals(0, manager.getChunkRetryCount(transferId, 3))

        manager.cancelAll()
    }

    @Test
    fun raceCondition_originalAndRetransmissionAckBothArriveAfterTimeout() = runBlocking {
        val transferId = "xfer-race-ack"
        val retransmitCount = AtomicInteger(0)

        val manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 60L,
            maxRetries = 3,
            onRetransmitChunk = { _, _ ->
                retransmitCount.incrementAndGet()
            }
        )

        manager.startTransfer(transferId, targetId = 4004, totalChunks = 2)
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 0, 2, 2, byteArrayOf(1, 2)))
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 1, 2, 2, byteArrayOf(3, 4)))

        manager.onAckReceived(FileAckPacket(transferId, 0))
        // Let chunk 1 time out once and retransmit
        delay(100L)
        assertTrue(retransmitCount.get() >= 1)

        // Original ACK arrives, followed by retransmission ACK
        assertEquals(AckHandleResult.ACKED_NEW, manager.onAckReceived(FileAckPacket(transferId, 1)))
        assertEquals(AckHandleResult.DUPLICATE_ACK, manager.onAckReceived(FileAckPacket(transferId, 1)))

        assertEquals(2, manager.getAckedCount(transferId))
        assertEquals(TransferReliabilityStatus.COMPLETED, manager.getTransferStatus(transferId))

        manager.cancelAll()
    }

    // -------------------------------------------------------------------------
    // 4. RETRY EXHAUSTION TEST
    // -------------------------------------------------------------------------

    @Test
    fun retryExhaustion_stopsAfterMaxRetriesAndMarksTransferFailed() = runBlocking {
        val transferId = "xfer-retry-exhaustion"
        val retransmitCount = AtomicInteger(0)
        val failedCalled = AtomicInteger(0)
        val failedChunkSeen = AtomicInteger(-1)

        val manager = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 40L,
            maxRetries = MAX_FILE_CHUNK_RETRIES,
            onRetransmitChunk = { _, chunk ->
                if (chunk.chunkIndex == 1) {
                    retransmitCount.incrementAndGet()
                }
            },
            onTransferFailed = { id, chunkIdx ->
                if (id == transferId) {
                    failedCalled.incrementAndGet()
                    failedChunkSeen.set(chunkIdx)
                }
            }
        )

        manager.startTransfer(transferId, targetId = 5005, totalChunks = 2)
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 0, 2, 2, byteArrayOf(1, 2)))
        manager.trackSentChunk(transferId, FileChunkPacket(transferId, 1, 2, 2, byteArrayOf(3, 4)))

        manager.onAckReceived(FileAckPacket(transferId, 0))

        // Wait well past (MAX_FILE_CHUNK_RETRIES + 2) * 40ms to ensure no infinite loop
        delay(350L)

        assertEquals(MAX_FILE_CHUNK_RETRIES, retransmitCount.get())
        assertEquals(1, failedCalled.get())
        assertEquals(1, failedChunkSeen.get())
        assertEquals(ChunkDeliveryState.FAILED, manager.getChunkState(transferId, 1))
        assertEquals(TransferReliabilityStatus.FAILED, manager.getTransferStatus(transferId))

        // Late ACK after failure is safely ignored
        assertEquals(AckHandleResult.IGNORED_TERMINATED, manager.onAckReceived(FileAckPacket(transferId, 1)))

        manager.cancelAll()
    }

    // -------------------------------------------------------------------------
    // 5. RECEIVER DUPLICATE & VALIDATION TESTS
    // -------------------------------------------------------------------------

    @Test
    fun receiverStore_duplicateChunkDetectedAndRejectedChunksNotAccepted() {
        val transferId = "xfer-receiver-dup"
        val destDir = tempFolder.newFolder("dup_test")
        val chunkSize = 8
        val data0 = byteArrayOf(1, 2, 3, 4, 5, 6, 7, 8)
        val data1 = byteArrayOf(9, 10, 11, 12)

        FileReceiverStore.registerInboundTransfer(
            transferId = transferId,
            fileName = "dup.bin",
            fileSize = 12L,
            totalChunks = 2,
            destDir = destDir
        )

        val chunk0 = FileChunkPacket(transferId, 0, 2, 8, data0)
        assertEquals(ChunkWriteResult.WRITTEN_NEW, FileReceiverStore.processChunk(chunk0, chunkSize))
        // Second reception of chunk 0 must be reported as DUPLICATE and NOT overwrite/count twice
        assertEquals(ChunkWriteResult.DUPLICATE, FileReceiverStore.processChunk(chunk0, chunkSize))

        val state = FileReceiverStore.getInboundTransfer(transferId)!!
        assertEquals(1, state.receivedChunkIndices.size)

        // Malformed/invalid chunks must be REJECTED
        assertEquals(
            ChunkWriteResult.REJECTED,
            FileReceiverStore.processChunk(FileChunkPacket("unknown", 0, 2, 8, data0), chunkSize)
        )
        assertEquals(
            ChunkWriteResult.REJECTED,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, -1, 2, 8, data0), chunkSize)
        )
        assertEquals(
            ChunkWriteResult.REJECTED,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 2, 2, 8, data0), chunkSize)
        )
        assertEquals(
            ChunkWriteResult.REJECTED,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 1, 99, 4, data1), chunkSize)
        )
        assertEquals(
            ChunkWriteResult.REJECTED,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 1, 2, 10, data1), chunkSize)
        )

        // Valid chunk 1 finishes transfer
        assertEquals(
            ChunkWriteResult.WRITTEN_NEW,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 1, 2, 4, data1), chunkSize)
        )
        assertTrue(FileReceiverStore.isTransferComplete(transferId))
        assertArrayEquals(data0 + data1, state.destinationFile.readBytes())

        FileReceiverStore.clearTransfer(transferId)
    }

    // -------------------------------------------------------------------------
    // 6. LOST ACK & MULTI-HOP (A -> B -> C) END-TO-END SIMULATION
    // -------------------------------------------------------------------------

    @Test
    fun lostAckAndMultiHopSimulation_recoversViaSelectiveRetransmissionAndReAck() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003

        val transferId = "xfer-multihop-lost-ack"
        val originalPayload = ByteArray(512 * 2 + 123) { ((it * 19 + 3) % 256).toByte() }
        val totalChunks = FileMetadataUtils.calculateTotalChunks(originalPayload.size.toLong(), 512)
        assertEquals(3, totalChunks)

        val destDir = tempFolder.newFolder("multihop_c")
        val receiverWritesByChunk = ConcurrentHashMap<Int, AtomicInteger>()
        val acksSentByC = ConcurrentHashMap<Int, AtomicInteger>()
        val senderRetransmits = Collections.synchronizedList(mutableListOf<Int>())

        val seenAtB = mutableSetOf<String>()
        val seenAtC = mutableSetOf<String>()
        val seenAtA = mutableSetOf<String>()
        var droppedFirstAckForChunk1 = false
        var droppedFirstChunk2 = false
        val seqA = AtomicInteger(0)
        val seqC = AtomicInteger(0)

        lateinit var senderReliability: FileTransferReliabilityManager

        // Forward A -> B -> C and C -> B -> A using PacketManager headers and seen-packet deduplication
        fun deliverAtA(rawBytes: ByteArray) {
            val packet = PacketManager.parsePacket(rawBytes)!!
            val key = "${packet.sourceId}-${packet.packetId}"
            if (!seenAtA.add(key)) return
            assertEquals(nodeA, packet.destId)
            assertEquals(TYPE_FILE_ACK, packet.type)
            assertEquals(1.toByte(), packet.hopCount) // C -> B (0->1) -> A
            val ack = FilePacketManager.deserializeFileAck(packet.payload)!!
            senderReliability.onAckReceived(ack)
        }

        fun forwardAtB(rawBytes: ByteArray) {
            val packet = PacketManager.parsePacket(rawBytes)!!
            val key = "${packet.sourceId}-${packet.packetId}"
            if (!seenAtB.add(key)) return

            val forwarded = PacketManager.createPacket(
                type = packet.type,
                sourceId = packet.sourceId,
                destId = packet.destId,
                packetId = packet.packetId,
                hopCount = (packet.hopCount + 1).toByte(),
                payloadBytes = packet.payload
            )

            when (packet.destId) {
                nodeC -> {
                    // Deliver to C
                    val cPacket = PacketManager.parsePacket(forwarded)!!
                    val cKey = "${cPacket.sourceId}-${cPacket.packetId}"
                    if (!seenAtC.add(cKey)) return
                    assertEquals(1.toByte(), cPacket.hopCount)

                    when (cPacket.type) {
                        TYPE_FILE_META -> {
                            val meta = FilePacketManager.deserializeFileMeta(cPacket.payload)!!
                            FileReceiverStore.registerInboundTransfer(
                                transferId = meta.transferId,
                                fileName = meta.fileName,
                                fileSize = meta.fileSize,
                                totalChunks = meta.totalChunks,
                                destDir = destDir
                            )
                        }
                        TYPE_FILE_CHUNK -> {
                            val chunk = FilePacketManager.deserializeFileChunk(cPacket.payload)!!
                            val writeRes = FileReceiverStore.processChunk(chunk)
                            if (writeRes == ChunkWriteResult.WRITTEN_NEW) {
                                receiverWritesByChunk
                                    .computeIfAbsent(chunk.chunkIndex) { AtomicInteger(0) }
                                    .incrementAndGet()
                            }
                            if (writeRes == ChunkWriteResult.WRITTEN_NEW || writeRes == ChunkWriteResult.DUPLICATE) {
                                acksSentByC
                                    .computeIfAbsent(chunk.chunkIndex) { AtomicInteger(0) }
                                    .incrementAndGet()
                                val ackBytes = FilePacketManager.serializeFileAck(
                                    FileAckPacket(chunk.transferId, chunk.chunkIndex, FileAckPacket.ACK_SUCCESS)
                                )
                                val ackPacket = PacketManager.createPacket(
                                    type = TYPE_FILE_ACK,
                                    sourceId = nodeC,
                                    destId = nodeA,
                                    packetId = seqC.incrementAndGet(),
                                    hopCount = 0,
                                    payloadBytes = ackBytes
                                )
                                // Send C -> B -> A
                                forwardAtB(ackPacket)
                            }
                        }
                    }
                }
                nodeA -> {
                    // Simulate losing the FIRST FILE_ACK for chunk 1 on hop B -> A
                    if (packet.type == TYPE_FILE_ACK) {
                        val ack = FilePacketManager.deserializeFileAck(packet.payload)!!
                        if (ack.chunkIndex == 1 && !droppedFirstAckForChunk1) {
                            droppedFirstAckForChunk1 = true
                            return
                        }
                    }
                    deliverAtA(forwarded)
                }
            }
        }

        fun sendChunkFromA(chunkPacket: FileChunkPacket) {
            // Simulate losing the FIRST transmission of chunk 2 on hop A -> B
            if (chunkPacket.chunkIndex == 2 && !droppedFirstChunk2) {
                droppedFirstChunk2 = true
                return
            }
            val bytes = PacketManager.createPacket(
                type = TYPE_FILE_CHUNK,
                sourceId = nodeA,
                destId = nodeC,
                packetId = seqA.incrementAndGet(),
                hopCount = 0,
                payloadBytes = FilePacketManager.serializeFileChunk(chunkPacket)
            )
            forwardAtB(bytes)
        }

        senderReliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 80L,
            maxRetries = MAX_FILE_CHUNK_RETRIES,
            onRetransmitChunk = { _, chunk ->
                senderRetransmits.add(chunk.chunkIndex)
                sendChunkFromA(chunk)
            }
        )

        // 1. Send FILE_META A -> B -> C
        val metaPacket = FileMetaPacket(transferId, "mesh_test.bin", originalPayload.size.toLong(), totalChunks, "application/octet-stream")
        forwardAtB(
            PacketManager.createPacket(
                type = TYPE_FILE_META,
                sourceId = nodeA,
                destId = nodeC,
                packetId = seqA.incrementAndGet(),
                hopCount = 0,
                payloadBytes = FilePacketManager.serializeFileMeta(metaPacket)
            )
        )

        // 2. Send all chunks from A
        senderReliability.startTransfer(transferId, nodeC, totalChunks)
        val chunks = FileChunker.readChunks(originalPayload.inputStream(), transferId, originalPayload.size.toLong()).toList()
        for (c in chunks) {
            val pkt = FileChunkPacket(transferId, c.chunkIndex, c.totalChunks, c.chunkSize, c.payload)
            senderReliability.trackSentChunk(transferId, pkt)
            sendChunkFromA(pkt)
        }

        // Wait for timeouts & selective retransmissions to settle
        delay(300L)

        // Verify:
        // - Chunk 0 succeeded on first try (1 disk write, 1 ACK, 0 retransmits)
        // - Chunk 1 lost ACK -> retransmitted once -> C wrote it ONLY ONCE -> C sent ACK twice -> A ACKed it
        // - Chunk 2 lost chunk -> retransmitted once -> C wrote it once -> C sent ACK once -> A ACKed it
        assertEquals(1, receiverWritesByChunk[0]?.get())
        assertEquals(1, receiverWritesByChunk[1]?.get())
        assertEquals(1, receiverWritesByChunk[2]?.get())

        assertEquals(1, acksSentByC[0]?.get())
        assertEquals(2, acksSentByC[1]?.get())
        assertEquals(1, acksSentByC[2]?.get())

        assertFalse(senderRetransmits.contains(0))
        assertTrue(senderRetransmits.contains(1))
        assertTrue(senderRetransmits.contains(2))

        assertEquals(3, senderReliability.getAckedCount(transferId))
        assertEquals(100, senderReliability.getProgressPercent(transferId))
        assertEquals(TransferReliabilityStatus.COMPLETED, senderReliability.getTransferStatus(transferId))
        assertTrue(FileReceiverStore.isTransferComplete(transferId))

        val reconstructed = FileReceiverStore.getInboundTransfer(transferId)!!.destinationFile.readBytes()
        assertArrayEquals(originalPayload, reconstructed)

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }
}
