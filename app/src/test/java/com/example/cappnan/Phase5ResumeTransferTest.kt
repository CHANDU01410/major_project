package com.example.cappnan

import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayInputStream
import java.io.File
import java.io.InputStream
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

class Phase5ResumeTransferTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    /**
     * In-memory implementation of FileTransferDao simulating persisted SQLite storage across restarts.
     */
    private class FakeFileTransferDao : FileTransferDao {
        private val store = ConcurrentHashMap<String, FileTransferEntity>()
        private val flow = MutableStateFlow<List<FileTransferEntity>>(emptyList())

        private fun emitSnapshot() {
            flow.value = store.values.sortedByDescending { it.timestamp }
        }

        override suspend fun insertTransfer(transfer: FileTransferEntity) {
            store[transfer.transferId] = transfer
            emitSnapshot()
        }

        override suspend fun updateTransfer(transfer: FileTransferEntity) {
            store[transfer.transferId] = transfer
            emitSnapshot()
        }

        override suspend fun getTransferById(transferId: String): FileTransferEntity? {
            return store[transferId]
        }

        override fun observeTransfer(transferId: String): Flow<FileTransferEntity?> {
            return flow.map { list -> list.firstOrNull { it.transferId == transferId } }
        }

        override fun getAllTransfers(): Flow<List<FileTransferEntity>> = flow

        override fun observeTransfersForPeer(myNodeId: Int, peerId: Int): Flow<List<FileTransferEntity>> {
            return flow.map { list ->
                list.filter {
                    (it.senderId == myNodeId && it.receiverId == peerId) ||
                        (it.senderId == peerId && it.receiverId == myNodeId)
                }.sortedBy { it.timestamp }
            }
        }

        override suspend fun getIncompleteTransfers(): List<FileTransferEntity> {
            val active = setOf("PENDING", "IN_PROGRESS", "SENDING", "RECEIVING")
            return store.values.filter { it.status in active }.sortedBy { it.timestamp }
        }

        override suspend fun getIncompleteOutboundTransfers(senderId: Int): List<FileTransferEntity> {
            val active = setOf("PENDING", "IN_PROGRESS", "SENDING")
            return store.values
                .filter { it.senderId == senderId && it.status in active }
                .sortedBy { it.timestamp }
        }

        override suspend fun getIncompleteInboundTransfers(receiverId: Int): List<FileTransferEntity> {
            val active = setOf("PENDING", "IN_PROGRESS", "RECEIVING")
            return store.values
                .filter { it.receiverId == receiverId && it.status in active }
                .sortedBy { it.timestamp }
        }
    }

    private class FakeSourceFileAccess(
        private val files: MutableMap<String, ByteArray> = ConcurrentHashMap()
    ) : SourceFileAccess {
        fun putFile(path: String, content: ByteArray) {
            files[path] = content
        }

        override fun validateSourceFile(entity: FileTransferEntity): SourceFileValidationResult {
            val path = entity.localFilePath ?: return SourceFileValidationResult(false, reason = "Missing URI")
            val bytes = files[path] ?: return SourceFileValidationResult(false, reason = "File unavailable")
            if (bytes.size.toLong() != entity.fileSize) {
                return SourceFileValidationResult(false, bytes.size.toLong(), "Size mismatch")
            }
            return SourceFileValidationResult(true, bytes.size.toLong())
        }

        override fun openSourceInputStream(entity: FileTransferEntity): InputStream? {
            val path = entity.localFilePath ?: return null
            val bytes = files[path] ?: return null
            return ByteArrayInputStream(bytes)
        }
    }

    // -------------------------------------------------------------------------
    // PACKET SERIALIZATION & CODEC TESTS
    // -------------------------------------------------------------------------

    @Test
    fun packetTypeConstants_includeResumePacketTypesWithoutBreakingExisting() {
        assertEquals(5.toByte(), TYPE_FILE_META)
        assertEquals(6.toByte(), TYPE_FILE_CHUNK)
        assertEquals(7.toByte(), TYPE_FILE_ACK)
        assertEquals(8.toByte(), TYPE_FILE_RESUME_REQ)
        assertEquals(9.toByte(), TYPE_FILE_RESUME_RESP)
    }

    @Test
    fun chunkBitsetCodec_roundtripAndBoundaryValidation() {
        val indices = setOf(0, 3, 7, 8, 15, 29, -1, 30) // -1 and 30 out of range for totalChunks=30
        val hex = ChunkBitsetCodec.encodeToHex(indices, totalChunks = 30)
        val decoded = ChunkBitsetCodec.decodeFromHex(hex, totalChunks = 30)

        assertEquals(setOf(0, 3, 7, 8, 15, 29), decoded)
        assertTrue(ChunkBitsetCodec.decodeFromHex("ZZZZ", totalChunks = 10).isEmpty())
        assertTrue(ChunkBitsetCodec.decodeFromHex("0f", totalChunks = 0).isEmpty())
    }

    @Test
    fun resumePackets_serializationAndMalformedHandling() {
        val req = FileResumeRequestPacket("xfer-req-001", totalChunks = 12, fileSize = 6000L)
        val reqBytes = FilePacketManager.serializeFileResumeRequest(req)
        val decodedReq = FilePacketManager.deserializeFileResumeRequest(reqBytes)
        assertEquals(req, decodedReq)

        // Malformed requests
        assertNull(FilePacketManager.deserializeFileResumeRequest(ByteArray(0)))
        assertNull(FilePacketManager.deserializeFileResumeRequest(reqBytes.copyOf(reqBytes.size - 1)))
        assertNull(FilePacketManager.deserializeFileResumeRequest(reqBytes + byteArrayOf(0x01)))

        val resp = FileResumeResponsePacket(
            transferId = "xfer-resp-001",
            status = FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE,
            totalChunks = 10,
            receivedChunkIndices = setOf(0, 2, 5, 9)
        )
        val respBytes = FilePacketManager.serializeFileResumeResponse(resp)
        val decodedResp = FilePacketManager.deserializeFileResumeResponse(respBytes)
        assertEquals(resp, decodedResp)

        // Malformed responses
        assertNull(FilePacketManager.deserializeFileResumeResponse(ByteArray(0)))
        assertNull(FilePacketManager.deserializeFileResumeResponse(respBytes.copyOf(respBytes.size - 1)))
        assertNull(FilePacketManager.deserializeFileResumeResponse(respBytes + byteArrayOf(0x00)))

        val badStatus = respBytes.copyOf()
        val idLen = "xfer-resp-001".toByteArray().size
        badStatus[2 + idLen] = 77.toByte() // invalid status byte
        assertNull(FilePacketManager.deserializeFileResumeResponse(badStatus))
    }

    // -------------------------------------------------------------------------
    // TEST 1 & 8: RESTORE INCOMPLETE TRANSFER FROM PERSISTED STATE & PRESERVE CHUNKS
    // -------------------------------------------------------------------------

    @Test
    fun restoreIncompleteTransfer_preservesPreviouslyReceivedChunksOnDisk() = runBlocking {
        val receiverDao = FakeFileTransferDao()
        val receiverManager = FileTransferManager(receiverDao)
        val destDir = tempFolder.newFolder("receiver_restore")
        val transferId = "xfer-restore-1"

        val chunkSize = 512
        val original = ByteArray(512 * 3 + 100) { ((it * 11 + 5) % 256).toByte() }
        val totalChunks = 4

        val destFile = File(destDir, "${transferId}_doc.bin")
        // Simulate chunks 0 and 2 were written and persisted before app restart
        FileReceiverStore.registerInboundTransfer(transferId, "doc.bin", original.size.toLong(), totalChunks, destDir)
        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong(), chunkSize).toList()
        assertEquals(
            ChunkWriteResult.WRITTEN_NEW,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 0, totalChunks, chunks[0].chunkSize, chunks[0].payload))
        )
        assertEquals(
            ChunkWriteResult.WRITTEN_NEW,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 2, totalChunks, chunks[2].chunkSize, chunks[2].payload))
        )
        receiverManager.createInboundTransfer(
            transferId = transferId,
            fileName = "doc.bin",
            fileSize = original.size.toLong(),
            senderId = 1001,
            receiverId = 1002,
            totalChunks = totalChunks,
            localFilePath = destFile.absolutePath
        )
        receiverManager.updateChunkProgress(transferId, setOf(0, 2), "RECEIVING")

        // Simulate app restart: clear in-memory store
        FileReceiverStore.clearTransfer(transferId)
        assertNull(FileReceiverStore.getInboundTransfer(transferId))

        // New instances after restart
        val restartedManager = FileTransferManager(receiverDao)
        val reliability = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> })
        val resumeManager = FileTransferResumeManager(
            fileTransferManager = restartedManager,
            reliabilityManager = reliability,
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )

        val summary = resumeManager.restoreOnStartup(myNodeId = 1002, defaultInboundDir = destDir)
        assertEquals(1, summary.restoredInboundCount)

        // Verify chunks 0 and 2 are restored in memory & treated as DUPLICATE (not overwritten!)
        assertEquals(setOf(0, 2), FileReceiverStore.getReceivedChunkIndicesSnapshot(transferId))
        assertEquals(
            ChunkWriteResult.DUPLICATE,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 0, totalChunks, chunks[0].chunkSize, chunks[0].payload))
        )
        assertEquals(
            ChunkWriteResult.DUPLICATE,
            FileReceiverStore.processChunk(FileChunkPacket(transferId, 2, totalChunks, chunks[2].chunkSize, chunks[2].payload))
        )

        FileReceiverStore.clearTransfer(transferId)
        reliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 2, 3, 4 & 9: RESUME AFTER SIMULATED RESTART, ONLY MISSING CHUNKS SENT, COMPLETE
    // -------------------------------------------------------------------------

    @Test
    fun resumeAfterSimulatedRestart_sendsOnlyMissingChunksOverMultiHopAndCompletes() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-restart-multihop"
        val original = ByteArray(512 * 4 + 200) { ((it * 17 + 9) % 256).toByte() } // 5 chunks
        val totalChunks = FileMetadataUtils.calculateTotalChunks(original.size.toLong(), 512)
        assertEquals(5, totalChunks)

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val sourcePath = "content://docs/sample.bin"
        val sourceAccess = FakeSourceFileAccess().apply { putFile(sourcePath, original) }
        val destDirC = tempFolder.newFolder("node_c_downloads")

        // Phase 4 partial progress before simulated crash:
        // Chunks 0, 1, 3 arrived and were written & persisted at C, while only 0 and 1 ACKs reached A.
        val senderMgrBefore = FileTransferManager(senderDao)
        senderMgrBefore.createOutboundTransfer(
            fileName = "sample.bin",
            fileSize = original.size.toLong(),
            senderId = nodeA,
            receiverId = nodeC,
            totalChunks = totalChunks,
            localFilePath = sourcePath,
            mimeType = "application/octet-stream",
            transferId = transferId
        )
        senderMgrBefore.updateChunkProgress(transferId, setOf(0, 1), "SENDING")

        val receiverMgrBefore = FileTransferManager(receiverDao)
        val destFileC = File(destDirC, "${transferId}_sample.bin")
        FileReceiverStore.registerInboundTransfer(transferId, "sample.bin", original.size.toLong(), totalChunks, destDirC)
        val allChunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong(), 512).toList()
        for (idx in listOf(0, 1, 3)) {
            assertEquals(
                ChunkWriteResult.WRITTEN_NEW,
                FileReceiverStore.processChunk(
                    FileChunkPacket(transferId, idx, totalChunks, allChunks[idx].chunkSize, allChunks[idx].payload)
                )
            )
        }
        receiverMgrBefore.createInboundTransfer(
            transferId = transferId,
            fileName = "sample.bin",
            fileSize = original.size.toLong(),
            senderId = nodeA,
            receiverId = nodeC,
            totalChunks = totalChunks,
            localFilePath = destFileC.absolutePath,
            mimeType = "application/octet-stream"
        )
        receiverMgrBefore.updateChunkProgress(transferId, setOf(0, 1, 3), "RECEIVING")

        // --- SIMULATE APP RESTART ON BOTH NODES ---
        FileReceiverStore.clearTransfer(transferId)

        val senderSentChunks = Collections.synchronizedList(mutableListOf<Int>())
        val receiverNewWrites = Collections.synchronizedList(mutableListOf<Int>())
        val seqA = AtomicInteger(0)
        val seqC = AtomicInteger(0)

        val senderMgrAfter = FileTransferManager(senderDao)
        val receiverMgrAfter = FileTransferManager(receiverDao)

        lateinit var senderReliability: FileTransferReliabilityManager
        lateinit var senderResume: FileTransferResumeManager
        lateinit var receiverResume: FileTransferResumeManager

        // Simulated multi-hop A <-> B <-> C packet delivery using PacketManager headers
        fun routeAtoBtoC(rawPacket: ByteArray) {
            val p = PacketManager.parsePacket(rawPacket)!!
            // Intermediate B increments hopCount and forwards to C
            val forwarded = PacketManager.createPacket(p.type, p.sourceId, p.destId, p.packetId, (p.hopCount + 1).toByte(), p.payload)
            val cPkt = PacketManager.parsePacket(forwarded)!!
            assertEquals(1.toByte(), cPkt.hopCount)
            assertEquals(nodeC, cPkt.destId)

            runBlocking {
                when (cPkt.type) {
                    TYPE_FILE_RESUME_REQ -> {
                        val req = FilePacketManager.deserializeFileResumeRequest(cPkt.payload)!!
                        val resp = receiverResume.handleIncomingResumeRequest(req, cPkt.sourceId, nodeC, destDirC)!!
                        val respRaw = PacketManager.createPacket(
                            TYPE_FILE_RESUME_RESP, nodeC, nodeA, seqC.incrementAndGet(), 0,
                            FilePacketManager.serializeFileResumeResponse(resp)
                        )
                        // Route C -> B -> A
                        val pResp = PacketManager.parsePacket(respRaw)!!
                        val fwdResp = PacketManager.createPacket(pResp.type, pResp.sourceId, pResp.destId, pResp.packetId, (pResp.hopCount + 1).toByte(), pResp.payload)
                        val aPkt = PacketManager.parsePacket(fwdResp)!!
                        assertEquals(1.toByte(), aPkt.hopCount)
                        senderResume.handleIncomingResumeResponse(
                            FilePacketManager.deserializeFileResumeResponse(aPkt.payload)!!,
                            aPkt.sourceId
                        )
                    }
                    TYPE_FILE_CHUNK -> {
                        val chunk = FilePacketManager.deserializeFileChunk(cPkt.payload)!!
                        val res = FileReceiverStore.processChunk(chunk)
                        if (res == ChunkWriteResult.WRITTEN_NEW) {
                            receiverNewWrites.add(chunk.chunkIndex)
                            val received = FileReceiverStore.getReceivedChunkIndicesSnapshot(chunk.transferId)
                            val done = FileReceiverStore.isTransferComplete(chunk.transferId)
                            receiverMgrAfter.updateChunkProgress(chunk.transferId, received, if (done) "RECEIVED" else "RECEIVING")
                        }
                        if (res == ChunkWriteResult.WRITTEN_NEW || res == ChunkWriteResult.DUPLICATE) {
                            val ackRaw = PacketManager.createPacket(
                                TYPE_FILE_ACK, nodeC, nodeA, seqC.incrementAndGet(), 0,
                                FilePacketManager.serializeFileAck(FileAckPacket(chunk.transferId, chunk.chunkIndex))
                            )
                            val pAck = PacketManager.parsePacket(ackRaw)!!
                            val fwdAck = PacketManager.createPacket(pAck.type, pAck.sourceId, pAck.destId, pAck.packetId, (pAck.hopCount + 1).toByte(), pAck.payload)
                            senderReliability.onAckReceived(FilePacketManager.deserializeFileAck(PacketManager.parsePacket(fwdAck)!!.payload)!!)
                        }
                    }
                }
            }
        }

        senderReliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 150L,
            maxRetries = MAX_FILE_CHUNK_RETRIES,
            onRetransmitChunk = { _, chunk ->
                senderSentChunks.add(chunk.chunkIndex)
                routeAtoBtoC(
                    PacketManager.createPacket(
                        TYPE_FILE_CHUNK, nodeA, nodeC, seqA.incrementAndGet(), 0,
                        FilePacketManager.serializeFileChunk(chunk)
                    )
                )
            },
            onProgressUpdated = { update ->
                senderMgrAfter.updateChunkProgress(
                    update.transferId,
                    update.ackedChunkIndicesSnapshot,
                    if (update.isCompleted) "COMPLETED" else "SENDING"
                )
            }
        )

        senderResume = FileTransferResumeManager(
            fileTransferManager = senderMgrAfter,
            reliabilityManager = senderReliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, chunk ->
                senderSentChunks.add(chunk.chunkIndex)
                routeAtoBtoC(
                    PacketManager.createPacket(
                        TYPE_FILE_CHUNK, nodeA, nodeC, seqA.incrementAndGet(), 0,
                        FilePacketManager.serializeFileChunk(chunk)
                    )
                )
                true
            },
            sendResumeRequestPacket = { _, req ->
                routeAtoBtoC(
                    PacketManager.createPacket(
                        TYPE_FILE_RESUME_REQ, nodeA, nodeC, seqA.incrementAndGet(), 0,
                        FilePacketManager.serializeFileResumeRequest(req)
                    )
                )
                true
            }
        )

        receiverResume = FileTransferResumeManager(
            fileTransferManager = receiverMgrAfter,
            reliabilityManager = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> }),
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )

        // Restore both nodes on startup
        val recvRestore = receiverResume.restoreOnStartup(nodeC, destDirC)
        val sendRestore = senderResume.restoreOnStartup(nodeA, tempFolder.newFolder("node_a_dl"))
        assertEquals(1, recvRestore.restoredInboundCount)
        assertEquals(1, sendRestore.restorableOutboundCount)
        assertEquals(0, sendRestore.needsInterventionOutboundCount)

        // Route discovered to C -> triggers resume
        val sentReqs = senderResume.triggerResumeForPeer(nodeC)
        assertEquals(1, sentReqs)

        delay(100L)

        // ONLY missing chunks (2 and 4) must have been transmitted and written!
        assertEquals(listOf(2, 4), senderSentChunks)
        assertEquals(listOf(2, 4), receiverNewWrites)

        assertEquals(5, senderReliability.getAckedCount(transferId))
        assertEquals(TransferReliabilityStatus.COMPLETED, senderReliability.getTransferStatus(transferId))
        assertTrue(FileReceiverStore.isTransferComplete(transferId))

        val persistedSender = senderDao.getTransferById(transferId)!!
        assertEquals("COMPLETED", persistedSender.status)
        assertEquals(5, persistedSender.transferredChunks)

        val persistedReceiver = receiverDao.getTransferById(transferId)!!
        assertEquals("COMPLETED", persistedReceiver.status)
        assertEquals(5, persistedReceiver.transferredChunks)

        // Verify byte-for-byte reconstructed destination file
        assertArrayEquals(original, destFileC.readBytes())

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 5: DUPLICATE & DELAYED RESUME REQUESTS / RESPONSES
    // -------------------------------------------------------------------------

    @Test
    fun duplicateResumeRequestsAndResponses_handledIdempotently() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-dup-resume"
        val original = ByteArray(512 * 2) { (it % 251).toByte() } // 2 chunks
        val destDir = tempFolder.newFolder("dup_resume_c")

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val sourcePath = "content://docs/dup.bin"
        val sourceAccess = FakeSourceFileAccess().apply { putFile(sourcePath, original) }

        val senderMgr = FileTransferManager(senderDao)
        senderMgr.createOutboundTransfer("dup.bin", original.size.toLong(), nodeA, nodeC, 2, sourcePath, transferId = transferId)
        senderMgr.updateStatus(transferId, "SENDING")

        val receiverMgr = FileTransferManager(receiverDao)
        val destFile = File(destDir, "${transferId}_dup.bin")
        FileReceiverStore.registerInboundTransfer(transferId, "dup.bin", original.size.toLong(), 2, destDir)
        val chunk0 = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).first()
        FileReceiverStore.processChunk(FileChunkPacket(transferId, 0, 2, chunk0.chunkSize, chunk0.payload))
        receiverMgr.createInboundTransfer(transferId, "dup.bin", original.size.toLong(), nodeA, nodeC, 2, destFile.absolutePath)
        receiverMgr.updateChunkProgress(transferId, setOf(0), "RECEIVING")

        val receiverResume = FileTransferResumeManager(
            fileTransferManager = receiverMgr,
            reliabilityManager = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> }),
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )

        // Receiver receives duplicate FILE_RESUME_REQ -> both return consistent snapshot without error
        val req = FileResumeRequestPacket(transferId, 2, original.size.toLong())
        val resp1 = receiverResume.handleIncomingResumeRequest(req, nodeA, nodeC, destDir)!!
        val resp2 = receiverResume.handleIncomingResumeRequest(req, nodeA, nodeC, destDir)!!
        assertEquals(resp1, resp2)
        assertEquals(setOf(0), resp1.receivedChunkIndices)

        val sentChunkCalls = AtomicInteger(0)
        val senderReliability = FileTransferReliabilityManager(this, ackTimeoutMs = 2000L, onRetransmitChunk = { _, _ -> })
        val senderResume = FileTransferResumeManager(
            fileTransferManager = senderMgr,
            reliabilityManager = senderReliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, chunk ->
                assertEquals(1, chunk.chunkIndex)
                sentChunkCalls.incrementAndGet()
                true
            },
            sendResumeRequestPacket = { _, _ -> true },
            resumeRequestCooldownMs = 5000L
        )

        senderResume.restoreOnStartup(nodeA, tempFolder.newFolder("dup_a"))
        assertEquals(1, senderResume.triggerResumeForPeer(nodeC, nowMs = 1000L))
        // Second trigger within cooldown is suppressed
        assertEquals(0, senderResume.triggerResumeForPeer(nodeC, nowMs = 1500L))

        // First resume response triggers sending chunk 1
        assertEquals(ResumeExecutionResult.RESUMED_MISSING_CHUNKS, senderResume.handleIncomingResumeResponse(resp1, nodeC))
        // Duplicate / delayed resume response must be ignored without re-sending chunk 1
        assertEquals(ResumeExecutionResult.IGNORED_DUPLICATE_OR_TERMINATED, senderResume.handleIncomingResumeResponse(resp2, nodeC))
        assertEquals(1, sentChunkCalls.get())

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 6: UNAVAILABLE SOURCE FILES MARKED NEEDS_INTERVENTION
    // -------------------------------------------------------------------------

    @Test
    fun unavailableSourceFile_marksNeedsInterventionAndDoesNotSilentlyRestart() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-missing-src"
        val senderDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        senderMgr.createOutboundTransfer(
            fileName = "deleted.pdf",
            fileSize = 1024L,
            senderId = nodeA,
            receiverId = nodeC,
            totalChunks = 2,
            localFilePath = "content://docs/deleted.pdf",
            transferId = transferId
        )
        senderMgr.updateStatus(transferId, "SENDING")

        val resumeRequestCount = AtomicInteger(0)
        val sourceAccess = FakeSourceFileAccess() // source file is NOT present / unavailable
        val reliability = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> })
        val resumeManager = FileTransferResumeManager(
            fileTransferManager = senderMgr,
            reliabilityManager = reliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ ->
                resumeRequestCount.incrementAndGet()
                true
            }
        )

        val summary = resumeManager.restoreOnStartup(nodeA, tempFolder.newFolder("missing_src_dl"))
        assertEquals(0, summary.restorableOutboundCount)
        assertEquals(1, summary.needsInterventionOutboundCount)
        assertEquals(OutboundResumePhase.NEEDS_INTERVENTION, resumeManager.getOutboundResumePhase(transferId))
        assertEquals("NEEDS_INTERVENTION", senderDao.getTransferById(transferId)!!.status)

        // Triggering resume for peer must NOT send any resume request or restart transfer
        assertEquals(0, resumeManager.triggerResumeForPeer(nodeC))
        assertEquals(0, resumeRequestCount.get())

        reliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 7: MALFORMED RESUME INFORMATION & UNKNOWN TRANSFER IDS
    // -------------------------------------------------------------------------

    @Test
    fun malformedOrMismatchedResumeInfo_andUnknownTransferIdsHandledSafely() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-malformed-check"
        val original = ByteArray(1024) { 7 }

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val sourcePath = "content://docs/valid.bin"
        val sourceAccess = FakeSourceFileAccess().apply { putFile(sourcePath, original) }
        val destDir = tempFolder.newFolder("malformed_dl")

        val senderMgr = FileTransferManager(senderDao)
        senderMgr.createOutboundTransfer("valid.bin", 1024L, nodeA, nodeC, 2, sourcePath, transferId = transferId)
        senderMgr.updateStatus(transferId, "SENDING")

        val receiverMgr = FileTransferManager(receiverDao)
        FileReceiverStore.registerInboundTransfer(transferId, "valid.bin", 1024L, 2, destDir)
        receiverMgr.createInboundTransfer(transferId, "valid.bin", 1024L, nodeA, nodeC, 2, File(destDir, "${transferId}_valid.bin").absolutePath)

        val reliability = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> })
        val resumeMgr = FileTransferResumeManager(
            fileTransferManager = senderMgr,
            reliabilityManager = reliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )
        resumeMgr.restoreOnStartup(nodeA, destDir)

        // Unknown transfer ID at receiver returns RESUME_STATUS_UNKNOWN safely
        val unknownResp = resumeMgr.handleIncomingResumeRequest(
            FileResumeRequestPacket("non-existent-id", 3, 1200L),
            nodeA,
            nodeC,
            destDir
        )
        assertNotNull(unknownResp)
        assertEquals(FileResumeResponsePacket.RESUME_STATUS_UNKNOWN, unknownResp!!.status)

        // Mismatched metadata at receiver returns null (ignored safely without corrupting state)
        val mismatchedReq = resumeMgr.handleIncomingResumeRequest(
            FileResumeRequestPacket(transferId, 99, 99999L),
            nodeA,
            nodeC,
            destDir
        )
        assertNull(mismatchedReq)

        // Sender ignores unknown transferId, wrong peerId, and mismatched totalChunks in response
        assertEquals(
            ResumeExecutionResult.IGNORED_UNKNOWN,
            resumeMgr.handleIncomingResumeResponse(
                FileResumeResponsePacket("unknown-xfer", FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE, 2, setOf(0)),
                nodeC
            )
        )
        assertEquals(
            ResumeExecutionResult.IGNORED_UNKNOWN,
            resumeMgr.handleIncomingResumeResponse(
                FileResumeResponsePacket(transferId, FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE, 2, setOf(0)),
                fromPeerId = 9999
            )
        )
        assertEquals(
            ResumeExecutionResult.IGNORED_MALFORMED,
            resumeMgr.handleIncomingResumeResponse(
                FileResumeResponsePacket(transferId, FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE, 99, setOf(0)),
                nodeC
            )
        )

        FileReceiverStore.clearTransfer(transferId)
        reliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 10: CONCURRENT TRANSFERS REMAIN ISOLATED DURING RESUME
    // -------------------------------------------------------------------------

    @Test
    fun concurrentTransfers_remainIsolatedDuringResume() = runBlocking {
        val nodeA = 1001
        val nodeB = 1002
        val nodeC = 1003

        val data1 = ByteArray(512 * 3) { 0x11.toByte() } // 3 chunks
        val data2 = ByteArray(512 * 3) { 0x22.toByte() } // 3 chunks
        val xfer1 = "xfer-concurrent-1"
        val xfer2 = "xfer-concurrent-2"

        val senderDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        val path1 = "content://docs/f1.bin"
        val path2 = "content://docs/f2.bin"
        val sourceAccess = FakeSourceFileAccess().apply {
            putFile(path1, data1)
            putFile(path2, data2)
        }

        senderMgr.createOutboundTransfer("f1.bin", data1.size.toLong(), nodeA, nodeB, 3, path1, transferId = xfer1)
        senderMgr.updateStatus(xfer1, "SENDING")
        senderMgr.createOutboundTransfer("f2.bin", data2.size.toLong(), nodeA, nodeC, 3, path2, transferId = xfer2)
        senderMgr.updateStatus(xfer2, "SENDING")

        val sentByTransfer = ConcurrentHashMap<String, MutableList<Int>>()
        val reliability = FileTransferReliabilityManager(this, ackTimeoutMs = 2000L, onRetransmitChunk = { _, _ -> })
        val resumeMgr = FileTransferResumeManager(
            fileTransferManager = senderMgr,
            reliabilityManager = reliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, chunk ->
                sentByTransfer.computeIfAbsent(chunk.transferId) { Collections.synchronizedList(mutableListOf()) }
                    .add(chunk.chunkIndex)
                true
            },
            sendResumeRequestPacket = { _, _ -> true }
        )

        resumeMgr.restoreOnStartup(nodeA, tempFolder.newFolder("conc_dl"))

        // xfer1 already received chunks {0, 1} -> only chunk 2 missing
        val res1 = resumeMgr.handleIncomingResumeResponse(
            FileResumeResponsePacket(xfer1, FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE, 3, setOf(0, 1)),
            fromPeerId = nodeB
        )
        // xfer2 already received chunk {2} -> only chunks 0 and 1 missing
        val res2 = resumeMgr.handleIncomingResumeResponse(
            FileResumeResponsePacket(xfer2, FileResumeResponsePacket.RESUME_STATUS_FOUND_INCOMPLETE, 3, setOf(2)),
            fromPeerId = nodeC
        )

        assertEquals(ResumeExecutionResult.RESUMED_MISSING_CHUNKS, res1)
        assertEquals(ResumeExecutionResult.RESUMED_MISSING_CHUNKS, res2)
        assertEquals(listOf(2), sentByTransfer[xfer1])
        assertEquals(listOf(0, 1), sentByTransfer[xfer2])

        // ACK missing chunks independently and verify completion
        reliability.onAckReceived(FileAckPacket(xfer1, 2))
        assertEquals(TransferReliabilityStatus.COMPLETED, reliability.getTransferStatus(xfer1))
        assertEquals(TransferReliabilityStatus.ACTIVE, reliability.getTransferStatus(xfer2))

        reliability.onAckReceived(FileAckPacket(xfer2, 0))
        assertEquals(1 + 1, reliability.getAckedCount(xfer2))
        assertEquals(TransferReliabilityStatus.ACTIVE, reliability.getTransferStatus(xfer2))

        reliability.onAckReceived(FileAckPacket(xfer2, 1))
        assertEquals(TransferReliabilityStatus.COMPLETED, reliability.getTransferStatus(xfer2))

        reliability.cancelAll()
    }

    @Test
    fun receiverRestore_deletedPartialFileOnDiskResetsReceivedChunks() = runBlocking {
        val transferId = "xfer-deleted-disk"
        val destDir = tempFolder.newFolder("deleted_disk")
        val destFile = File(destDir, "${transferId}_lost.bin")

        val receiverDao = FakeFileTransferDao()
        val receiverMgr = FileTransferManager(receiverDao)
        receiverMgr.createInboundTransfer(transferId, "lost.bin", 1024L, 1001, 1002, 2, destFile.absolutePath)
        // DB says chunk 0 was received, but file on disk does NOT exist
        receiverMgr.updateChunkProgress(transferId, setOf(0), "RECEIVING")

        val reliability = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> })
        val resumeMgr = FileTransferResumeManager(
            fileTransferManager = receiverMgr,
            reliabilityManager = reliability,
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )

        resumeMgr.restoreOnStartup(1002, destDir)

        // Because partial file on disk is absent, verified received indices must be empty so sender re-sends
        assertTrue(FileReceiverStore.getReceivedChunkIndicesSnapshot(transferId).isEmpty())
        assertEquals(0, receiverDao.getTransferById(transferId)!!.transferredChunks)

        FileReceiverStore.clearTransfer(transferId)
        reliability.cancelAll()
    }

    @Test
    fun receiverAlreadyCompleteBeforeRestart_completesSenderWithoutResending() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-already-complete"
        val data = ByteArray(512 * 2) { 0x42.toByte() }
        val destDir = tempFolder.newFolder("already_complete")
        val destFile = File(destDir, "${transferId}_done.bin")
        destFile.writeBytes(data)

        val receiverDao = FakeFileTransferDao()
        val receiverMgr = FileTransferManager(receiverDao)
        receiverMgr.createInboundTransfer(transferId, "done.bin", data.size.toLong(), nodeA, nodeC, 2, destFile.absolutePath)
        receiverMgr.updateChunkProgress(transferId, setOf(0, 1), "RECEIVED")

        val senderDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        senderMgr.createOutboundTransfer("done.bin", data.size.toLong(), nodeA, nodeC, 2, "content://docs/done.bin", transferId = transferId)
        senderMgr.updateStatus(transferId, "SENDING")

        val receiverResume = FileTransferResumeManager(
            fileTransferManager = receiverMgr,
            reliabilityManager = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> }),
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true }
        )

        val resp = receiverResume.handleIncomingResumeRequest(
            FileResumeRequestPacket(transferId, 2, data.size.toLong()),
            nodeA,
            nodeC,
            destDir
        )!!
        assertEquals(FileResumeResponsePacket.RESUME_STATUS_ALREADY_COMPLETE, resp.status)

        val sentChunks = AtomicInteger(0)
        val senderReliability = FileTransferReliabilityManager(this, ackTimeoutMs = 2000L, onRetransmitChunk = { _, _ -> })
        val senderResume = FileTransferResumeManager(
            fileTransferManager = senderMgr,
            reliabilityManager = senderReliability,
            sourceFileAccess = FakeSourceFileAccess().apply { putFile("content://docs/done.bin", data) },
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ ->
                sentChunks.incrementAndGet()
                true
            },
            sendResumeRequestPacket = { _, _ -> true }
        )
        senderResume.restoreOnStartup(nodeA, tempFolder.newFolder("already_complete_a"))

        val execResult = senderResume.handleIncomingResumeResponse(resp, nodeC)
        assertEquals(ResumeExecutionResult.COMPLETED_NO_SEND, execResult)
        assertEquals(0, sentChunks.get())
        assertEquals(TransferReliabilityStatus.COMPLETED, senderReliability.getTransferStatus(transferId))
        assertEquals("COMPLETED", senderDao.getTransferById(transferId)!!.status)

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }
}
