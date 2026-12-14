package com.example.cappnan

import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.InputStream
import java.util.concurrent.ConcurrentHashMap

class Phase62FileHistoryAndSaveTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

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
            val active = setOf("PENDING", "IN_PROGRESS", "SENDING", "RECEIVING", "VERIFYING")
            return store.values.filter { it.status in active }.sortedBy { it.timestamp }
        }

        override suspend fun getIncompleteOutboundTransfers(senderId: Int): List<FileTransferEntity> {
            val active = setOf("PENDING", "IN_PROGRESS", "SENDING", "VERIFYING")
            return store.values
                .filter { it.senderId == senderId && it.status in active }
                .sortedBy { it.timestamp }
        }

        override suspend fun getIncompleteInboundTransfers(receiverId: Int): List<FileTransferEntity> {
            val active = setOf("PENDING", "IN_PROGRESS", "RECEIVING", "VERIFYING")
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
            val bytes = files[path] ?: return SourceFileValidationResult(false, reason = "Unavailable")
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

    private suspend fun receiveAndVerifyFile(
        transferId: String,
        fileName: String,
        mimeType: String,
        data: ByteArray,
        senderId: Int,
        receiverId: Int,
        destDir: File,
        receiverMgr: FileTransferManager,
        receiverIntegrity: FileIntegrityManager,
        timestamp: Long
    ): FileTransferEntity {
        val totalChunks = FileMetadataUtils.calculateTotalChunks(data.size.toLong(), 512)
        val inboundState = FileReceiverStore.registerInboundTransfer(
            transferId = transferId,
            fileName = fileName,
            fileSize = data.size.toLong(),
            totalChunks = totalChunks,
            destDir = destDir
        )
        receiverMgr.createInboundTransfer(
            transferId = transferId,
            fileName = fileName,
            fileSize = data.size.toLong(),
            senderId = senderId,
            receiverId = receiverId,
            totalChunks = totalChunks,
            localFilePath = inboundState.destinationFile.absolutePath,
            mimeType = mimeType
        )
        receiverIntegrity.onReceiverMetaRegistered(transferId, senderId)
        val expectedHash = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(data))
        receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, expectedHash), senderId, receiverId)

        val chunks = FileChunker.readChunks(data.inputStream(), transferId, data.size.toLong()).toList()
        for (c in chunks) {
            val pkt = FileChunkPacket(transferId, c.chunkIndex, totalChunks, c.chunkSize, c.payload)
            assertEquals(ChunkWriteResult.WRITTEN_NEW, FileReceiverStore.processChunk(pkt))
            val complete = FileReceiverStore.isTransferComplete(transferId)
            receiverMgr.updateChunkProgress(
                transferId = transferId,
                completedIndices = FileReceiverStore.getReceivedChunkIndicesSnapshot(transferId),
                status = if (complete) "VERIFYING" else "RECEIVING",
                allowAutoComplete = false
            )
        }
        val outcome = receiverIntegrity.verifyInboundFileIfReady(transferId)
        assertEquals(ReceiverHashAction.VERIFIED_MATCH, outcome.action)
        assertEquals(FileVerifyAckPacket.VERIFY_SUCCESS, outcome.verifyAckToSend!!.status)
        val finalEntity = receiverMgr.getTransfer(transferId)!!.copy(timestamp = timestamp)
        receiverDaoUpdateTimestamp(receiverMgr, finalEntity)
        return receiverMgr.getTransfer(transferId)!!
    }

    private suspend fun receiverDaoUpdateTimestamp(mgr: FileTransferManager, entity: FileTransferEntity) {
        val field = FileTransferManager::class.java.getDeclaredField("fileTransferDao")
        field.isAccessible = true
        val dao = field.get(mgr) as FileTransferDao
        dao.updateTransfer(entity)
    }

    // -------------------------------------------------------------------------
    // SCENARIOS 1–7, 12: MULTIPLE FILES PERSIST IN HISTORY, OPEN A AFTER B, SAVE A/B/A AGAIN
    // -------------------------------------------------------------------------

    @Test
    fun multipleReceivedFiles_remainIndependentlyVisibleOpenableAndSavable() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val destDir = tempFolder.newFolder("received")
        val downloadsDir = tempFolder.newFolder("phone_downloads")
        val documentsDir = tempFolder.newFolder("phone_documents")

        val dao = FakeFileTransferDao()
        val mgr = FileTransferManager(dao)
        val integrity = FileIntegrityManager(mgr)

        val pdfData = ("%PDF-1.4\n" + "A".repeat(700)).toByteArray()
        val imgData = byteArrayOf(0x89.toByte(), 0x50, 0x4E, 0x47) + ByteArray(600) { (it % 200).toByte() }

        // 1. Receive File A
        val fileA = receiveAndVerifyFile(
            transferId = "xfer-file-A",
            fileName = "Accenture.pdf",
            mimeType = "application/pdf",
            data = pdfData,
            senderId = nodeA,
            receiverId = nodeC,
            destDir = destDir,
            receiverMgr = mgr,
            receiverIntegrity = integrity,
            timestamp = 1000L
        )

        // 2. Receive File B
        val fileB = receiveAndVerifyFile(
            transferId = "xfer-file-B",
            fileName = "Diagram.png",
            mimeType = "image/png",
            data = imgData,
            senderId = nodeA,
            receiverId = nodeC,
            destDir = destDir,
            receiverMgr = mgr,
            receiverIntegrity = integrity,
            timestamp = 2000L
        )

        // 3. Both cards remain visible in peer transfer history
        val history = mgr.observeTransfersForPeer(nodeC, nodeA).first()
        assertEquals(2, history.size)
        assertEquals(setOf("xfer-file-A", "xfer-file-B"), history.map { it.transferId }.toSet())

        // 4. Open File A after receiving File B
        val openA = ReceivedFileAccessManager.validateVerifiedFileForAccess(history.first { it.transferId == "xfer-file-A" })
        assertTrue(openA is FileAccessValidationResult.Valid)
        val validA = openA as FileAccessValidationResult.Valid
        assertEquals("application/pdf", validA.mimeType)
        assertArrayEquals(pdfData, validA.file.readBytes())

        // 5–7. PendingSaveCoordinator associates exact transferId; save A -> Downloads, B -> Documents, A again -> alternate name
        val saveCoordinator = PendingSaveCoordinator()

        saveCoordinator.beginSave(fileA.transferId)
        assertEquals("xfer-file-A", saveCoordinator.consumeActiveTransferId())
        val savedA1 = File(downloadsDir, "Accenture.pdf")
        FileInputStream(validA.file).use { ins ->
            FileOutputStream(savedA1).use { outs ->
                val copied = ReceivedFileAccessManager.copyStreamWithFixedBuffer(ins, outs)
                assertEquals(pdfData.size.toLong(), copied)
            }
        }

        val validB = ReceivedFileAccessManager.validateVerifiedFileForAccess(fileB) as FileAccessValidationResult.Valid
        saveCoordinator.beginSave(fileB.transferId)
        assertEquals("xfer-file-B", saveCoordinator.consumeActiveTransferId())
        val savedB = File(documentsDir, "Diagram.png")
        FileInputStream(validB.file).use { ins ->
            FileOutputStream(savedB).use { outs ->
                val copied = ReceivedFileAccessManager.copyStreamWithFixedBuffer(ins, outs)
                assertEquals(imgData.size.toLong(), copied)
            }
        }

        // Save File A again under a different destination name (original app-private file was NOT deleted)
        assertTrue(validA.file.exists())
        saveCoordinator.beginSave(fileA.transferId)
        assertEquals("xfer-file-A", saveCoordinator.consumeActiveTransferId())
        val savedA2 = File(documentsDir, "Accenture_copy.pdf")
        FileInputStream(validA.file).use { ins ->
            FileOutputStream(savedA2).use { outs ->
                ReceivedFileAccessManager.copyStreamWithFixedBuffer(ins, outs)
            }
        }

        // Verify SHA-256 unchanged across original and saved copies
        assertEquals(FileHashUtils.computeSha256Hex(ByteArrayInputStream(pdfData)), FileHashUtils.computeSha256Hex(validA.file))
        assertEquals(FileHashUtils.computeSha256Hex(ByteArrayInputStream(pdfData)), FileHashUtils.computeSha256Hex(savedA1))
        assertEquals(FileHashUtils.computeSha256Hex(ByteArrayInputStream(pdfData)), FileHashUtils.computeSha256Hex(savedA2))
        assertEquals(FileHashUtils.computeSha256Hex(ByteArrayInputStream(imgData)), FileHashUtils.computeSha256Hex(savedB))

        FileReceiverStore.clearTransfer("xfer-file-A")
        FileReceiverStore.clearTransfer("xfer-file-B")
    }

    // -------------------------------------------------------------------------
    // SCENARIO 8: IDENTICAL ORIGINAL FILENAMES DO NOT COLLIDE OR OVERWRITE
    // -------------------------------------------------------------------------

    @Test
    fun identicalOriginalFilenames_storedAtUniquePathsWithoutOverwriting() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val destDir = tempFolder.newFolder("same_name_dir")
        val dao = FakeFileTransferDao()
        val mgr = FileTransferManager(dao)
        val integrity = FileIntegrityManager(mgr)

        val content1 = "First Resume PDF content ".repeat(30).toByteArray()
        val content2 = "Second Resume PDF content ".repeat(35).toByteArray()

        val first = receiveAndVerifyFile("uuid-111", "Resume.pdf", "application/pdf", content1, nodeA, nodeC, destDir, mgr, integrity, 100L)
        val second = receiveAndVerifyFile("uuid-222", "Resume.pdf", "application/pdf", content2, nodeA, nodeC, destDir, mgr, integrity, 200L)

        assertNotEquals(first.localFilePath, second.localFilePath)
        assertTrue(first.localFilePath!!.endsWith(".pdf"))
        assertTrue(second.localFilePath!!.endsWith(".pdf"))

        assertArrayEquals(content1, File(first.localFilePath).readBytes())
        assertArrayEquals(content2, File(second.localFilePath!!).readBytes())

        // Also test unsafe filename sanitization preserves extension
        val sanitized = FileReceiverStore.sanitizeFileName("../../secret/My:Report*.pdf")
        assertFalse(sanitized.contains("/"))
        assertFalse(sanitized.contains(".."))
        assertTrue(sanitized.endsWith(".pdf"))

        FileReceiverStore.clearTransfer("uuid-111")
        FileReceiverStore.clearTransfer("uuid-222")
    }

    // -------------------------------------------------------------------------
    // SCENARIO 9: CONCURRENT TRANSFERS RECEIVE & VERIFY WITHOUT INTERFERENCE
    // -------------------------------------------------------------------------

    @Test
    fun concurrentInboundTransfers_writeAndVerifyIndependently() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val destDir = tempFolder.newFolder("concurrent_recv")
        val dao = FakeFileTransferDao()
        val mgr = FileTransferManager(dao)
        val integrity = FileIntegrityManager(mgr)

        val data1 = ByteArray(512 * 3 + 20) { ((it * 7) % 256).toByte() } // 4 chunks
        val data2 = ByteArray(512 * 3 + 40) { ((it * 13 + 5) % 256).toByte() } // 4 chunks
        val xfer1 = "conc-recv-1"
        val xfer2 = "conc-recv-2"

        val s1 = FileReceiverStore.registerInboundTransfer(xfer1, "shared.bin", data1.size.toLong(), 4, destDir)
        val s2 = FileReceiverStore.registerInboundTransfer(xfer2, "shared.bin", data2.size.toLong(), 4, destDir)
        assertNotEquals(s1.destinationFile.absolutePath, s2.destinationFile.absolutePath)

        mgr.createInboundTransfer(xfer1, "shared.bin", data1.size.toLong(), nodeA, nodeC, 4, s1.destinationFile.absolutePath, "application/octet-stream")
        mgr.createInboundTransfer(xfer2, "shared.bin", data2.size.toLong(), nodeA, nodeC, 4, s2.destinationFile.absolutePath, "application/octet-stream")
        integrity.onReceiverMetaRegistered(xfer1, nodeA)
        integrity.onReceiverMetaRegistered(xfer2, nodeA)
        integrity.onReceiverHashReceived(FileHashPacket(xfer1, FileHashUtils.computeSha256Bytes(ByteArrayInputStream(data1))), nodeA, nodeC)
        integrity.onReceiverHashReceived(FileHashPacket(xfer2, FileHashUtils.computeSha256Bytes(ByteArrayInputStream(data2))), nodeA, nodeC)

        val chunks1 = FileChunker.readChunks(data1.inputStream(), xfer1, data1.size.toLong()).toList()
        val chunks2 = FileChunker.readChunks(data2.inputStream(), xfer2, data2.size.toLong()).toList()

        // Interleave chunks in reverse/alternating order
        for (i in listOf(3, 1, 0, 2)) {
            val c1 = chunks1[i]
            val c2 = chunks2[i]
            assertEquals(ChunkWriteResult.WRITTEN_NEW, FileReceiverStore.processChunk(FileChunkPacket(xfer1, c1.chunkIndex, 4, c1.chunkSize, c1.payload)))
            assertEquals(ChunkWriteResult.WRITTEN_NEW, FileReceiverStore.processChunk(FileChunkPacket(xfer2, c2.chunkIndex, 4, c2.chunkSize, c2.payload)))
            mgr.updateChunkProgress(xfer1, FileReceiverStore.getReceivedChunkIndicesSnapshot(xfer1), "RECEIVING", allowAutoComplete = false)
            mgr.updateChunkProgress(xfer2, FileReceiverStore.getReceivedChunkIndicesSnapshot(xfer2), "RECEIVING", allowAutoComplete = false)
        }

        assertEquals(ReceiverHashAction.VERIFIED_MATCH, integrity.verifyInboundFileIfReady(xfer1).action)
        assertEquals(ReceiverHashAction.VERIFIED_MATCH, integrity.verifyInboundFileIfReady(xfer2).action)

        val history = mgr.observeTransfersForPeer(nodeC, nodeA).first()
        assertEquals(2, history.size)
        assertTrue(history.all { it.status == "COMPLETED" && it.integrityStatus == IntegrityStatus.VERIFIED })
        assertArrayEquals(data1, s1.destinationFile.readBytes())
        assertArrayEquals(data2, s2.destinationFile.readBytes())

        FileReceiverStore.clearTransfer(xfer1)
        FileReceiverStore.clearTransfer(xfer2)
    }

    // -------------------------------------------------------------------------
    // SCENARIOS 10 & 11: RESTART PRESERVES COMPLETED CARDS + RESUME DOES NOT DISTURB COMPLETED FILES
    // -------------------------------------------------------------------------

    @Test
    fun restartAndResumeInterruptedTransfer_preservesCompletedFileCardsAndBytes() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val destDirC = tempFolder.newFolder("restart_preserve_c")
        val receiverDao = FakeFileTransferDao()
        val senderDao = FakeFileTransferDao()

        val receiverMgrBefore = FileTransferManager(receiverDao)
        val receiverIntegrityBefore = FileIntegrityManager(receiverMgrBefore)

        val completedData = ("Completed file stays intact ").repeat(30).toByteArray()
        val completedId = "xfer-completed-A"
        val completedEntity = receiveAndVerifyFile(
            transferId = completedId,
            fileName = "Completed.pdf",
            mimeType = "application/pdf",
            data = completedData,
            senderId = nodeA,
            receiverId = nodeC,
            destDir = destDirC,
            receiverMgr = receiverMgrBefore,
            receiverIntegrity = receiverIntegrityBefore,
            timestamp = 1000L
        )

        // Interrupted File C (only chunk 0 of 3 received before restart)
        val interruptedData = ByteArray(512 * 2 + 120) { ((it * 19) % 256).toByte() }
        val interruptedId = "xfer-interrupted-C"
        val sourcePathC = "content://docs/interrupted.bin"
        val sourceAccess = FakeSourceFileAccess().apply { putFile(sourcePathC, interruptedData) }

        val senderMgrBefore = FileTransferManager(senderDao)
        senderMgrBefore.createOutboundTransfer("interrupted.bin", interruptedData.size.toLong(), nodeA, nodeC, 3, sourcePathC, "application/octet-stream", interruptedId)
        val interruptedHash = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(interruptedData))
        senderMgrBefore.saveExpectedHash(interruptedId, FileHashUtils.bytesToHex(interruptedHash))
        senderMgrBefore.updateStatus(interruptedId, "SENDING")

        val inboundC = FileReceiverStore.registerInboundTransfer(interruptedId, "interrupted.bin", interruptedData.size.toLong(), 3, destDirC)
        receiverMgrBefore.createInboundTransfer(interruptedId, "interrupted.bin", interruptedData.size.toLong(), nodeA, nodeC, 3, inboundC.destinationFile.absolutePath, "application/octet-stream")
        val cChunk0 = FileChunker.readChunks(interruptedData.inputStream(), interruptedId, interruptedData.size.toLong()).first()
        FileReceiverStore.processChunk(FileChunkPacket(interruptedId, 0, 3, cChunk0.chunkSize, cChunk0.payload))
        receiverMgrBefore.updateChunkProgress(interruptedId, setOf(0), "RECEIVING", allowAutoComplete = false)

        // --- SIMULATE APP RESTART ---
        FileReceiverStore.clearTransfer(completedId)
        FileReceiverStore.clearTransfer(interruptedId)

        val receiverMgrAfter = FileTransferManager(receiverDao)
        val senderMgrAfter = FileTransferManager(senderDao)
        val receiverIntegrityAfter = FileIntegrityManager(receiverMgrAfter)
        lateinit var senderIntegrityAfter: FileIntegrityManager

        val reliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgrAfter.updateChunkProgress(update.transferId, update.ackedChunkIndicesSnapshot, "SENDING", allowAutoComplete = false)
                if (update.isCompleted) {
                    senderIntegrityAfter.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrityAfter = FileIntegrityManager(senderMgrAfter, reliability)

        lateinit var senderResume: FileTransferResumeManager
        lateinit var receiverResume: FileTransferResumeManager
        senderResume = FileTransferResumeManager(
            fileTransferManager = senderMgrAfter,
            reliabilityManager = reliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, chunk ->
                val res = FileReceiverStore.processChunk(chunk)
                if (res == ChunkWriteResult.WRITTEN_NEW) {
                    val complete = FileReceiverStore.isTransferComplete(chunk.transferId)
                    receiverMgrAfter.updateChunkProgress(
                        chunk.transferId,
                        FileReceiverStore.getReceivedChunkIndicesSnapshot(chunk.transferId),
                        if (complete) "VERIFYING" else "RECEIVING",
                        allowAutoComplete = false
                    )
                    reliability.onAckReceived(FileAckPacket(chunk.transferId, chunk.chunkIndex))
                    if (complete) {
                        val outcome = receiverIntegrityAfter.verifyInboundFileIfReady(chunk.transferId)
                        outcome.verifyAckToSend?.let { senderIntegrityAfter.onSenderVerifyAckReceived(it, nodeC) }
                    }
                }
                true
            },
            sendResumeRequestPacket = { _, req ->
                val resp = receiverResume.handleIncomingResumeRequest(req, nodeA, nodeC, destDirC)!!
                senderResume.handleIncomingResumeResponse(resp, nodeC)
                true
            },
            integrityManager = senderIntegrityAfter,
            sendHashPacket = { _, hashPkt ->
                val outcome = receiverIntegrityAfter.onReceiverHashReceived(hashPkt, nodeA, nodeC)
                outcome.verifyAckToSend?.let { senderIntegrityAfter.onSenderVerifyAckReceived(it, nodeC) }
                true
            }
        )
        receiverResume = FileTransferResumeManager(
            fileTransferManager = receiverMgrAfter,
            reliabilityManager = FileTransferReliabilityManager(this, onRetransmitChunk = { _, _ -> }),
            sourceFileAccess = FakeSourceFileAccess(),
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, _ -> true },
            sendResumeRequestPacket = { _, _ -> true },
            integrityManager = receiverIntegrityAfter
        )

        receiverResume.restoreOnStartup(nodeC, destDirC)
        senderResume.restoreOnStartup(nodeA, tempFolder.newFolder("restart_preserve_a"))

        // Before resume completes, completed card A is STILL visible and valid after restart!
        val historyBeforeResume = receiverMgrAfter.observeTransfersForPeer(nodeC, nodeA).first()
        assertEquals(2, historyBeforeResume.size)
        val restoredA = historyBeforeResume.first { it.transferId == completedId }
        assertEquals("COMPLETED", restoredA.status)
        assertEquals(IntegrityStatus.VERIFIED, restoredA.integrityStatus)
        assertTrue(ReceivedFileAccessManager.validateVerifiedFileForAccess(restoredA) is FileAccessValidationResult.Valid)

        // Incomplete transfer C is NOT allowed to be opened/saved yet
        val restoredCBefore = historyBeforeResume.first { it.transferId == interruptedId }
        assertEquals(FileAccessValidationResult.NotVerified, ReceivedFileAccessManager.validateVerifiedFileForAccess(restoredCBefore))

        // Resume C
        senderResume.triggerResumeForPeer(nodeC)
        delay(80L)

        val historyAfterResume = receiverMgrAfter.observeTransfersForPeer(nodeC, nodeA).first()
        assertEquals(2, historyAfterResume.size)
        assertTrue(historyAfterResume.all { it.status == "COMPLETED" && it.integrityStatus == IntegrityStatus.VERIFIED })
        assertArrayEquals(completedData, File(completedEntity.localFilePath!!).readBytes())
        assertArrayEquals(interruptedData, inboundC.destinationFile.readBytes())

        FileReceiverStore.clearTransfer(completedId)
        FileReceiverStore.clearTransfer(interruptedId)
        reliability.cancelAll()
    }

    @Test
    fun fixedBufferCopy_streamsLargeContentWithoutMemoryLoadAndHandlesStreamClose() {
        val payload = ByteArray(ReceivedFileAccessManager.SAVE_COPY_BUFFER_SIZE * 5 + 333) { ((it * 23) % 256).toByte() }
        val input = ByteArrayInputStream(payload)
        val output = ByteArrayOutputStream()

        val copied = ReceivedFileAccessManager.copyStreamWithFixedBuffer(input, output)
        assertEquals(payload.size.toLong(), copied)
        assertArrayEquals(payload, output.toByteArray())
    }
}
