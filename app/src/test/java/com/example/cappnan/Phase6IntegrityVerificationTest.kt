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
import java.security.MessageDigest
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap

class Phase6IntegrityVerificationTest {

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

    // -------------------------------------------------------------------------
    // TEST 1, 2, 3: SHA-256 KNOWN INPUT, EMPTY FILE, LARGE STREAMING FILE
    // -------------------------------------------------------------------------

    @Test
    fun sha256_knownInputProducesExpectedDigest() {
        // Known NIST SHA-256 test vector for "abc"
        val input = "abc".toByteArray(Charsets.UTF_8)
        val expectedHex = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

        val actualHex = FileHashUtils.computeSha256Hex(ByteArrayInputStream(input))
        assertEquals(64, actualHex.length)
        assertEquals(expectedHex, actualHex)

        val actualBytes = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(input))
        assertEquals(32, actualBytes.size)
        assertTrue(FileHashUtils.constantTimeHexEquals(expectedHex, actualHex))
    }

    @Test
    fun sha256_emptyFileProducesStandardEmptyDigest() {
        // Standard SHA-256("")
        val expectedEmptyHex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        val emptyFile = tempFolder.newFile("empty_file.bin")
        assertEquals(0L, emptyFile.length())

        val hexFromStream = FileHashUtils.computeSha256Hex(ByteArrayInputStream(ByteArray(0)))
        val hexFromFile = FileHashUtils.computeSha256Hex(emptyFile)

        assertEquals(expectedEmptyHex, hexFromStream)
        assertEquals(expectedEmptyHex, hexFromFile)
    }

    @Test
    fun sha256_largeFileStreamingWithoutLoadingWholeFileIntoMemory() {
        // Stream 3 MB deterministically in small reads without allocating a 3 MB array
        val totalBytes = 3 * 1024 * 1024
        val pattern = ByteArray(1024) { ((it * 31 + 7) % 256).toByte() }

        val referenceDigest = MessageDigest.getInstance("SHA-256")
        repeat(totalBytes / pattern.size) {
            referenceDigest.update(pattern)
        }
        val expectedBytes = referenceDigest.digest()

        val streamingInput = object : InputStream() {
            private var remaining = totalBytes
            private var offset = 0

            override fun read(): Int {
                if (remaining <= 0) return -1
                val b = pattern[offset].toInt() and 0xFF
                offset = (offset + 1) % pattern.size
                remaining--
                return b
            }

            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (remaining <= 0) return -1
                val toRead = minOf(len, remaining, pattern.size - offset)
                System.arraycopy(pattern, offset, b, off, toRead)
                offset = (offset + toRead) % pattern.size
                remaining -= toRead
                return toRead
            }
        }

        val actualBytes = FileHashUtils.computeSha256Bytes(streamingInput)
        assertArrayEquals(expectedBytes, actualBytes)
    }

    // -------------------------------------------------------------------------
    // TEST 6 & 7: PACKET SERIALIZATION, MALFORMED PACKETS, INVALID TRANSFER ID
    // -------------------------------------------------------------------------

    @Test
    fun packetFormats_hashAndVerifyAckSerializationAndMalformedRejection() {
        assertEquals(10.toByte(), TYPE_FILE_HASH)
        assertEquals(11.toByte(), TYPE_FILE_VERIFY_ACK)

        val hashBytes = FileHashUtils.computeSha256Bytes(ByteArrayInputStream("test-payload".toByteArray()))
        val hashPacket = FileHashPacket("xfer-hash-01", hashBytes)
        val encodedHash = FilePacketManager.serializeFileHash(hashPacket)
        val decodedHash = FilePacketManager.deserializeFileHash(encodedHash)
        assertEquals(hashPacket, decodedHash)

        // Malformed FILE_HASH packets
        assertNull(FilePacketManager.deserializeFileHash(ByteArray(0)))
        assertNull(FilePacketManager.deserializeFileHash(encodedHash.copyOf(encodedHash.size - 1)))
        assertNull(FilePacketManager.deserializeFileHash(encodedHash + byteArrayOf(0x01)))
        // Zero-length transferId + 32 hash bytes
        assertNull(FilePacketManager.deserializeFileHash(byteArrayOf(0x00, 0x00) + hashBytes))

        val ackSuccess = FileVerifyAckPacket("xfer-hash-01", FileVerifyAckPacket.VERIFY_SUCCESS)
        val encodedAck = FilePacketManager.serializeFileVerifyAck(ackSuccess)
        assertEquals(ackSuccess, FilePacketManager.deserializeFileVerifyAck(encodedAck))

        val ackMismatch = FileVerifyAckPacket("xfer-hash-01", FileVerifyAckPacket.VERIFY_MISMATCH)
        assertEquals(ackMismatch, FilePacketManager.deserializeFileVerifyAck(FilePacketManager.serializeFileVerifyAck(ackMismatch)))

        // Malformed FILE_VERIFY_ACK packets
        assertNull(FilePacketManager.deserializeFileVerifyAck(ByteArray(0)))
        assertNull(FilePacketManager.deserializeFileVerifyAck(encodedAck.copyOf(encodedAck.size - 1)))
        assertNull(FilePacketManager.deserializeFileVerifyAck(encodedAck + byteArrayOf(0x02)))
        val badStatus = encodedAck.copyOf().apply { this[size - 1] = 42.toByte() }
        assertNull(FilePacketManager.deserializeFileVerifyAck(badStatus))
    }

    @Test
    fun invalidTransferId_handledSafelyOnBothSenderAndReceiver() = runBlocking {
        val dao = FakeFileTransferDao()
        val mgr = FileTransferManager(dao)
        val integrity = FileIntegrityManager(mgr)

        val dummyHash = FileHashUtils.computeSha256Bytes(ByteArrayInputStream("data".toByteArray()))
        val recvOutcome = integrity.onReceiverHashReceived(
            FileHashPacket("unknown-transfer-id", dummyHash),
            senderId = 1001,
            receiverId = 1002
        )
        assertEquals(ReceiverHashAction.DEFERRED_NO_TRANSFER, recvOutcome.action)
        assertNull(recvOutcome.verifyAckToSend)
        assertNull(dao.getTransferById("unknown-transfer-id"))

        val verifyAckResult = integrity.onSenderVerifyAckReceived(
            FileVerifyAckPacket("unknown-transfer-id", FileVerifyAckPacket.VERIFY_SUCCESS),
            fromPeerId = 1002
        )
        assertEquals(VerifyAckHandleResult.UNKNOWN_TRANSFER, verifyAckResult)
    }

    // -------------------------------------------------------------------------
    // TEST 4, 5, 11, 12: IDENTICAL VS MODIFIED FILES & COMPLETION GATING
    // -------------------------------------------------------------------------

    @Test
    fun identicalOriginalAndReconstructedFiles_completesOnlyAfterChunksAndVerification() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-identical-e2e"
        val original = ByteArray(512 * 3 + 77) { ((it * 13 + 3) % 256).toByte() }
        val totalChunks = FileMetadataUtils.calculateTotalChunks(original.size.toLong(), 512)
        val destDir = tempFolder.newFolder("e2e_identical_c")

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        val receiverMgr = FileTransferManager(receiverDao)

        senderMgr.createOutboundTransfer("doc.bin", original.size.toLong(), nodeA, nodeC, totalChunks, transferId = transferId)
        senderMgr.updateStatus(transferId, "SENDING")

        val receiverIntegrity = FileIntegrityManager(receiverMgr)
        lateinit var senderIntegrity: FileIntegrityManager

        val senderReliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgr.updateChunkProgress(
                    update.transferId,
                    update.ackedChunkIndicesSnapshot,
                    status = "SENDING",
                    allowAutoComplete = false
                )
                if (update.isCompleted) {
                    senderIntegrity.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrity = FileIntegrityManager(senderMgr, senderReliability)

        // 1. Sender computes SHA-256 and transmits FILE_META + FILE_HASH
        val hashBytes = senderIntegrity.computeAndPersistOutboundHash(transferId, nodeC, ByteArrayInputStream(original))
        assertEquals(FileHashUtils.bytesToHex(hashBytes), senderDao.getTransferById(transferId)!!.expectedSha256)

        FileReceiverStore.registerInboundTransfer(transferId, "doc.bin", original.size.toLong(), totalChunks, destDir)
        receiverMgr.createInboundTransfer(
            transferId, "doc.bin", original.size.toLong(), nodeA, nodeC, totalChunks,
            localFilePath = File(destDir, "${transferId}_doc.bin").absolutePath
        )
        receiverIntegrity.onReceiverMetaRegistered(transferId, nodeA)

        // Receiver stores FILE_HASH before chunks arrive
        val hashOutcome = receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, hashBytes), nodeA, nodeC)
        assertEquals(ReceiverHashAction.STORED_WAITING_FOR_CHUNKS, hashOutcome.action)

        // 2. Transmit chunks and ACKs
        senderReliability.startTransfer(transferId, nodeC, totalChunks)
        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).toList()
        var pendingVerifyAck: FileVerifyAckPacket? = null

        for (chunk in chunks) {
            val pkt = FileChunkPacket(transferId, chunk.chunkIndex, chunk.totalChunks, chunk.chunkSize, chunk.payload)
            senderReliability.trackSentChunk(transferId, pkt)

            assertEquals(ChunkWriteResult.WRITTEN_NEW, FileReceiverStore.processChunk(pkt))
            val isComplete = FileReceiverStore.isTransferComplete(transferId)
            receiverMgr.updateChunkProgress(
                transferId,
                FileReceiverStore.getReceivedChunkIndicesSnapshot(transferId),
                status = if (isComplete) "VERIFYING" else "RECEIVING",
                allowAutoComplete = false
            )
            senderReliability.onAckReceived(FileAckPacket(transferId, chunk.chunkIndex))

            if (isComplete) {
                // Before verification runs, receiver must NOT be COMPLETED yet
                assertEquals("VERIFYING", receiverDao.getTransferById(transferId)!!.status)
                val verifyOutcome = receiverIntegrity.verifyInboundFileIfReady(transferId)
                assertEquals(ReceiverHashAction.VERIFIED_MATCH, verifyOutcome.action)
                pendingVerifyAck = verifyOutcome.verifyAckToSend
            }
        }

        delay(80L)

        // Before FILE_VERIFY_ACK reaches sender, sender must be VERIFYING (NOT COMPLETED!)
        val senderBeforeVerifyAck = senderDao.getTransferById(transferId)!!
        assertEquals("VERIFYING", senderBeforeVerifyAck.status)
        assertEquals(IntegrityStatus.PENDING, senderBeforeVerifyAck.integrityStatus)

        // 3. Deliver FILE_VERIFY_ACK(SUCCESS) to sender
        assertNotNull(pendingVerifyAck)
        assertEquals(FileVerifyAckPacket.VERIFY_SUCCESS, pendingVerifyAck!!.status)
        val ackRes = senderIntegrity.onSenderVerifyAckReceived(pendingVerifyAck, nodeC)
        assertEquals(VerifyAckHandleResult.COMPLETED_VERIFIED, ackRes)

        val finalSender = senderDao.getTransferById(transferId)!!
        assertEquals("COMPLETED", finalSender.status)
        assertEquals(IntegrityStatus.VERIFIED, finalSender.integrityStatus)

        val finalReceiver = receiverDao.getTransferById(transferId)!!
        assertEquals("COMPLETED", finalReceiver.status)
        assertEquals(IntegrityStatus.VERIFIED, finalReceiver.integrityStatus)

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }

    @Test
    fun modifiedReconstructedFile_triggersMismatchAndNeverProducesCompleted() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-tampered-file"
        val original = ByteArray(512 * 2 + 50) { 0x33.toByte() }
        val totalChunks = FileMetadataUtils.calculateTotalChunks(original.size.toLong(), 512)
        val destDir = tempFolder.newFolder("e2e_tampered_c")

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        val receiverMgr = FileTransferManager(receiverDao)

        senderMgr.createOutboundTransfer("tamper.bin", original.size.toLong(), nodeA, nodeC, totalChunks, transferId = transferId)
        val receiverIntegrity = FileIntegrityManager(receiverMgr)
        lateinit var senderIntegrity: FileIntegrityManager
        val senderReliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgr.updateChunkProgress(update.transferId, update.ackedChunkIndicesSnapshot, "SENDING", allowAutoComplete = false)
                if (update.isCompleted) {
                    senderIntegrity.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrity = FileIntegrityManager(senderMgr, senderReliability)

        val hashBytes = senderIntegrity.computeAndPersistOutboundHash(transferId, nodeC, ByteArrayInputStream(original))
        FileReceiverStore.registerInboundTransfer(transferId, "tamper.bin", original.size.toLong(), totalChunks, destDir)
        val destFile = File(destDir, "${transferId}_tamper.bin")
        receiverMgr.createInboundTransfer(transferId, "tamper.bin", original.size.toLong(), nodeA, nodeC, totalChunks, destFile.absolutePath)
        receiverIntegrity.onReceiverMetaRegistered(transferId, nodeA)
        receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, hashBytes), nodeA, nodeC)

        senderReliability.startTransfer(transferId, nodeC, totalChunks)
        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).toList()
        for (chunk in chunks) {
            val pkt = FileChunkPacket(transferId, chunk.chunkIndex, chunk.totalChunks, chunk.chunkSize, chunk.payload)
            senderReliability.trackSentChunk(transferId, pkt)
            FileReceiverStore.processChunk(pkt)
            receiverMgr.updateChunkProgress(transferId, FileReceiverStore.getReceivedChunkIndicesSnapshot(transferId), "RECEIVING", allowAutoComplete = false)
            senderReliability.onAckReceived(FileAckPacket(transferId, chunk.chunkIndex))
        }

        // Tamper 1 byte in reconstructed file on disk before verification
        val bytes = destFile.readBytes()
        bytes[100] = (bytes[100].toInt() xor 0x01).toByte()
        destFile.writeBytes(bytes)

        val verifyOutcome = receiverIntegrity.verifyInboundFileIfReady(transferId)
        assertEquals(ReceiverHashAction.VERIFIED_MISMATCH, verifyOutcome.action)
        assertEquals(FileVerifyAckPacket.VERIFY_MISMATCH, verifyOutcome.verifyAckToSend!!.status)

        val receiverEntity = receiverDao.getTransferById(transferId)!!
        assertEquals("INTEGRITY_FAILED", receiverEntity.status)
        assertEquals(IntegrityStatus.MISMATCH, receiverEntity.integrityStatus)

        delay(60L)

        // Deliver mismatch ACK to sender
        val senderRes = senderIntegrity.onSenderVerifyAckReceived(verifyOutcome.verifyAckToSend, nodeC)
        assertEquals(VerifyAckHandleResult.INTEGRITY_FAILED, senderRes)

        val senderEntity = senderDao.getTransferById(transferId)!!
        assertEquals("INTEGRITY_FAILED", senderEntity.status)
        assertEquals(IntegrityStatus.MISMATCH, senderEntity.integrityStatus)

        // Even if a late progress update occurs, status must NEVER become COMPLETED
        senderMgr.updateChunkProgress(transferId, (0 until totalChunks).toSet(), "COMPLETED", allowAutoComplete = true)
        assertEquals("INTEGRITY_FAILED", senderDao.getTransferById(transferId)!!.status)

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 6b & 8: MISSING HASH WAITING & VERIFY_ACK ARRIVING BEFORE FINAL CHUNK ACK
    // -------------------------------------------------------------------------

    @Test
    fun missingFileHash_keepsReceiverInVerifyingUntilHashArrives() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-hash-after-chunks"
        val original = ByteArray(512 + 100) { 0x55.toByte() }
        val destDir = tempFolder.newFolder("hash_after_chunks")

        val receiverDao = FakeFileTransferDao()
        val receiverMgr = FileTransferManager(receiverDao)
        val receiverIntegrity = FileIntegrityManager(receiverMgr)

        FileReceiverStore.registerInboundTransfer(transferId, "latehash.bin", original.size.toLong(), 2, destDir)
        receiverMgr.createInboundTransfer(transferId, "latehash.bin", original.size.toLong(), nodeA, nodeC, 2, File(destDir, "${transferId}_latehash.bin").absolutePath)
        receiverIntegrity.onReceiverMetaRegistered(transferId, nodeA)

        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).toList()
        for (c in chunks) {
            FileReceiverStore.processChunk(FileChunkPacket(transferId, c.chunkIndex, 2, c.chunkSize, c.payload))
        }
        receiverMgr.updateChunkProgress(transferId, setOf(0, 1), "VERIFYING", allowAutoComplete = false)

        // Attempt verify before FILE_HASH arrived -> must wait, not complete!
        val beforeHash = receiverIntegrity.verifyInboundFileIfReady(transferId)
        assertEquals(ReceiverHashAction.STORED_WAITING_FOR_CHUNKS, beforeHash.action)
        assertNull(beforeHash.verifyAckToSend)
        assertEquals("VERIFYING", receiverDao.getTransferById(transferId)!!.status)

        // Now FILE_HASH arrives -> verification runs immediately and completes!
        val hashBytes = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(original))
        val afterHash = receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, hashBytes), nodeA, nodeC)
        assertEquals(ReceiverHashAction.VERIFIED_MATCH, afterHash.action)
        assertEquals(FileVerifyAckPacket.VERIFY_SUCCESS, afterHash.verifyAckToSend!!.status)
        assertEquals("COMPLETED", receiverDao.getTransferById(transferId)!!.status)
        assertEquals(IntegrityStatus.VERIFIED, receiverDao.getTransferById(transferId)!!.integrityStatus)

        FileReceiverStore.clearTransfer(transferId)
    }

    @Test
    fun verifyAckArrivingBeforeFinalChunkAck_completesOnlyWhenFinalChunkAckArrives() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-early-verify-ack"
        val original = ByteArray(512 * 2) { 0x66.toByte() }

        val senderDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        senderMgr.createOutboundTransfer("early.bin", original.size.toLong(), nodeA, nodeC, 2, transferId = transferId)
        senderMgr.updateStatus(transferId, "SENDING")

        lateinit var senderIntegrity: FileIntegrityManager
        val reliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgr.updateChunkProgress(update.transferId, update.ackedChunkIndicesSnapshot, "SENDING", allowAutoComplete = false)
                if (update.isCompleted) {
                    senderIntegrity.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrity = FileIntegrityManager(senderMgr, reliability)

        senderIntegrity.computeAndPersistOutboundHash(transferId, nodeC, ByteArrayInputStream(original))
        reliability.startTransfer(transferId, nodeC, 2)
        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).toList()
        chunks.forEach {
            reliability.trackSentChunk(transferId, FileChunkPacket(transferId, it.chunkIndex, 2, it.chunkSize, it.payload))
        }

        // Chunk 0 ACK arrives, chunk 1 ACK has NOT arrived yet
        reliability.onAckReceived(FileAckPacket(transferId, 0))
        delay(40L)

        // FILE_VERIFY_ACK(SUCCESS) arrives BEFORE chunk 1 ACK!
        val earlyResult = senderIntegrity.onSenderVerifyAckReceived(
            FileVerifyAckPacket(transferId, FileVerifyAckPacket.VERIFY_SUCCESS),
            fromPeerId = nodeC
        )
        assertEquals(VerifyAckHandleResult.RECORDED_WAITING_FOR_CHUNKS, earlyResult)

        // Must NOT be COMPLETED while chunk 1 is still unACKed!
        val entityMidway = senderDao.getTransferById(transferId)!!
        assertEquals("SENDING", entityMidway.status)
        assertEquals(IntegrityStatus.VERIFIED, entityMidway.integrityStatus)

        // Now final chunk 1 ACK arrives -> BOTH conditions met -> COMPLETED!
        reliability.onAckReceived(FileAckPacket(transferId, 1))
        delay(60L)

        val entityFinal = senderDao.getTransferById(transferId)!!
        assertEquals("COMPLETED", entityFinal.status)
        assertEquals(IntegrityStatus.VERIFIED, entityFinal.integrityStatus)

        reliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 9: INTEGRITY VERIFICATION AFTER PHASE 5 RESUME
    // -------------------------------------------------------------------------

    @Test
    fun integrityVerificationAfterPhase5Resume_verifiesOnlyAfterMissingChunksAndHashAreComplete() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-resume-plus-hash"
        val original = ByteArray(512 * 3 + 120) { ((it * 29 + 1) % 256).toByte() } // 4 chunks
        val totalChunks = 4
        val sourcePath = "content://docs/resume_hash.bin"
        val destDirC = tempFolder.newFolder("resume_hash_c")

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val sourceAccess = FakeSourceFileAccess().apply { putFile(sourcePath, original) }
        val expectedHashBytes = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(original))
        val expectedHashHex = FileHashUtils.bytesToHex(expectedHashBytes)

        // Before restart: A sent chunks 0..1 + hash; C wrote chunks 0..1 & saved hash (or test without hash!)
        // Here: C wrote ALL 2 first chunks (0, 1) WITHOUT having received FILE_HASH yet, and A crashed.
        val senderMgrBefore = FileTransferManager(senderDao)
        senderMgrBefore.createOutboundTransfer("resume_hash.bin", original.size.toLong(), nodeA, nodeC, totalChunks, sourcePath, transferId = transferId)
        senderMgrBefore.saveExpectedHash(transferId, expectedHashHex)
        senderMgrBefore.updateChunkProgress(transferId, setOf(0), "SENDING", allowAutoComplete = false)

        val receiverMgrBefore = FileTransferManager(receiverDao)
        val destFileC = File(destDirC, "${transferId}_resume_hash.bin")
        FileReceiverStore.registerInboundTransfer(transferId, "resume_hash.bin", original.size.toLong(), totalChunks, destDirC)
        val chunks = FileChunker.readChunks(original.inputStream(), transferId, original.size.toLong()).toList()
        for (idx in listOf(0, 1)) {
            FileReceiverStore.processChunk(FileChunkPacket(transferId, idx, totalChunks, chunks[idx].chunkSize, chunks[idx].payload))
        }
        receiverMgrBefore.createInboundTransfer(transferId, "resume_hash.bin", original.size.toLong(), nodeA, nodeC, totalChunks, destFileC.absolutePath)
        receiverMgrBefore.updateChunkProgress(transferId, setOf(0, 1), "RECEIVING", allowAutoComplete = false)

        // --- SIMULATE RESTART ---
        FileReceiverStore.clearTransfer(transferId)

        val senderMgrAfter = FileTransferManager(senderDao)
        val receiverMgrAfter = FileTransferManager(receiverDao)

        lateinit var senderIntegrity: FileIntegrityManager
        val receiverIntegrity = FileIntegrityManager(receiverMgrAfter)
        lateinit var senderResume: FileTransferResumeManager
        lateinit var receiverResume: FileTransferResumeManager

        val senderReliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgrAfter.updateChunkProgress(update.transferId, update.ackedChunkIndicesSnapshot, "SENDING", allowAutoComplete = false)
                if (update.isCompleted) {
                    senderIntegrity.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrity = FileIntegrityManager(senderMgrAfter, senderReliability)

        val sentChunkIndices = Collections.synchronizedList(mutableListOf<Int>())

        senderResume = FileTransferResumeManager(
            fileTransferManager = senderMgrAfter,
            reliabilityManager = senderReliability,
            sourceFileAccess = sourceAccess,
            sendMetaPacket = { _, _ -> true },
            sendChunkPacket = { _, chunk ->
                sentChunkIndices.add(chunk.chunkIndex)
                val res = FileReceiverStore.processChunk(chunk)
                if (res == ChunkWriteResult.WRITTEN_NEW) {
                    val complete = FileReceiverStore.isTransferComplete(chunk.transferId)
                    receiverMgrAfter.updateChunkProgress(
                        chunk.transferId,
                        FileReceiverStore.getReceivedChunkIndicesSnapshot(chunk.transferId),
                        if (complete) "VERIFYING" else "RECEIVING",
                        allowAutoComplete = false
                    )
                    senderReliability.onAckReceived(FileAckPacket(chunk.transferId, chunk.chunkIndex))
                    if (complete) {
                        val outcome = receiverIntegrity.verifyInboundFileIfReady(chunk.transferId)
                        outcome.verifyAckToSend?.let { verifyAck ->
                            senderIntegrity.onSenderVerifyAckReceived(verifyAck, nodeC)
                        }
                    }
                }
                true
            },
            sendResumeRequestPacket = { _, req ->
                val resp = receiverResume.handleIncomingResumeRequest(req, nodeA, nodeC, destDirC)!!
                senderResume.handleIncomingResumeResponse(resp, nodeC)
                true
            },
            integrityManager = senderIntegrity,
            sendHashPacket = { _, hashPkt ->
                val outcome = receiverIntegrity.onReceiverHashReceived(hashPkt, nodeA, nodeC)
                outcome.verifyAckToSend?.let { verifyAck ->
                    senderIntegrity.onSenderVerifyAckReceived(verifyAck, nodeC)
                }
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
            integrityManager = receiverIntegrity
        )

        receiverResume.restoreOnStartup(nodeC, destDirC)
        senderResume.restoreOnStartup(nodeA, tempFolder.newFolder("resume_hash_a"))

        senderResume.triggerResumeForPeer(nodeC)
        delay(100L)

        // Only missing chunks (2, 3) were sent, FILE_HASH was sent during resume, and both sides verified & completed
        assertEquals(listOf(2, 3), sentChunkIndices)
        assertEquals("COMPLETED", senderDao.getTransferById(transferId)!!.status)
        assertEquals(IntegrityStatus.VERIFIED, senderDao.getTransferById(transferId)!!.integrityStatus)
        assertEquals("COMPLETED", receiverDao.getTransferById(transferId)!!.status)
        assertEquals(IntegrityStatus.VERIFIED, receiverDao.getTransferById(transferId)!!.integrityStatus)
        assertArrayEquals(original, destFileC.readBytes())

        FileReceiverStore.clearTransfer(transferId)
        senderReliability.cancelAll()
    }

    // -------------------------------------------------------------------------
    // TEST 10: CONCURRENT TRANSFERS ISOLATED DURING VERIFICATION
    // -------------------------------------------------------------------------

    @Test
    fun concurrentTransfers_verificationIsolatedAcrossTransfers() = runBlocking {
        val nodeA = 1001
        val nodeB = 1002
        val nodeC = 1003
        val dataA = ByteArray(512 * 2) { 0x1A.toByte() }
        val dataB = ByteArray(512 * 2) { 0x2B.toByte() }
        val xferA = "xfer-conc-verify-A"
        val xferB = "xfer-conc-verify-B"
        val dir = tempFolder.newFolder("conc_verify")

        val senderDao = FakeFileTransferDao()
        val receiverDao = FakeFileTransferDao()
        val senderMgr = FileTransferManager(senderDao)
        val receiverMgr = FileTransferManager(receiverDao)

        senderMgr.createOutboundTransfer("a.bin", dataA.size.toLong(), nodeA, nodeB, 2, transferId = xferA)
        senderMgr.createOutboundTransfer("b.bin", dataB.size.toLong(), nodeA, nodeC, 2, transferId = xferB)
        senderMgr.updateStatus(xferA, "SENDING")
        senderMgr.updateStatus(xferB, "SENDING")

        val receiverIntegrity = FileIntegrityManager(receiverMgr)
        lateinit var senderIntegrity: FileIntegrityManager
        val reliability = FileTransferReliabilityManager(
            scope = this,
            ackTimeoutMs = 2000L,
            onRetransmitChunk = { _, _ -> },
            onProgressUpdated = { update ->
                senderMgr.updateChunkProgress(update.transferId, update.ackedChunkIndicesSnapshot, "SENDING", allowAutoComplete = false)
                if (update.isCompleted) {
                    senderIntegrity.onSenderAllChunksAcked(update.transferId)
                }
            }
        )
        senderIntegrity = FileIntegrityManager(senderMgr, reliability)

        val hashA = senderIntegrity.computeAndPersistOutboundHash(xferA, nodeB, ByteArrayInputStream(dataA))
        val hashB = senderIntegrity.computeAndPersistOutboundHash(xferB, nodeC, ByteArrayInputStream(dataB))

        FileReceiverStore.registerInboundTransfer(xferA, "a.bin", dataA.size.toLong(), 2, dir)
        FileReceiverStore.registerInboundTransfer(xferB, "b.bin", dataB.size.toLong(), 2, dir)
        val fileA = File(dir, "${xferA}_a.bin")
        val fileB = File(dir, "${xferB}_b.bin")
        receiverMgr.createInboundTransfer(xferA, "a.bin", dataA.size.toLong(), nodeA, nodeB, 2, fileA.absolutePath)
        receiverMgr.createInboundTransfer(xferB, "b.bin", dataB.size.toLong(), nodeA, nodeC, 2, fileB.absolutePath)
        receiverIntegrity.onReceiverMetaRegistered(xferA, nodeA)
        receiverIntegrity.onReceiverMetaRegistered(xferB, nodeA)
        receiverIntegrity.onReceiverHashReceived(FileHashPacket(xferA, hashA), nodeA, nodeB)
        receiverIntegrity.onReceiverHashReceived(FileHashPacket(xferB, hashB), nodeA, nodeC)

        reliability.startTransfer(xferA, nodeB, 2)
        reliability.startTransfer(xferB, nodeC, 2)

        FileChunker.readChunks(dataA.inputStream(), xferA, dataA.size.toLong()).forEach {
            val pkt = FileChunkPacket(xferA, it.chunkIndex, 2, it.chunkSize, it.payload)
            reliability.trackSentChunk(xferA, pkt)
            FileReceiverStore.processChunk(pkt)
            reliability.onAckReceived(FileAckPacket(xferA, it.chunkIndex))
        }
        FileChunker.readChunks(dataB.inputStream(), xferB, dataB.size.toLong()).forEach {
            val pkt = FileChunkPacket(xferB, it.chunkIndex, 2, it.chunkSize, it.payload)
            reliability.trackSentChunk(xferB, pkt)
            FileReceiverStore.processChunk(pkt)
            reliability.onAckReceived(FileAckPacket(xferB, it.chunkIndex))
        }

        // Corrupt ONLY transfer B on disk
        val tamperedB = fileB.readBytes()
        tamperedB[0] = (tamperedB[0].toInt() xor 0xFF).toByte()
        fileB.writeBytes(tamperedB)

        val outA = receiverIntegrity.verifyInboundFileIfReady(xferA)
        val outB = receiverIntegrity.verifyInboundFileIfReady(xferB)
        delay(60L)

        senderIntegrity.onSenderVerifyAckReceived(outA.verifyAckToSend!!, nodeB)
        senderIntegrity.onSenderVerifyAckReceived(outB.verifyAckToSend!!, nodeC)

        assertEquals("COMPLETED", senderDao.getTransferById(xferA)!!.status)
        assertEquals(IntegrityStatus.VERIFIED, senderDao.getTransferById(xferA)!!.integrityStatus)

        assertEquals("INTEGRITY_FAILED", senderDao.getTransferById(xferB)!!.status)
        assertEquals(IntegrityStatus.MISMATCH, senderDao.getTransferById(xferB)!!.integrityStatus)

        FileReceiverStore.clearTransfer(xferA)
        FileReceiverStore.clearTransfer(xferB)
        reliability.cancelAll()
    }

    @Test
    fun emptyFileTransfer_completesAndVerifiesViaStreamingSha256() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-empty-e2e"
        val dir = tempFolder.newFolder("empty_e2e")

        val receiverDao = FakeFileTransferDao()
        val receiverMgr = FileTransferManager(receiverDao)
        val receiverIntegrity = FileIntegrityManager(receiverMgr)

        val emptyHash = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(ByteArray(0)))
        FileReceiverStore.registerInboundTransfer(transferId, "empty.txt", 0L, 0, dir)
        receiverMgr.createInboundTransfer(
            transferId, "empty.txt", 0L, nodeA, nodeC, 0,
            localFilePath = File(dir, "${transferId}_empty.txt").absolutePath
        )
        receiverIntegrity.onReceiverMetaRegistered(transferId, nodeA)

        val outcome = receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, emptyHash), nodeA, nodeC)
        assertEquals(ReceiverHashAction.VERIFIED_MATCH, outcome.action)
        assertEquals(FileVerifyAckPacket.VERIFY_SUCCESS, outcome.verifyAckToSend!!.status)
        assertEquals("COMPLETED", receiverDao.getTransferById(transferId)!!.status)
        assertEquals(IntegrityStatus.VERIFIED, receiverDao.getTransferById(transferId)!!.integrityStatus)

        FileReceiverStore.clearTransfer(transferId)
    }

    @Test
    fun earlyFileHashBeforeFileMeta_verifiesAndCompletes() = runBlocking {
        val nodeA = 1001
        val nodeC = 1003
        val transferId = "xfer-early-hash"
        val payload = "Early hash payload".toByteArray(Charsets.UTF_8)
        val dir = tempFolder.newFolder("early_hash")

        val receiverDao = FakeFileTransferDao()
        val receiverMgr = FileTransferManager(receiverDao)
        val receiverIntegrity = FileIntegrityManager(receiverMgr)

        val expectedHash = FileHashUtils.computeSha256Bytes(ByteArrayInputStream(payload))

        // FILE_HASH arrives BEFORE FILE_META
        val earlyOutcome = receiverIntegrity.onReceiverHashReceived(FileHashPacket(transferId, expectedHash), nodeA, nodeC)
        assertEquals(ReceiverHashAction.DEFERRED_NO_TRANSFER, earlyOutcome.action)

        // Now FILE_META arrives
        FileReceiverStore.registerInboundTransfer(transferId, "early.txt", payload.size.toLong(), 1, dir)
        receiverMgr.createInboundTransfer(
            transferId, "early.txt", payload.size.toLong(), nodeA, nodeC, 1,
            localFilePath = File(dir, "${transferId}_early.txt").absolutePath
        )
        receiverIntegrity.onReceiverMetaRegistered(transferId, nodeA)
        assertEquals(FileHashUtils.bytesToHex(expectedHash), receiverDao.getTransferById(transferId)!!.expectedSha256)

        // Single chunk arrives -> verifies immediately against early hash
        FileReceiverStore.processChunk(FileChunkPacket(transferId, 0, 1, payload.size, payload))
        receiverMgr.updateChunkProgress(transferId, setOf(0), "VERIFYING", allowAutoComplete = false)
        val verifyOutcome = receiverIntegrity.verifyInboundFileIfReady(transferId)
        assertEquals(ReceiverHashAction.VERIFIED_MATCH, verifyOutcome.action)
        assertEquals(FileVerifyAckPacket.VERIFY_SUCCESS, verifyOutcome.verifyAckToSend!!.status)
        assertEquals("COMPLETED", receiverDao.getTransferById(transferId)!!.status)

        FileReceiverStore.clearTransfer(transferId)
    }
}
