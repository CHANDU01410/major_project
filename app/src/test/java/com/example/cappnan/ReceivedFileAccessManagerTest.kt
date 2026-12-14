package com.example.cappnan

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class ReceivedFileAccessManagerTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private fun makeTransfer(
        fileName: String,
        localFilePath: String?,
        status: String = "COMPLETED",
        integrityStatus: String = IntegrityStatus.VERIFIED,
        mimeType: String? = null
    ): FileTransferEntity {
        return FileTransferEntity(
            transferId = "xfer-access-001",
            fileName = fileName,
            fileSize = 128L,
            senderId = 1001,
            receiverId = 1002,
            totalChunks = 1,
            transferredChunks = 1,
            status = status,
            localFilePath = localFilePath,
            mimeType = mimeType,
            integrityStatus = integrityStatus
        )
    }

    @Test
    fun openVerifiedPdf_succeedsWithPdfMimeType() {
        val pdfFile = tempFolder.newFile("xfer-access-001_report.pdf").apply {
            writeBytes("%PDF-1.4\n...".toByteArray())
        }

        // Case A: persisted MIME type is application/pdf
        val transferWithMime = makeTransfer(
            fileName = "report.pdf",
            localFilePath = pdfFile.absolutePath,
            mimeType = "application/pdf"
        )
        val res1 = ReceivedFileAccessManager.validateVerifiedFileForAccess(transferWithMime)
        assertTrue(res1 is FileAccessValidationResult.Valid)
        val valid1 = res1 as FileAccessValidationResult.Valid
        assertEquals(pdfFile.absolutePath, valid1.file.absolutePath)
        assertEquals("application/pdf", valid1.mimeType)

        // Case B: persisted MIME type was generic */* or octet-stream -> inferred from .pdf extension
        val transferGenericMime = makeTransfer(
            fileName = "report.pdf",
            localFilePath = pdfFile.absolutePath,
            mimeType = "*/*"
        )
        val res2 = ReceivedFileAccessManager.validateVerifiedFileForAccess(transferGenericMime)
        assertTrue(res2 is FileAccessValidationResult.Valid)
        assertEquals("application/pdf", (res2 as FileAccessValidationResult.Valid).mimeType)
    }

    @Test
    fun openVerifiedImage_succeedsWithImageMimeType() {
        val imgFile = tempFolder.newFile("xfer-access-001_photo.jpg").apply {
            writeBytes(byteArrayOf(0xFF.toByte(), 0xD8.toByte(), 0xFF.toByte()))
        }
        val transfer = makeTransfer(
            fileName = "photo.jpg",
            localFilePath = imgFile.absolutePath,
            mimeType = "image/jpeg"
        )

        val res = ReceivedFileAccessManager.validateVerifiedFileForAccess(transfer)
        assertTrue(res is FileAccessValidationResult.Valid)
        val valid = res as FileAccessValidationResult.Valid
        assertEquals("image/jpeg", valid.mimeType)
        assertEquals(imgFile.absolutePath, valid.file.absolutePath)

        // PNG extension inference when mimeType is null
        val pngFile = tempFolder.newFile("xfer-access-001_pic.png").apply { writeBytes(byteArrayOf(1, 2, 3)) }
        val pngTransfer = makeTransfer(
            fileName = "pic.png",
            localFilePath = pngFile.absolutePath,
            mimeType = null
        )
        val pngRes = ReceivedFileAccessManager.validateVerifiedFileForAccess(pngTransfer)
        assertTrue(pngRes is FileAccessValidationResult.Valid)
        assertEquals("image/png", (pngRes as FileAccessValidationResult.Valid).mimeType)
    }

    @Test
    fun shareVerifiedFile_validatesFileAndResolvesMimeFallback() {
        val binFile = tempFolder.newFile("xfer-access-001_archive.unknownext").apply {
            writeBytes(byteArrayOf(10, 20, 30, 40))
        }
        val transfer = makeTransfer(
            fileName = "archive.unknownext",
            localFilePath = binFile.absolutePath,
            mimeType = "*/*"
        )

        assertTrue(ReceivedFileAccessManager.isTransferVerifiedAndComplete(transfer))
        val res = ReceivedFileAccessManager.validateVerifiedFileForAccess(transfer)
        assertTrue(res is FileAccessValidationResult.Valid)
        assertEquals("*/*", (res as FileAccessValidationResult.Valid).mimeType)
    }

    @Test
    fun incompleteOrUnverifiedTransfer_blockedFromOpeningOrSharing() {
        val realFile = tempFolder.newFile("xfer-access-001_incomplete.pdf").apply {
            writeBytes(byteArrayOf(1, 2, 3, 4))
        }

        val blockedCases = listOf(
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "PENDING", integrityStatus = IntegrityStatus.PENDING),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "RECEIVING", integrityStatus = IntegrityStatus.PENDING),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "VERIFYING", integrityStatus = IntegrityStatus.PENDING),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "FAILED", integrityStatus = IntegrityStatus.PENDING),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "INTEGRITY_FAILED", integrityStatus = IntegrityStatus.MISMATCH),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "COMPLETED", integrityStatus = IntegrityStatus.PENDING),
            makeTransfer("incomplete.pdf", realFile.absolutePath, status = "COMPLETED", integrityStatus = IntegrityStatus.MISMATCH)
        )

        for (transfer in blockedCases) {
            assertFalse(
                "Expected ${transfer.status}/${transfer.integrityStatus} to be blocked",
                ReceivedFileAccessManager.isTransferVerifiedAndComplete(transfer)
            )
            assertEquals(
                FileAccessValidationResult.NotVerified,
                ReceivedFileAccessManager.validateVerifiedFileForAccess(transfer)
            )
        }
    }

    @Test
    fun missingDestinationFileOrBlankPath_returnsMissingErrorSafely() {
        val nonExistentFile = File(tempFolder.root, "does_not_exist.pdf")
        val missingFileTransfer = makeTransfer(
            fileName = "does_not_exist.pdf",
            localFilePath = nonExistentFile.absolutePath,
            status = "COMPLETED",
            integrityStatus = IntegrityStatus.VERIFIED,
            mimeType = "application/pdf"
        )
        assertEquals(
            FileAccessValidationResult.FileMissing,
            ReceivedFileAccessManager.validateVerifiedFileForAccess(missingFileTransfer)
        )

        val blankPathTransfer = makeTransfer(
            fileName = "missing_path.pdf",
            localFilePath = "",
            status = "COMPLETED",
            integrityStatus = IntegrityStatus.VERIFIED,
            mimeType = "application/pdf"
        )
        assertEquals(
            FileAccessValidationResult.MissingPath,
            ReceivedFileAccessManager.validateVerifiedFileForAccess(blankPathTransfer)
        )
    }
}
