package com.example.cappnan

import android.app.Activity
import android.content.ActivityNotFoundException
import android.content.ClipData
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.webkit.MimeTypeMap
import androidx.activity.result.contract.ActivityResultContract
import androidx.activity.result.contract.ActivityResultContracts
import androidx.core.content.FileProvider
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.util.Locale
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

sealed class FileAccessValidationResult {
    data class Valid(val file: File, val mimeType: String) : FileAccessValidationResult()
    data object NotVerified : FileAccessValidationResult()
    data object MissingPath : FileAccessValidationResult()
    data object FileMissing : FileAccessValidationResult()
}

enum class FileLaunchOutcome {
    LAUNCHED,
    NOT_VERIFIED,
    FILE_MISSING,
    NO_APP_AVAILABLE,
    FAILED
}

enum class FileSaveOutcome {
    SAVED,
    CANCELLED,
    NOT_VERIFIED,
    FILE_MISSING,
    INSUFFICIENT_STORAGE,
    DESTINATION_UNAVAILABLE,
    IO_ERROR
}

data class SaveDocumentRequest(
    val transferId: String,
    val suggestedFileName: String,
    val mimeType: String
)

/**
 * ActivityResultContract wrapping ActivityResultContracts.CreateDocument so each Save action
 * can specify the transfer's own MIME type and suggested filename dynamically.
 */
class CreateDocumentForTransferContract : ActivityResultContract<SaveDocumentRequest, Uri?>() {
    override fun createIntent(context: Context, input: SaveDocumentRequest): Intent {
        val docMime = if (input.mimeType.isBlank() || input.mimeType == "*/*") {
            "application/octet-stream"
        } else {
            input.mimeType
        }
        return ActivityResultContracts.CreateDocument(docMime)
            .createIntent(context, input.suggestedFileName)
    }

    override fun parseResult(resultCode: Int, intent: Intent?): Uri? {
        if (resultCode != Activity.RESULT_OK) return null
        return intent?.data
    }
}

/**
 * Associates each active SAF CreateDocument invocation with its exact transferId
 * instead of relying on global UI state or the latest transfer record.
 */
class PendingSaveCoordinator(
    private val pendingRequests: MutableMap<String, String> = ConcurrentHashMap()
) {
    @Volatile
    private var activeToken: String? = null

    fun beginSave(transferId: String): String {
        val token = UUID.randomUUID().toString()
        pendingRequests[token] = transferId
        activeToken = token
        return token
    }

    fun consumeActiveTransferId(): String? {
        val token = activeToken ?: return null
        activeToken = null
        return pendingRequests.remove(token)
    }

    fun peekActiveTransferId(): String? {
        val token = activeToken ?: return null
        return pendingRequests[token]
    }

    fun restoreActiveTransferId(transferId: String?) {
        if (!transferId.isNullOrBlank()) {
            beginSave(transferId)
        }
    }
}

/**
 * Encapsulates secure receiver-side file access (Open, Share, and Save via SAF) for completed
 * and SHA-256-verified transfers. Never exposes raw filesystem paths in Intents.
 */
object ReceivedFileAccessManager {

    const val SAVE_COPY_BUFFER_SIZE = 8192

    private val EXTENSION_MIME_MAP = mapOf(
        "pdf" to "application/pdf",
        "jpg" to "image/jpeg",
        "jpeg" to "image/jpeg",
        "png" to "image/png",
        "gif" to "image/gif",
        "webp" to "image/webp",
        "bmp" to "image/bmp",
        "svg" to "image/svg+xml",
        "txt" to "text/plain",
        "csv" to "text/csv",
        "json" to "application/json",
        "html" to "text/html",
        "htm" to "text/html",
        "xml" to "text/xml",
        "mp3" to "audio/mpeg",
        "wav" to "audio/wav",
        "ogg" to "audio/ogg",
        "mp4" to "video/mp4",
        "mkv" to "video/x-matroska",
        "webm" to "video/webm",
        "zip" to "application/zip",
        "doc" to "application/msword",
        "docx" to "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" to "application/vnd.ms-excel",
        "xlsx" to "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "ppt" to "application/vnd.ms-powerpoint",
        "pptx" to "application/vnd.openxmlformats-officedocument.presentationml.presentation"
    )

    fun isTransferVerifiedAndComplete(transfer: FileTransferEntity): Boolean {
        return transfer.status == "COMPLETED" && transfer.integrityStatus == IntegrityStatus.VERIFIED
    }

    fun resolveMimeType(
        fileName: String,
        persistedMimeType: String?,
        platformExtensionLookup: (String) -> String? = { ext ->
            try {
                MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
            } catch (_: Exception) {
                null
            }
        }
    ): String {
        val trimmed = persistedMimeType?.trim()
        if (!trimmed.isNullOrEmpty() &&
            trimmed != "*/*" &&
            !trimmed.equals("application/octet-stream", ignoreCase = true)
        ) {
            return trimmed
        }

        val dotIdx = fileName.lastIndexOf('.')
        if (dotIdx in 0 until fileName.length - 1) {
            val ext = fileName.substring(dotIdx + 1).lowercase(Locale.ROOT)
            EXTENSION_MIME_MAP[ext]?.let { return it }
            platformExtensionLookup(ext)?.takeIf { it.isNotBlank() }?.let { return it }
        }

        return if (!trimmed.isNullOrEmpty() && trimmed != "*/*") trimmed else "*/*"
    }

    fun validateVerifiedFileForAccess(
        transfer: FileTransferEntity,
        platformExtensionLookup: (String) -> String? = { ext ->
            try {
                MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
            } catch (_: Exception) {
                null
            }
        }
    ): FileAccessValidationResult {
        if (!isTransferVerifiedAndComplete(transfer)) {
            return FileAccessValidationResult.NotVerified
        }
        val path = transfer.localFilePath
        if (path.isNullOrBlank()) {
            return FileAccessValidationResult.MissingPath
        }
        val file = File(path)
        if (!file.exists() || !file.isFile) {
            return FileAccessValidationResult.FileMissing
        }
        val mimeType = resolveMimeType(transfer.fileName, transfer.mimeType, platformExtensionLookup)
        return FileAccessValidationResult.Valid(file = file, mimeType = mimeType)
    }

    fun getFileProviderUri(context: Context, file: File): Uri {
        return FileProvider.getUriForFile(
            context,
            "${context.packageName}.fileprovider",
            file
        )
    }

    fun buildViewChooserIntent(contentUri: Uri, fileName: String, mimeType: String): Intent {
        val viewIntent = Intent(Intent.ACTION_VIEW).apply {
            setDataAndType(contentUri, mimeType)
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
        }
        return Intent.createChooser(viewIntent, "Open $fileName").apply {
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
        }
    }

    fun buildShareChooserIntent(contentUri: Uri, fileName: String, mimeType: String): Intent {
        val shareMime = if (mimeType == "*/*") "application/octet-stream" else mimeType
        val shareIntent = Intent(Intent.ACTION_SEND).apply {
            type = shareMime
            putExtra(Intent.EXTRA_STREAM, contentUri)
            clipData = ClipData.newRawUri(fileName, contentUri)
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
        }
        return Intent.createChooser(shareIntent, "Share $fileName").apply {
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
        }
    }

    fun openVerifiedFile(context: Context, transfer: FileTransferEntity): FileLaunchOutcome {
        return launchValidatedIntent(context, transfer) { uri, valid ->
            buildViewChooserIntent(uri, transfer.fileName, valid.mimeType)
        }
    }

    fun shareVerifiedFile(context: Context, transfer: FileTransferEntity): FileLaunchOutcome {
        return launchValidatedIntent(context, transfer) { uri, valid ->
            buildShareChooserIntent(uri, transfer.fileName, valid.mimeType)
        }
    }

    fun copyStreamWithFixedBuffer(
        input: InputStream,
        output: OutputStream,
        bufferSize: Int = SAVE_COPY_BUFFER_SIZE
    ): Long {
        val buffer = ByteArray(bufferSize)
        var totalCopied = 0L
        var bytesRead: Int
        while (input.read(buffer).also { bytesRead = it } != -1) {
            if (bytesRead > 0) {
                output.write(buffer, 0, bytesRead)
                totalCopied += bytesRead
            }
        }
        output.flush()
        return totalCopied
    }

    /**
     * Copies a verified received file to the user-selected SAF destination URI using streaming I/O.
     * Should be called on Dispatchers.IO. Preserves the original app-private file after saving.
     */
    fun copyVerifiedFileToUri(
        context: Context,
        transfer: FileTransferEntity?,
        destinationUri: Uri?
    ): FileSaveOutcome {
        if (destinationUri == null) return FileSaveOutcome.CANCELLED
        if (transfer == null) return FileSaveOutcome.FILE_MISSING

        val valid = when (val validation = validateVerifiedFileForAccess(transfer)) {
            is FileAccessValidationResult.Valid -> validation
            FileAccessValidationResult.NotVerified -> return FileSaveOutcome.NOT_VERIFIED
            FileAccessValidationResult.MissingPath,
            FileAccessValidationResult.FileMissing -> return FileSaveOutcome.FILE_MISSING
        }

        val sourceUri = try {
            getFileProviderUri(context, valid.file)
        } catch (_: Exception) {
            return FileSaveOutcome.FILE_MISSING
        }

        val resolver = context.contentResolver
        return try {
            val input = resolver.openInputStream(sourceUri) ?: return FileSaveOutcome.FILE_MISSING
            input.use { inStream ->
                val output = resolver.openOutputStream(destinationUri)
                    ?: return FileSaveOutcome.DESTINATION_UNAVAILABLE
                output.use { outStream ->
                    val copied = copyStreamWithFixedBuffer(inStream, outStream)
                    if (copied != valid.file.length()) {
                        FileSaveOutcome.IO_ERROR
                    } else {
                        FileSaveOutcome.SAVED
                    }
                }
            }
        } catch (_: FileNotFoundException) {
            FileSaveOutcome.DESTINATION_UNAVAILABLE
        } catch (_: SecurityException) {
            FileSaveOutcome.DESTINATION_UNAVAILABLE
        } catch (e: IOException) {
            val msg = e.message?.lowercase(Locale.ROOT).orEmpty()
            if (msg.contains("enospc") || msg.contains("no space") || msg.contains("storage")) {
                FileSaveOutcome.INSUFFICIENT_STORAGE
            } else {
                FileSaveOutcome.IO_ERROR
            }
        } catch (_: Exception) {
            FileSaveOutcome.IO_ERROR
        }
    }

    private fun launchValidatedIntent(
        context: Context,
        transfer: FileTransferEntity,
        intentBuilder: (Uri, FileAccessValidationResult.Valid) -> Intent
    ): FileLaunchOutcome {
        val validation = validateVerifiedFileForAccess(transfer)
        val valid = when (validation) {
            is FileAccessValidationResult.Valid -> validation
            FileAccessValidationResult.NotVerified -> return FileLaunchOutcome.NOT_VERIFIED
            FileAccessValidationResult.MissingPath,
            FileAccessValidationResult.FileMissing -> return FileLaunchOutcome.FILE_MISSING
        }

        val contentUri = try {
            getFileProviderUri(context, valid.file)
        } catch (_: Exception) {
            return FileLaunchOutcome.FAILED
        }

        val chooserIntent = intentBuilder(contentUri, valid).apply {
            if (context !is Activity) {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
        }

        return try {
            context.startActivity(chooserIntent)
            FileLaunchOutcome.LAUNCHED
        } catch (_: ActivityNotFoundException) {
            FileLaunchOutcome.NO_APP_AVAILABLE
        } catch (_: Exception) {
            FileLaunchOutcome.FAILED
        }
    }
}
