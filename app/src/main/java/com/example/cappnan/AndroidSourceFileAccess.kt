package com.example.cappnan

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import java.io.InputStream

/**
 * Android ContentResolver / SAF implementation of SourceFileAccess.
 * Verifies URI readability and metadata consistency before resuming outbound transfers.
 */
class AndroidSourceFileAccess(private val context: Context) : SourceFileAccess {

    override fun validateSourceFile(entity: FileTransferEntity): SourceFileValidationResult {
        val path = entity.localFilePath
        if (path.isNullOrBlank()) {
            return SourceFileValidationResult(isAccessible = false, reason = "Missing local file URI")
        }

        val uri = try {
            Uri.parse(path)
        } catch (_: Exception) {
            return SourceFileValidationResult(isAccessible = false, reason = "Invalid file URI")
        }

        val resolver = context.contentResolver
        var detectedSize = -1L
        var detectedName: String? = null

        try {
            resolver.query(uri, null, null, null, null)?.use { cursor ->
                if (cursor.moveToFirst()) {
                    val nameIdx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                    val sizeIdx = cursor.getColumnIndex(OpenableColumns.SIZE)
                    if (nameIdx != -1 && !cursor.isNull(nameIdx)) {
                        detectedName = cursor.getString(nameIdx)
                    }
                    if (sizeIdx != -1 && !cursor.isNull(sizeIdx)) {
                        detectedSize = cursor.getLong(sizeIdx)
                    }
                }
            }
        } catch (_: Exception) {
            // Fall through to openFileDescriptor / openInputStream verification
        }

        if (detectedSize < 0L) {
            try {
                resolver.openFileDescriptor(uri, "r")?.use { pfd ->
                    if (pfd.statSize >= 0L) {
                        detectedSize = pfd.statSize
                    }
                }
            } catch (_: Exception) {
                // Verify via openInputStream below
            }
        }

        val canOpenStream = try {
            resolver.openInputStream(uri)?.use { true } ?: false
        } catch (_: Exception) {
            false
        }

        if (!canOpenStream) {
            return SourceFileValidationResult(
                isAccessible = false,
                actualFileSize = detectedSize,
                reason = "Source file is no longer accessible"
            )
        }

        if (detectedSize >= 0L && detectedSize != entity.fileSize) {
            return SourceFileValidationResult(
                isAccessible = false,
                actualFileSize = detectedSize,
                reason = "Source file size changed (expected ${entity.fileSize}, found $detectedSize)"
            )
        }

        if (detectedName != null && detectedName != entity.fileName) {
            return SourceFileValidationResult(
                isAccessible = false,
                actualFileSize = detectedSize,
                reason = "Source file name mismatch (expected ${entity.fileName}, found $detectedName)"
            )
        }

        return SourceFileValidationResult(
            isAccessible = true,
            actualFileSize = if (detectedSize >= 0L) detectedSize else entity.fileSize
        )
    }

    override fun openSourceInputStream(entity: FileTransferEntity): InputStream? {
        val path = entity.localFilePath ?: return null
        return try {
            context.contentResolver.openInputStream(Uri.parse(path))
        } catch (_: Exception) {
            null
        }
    }
}
