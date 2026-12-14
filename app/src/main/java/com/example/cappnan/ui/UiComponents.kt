package com.example.cappnan.ui

import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.*
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import com.example.cappnan.ChatMessage // Now imports correctly from AppUtils.kt
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.foundation.Image
import androidx.compose.ui.window.Dialog
import com.example.cappnan.generateQrCodeBitmap
import android.util.Size
import androidx.camera.core.CameraSelector
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.ImageProxy
import androidx.camera.core.Preview
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.camera.view.PreviewView
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.content.ContextCompat
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.google.zxing.BinaryBitmap
import com.google.zxing.MultiFormatReader
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.RGBLuminanceSource

// --- SCREEN 1: HOME (FRIEND LIST) ---
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun HomeScreen(
    myId: String,
    myName: String,
    myPublicKey: String, // We now pass the public key to the UI
    friends: List<String>,
    onChatClick: (String) -> Unit,
    onAddFriendClick: () -> Unit
) {
    var showQrDialog by remember { mutableStateOf(false) }

    // This is the specific data format your friend's phone will read
    val qrDataString = "MESH:$myId:$myName:$myPublicKey"

    if (showQrDialog) {
        Dialog(onDismissRequest = { showQrDialog = false }) {
            Card(
                modifier = Modifier.padding(16.dp),
                shape = RoundedCornerShape(16.dp),
                colors = CardDefaults.cardColors(containerColor = Color.White)
            ) {
                Column(
                    modifier = Modifier.padding(24.dp),
                    horizontalAlignment = Alignment.CenterHorizontally
                ) {
                    Text("Scan to add me", fontWeight = FontWeight.Bold, color = Color.Black)
                    Spacer(modifier = Modifier.height(16.dp))

                    // Generate and show the QR Image
                    val qrBitmap = remember { generateQrCodeBitmap(qrDataString) }
                    qrBitmap?.let {
                        Image(
                            bitmap = it.asImageBitmap(),
                            contentDescription = "My QR Code",
                            modifier = Modifier.size(250.dp)
                        )
                    }

                    Spacer(modifier = Modifier.height(16.dp))
                    Button(onClick = { showQrDialog = false }) { Text("Close") }
                }
            }
        }
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("My ID: $myId") },
                actions = {
                    // New Button to show QR Code
                    IconButton(onClick = { showQrDialog = true }) {
                        Icon(Icons.Default.Share, contentDescription = "Show QR Code")
                    }
                },
                colors = TopAppBarDefaults.topAppBarColors(
                    containerColor = MaterialTheme.colorScheme.primaryContainer
                )
            )
        },
        floatingActionButton = {
            FloatingActionButton(onClick = onAddFriendClick) {
                Icon(Icons.Default.Add, contentDescription = "Add Friend")
            }
        }
    ) { padding ->
        if (friends.isEmpty()) {
            Box(modifier = Modifier.fillMaxSize().padding(padding), contentAlignment = Alignment.Center) {
                Text("No friends yet. Click + to add.")
            }
        } else {
            LazyColumn(modifier = Modifier.padding(padding)) {
                items(friends) { name ->
                    FriendItem(name = name, onClick = { onChatClick(name) })
                }
            }
        }
    }
}

// --- SCREEN 2: ADD FRIEND ---


// --- SCREEN 3: CHAT ---
private sealed interface ChatTimelineEntry {
    val timestamp: Long

    data class TextItem(val message: ChatMessage) : ChatTimelineEntry {
        override val timestamp: Long get() = message.timestamp
    }

    data class FileItem(val transfer: com.example.cappnan.FileTransferEntity) : ChatTimelineEntry {
        override val timestamp: Long get() = transfer.timestamp
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun ChatScreen(
    peerName: String,
    messages: List<ChatMessage>,
    onSendMessage: (String) -> Unit,
    onBack: () -> Unit,
    onAttachFileClick: (() -> Unit)? = null,
    selectedFileMetadata: com.example.cappnan.FileMetadata? = null,
    onClearSelectedFile: (() -> Unit)? = null,
    activeFileTransfer: com.example.cappnan.FileTransferEntity? = null,
    isOutboundTransfer: Boolean = false,
    fileTransfers: List<com.example.cappnan.FileTransferEntity> = emptyList(),
    myNodeId: Int = 0,
    onOpenReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null,
    onShareReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null,
    onSaveReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null
) {
    var textState by remember { mutableStateOf("") }
    val listState = rememberLazyListState()

    val effectiveTransfers = remember(fileTransfers, activeFileTransfer) {
        if (fileTransfers.isNotEmpty()) fileTransfers else listOfNotNull(activeFileTransfer)
    }
    val timelineEntries = remember(messages, effectiveTransfers) {
        (messages.map { ChatTimelineEntry.TextItem(it) } +
            effectiveTransfers.map { ChatTimelineEntry.FileItem(it) })
            .sortedBy { it.timestamp }
    }

    LaunchedEffect(timelineEntries.size) {
        if (timelineEntries.isNotEmpty()) listState.animateScrollToItem(timelineEntries.size - 1)
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text(peerName) },
                navigationIcon = { IconButton(onClick = onBack) { Icon(Icons.Default.ArrowBack, null) } }
            )
        }
    ) { padding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(padding)
                .consumeWindowInsets(padding)
                .imePadding()
        ) {
            LazyColumn(modifier = Modifier.weight(1f).padding(8.dp), state = listState) {
                items(
                    count = timelineEntries.size,
                    key = { index ->
                        when (val entry = timelineEntries[index]) {
                            is ChatTimelineEntry.FileItem -> "file_${entry.transfer.transferId}"
                            is ChatTimelineEntry.TextItem -> "msg_${index}_${entry.timestamp}"
                        }
                    }
                ) { index ->
                    when (val entry = timelineEntries[index]) {
                        is ChatTimelineEntry.TextItem -> MessageBubble(entry.message)
                        is ChatTimelineEntry.FileItem -> {
                            val transfer = entry.transfer
                            val isOutbound = if (myNodeId != 0) transfer.senderId == myNodeId else isOutboundTransfer
                            FileTransferHistoryCard(
                                transfer = transfer,
                                isOutbound = isOutbound,
                                onOpenReceivedFile = onOpenReceivedFile,
                                onShareReceivedFile = onShareReceivedFile,
                                onSaveReceivedFile = onSaveReceivedFile
                            )
                        }
                    }
                }
            }

            if (selectedFileMetadata != null) {
                Card(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp, vertical = 4.dp),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)
                ) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(12.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = selectedFileMetadata.fileName,
                                fontWeight = FontWeight.Bold,
                                style = MaterialTheme.typography.bodyMedium
                            )
                            Spacer(modifier = Modifier.height(2.dp))
                            Text(
                                text = "${selectedFileMetadata.fileSize} B • ${selectedFileMetadata.totalChunks} chunks • Status: Ready",
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                        if (onClearSelectedFile != null) {
                            IconButton(onClick = onClearSelectedFile) {
                                Icon(Icons.Default.Close, contentDescription = "Remove file attachment")
                            }
                        }
                    }
                }
            }

            Row(modifier = Modifier.padding(8.dp), verticalAlignment = Alignment.CenterVertically) {
                if (onAttachFileClick != null) {
                    IconButton(onClick = onAttachFileClick) {
                        Icon(
                            Icons.Default.Add,
                            contentDescription = "Attach File",
                            tint = MaterialTheme.colorScheme.primary
                        )
                    }
                }
                TextField(
                    value = textState, onValueChange = { textState = it },
                    modifier = Modifier.weight(1f), placeholder = { Text("Type...") },
                    shape = RoundedCornerShape(24.dp),
                    colors = TextFieldDefaults.colors(focusedIndicatorColor = Color.Transparent, unfocusedIndicatorColor = Color.Transparent)
                )
                val canSend = textState.isNotBlank() || selectedFileMetadata != null
                IconButton(
                    onClick = {
                        if (canSend) {
                            onSendMessage(textState)
                            textState = ""
                        }
                    },
                    enabled = canSend
                ) {
                    Icon(
                        Icons.Default.Send,
                        contentDescription = "Send",
                        tint = if (canSend) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }
        }
    }
}

@Composable
fun FileTransferHistoryCard(
    transfer: com.example.cappnan.FileTransferEntity,
    isOutbound: Boolean,
    onOpenReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null,
    onShareReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null,
    onSaveReceivedFile: ((com.example.cappnan.FileTransferEntity) -> Unit)? = null
) {
    val pct = if (transfer.totalChunks > 0) {
        (transfer.transferredChunks * 100) / transfer.totalChunks
    } else {
        100
    }
    val statusText = when (transfer.status) {
        "PENDING" -> "Pending"
        "SENDING", "IN_PROGRESS" -> "Sending... $pct%"
        "RECEIVING" -> "Receiving... $pct%"
        "VERIFYING" -> "Verifying integrity..."
        "COMPLETED", "RECEIVED" -> if (isOutbound) {
            if (transfer.integrityStatus == com.example.cappnan.IntegrityStatus.VERIFIED) {
                "Delivered & Verified ($pct%)"
            } else {
                "Delivered ($pct%)"
            }
        } else {
            if (transfer.integrityStatus == com.example.cappnan.IntegrityStatus.VERIFIED) {
                "Received & Verified"
            } else {
                "Received"
            }
        }
        "INTEGRITY_FAILED" -> "Integrity check failed"
        "NEEDS_INTERVENTION" -> "Source file unavailable"
        "FAILED" -> "Failed"
        else -> transfer.status
    }

    val resolvedMime = remember(transfer.fileName, transfer.mimeType) {
        com.example.cappnan.ReceivedFileAccessManager.resolveMimeType(transfer.fileName, transfer.mimeType)
    }
    val (badgeLabel, badgeColor) = mimeBadgeInfo(resolvedMime)
    val canOpenShareSave = !isOutbound &&
        com.example.cappnan.ReceivedFileAccessManager.isTransferVerifiedAndComplete(transfer)

    Box(
        modifier = Modifier
            .fillMaxWidth()
            .padding(vertical = 4.dp),
        contentAlignment = if (isOutbound) Alignment.CenterEnd else Alignment.CenterStart
    ) {
        Card(
            modifier = Modifier
                .widthIn(min = 220.dp, max = 310.dp)
                .then(
                    if (canOpenShareSave && onOpenReceivedFile != null) {
                        Modifier.clickable { onOpenReceivedFile(transfer) }
                    } else {
                        Modifier
                    }
                ),
            shape = RoundedCornerShape(12.dp),
            colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)
        ) {
            Column(modifier = Modifier.padding(12.dp)) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Surface(
                        color = badgeColor,
                        shape = RoundedCornerShape(8.dp),
                        modifier = Modifier.size(42.dp)
                    ) {
                        Box(contentAlignment = Alignment.Center) {
                            Text(
                                text = badgeLabel,
                                style = MaterialTheme.typography.labelSmall,
                                fontWeight = FontWeight.Bold,
                                color = Color.White
                            )
                        }
                    }
                    Spacer(modifier = Modifier.width(10.dp))
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = transfer.fileName,
                            fontWeight = FontWeight.Bold,
                            style = MaterialTheme.typography.bodyMedium
                        )
                        Spacer(modifier = Modifier.height(2.dp))
                        Text(
                            text = "${formatReadableSize(transfer.fileSize)} • $resolvedMime",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = "${transfer.transferredChunks}/${transfer.totalChunks} chunks • $statusText",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                if (canOpenShareSave &&
                    (onOpenReceivedFile != null || onShareReceivedFile != null || onSaveReceivedFile != null)
                ) {
                    Spacer(modifier = Modifier.height(6.dp))
                    Row(
                        horizontalArrangement = Arrangement.spacedBy(4.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        if (onOpenReceivedFile != null) {
                            TextButton(onClick = { onOpenReceivedFile(transfer) }) {
                                Text("Open")
                            }
                        }
                        if (onShareReceivedFile != null) {
                            TextButton(onClick = { onShareReceivedFile(transfer) }) {
                                Icon(
                                    Icons.Default.Share,
                                    contentDescription = null,
                                    modifier = Modifier.size(16.dp)
                                )
                                Spacer(modifier = Modifier.width(4.dp))
                                Text("Share")
                            }
                        }
                        if (onSaveReceivedFile != null) {
                            TextButton(onClick = { onSaveReceivedFile(transfer) }) {
                                Text("Save")
                            }
                        }
                    }
                }
            }
        }
    }
}

private fun mimeBadgeInfo(mimeType: String): Pair<String, Color> {
    val lower = mimeType.lowercase(java.util.Locale.ROOT)
    return when {
        lower == "application/pdf" -> "PDF" to Color(0xFFD32F2F)
        lower.startsWith("image/") -> "IMG" to Color(0xFF1976D2)
        lower.startsWith("video/") -> "VID" to Color(0xFF7B1FA2)
        lower.startsWith("audio/") -> "AUD" to Color(0xFFF57C00)
        lower.startsWith("text/") || lower == "application/json" -> "TXT" to Color(0xFF388E3C)
        lower.contains("zip") || lower.contains("compressed") -> "ZIP" to Color(0xFF5D4037)
        else -> "FILE" to Color(0xFF455A64)
    }
}

private fun formatReadableSize(bytes: Long): String {
    return when {
        bytes < 1024L -> "$bytes B"
        bytes < 1024L * 1024L -> String.format(java.util.Locale.US, "%.1f KB", bytes / 1024.0)
        else -> String.format(java.util.Locale.US, "%.1f MB", bytes / (1024.0 * 1024.0))
    }
}

// --- ITEMS ---
@Composable
fun FriendItem(name: String, onClick: () -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth().padding(8.dp).clickable { onClick() },
        elevation = CardDefaults.cardElevation(2.dp)
    ) {
        Row(modifier = Modifier.padding(16.dp), verticalAlignment = Alignment.CenterVertically) {
            Icon(Icons.Default.Person, null, modifier = Modifier.size(40.dp))
            Spacer(modifier = Modifier.width(16.dp))
            Text(name, style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
        }
    }
}



@Composable
fun MessageBubble(message: ChatMessage) {
    val isMe = message.isFromMe
    Box(modifier = Modifier.fillMaxWidth(), contentAlignment = if (isMe) Alignment.CenterEnd else Alignment.CenterStart) {
        Surface(
            color = if (isMe) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.secondaryContainer,
            shape = RoundedCornerShape(8.dp), modifier = Modifier.padding(4.dp).widthIn(max = 280.dp)
        ) {
            Text(message.text, modifier = Modifier.padding(10.dp), color = if (isMe) Color.White else Color.Black)
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun ScanQrScreen(
    onQrScanned: (String) -> Unit,
    onBack: () -> Unit
) {
    val lifecycleOwner = LocalLifecycleOwner.current
    var hasScanned by remember { mutableStateOf(false) }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Scan Friend's QR") },
                navigationIcon = {
                    IconButton(onClick = onBack) { Icon(Icons.Default.ArrowBack, "Back") }
                }
            )
        }
    ) { padding ->
        AndroidView(
            modifier = Modifier.fillMaxSize().padding(padding),
            factory = { context ->
                val previewView = PreviewView(context)
                val cameraProviderFuture = ProcessCameraProvider.getInstance(context)

                cameraProviderFuture.addListener({
                    val cameraProvider = cameraProviderFuture.get()
                    val preview = Preview.Builder().build().also {
                        it.setSurfaceProvider(previewView.surfaceProvider)
                    }

                    val imageAnalysis = ImageAnalysis.Builder()
                        .setTargetResolution(Size(1280, 720))
                        .setBackpressureStrategy(ImageAnalysis.STRATEGY_KEEP_ONLY_LATEST)
                        .build()

                    imageAnalysis.setAnalyzer(ContextCompat.getMainExecutor(context)) { imageProxy ->
                        if (!hasScanned) {
                            val qrResult = scanImage(imageProxy)
                            if (qrResult != null && qrResult.startsWith("MESH:")) {
                                hasScanned = true // Stop scanning once we find a valid code
                                onQrScanned(qrResult)
                            }
                        }
                        imageProxy.close()
                    }

                    try {
                        cameraProvider.unbindAll()
                        cameraProvider.bindToLifecycle(
                            lifecycleOwner, CameraSelector.DEFAULT_BACK_CAMERA, preview, imageAnalysis
                        )
                    } catch (e: Exception) { }
                }, ContextCompat.getMainExecutor(context))
                previewView
            }
        )
    }
}

// Helper function to read the QR Code from the camera frame
// Helper function to read the QR Code from the camera frame
private fun scanImage(imageProxy: ImageProxy): String? {
    return try {
        // toBitmap() automatically fixes camera rotation and row padding!
        val bitmap = imageProxy.toBitmap()
        val intArray = IntArray(bitmap.width * bitmap.height)
        bitmap.getPixels(intArray, 0, bitmap.width, 0, 0, bitmap.width, bitmap.height)

        val source = RGBLuminanceSource(bitmap.width, bitmap.height, intArray)
        val binaryBitmap = BinaryBitmap(HybridBinarizer(source))

        val result = MultiFormatReader().decode(binaryBitmap)
        result.text
    } catch (e: Exception) {
        null // Keep scanning if no QR code is found in this specific frame
    }
}