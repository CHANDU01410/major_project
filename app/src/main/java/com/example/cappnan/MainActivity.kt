package com.example.cappnan

import android.Manifest
import android.content.Context
import android.content.SharedPreferences
import android.content.pm.PackageManager
import android.net.wifi.aware.*
import android.os.Build
import android.os.Bundle
import android.util.Log
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import androidx.lifecycle.lifecycleScope
import androidx.navigation.compose.NavHost
import androidx.navigation.compose.composable
import androidx.navigation.compose.rememberNavController
import com.example.cappnan.ui.ChatScreen
import com.example.cappnan.ui.HomeScreen
import com.example.cappnan.ui.theme.CAppNANTheme
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

// --- CONSTANTS ---
private const val AWARE_SERVICE_NAME = "MyAwareService"
private const val TAG = "AwareDebug"

class MainActivity : ComponentActivity() {

    private var wifiAwareManager: WifiAwareManager? = null
    private var wifiAwareSession: WifiAwareSession? = null
    private var publishSessionRef: PublishDiscoverySession? = null
    private var subscribeSessionRef: SubscribeDiscoverySession? = null

    // IDENTITY
    private var myId: String = ""
    private var myNodeId: Int = 0
    private var myName: String = ""
    private lateinit var myPrivateKey: java.security.PrivateKey

    // --- DATABASE ---
    private lateinit var db: AppDatabase

    // UI & CONNECTION STATE
    private val activeConnections = mutableStateMapOf<Int, PeerConnection>() // Maps NodeID -> Active Wi-Fi Connection
    private var currentChatTarget: String? = null

    // AODV STATE
    private val routingTable = ConcurrentHashMap<Int, RouteEntry>()
    private val seenPackets: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val messageBuffer = mutableMapOf<Int, MutableList<String>>()
    private val packetSequenceNumber = AtomicInteger(0)

    // FILE TRANSFER STATE (PHASE 2-6.2)
    private lateinit var fileIoDispatcher: ExecutorCoroutineDispatcher
    private lateinit var fileTransferReliabilityManager: FileTransferReliabilityManager
    private lateinit var fileIntegrityManager: FileIntegrityManager
    private lateinit var fileTransferResumeManager: FileTransferResumeManager
    private val pendingSaveCoordinator = PendingSaveCoordinator()
    private var selectedFileMetadataState by mutableStateOf<FileMetadata?>(null)
    private var pendingFileTransferEntityState by mutableStateOf<FileTransferEntity?>(null)

    private fun nextPacketId(): Int = packetSequenceNumber.incrementAndGet()

    private val saveFileLauncher = registerForActivityResult(CreateDocumentForTransferContract()) { destinationUri ->
        val transferId = pendingSaveCoordinator.consumeActiveTransferId()
        if (destinationUri == null || transferId == null) {
            return@registerForActivityResult
        }
        lifecycleScope.launch(Dispatchers.IO) {
            val transfer = db.fileTransferDao().getTransferById(transferId)
            val outcome = ReceivedFileAccessManager.copyVerifiedFileToUri(
                context = this@MainActivity,
                transfer = transfer,
                destinationUri = destinationUri
            )
            runOnUiThread {
                when (outcome) {
                    FileSaveOutcome.SAVED ->
                        Toast.makeText(this@MainActivity, "Saved ${transfer?.fileName ?: "file"}", Toast.LENGTH_SHORT).show()
                    FileSaveOutcome.CANCELLED -> Unit
                    FileSaveOutcome.NOT_VERIFIED ->
                        Toast.makeText(this@MainActivity, "File must be received and SHA-256 verified before saving.", Toast.LENGTH_SHORT).show()
                    FileSaveOutcome.FILE_MISSING ->
                        Toast.makeText(this@MainActivity, "Received file is no longer available on disk.", Toast.LENGTH_LONG).show()
                    FileSaveOutcome.INSUFFICIENT_STORAGE ->
                        Toast.makeText(this@MainActivity, "Insufficient storage to save ${transfer?.fileName ?: "file"}.", Toast.LENGTH_LONG).show()
                    FileSaveOutcome.DESTINATION_UNAVAILABLE,
                    FileSaveOutcome.IO_ERROR ->
                        Toast.makeText(this@MainActivity, "Failed to save ${transfer?.fileName ?: "file"}.", Toast.LENGTH_LONG).show()
                }
            }
        }
    }

    private val selectFileLauncher = registerForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) {
            try {
                contentResolver.takePersistableUriPermission(
                    uri,
                    android.content.Intent.FLAG_GRANT_READ_URI_PERMISSION
                )
            } catch (_: Exception) {
                // Provider may not support persistable permissions; resume validator checks access safely
            }
            val metadata = FileMetadataUtils.extractMetadata(this, uri)
            if (metadata != null) {
                selectedFileMetadataState = metadata
                val targetName = currentChatTarget ?: ""
                val targetId = extractIdFromName(targetName)
                if (targetId != 0) {
                    lifecycleScope.launch(Dispatchers.IO) {
                        val fileTransferManager = FileTransferManager(db.fileTransferDao())
                        val transfer = fileTransferManager.createOutboundTransfer(
                            fileName = metadata.fileName,
                            fileSize = metadata.fileSize,
                            senderId = myNodeId,
                            receiverId = targetId,
                            totalChunks = metadata.totalChunks,
                            localFilePath = metadata.contentUri,
                            mimeType = metadata.mimeType
                        )
                        pendingFileTransferEntityState = transfer
                    }
                }
            }
        }
    }

    private val requestPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) { if (it.all { p -> p.value }) attachToWifiAware() }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        pendingSaveCoordinator.restoreActiveTransferId(savedInstanceState?.getString("PENDING_SAVE_TRANSFER_ID"))

        // 1. INIT DATABASE & FILE TRANSFER RELIABILITY
        db = AppDatabase.getDatabase(this)
        fileIoDispatcher = Executors.newSingleThreadExecutor().asCoroutineDispatcher()
        fileTransferReliabilityManager = FileTransferReliabilityManager(
            scope = lifecycleScope,
            ackTimeoutMs = FILE_ACK_TIMEOUT_MS,
            maxRetries = MAX_FILE_CHUNK_RETRIES,
            onRetransmitChunk = { targetId, chunkPacket ->
                withContext(Dispatchers.IO) {
                    sendSingleFileChunk(targetId, chunkPacket)
                }
            },
            onProgressUpdated = { update ->
                withContext(Dispatchers.IO) {
                    val fileTransferManager = FileTransferManager(db.fileTransferDao())
                    fileTransferManager.updateChunkProgress(
                        transferId = update.transferId,
                        completedIndices = update.ackedChunkIndicesSnapshot,
                        status = "SENDING",
                        allowAutoComplete = false
                    )
                }
                if (update.isCompleted && ::fileIntegrityManager.isInitialized) {
                    fileIntegrityManager.onSenderAllChunksAcked(update.transferId)
                }
            },
            onTransferFailed = { transferId, failedChunkIndex ->
                withContext(Dispatchers.IO) {
                    val fileTransferManager = FileTransferManager(db.fileTransferDao())
                    fileTransferManager.updateStatus(transferId, "FAILED")
                }
                if (::fileTransferResumeManager.isInitialized) {
                    fileTransferResumeManager.onOutboundTransferTerminal(transferId, completed = false)
                }
                Log.e(TAG, "File transfer $transferId failed at chunk $failedChunkIndex after $MAX_FILE_CHUNK_RETRIES retries")
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "File transfer failed (chunk $failedChunkIndex)", Toast.LENGTH_LONG).show()
                }
            }
        )

        // 2. GENERATE ID & CRYPTO KEYS ON FIRST LAUNCH
        val prefs: SharedPreferences = getSharedPreferences("AppPrefs", MODE_PRIVATE)
        var storedId = prefs.getString("MY_ID", null)
        var storedPubKey = prefs.getString("MY_PUB_KEY", null)
        var storedPrivKey = prefs.getString("MY_PRIV_KEY", null)

        if (storedId == null || storedPubKey == null || storedPrivKey == null) {
            storedId = kotlin.random.Random.nextInt(1000, 9999).toString()
            val keyPair = CryptoManager.generateECCKeyPair()
            storedPubKey = CryptoManager.encodeKeyToBase64(keyPair.public)
            storedPrivKey = CryptoManager.encodeKeyToBase64(keyPair.private)

            prefs.edit()
                .putString("MY_ID", storedId)
                .putString("MY_PUB_KEY", storedPubKey)
                .putString("MY_PRIV_KEY", storedPrivKey)
                .apply()
        }

        myId = storedId
        myNodeId = myId.toInt()
        myPrivateKey = CryptoManager.decodeBase64ToPrivateKey(storedPrivKey!!)

        // 2b. INIT PHASE 6 INTEGRITY MANAGER, PHASE 5 RESUME MANAGER, AND RESTORE PERSISTED STATE
        val downloadsDir = getExternalFilesDir(android.os.Environment.DIRECTORY_DOWNLOADS) ?: cacheDir
        fileIntegrityManager = FileIntegrityManager(
            fileTransferManager = FileTransferManager(db.fileTransferDao()),
            reliabilityManager = fileTransferReliabilityManager,
            onSenderCompleted = { transferId ->
                if (::fileTransferResumeManager.isInitialized) {
                    fileTransferResumeManager.onOutboundTransferTerminal(transferId, completed = true)
                }
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "File verified and delivered!", Toast.LENGTH_SHORT).show()
                }
            },
            onSenderIntegrityFailed = { transferId ->
                if (::fileTransferResumeManager.isInitialized) {
                    fileTransferResumeManager.onOutboundTransferTerminal(transferId, completed = false)
                }
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "File integrity verification failed!", Toast.LENGTH_LONG).show()
                }
            },
            onReceiverVerified = { _ ->
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "File received and SHA-256 verified!", Toast.LENGTH_LONG).show()
                }
            },
            onReceiverIntegrityFailed = { _ ->
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "Received file integrity mismatch!", Toast.LENGTH_LONG).show()
                }
            }
        )
        fileTransferResumeManager = FileTransferResumeManager(
            fileTransferManager = FileTransferManager(db.fileTransferDao()),
            reliabilityManager = fileTransferReliabilityManager,
            sourceFileAccess = AndroidSourceFileAccess(applicationContext),
            sendMetaPacket = { targetId, metaPacket ->
                withContext(Dispatchers.IO) { sendSingleFileMeta(targetId, metaPacket) }
            },
            sendChunkPacket = { targetId, chunkPacket ->
                withContext(Dispatchers.IO) { sendSingleFileChunk(targetId, chunkPacket) }
            },
            sendResumeRequestPacket = { targetId, reqPacket ->
                withContext(Dispatchers.IO) { sendFileResumeRequest(targetId, reqPacket) }
            },
            integrityManager = fileIntegrityManager,
            sendHashPacket = { targetId, hashPacket ->
                withContext(Dispatchers.IO) { sendSingleFileHash(targetId, hashPacket) }
            },
            sendVerifyAckPacket = { targetId, verifyAckPacket ->
                withContext(Dispatchers.IO) { sendFileVerifyAck(targetId, verifyAckPacket) }
            }
        )
        lifecycleScope.launch(fileIoDispatcher) {
            val summary = fileTransferResumeManager.restoreOnStartup(myNodeId, downloadsDir)
            if (summary.needsInterventionOutboundCount > 0) {
                runOnUiThread {
                    Toast.makeText(
                        this@MainActivity,
                        "Some interrupted file transfers need re-selection (source unavailable).",
                        Toast.LENGTH_LONG
                    ).show()
                }
            }
        }

        // NOTE: We MUST keep the ID in this string. Wi-Fi Aware uses this broadcast to know who is who.
        myName = "${Build.MODEL} ($myId)"
        val myPublicKeyBase64 = storedPubKey

        wifiAwareManager = getSystemService(Context.WIFI_AWARE_SERVICE) as? WifiAwareManager

        setContent {
            CAppNANTheme {
                val navController = rememberNavController()
                val dbFriends by db.friendDao().getAllFriends().collectAsState(initial = emptyList())

                NavHost(navController = navController, startDestination = "home") {
                    composable("home") {
                        val friendNames = dbFriends.map { it.name }
                        HomeScreen(
                            myId = myId,
                            myName = myName,
                            myPublicKey = myPublicKeyBase64,
                            friends = friendNames,
                            onChatClick = { name ->
                                currentChatTarget = name
                                navController.navigate("chat")
                            },
                            onAddFriendClick = { navController.navigate("scan_qr") }
                        )
                    }
                    composable("scan_qr") {
                        com.example.cappnan.ui.ScanQrScreen(
                            onQrScanned = { qrData ->
                                val parts = qrData.split(":")
                                if (parts.size == 4) {
                                    val newFriendId = parts[1].toInt()
                                    val newFriendName = parts[2]
                                    val newFriendPubKey = parts[3]

                                    lifecycleScope.launch(Dispatchers.IO) {
                                        db.friendDao().insertFriend(FriendEntity(nodeId = newFriendId, name = newFriendName, publicKey = newFriendPubKey))
                                    }
                                    runOnUiThread {
                                        Toast.makeText(this@MainActivity, "Added $newFriendName!", Toast.LENGTH_SHORT).show()
                                        navController.popBackStack()
                                    }
                                }
                            },
                            onBack = { navController.popBackStack() }
                        )
                    }
                    composable("chat") {
                        val targetName = currentChatTarget ?: "Unknown"
                        val targetId = extractIdFromName(targetName)

                        val dbMessages by if (targetId != 0) {
                            db.messageDao().getMessagesForFriend(targetId).collectAsState(initial = emptyList())
                        } else {
                            remember { mutableStateOf(emptyList()) }
                        }

                        val msgs = dbMessages.map { ChatMessage(it.text, it.isFromMe, targetName, it.timestamp) }
                        val peerTransfers by if (targetId != 0) {
                            FileTransferManager(db.fileTransferDao())
                                .observeTransfersForPeer(myNodeId, targetId)
                                .collectAsState(initial = emptyList())
                        } else {
                            remember { mutableStateOf(emptyList()) }
                        }
                        val stagedPendingId = pendingFileTransferEntityState?.transferId
                        val historyTransfers = remember(peerTransfers, stagedPendingId) {
                            peerTransfers.filterNot { it.transferId == stagedPendingId && it.status == "PENDING" }
                        }

                        ChatScreen(
                            peerName = targetName,
                            messages = msgs,
                            onSendMessage = { msg -> sendMessage(msg) },
                            onBack = { navController.popBackStack() },
                            onAttachFileClick = { selectFileLauncher.launch(arrayOf("*/*")) },
                            selectedFileMetadata = selectedFileMetadataState,
                            onClearSelectedFile = {
                                selectedFileMetadataState = null
                                pendingFileTransferEntityState = null
                            },
                            fileTransfers = historyTransfers,
                            myNodeId = myNodeId,
                            onOpenReceivedFile = { transfer -> handleOpenVerifiedFile(transfer) },
                            onShareReceivedFile = { transfer -> handleShareVerifiedFile(transfer) },
                            onSaveReceivedFile = { transfer -> handleSaveVerifiedFile(transfer) }
                        )
                    }
                }
            }
        }
        if (wifiAwareManager != null) requestPermissions()
    }

    private fun requestPermissions() {
        val perms = mutableListOf(Manifest.permission.ACCESS_FINE_LOCATION, Manifest.permission.CAMERA)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) perms.add(Manifest.permission.NEARBY_WIFI_DEVICES)
        if (perms.all { ContextCompat.checkSelfPermission(this, it) == PackageManager.PERMISSION_GRANTED }) attachToWifiAware()
        else requestPermissionLauncher.launch(perms.toTypedArray())
    }
    private fun attachToWifiAware() { if (wifiAwareManager?.isAvailable == true) attach() }
    private fun attach() {
        if (ActivityCompat.checkSelfPermission(this, Manifest.permission.ACCESS_FINE_LOCATION) != PackageManager.PERMISSION_GRANTED) return
        wifiAwareManager?.attach(object : AttachCallback() {
            override fun onAttached(session: WifiAwareSession) {
                wifiAwareSession = session
                publish()
                subscribe()
                Toast.makeText(this@MainActivity, "Active: $myNodeId", Toast.LENGTH_SHORT).show()
            }
        }, null)
    }
    private fun publish() {
        if (ActivityCompat.checkSelfPermission(this, Manifest.permission.ACCESS_FINE_LOCATION) != PackageManager.PERMISSION_GRANTED) return
        val config = PublishConfig.Builder().setServiceName(AWARE_SERVICE_NAME).setServiceSpecificInfo(myName.toByteArray()).build()
        wifiAwareSession?.publish(config, object : DiscoverySessionCallback() {
            override fun onPublishStarted(session: PublishDiscoverySession) { publishSessionRef = session }
            override fun onMessageReceived(peerHandle: PeerHandle, message: ByteArray) { handleIncomingMessage(peerHandle, message, publishSessionRef!!) }
        }, null)
    }
    private fun subscribe() {
        if (ActivityCompat.checkSelfPermission(this, Manifest.permission.ACCESS_FINE_LOCATION) != PackageManager.PERMISSION_GRANTED) return
        val config = SubscribeConfig.Builder().setServiceName(AWARE_SERVICE_NAME).build()
        wifiAwareSession?.subscribe(config, object : DiscoverySessionCallback() {
            override fun onSubscribeStarted(session: SubscribeDiscoverySession) { subscribeSessionRef = session }
            override fun onServiceDiscovered(peerHandle: PeerHandle, info: ByteArray, filter: List<ByteArray>) {
                val peerName = String(info)
                val peerId = extractIdFromName(peerName)
                if (peerId != 0) {
                    activeConnections[peerId] = PeerConnection(peerHandle, subscribeSessionRef!!)
                    triggerRouteDiscoveryForPendingResumes()
                }
            }
            override fun onMessageReceived(peerHandle: PeerHandle, message: ByteArray) { handleIncomingMessage(peerHandle, message, subscribeSessionRef!!) }
        }, null)
    }

    private fun handleIncomingMessage(handle: PeerHandle, message: ByteArray, session: DiscoverySession) {
        val packet = PacketManager.parsePacket(message)
        if (packet != null) handleAodvPacket(packet, handle, session)
    }

    private fun handleAodvPacket(packet: AodvPacket, prevHandle: PeerHandle, prevSession: DiscoverySession) {
        val packetKey = "${packet.sourceId}-${packet.packetId}"
        if (seenPackets.contains(packetKey)) return
        seenPackets.add(packetKey)

        routingTable[packet.sourceId] = RouteEntry(prevHandle, prevSession, packet.hopCount + 1)

        when (packet.type) {
            TYPE_RREQ -> {
                if (packet.destId == myNodeId) sendRREP(packet.sourceId, prevHandle, prevSession)
                else relayPacket(packet, prevHandle)
            }
            TYPE_RREP -> {
                if (packet.destId == myNodeId) {
                    flushMessageBuffer(packet.sourceId)
                    triggerResumeCheckForPeer(packet.sourceId)
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_DATA -> {
                if (packet.destId == myNodeId) {
                    // X-RAY VISION ADDED BACK
                    runOnUiThread { Toast.makeText(this@MainActivity, "Encrypted packet arrived!", Toast.LENGTH_SHORT).show() }

                    lifecycleScope.launch(Dispatchers.IO) {
                        try {
                            val friend = db.friendDao().getFriendById(packet.sourceId)
                            if (friend == null || friend.publicKey == "pending_key") {
                                runOnUiThread { Toast.makeText(this@MainActivity, "Decryption Failed: Missing QR Key!", Toast.LENGTH_LONG).show() }
                                return@launch
                            }

                            val theirPublicKey = CryptoManager.decodeBase64ToPublicKey(friend.publicKey)
                            val sharedSecret = CryptoManager.generateSharedSecret(myPrivateKey, theirPublicKey)

                            val encryptedBytes = android.util.Base64.decode(packet.getPayloadString(), android.util.Base64.NO_WRAP)
                            val decryptedText = CryptoManager.decryptMessage(encryptedBytes, sharedSecret)

                            db.messageDao().insertMessage(MessageEntity(chatPartnerId = packet.sourceId, text = decryptedText, isFromMe = false))

                            // X-RAY VISION ADDED BACK
                            runOnUiThread { Toast.makeText(this@MainActivity, "Message Unlocked!", Toast.LENGTH_SHORT).show() }
                        } catch (e: Exception) {
                            Log.e(TAG, "Failed to decrypt incoming message", e)
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_META -> {
                if (packet.destId == myNodeId) {
                    val metaPacket = FilePacketManager.deserializeFileMeta(packet.payload)
                    if (metaPacket != null) {
                        val downloadsDir = getExternalFilesDir(android.os.Environment.DIRECTORY_DOWNLOADS) ?: cacheDir
                        lifecycleScope.launch(fileIoDispatcher) {
                            val fileTransferManager = FileTransferManager(db.fileTransferDao())
                            val existing = fileTransferManager.getTransfer(metaPacket.transferId)
                            if (existing == null) {
                                val inboundState = FileReceiverStore.registerInboundTransfer(
                                    transferId = metaPacket.transferId,
                                    fileName = metaPacket.fileName,
                                    fileSize = metaPacket.fileSize,
                                    totalChunks = metaPacket.totalChunks,
                                    destDir = downloadsDir
                                )
                                fileTransferManager.createInboundTransfer(
                                    transferId = metaPacket.transferId,
                                    fileName = metaPacket.fileName,
                                    fileSize = metaPacket.fileSize,
                                    senderId = packet.sourceId,
                                    receiverId = myNodeId,
                                    totalChunks = metaPacket.totalChunks,
                                    localFilePath = inboundState.destinationFile.absolutePath,
                                    mimeType = metaPacket.mimeType
                                )
                                fileTransferManager.updateStatus(metaPacket.transferId, "RECEIVING")
                                fileIntegrityManager.onReceiverMetaRegistered(metaPacket.transferId, packet.sourceId)
                                if (FileReceiverStore.isTransferComplete(metaPacket.transferId)) {
                                    val outcome = fileIntegrityManager.verifyInboundFileIfReady(metaPacket.transferId)
                                    outcome.verifyAckToSend?.let { sendFileVerifyAck(packet.sourceId, it) }
                                }
                                runOnUiThread {
                                    Toast.makeText(this@MainActivity, "Receiving file: ${metaPacket.fileName}", Toast.LENGTH_SHORT).show()
                                }
                            } else {
                                // Idempotent duplicate FILE_META handling: preserve existing progress/completed file
                                if (FileReceiverStore.getInboundTransfer(metaPacket.transferId) == null) {
                                    val destFile = existing.localFilePath?.let { java.io.File(it) }
                                        ?: FileReceiverStore.buildUniqueDestinationFile(downloadsDir, metaPacket.transferId, metaPacket.fileName)
                                    val persistedIndices = ChunkBitsetCodec.decodeFromHex(
                                        hex = existing.completedChunkIndices,
                                        totalChunks = existing.totalChunks
                                    )
                                    FileReceiverStore.restoreInboundTransfer(
                                        transferId = existing.transferId,
                                        fileName = existing.fileName,
                                        fileSize = existing.fileSize,
                                        totalChunks = existing.totalChunks,
                                        destinationFile = destFile,
                                        persistedChunkIndices = persistedIndices
                                    )
                                }
                                fileIntegrityManager.onReceiverMetaRegistered(metaPacket.transferId, packet.sourceId)
                                if (existing.status == "COMPLETED" && existing.integrityStatus == IntegrityStatus.VERIFIED) {
                                    sendFileVerifyAck(
                                        packet.sourceId,
                                        FileVerifyAckPacket(existing.transferId, FileVerifyAckPacket.VERIFY_SUCCESS)
                                    )
                                }
                            }
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_CHUNK -> {
                if (packet.destId == myNodeId) {
                    val chunkPacket = FilePacketManager.deserializeFileChunk(packet.payload)
                    if (chunkPacket != null) {
                        lifecycleScope.launch(fileIoDispatcher) {
                            when (FileReceiverStore.processChunk(chunkPacket)) {
                                ChunkWriteResult.WRITTEN_NEW -> {
                                    val receivedIndices = FileReceiverStore.getReceivedChunkIndicesSnapshot(chunkPacket.transferId)
                                    val isComplete = FileReceiverStore.isTransferComplete(chunkPacket.transferId)

                                    val fileTransferManager = FileTransferManager(db.fileTransferDao())
                                    fileTransferManager.updateChunkProgress(
                                        transferId = chunkPacket.transferId,
                                        completedIndices = receivedIndices,
                                        status = if (isComplete) "VERIFYING" else "RECEIVING",
                                        allowAutoComplete = false
                                    )

                                    sendFileAck(
                                        targetId = packet.sourceId,
                                        transferId = chunkPacket.transferId,
                                        chunkIndex = chunkPacket.chunkIndex
                                    )

                                    if (isComplete) {
                                        val outcome = fileIntegrityManager.verifyInboundFileIfReady(chunkPacket.transferId)
                                        outcome.verifyAckToSend?.let { sendFileVerifyAck(packet.sourceId, it) }
                                    }
                                }
                                ChunkWriteResult.DUPLICATE -> {
                                    // Do not write duplicate chunk again; re-ACK in case original ACK was lost
                                    sendFileAck(
                                        targetId = packet.sourceId,
                                        transferId = chunkPacket.transferId,
                                        chunkIndex = chunkPacket.chunkIndex
                                    )
                                }
                                ChunkWriteResult.REJECTED -> {
                                    // Do NOT ACK malformed or rejected chunks
                                    Log.w(TAG, "Rejected chunk ${chunkPacket.chunkIndex} for transfer ${chunkPacket.transferId}")
                                }
                            }
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_ACK -> {
                if (packet.destId == myNodeId) {
                    val ackPacket = FilePacketManager.deserializeFileAck(packet.payload)
                    if (ackPacket != null) {
                        fileTransferReliabilityManager.onAckReceived(ackPacket)
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_RESUME_REQ -> {
                if (packet.destId == myNodeId) {
                    val reqPacket = FilePacketManager.deserializeFileResumeRequest(packet.payload)
                    if (reqPacket != null) {
                        val downloadsDir = getExternalFilesDir(android.os.Environment.DIRECTORY_DOWNLOADS) ?: cacheDir
                        lifecycleScope.launch(fileIoDispatcher) {
                            val response = fileTransferResumeManager.handleIncomingResumeRequest(
                                request = reqPacket,
                                senderId = packet.sourceId,
                                receiverId = myNodeId,
                                defaultInboundDir = downloadsDir
                            )
                            if (response != null) {
                                sendFileResumeResponse(packet.sourceId, response)
                            }
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_RESUME_RESP -> {
                if (packet.destId == myNodeId) {
                    val respPacket = FilePacketManager.deserializeFileResumeResponse(packet.payload)
                    if (respPacket != null) {
                        lifecycleScope.launch(Dispatchers.IO) {
                            val result = fileTransferResumeManager.handleIncomingResumeResponse(
                                response = respPacket,
                                fromPeerId = packet.sourceId
                            )
                            if (result == ResumeExecutionResult.NEEDS_INTERVENTION) {
                                runOnUiThread {
                                    Toast.makeText(
                                        this@MainActivity,
                                        "Source file unavailable. Re-select file to resume.",
                                        Toast.LENGTH_LONG
                                    ).show()
                                }
                            }
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_HASH -> {
                if (packet.destId == myNodeId) {
                    val hashPacket = FilePacketManager.deserializeFileHash(packet.payload)
                    if (hashPacket != null) {
                        lifecycleScope.launch(fileIoDispatcher) {
                            val outcome = fileIntegrityManager.onReceiverHashReceived(
                                packet = hashPacket,
                                senderId = packet.sourceId,
                                receiverId = myNodeId
                            )
                            outcome.verifyAckToSend?.let { sendFileVerifyAck(packet.sourceId, it) }
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
            TYPE_FILE_VERIFY_ACK -> {
                if (packet.destId == myNodeId) {
                    val verifyAckPacket = FilePacketManager.deserializeFileVerifyAck(packet.payload)
                    if (verifyAckPacket != null) {
                        lifecycleScope.launch(Dispatchers.IO) {
                            fileIntegrityManager.onSenderVerifyAckReceived(
                                packet = verifyAckPacket,
                                fromPeerId = packet.sourceId
                            )
                        }
                    }
                } else {
                    forwardPacketToNextHop(packet)
                }
            }
        }
        if (packet.type != TYPE_FILE_RESUME_REQ &&
            packet.type != TYPE_FILE_RESUME_RESP &&
            packet.type != TYPE_FILE_VERIFY_ACK
        ) {
            triggerResumeCheckForPeer(packet.sourceId)
        }
    }

    private fun sendRREP(originId: Int, handle: PeerHandle, session: DiscoverySession) {
        val bytes = PacketManager.createPacket(TYPE_RREP, myNodeId, originId, nextPacketId(), 0, "")
        try { session.sendMessage(handle, 0, bytes) } catch (e: Exception) {}
    }
    private fun relayPacket(packet: AodvPacket, excludeHandle: PeerHandle) {
        val newHops = (packet.hopCount + 1).toByte()
        val bytes = PacketManager.createPacket(packet.type, packet.sourceId, packet.destId, packet.packetId, newHops, "")
        activeConnections.values.forEach { if(it.handle != excludeHandle) try { it.session.sendMessage(it.handle, 0, bytes) } catch(e:Exception){} }
    }
    private fun forwardPacketToNextHop(packet: AodvPacket) {
        val nextHop = routingTable[packet.destId] ?: return
        val newHops = (packet.hopCount + 1).toByte()
        val bytes = PacketManager.createPacket(packet.type, packet.sourceId, packet.destId, packet.packetId, newHops, packet.payload)
        try { nextHop.nextHopSession.sendMessage(nextHop.nextHopHandle, 0, bytes) } catch(e:Exception){}
    }

    private fun sendMessage(text: String) {
        val targetName = currentChatTarget ?: return
        val targetId = extractIdFromName(targetName)

        if (targetId != 0) {
            val selectedMeta = selectedFileMetadataState
            if (selectedMeta != null) {
                val pendingTransferId = pendingFileTransferEntityState?.transferId
                sendFileTransfer(selectedMeta, targetId, pendingTransferId)
                selectedFileMetadataState = null
                pendingFileTransferEntityState = null
            }

            if (text.isNotBlank()) {
                lifecycleScope.launch(Dispatchers.IO) {
                    db.messageDao().insertMessage(MessageEntity(chatPartnerId = targetId, text = text, isFromMe = true))
                }
                sendRoutedMessage(text, targetId)
            }
        } else {
            Toast.makeText(this, "Invalid Target ID", Toast.LENGTH_SHORT).show()
        }
    }

    private fun sendFileTransfer(metadata: FileMetadata, targetId: Int, existingTransferId: String? = null) {
        lifecycleScope.launch(Dispatchers.IO) {
            val route = routingTable[targetId]
            if (route == null) {
                runOnUiThread {
                    Toast.makeText(this@MainActivity, "No route to peer. Searching...", Toast.LENGTH_SHORT).show()
                }
                broadcastRREQ(targetId)
                return@launch
            }

            val fileTransferManager = FileTransferManager(db.fileTransferDao())
            val transferId = if (existingTransferId != null) {
                if (fileTransferManager.getTransfer(existingTransferId) == null) {
                    val now = System.currentTimeMillis()
                    db.fileTransferDao().insertTransfer(
                        FileTransferEntity(
                            transferId = existingTransferId,
                            fileName = metadata.fileName,
                            fileSize = metadata.fileSize,
                            senderId = myNodeId,
                            receiverId = targetId,
                            totalChunks = metadata.totalChunks,
                            transferredChunks = 0,
                            status = "PENDING",
                            localFilePath = metadata.contentUri,
                            timestamp = now,
                            mimeType = metadata.mimeType,
                            completedChunkIndices = "",
                            lastUpdated = now
                        )
                    )
                }
                existingTransferId
            } else {
                fileTransferManager.createOutboundTransfer(
                    fileName = metadata.fileName,
                    fileSize = metadata.fileSize,
                    senderId = myNodeId,
                    receiverId = targetId,
                    totalChunks = metadata.totalChunks,
                    localFilePath = metadata.contentUri,
                    mimeType = metadata.mimeType
                ).transferId
            }

            // 1. Compute original file SHA-256 via streaming InputStream and persist expected hash
            val uri = android.net.Uri.parse(metadata.contentUri)
            val hashBytes = try {
                val hashStream = contentResolver.openInputStream(uri)
                if (hashStream == null) {
                    fileTransferManager.updateStatus(transferId, "FAILED")
                    return@launch
                }
                hashStream.use { stream ->
                    fileIntegrityManager.computeAndPersistOutboundHash(transferId, targetId, stream)
                }
            } catch (e: Exception) {
                Log.e(TAG, "Failed to compute SHA-256 hash", e)
                fileTransferManager.updateStatus(transferId, "FAILED")
                return@launch
            }

            // 2. Send File Metadata Packet
            val metaPacket = FileMetaPacket(
                transferId = transferId,
                fileName = metadata.fileName,
                fileSize = metadata.fileSize,
                totalChunks = metadata.totalChunks,
                mimeType = metadata.mimeType ?: "*/*"
            )
            if (!sendSingleFileMeta(targetId, metaPacket)) {
                fileTransferManager.updateStatus(transferId, "FAILED")
                return@launch
            }

            // 3. Send Expected SHA-256 Hash Packet
            sendSingleFileHash(targetId, FileHashPacket(transferId, hashBytes))

            fileTransferManager.updateStatus(transferId, "SENDING")
            fileTransferReliabilityManager.startTransfer(
                transferId = transferId,
                targetId = targetId,
                totalChunks = metadata.totalChunks
            )

            // 4. Read and Send File Chunks Sequentially, tracking per-chunk ACKs & timeouts
            try {
                val inputStream = contentResolver.openInputStream(uri)
                if (inputStream == null) {
                    fileTransferReliabilityManager.failTransfer(transferId)
                    return@launch
                }
                inputStream.use { stream ->
                    val chunks = FileChunker.readChunks(
                        inputStream = stream,
                        transferId = transferId,
                        fileSize = metadata.fileSize
                    )

                    for (chunk in chunks) {
                        val chunkPacket = FileChunkPacket(
                            transferId = transferId,
                            chunkIndex = chunk.chunkIndex,
                            totalChunks = chunk.totalChunks,
                            chunkSize = chunk.chunkSize,
                            payload = chunk.payload
                        )
                        // Register chunk timer before/upon send; retransmissions occur selectively on timeout
                        fileTransferReliabilityManager.trackSentChunk(transferId, chunkPacket)
                        sendSingleFileChunk(targetId, chunkPacket)
                    }
                }
            } catch (e: Exception) {
                Log.e(TAG, "Error reading file input stream", e)
                fileTransferReliabilityManager.failTransfer(transferId)
            }
        }
    }

    private fun triggerRouteDiscoveryForPendingResumes() {
        if (!::fileTransferResumeManager.isInitialized) return
        val targets = fileTransferResumeManager.getTargetIdsNeedingRoute()
        for (targetId in targets) {
            if (routingTable.containsKey(targetId)) {
                triggerResumeCheckForPeer(targetId)
            } else {
                broadcastRREQ(targetId)
            }
        }
    }

    private fun triggerResumeCheckForPeer(targetId: Int) {
        if (!::fileTransferResumeManager.isInitialized) return
        lifecycleScope.launch(Dispatchers.IO) {
            fileTransferResumeManager.triggerResumeForPeer(targetId)
        }
    }

    private fun sendSingleFileMeta(targetId: Int, metaPacket: FileMetaPacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val metaBytes = FilePacketManager.serializeFileMeta(metaPacket)
        val aodvMetaPacket = PacketManager.createPacket(
            type = TYPE_FILE_META,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = metaBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvMetaPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send file meta", e)
            false
        }
    }

    private fun sendSingleFileChunk(targetId: Int, chunkPacket: FileChunkPacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val chunkBytes = FilePacketManager.serializeFileChunk(chunkPacket)
        val aodvChunkPacket = PacketManager.createPacket(
            type = TYPE_FILE_CHUNK,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = chunkBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvChunkPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send chunk ${chunkPacket.chunkIndex}", e)
            false
        }
    }

    private fun sendFileAck(
        targetId: Int,
        transferId: String,
        chunkIndex: Int
    ) {
        val route = routingTable[targetId] ?: return
        val ackPacket = FileAckPacket(
            transferId = transferId,
            chunkIndex = chunkIndex,
            status = FileAckPacket.ACK_SUCCESS
        )
        val ackBytes = FilePacketManager.serializeFileAck(ackPacket)
        val aodvAckPacket = PacketManager.createPacket(
            type = TYPE_FILE_ACK,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = ackBytes
        )
        try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvAckPacket)
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send FILE_ACK for chunk $chunkIndex", e)
        }
    }

    private fun sendFileResumeRequest(targetId: Int, request: FileResumeRequestPacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val reqBytes = FilePacketManager.serializeFileResumeRequest(request)
        val aodvPacket = PacketManager.createPacket(
            type = TYPE_FILE_RESUME_REQ,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = reqBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send FILE_RESUME_REQ for ${request.transferId}", e)
            false
        }
    }

    private fun sendFileResumeResponse(targetId: Int, response: FileResumeResponsePacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val respBytes = FilePacketManager.serializeFileResumeResponse(response)
        val aodvPacket = PacketManager.createPacket(
            type = TYPE_FILE_RESUME_RESP,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = respBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send FILE_RESUME_RESP for ${response.transferId}", e)
            false
        }
    }

    private fun sendSingleFileHash(targetId: Int, hashPacket: FileHashPacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val hashBytes = FilePacketManager.serializeFileHash(hashPacket)
        val aodvPacket = PacketManager.createPacket(
            type = TYPE_FILE_HASH,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = hashBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send FILE_HASH for ${hashPacket.transferId}", e)
            false
        }
    }

    private fun sendFileVerifyAck(targetId: Int, verifyAckPacket: FileVerifyAckPacket): Boolean {
        val route = routingTable[targetId] ?: return false
        val ackBytes = FilePacketManager.serializeFileVerifyAck(verifyAckPacket)
        val aodvPacket = PacketManager.createPacket(
            type = TYPE_FILE_VERIFY_ACK,
            sourceId = myNodeId,
            destId = targetId,
            packetId = nextPacketId(),
            hopCount = 0,
            payloadBytes = ackBytes
        )
        return try {
            route.nextHopSession.sendMessage(route.nextHopHandle, 0, aodvPacket)
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to send FILE_VERIFY_ACK for ${verifyAckPacket.transferId}", e)
            false
        }
    }

    private fun sendRoutedMessage(text: String, targetId: Int) {
        val route = routingTable[targetId]
        if (route != null) {
            sendDataPacket(route.nextHopHandle, route.nextHopSession, myNodeId, targetId, text)
        } else {
            if (!messageBuffer.containsKey(targetId)) messageBuffer[targetId] = mutableListOf()
            messageBuffer[targetId]?.add(text)
            broadcastRREQ(targetId)
        }
    }

    private fun broadcastRREQ(targetId: Int) {
        // X-RAY VISION ADDED BACK
        if (activeConnections.isEmpty()) {
            runOnUiThread { Toast.makeText(this, "Waiting for Wi-Fi Mesh to sync...", Toast.LENGTH_LONG).show() }
            return
        }

        val bytes = PacketManager.createPacket(TYPE_RREQ, myNodeId, targetId, nextPacketId(), 0, "")
        activeConnections.values.forEach { try { it.session.sendMessage(it.handle, 0, bytes) } catch (e: Exception) {} }
        runOnUiThread { Toast.makeText(this, "Searching for route...", Toast.LENGTH_SHORT).show() }
    }

    private fun sendDataPacket(handle: PeerHandle, session: DiscoverySession, src: Int, dst: Int, text: String) {
        lifecycleScope.launch(Dispatchers.IO) {
            try {
                val friend = db.friendDao().getFriendById(dst)
                if (friend == null || friend.publicKey == "pending_key") return@launch

                val theirPublicKey = CryptoManager.decodeBase64ToPublicKey(friend.publicKey)
                val sharedSecret = CryptoManager.generateSharedSecret(myPrivateKey, theirPublicKey)
                val encryptedBytes = CryptoManager.encryptMessage(text, sharedSecret)

                val encryptedString = android.util.Base64.encodeToString(encryptedBytes, android.util.Base64.NO_WRAP)
                val bytes = PacketManager.createPacket(TYPE_DATA, src, dst, nextPacketId(), 0, encryptedString)

                session.sendMessage(handle, 0, bytes)
            } catch (e: Exception) {
                Log.e(TAG, "Encryption or Sending failed", e)
            }
        }
    }

    private fun flushMessageBuffer(targetId: Int) {
        val queue = messageBuffer[targetId] ?: return
        val route = routingTable[targetId] ?: return
        queue.forEach { sendDataPacket(route.nextHopHandle, route.nextHopSession, myNodeId, targetId, it) }
        messageBuffer.remove(targetId)
    }

    private fun extractIdFromName(name: String): Int {
        val idString = name.substringAfterLast("(", "").substringBefore(")", "")
        return idString.toIntOrNull() ?: 0
    }

    private fun handleOpenVerifiedFile(transfer: FileTransferEntity) {
        when (ReceivedFileAccessManager.openVerifiedFile(this, transfer)) {
            FileLaunchOutcome.LAUNCHED -> Unit
            FileLaunchOutcome.NOT_VERIFIED ->
                Toast.makeText(this, "File must be received and SHA-256 verified before opening.", Toast.LENGTH_SHORT).show()
            FileLaunchOutcome.FILE_MISSING ->
                Toast.makeText(this, "Received file is no longer available on disk.", Toast.LENGTH_LONG).show()
            FileLaunchOutcome.NO_APP_AVAILABLE ->
                Toast.makeText(this, "No installed app can open ${transfer.fileName}.", Toast.LENGTH_LONG).show()
            FileLaunchOutcome.FAILED ->
                Toast.makeText(this, "Unable to open ${transfer.fileName}.", Toast.LENGTH_SHORT).show()
        }
    }

    private fun handleShareVerifiedFile(transfer: FileTransferEntity) {
        when (ReceivedFileAccessManager.shareVerifiedFile(this, transfer)) {
            FileLaunchOutcome.LAUNCHED -> Unit
            FileLaunchOutcome.NOT_VERIFIED ->
                Toast.makeText(this, "File must be received and SHA-256 verified before sharing.", Toast.LENGTH_SHORT).show()
            FileLaunchOutcome.FILE_MISSING ->
                Toast.makeText(this, "Received file is no longer available on disk.", Toast.LENGTH_LONG).show()
            FileLaunchOutcome.NO_APP_AVAILABLE ->
                Toast.makeText(this, "No installed app can share ${transfer.fileName}.", Toast.LENGTH_LONG).show()
            FileLaunchOutcome.FAILED ->
                Toast.makeText(this, "Unable to share ${transfer.fileName}.", Toast.LENGTH_SHORT).show()
        }
    }

    private fun handleSaveVerifiedFile(transfer: FileTransferEntity) {
        when (val validation = ReceivedFileAccessManager.validateVerifiedFileForAccess(transfer)) {
            is FileAccessValidationResult.Valid -> {
                pendingSaveCoordinator.beginSave(transfer.transferId)
                saveFileLauncher.launch(
                    SaveDocumentRequest(
                        transferId = transfer.transferId,
                        suggestedFileName = transfer.fileName,
                        mimeType = validation.mimeType
                    )
                )
            }
            FileAccessValidationResult.NotVerified ->
                Toast.makeText(this, "File must be received and SHA-256 verified before saving.", Toast.LENGTH_SHORT).show()
            FileAccessValidationResult.MissingPath,
            FileAccessValidationResult.FileMissing ->
                Toast.makeText(this, "Received file is no longer available on disk.", Toast.LENGTH_LONG).show()
        }
    }

    override fun onSaveInstanceState(outState: Bundle) {
        super.onSaveInstanceState(outState)
        pendingSaveCoordinator.peekActiveTransferId()?.let {
            outState.putString("PENDING_SAVE_TRANSFER_ID", it)
        }
    }

    override fun onDestroy() {
        super.onDestroy()
        if (::fileTransferReliabilityManager.isInitialized) {
            fileTransferReliabilityManager.cancelAll()
        }
        if (::fileIoDispatcher.isInitialized) {
            fileIoDispatcher.close()
        }
        wifiAwareSession?.close()
    }
}