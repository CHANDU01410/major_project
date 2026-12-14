package com.example.cappnan

import androidx.room.*
import kotlinx.coroutines.flow.Flow

@Dao
interface FileTransferDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertTransfer(transfer: FileTransferEntity)

    @Update
    suspend fun updateTransfer(transfer: FileTransferEntity)

    @Query("SELECT * FROM file_transfers WHERE transferId = :transferId LIMIT 1")
    suspend fun getTransferById(transferId: String): FileTransferEntity?

    @Query("SELECT * FROM file_transfers WHERE transferId = :transferId")
    fun observeTransfer(transferId: String): Flow<FileTransferEntity?>

    @Query("SELECT * FROM file_transfers ORDER BY timestamp DESC")
    fun getAllTransfers(): Flow<List<FileTransferEntity>>

    @Query(
        """
        SELECT * FROM file_transfers
        WHERE (senderId = :myNodeId AND receiverId = :peerId)
           OR (senderId = :peerId AND receiverId = :myNodeId)
        ORDER BY timestamp ASC
        """
    )
    fun observeTransfersForPeer(myNodeId: Int, peerId: Int): Flow<List<FileTransferEntity>>

    @Query("SELECT * FROM file_transfers WHERE status IN ('PENDING', 'IN_PROGRESS', 'SENDING', 'RECEIVING', 'VERIFYING') ORDER BY timestamp ASC")
    suspend fun getIncompleteTransfers(): List<FileTransferEntity>

    @Query("SELECT * FROM file_transfers WHERE senderId = :senderId AND status IN ('PENDING', 'IN_PROGRESS', 'SENDING', 'VERIFYING') ORDER BY timestamp ASC")
    suspend fun getIncompleteOutboundTransfers(senderId: Int): List<FileTransferEntity>

    @Query("SELECT * FROM file_transfers WHERE receiverId = :receiverId AND status IN ('PENDING', 'IN_PROGRESS', 'RECEIVING', 'VERIFYING') ORDER BY timestamp ASC")
    suspend fun getIncompleteInboundTransfers(receiverId: Int): List<FileTransferEntity>
}
