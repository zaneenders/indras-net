public import struct Foundation.UUID
public import struct NIOCore.ByteBuffer

/// One owner's immutable allocation on a designated host. Each new version gets a fresh allocation.
public struct OwnedBlobRef: Codable, Equatable, Sendable {
  public let host: UUID
  public let storageID: UUID
  public let allocation: UUID
  public let content: BlobRef

  public init(host: UUID, storageID: UUID, allocation: UUID, content: BlobRef) {
    self.host = host
    self.storageID = storageID
    self.allocation = allocation
    self.content = content
  }
}

public typealias BlobTransferProgress = @Sendable (_ bytes: Int64) throws -> Void

public enum OwnedBlobSource: Sendable {
  case file(String)
  case read(@Sendable (_ offset: Int64, _ maximumBytes: Int) async throws -> ByteBuffer)
}

public protocol OwnedBlobStore: Sendable {
  /// Bind a new allocation to the host's current storage directory.
  func reference(on host: UUID, allocation: UUID, content: BlobRef) async throws -> OwnedBlobRef
  /// Persist the reference before issuing the put so a crash can always be reconciled.
  func put(_ ref: OwnedBlobRef, from source: OwnedBlobSource, progress: @escaping BlobTransferProgress) async throws
  func get(_ ref: OwnedBlobRef, to path: String, progress: @escaping BlobTransferProgress) async throws
  /// Reclaim this allocation and fence every late or retried publication to the same reference.
  func release(_ ref: OwnedBlobRef) async throws
}
