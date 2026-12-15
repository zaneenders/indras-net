import TCPActorSystem

public import struct Foundation.UUID

public struct BlobRef: Codable, Hashable, Sendable {
  public let sha256: String
  public let byteCount: Int64

  public init(sha256: String, byteCount: Int64) throws {
    guard byteCount >= 0, Self.isValidSHA256(sha256) else { throw BlobStoreError.invalidReference }
    self.sha256 = sha256
    self.byteCount = byteCount
  }

  package static func isValidSHA256(_ digest: String) -> Bool {
    digest.utf8.count == 64 && digest.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
  }

  public init(from decoder: any Decoder) throws {
    let fields = try decoder.container(keyedBy: CodingKeys.self)
    try self.init(
      sha256: fields.decode(String.self, forKey: .sha256),
      byteCount: fields.decode(Int64.self, forKey: .byteCount))
  }
}

public enum BlobStoreError: Error, Codable, Equatable, Sendable {
  case invalidReference
  case released
  case invalidCopyCount
  case insufficientCopies
  case unavailable
  case integrityMismatch
}

extension BlobStoreError: CodableRPCError {}

public struct BlobReplicas: Codable, Equatable, Sendable {
  public let blob: BlobRef
  public let targetCopies: Int
  public let nodeIDs: [UUID]

  package init(blob: BlobRef, targetCopies: Int, nodeIDs: [UUID]) {
    self.blob = blob
    self.targetCopies = targetCopies
    self.nodeIDs = nodeIDs
  }
}

public struct BlobInventoryPage: Codable, Equatable, Sendable {
  public let entries: [BlobReplicas]
  public let nextCursor: StateCursor?

  package init(entries: [BlobReplicas], nextCursor: StateCursor?) {
    self.entries = entries
    self.nextCursor = nextCursor
  }
}

package protocol BlobCatalog: Sendable {
  func record(_ blob: BlobRef, on nodeID: UUID, targetCopies: Int) async throws
  func replicas(of sha256: String) async throws -> BlobReplicas?
  func inventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int) async throws -> BlobInventoryPage
}

public protocol BlobStore: Sendable {
  func put(fileAt path: String, copies: Int) async throws -> BlobRef
  func get(_ blob: BlobRef, to path: String) async throws
  func repair(sha256: String) async throws -> BlobRef
  func replicas(of sha256: String) async throws -> BlobReplicas?
  func inventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int) async throws -> BlobInventoryPage
}
