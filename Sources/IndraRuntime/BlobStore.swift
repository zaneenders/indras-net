import TCPActorSystem

public struct BlobRef: Codable, Hashable, Sendable {
  public let sha256: String
  public let byteCount: Int64

  public init(sha256: String, byteCount: Int64) throws {
    guard byteCount >= 0, sha256.utf8.count == 64,
      sha256.utf8.allSatisfy({ (48...57).contains($0) || (97...102).contains($0) })
    else { throw BlobStoreError.invalidReference }
    self.sha256 = sha256
    self.byteCount = byteCount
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
  case invalidCopyCount
  case insufficientCopies
  case unavailable
  case integrityMismatch
}

extension BlobStoreError: CodableRPCError {}

public protocol BlobStore: Sendable {
  func put(fileAt path: String, copies: Int) async throws -> BlobRef
  func get(_ blob: BlobRef, to path: String) async throws
}
