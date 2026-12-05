import BTree
import Crypto
import Foundation
import IndraRuntime
import RaftCore

extension RaftStorage {
  static func recordBlob(
    _ blob: BlobRef, on node: UUID, targetCopies: Int, at index: LogIndex, in transaction: inout Tree.WriteTransaction
  ) async throws -> StoreOutcome {
    guard targetCopies > 0 else { return .rejected("Invalid blob copy count") }
    var nodes: [UUID]
    let target: Int
    let added: Bool
    switch try await transaction.value(for: "blob", sortKey: blob.sha256) {
    case nil:
      nodes = []
      target = targetCopies
      added = true
    case .blob(let stored):
      guard stored.blob == blob else { return .rejected("Blob digest has a different byte count") }
      nodes = stored.nodeIDs
      target = max(targetCopies, stored.targetCopies)
      added = !nodes.contains(node)
      if !added && target == stored.targetCopies { return .accepted }
    default: throw RaftServiceError.invalidState
    }
    if added {
      let id = node.uuidString
      let position = nodes.firstIndex { $0.uuidString > id } ?? nodes.endIndex
      nodes.insert(node, at: position)
    }
    let result = BlobReplicas(blob: blob, targetCopies: target, nodeIDs: nodes)
    // One primary record must fit both a replica lookup and a streamed snapshot record.
    guard try JSONEncoder().encode(result).count <= ReplicationLimits.maximumPayloadBytes else {
      return .rejected("Blob replica list exceeds the read limit")
    }
    try await transaction.updateValue(.blob(result), for: "blob", sortKey: blob.sha256)
    if added { try await insertPlacement(node: node, hash: blob.sha256, in: &transaction) }
    try await transaction.updateValue(.applied(index), for: "meta", sortKey: "blobGeneration")
    return .accepted
  }

  private static func insertPlacement(node: UUID, hash: String, in transaction: inout Tree.WriteTransaction)
    async throws
  {
    let key = node.uuidString + "/" + hash
    guard try await transaction.updateValue(.blobPlacement, for: "blobPlacement", sortKey: key) == nil
    else { throw RaftServiceError.invalidState }
  }

  func blobReplicas(of sha256: String) async throws -> BlobReplicas? {
    guard BlobRef.isValidSHA256(sha256) else { throw BlobStoreError.invalidReference }
    guard let row = try await tree.value(for: "blob", sortKey: sha256) else { return nil }
    guard case .blob(let record) = row, record.blob.sha256 == sha256 else { throw RaftServiceError.invalidState }
    return record
  }

  func blobInventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int, identity: RaftIdentity) async throws
    -> BlobInventoryPage
  {
    guard (1...100).contains(limit) else { throw StateReadError.invalidLimit }
    let scope = [
      "indra", "blobInventory", identity.cluster, identity.storeID, identity.bootstrapNode, nodeID.uuidString
    ]
    let digest = try Data(SHA256.hash(data: JSONEncoder().encode(scope.map(\.precomposedStringWithCanonicalMapping))))
    if let cursor {
      guard cursor.queryDigest == digest, BlobRef.isValidSHA256(cursor.after)
      else { throw StateReadError.invalidCursor }
    }
    let prefix = nodeID.uuidString + "/"
    let range = (prefix + "0")..<(prefix + "g")
    return try await tree.withReadSnapshot { view in
      let generation = try Self.readApplied(try await view.value(for: "meta", sortKey: "blobGeneration"))
      if let cursor, cursor.generation != generation { throw StateReadError.snapshotChanged }
      let page = try await view.scan(
        partition: "blobPlacement", range: range, after: cursor.map { prefix + $0.after },
        limit: limit, byteLimit: Self.readPageBytes)
      var entries: [BlobReplicas] = []
      var bytes = 0
      var hasMore = page.nextAfter != nil
      let encoder = JSONEncoder()
      for placement in page.entries {
        let hash = String(placement.sortKey.dropFirst(prefix.count))
        guard case .blobPlacement = placement.value,
          case .blob(let record) = try await view.value(for: "blob", sortKey: hash),
          record.blob.sha256 == hash, record.nodeIDs.contains(nodeID)
        else { throw RaftServiceError.invalidState }
        bytes += try encoder.encode(record).count + 1
        if bytes > Self.readPageBytes {
          guard !entries.isEmpty else { throw RaftServiceError.invalidState }
          hasMore = true
          break
        }
        entries.append(record)
      }
      let next =
        hasMore
        ? entries.last.map {
          StateCursor(queryDigest: digest, generation: generation, after: $0.blob.sha256)
        } : nil
      return BlobInventoryPage(entries: entries, nextCursor: next)
    }
  }

  static func writeBlobSnapshot(from view: borrowing Tree.ReadSnapshot, to writer: inout RaftSnapshotFile.Writer)
    async throws -> Int
  {
    var count = 0
    var after: String?
    repeat {
      let page = try await view.scan(partition: "blob", range: nil, after: after, limit: 128, byteLimit: readPageBytes)
      for entry in page.entries {
        guard case .blob(let record) = entry.value, record.blob.sha256 == entry.sortKey
        else { throw RaftServiceError.invalidState }
        try await writer.write(record)
        count += 1
      }
      after = page.nextAfter
    } while after != nil
    return count
  }

  static func restoreBlob(_ record: BlobReplicas, in transaction: inout Tree.WriteTransaction) async throws {
    let nodes = record.nodeIDs
    guard record.targetCopies > 0, !nodes.isEmpty,
      zip(nodes, nodes.dropFirst()).allSatisfy({ $0.uuidString < $1.uuidString }),
      try JSONEncoder().encode(record).count <= ReplicationLimits.maximumPayloadBytes,
      try await transaction.updateValue(.blob(record), for: "blob", sortKey: record.blob.sha256) == nil
    else { throw RaftServiceError.invalidState }
    for node in nodes { try await insertPlacement(node: node, hash: record.blob.sha256, in: &transaction) }
  }
}
