import BTree
import Crypto
import Foundation
import IndraRuntime
import RaftCore

extension RaftStorage {
  // Leave room in the actor frame for the RPC envelope and base64 encoding.
  static let readPageBytes = ReplicationLimits.maximumPayloadBytes + 4096

  func values(for keys: [String]) async throws -> [String: StateValue] {
    guard keys.count <= 100 else { throw StateReadError.invalidLimit }
    return try await tree.withReadSnapshot { view in
      var result: [String: StateValue] = [:]
      var bytes = 0
      let encoder = JSONEncoder()
      for key in Set(keys) {
        guard let record = try await view.value(for: "data", sortKey: key) else { continue }
        let value = try await Self.readValue(record, in: view)
        bytes += try encoder.encode(StateEntry(key: key, value: value)).count + 1
        guard bytes <= Self.readPageBytes else { throw StateReadError.batchTooLarge }
        result[key] = value
      }
      return result
    }
  }

  func scan(in range: Range<String>, after cursor: StateCursor?, limit: Int, identity: RaftIdentity) async throws
    -> StatePage
  {
    guard (1...100).contains(limit) else { throw StateReadError.invalidLimit }
    // Match Swift String ordering and keep the cursor bounded independently of the query bounds.
    let scope = [identity.cluster, identity.storeID, identity.bootstrapNode, range.lowerBound, range.upperBound]
    let digest = try Data(SHA256.hash(data: JSONEncoder().encode(scope.map(\.precomposedStringWithCanonicalMapping))))
    if let cursor {
      guard cursor.queryDigest == digest, range.contains(cursor.after)
      else { throw StateReadError.invalidCursor }
    }
    return try await tree.withReadSnapshot { view in
      let generation = try Self.readApplied(try await view.value(for: "meta", sortKey: "stateGeneration"))
      if let cursor, cursor.generation != generation { throw StateReadError.snapshotChanged }
      let page = try await view.scan(
        partition: "data", range: range, after: cursor?.after, limit: limit, byteLimit: Self.readPageBytes)
      var entries: [StateEntry] = []
      var bytes = 0
      var hasMore = page.nextAfter != nil
      let encoder = JSONEncoder()
      for row in page.entries {
        let value = try await Self.readValue(row.value, in: view)
        let entry = StateEntry(key: row.sortKey, value: value)
        bytes += try encoder.encode(entry).count + 1
        if bytes > Self.readPageBytes && !entries.isEmpty {
          hasMore = true
          break
        }
        entries.append(entry)
      }
      let next =
        hasMore
        ? entries.last.map {
          StateCursor(queryDigest: digest, generation: generation, after: $0.key)
        } : nil
      return StatePage(entries: entries, nextCursor: next)
    }
  }
}
