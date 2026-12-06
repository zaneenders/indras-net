import BTree
import Crypto
import Foundation
import IndraRuntime
import RaftCore

struct ValueReference: Codable, Hashable, Sendable {
  let digest: Data
  let length: Int

  init(bytes: Data) {
    self.digest = Data(SHA256.hash(data: bytes))
    self.length = bytes.count
  }

  var key: String { digest.base64EncodedString() }

  static func encode(_ value: RaftValue) throws -> Data {
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys, .withoutEscapingSlashes]
    return try encoder.encode(value)
  }
}

typealias ValueBodies = [ValueReference: Data]

struct MissingValueBodies: Error {
  let references: Set<ValueReference>
}

enum RaftAppendResponse: Codable, Sendable {
  case appended(AppendEntries.Reply)
  case missing(Set<ValueReference>)
}

// Materialize only the chosen prefix. An in-flight RPC need not retain the leader's log buffer.
struct RaftAppendRequest: Codable, Sendable {
  private let term: Term
  private let leaderId: PeerId
  private let prevLogIndex: LogIndex
  private let prevLogTerm: Term
  let entries: [LogEntry]
  private let leaderCommit: LogIndex
  private let rpcId: UInt64
  private let traceHeaders: [String: String]

  init(_ request: AppendEntries.Args) {
    term = request.term
    leaderId = request.leaderId
    prevLogIndex = request.prevLogIndex
    prevLogTerm = request.prevLogTerm
    entries = Array(request.entries)
    leaderCommit = request.leaderCommit
    rpcId = request.rpcId
    traceHeaders = request.traceHeaders
  }

  var arguments: AppendEntries.Args {
    .init(
      term: term, leaderId: leaderId, prevLogIndex: prevLogIndex, prevLogTerm: prevLogTerm,
      entries: entries[...], leaderCommit: leaderCommit, rpcId: rpcId, traceHeaders: traceHeaders)
  }
}

struct BodyReplication: Sendable {
  let request: RaftAppendRequest
  let references: Set<ValueReference>

  init(_ request: AppendEntries.Args) throws {
    var references: Set<ValueReference> = []
    var bodyBytes = 0
    var entryBytes = 0
    var count = 0
    let available = ReplicationLimits.availableEntryBytes(for: [request.leaderId])
    for entry in request.entries.prefix(ReplicationLimits.maximumEntries) {
      entryBytes += ReplicationLimits.entryBytes(entry)
      if entryBytes > available { break }
      guard entry.membership.map(ReplicationLimits.supports) != false else { throw RaftServiceError.invalidState }
      let extra = try LoggedMutation.references(in: entry).subtracting(references)
      for reference in extra {
        guard reference.digest.count == 32, (1...ReplicationLimits.maximumPayloadBytes).contains(reference.length)
        else { throw RaftServiceError.invalidState }
        bodyBytes += reference.length
      }
      // A single submitted mutation already passed both size checks. During catch-up, bound the combined transfer.
      if bodyBytes > ReplicationLimits.maximumPayloadBytes
        || (count > 0 && entryBytes + bodyBytes > ReplicationLimits.maximumPayloadBytes)
      {
        break
      }
      references.formUnion(extra)
      count += 1
    }
    guard count > 0 || request.entries.isEmpty else { throw RaftServiceError.invalidState }
    self.request = RaftAppendRequest(request.prefix(count))
    self.references = references
  }
}

extension StoreMutation where Value == RaftValue {
  func referenced() throws -> (mutation: LoggedMutation, bodies: ValueBodies) {
    var bodies: ValueBodies = [:]
    func reference(_ value: RaftValue) throws -> ValueReference {
      let bytes = try ValueReference.encode(value)
      let reference = ValueReference(bytes: bytes)
      bodies[reference] = bytes
      return reference
    }
    let mutation: LoggedMutation
    switch self {
    case .put(let key, let value): mutation = .put(key: key, value: try reference(value))
    case .delete(let key): mutation = .delete(key: key)
    case .job(let job): mutation = .job(job)
    case .recordBlob(let blob, let node, let target): mutation = .recordBlob(blob, nodeID: node, targetCopies: target)
    case .batch(let batch):
      let conditions = try batch.conditions.map { StoreCondition(key: $0.key, equals: try $0.equals.map(reference)) }
      let writes = try batch.writes.map { write -> StoreWrite<ValueReference> in
        switch write {
        case .put(let key, let value): .put(key: key, value: try reference(value))
        case .delete(let key): .delete(key: key)
        }
      }
      mutation = .batch(.init(conditions: conditions, writes: writes, jobs: batch.jobs))
    }
    return (mutation, bodies)
  }
}

extension StoreMutation where Value == ValueReference {
  static func references(in entry: LogEntry) throws -> Set<ValueReference> {
    guard !entry.isNoOp, entry.membership == nil else { return [] }
    switch try JSONDecoder().decode(Self.self, from: entry.command) {
    case .put(_, let reference): return [reference]
    case .batch(let batch):
      var references = Set(batch.conditions.compactMap(\.equals))
      for case .put(_, let reference) in batch.writes { references.insert(reference) }
      return references
    case .delete, .job, .recordBlob: return []
    }
  }
}

extension RaftStorage {
  static func readValue(_ record: Record, in view: borrowing Tree.ReadSnapshot) async throws -> RaftValue {
    guard case .value(let reference) = record,
      case .body(let bytes) = try await view.value(for: "body", sortKey: reference.key), bytes.count == reference.length
    else { throw RaftServiceError.invalidState }
    return try JSONDecoder().decode(RaftValue.self, from: bytes)
  }

  func bodies(for references: Set<ValueReference>) async throws -> ValueBodies {
    try await tree.withReadSnapshot { view in
      var bodies: ValueBodies = [:]
      for reference in references {
        guard case .body(let bytes) = try await view.value(for: "body", sortKey: reference.key),
          bytes.count == reference.length
        else { throw RaftServiceError.invalidState }
        bodies[reference] = bytes
      }
      return bodies
    }
  }

  func missingBodies(in references: Set<ValueReference>) async throws -> Set<ValueReference> {
    guard !references.isEmpty else { return [] }
    return try await tree.withReadSnapshot { view in
      var missing: Set<ValueReference> = []
      for reference in references {
        try Task.checkCancellation()
        switch try await view.value(for: "bodyUses", sortKey: reference.key) {
        case nil: missing.insert(reference)
        case .bodyUses(let count, reference.length) where count > 0: break
        default: throw RaftServiceError.invalidState
        }
      }
      return missing
    }
  }

  // The count covers each physical log row and each published state key. Snapshot files contain their own bodies.
  static func retain(
    _ reference: ValueReference, bodies: ValueBodies, in transaction: inout Tree.WriteTransaction
  ) async throws {
    let uses: Int
    switch try await transaction.value(for: "bodyUses", sortKey: reference.key) {
    case .bodyUses(let count, reference.length) where count > 0 && count < Int.max: uses = count + 1
    case nil:
      guard let bytes = bodies[reference], ValueReference(bytes: bytes) == reference else {
        throw RaftServiceError.invalidState
      }
      try await transaction.updateValue(.body(bytes), for: "body", sortKey: reference.key)
      uses = 1
    default: throw RaftServiceError.invalidState
    }
    try await transaction.updateValue(
      .bodyUses(count: uses, length: reference.length), for: "bodyUses", sortKey: reference.key)
  }

  static func release(_ reference: ValueReference, in transaction: inout Tree.WriteTransaction) async throws {
    guard
      case .bodyUses(let count, reference.length) = try await transaction.value(for: "bodyUses", sortKey: reference.key),
      count > 0
    else { throw RaftServiceError.invalidState }
    if count == 1 {
      try await transaction.removeValue(for: "bodyUses", sortKey: reference.key)
      try await transaction.removeValue(for: "body", sortKey: reference.key)
    } else {
      try await transaction.updateValue(
        .bodyUses(count: count - 1, length: reference.length), for: "bodyUses", sortKey: reference.key)
    }
  }

  @discardableResult
  static func setValue(
    _ reference: ValueReference?, for key: String, bodies: ValueBodies, in transaction: inout Tree.WriteTransaction
  ) async throws -> Bool {
    let previous: Record?
    if let reference {
      try await retain(reference, bodies: bodies, in: &transaction)
      previous = try await transaction.updateValue(.value(reference), for: "data", sortKey: key)
    } else {
      previous = try await transaction.removeValue(for: "data", sortKey: key)
    }
    if let previous {
      guard case .value(let old) = previous else { throw RaftServiceError.invalidState }
      try await release(old, in: &transaction)
    }
    return previous != nil
  }
}
