package import Foundation
import IndraRuntime
import RaftCore

package struct RaftInspection: Codable, Sendable, Equatable {
  package static let commandName = "indra.raft.inspect.v3"

  package enum Query: Codable, Sendable, Equatable {
    case log(before: UInt64?)
    case snapshot(cursor: RaftSnapshotCursor?)
    case diagnostics(before: UInt64?)
  }

  package let peer: String
  package let group: RaftStoreIdentity
  package let query: Query

  package init(peer: String, group: RaftStoreIdentity, query: Query) {
    self.peer = peer
    self.group = group
    self.query = query
  }
}

package enum RaftInspectionReply: Codable, Sendable, Equatable {
  case log(RaftLogPage)
  case snapshot(RaftSnapshotPage?)
  case diagnostics(RaftDiagnosticsPage)
}

package struct RaftLogPage: Codable, Sendable, Equatable {
  package let compactedThrough: UInt64
  package let lastIndex: UInt64
  package let commitIndex: UInt64
  package let appliedIndex: UInt64
  package let entries: [RaftLogRecord]
  package let olderBefore: UInt64?
}

package struct RaftLogRecord: Codable, Sendable, Equatable {
  package enum JobAction: Codable, Sendable, Equatable {
    case enqueue
    case claim(worker: UUID, attempt: UInt64)
    case renew(token: UInt64)
    case finish(token: UInt64, outcome: String)
    case expire(token: UInt64)
  }

  package enum Operation: Codable, Sendable, Equatable {
    case recordBlob(sha256: String, nodeID: UUID, targetCopies: Int)
    case put(key: String, value: RaftValue)
    case delete(key: String)
    // Keep the v2 job count and text alongside the details so peers can upgrade independently.
    case batch(writes: Int, jobs: Int, jobIDs: [UUID]?)
    case job(String, id: UUID?, action: JobAction?)
    case membership(RaftConfigurationStatus)
    case noOp
  }

  package let index: UInt64
  package let term: UInt64
  package let operation: Operation
  package let result: String?
}

package struct RaftSnapshotCursor: Codable, Sendable, Equatable {
  let index: UInt64
  let byteOffset: Int64
  let recordOffset: Int
}

package struct RaftSnapshotPage: Codable, Sendable, Equatable {
  package let cursor: RaftSnapshotCursor
  package let term: UInt64
  package let configuration: RaftConfigurationStatus?
  package let receiptCount: Int
  package let valueCount: Int
  package let values: [RaftSnapshotValue]
  package let nextCursor: RaftSnapshotCursor?

  package var index: UInt64 { cursor.index }
  package var offset: Int { cursor.recordOffset }
}

package struct RaftSnapshotValue: Codable, Sendable, Equatable {
  package let key: String
  package let value: RaftValue
}

package enum RaftClient {
  package static func configuredStore(socket: String) async throws -> RaftStoreIdentity {
    try await NodeControl.command(
      RaftStoreIdentity.commandName, input: RaftStoreIdentity.Query.configured, returning: RaftStoreIdentity.self,
      socket: socket, timeout: .seconds(1))
  }

  package static func changeMembership(
    _ change: MembershipChange, group: RaftStoreIdentity?, requestID: UUID, socket: String
  ) async throws
    -> UInt64
  {
    let reply = try await NodeControl.command(
      RaftForward.commandName,
      input: RaftForward(peer: nil, group: group, request: .changeMembership(change, requestID: requestID)),
      returning: RaftReply.self, socket: socket, timeout: NodeControl.commandTimeout)
    return try reply.writeResult(for: requestID).index
  }

  package static func configureWorkerOnly(_ request: RaftWorkerOnly, socket: String) async throws {
    _ = try await NodeControl.command(
      RaftWorkerOnly.commandName, input: request, returning: RaftWorkerOnly.Reply.self,
      socket: socket, timeout: NodeControl.commandTimeout)
  }

  package static func inspect(_ request: RaftInspection, socket: String) async throws -> RaftInspectionReply {
    try await NodeControl.command(
      RaftInspection.commandName, input: request, returning: RaftInspectionReply.self, socket: socket,
      timeout: .seconds(8))
  }

  package static func put(
    key: String, value: RaftValue, group: RaftStoreIdentity, requestID: UUID, socket: String
  ) async throws -> UInt64 {
    let reply = try await NodeControl.command(
      RaftForward.commandName,
      input: RaftForward(peer: nil, group: group, request: .put(key: key, value: value, requestID: requestID)),
      returning: RaftReply.self, socket: socket, timeout: .seconds(10))
    return try reply.writeResult(for: requestID).index
  }
}

extension RaftConfigurationStatus {
  init(membership: ClusterMembership) {
    self.init(
      voters: Array(membership.voters), previousVoters: membership.oldVoters.map(Array.init),
      readers: Array(membership.readers))
  }
}
