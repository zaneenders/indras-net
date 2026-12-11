import BTree
import Foundation
package import IndraRuntime
import RaftCore
import _NIOFileSystem

package enum RaftUpgrade {
  package static func replica(_ configuration: NodeConfiguration) async throws -> Bool {
    guard case .replica(let path, _) = configuration.services.replicaHosting else {
      throw IndraError("Specify the configuration for a stopped Raft replica.")
    }
    let directory = FilePath(path)
    let lock = try await RaftStorage.lockDirectory(directory)
    defer { try? await withTaskCancellationShield { try await lock.close() } }
    do {
      let tree = try await RaftStorage.Tree.open(in: directory)
      _ = try await validateReplica(tree.value(for: "meta", sortKey: "raft"), configuration: configuration)
      return false
    } catch DiskBTreeError.incompatibleValueSchema {
      // Only the v3 schema is eligible for migration.
    }

    try await RaftStorage.Tree.upgradeValueSchema(in: directory, from: "indras:raft-service:v3") { transaction in
      let header = try await validateReplica(
        transaction.value(for: "meta", sortKey: "raft"), configuration: configuration)
      let applied = try await RaftStorage.readApplied(transaction.value(for: "meta", sortKey: "applied"))
      guard (header.baseIndex == 0) == (header.snapshotImage == nil), header.baseIndex <= applied,
        applied <= header.commitIndex, header.commitIndex <= header.lastIndex, header.lastIndex < LogIndex.max,
        header.initialMembership.map(ReplicationLimits.supports) != false
      else {
        throw RaftServiceError.invalidState
      }
      try await validateLegacyRecords(header: header, in: transaction)
      if let legacy = header.snapshotImage {
        let image = try await upgradeSnapshot(legacy, at: header.baseIndex, in: directory)
        let updated = RaftStorage.Header(
          node: header.node, cluster: header.cluster, storeID: header.storeID, term: header.term,
          votedFor: header.votedFor, commitIndex: header.commitIndex, lastIndex: header.lastIndex,
          baseIndex: header.baseIndex, initialMembership: header.initialMembership, snapshotImage: image)
        try await transaction.updateValue(.header(updated), for: "meta", sortKey: "raft")
      }
    }
    return true
  }

  private static func validateReplica(
    _ record: RaftStorage.Record?, configuration: NodeConfiguration
  ) throws -> RaftStorage.Header {
    guard case .header(let header) = record else { throw RaftServiceError.invalidState }
    guard header.node == configuration.id.uuidString, header.cluster == configuration.cluster,
      header.storeID == configuration.storeID.uuidString
    else { throw RaftServiceError.wrongReplica }
    return header
  }

  private static func validateLegacyRecords(
    header: RaftStorage.Header, in transaction: borrowing RaftStorage.Tree.WriteTransaction
  ) async throws {
    let decoder = JSONDecoder()
    let entryBytes = ReplicationLimits.availableEntryBytes(for: [header.node])
    var last = header.baseIndex
    var after: String?
    repeat {
      try Task.checkCancellation()
      let page = try await transaction.scan(
        partition: "log", range: nil, after: after, limit: 128, byteLimit: RaftStorage.readPageBytes)
      for record in page.entries {
        guard case .log(let entry) = record.value, let index = LogIndex(record.sortKey, radix: 16) else {
          throw RaftServiceError.invalidState
        }
        if index > header.baseIndex {
          guard index == last + 1, index <= header.lastIndex else { throw RaftServiceError.invalidState }
          try ReplicationLimits.validateStoredEntry(entry, availableBytes: entryBytes)
          last = index
        }
        if !entry.isNoOp && entry.membership == nil {
          let mutation = try decoder.decode(LoggedMutation.self, from: entry.command)
          try RaftStorage.validate(mutation, entry: entry, at: index)
        }
      }
      after = page.nextAfter
    } while after != nil
    guard last == header.lastIndex else { throw RaftServiceError.invalidState }
    repeat {
      try Task.checkCancellation()
      let page = try await transaction.scan(
        partition: "request", range: nil, after: after, limit: 128, byteLimit: RaftStorage.readPageBytes)
      for record in page.entries {
        guard case .receipt = record.value else { throw RaftServiceError.invalidState }
      }
      after = page.nextAfter
    } while after != nil
    for partition in JobPartition.allCases {
      repeat {
        try Task.checkCancellation()
        let page = try await transaction.scan(
          partition: partition.rawValue, range: nil, after: after, limit: 128, byteLimit: RaftStorage.readPageBytes)
        for record in page.entries {
          guard case .job(let row) = record.value else { throw RaftServiceError.invalidState }
          try RaftStorage.validateSnapshotJob(.init(partition: partition, key: record.sortKey, row: row))
        }
        after = page.nextAfter
      } while after != nil
    }
  }

  private static func upgradeSnapshot(
    _ legacy: RaftSnapshotFile.Image, at index: LogIndex, in directory: FilePath
  ) async throws -> RaftSnapshotFile.Image {
    let id = UUID()
    return try await FileSystem.shared.withDirectoryHandle(
      atPath: directory, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { handle in
      let image = try await handle.withFileHandle(
        forReadingAt: FilePath(legacy.name), options: .init(followSymbolicLinks: false, closeOnExec: true)
      ) { source in
        try await handle.withFileHandle(
          forReadingAndWritingAt: FilePath(RaftSnapshotFile.namePrefix + id.uuidString),
          options: .init(
            existingFile: .none, newFile: .init(permissions: .ownerReadWrite, transactionalCreation: true),
            followSymbolicLinks: false, closeOnExec: true)
        ) { destination in
          let image = try await RaftSnapshotFile.upgradeV6(
            legacy, at: index, from: source, to: .init(id: id, file: destination))
          try await destination.synchronize()
          return image
        }
      }
      // The new snapshot must be durable before the manifest can publish its pointer.
      try await handle.synchronize()
      return image
    }
  }
}
