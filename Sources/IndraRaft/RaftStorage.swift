import BTree
import Crypto
import Foundation
import IndraRuntime
import OrderedCollections
import RaftCore
import TCPActorSystem
import _NIOFileSystem

import struct SystemPackage.Errno
import struct SystemPackage.StatFS

#if canImport(Darwin)
import Darwin
#elseif canImport(Musl)
import Musl
#else
import Glibc
#endif

enum RaftServiceError: CodableRPCError, CustomStringConvertible, Equatable {
  case storeInUse
  case wrongReplica
  case invalidState
  case stopped
  case requestConflict
  case awaitingBootstrap
  case noLeader
  case snapshotChanged
  case insufficientSnapshotSpace
  case commandTooLarge

  var description: String {
    switch self {
    case .storeInUse: "The Raft directory is already in use"
    case .wrongReplica: "Raft replica identity mismatch (cluster, store, node, or bootstrap)"
    case .invalidState: "Invalid Raft storage state"
    case .stopped: "The Raft service is stopped"
    case .requestConflict: "The request ID was already used for a different write"
    case .awaitingBootstrap: "Waiting for a replica of the configured store"
    case .noLeader: "No Raft leader with a quorum responded"
    case .snapshotChanged: "The replica has a newer snapshot. Press R to reload."
    case .insufficientSnapshotSpace: "Insufficient disk space for the Raft snapshot"
    case .commandTooLarge: "The Raft command exceeds the supported size"
    }
  }
}

typealias RaftMutation = StoreMutation<RaftValue>
typealias LoggedMutation = StoreMutation<ValueReference>

enum StoreMutation<Value: Codable & Equatable & Sendable>: Codable, Sendable {
  case put(key: String, value: Value)
  case delete(key: String)
  case batch(MutationBatch<Value>)
  case job(JobMutation)
  case recordBlob(BlobRef, nodeID: UUID, targetCopies: Int)

  func encode() throws -> Data {
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys]
    return try encoder.encode(self)
  }
}

struct RaftReceipt: Codable, Sendable {
  let digest: Data
  let index: UInt64
  let removed: Bool?
  let outcome: StoreOutcome?

  func matches(_ command: Data) -> Bool { digest == Data(SHA256.hash(data: command)) }
}

struct RaftStorage: Sendable {
  private static let snapshotDiskReserve: UInt64 = 64 * 1_024 * 1_024
  private static let directoryOptions = OpenOptions.Directory(followSymbolicLinks: false, closeOnExec: true)
  private static let readOptions = OpenOptions.Read(followSymbolicLinks: false, closeOnExec: true)

  enum SnapshotUpdate: Sendable {
    case compact(RaftSnapshotFile)
    case install(RaftSnapshotFile)

    var file: RaftSnapshotFile {
      switch self {
      case .compact(let file), .install(let file): file
      }
    }
  }

  struct Header: Codable, Sendable {
    let node: String
    let cluster: String
    let storeID: String
    let term: Term
    let votedFor: PeerId?
    let commitIndex: LogIndex
    let lastIndex: LogIndex
    let baseIndex: LogIndex
    let initialMembership: ClusterMembership?
    let snapshotImage: RaftSnapshotFile.Image?
  }

  enum Record: DiskBTreeValue {
    static let diskSchemaID = "indras:raft-service:v4"

    case header(Header)
    case log(LogEntry)
    case retiredVoter
    case applied(LogIndex)
    case value(ValueReference)
    case body(Data)
    case bodyUses(count: Int, length: Int)
    case receipt(RaftReceipt)
    case job(JobRow)
    case blob(BlobReplicas)
    case blobPlacement

    var appliedIndex: LogIndex? {
      if case .applied(let index) = self { return index }
      return nil
    }

    var storedReceipt: RaftReceipt? {
      if case .receipt(let receipt) = self { return receipt }
      return nil
    }
  }

  typealias Tree = DiskBTree<String, String, Record>
  let tree: Tree
  private let directory: FilePath
  private let lock: ReadWriteFileHandle
  let node: String
  private let cluster: String
  private let storeID: String

  static func open(in directory: FilePath, node: String, cluster: String, storeID: String) async throws -> Self {
    let lock = try await lockDirectory(directory)
    do {
      let tree: Tree
      do {
        tree = try await Tree.open(in: directory)
      } catch .storeNotFound {
        tree = try await Tree.create(in: directory)
      }
      return Self(tree: tree, directory: directory, lock: lock, node: node, cluster: cluster, storeID: storeID)
    } catch {
      try? await withTaskCancellationShield { try await lock.close() }
      throw error
    }
  }

  static func lockDirectory(_ directory: FilePath) async throws -> ReadWriteFileHandle {
    let lock = try await FileSystem.shared.openFile(
      forReadingAndWritingAt: directory.appending("raft.lock"),
      options: .init(
        existingFile: .open, newFile: .init(permissions: .ownerReadWrite, transactionalCreation: false),
        followSymbolicLinks: false, closeOnExec: true))
    do {
      guard try await lock.info().type == .regular else { throw RaftServiceError.invalidState }
      try await lock.withUnsafeDescriptor { fd in
        while flock(fd.rawValue, LOCK_EX | LOCK_NB) != 0 {
          let cause = Errno(rawValue: errno)
          if cause == .interrupted { continue }
          if cause == .wouldBlock { throw RaftServiceError.storeInUse }
          throw cause
        }
      }
      return lock
    } catch {
      try? await withTaskCancellationShield { try await lock.close() }
      throw error
    }
  }

  func close() async throws {
    try await withTaskCancellationShield { try await lock.close() }
  }

  func load() async throws -> (state: PersistentState, applied: LogIndex, snapshot: RaftSnapshotFile?) {
    let (state, applied, snapshot) = try await tree.withReadSnapshot { view in
      let applied = try Self.readApplied(try await view.value(for: "meta", sortKey: "applied"))
      let generation = try Self.readApplied(try await view.value(for: "meta", sortKey: "stateGeneration"))
      let catalogGeneration = try Self.readApplied(try await view.value(for: "meta", sortKey: "blobGeneration"))
      guard generation <= applied, catalogGeneration <= applied else { throw RaftServiceError.invalidState }
      let header: Header
      switch try await view.value(for: "meta", sortKey: "raft") {
      case nil:
        let first = try await view.scan(
          partition: "log", range: nil, after: nil, limit: 1, byteLimit: Self.readPageBytes)
        guard applied == 0, first.entries.isEmpty else { throw RaftServiceError.invalidState }
        header = Header(
          node: node, cluster: cluster, storeID: storeID, term: 0, votedFor: nil, commitIndex: 0, lastIndex: 0,
          baseIndex: 0, initialMembership: nil, snapshotImage: nil)
      case .header(let stored):
        guard stored.node == node, stored.cluster == cluster, stored.storeID == storeID
        else { throw RaftServiceError.wrongReplica }
        header = stored
      default:
        throw RaftServiceError.invalidState
      }

      let base = header.baseIndex
      guard header.initialMembership.map(ReplicationLimits.supports) != false else {
        throw RaftServiceError.invalidState
      }
      let available = ReplicationLimits.availableEntryBytes(for: [node])
      guard base <= applied, applied <= header.commitIndex, header.commitIndex <= header.lastIndex,
        header.lastIndex < LogIndex.max
      else { throw RaftServiceError.invalidState }
      var file: RaftSnapshotFile?
      var log: [LogEntry] = .sentinel
      if let image = header.snapshotImage {
        guard base > 0 else { throw RaftServiceError.invalidState }
        file = try await withSnapshotHandle(image) { handle in
          let file = try await RaftSnapshotFile.read(image, from: handle, version: RaftSnapshotFile.formatVersion)
          try await RaftSnapshotFile.verifyChecksum(image, from: handle)
          return file
        }
        guard let boundary = file?.boundary, boundary.index == base else { throw RaftServiceError.invalidState }
        log = [LogEntry(term: boundary.term, membership: boundary.membership)]
      } else if base != 0 {
        throw RaftServiceError.invalidState
      }
      // The published snapshot boundary makes the old prefix unreachable immediately.
      // Physical cleanup can be interrupted and resumed across process exits.
      var after = base == 0 ? nil : Self.logKey(base)
      repeat {
        let page = try await view.scan(
          partition: "log", range: nil, after: after, limit: 128, byteLimit: Self.readPageBytes)
        for record in page.entries {
          let index = base + LogIndex(log.count)
          guard index <= header.lastIndex, record.sortKey == Self.logKey(index),
            case .log(let entry) = record.value
          else { throw RaftServiceError.invalidState }
          try ReplicationLimits.validateStoredEntry(entry, availableBytes: available)
          log.append(entry)
        }
        after = page.nextAfter
      } while after != nil
      guard base + LogIndex(log.count - 1) == header.lastIndex else { throw RaftServiceError.invalidState }
      let state = PersistentState(
        currentTerm: header.term, votedFor: header.votedFor, log: log, commitIndex: header.commitIndex,
        logBaseIndex: base, snapshot: file?.boundary.consensusSnapshot, initialMembership: header.initialMembership)
      try state.validate(previouslyValidatedSnapshot: nil)
      var retired = Set(header.initialMembership?.retiredVoters ?? [])
      for entry in log.prefix(Int(applied - base) + 1) {
        if let membership = entry.membership { retired.formUnion(membership.retiredVoters) }
      }
      var cursor: String?
      repeat {
        let page = try await view.scan(
          partition: "retiredVoter", range: nil, after: cursor, limit: 128, byteLimit: Self.readPageBytes)
        for row in page.entries {
          guard case .retiredVoter = row.value, retired.remove(row.sortKey) != nil else {
            throw RaftServiceError.invalidState
          }
        }
        cursor = page.nextAfter
      } while cursor != nil
      guard retired.isEmpty else { throw RaftServiceError.invalidState }
      return (state, applied, file)
    }
    try await removeOrphanSnapshots(keeping: snapshot?.image)
    return (state, applied, snapshot)
  }

  func persist(
    _ state: PersistentState, replacing previous: PersistentState, bodies: ValueBodies, snapshot: SnapshotUpdate?,
    beforeCommit: (@Sendable () async throws -> Void)?
  ) async throws {
    try state.validate(previouslyValidatedSnapshot: previous.snapshot)
    let available = ReplicationLimits.availableEntryBytes(for: [node])
    let base = state.logBaseIndex
    let priorBase = previous.logBaseIndex
    let last = base + LogIndex(state.log.count - 1)
    let priorLast = priorBase + LogIndex(previous.log.count - 1)
    guard previous.initialMembership == nil || state.initialMembership == previous.initialMembership else {
      throw RaftServiceError.wrongReplica
    }
    guard base >= priorBase, state.commitIndex >= previous.commitIndex,
      state.currentTerm >= previous.currentTerm,
      state.snapshot?.lastIncludedIndex == (base == 0 ? nil : base),
      base == priorBase || snapshot != nil
    else { throw RaftServiceError.invalidState }
    if let file = snapshot?.file, file.boundary.consensusSnapshot != state.snapshot {
      throw RaftServiceError.invalidState
    }
    let overlap = max(base, priorBase) + 1
    for index in overlap..<max(overlap, previous.commitIndex + 1) {
      guard index <= last,
        state.log[Int(index - base)] == previous.log[Int(index - priorBase)]
      else { throw RaftServiceError.invalidState }
    }
    try await tree.withWriteTransaction { transaction in
      let old = try await transaction.value(for: "meta", sortKey: "raft")
      let prior: Header?
      switch old {
      case nil:
        guard priorLast == 0, previous.currentTerm == 0 else { throw RaftServiceError.invalidState }
        prior = nil
      case .header(let saved):
        guard saved.node == node, saved.cluster == cluster, saved.initialMembership == previous.initialMembership,
          saved.storeID == storeID, saved.baseIndex == priorBase,
          saved.lastIndex == priorLast, saved.term == previous.currentTerm, saved.commitIndex == previous.commitIndex
        else { throw RaftServiceError.invalidState }
        prior = saved
      default:
        throw RaftServiceError.invalidState
      }
      if previous.initialMembership == nil, let initial = state.initialMembership {
        guard ReplicationLimits.supports(initial) else { throw RaftServiceError.invalidState }
        for peer in initial.retiredVoters {
          try await transaction.updateValue(.retiredVoter, for: "retiredVoter", sortKey: peer)
        }
      }
      if case .install(let file) = snapshot {
        guard base > previous.commitIndex else { throw RaftServiceError.invalidState }
        try await installSnapshotRecords(file, in: &transaction)
        try await transaction.updateValue(.applied(base), for: "meta", sortKey: "applied")
      } else if snapshot != nil {
        let applied = try Self.readApplied(try await transaction.value(for: "meta", sortKey: "applied"))
        guard base <= applied, base > priorBase else {
          throw RaftServiceError.invalidState
        }
      }
      var released: [ValueReference] = []
      if last < priorLast {
        for index in (last + 1)...priorLast {
          if case .log(let old) = try await transaction.removeValue(for: "log", sortKey: Self.logKey(index)) {
            released.append(contentsOf: try LoggedMutation.references(in: old))
          }
        }
      }
      for index in (base + 1)..<(last + 1) {
        let entry = state.log[Int(index - base)]
        if index > priorLast || previous.log[Int(index - priorBase)] != entry {
          try ReplicationLimits.validateStoredEntry(entry, availableBytes: available)
          for reference in try LoggedMutation.references(in: entry) {
            try await Self.retain(reference, bodies: bodies, in: &transaction)
          }
          if case .log(let old) = try await transaction.updateValue(
            .log(entry), for: "log", sortKey: Self.logKey(index))
          {
            released.append(contentsOf: try LoggedMutation.references(in: old))
          }
        }
      }
      for reference in released { try await Self.release(reference, in: &transaction) }
      let header = Header(
        node: node, cluster: cluster, storeID: storeID, term: state.currentTerm, votedFor: state.votedFor,
        commitIndex: state.commitIndex, lastIndex: last, baseIndex: base, initialMembership: state.initialMembership,
        snapshotImage: snapshot?.file.image ?? prior?.snapshotImage)
      try await transaction.updateValue(.header(header), for: "meta", sortKey: "raft")
      try await beforeCommit?()
    }
  }

  /// Reclaim one bounded batch between consensus events using the durable boundary.
  func reclaimCompactedLog() async throws -> Bool {
    try await tree.withWriteTransaction { transaction in
      guard case .header(let header) = try await transaction.value(for: "meta", sortKey: "raft"),
        header.baseIndex > 0
      else { return false }
      let boundary = Self.logKey(header.baseIndex)
      let page = try await transaction.scan(
        partition: "log", range: nil, after: nil, limit: 8, byteLimit: Self.readPageBytes)
      for entry in page.entries {
        guard entry.sortKey <= boundary else { return false }
        guard case .log(let old) = entry.value else { throw RaftServiceError.invalidState }
        for reference in try LoggedMutation.references(in: old) { try await Self.release(reference, in: &transaction) }
        try await transaction.removeValue(for: "log", sortKey: entry.sortKey)
      }
      return page.nextAfter != nil
    }
  }

  private static func clear(_ partition: String, in transaction: inout Tree.WriteTransaction) async throws {
    var after: String?
    repeat {
      let page = try await transaction.scan(
        partition: partition, range: nil, after: after, limit: 128, byteLimit: Self.readPageBytes)
      for entry in page.entries {
        if case .value(let reference) = entry.value { try await release(reference, in: &transaction) }
        try await transaction.removeValue(for: partition, sortKey: entry.sortKey)
      }
      after = page.nextAfter
    } while after != nil
  }

  @concurrent func makeSnapshot(
    boundary: RaftSnapshotFile.Boundary, onPinned: @Sendable () -> Void
  ) async throws -> RaftSnapshotFile {
    try await tree.withReadSnapshot { view in
      guard try Self.readApplied(try await view.value(for: "meta", sortKey: "applied")) == boundary.index else {
        throw RaftServiceError.invalidState
      }
      onPinned()
      let draft = try await createSnapshotDraft()
      do {
        var writer = RaftSnapshotFile.Writer(draft: draft)
        try await writer.writeHeader(boundary, version: RaftSnapshotFile.formatVersion)
        var cursor: String?
        var count = 0
        let retired = boundary.membership.retiredVoters
        repeat {
          let page = try await view.scan(
            partition: "retiredVoter", range: nil, after: cursor, limit: 128, byteLimit: Self.readPageBytes)
          for row in page.entries {
            guard case .retiredVoter = row.value, count < retired.count, retired[count] == row.sortKey else {
              throw RaftServiceError.invalidState
            }
            try await writer.write(row.sortKey)
            count += 1
          }
          cursor = page.nextAfter
        } while cursor != nil
        guard count == retired.count else { throw RaftServiceError.invalidState }
        let entriesOffset = writer.offset
        var values = 0
        var receipts = 0
        var after: String?
        repeat {
          let page = try await view.scan(
            partition: "data", range: nil, after: after, limit: 128, byteLimit: Self.readPageBytes)
          for record in page.entries {
            let value = try await Self.readValue(record.value, in: view)
            try await writer.write(RaftSnapshotValue(key: record.sortKey, value: value))
            values += 1
          }
          after = page.nextAfter
        } while after != nil
        repeat {
          let page = try await view.scan(
            partition: "request", range: nil, after: after, limit: 128, byteLimit: Self.readPageBytes)
          for record in page.entries {
            guard let id = UUID(uuidString: record.sortKey), let receipt = record.value.storedReceipt else {
              throw RaftServiceError.invalidState
            }
            try await writer.write(RaftSnapshotFile.Receipt(id: id, result: receipt))
            receipts += 1
          }
          after = page.nextAfter
        } while after != nil
        let blobCount = try await Self.writeBlobSnapshot(from: view, to: &writer)
        for partition in JobPartition.allCases {
          repeat {
            let page = try await view.scan(
              partition: partition.rawValue, range: nil, after: after, limit: 128, byteLimit: Self.readPageBytes)
            for entry in page.entries {
              guard case .job(let row) = entry.value else { throw RaftServiceError.invalidState }
              try await writer.write(JobSnapshotRow(partition: partition, key: entry.sortKey, row: row))
            }
            after = page.nextAfter
          } while after != nil
        }
        let generation = try Self.readApplied(try await view.value(for: "meta", sortKey: "stateGeneration"))
        let catalogGeneration = try Self.readApplied(try await view.value(for: "meta", sortKey: "blobGeneration"))
        let image = try await writer.finish(
          values: values, receipts: receipts, blobs: blobCount, stateGeneration: generation,
          catalogGeneration: catalogGeneration)
        try await sealSnapshotDraft(draft)
        return RaftSnapshotFile(
          image: image, boundary: boundary, stateGeneration: generation, valueCount: values, receiptCount: receipts,
          entriesOffset: entriesOffset, blobCount: blobCount, catalogGeneration: catalogGeneration)
      } catch {
        await discardSnapshotDraft(draft)
        throw error
      }
    }
  }

  private func installSnapshotRecords(
    _ snapshot: RaftSnapshotFile, in transaction: inout Tree.WriteTransaction
  ) async throws {
    let file = try await openSnapshotHandle(snapshot.image)
    defer { try? await withTaskCancellationShield { try await file.close() } }
    var reader = try await snapshot.readEntries(from: file, version: RaftSnapshotFile.formatVersion)
    for peer in snapshot.boundary.membership.retiredVoters {
      try await transaction.updateValue(.retiredVoter, for: "retiredVoter", sortKey: peer)
    }
    try await transaction.updateValue(.applied(snapshot.stateGeneration), for: "meta", sortKey: "stateGeneration")
    try await transaction.updateValue(.applied(snapshot.catalogGeneration), for: "meta", sortKey: "blobGeneration")
    try await Self.clear("data", in: &transaction)
    try await Self.clear("request", in: &transaction)
    try await Self.clear("blob", in: &transaction)
    try await Self.clear("blobPlacement", in: &transaction)
    for partition in JobPartition.allCases { try await Self.clear(partition.rawValue, in: &transaction) }
    for _ in 0..<snapshot.valueCount {
      let record = try await reader.read(RaftSnapshotValue.self)
      let bytes = try ValueReference.encode(record.value)
      let reference = ValueReference(bytes: bytes)
      try Self.validateSnapshotRecord(.value(reference), partition: "data", key: record.key)
      guard reference.length <= ReplicationLimits.maximumPayloadBytes,
        try await Self.setValue(reference, for: record.key, bodies: [reference: bytes], in: &transaction) == false
      else {
        throw RaftServiceError.invalidState
      }
    }
    for _ in 0..<snapshot.receiptCount {
      let record = try await reader.read(RaftSnapshotFile.Receipt.self)
      let receipt = record.result
      let key = record.id.uuidString
      try Self.validateSnapshotRecord(.receipt(receipt), partition: "request", key: key)
      guard receipt.index > 0, receipt.index <= snapshot.boundary.index, receipt.digest.count == 32,
        try await transaction.updateValue(.receipt(receipt), for: "request", sortKey: key) == nil
      else { throw RaftServiceError.invalidState }
    }
    for _ in 0..<snapshot.blobCount {
      try await Self.restoreBlob(reader.read(BlobReplicas.self), in: &transaction)
    }
    while !reader.isAtEnd {
      let entry = try await reader.read(JobSnapshotRow.self)
      try Self.validateSnapshotJob(entry)
      let partition = entry.partition.rawValue
      try Self.validateSnapshotRecord(.job(entry.row), partition: partition, key: entry.key)
      guard try await transaction.updateValue(.job(entry.row), for: partition, sortKey: entry.key) == nil
      else { throw RaftServiceError.invalidState }
    }
  }

  private static func validateSnapshotRecord(_ record: Record, partition: String, key: String) throws {
    do {
      if case .value = record {
        try Tree.validateRecord(record, for: partition, sortKey: key)
      } else {
        try Tree.validateInlineRecord(record, for: partition, sortKey: key)
      }
    } catch {
      throw RaftServiceError.invalidState
    }
  }

  func requireSnapshotSpace(for length: UInt64) async throws {
    let available = try await lock.withUnsafeDescriptor { descriptor in
      try StatFS(descriptor, retryOnInterrupt: true).availableSpace
    }
    let reserve = Self.snapshotDiskReserve
    guard available >= reserve, length <= available - reserve else {
      throw RaftServiceError.insufficientSnapshotSpace
    }
  }

  static func isSnapshotSpaceError(_ error: any Error) -> Bool {
    let errno: Errno
    switch error {
    case RaftServiceError.insufficientSnapshotSpace:
      return true
    case let cause as Errno:
      errno = cause
    case DiskBTreeError.io(cause: .posix(let code)):
      errno = Errno(rawValue: code)
    case let error as FileSystemError:
      guard let cause = error.cause as? FileSystemError.SystemCallError else { return false }
      errno = cause.errno
    default:
      return false
    }
    return errno == .noSpace || errno == .diskQuotaExceeded
  }

  func createSnapshotDraft() async throws -> RaftSnapshotFile.Draft {
    let id = UUID()
    let file = try await FileSystem.shared.openFile(
      forReadingAndWritingAt: snapshotPath(id),
      options: .init(
        existingFile: .none, newFile: .init(permissions: .ownerReadWrite, transactionalCreation: false),
        followSymbolicLinks: false, closeOnExec: true))
    return RaftSnapshotFile.Draft(id: id, file: file)
  }

  // Make the file and its name durable before the tree can publish the pointer.
  func sealSnapshotDraft(_ draft: RaftSnapshotFile.Draft) async throws {
    try await draft.file.synchronize()
    try await draft.file.close()
    try await FileSystem.shared.withDirectoryHandle(atPath: directory, options: Self.directoryOptions) {
      try await $0.synchronize()
    }
  }

  func openSnapshotHandle(_ image: RaftSnapshotFile.Image) async throws -> ReadFileHandle {
    try await FileSystem.shared.openFile(forReadingAt: directory.appending(image.name), options: Self.readOptions)
  }

  func withSnapshotHandle<Result: Sendable>(
    _ image: RaftSnapshotFile.Image, execute: @Sendable (ReadFileHandle) async throws -> Result
  ) async throws -> Result {
    try await FileSystem.shared.withFileHandle(
      forReadingAt: directory.appending(image.name), options: Self.readOptions, execute: execute)
  }

  func discardSnapshotDraft(_ draft: RaftSnapshotFile.Draft) async {
    await withTaskCancellationShield {
      try? await draft.file.close()
      await discardSnapshot(draft.id)
    }
  }

  func discardSnapshot(_ id: UUID) async {
    await withTaskCancellationShield {
      _ = try? await FileSystem.shared.removeItem(at: snapshotPath(id), strategy: .sequential, recursively: false)
    }
  }

  private func removeOrphanSnapshots(keeping image: RaftSnapshotFile.Image?) async throws {
    try await FileSystem.shared.withDirectoryHandle(atPath: directory, options: Self.directoryOptions) { handle in
      let prefix = RaftSnapshotFile.namePrefix
      for try await entry in handle.listContents(recursive: false) where entry.type == .regular {
        let name = entry.name.string
        guard name.hasPrefix(prefix), let id = UUID(uuidString: String(name.dropFirst(prefix.count))),
          name == prefix + id.uuidString, id != image?.id
        else { continue }
        await discardSnapshot(id)
      }
    }
  }

  private func snapshotPath(_ id: UUID) -> FilePath {
    directory.appending(RaftSnapshotFile.namePrefix + id.uuidString)
  }

  static func validate(_ mutation: LoggedMutation, entry: LogEntry, at index: LogIndex) throws {
    switch mutation {
    case .put(let key, let value):
      try Tree.validateRecord(.value(value), for: "data", sortKey: key)
    case .delete(let key):
      try Tree.validateRecord(.retiredVoter, for: "data", sortKey: key)
    case .batch(let batch):
      for submission in batch.jobs { try validateSubmission(submission) }
      for condition in batch.conditions {
        try Tree.validateRecord(
          condition.equals.map(Record.value) ?? .retiredVoter, for: "data", sortKey: condition.key)
      }
      for write in batch.writes {
        switch write {
        case .put(let key, let value): try Tree.validateRecord(.value(value), for: "data", sortKey: key)
        case .delete(let key): try Tree.validateRecord(.retiredVoter, for: "data", sortKey: key)
        }
      }
    case .job(.enqueue(let job)): try validateSubmission(job)
    case .job(.finish(let id, _, let outcome, _)): try validateFinish(id, outcome: outcome)
    case .job: break
    case .recordBlob(_, _, let targetCopies):
      guard targetCopies > 0 else { throw BlobStoreError.invalidCopyCount }
    }
    try validateLog(entry, index: index)
  }

  static func validateLog(_ entry: LogEntry, index: LogIndex) throws {
    try Tree.validateRecord(.log(entry), for: "log", sortKey: logKey(index))
  }

  func apply(
    _ entry: LogEntry, at index: LogIndex, beforeCommit: (@Sendable () throws -> Void)?
  ) async throws -> RaftReceipt? {
    try await tree.withWriteTransaction { transaction in
      let header = try await transaction.value(for: "meta", sortKey: "raft")
      let persisted = try await transaction.value(for: "log", sortKey: Self.logKey(index))
      guard case .header(let state) = header, index <= state.commitIndex,
        case .log(let saved) = persisted, saved == entry
      else { throw RaftServiceError.invalidState }
      let applied = try Self.readApplied(try await transaction.value(for: "meta", sortKey: "applied"))
      guard index <= applied + 1 else { throw RaftServiceError.invalidState }
      let receipt: RaftReceipt?
      if let operation = entry.membership?.operation, !operation.pending {
        let intent = operation.intent
        if let prior = try await transaction.value(for: "request", sortKey: intent.id.uuidString) {
          guard let saved = prior.storedReceipt, saved.index == index, saved.digest == intent.digest, index <= applied
          else { throw RaftServiceError.invalidState }
          receipt = saved
        } else {
          guard index > applied else { throw RaftServiceError.invalidState }
          let outcome: StoreOutcome?
          if case .timedOut = operation { outcome = .membershipTimedOut } else { outcome = nil }
          let result = RaftReceipt(digest: intent.digest, index: index, removed: nil, outcome: outcome)
          try await transaction.updateValue(.receipt(result), for: "request", sortKey: intent.id.uuidString)
          receipt = result
        }
      } else if entry.isNoOp || entry.membership != nil {
        receipt = nil
      } else {
        guard let request = entry.request, request.requestId == 0, let id = UUID(uuidString: request.client) else {
          throw RaftServiceError.invalidState
        }
        let saved = try await transaction.value(for: "request", sortKey: id.uuidString)
        if let saved {
          guard let prior = saved.storedReceipt, prior.index <= applied else { throw RaftServiceError.invalidState }
          guard prior.matches(entry.command) else { throw RaftServiceError.requestConflict }
          receipt = prior
        } else {
          guard index > applied else { throw RaftServiceError.invalidState }
          let mutation = try JSONDecoder().decode(LoggedMutation.self, from: entry.command)
          var removed: Bool?
          var outcome: StoreOutcome?
          let stateChanged: Bool
          switch mutation {
          case .put(let key, let value):
            try await Self.setValue(value, for: key, bodies: [:], in: &transaction)
            stateChanged = true
          case .delete(let key):
            removed = try await Self.setValue(nil, for: key, bodies: [:], in: &transaction)
            stateChanged = removed == true
          case .batch(let batch):
            outcome = try await Self.apply(batch, in: &transaction)
            stateChanged = outcome == .accepted && !batch.writes.isEmpty
          case .job(let mutation):
            outcome = try await Self.apply(mutation, in: &transaction)
            stateChanged = false
          case .recordBlob(let blob, let node, let target):
            outcome = try await Self.recordBlob(blob, on: node, targetCopies: target, at: index, in: &transaction)
            stateChanged = false
          }
          if stateChanged {
            try await transaction.updateValue(.applied(index), for: "meta", sortKey: "stateGeneration")
          }
          let result = RaftReceipt(
            digest: Data(SHA256.hash(data: entry.command)), index: index, removed: removed, outcome: outcome)
          try await transaction.updateValue(.receipt(result), for: "request", sortKey: id.uuidString)
          receipt = result
        }
      }
      if index > applied {
        if let membership = entry.membership {
          for peer in membership.retiredVoters {
            try await transaction.updateValue(.retiredVoter, for: "retiredVoter", sortKey: peer)
          }
        }
        try await transaction.updateValue(.applied(index), for: "meta", sortKey: "applied")
        try beforeCommit?()
      }
      return receipt
    }
  }

  func value(for key: String) async throws -> RaftValue? {
    try await tree.withReadSnapshot { view in
      guard let record = try await view.value(for: "data", sortKey: key) else { return nil }
      return try await Self.readValue(record, in: view)
    }
  }

  func receipt(for id: UUID) async throws -> RaftReceipt? {
    guard let record = try await tree.value(for: "request", sortKey: id.uuidString) else { return nil }
    guard let receipt = record.storedReceipt else { throw RaftServiceError.invalidState }
    return receipt
  }

  static func readApplied(_ record: Record?) throws -> LogIndex {
    guard let record else { return 0 }
    guard let index = record.appliedIndex, index < LogIndex.max else { throw RaftServiceError.invalidState }
    return index
  }

  private static func logKey(_ index: LogIndex) -> String {
    let digits = String(index, radix: 16, uppercase: false)
    return String(repeating: "0", count: 16 - digits.utf8.count) + digits
  }
}
