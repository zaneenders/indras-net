import BTree
import Crypto
import Foundation
import IndraRuntime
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

enum RaftMutation: Codable, Sendable {
  case put(key: String, value: RaftValue)
  case delete(key: String)
  case batch(StoreBatch)
  case job(JobMutation)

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
  private static let legacySnapshotLimit = 32 * 1024 * 1024
  private static let legacyChunkBytes = 1_024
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
    let storeID: String?
    let term: Term
    let votedFor: PeerId?
    let commitIndex: LogIndex
    let lastIndex: LogIndex
    let baseIndex: LogIndex?
    let initialMembership: ClusterMembership?
    let snapshotBytes: Int?
    let snapshotImage: RaftSnapshotFile.Image?
  }

  enum Record: DiskBTreeValue {
    static let diskSchemaID = "indras:raft-service:v1"

    case header(Header)
    case log(LogEntry)
    case applied(LogIndex)
    case value(RaftValue)
    case receipt(RaftReceipt)
    case snapshotChunk(Data)
    case job(JobRow)

    var appliedIndex: LogIndex? {
      if case .applied(let index) = self { return index }
      return nil
    }

    var storedValue: RaftValue? {
      if case .value(let value) = self { return value }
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

  func close() async throws {
    try await withTaskCancellationShield { try await lock.close() }
  }

  func load() async throws -> (state: PersistentState, applied: LogIndex, snapshot: RaftSnapshotFile?) {
    let (state, applied, file, legacy) = try await tree.withReadSnapshot { view in
      let applied = try Self.readApplied(try await view.value(for: "meta", sortKey: "applied"))
      let header: Header
      switch try await view.value(for: "meta", sortKey: "raft") {
      case nil:
        let first = try await view.scan(partition: "log", after: nil, limit: 1)
        guard applied == 0, first.entries.isEmpty else { throw RaftServiceError.invalidState }
        header = Header(
          node: node, cluster: cluster, storeID: storeID, term: 0, votedFor: nil, commitIndex: 0, lastIndex: 0,
          baseIndex: nil, initialMembership: nil, snapshotBytes: nil, snapshotImage: nil)
      case .header(let stored):
        guard stored.node == node, stored.cluster == cluster,
          (stored.storeID ?? stored.initialMembership?.voters.first ?? stored.node) == storeID
        else { throw RaftServiceError.wrongReplica }
        header = stored
      default:
        throw RaftServiceError.invalidState
      }

      let base = header.baseIndex ?? 0
      guard base <= applied, applied <= header.commitIndex, header.commitIndex <= header.lastIndex,
        header.lastIndex < LogIndex.max
      else { throw RaftServiceError.invalidState }
      var file: RaftSnapshotFile?
      var legacy: RaftSnapshot?
      var log: [LogEntry] = .sentinel
      if let image = header.snapshotImage {
        guard base > 0, header.snapshotBytes == nil else { throw RaftServiceError.invalidState }
        file = try await withSnapshotHandle(image) { handle in
          let file = try await RaftSnapshotFile.read(image, from: handle)
          try await RaftSnapshotFile.verifyChecksum(image, from: handle)
          return file
        }
      } else if let count = header.snapshotBytes {
        guard base > 0, (1...Self.legacySnapshotLimit).contains(count) else { throw RaftServiceError.invalidState }
        var data = Data()
        data.reserveCapacity(count)
        for offset in stride(from: 0, to: count, by: Self.legacyChunkBytes) {
          guard
            case .snapshotChunk(let chunk) = try await view.value(
              for: "snapshot", sortKey: Self.logKey(LogIndex(offset))),
            chunk.count == min(Self.legacyChunkBytes, count - offset)
          else { throw RaftServiceError.invalidState }
          data.append(chunk)
        }
        let restored = try JSONDecoder().decode(RaftSnapshot.self, from: data)
        try restored.validate()
        legacy = restored
      }
      var snapshot = file?.boundary.consensusSnapshot
      if let legacy, let membership = legacy.membership {
        snapshot =
          RaftSnapshotFile.Boundary(
            index: legacy.lastIncludedIndex, term: legacy.lastIncludedTerm, membership: membership
          ).consensusSnapshot
      }
      if base > 0 {
        guard let snapshot, snapshot.lastIncludedIndex == base, let membership = snapshot.membership else {
          throw RaftServiceError.invalidState
        }
        log = [LogEntry(term: snapshot.lastIncludedTerm, membership: membership)]
      }
      // The published snapshot boundary makes the old prefix unreachable immediately.
      // Physical cleanup can be interrupted and resumed across process exits.
      var after = base == 0 ? nil : Self.logKey(base)
      repeat {
        let page = try await view.scan(partition: "log", after: after, limit: 128)
        for record in page.entries {
          let index = base + LogIndex(log.count)
          guard index <= header.lastIndex, record.sortKey == Self.logKey(index),
            case .log(let entry) = record.value
          else { throw RaftServiceError.invalidState }
          log.append(entry)
        }
        after = page.nextAfter
      } while after != nil
      guard base + LogIndex(log.count - 1) == header.lastIndex else { throw RaftServiceError.invalidState }
      let state = PersistentState(
        currentTerm: header.term, votedFor: header.votedFor, log: log, commitIndex: header.commitIndex,
        logBaseIndex: base, snapshot: snapshot, initialMembership: header.initialMembership)
      try state.validate(node: node, previouslyValidatedSnapshot: nil)
      return (state, applied, file, legacy)
    }
    let snapshot: RaftSnapshotFile?
    if let legacy {
      let migrated = try await migrateSnapshot(legacy)
      try await persist(state, replacing: state, snapshot: .compact(migrated), beforeCommit: nil)
      snapshot = migrated
    } else {
      snapshot = file
    }
    try await removeOrphanSnapshots(keeping: snapshot?.image)
    return (state, applied, snapshot)
  }

  func persist(
    _ state: PersistentState, replacing previous: PersistentState, snapshot: SnapshotUpdate?,
    beforeCommit: (@Sendable () async throws -> Void)?
  ) async throws {
    try state.validate(node: node, previouslyValidatedSnapshot: previous.snapshot)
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
          (saved.storeID ?? saved.initialMembership?.voters.first ?? saved.node) == storeID,
          (saved.baseIndex ?? 0) == priorBase,
          saved.lastIndex == priorLast, saved.term == previous.currentTerm, saved.commitIndex == previous.commitIndex
        else { throw RaftServiceError.invalidState }
        prior = saved
      default:
        throw RaftServiceError.invalidState
      }
      if case .install(let file) = snapshot {
        guard base > previous.commitIndex else { throw RaftServiceError.invalidState }
        try await installSnapshotRecords(file, in: &transaction)
        try await transaction.updateValue(.applied(base), for: "meta", sortKey: "applied")
      } else if snapshot != nil {
        let applied = try Self.readApplied(try await transaction.value(for: "meta", sortKey: "applied"))
        guard base <= applied, base > priorBase || prior?.snapshotBytes != nil else {
          throw RaftServiceError.invalidState
        }
      }
      if last < priorLast {
        for index in (last + 1)...priorLast {
          try await transaction.removeValue(for: "log", sortKey: Self.logKey(index))
        }
      }
      for index in (base + 1)..<(last + 1) {
        let entry = state.log[Int(index - base)]
        if index > priorLast || previous.log[Int(index - priorBase)] != entry {
          try await transaction.updateValue(.log(entry), for: "log", sortKey: Self.logKey(index))
        }
      }
      if snapshot != nil, prior?.snapshotBytes != nil {
        try await Self.clear("snapshot", in: &transaction)
      }
      let header = Header(
        node: node, cluster: cluster, storeID: storeID, term: state.currentTerm, votedFor: state.votedFor,
        commitIndex: state.commitIndex, lastIndex: last, baseIndex: base, initialMembership: state.initialMembership,
        snapshotBytes: snapshot == nil ? prior?.snapshotBytes : nil,
        snapshotImage: snapshot?.file.image ?? prior?.snapshotImage)
      try await transaction.updateValue(.header(header), for: "meta", sortKey: "raft")
      try await beforeCommit?()
    }
  }

  /// Reclaim one bounded batch between consensus events using the durable boundary.
  func reclaimCompactedLog() async throws -> Bool {
    try await tree.withWriteTransaction { transaction in
      guard case .header(let header) = try await transaction.value(for: "meta", sortKey: "raft"),
        let base = header.baseIndex, base > 0
      else { return false }
      let boundary = Self.logKey(base)
      let page = try await transaction.scan(partition: "log", after: nil, limit: 8)
      for entry in page.entries {
        guard entry.sortKey <= boundary else { return false }
        try await transaction.removeValue(for: "log", sortKey: entry.sortKey)
      }
      return page.nextAfter != nil
    }
  }

  private static func clear(_ partition: String, in transaction: inout Tree.WriteTransaction) async throws {
    var after: String?
    repeat {
      let page = try await transaction.scan(partition: partition, after: after, limit: 128)
      for entry in page.entries { try await transaction.removeValue(for: partition, sortKey: entry.sortKey) }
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
      return try await writeSnapshot(boundary: boundary) { writer in
        var values = 0
        var receipts = 0
        var after: String?
        repeat {
          let page = try await view.scan(partition: "data", after: after, limit: 128)
          for record in page.entries {
            guard let value = record.value.storedValue else { throw RaftServiceError.invalidState }
            try await writer.write(RaftSnapshotValue(key: record.sortKey, value: value))
            values += 1
          }
          after = page.nextAfter
        } while after != nil
        repeat {
          let page = try await view.scan(partition: "request", after: after, limit: 128)
          for record in page.entries {
            guard let id = UUID(uuidString: record.sortKey), let receipt = record.value.storedReceipt else {
              throw RaftServiceError.invalidState
            }
            try await writer.write(RaftSnapshotFile.Receipt(id: id, result: receipt))
            receipts += 1
          }
          after = page.nextAfter
        } while after != nil
        for partition in JobPartition.allCases {
          repeat {
            let page = try await view.scan(partition: partition.rawValue, after: after, limit: 128)
            for entry in page.entries {
              guard case .job(let row) = entry.value else { throw RaftServiceError.invalidState }
              try await writer.write(JobSnapshotRow(partition: partition, key: entry.sortKey, row: row))
            }
            after = page.nextAfter
          } while after != nil
        }
        return (values, receipts)
      }
    }
  }

  private func migrateSnapshot(_ snapshot: RaftSnapshot) async throws -> RaftSnapshotFile {
    guard let membership = snapshot.membership else { throw RaftServiceError.invalidState }
    let boundary = RaftSnapshotFile.Boundary(
      index: snapshot.lastIncludedIndex, term: snapshot.lastIncludedTerm, membership: membership)
    let records = try JSONDecoder().decode([RaftSnapshotValue].self, from: snapshot.applicationState)
    return try await writeSnapshot(boundary: boundary) { writer in
      for record in records { try await writer.write(record) }
      let decoder = JSONDecoder()
      for request in snapshot.requests {
        let receipt = try decoder.decode(RaftReceipt.self, from: request.result)
        guard request.identity.requestId == 0, let id = UUID(uuidString: request.identity.client),
          id.uuidString == request.identity.client, receipt.index == request.index, receipt.digest.count == 32
        else { throw RaftServiceError.invalidState }
        try await writer.write(RaftSnapshotFile.Receipt(id: id, result: receipt))
      }
      return (records.count, snapshot.requests.count)
    }
  }

  private func writeSnapshot(
    boundary: RaftSnapshotFile.Boundary,
    records: (inout RaftSnapshotFile.Writer) async throws -> (values: Int, receipts: Int)
  ) async throws -> RaftSnapshotFile {
    let draft = try await createSnapshotDraft()
    do {
      var writer = RaftSnapshotFile.Writer(draft: draft)
      try await writer.write(boundary)
      let entriesOffset = writer.offset
      let counts = try await records(&writer)
      let image = try await writer.finish(values: counts.values, receipts: counts.receipts)
      try await sealSnapshotDraft(draft)
      return RaftSnapshotFile(
        image: image, boundary: boundary, valueCount: counts.values, receiptCount: counts.receipts,
        entriesOffset: entriesOffset)
    } catch {
      await discardSnapshotDraft(draft)
      throw error
    }
  }

  private func installSnapshotRecords(
    _ snapshot: RaftSnapshotFile, in transaction: inout Tree.WriteTransaction
  ) async throws {
    let file = try await openSnapshotHandle(snapshot.image)
    defer { try? await withTaskCancellationShield { try await file.close() } }
    var reader = try await snapshot.readEntries(from: file)
    try await Self.clear("data", in: &transaction)
    try await Self.clear("request", in: &transaction)
    for partition in JobPartition.allCases { try await Self.clear(partition.rawValue, in: &transaction) }
    for _ in 0..<snapshot.valueCount {
      let record = try await reader.read(RaftSnapshotValue.self)
      try Self.validateSnapshotRecord(.value(record.value), partition: "data", key: record.key)
      guard try await transaction.updateValue(.value(record.value), for: "data", sortKey: record.key) == nil else {
        throw RaftServiceError.invalidState
      }
    }
    for _ in 0..<snapshot.receiptCount {
      let record = try await reader.read(RaftSnapshotFile.Receipt.self)
      let receipt = record.result
      let key = record.id.uuidString
      guard receipt.index > 0, receipt.index <= snapshot.boundary.index, receipt.digest.count == 32,
        try await transaction.updateValue(.receipt(receipt), for: "request", sortKey: key) == nil
      else { throw RaftServiceError.invalidState }
    }
    while !reader.isAtEnd {
      guard snapshot.boundary.supportsJobRows else { throw RaftServiceError.invalidState }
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
      try Tree.validateRecord(record, for: partition, sortKey: key)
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

  static func validate(_ mutation: RaftMutation, entry: LogEntry, at index: LogIndex) throws {
    switch mutation {
    case .put(let key, let value):
      try Tree.validateRecord(.value(value), for: "data", sortKey: key)
    case .delete(let key):
      try Tree.validateRecord(.value(.string("")), for: "data", sortKey: key)
    case .batch(let batch):
      for submission in batch.jobs { try validateSubmission(submission) }
      for condition in batch.conditions {
        try Tree.validateRecord(.value(condition.equals ?? .string("")), for: "data", sortKey: condition.key)
      }
      for write in batch.writes {
        switch write {
        case .put(let key, let value): try Tree.validateRecord(.value(value), for: "data", sortKey: key)
        case .delete(let key): try Tree.validateRecord(.value(.string("")), for: "data", sortKey: key)
        }
      }
    case .job(.enqueue(let job)): try validateSubmission(job)
    case .job(.legacyClaim): throw IndraError("A job claim requires the observed attempt count")
    case .job(.finish(let id, _, let outcome, _)): try validateFinish(id, outcome: outcome)
    case .job: break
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
          let mutation = try JSONDecoder().decode(RaftMutation.self, from: entry.command)
          var removed: Bool?
          var outcome: StoreOutcome?
          switch mutation {
          case .put(let key, let value):
            try await transaction.updateValue(.value(value), for: "data", sortKey: key)
            removed = nil
          case .delete(let key):
            removed = try await transaction.removeValue(for: "data", sortKey: key) != nil
          case .batch(let batch):
            outcome = try await Self.apply(batch, in: &transaction)
          case .job(let mutation):
            outcome = try await Self.apply(mutation, in: &transaction)
          }
          let result = RaftReceipt(
            digest: Data(SHA256.hash(data: entry.command)), index: index, removed: removed, outcome: outcome)
          try await transaction.updateValue(.receipt(result), for: "request", sortKey: id.uuidString)
          receipt = result
        }
      }
      if index > applied {
        try await transaction.updateValue(.applied(index), for: "meta", sortKey: "applied")
        try beforeCommit?()
      }
      return receipt
    }
  }

  func value(for key: String) async throws -> RaftValue? {
    guard let record = try await tree.value(for: "data", sortKey: key) else { return nil }
    guard let value = record.storedValue else { throw RaftServiceError.invalidState }
    return value
  }

  func receipt(for id: UUID) async throws -> RaftReceipt? {
    guard let record = try await tree.value(for: "request", sortKey: id.uuidString) else { return nil }
    guard let receipt = record.storedReceipt else { throw RaftServiceError.invalidState }
    return receipt
  }

  private static func readApplied(_ record: Record?) throws -> LogIndex {
    guard let record else { return 0 }
    guard let index = record.appliedIndex, index < LogIndex.max else { throw RaftServiceError.invalidState }
    return index
  }

  private static func logKey(_ index: LogIndex) -> String {
    let digits = String(index, radix: 16, uppercase: false)
    return String(repeating: "0", count: 16 - digits.utf8.count) + digits
  }
}
