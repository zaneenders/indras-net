import Foundation
import IndraRuntime
import OrderedCollections
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

#if canImport(Darwin)
import Darwin
#elseif canImport(Musl)
import Musl
#else
import Glibc
#endif

struct RaftSnapshotCrashTests {
  private static let node = "node"
  private static let cluster = "cluster"

  @Test(arguments: [false, true])
  func recoversThePublishedSnapshotAndRemovesTheOrphan(afterCommit: Bool) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let oldRequest = UUID()
      let newRequest = UUID()
      let storage = try await RaftStorage.open(
        in: directory, node: Self.node, cluster: Self.cluster, storeID: Self.node)
      let oldFile: RaftSnapshotFile
      do {
        defer { try? await storage.close() }
        let previous = try await storage.load().state
        let (state, file) = try await Self.sealSnapshot(in: storage, at: 1, request: oldRequest, value: "old")
        try await storage.persist(state, replacing: previous, bodies: [:], snapshot: .install(file), beforeCommit: nil)
        oldFile = file
      }

      let path = directory.string
      try await #require(processExitsWith: .exitCode(42)) {
        [path = path as String, newRequest = newRequest as UUID, afterCommit = afterCommit as Bool] in
        let storage = try await RaftStorage.open(
          in: FilePath(path), node: Self.node, cluster: Self.cluster, storeID: Self.node)
        let previous = try await storage.load().state
        let (state, file) = try await Self.sealSnapshot(
          in: storage, at: 2, request: newRequest, value: String(repeating: "new", count: 32_768))
        if afterCommit {
          try await storage.persist(
            state, replacing: previous, bodies: [:], snapshot: .install(file), beforeCommit: nil)
        }
        _exit(42)
      }

      let filesBeforeRecovery = try await snapshotNames(in: directory)
      #expect(filesBeforeRecovery.count == 2)
      #expect(filesBeforeRecovery.contains(oldFile.image.name))
      let reopened = try await RaftStorage.open(
        in: directory, node: Self.node, cluster: Self.cluster, storeID: Self.node)
      defer { try? await reopened.close() }
      let loaded = try await reopened.load()
      let snapshot = try #require(loaded.snapshot)
      let index: LogIndex = afterCommit ? 2 : 1
      let value: RaftValue = .string(afterCommit ? String(repeating: "new", count: 32_768) : "old")
      let retainedRequest = afterCommit ? newRequest : oldRequest
      let removedRequest = afterCommit ? oldRequest : newRequest
      #expect(loaded.state.logBaseIndex == index)
      #expect(loaded.state.commitIndex == index)
      #expect(loaded.applied == index)
      #expect(snapshot.boundary.index == index)
      #expect(snapshot.stateGeneration == index)
      #expect(try await snapshotNames(in: directory) == [snapshot.image.name])
      #expect(try await reopened.value(for: "key") == value)
      #expect(try await reopened.receipt(for: removedRequest) == nil)
      let receipt = try #require(try await reopened.receipt(for: retainedRequest))
      #expect(receipt.index == index)
      #expect(receipt.digest == Data(repeating: UInt8(index), count: 32))
      let page = try await reopened.withSnapshotHandle(snapshot.image) {
        try await snapshot.page(from: $0, cursor: nil, limit: 1)
      }
      #expect(page.values == [RaftSnapshotValue(key: "key", value: value)])
      #expect(page.receiptCount == 1)
    }
  }

  private static func sealSnapshot(
    in storage: RaftStorage, at index: LogIndex, request: UUID, value: String
  ) async throws -> (PersistentState, RaftSnapshotFile) {
    let membership = ClusterMembership(voters: [node], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
    let boundary = RaftSnapshotFile.Boundary(index: index, term: 1, membership: membership)
    let draft = try await storage.createSnapshotDraft()
    var writer = RaftSnapshotFile.Writer(draft: draft)
    try await writer.writeBoundary(boundary, version: RaftSnapshotFile.formatVersion)
    try await writer.write(RaftSnapshotValue(key: "key", value: .string(value)))
    let receipt = RaftReceipt(
      digest: Data(repeating: UInt8(index), count: 32), index: index, removed: nil, outcome: nil)
    try await writer.write(RaftSnapshotFile.Receipt(id: request, result: receipt))
    let image = try await writer.finish(values: 1, receipts: 1, blobs: 0, stateGeneration: index, catalogGeneration: 0)
    try await storage.sealSnapshotDraft(draft)
    let file = try await storage.withSnapshotHandle(image) {
      try await RaftSnapshotFile.read(image, from: $0, version: RaftSnapshotFile.formatVersion)
    }
    let state = PersistentState(
      currentTerm: boundary.term, votedFor: nil, log: [LogEntry(term: boundary.term, membership: membership)],
      commitIndex: index, logBaseIndex: index, snapshot: boundary.consensusSnapshot, initialMembership: membership)
    return (state, file)
  }
}

func snapshotNames(in directory: FilePath) async throws -> Set<String> {
  try await FileSystem.shared.withDirectoryHandle(
    atPath: directory, options: .init(followSymbolicLinks: false, closeOnExec: true)
  ) { handle in
    var names: Set<String> = []
    for try await entry in handle.listContents(recursive: false) {
      let name = entry.name.string
      if name.hasPrefix(RaftSnapshotFile.namePrefix) { names.insert(name) }
    }
    return names
  }
}
