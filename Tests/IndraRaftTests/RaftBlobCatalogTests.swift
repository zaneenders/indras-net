import Foundation
import IndraRuntime
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftBlobCatalogTests {
  @Test func snapshotInstallRestoresInventoryAndItsCursorAfterCompaction() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let host = try await RaftHost.open(
        in: root, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let node = UUID()
      let other = UUID()
      let first = try BlobRef(sha256: String(repeating: "1", count: 64), byteCount: 8)
      let second = try BlobRef(sha256: String(repeating: "2", count: 64), byteCount: 9)
      let secondID = UUID()
      let recordSecond = RaftRequest.recordBlob(second, nodeID: node, targetCopies: 2, requestID: secondID)
      for request in [
        .recordBlob(first, nodeID: node, targetCopies: 1, requestID: UUID()),
        recordSecond,
        .recordBlob(second, nodeID: other, targetCopies: 1, requestID: UUID())
      ] {
        #expect(try await host.execute(request) == .store(.accepted))
      }
      guard case .blobInventory(let page) = try await host.execute(.blobInventory(node, after: nil, limit: 1))
      else { throw RaftServiceError.invalidState }
      #expect(page.entries.map(\.blob) == [first])
      let cursor = try #require(page.nextCursor)
      // Neither a duplicate observation nor an application write changes the catalog generation.
      _ = try await host.execute(.recordBlob(second, nodeID: node, targetCopies: 1, requestID: UUID()))
      _ = try await host.execute(.put(key: first.sha256, value: .string("public state"), requestID: UUID()))
      let wrongSize = try BlobRef(sha256: first.sha256, byteCount: 10)
      guard
        case .store(.rejected) = try await host.execute(
          .recordBlob(wrongSize, nodeID: other, targetCopies: 7, requestID: UUID()))
      else { throw RaftServiceError.invalidState }
      await host.stop()

      let leader = try await RaftStorage.open(in: root, node: "leader", cluster: "test", storeID: "store")
      defer { try? await leader.close() }
      let (state, index, _) = try await leader.load()
      let membership = try #require(state.initialMembership)
      let boundary = RaftSnapshotFile.Boundary(index: index, term: state.currentTerm, membership: membership)
      let snapshot = try await leader.makeSnapshot(boundary: boundary, onPinned: {})
      let compacted = PersistentState(
        currentTerm: state.currentTerm, votedFor: nil, log: [.init(term: boundary.term, membership: membership)],
        commitIndex: index, logBaseIndex: index, snapshot: boundary.consensusSnapshot, initialMembership: membership)
      try await leader.persist(
        compacted, replacing: state, bodies: [:], snapshot: .compact(snapshot), beforeCommit: nil)
      while try await leader.reclaimCompactedLog() {}
      let path = root.appending("follower")
      try await FileSystem.shared.createDirectory(
        at: path, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let follower = try await RaftStorage.open(in: path, node: "follower", cluster: "test", storeID: "store")
      defer { try? await follower.close() }
      let empty = try await follower.load().state
      var draft = try await follower.createSnapshotDraft()
      let bytes = try await leader.withSnapshotHandle(snapshot.image) {
        try await $0.readChunk(fromAbsoluteOffset: 0, length: .bytes(snapshot.image.length))
      }
      try await draft.append(bytes)
      try await follower.sealSnapshotDraft(draft)
      let image = draft.image()
      let installed = try await follower.withSnapshotHandle(image) {
        try await RaftSnapshotFile.read(image, from: $0, version: RaftSnapshotFile.formatVersion)
      }
      try await follower.persist(
        compacted, replacing: empty, bodies: [:], snapshot: .install(installed), beforeCommit: nil)
      try await follower.close()

      let replica = try await RaftStorage.open(in: path, node: "follower", cluster: "test", storeID: "store")
      defer { try? await replica.close() }
      #expect(try await replica.load().snapshot?.blobCount == 2)
      #expect(try await replica.receipt(for: secondID)?.outcome == .accepted)
      #expect(try await replica.value(for: first.sha256) == .string("public state"))
      let expected = BlobReplicas(
        blob: second, targetCopies: 2, nodeIDs: [node, other].sorted { $0.uuidString < $1.uuidString })
      #expect(try await replica.blobReplicas(of: second.sha256) == expected)
      let identity = RaftIdentity(cluster: "test", storeID: "store", bootstrapNode: "leader")
      let rest = try await replica.blobInventory(on: node, after: cursor, limit: 1, identity: identity)
      #expect(rest.entries == [expected])
      #expect(rest.nextCursor == nil)
      #expect(
        try await replica.blobInventory(on: other, after: nil, limit: 2, identity: identity).entries == [expected])
      await #expect(throws: StateReadError.invalidCursor) {
        try await replica.blobInventory(on: other, after: cursor, limit: 1, identity: identity)
      }
      #expect(try await replica.blobReplicas(of: first.sha256)?.blob.byteCount == first.byteCount)
      await #expect(throws: BlobStoreError.invalidReference) { try await replica.blobReplicas(of: "../invalid") }
    }
  }
}
