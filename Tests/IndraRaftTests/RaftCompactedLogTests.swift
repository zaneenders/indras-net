import Foundation
import OrderedCollections
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftCompactedLogTests {
  @Test func restartAndSuffixReplacementDuringIncrementalPrefixCleanup() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let voter = UUID().uuidString
      let initial = ClusterMembership(voters: [voter], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let store = try await RaftStorage.open(in: path, node: voter, cluster: "test", storeID: voter)
      let empty = try await store.load().state
      let noOp = LogEntry(term: 1, command: Data(), request: nil, isNoOp: true)
      let state = PersistentState(
        currentTerm: 1, votedFor: voter, log: .sentinel + Array(repeating: noOp, count: 19),
        commitIndex: 17, logBaseIndex: 0, snapshot: nil, initialMembership: initial)
      try await store.persist(state, replacing: empty, bodies: [:], snapshot: nil, beforeCommit: nil)
      for index: LogIndex in 1...17 { _ = try await store.apply(noOp, at: index, beforeCommit: nil) }
      let image = try await store.makeSnapshot(boundary: .init(index: 17, term: 1, membership: initial), onPinned: {})
      let boundary = LogEntry(term: 1, membership: initial)
      let compacted = PersistentState(
        currentTerm: 1, votedFor: voter, log: [boundary, noOp, noOp],
        commitIndex: 17, logBaseIndex: 17, snapshot: image.boundary.consensusSnapshot, initialMembership: initial)
      try await store.persist(compacted, replacing: state, bodies: [:], snapshot: .compact(image), beforeCommit: nil)
      try await store.close()

      let reopened = try await RaftStorage.open(in: path, node: voter, cluster: "test", storeID: voter)
      defer { try? await reopened.close() }
      #expect(try await reopened.load().state == compacted)
      #expect(try await reopened.reclaimCompactedLog())
      let replacement = LogEntry(term: 2, command: Data(), request: nil, isNoOp: true)
      let repaired = PersistentState(
        currentTerm: 2, votedFor: nil, log: [boundary, replacement],
        commitIndex: 18, logBaseIndex: 17, snapshot: image.boundary.consensusSnapshot, initialMembership: initial)
      try await reopened.persist(repaired, replacing: compacted, bodies: [:], snapshot: nil, beforeCommit: nil)
      _ = try await reopened.apply(replacement, at: 18, beforeCommit: nil)
      let newer = try await reopened.makeSnapshot(
        boundary: .init(index: 18, term: 2, membership: initial), onPinned: {})
      let latest = PersistentState(
        currentTerm: 2, votedFor: nil, log: [LogEntry(term: 2, membership: initial), replacement],
        commitIndex: 19, logBaseIndex: 18, snapshot: newer.boundary.consensusSnapshot, initialMembership: initial)
      try await reopened.persist(latest, replacing: repaired, bodies: [:], snapshot: .compact(newer), beforeCommit: nil)
      while try await reopened.reclaimCompactedLog() {}
      #expect(try await reopened.load().state == latest)
      _ = try await reopened.apply(replacement, at: 19, beforeCommit: nil)
      #expect(try await reopened.load().applied == 19)
    }
  }
}
