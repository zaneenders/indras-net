import Foundation
import OrderedCollections
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct MembershipReceiptTests {
  @Test(arguments: [0, 31, 32, 33])
  func indraChecksMembershipDigestLengthBeforeReplication(_ length: Int) throws {
    let intent = MembershipIntent(
      id: UUID(), digest: Data(repeating: 1, count: length), oldVoters: ["a"], targetVoters: ["a", "b"],
      catchUpDeadline: 100)
    let membership = ClusterMembership(
      voters: ["a"], oldVoters: nil, readers: ["b"], retiredVoters: [], operation: .catchingUp(intent))
    try membership.validate()
    let request = AppendEntries.Args(
      term: 1, leaderId: "a", prevLogIndex: 0, prevLogTerm: 0, entries: [LogEntry(term: 1, membership: membership)],
      leaderCommit: 0, rpcId: 1, traceHeaders: [:])
    if length == 32 {
      #expect(try BodyReplication(request).request.arguments == request)
    } else {
      #expect(throws: RaftServiceError.invalidState) { try BodyReplication(request) }
    }
  }

  @Test func membershipReceiptPollingCancelsWhileCompactionIsPaused() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let (publication, started) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      let (release, resume) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      let host = try await RaftHost.open(
        in: path, node: UUID().uuidString, cluster: "test", storeID: "store", mode: .bootstrap,
        beforeSnapshotCommit: {
          started.yield(())
          try await withDeadline(
            deadline: .now + .seconds(3), timeoutError: IndraError("Membership polling stalled during compaction")
          ) {
            var iterator = release.makeAsyncIterator()
            _ = await iterator.next()
          }
        })
      defer { await host.stop() }
      for _ in 1..<RaftHost.snapshotInterval {
        _ = try await host.execute(.put(key: "key", value: .string("value"), requestID: UUID()))
      }

      // Learner admission triggers compaction. Its final receipt is still pending.
      let learner = UUID()
      let request = Task {
        defer { started.finish() }
        return try await host.execute(.changeMembership(.add(learner), requestID: UUID()))
      }
      defer {
        request.cancel()
        resume.finish()
      }
      var iterator = publication.makeAsyncIterator()
      try #require(await iterator.next() != nil)
      try await Task.sleep(for: .milliseconds(100))
      request.cancel()
      await #expect(throws: CancellationError.self) { try await request.value }

      resume.finish()
      guard case .status(let status) = try await host.execute(.status) else {
        Issue.record("Expected store status after compaction")
        return
      }
      #expect(status.snapshotIndex == RaftHost.snapshotInterval)
      #expect(status.configuration?.readers == [learner.uuidString])
    }
  }

  @Test func admissionReservesTheRequestAndSerializesChangesAcrossRestart() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let store = UUID().uuidString
      let learner = UUID()
      let id = UUID()
      let change = RaftRequest.changeMembership(.add(learner), requestID: id)
      let first = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: store, mode: .bootstrap, beforeSnapshotCommit: nil)
      #expect(try await first.execute(.isMember(learner)) == .isMember(false))
      #expect(try await first.execute(change) == .membershipPending)
      await #expect(throws: StoreMembershipError.changeInProgress) {
        try await first.execute(.isMember(learner))
      }
      await first.stop()
      let restored = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: store, mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await restored.stop() }
      #expect(try await restored.execute(change) == .membershipPending)
      await #expect(throws: RaftServiceError.requestConflict) {
        try await restored.execute(.changeMembership(.add(UUID()), requestID: id))
      }
      await #expect(throws: RaftServiceError.requestConflict) {
        try await restored.execute(.delete(key: "different", requestID: id))
      }
      await #expect(throws: StoreMembershipError.changeInProgress) {
        try await restored.execute(.changeMembership(.add(UUID()), requestID: UUID()))
      }
      guard case .status(let status) = try await restored.execute(.status) else {
        Issue.record("Expected store status")
        return
      }
      #expect(status.commitIndex == 1)
      #expect(status.configuration?.readers == [learner.uuidString])
    }
  }

  @Test func repeatedReplacementsKeepLogEntriesSmallAndRecoverRetirements() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let partner = UUID().uuidString
      let first = UUID().uuidString
      var rotating = first
      let initial = ClusterMembership(
        voters: [node, partner, rotating], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      var leader = Instance(
        id: node, peers: [], role: .leader, currentTerm: 1, votedFor: node, votes: [:], commitIndex: 0,
        lastApplied: 0, log: .sentinel, logBaseIndex: 0, snapshot: nil, initialMembership: initial,
        timing: NodeTiming(heartbeatIntervalMs: 50, electionTimeoutMinMs: 150, electionTimeoutMaxMs: 300),
        rng: SystemRandomNumberGenerator())

      func acknowledge(_ peer: PeerId, on leader: inout Instance) {
        let rpc = leader.makeAppendEntries(for: peer)
        _ = leader.receiveAppendEntriesReply(
          peer, rpc, .init(term: rpc.term, success: true, rpcId: rpc.rpcId, compactedPrefix: nil))
      }

      let storage = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: node)
      defer { try? await storage.close() }
      var previous = try await storage.load().state
      var retired: Set<PeerId> = []
      for rotation in 1...100 {
        let next = UUID().uuidString
        let voters = leader.membership.voters
        let intent = MembershipIntent(
          id: UUID(), digest: Data(repeating: 1, count: 32), oldVoters: voters,
          targetVoters: voters.subtracting([rotating]).union([next]), catchUpDeadline: 100)
        _ = try leader.beginMembershipChange(intent, readers: [])
        for _ in 0..<6 {
          acknowledge(partner, on: &leader)
          acknowledge(next, on: &leader)
          _ = try leader.advanceMembershipChange(observedAt: 0)
          if leader.committedMembership.operation == .completed(intent) { break }
        }
        try #require(leader.committedMembership.operation == .completed(intent), "Rotation \(rotation)")
        retired.insert(rotating)
        rotating = next
        if rotation.isMultiple(of: 10) {
          let state = leader.persistentState
          try await storage.persist(state, replacing: previous, bodies: [:], snapshot: nil, beforeCommit: nil)
          for index in (previous.commitIndex + 1)...state.commitIndex {
            let entry = try #require(leader.entry(at: index))
            #expect((entry.membership?.retiredVoters.count ?? 0) <= 1)
            _ = try await storage.apply(entry, at: index, beforeCommit: nil)
          }
          let image = try await storage.makeSnapshot(
            boundary: .init(index: state.commitIndex, term: 1, membership: leader.committedMembership), onPinned: {})
          leader.recordSnapshot(image.boundary.consensusSnapshot)
          leader.compactLog()
          previous = leader.persistentState
          try await storage.persist(
            previous, replacing: state, bodies: [:], snapshot: .compact(image), beforeCommit: nil)
        }
      }
      try await storage.close()
      let reopened = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: node)
      defer { try? await reopened.close() }
      let loaded = try await reopened.load()
      let membership = try #require(loaded.state.snapshot?.membership)
      #expect(Set(membership.retiredVoters) == retired)
      #expect(throws: StoreMembershipError.invalidConfiguration) {
        try MembershipChange.add(#require(UUID(uuidString: first))).target(in: membership)
      }
    }
  }

  @Test func completingEntryAndReceiptRecoverTogetherAfterCompaction() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let store = UUID().uuidString
      let learner = UUID()
      let request = UUID()
      let change = MembershipChange.drop([learner])
      let initial = ClusterMembership(
        voters: [node], oldVoters: nil, readers: [learner.uuidString], retiredVoters: [], operation: nil)
      let intent = MembershipIntent(
        id: request, digest: change.digest(store: store), oldVoters: initial.voters, targetVoters: initial.voters,
        catchUpDeadline: 0)
      let final = ClusterMembership(
        voters: [node], oldVoters: nil, readers: [], retiredVoters: [], operation: .completed(intent))
      let entry = LogEntry(term: 1, membership: final)
      let state = PersistentState(
        currentTerm: 1, votedFor: node, log: .sentinel + [entry], commitIndex: 1,
        logBaseIndex: 0, snapshot: nil, initialMembership: initial)
      let storage = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: store)
      let empty = try await storage.load().state
      try await storage.persist(state, replacing: empty, bodies: [:], snapshot: nil, beforeCommit: nil)
      await #expect(throws: CancellationError.self) {
        try await storage.apply(entry, at: 1, beforeCommit: { throw CancellationError() })
      }
      #expect(try await storage.receipt(for: request) == nil)
      #expect(try await storage.load().applied == 0)
      _ = try await storage.apply(entry, at: 1, beforeCommit: nil)
      let image = try await storage.makeSnapshot(boundary: .init(index: 1, term: 1, membership: final), onPinned: {})
      #expect(image.receiptCount == 1)
      let compacted = PersistentState(
        currentTerm: 1, votedFor: node, log: [entry], commitIndex: 1, logBaseIndex: 1,
        snapshot: image.boundary.consensusSnapshot, initialMembership: initial)
      try await storage.persist(compacted, replacing: state, bodies: [:], snapshot: .compact(image), beforeCommit: nil)
      try await storage.close()

      let host = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: store, mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let replay = try await host.execute(.changeMembership(change, requestID: request))
      #expect(replay == .applied(RaftWriteResult(requestID: request, index: 1, removed: nil)))
      await #expect(throws: RaftServiceError.requestConflict) {
        try await host.execute(.changeMembership(.add(learner), requestID: request))
      }
      await #expect(throws: RaftServiceError.requestConflict) {
        try await host.execute(.delete(key: "any", requestID: request))
      }
      if case .status(let status) = try await host.execute(.status) {
        #expect(status.appliedIndex == 1)
        #expect(status.snapshotIndex == 1)
      }
    }
  }
}
