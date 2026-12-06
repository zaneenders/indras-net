import BTree
import Foundation
import IndraRuntime
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftValueBodyTests {
  @Test func largeFollowerAppendRequestsBodiesAndAcknowledgesAnIdenticalRetry() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let follower = try await RaftHost.open(
        in: directory, node: "follower", cluster: "test", storeID: "leader", mode: .join("leader"),
        beforeSnapshotCommit: nil)
      defer { await follower.stop() }

      func request(_ mutation: LoggedMutation, after index: LogIndex, rpc: UInt64) throws -> AppendEntries.Args {
        let entry = LogEntry(
          term: 1, command: try mutation.encode(), request: RequestIdentity(client: UUID().uuidString, requestId: 0),
          isNoOp: false)
        return AppendEntries.Args(
          term: 1, leaderId: "leader", prevLogIndex: index, prevLogTerm: index == 0 ? 0 : 1,
          entries: [entry][...], leaderCommit: index + 1, rpcId: rpc, traceHeaders: [:])
      }

      let initial = try RaftMutation.put(key: "shared", value: .string("value-0")).referenced()
      let first = try request(initial.mutation, after: 0, rpc: 1)
      #expect(try await follower.append(first, bodies: Array(initial.bodies.values)).success)

      let writes = (0..<64).map { StoreWrite<RaftValue>.put(key: "key-\($0)", value: .string("value-\($0)")) }
      let proposal = try RaftMutation.batch(.init(conditions: [], writes: writes, jobs: [])).referenced()
      let append = try request(proposal.mutation, after: 1, rpc: 2)

      do {
        _ = try await follower.append(append, bodies: [])
        Issue.record("Expected the follower to request the bodies for the large batch")
      } catch let missing as MissingValueBodies {
        // Even the already present body is offered, so this handshake skips the disk lookups.
        #expect(missing.references == Set(proposal.bodies.keys))
      }
      #expect(try await follower.append(append, bodies: Array(proposal.bodies.values)).success)
      #expect(try await follower.append(append.withRPCId(3, traceHeaders: [:]), bodies: []).success)
      guard case .status(let status) = try await follower.execute(.status) else {
        Issue.record("Expected the follower's status")
        return
      }
      #expect(status.appliedIndex == 2)
    }
  }

  @Test func failedBTreeCommitLeavesNeitherLogEntryNorBody() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let store = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: node)
      defer { try? await store.close() }
      let previous = try await store.load().state
      let proposal = try RaftMutation.put(key: "note", value: .string("new body")).referenced()
      let reference = try #require(proposal.bodies.keys.first)
      let entry = LogEntry(
        term: 1, command: try proposal.mutation.encode(),
        request: RequestIdentity(client: UUID().uuidString, requestId: 0), isNoOp: false)
      let state = PersistentState(
        currentTerm: 1, votedFor: nil, log: .sentinel + [entry], commitIndex: 0,
        logBaseIndex: 0, snapshot: nil, initialMembership: nil)
      await #expect(throws: CancellationError.self) {
        try await store.persist(
          state, replacing: previous, bodies: proposal.bodies, snapshot: nil,
          beforeCommit: { throw CancellationError() })
      }
      #expect(try await store.load().state == previous)
      #expect(try await store.tree.value(for: "body", sortKey: reference.key) == nil)
      #expect(try await store.missingBodies(in: [reference]) == [reference])
      try await store.persist(state, replacing: previous, bodies: proposal.bodies, snapshot: nil, beforeCommit: nil)
      #expect(try await store.load().state == state)
    }
  }

  @Test func catchUpLimitsTransferredBytesAndReusesSharedBodies() throws {
    let value = String(repeating: "a", count: 600_000)
    func entry(_ key: String, value: String) throws -> LogEntry {
      let proposal = try RaftMutation.put(key: key, value: .string(value)).referenced()
      return LogEntry(
        term: 1, command: try proposal.mutation.encode(),
        request: RequestIdentity(client: UUID().uuidString, requestId: 0), isNoOp: false)
    }
    let entries = try [entry("one", value: value), entry("two", value: value), entry("three", value: value + "b")]
    let append = AppendEntries.Args(
      term: 1, leaderId: "leader", prevLogIndex: 10, prevLogTerm: 1,
      entries: entries[...], leaderCommit: 13, rpcId: 1, traceHeaders: [:])
    let transfer = try BodyReplication(append)
    #expect(transfer.request.arguments.replicatedThrough == 12)
    #expect(transfer.references.count == 1)
  }

  @Test func catchUpSplitsTinyEntriesAtTheTransportLimit() throws {
    let entry = LogEntry(term: 1, command: Data(), request: nil, isNoOp: true)
    let log = Array(repeating: entry, count: 514)
    let offer = AppendEntries.Args(
      term: 1, leaderId: "leader", prevLogIndex: 10, prevLogTerm: 1,
      entries: log.dropFirst(), leaderCommit: 523, rpcId: 1, traceHeaders: [:])
    let batch = try BodyReplication(offer).request
    let sent = try JSONDecoder().decode(RaftAppendRequest.self, from: JSONEncoder().encode(batch)).arguments
    #expect(sent == offer.prefix(512))
    #expect(sent.entries.count == 512)
    #expect(sent.replicatedThrough == 522)
    #expect(offer.replicatedThrough == 523)
  }

  @Test func singleEntryBudgetIncludesTheRequestIdentityAndLongestLeaderID() throws {
    let client = RequestIdentity(client: "client", requestId: 1)
    let header = LogEntry(term: 1, command: Data(), request: client, isNoOp: false)
    let available = ReplicationLimits.availableEntryBytes(for: ["a", "long-reader-id"])
    let exact = Data(repeating: 1, count: available - ReplicationLimits.entryBytes(header))
    let entry = LogEntry(term: 1, command: exact, request: client, isNoOp: false)
    try ReplicationLimits.validateStoredEntry(entry, availableBytes: available)
    let larger = LogEntry(term: 1, command: exact + Data([1]), request: client, isNoOp: false)
    #expect(throws: RaftServiceError.invalidState) {
      try ReplicationLimits.validateStoredEntry(larger, availableBytes: available)
    }
    try ReplicationLimits.validateStoredEntry(larger, availableBytes: ReplicationLimits.availableEntryBytes(for: ["a"]))
  }

  @Test func suffixReplacementAndCompactionReleaseOnlyUnreferencedBodies() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let leader = UUID().uuidString
      let follower = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: leader,
        mode: .join(leader), beforeSnapshotCommit: nil)
      defer { await follower.stop() }
      let orphan = RaftValue.string("orphan")
      let old = RaftValue.string("old")
      let live = RaftValue.string("shared")
      func append(_ mutation: RaftMutation, term: Term, previous: LogIndex, previousTerm: Term, commit: LogIndex)
        async throws
      {
        let proposal = try mutation.referenced()
        let entry = LogEntry(
          term: term, command: try proposal.mutation.encode(),
          request: RequestIdentity(client: UUID().uuidString, requestId: 0), isNoOp: false)
        let request = AppendEntries.Args(
          term: term, leaderId: leader, prevLogIndex: previous, prevLogTerm: previousTerm,
          entries: [entry], leaderCommit: commit, rpcId: 1, traceHeaders: [:])
        #expect(try await follower.append(request, bodies: Array(proposal.bodies.values)).success)
      }
      try await append(.put(key: "keep", value: orphan), term: 1, previous: 0, previousTerm: 0, commit: 0)
      try await append(
        .batch(
          .init(
            conditions: [],
            writes: [
              .put(key: "keep", value: live),
              .put(key: "other", value: live), .put(key: "replaced", value: old)
            ], jobs: [])),
        term: 2, previous: 0, previousTerm: 0, commit: 1)
      try await append(
        .batch(
          .init(
            conditions: [.init(key: "replaced", equals: old)],
            writes: [.delete(key: "other"), .put(key: "replaced", value: live)], jobs: [])),
        term: 2, previous: 1, previousTerm: 2, commit: 2)
      await follower.stop()
      let store = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: leader)
      defer { try? await store.close() }
      let orphanRef = ValueReference(bytes: try ValueReference.encode(orphan))
      let oldRef = ValueReference(bytes: try ValueReference.encode(old))
      let liveRef = ValueReference(bytes: try ValueReference.encode(live))
      #expect(try await store.missingBodies(in: [orphanRef, oldRef, liveRef]) == [orphanRef])
      let prior = try await store.load().state
      let membership = try #require(prior.initialMembership)
      let snapshot = try await store.makeSnapshot(
        boundary: .init(index: 2, term: 2, membership: membership), onPinned: {})
      let compacted = PersistentState(
        currentTerm: 2, votedFor: nil, log: [LogEntry(term: 2, membership: membership)],
        commitIndex: 2, logBaseIndex: 2, snapshot: snapshot.boundary.consensusSnapshot, initialMembership: membership)
      try await store.persist(compacted, replacing: prior, bodies: [:], snapshot: .compact(snapshot), beforeCommit: nil)
      while try await store.reclaimCompactedLog() {}
      #expect(try await store.missingBodies(in: [orphanRef, oldRef, liveRef]) == [orphanRef, oldRef])
      #expect(try await store.tree.value(for: "body", sortKey: oldRef.key) == nil)
      #expect(try await store.value(for: "keep") == live)
      #expect(try await store.value(for: "replaced") == live)
      guard case .bodyUses(2, liveRef.length) = try await store.tree.value(for: "bodyUses", sortKey: liveRef.key)
      else {
        Issue.record("Expected both live keys to retain the shared body")
        return
      }
    }
  }

  @Test func followerRequiresTheBodyBeforeAcknowledgingAndPublishesOnlyAfterCommit() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let node = UUID().uuidString
      let leader = UUID().uuidString
      let id = UUID()
      let value = RaftValue.string(String(repeating: "note body ", count: 8_000))
      let prepared = try RaftMutation.put(key: "note", value: value).referenced()
      let reference = try #require(prepared.bodies.keys.first)
      let entry = LogEntry(
        term: 1, command: try prepared.mutation.encode(),
        request: RequestIdentity(client: id.uuidString, requestId: 0), isNoOp: false)
      let append = AppendEntries.Args(
        term: 1, leaderId: leader, prevLogIndex: 0, prevLogTerm: 0,
        entries: [entry], leaderCommit: 0, rpcId: 1, traceHeaders: [:])
      let follower = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: leader,
        mode: .join(leader), beforeSnapshotCommit: nil)
      defer { await follower.stop() }
      do {
        _ = try await follower.append(append, bodies: [])
        Issue.record("Acknowledged an entry with a missing body")
      } catch let missing as MissingValueBodies {
        #expect(missing.references == [reference])
      }
      await #expect(throws: RaftServiceError.invalidState) {
        try await follower.append(append, bodies: [Data("different".utf8)])
      }
      #expect(try await follower.inspectLog(before: nil).lastIndex == 0)
      #expect(try await follower.append(append, bodies: Array(prepared.bodies.values)).success)
      await follower.stop()

      let stored = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: leader)
      defer { try? await stored.close() }
      let state = try await stored.load().state
      #expect(state.log.last == entry)
      #expect(entry.command.count < 256)
      #expect(try await stored.bodies(for: [reference]) == prepared.bodies)
      #expect(try await stored.value(for: "note") == nil)
      #expect(try await stored.receipt(for: id) == nil)
      try await stored.close()

      let restarted = try await RaftHost.open(
        in: path, node: node, cluster: "test", storeID: leader,
        mode: .join(leader), beforeSnapshotCommit: nil)
      defer { await restarted.stop() }
      #expect(try await restarted.append(append, bodies: []).success)
      let commit = AppendEntries.Args(
        term: 1, leaderId: leader, prevLogIndex: 1, prevLogTerm: 1,
        entries: [], leaderCommit: 1, rpcId: 2, traceHeaders: [:])
      #expect(try await restarted.append(commit, bodies: []).success)
      await restarted.stop()
      let applied = try await RaftStorage.open(in: path, node: node, cluster: "test", storeID: leader)
      defer { try? await applied.close() }
      #expect(try await applied.value(for: "note") == value)
      #expect(try await applied.receipt(for: id)?.index == 1)
      guard case .value(reference) = try await applied.tree.value(for: "data", sortKey: "note"),
        case .bodyUses(2, reference.length) = try await applied.tree.value(for: "bodyUses", sortKey: reference.key)
      else {
        Issue.record("Expected the data key and log entry to reference the same BTree body")
        return
      }
    }
  }
}
