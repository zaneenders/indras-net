import BTree
import Foundation
import NIOCore
import Networking
import OrderedCollections
import RaftCore
import SetuCore
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct RaftForwardingTests {
  @Test func snapshotJoinElectsAnotherLeaderAndPreservesReceipts() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      for name in ["tower-store", "alpha-store", "beta-store", "gamma-store", "delta-store"] {
        try await FileSystem.shared.createDirectory(
          at: root.appending(name), withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let towerID = UUID()
      let tower = try await Daemon.start(
        name: "tower", id: towerID, root: root, seeds: [], storeID: towerID,
        hosting: .replica(directory: root.appending("tower-store").string, startup: .bootstrap),
        hooks: nil)
      defer { await tower.stop() }
      let document = RaftValue.document(["body": .string(String(repeating: "文", count: 24_000)), "active": .bool(true)])
      let original = RaftRequest.put(key: "initial", value: document, requestID: UUID())
      let receipt = try await tower.forward(original, to: nil)
      for index in 1..<RaftHost.snapshotInterval {
        _ = try await tower.forward(.put(key: "key-\(index)", value: .string("value"), requestID: UUID()), to: nil)
      }
      _ = try await tower.waitForStatus(timeout: .seconds(15)) { $0.snapshotIndex == RaftHost.snapshotInterval }
      let snapshotIndex = 2 * RaftHost.snapshotInterval
      for index in RaftHost.snapshotInterval..<snapshotIndex {
        _ = try await tower.forward(
          .put(key: "key-1", value: .string("rewrite-\(index)"), requestID: UUID()), to: nil)
      }
      _ = try await tower.waitForStatus(timeout: .seconds(15)) { $0.snapshotIndex == snapshotIndex }
      for index in 0...RaftHost.inspectionPageSize {
        _ = try await tower.forward(
          .put(key: "new-\(index)", value: .string("after snapshot"), requestID: UUID()), to: nil)
      }

      let alpha = try await Daemon.start(
        name: "alpha", id: UUID(), root: root, seeds: [tower.address], storeID: towerID,
        hosting: .replica(directory: root.appending("alpha-store").string, startup: .join(bootstrapNode: towerID)),
        hooks: nil)
      defer { await alpha.stop() }
      let beta = try await Daemon.start(
        name: "beta", id: UUID(), root: root, seeds: [tower.address, alpha.address],
        storeID: towerID,
        hosting: .replica(directory: root.appending("beta-store").string, startup: .join(bootstrapNode: towerID)),
        hooks: nil)
      defer { await beta.stop() }
      for learner in [alpha, beta] {
        _ = try await tower.forward(.changeMembership(.add(learner.node.id), requestID: UUID()), to: nil)
      }
      for replica in [tower, alpha, beta] {
        let status = try await replica.waitForStatus(timeout: .seconds(15)) { $0.voters == 3 }
        #expect(status.snapshotIndex >= snapshotIndex)
      }
      let beforeReads = try await tower.raftStatus()
      let pages = root.appending("tower-store/pages")
      let bytesBefore = try #require(try await FileSystem.shared.info(forFileAt: pages)).size
      for _ in 0..<32 {
        #expect(try await beta.forward(.get(key: "initial"), to: nil) == .value(document))
      }
      #expect(try await tower.raftStatus().commitIndex == beforeReads.commitIndex)
      #expect(try await FileSystem.shared.info(forFileAt: pages)?.size == bytesBefore)

      let gamma = try await Daemon.start(
        name: "gamma", id: UUID(), root: root, seeds: [beta.address], storeID: towerID,
        hosting: .replica(directory: root.appending("gamma-store").string, startup: .join(bootstrapNode: towerID)),
        hooks: nil)
      defer { await gamma.stop() }
      _ = try await tower.forward(.changeMembership(.add(gamma.node.id), requestID: UUID()), to: nil)
      for replica in [tower, alpha, beta, gamma] {
        _ = try await replica.waitForStatus(timeout: .seconds(15)) {
          $0.voters == 4 && $0.configuration?.previousVoters == nil
        }
      }
      let peer = beta.node.id.uuidString
      let group = try await tower.raftStatus().store
      let recent = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .log(before: nil)),
        socket: alpha.socket)
      guard case .log(let page) = recent else {
        Issue.record("Expected beta’s log")
        return
      }
      #expect(page.compactedThrough == snapshotIndex)
      #expect(page.entries.count == RaftHost.inspectionPageSize)
      let cursor = try #require(page.olderBefore)
      let older = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .log(before: cursor)),
        socket: alpha.socket)
      guard case .log(let previous) = older else {
        Issue.record("Expected older log entries")
        return
      }
      #expect(previous.entries.first?.index == cursor - 1)
      #expect(
        (page.entries + previous.entries).contains {
          $0.operation == .put(key: "new-\(RaftHost.inspectionPageSize)", value: .string("after snapshot"))
        })
      let saved = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .snapshot(cursor: nil)),
        socket: alpha.socket)
      guard case .snapshot(let snapshot?) = saved else {
        Issue.record("Expected beta’s snapshot")
        return
      }
      #expect(snapshot.index == snapshotIndex)
      #expect(snapshot.valueCount == Int(RaftHost.snapshotInterval))
      #expect(snapshot.receiptCount == Int(snapshotIndex))
      #expect(snapshot.values.contains { $0.key == "initial" && $0.value == document })
      #expect(snapshot.values.contains { $0.key == "key-1" && $0.value == .string("rewrite-\(snapshotIndex - 1)") })
      let nextCursor = try #require(snapshot.nextCursor)
      let later = try await RaftClient.inspect(
        RaftInspection(
          peer: peer, group: group, query: .snapshot(cursor: nextCursor)),
        socket: alpha.socket)
      guard case .snapshot(let more?) = later else {
        Issue.record("Expected more snapshot values")
        return
      }
      #expect(more.cursor == nextCursor)
      #expect(more.offset == snapshot.values.count)
      let firstAgain = try await RaftClient.inspect(
        RaftInspection(
          peer: peer, group: group, query: .snapshot(cursor: snapshot.cursor)),
        socket: alpha.socket)
      #expect(firstAgain == saved)
      #expect(Set(snapshot.values.map(\.key)).isDisjoint(with: more.values.map(\.key)))
      let delta = try await Daemon.start(
        name: "delta", id: UUID(), root: root, seeds: [alpha.address, tower.address],
        storeID: towerID,
        hosting: .replica(directory: root.appending("delta-store").string, startup: .join(bootstrapNode: towerID)),
        hooks: nil)
      defer { await delta.stop() }
      let addition = RaftRequest.changeMembership(.add(delta.node.id), requestID: UUID())
      let added = try await beta.forward(addition, to: nil)
      let survivors = [alpha, beta, gamma, delta]
      let target = survivors.map(\.node.id.uuidString).sorted()
      for replica in survivors + [tower] {
        _ = try await replica.waitForStatus(timeout: .seconds(15)) {
          $0.voters == 5 && $0.configuration?.previousVoters == nil
        }
      }
      let client = try await beta.context.state
      let body = String(repeating: "n", count: 65_536)
      var batch = StateBatch()
      batch.put("note/1", value: .string(body))
      batch.put("note/2", value: .string(body))
      let batchID = UUID()
      try await client.commit(batch, requestID: batchID)
      let range = "note/"..<"note0"
      let first = try await client.scan(in: range, after: nil, limit: 1)
      let continuation = try #require(first.nextCursor)
      let dropID = UUID()
      let removal = RaftRequest.changeMembership(.drop([towerID]), requestID: dropID)
      let removed = try await beta.forward(removal, to: nil)
      guard case .applied(let dropReceipt) = removed, dropReceipt.requestID == dropID else {
        Issue.record("Expected the applied leader-removal receipt")
        return
      }
      for replica in survivors {
        _ = try await replica.waitForStatus(timeout: .seconds(15)) {
          $0.configuration?.voters == target && $0.configuration?.previousVoters == nil
        }
      }
      await tower.stop()
      _ = try await alpha.waitForStatus(timeout: .seconds(15)) {
        $0.leader != nil && $0.leader != tower.node.id.uuidString
      }

      #expect(try await beta.forward(.get(key: "initial"), to: nil) == .value(document))
      #expect(try await beta.forward(.get(key: "key-1"), to: nil) == .value(.string("rewrite-\(snapshotIndex - 1)")))
      try await client.commit(batch, requestID: batchID)
      let last = try await client.scan(in: range, after: continuation, limit: 1)
      #expect(last.entries == [StateEntry(key: "note/2", value: .string(body))])
      #expect(last.nextCursor == nil)
      #expect(try await client.values(for: ["initial", "note/1"]) == ["initial": document, "note/1": .string(body)])
      _ = try await beta.forward(.put(key: "initial", value: .string("after failover"), requestID: UUID()), to: nil)
      #expect(try await beta.forward(original, to: nil) == receipt)
      #expect(try await alpha.forward(addition, to: nil) == added)
      #expect(try await delta.forward(removal, to: nil) == removed)
      await #expect(throws: IndraError.self) {
        try await gamma.forward(.changeMembership(.drop([alpha.node.id]), requestID: dropID), to: nil)
      }
      #expect(try await alpha.forward(.get(key: "initial"), to: nil) == .value(.string("after failover")))
    }
  }

  @Test func heartbeatsKeepQuorumDuringDelayedValueTransfer() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let leaderStore = root.appending("leader-store")
      let followerStore = root.appending("follower-store")
      for store in [leaderStore, followerStore] {
        try await FileSystem.shared.createDirectory(
          at: store, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let id = UUID()
      let leader = try await Daemon.start(
        name: "leader", id: id, root: root, seeds: [], storeID: id,
        hosting: .replica(directory: leaderStore.string, startup: .bootstrap), hooks: nil)
      defer { await leader.stop() }
      let (started, signal) = AsyncStream<Void>.makeStream()
      let (release, resume) = AsyncStream<Void>.makeStream()
      let follower = try await Daemon.start(
        name: "follower", id: UUID(), root: root, seeds: [leader.address], storeID: id,
        hosting: .replica(directory: followerStore.string, startup: .join(bootstrapNode: id)),
        hooks: .init(
          beforeSnapshotReply: nil,
          beforeBodyReceive: {
            signal.yield(())
            for await _ in release { break }
          }))
      defer { await follower.stop() }
      _ = try await leader.forward(.changeMembership(.add(follower.node.id), requestID: UUID()), to: nil)
      let before = try await leader.raftStatus()
      try #require(before.voters == 2)
      _ = try await follower.waitForStatus(timeout: .seconds(5)) { $0.appliedIndex == before.commitIndex }

      let value = RaftValue.string(String(repeating: "v", count: 512 * 1024))
      let requestID = UUID()
      let put = RaftRequest.put(key: "pending", value: value, requestID: requestID)
      async let write = {
        defer { signal.finish() }
        return try await NodeControl.command(
          RaftForward.commandName, input: RaftForward(peer: nil, group: nil, request: put),
          returning: RaftReply.self, socket: leader.socket, timeout: .seconds(10))
      }()
      defer { resume.finish() }
      var transfers = started.makeAsyncIterator()
      try #require(await transfers.next() != nil)
      try await Task.sleep(for: .milliseconds(1700))

      let during = try await leader.raftStatus()
      #expect(during.role == "leader")
      #expect(during.term == before.term)
      #expect(during.commitIndex == before.commitIndex)
      let voter = try await follower.raftStatus()
      #expect(voter.role == "follower")
      #expect(voter.term == before.term)
      #expect(voter.appliedIndex == before.commitIndex)
      #expect(try await leader.forward(.get(key: "pending"), to: nil) == .value(nil))

      resume.finish()
      guard case .applied(let receipt) = try await write else {
        Issue.record("Expected the pending write to commit")
        return
      }
      #expect(receipt.requestID == requestID)
      #expect(receipt.index == before.commitIndex + 1)
      let caughtUp = try await follower.waitForStatus(timeout: .seconds(5)) { $0.appliedIndex == receipt.index }
      #expect(caughtUp.term == before.term)
      #expect(try await leader.forward(.get(key: "pending"), to: nil) == .value(value))
    }
  }

  @Test func heartbeatsKeepQuorumWhileASnapshotChunkReplyIsPending() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let leaderID = UUID()
      let followerID = UUID()
      let group = leaderID.uuidString
      let initial = ClusterMembership(voters: [group], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let membership = ClusterMembership(
        voters: [group, followerID.uuidString, UUID().uuidString], oldVoters: nil, readers: [], retiredVoters: [],
        operation: nil)
      let leaderDirectory = root.appending("leader-store")
      let followerDirectory = root.appending("follower-store")
      let boundary = RaftSnapshotFile.Boundary(index: 10, term: 1, membership: membership)
      let oldBoundary = RaftSnapshotFile.Boundary(index: 5, term: 1, membership: membership)
      try await Self.seedSnapshot(
        in: leaderDirectory, node: group, boundary: boundary, initial: initial, valueCount: 4, valueBytes: 16_384)
      try await Self.seedSnapshot(
        in: followerDirectory, node: followerID.uuidString, boundary: oldBoundary, initial: initial,
        valueCount: 0, valueBytes: 0)

      let leader = try await Daemon.start(
        name: "leader", id: leaderID, root: root, seeds: [], storeID: leaderID,
        hosting: .replica(directory: leaderDirectory.string, startup: .bootstrap), hooks: nil)
      defer { await leader.stop() }
      let (chunks, resume, beforeSnapshotReply) = Self.pauseFirstSnapshotReply()
      let follower = try await Daemon.start(
        name: "follower", id: followerID, root: root, seeds: [leader.address], storeID: leaderID,
        hosting: .replica(directory: followerDirectory.string, startup: .join(bootstrapNode: leaderID)),
        hooks: .init(beforeSnapshotReply: beforeSnapshotReply, beforeBodyReceive: nil))
      defer {
        resume.finish()
        await follower.stop()
      }

      let firstChunk = try await Self.waitForSnapshotChunk(chunks)
      try await Task.sleep(for: .seconds(2))
      let duringTransfer = try await leader.raftStatus()
      #expect(duringTransfer.role == "leader")
      #expect(duringTransfer.term == firstChunk.term)
      #expect(try await follower.raftStatus().appliedIndex == oldBoundary.index)

      resume.finish()
      let caughtUp = try await follower.waitForStatus(timeout: .seconds(5)) { $0.appliedIndex == boundary.index }
      #expect(caughtUp.snapshotIndex == boundary.index)
      #expect(caughtUp.term == firstChunk.term)
      #expect(caughtUp.leader == group)

      let service = try #require(
        try await leader.context.receptionist.lookup(RaftService.key).first {
          $0.id.endpoint == leader.node.endpoint
        })
      let identity = RaftIdentity(cluster: Daemon.cluster, storeID: group, bootstrapNode: group)
      let get = ByteBuffer(bytes: try JSONEncoder().encode(RaftRequest.get(key: "seed-0")))
      // The first read commits this leader's term. The second must obtain a fresh quorum.
      guard case .value = try await service.execute(get, identity: identity) else {
        Issue.record("Expected the connected leader to serve a read")
        return
      }
      await follower.stop()
      guard case .notLeader = try await service.execute(get, identity: identity) else {
        Issue.record("The isolated leader served a read using a previous acknowledgement")
        return
      }
      let withoutQuorum = try await leader.waitForStatus(timeout: .seconds(5)) { $0.role == "follower" }
      #expect(withoutQuorum.term == firstChunk.term)
    }
  }

  @Test(.timeLimit(.minutes(2)))
  func returningVoterCatchesUpFromALargeSnapshotWhileWritesCommit() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let replicas = ["alpha", "beta", "gamma"].map { name in
        (name: name, id: UUID(), directory: root.appending("\(name)-store"))
      }
      let group = replicas[0].id.uuidString
      let store = RaftStoreIdentity(storeID: group, bootstrapNode: group)
      let initial = ClusterMembership(voters: [group], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let voters = OrderedSet(replicas.map(\.id.uuidString))
      let membership = ClusterMembership(voters: voters, oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let boundary = RaftSnapshotFile.Boundary(index: 4_096, term: 1, membership: membership)
      try await withThrowingTaskGroup(of: Void.self) { tasks in
        for replica in replicas {
          tasks.addTask {
            try await Self.seedSnapshot(
              in: replica.directory, node: replica.id.uuidString, boundary: boundary, initial: initial,
              valueCount: 144, valueBytes: 240 * 1_024)
          }
        }
        try await tasks.waitForAll()
      }

      var running: [Daemon] = []
      defer { for daemon in running.reversed() { await daemon.stop() } }
      for replica in replicas {
        let startup: ReplicaStartup = running.isEmpty ? .bootstrap : .join(bootstrapNode: replicas[0].id)
        let daemon = try await Daemon.start(
          name: replica.name, id: replica.id, root: root, seeds: running.map(\.address),
          storeID: replicas[0].id,
          hosting: .replica(directory: replica.directory.string, startup: startup), hooks: nil)
        running.append(daemon)
      }
      let elected = try await running[0].waitForStatus(timeout: .seconds(15)) { $0.leader != nil }
      let electedDaemon = running.first { $0.node.id.uuidString == elected.leader }
      let leader = try #require(electedDaemon)
      let otherVoters = running.filter { $0.node.id != leader.node.id }
      for daemon in running {
        _ = try await daemon.waitForStatus(timeout: .seconds(15)) {
          $0.term == elected.term && $0.leader == elected.leader && $0.voters == voters.count
        }
      }
      let offline = otherVoters[0]
      let offlineReplica = replicas.first { $0.id == offline.node.id }
      let offlineDirectory = try #require(offlineReplica?.directory)
      let oldStatus = try await offline.raftStatus()
      await offline.stop()

      var latest = boundary.index
      for index in 0..<RaftHost.snapshotInterval {
        latest = try await RaftClient.put(
          key: "offline-writes", value: .string(String(index)), group: store,
          requestID: UUID(), socket: leader.socket)
      }
      let compacted = try await leader.waitForStatus(timeout: .seconds(15)) {
        $0.snapshotIndex > oldStatus.appliedIndex
      }
      try #require(compacted.term == elected.term)
      try #require(compacted.role == "leader")

      let (chunks, resume, beforeSnapshotReply) = Self.pauseFirstSnapshotReply()
      _ = try await NodeConfiguration.update(path: offline.context.configurationPath) {
        $0.seeds = [leader.address, otherVoters[1].address]
      }
      let returned = try await Daemon.launch(
        configurationPath: offline.context.configurationPath,
        hooks: .init(beforeSnapshotReply: beforeSnapshotReply, beforeBodyReceive: nil))
      defer {
        resume.finish()
        await returned.stop()
      }
      let firstChunk = try await Self.waitForSnapshotChunk(chunks)
      let beforeTransferWrite = latest
      latest = try await RaftClient.put(
        key: "while-streaming", value: .string("committed"), group: store,
        requestID: UUID(), socket: leader.socket)
      resume.finish()
      #expect(latest > beforeTransferWrite)
      #expect(firstChunk.lastIncludedIndex == compacted.snapshotIndex)
      #expect(firstChunk.totalLength > 32 * 1_024 * 1_024)
      #expect(firstChunk.term == elected.term)

      let tailKey = "catch-up-tail"
      let tailCount = 12
      for index in 0..<tailCount {
        latest = try await RaftClient.put(
          key: tailKey, value: .string(String(index)), group: store,
          requestID: UUID(), socket: leader.socket)
      }
      let caughtUp = try await returned.waitForStatus(timeout: .seconds(45)) { $0.appliedIndex >= latest }
      let activity = returned.context.actorSystem.transfers.monitor.snapshot()
      #expect(activity.receivedBytes >= firstChunk.totalLength)
      #expect(
        activity.recent.contains { $0.kind == .raftSnapshot && $0.direction == .receive && $0.state == .complete })
      #expect(caughtUp.snapshotIndex == compacted.snapshotIndex)
      #expect(caughtUp.term == elected.term)
      #expect(caughtUp.leader == elected.leader)
      #expect(caughtUp.voters == voters.count)
      let leaderStatus = try await leader.raftStatus()
      #expect(leaderStatus.term == elected.term)
      #expect(leaderStatus.role == "leader")

      let reply = try await RaftClient.inspect(
        RaftInspection(
          peer: returned.node.id.uuidString, group: store,
          query: .log(before: nil)),
        socket: leader.socket)
      guard case .log(let page) = reply else {
        Issue.record("Expected the returning voter’s log")
        return
      }
      #expect(page.compactedThrough == compacted.snapshotIndex)
      #expect(page.entries.first?.index == latest)
      let tailValue = RaftValue.string(String(tailCount - 1))
      #expect(page.entries.first?.operation == .put(key: tailKey, value: tailValue))

      await returned.stop()
      let recovered = try await RaftStorage.open(
        in: offlineDirectory, node: returned.node.id.uuidString, cluster: Daemon.cluster, storeID: group)
      defer { try? await recovered.close() }
      #expect(try await recovered.value(for: "offline-writes") == .string(String(RaftHost.snapshotInterval - 1)))
      #expect(try await recovered.value(for: "while-streaming") == .string("committed"))
      #expect(try await recovered.value(for: tailKey) == tailValue)
    }
  }

  private static func seedSnapshot(
    in directory: FilePath, node: String, boundary: RaftSnapshotFile.Boundary, initial: ClusterMembership,
    valueCount: Int, valueBytes: Int
  ) async throws {
    try await FileSystem.shared.createDirectory(
      at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
    let storage = try await RaftStorage.open(
      in: directory, node: node, cluster: Daemon.cluster, storeID: initial.voters[0])
    defer { try? await storage.close() }
    let previous = try await storage.load().state
    let draft = try await storage.createSnapshotDraft()
    var writer = RaftSnapshotFile.Writer(draft: draft)
    try await writer.writeBoundary(boundary, version: RaftSnapshotFile.formatVersion)
    // Values are stored out of line. Exercise a large transfer without thousands of small fixture rows.
    let value = RaftValue.string(String(repeating: "x", count: valueBytes))
    for index in 0..<valueCount {
      try await writer.write(RaftSnapshotValue(key: "seed-\(index)", value: value))
    }
    let image = try await writer.finish(
      values: valueCount, receipts: 0, blobs: 0, stateGeneration: 0, catalogGeneration: 0)
    try await storage.sealSnapshotDraft(draft)
    let file = try await storage.withSnapshotHandle(image) {
      try await RaftSnapshotFile.read(image, from: $0, version: RaftSnapshotFile.formatVersion)
    }
    let state = PersistentState(
      currentTerm: boundary.term, votedFor: nil, log: [LogEntry(term: boundary.term, membership: boundary.membership)],
      commitIndex: boundary.index, logBaseIndex: boundary.index, snapshot: boundary.consensusSnapshot,
      initialMembership: initial)
    try await storage.persist(state, replacing: previous, bodies: [:], snapshot: .install(file), beforeCommit: nil)
  }

  private static func pauseFirstSnapshotReply() -> (
    AsyncStream<InstallSnapshot.Args>, AsyncStream<Void>.Continuation, RaftService.SnapshotReplyHook
  ) {
    let (chunks, signalChunk) = AsyncStream<InstallSnapshot.Args>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let (release, resume) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let paused = Mutex(false)
    return (
      chunks, resume,
      { request, reply in
        guard request.offset == 0, reply.nextOffset > 0, !reply.installed else { return }
        let first = paused.withLock { alreadyPaused in
          if alreadyPaused { return false }
          alreadyPaused = true
          return true
        }
        guard first else { return }
        signalChunk.yield(request)
        signalChunk.finish()
        for await _ in release { break }
      }
    )
  }

  private static func waitForSnapshotChunk(_ chunks: AsyncStream<InstallSnapshot.Args>) async throws
    -> InstallSnapshot.Args
  {
    try await withThrowingTaskGroup(of: InstallSnapshot.Args.self) { tasks in
      tasks.addTask {
        var iterator = chunks.makeAsyncIterator()
        return try #require(await iterator.next())
      }
      tasks.addTask {
        try await Task.sleep(for: .seconds(15))
        throw IndraError("The returning Raft voter did not receive a snapshot chunk")
      }
      defer { tasks.cancelAll() }
      return try #require(try await tasks.next())
    }
  }

  @Test func cachedLeaderServesRequestsWithoutProbingOtherReplicas() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let directory = root.appending("store")
      try await FileSystem.shared.createDirectory(
        at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let store = UUID()
      let host = try await Daemon.start(
        name: "host", id: UUID(), root: root, seeds: [], storeID: store,
        hosting: .replica(directory: directory.string, startup: .bootstrap), hooks: nil)
      defer { await host.stop() }
      let listener = try await TCP.listen(host: "127.0.0.1", port: 0)
      let probes = Mutex(0)
      let server = Task {
        try await listener.executeThenClose { connections in
          for try await connection in connections {
            probes.withLock { $0 += 1 }
            try await connection.channel.close()
          }
        }
      }
      defer {
        try? await listener.channel.close()
        _ = await server.result
      }
      let endpoint = ActorEndpoint(
        host: "127.0.0.1", port: try #require(listener.channel.localAddress?.port), systemID: UUID())
      let peer = NodeIdentity(id: UUID(), name: "offline", endpoint: endpoint, build: nil)
      let registration = ServiceRegistration(
        key: RaftService.key.name, actorType: String(reflecting: RaftService.self),
        address: ActorAddress(endpoint: endpoint, id: UUID()))
      // Freeze the discovery listing so the unresponsive peer is present for every request.
      let system = host.context.actorSystem
      let listing = Receptionist(system: system, cluster: Daemon.cluster, node: host.node)
      let service = try #require(try await host.context.receptionist.lookup(RaftService.key).first)
      try await listing.register(service, with: RaftService.key)
      _ = await listing.update(node: host.node, reachable: [endpoint: peer], membershipRevision: 1)
      try await listing.accept(
        ServiceSnapshot(version: 1, cluster: Daemon.cluster, node: peer, revision: 1, registrations: [registration]),
        from: peer)
      let transport = RaftTransport(
        receptionist: listing, system: system, cluster: Daemon.cluster, storeID: store.uuidString)
      try transport.pin(
        .init(cluster: Daemon.cluster, storeID: store.uuidString, bootstrapNode: host.node.id.uuidString))
      func forward(_ request: RaftRequest) async throws -> RaftReply {
        try await transport.forward(
          RaftForward(peer: nil, group: transport.configuredStore, request: request), until: nil)
      }
      let write = RaftRequest.put(key: "key", value: .string("value"), requestID: UUID())
      let receipt = try await forward(write)
      let coldProbes = probes.withLock { $0 }
      try #require(coldProbes > 0)
      #expect(try await forward(.get(key: "key")) == .value(.string("value")))
      #expect(try await forward(write) == receipt)
      #expect(probes.withLock { $0 } == coldProbes)
    }
  }

  @Test func clientDaemonForwardsWithoutHostingRaft() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let store = root.appending("store")
      try await FileSystem.shared.createDirectory(
        at: store, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let storeID = UUID()
      let host = try await Daemon.start(
        name: "host", id: UUID(), root: root, seeds: [], storeID: storeID,
        hosting: .replica(directory: store.string, startup: .bootstrap), hooks: nil)
      defer { await host.stop() }
      let client = try await Daemon.start(
        name: "client", id: UUID(), root: root, seeds: [host.address], storeID: storeID,
        hosting: .client(bootstrapNode: host.node.id), hooks: nil)
      defer { await client.stop() }
      try await client.waitForRaft(on: host.node)

      let otherStore = UUID()
      let directory = root.appending("other-store")
      try await FileSystem.shared.createDirectory(
        at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let other = try await Daemon.start(
        name: "other", id: UUID(), root: root, seeds: [client.address], storeID: otherStore,
        hosting: .replica(directory: directory.string, startup: .bootstrap), hooks: nil)
      defer { await other.stop() }
      try await client.waitForRaft(on: other.node)
      let configured = try await RaftClient.configuredStore(socket: client.socket)
      let foreign = try await other.raftStatus().store
      let otherSnapshot = RaftInspection(
        peer: other.node.id.uuidString,
        group: foreign,
        query: .snapshot(cursor: nil))
      #expect(try await RaftClient.inspect(otherSnapshot, socket: client.socket) == .snapshot(nil))
      let otherLog = RaftInspection(
        peer: other.node.id.uuidString,
        group: foreign, query: .log(before: nil))
      guard case .log(let page) = try await RaftClient.inspect(otherLog, socket: client.socket) else {
        Issue.record("Expected the selected store’s log")
        return
      }
      #expect(page.lastIndex == 0)
      await #expect(throws: IndraError.self) {
        try await RaftClient.inspect(
          RaftInspection(
            peer: other.node.id.uuidString,
            group: configured, query: .log(before: nil)),
          socket: client.socket)
      }
      await #expect(throws: IndraError.self) {
        try await RaftClient.put(
          key: "example", value: .string("wrong store"),
          group: foreign, requestID: UUID(),
          socket: client.socket)
      }
      await #expect(throws: IndraError.self) {
        try await client.forward(.put(key: "example", value: .string("wrong peer"), requestID: UUID()), to: "other")
      }
      #expect(try await other.forward(.get(key: "example"), to: nil) == .value(nil))

      let id = UUID()
      let put = RaftRequest.put(key: "example", value: .string("first"), requestID: id)
      let committed = RaftReply.applied(RaftWriteResult(requestID: id, index: 1, removed: nil))
      #expect(
        try await RaftClient.put(
          key: "example", value: .string("first"),
          group: configured, requestID: id,
          socket: client.socket) == 1
      )
      #expect(try await client.forward(put, to: "host") == committed)
      #expect(try await client.forward(put, to: host.node.id.uuidString.lowercased()) == committed)
      #expect(try await client.forward(.get(key: "example"), to: "host") == .value(.string("first")))
      #expect(
        try await RaftClient.inspect(
          RaftInspection(
            peer: host.node.id.uuidString,
            group: configured,
            query: .snapshot(cursor: nil)),
          socket: client.socket) == .snapshot(nil))
      #expect(
        try await NodeControl.command(
          RaftStatus.serviceName, input: RaftRequest.status, returning: RaftReply.self, socket: client.socket,
          timeout: .seconds(3)) == .client(client.node.id.uuidString))

      let reports = try await NodeControl.query(
        RaftStatus.serviceName, returning: RaftStatus.self, socket: client.socket, timeout: .seconds(3))
      let report = try #require(reports.first { $0.node.id == host.node.id })
      guard case .responded(let status) = report.outcome else {
        Issue.record("Expected the host to report Raft progress")
        return
      }
      #expect(status.node == host.node.id.uuidString)
      #expect(status.commitIndex == 1)
      #expect(status.appliedIndex == 1)
      #expect(status.voters == 1)
      let local = try #require(reports.first { $0.node.id == client.node.id })
      if case .unavailable = local.outcome {} else { Issue.record("The client advertised a Raft replica") }
    }
  }

  @Test func committedLearnerTimeoutSurvivesTheControlSocketAndAllowsAFreshAttempt() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let origin = UUID()
      let peer = origin.uuidString
      let learner = UUID()
      let request = UUID()
      let change = MembershipChange.add(learner)
      let directory = root.appending("origin")
      let replicaDirectory = root.appending("replica")
      for path in [directory, replicaDirectory] {
        try await FileSystem.shared.createDirectory(
          at: path, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let storage = try await RaftStorage.open(in: directory, node: peer, cluster: Daemon.cluster, storeID: peer)
      defer { try? await storage.close() }
      let initial = ClusterMembership(voters: [peer], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let intent = MembershipIntent(
        id: request, digest: change.digest(store: peer), oldVoters: [peer],
        targetVoters: [peer, learner.uuidString], catchUpDeadline: 0)
      let entry = LogEntry(
        term: 1,
        membership: ClusterMembership(
          voters: [peer], oldVoters: nil,
          readers: [learner.uuidString], retiredVoters: [], operation: .catchingUp(intent)))
      let state = PersistentState(
        currentTerm: 1, votedFor: peer, log: .sentinel + [entry], commitIndex: 1,
        logBaseIndex: 0, snapshot: nil, initialMembership: initial)
      try await storage.persist(state, replacing: storage.load().state, bodies: [:], snapshot: nil, beforeCommit: nil)
      try await storage.close()

      let host = try await Daemon.start(
        name: "origin", id: origin, root: root, seeds: [], storeID: origin,
        hosting: .replica(directory: directory.string, startup: .bootstrap), hooks: nil)
      defer { await host.stop() }
      for _ in 0..<2 {
        await #expect(throws: StoreMembershipError.timedOut) {
          try await RaftClient.changeMembership(change, group: nil, requestID: request, socket: host.socket)
        }
      }
      #expect(try await host.raftStatus().configuration?.readers == [learner.uuidString])
      let replica = try await Daemon.start(
        name: "learner", id: learner, root: root, seeds: [host.address], storeID: origin,
        hosting: .replica(directory: replicaDirectory.string, startup: .join(bootstrapNode: origin)),
        hooks: nil)
      defer { await replica.stop() }
      try await host.waitForRaft(on: replica.node)
      let fresh = UUID()
      let index = try await RaftClient.changeMembership(change, group: nil, requestID: fresh, socket: host.socket)
      #expect(try await RaftClient.changeMembership(change, group: nil, requestID: fresh, socket: host.socket) == index)
      #expect(try await host.raftStatus().configuration?.voters == [peer, learner.uuidString].sorted())
    }
  }

  @Test func joiningReplicaUsesItsConfiguredBootstrapBeforeDiscovery() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let storeID = UUID()
      let origin = UUID()
      let otherDirectory = root.appending("independent-store")
      let joinDirectory = root.appending("joining-store")
      let originDirectory = root.appending("original-store")
      for path in [otherDirectory, joinDirectory, originDirectory] {
        try await FileSystem.shared.createDirectory(
          at: path, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let other = try await Daemon.start(
        name: "independent", id: UUID(), root: root, seeds: [], storeID: storeID,
        hosting: .replica(directory: otherDirectory.string, startup: .bootstrap), hooks: nil)
      defer { await other.stop() }
      let joiner = try await Daemon.start(
        name: "joiner", id: UUID(), root: root, seeds: [other.address], storeID: storeID,
        hosting: .replica(directory: joinDirectory.string, startup: .join(bootstrapNode: origin)),
        hooks: nil)
      defer { await joiner.stop() }
      try await joiner.waitForRaft(on: other.node)
      let local = try await joiner.raftStatus()
      #expect(local.bootstrapNode == origin.uuidString)
      #expect(local.configuration?.voters == [origin.uuidString])
      await #expect(throws: IndraError.self) {
        try await joiner.forward(.status, to: other.node.id.uuidString)
      }

      let original = try await Daemon.start(
        name: "original", id: origin, root: root, seeds: [joiner.address], storeID: storeID,
        hosting: .replica(directory: originDirectory.string, startup: .bootstrap), hooks: nil)
      defer { await original.stop() }
      try await joiner.waitForRaft(on: original.node)
      let state = try await joiner.context.state
      var batch = StateBatch()
      batch.put("message", value: .string("saved"))
      try await state.commit(batch, requestID: UUID())
      #expect(try await original.forward(.get(key: "message"), to: nil) == .value(.string("saved")))
      let independent = try await other.raftStatus().store
      #expect(try await RaftClient.configuredStore(socket: joiner.socket) == local.store)
      #expect(independent.storeID == local.store.storeID && independent.bootstrapNode != local.store.bootstrapNode)
      let inspect = RaftInspection(peer: other.node.id.uuidString, group: independent, query: .log(before: nil))
      guard case .log(let log) = try await RaftClient.inspect(inspect, socket: joiner.socket) else {
        Issue.record("Expected to inspect the independently bootstrapped store")
        return
      }
      #expect(log.lastIndex == 0)
      await #expect(throws: IndraError.self) {
        try await RaftClient.put(
          key: "message", value: .string("wrong"), group: independent, requestID: UUID(), socket: joiner.socket)
      }
      #expect(try await original.forward(.get(key: "message"), to: nil) == .value(.string("saved")))
      #expect(try await other.raftStatus().commitIndex == 0)
    }
  }

  @Test func restartedClientRoutesOnlyToItsConfiguredBootstrap() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let storeID = UUID()
      let directory = root.appending("original-store")
      let otherDirectory = root.appending("independent-store")
      for path in [directory, otherDirectory] {
        try await FileSystem.shared.createDirectory(
          at: path, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let original = try await Daemon.start(
        name: "original", id: UUID(), root: root, seeds: [], storeID: storeID,
        hosting: .replica(directory: directory.string, startup: .bootstrap), hooks: nil)
      defer { await original.stop() }
      let client = try await Daemon.start(
        name: "client", id: UUID(), root: root, seeds: [original.address], storeID: storeID,
        hosting: .client(bootstrapNode: original.node.id), hooks: nil)
      defer { await client.stop() }
      try await client.waitForRaft(on: original.node)
      let request = RaftRequest.put(key: "message", value: .string("saved"), requestID: UUID())
      let receipt = try await client.forward(request, to: nil)
      await client.stop()
      await original.stop()

      let restarted = try await Daemon.launch(
        configurationPath: root.appending("client.json").string, hooks: nil)
      defer { await restarted.stop() }
      let other = try await Daemon.start(
        name: "independent", id: UUID(), root: root, seeds: [restarted.address], storeID: storeID,
        hosting: .replica(directory: otherDirectory.string, startup: .bootstrap), hooks: nil)
      defer { await other.stop() }
      try await restarted.waitForRaft(on: other.node)
      let state = try await restarted.context.state
      await #expect(throws: RaftServiceError.wrongReplica) { try await state.value(for: "message") }
      await #expect(throws: RaftServiceError.wrongReplica) { try await state.commit(StateBatch(), requestID: UUID()) }
      await #expect(throws: IndraError.self) {
        try await restarted.forward(.get(key: "message"), to: other.node.id.uuidString)
      }

      _ = try await NodeConfiguration.update(path: original.context.configurationPath) {
        $0.seeds = [restarted.address]
      }
      let restored = try await Daemon.launch(configurationPath: original.context.configurationPath, hooks: nil)
      defer { await restored.stop() }
      try await restarted.waitForRaft(on: restored.node)
      #expect(try await restarted.forward(request, to: nil) == receipt)
      #expect(try await state.value(for: "message") == .string("saved"))
      #expect(try await other.raftStatus().commitIndex == 0)
    }
  }

  @Test func replicaRPCsRequireThePersistedBootstrapIdentity() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let store = UUID()
      let directory = root.appending("replica")
      try await FileSystem.shared.createDirectory(
        at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let replica = try await Daemon.start(
        name: "origin", id: UUID(), root: root, seeds: [], storeID: store,
        hosting: .replica(directory: directory.string, startup: .bootstrap), hooks: nil)
      defer { await replica.stop() }
      let service = try #require(try await replica.context.receptionist.lookup(RaftService.key).first)
      let before = try await service.status(cluster: Daemon.cluster)
      let foreign = RaftIdentity(cluster: Daemon.cluster, storeID: store.uuidString, bootstrapNode: UUID().uuidString)
      let vote = RequestVote.Args(
        term: before.term, candidateId: replica.node.id.uuidString, lastLogIndex: 0, lastLogTerm: 0)
      let heartbeat = AppendEntries.Args(
        term: before.term, leaderId: replica.node.id.uuidString, prevLogIndex: 0, prevLogTerm: 0,
        entries: [], leaderCommit: 0, rpcId: 1, traceHeaders: [:])
      let snapshot = InstallSnapshot.Args(
        term: before.term, rpcId: 2, leaderId: replica.node.id.uuidString, lastIncludedIndex: 1,
        lastIncludedTerm: before.term, offset: 0, totalLength: 1, checksum: Data(), data: Data())
      await #expect(throws: RaftServiceError.wrongReplica) { try await service.vote(vote, identity: foreign) }
      await #expect(throws: RaftServiceError.wrongReplica) {
        try await service.append(RaftAppendRequest(heartbeat), bodies: nil, identity: foreign)
      }
      let transfers = replica.context.actorSystem.transfers
      let ticket = try await transfers.offer(to: replica.node.endpoint, byteCount: 1, kind: .raftSnapshot) {
        Issue.record("Invalid metadata must be rejected before opening the data stream")
        throw RPCError.invalidMessage
      }
      defer { await transfers.withdraw(ticket.id) }
      await #expect(throws: RaftServiceError.wrongReplica) {
        try await service.install(snapshot, ticket: ticket, identity: foreign)
      }
      let local = RaftIdentity(
        cluster: Daemon.cluster, storeID: store.uuidString, bootstrapNode: replica.node.id.uuidString)
      await #expect(throws: RPCError.invalidMessage) {
        try await service.install(snapshot, ticket: ticket, identity: local)
      }
      #expect(try await service.status(cluster: Daemon.cluster) == before)
    }
  }

  private struct Daemon: Sendable {
    static let cluster = "raft-forward-test"

    let node: NodeIdentity
    let socket: String
    let task: Task<Void, any Error>
    let context: ServiceContext

    var address: PeerAddress { PeerAddress(host: node.endpoint.host, port: node.endpoint.port) }

    static func start(
      name: String, id: UUID, root: FilePath, seeds: [PeerAddress], storeID: UUID, hosting: ReplicaHosting,
      hooks: RaftService.TransferHooks?
    ) async throws -> Self {
      let config = root.appending("\(name).json").string
      let socket = root.appending("run").appending("\(name).sock").string
      try await NodeConfiguration(
        id: id, name: name, cluster: cluster, storeID: storeID,
        services: .init(replicaHosting: hosting, blobDirectory: nil, setuDirectory: nil),
        controlSocket: socket, listenHost: "127.0.0.1",
        advertisedHost: "127.0.0.1", port: 0, seeds: seeds, probeIntervalMilliseconds: 200,
        requestTimeoutMilliseconds: 1000
      ).create(path: config)
      return try await launch(configurationPath: config, hooks: hooks)
    }

    static func launch(
      configurationPath: String, hooks: RaftService.TransferHooks?
    ) async throws -> Self {
      let file = try await NodeConfigurationFile(loading: configurationPath)
      let (events, ready) = AsyncThrowingStream<NodeIdentity, any Error>.makeStream(
        bufferingPolicy: .bufferingNewest(1))
      let (contexts, installed) = AsyncStream<ServiceContext>.makeStream(bufferingPolicy: .bufferingNewest(1))
      let task = Task {
        do {
          try await serveNode(
            configuration: file,
            services: [
              RaftService.installer(hooks: hooks),
              { context in
                installed.yield(context)
                installed.finish()
              }
            ], applicationSocket: nil
          ) {
            ready.yield($0)
            ready.finish()
          }
        } catch {
          ready.finish(throwing: error)
          throw error
        }
      }
      do {
        var iterator = events.makeAsyncIterator()
        let node = try #require(try await iterator.next())
        var contexts = contexts.makeAsyncIterator()
        let context = try #require(await contexts.next())
        return Self(node: node, socket: file.configuration.controlSocket, task: task, context: context)
      } catch {
        task.cancel()
        _ = await task.result
        throw error
      }
    }

    func forward(_ request: RaftRequest, to peer: String?) async throws -> RaftReply {
      let timeout: Duration
      if case .changeMembership = request { timeout = .seconds(30) } else { timeout = .seconds(3) }
      return try await NodeControl.command(
        RaftForward.commandName, input: RaftForward(peer: peer, group: nil, request: request),
        returning: RaftReply.self,
        socket: socket, timeout: timeout)
    }

    func raftStatus() async throws -> RaftStatus {
      let reply = try await NodeControl.command(
        RaftStatus.serviceName, input: RaftRequest.status, returning: RaftReply.self, socket: socket,
        timeout: .seconds(3))
      guard case .status(let status) = reply else { throw IndraError("Expected a Raft status") }
      return status
    }

    func waitForStatus(timeout: Duration, _ condition: (RaftStatus) -> Bool) async throws -> RaftStatus {
      let deadline = ContinuousClock.now + timeout
      var lastStatus: RaftStatus?
      repeat {
        if let status = try? await raftStatus() {
          if condition(status) { return status }
          lastStatus = status
        }
        try await Task.sleep(for: .milliseconds(50))
      } while ContinuousClock.now < deadline
      throw IndraError(
        "\(node.name) did not reach the expected Raft state. Last observed status was \(String(describing: lastStatus))"
      )
    }

    func waitForRaft(on target: NodeIdentity) async throws {
      let deadline = ContinuousClock.now.advanced(by: .seconds(5))
      while ContinuousClock.now < deadline {
        if case .services(let services) = try await NodeControl.request(.services, socket: socket, timeout: .seconds(3)),
          services.contains(where: { $0.node.id == target.id && $0.registration.key == RaftStatus.serviceName })
        {
          return
        }
        try await Task.sleep(for: .milliseconds(25))
      }
      throw IndraError("Raft discovery did not converge")
    }

    func stop() async {
      task.cancel()
      _ = await task.result
    }
  }
}

extension RaftForwardingTests {
  private enum Echo: JobDefinition {
    typealias Input = String
    typealias Output = String
    typealias Stage = NoJobStage
    static let attemptPolicy = JobAttemptPolicy<Stage>.fixedTimeout(.seconds(300))
    static let name = "echo"
    static let version: UInt32 = 1
  }

  @Test func competingClaimIsRejectedBeforeTheFirstClaimCommits() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let leaderStore = root.appending("leader-store")
      let followerStore = root.appending("follower-store")
      for directory in [leaderStore, followerStore] { try await createPrivateDirectory(at: directory) }
      let id = UUID()
      let leader = try await Daemon.start(
        name: "leader", id: id, root: root, seeds: [], storeID: id,
        hosting: .replica(directory: leaderStore.string, startup: .bootstrap), hooks: nil)
      defer { await leader.stop() }
      let (started, signal) = AsyncStream<Void>.makeStream()
      let (release, resume) = AsyncStream<Void>.makeStream()
      let follower = try await Daemon.start(
        name: "follower", id: UUID(), root: root, seeds: [leader.address], storeID: id,
        hosting: .replica(directory: followerStore.string, startup: .join(bootstrapNode: id)),
        hooks: .init(
          beforeSnapshotReply: nil,
          beforeBodyReceive: {
            signal.yield(())
            for await _ in release { break }
          }))
      defer { await follower.stop() }
      _ = try await leader.forward(.changeMembership(.add(follower.node.id), requestID: UUID()), to: nil)
      let options = JobOptions(
        queue: "work", notBefore: .distantPast, maximumAttempts: 1, initialRetryDelay: .zero, maximumRetryDelay: .zero)
      let job = try JobSubmission(JobID<Echo>(UUID()), input: "one", options: options)
      let capability = JobCapability(queue: job.queue, name: job.name, version: job.version)
      _ = try await leader.forward(.jobMutation(.enqueue(job), requestID: UUID()), to: nil)
      let before = try await leader.raftStatus()
      // Block replication behind an earlier write while the leader still serves requests.
      async let write = {
        defer { signal.finish() }
        return try await leader.forward(.put(key: "pending", value: .string("wait"), requestID: UUID()), to: nil)
      }()
      defer { resume.finish() }
      var transfers = started.makeAsyncIterator()
      try #require(await transfers.next() != nil)
      var claims: [RaftRequest] = []
      for _ in 0..<2 {
        let prepare = RaftRequest.prepareClaim(capability, workerID: UUID())
        guard case .candidate(let claim?) = try await leader.forward(prepare, to: nil) else {
          throw RaftServiceError.invalidState
        }
        claims.append(.jobMutation(claim, requestID: UUID()))
      }
      try await withThrowingTaskGroup(of: RaftReply.self) { group in
        for claim in claims { group.addTask { try await leader.forward(claim, to: nil) } }
        #expect(try await group.next() == .store(.stale))
        #expect(try await leader.raftStatus().commitIndex == before.commitIndex)
        resume.finish()
        guard case .store(.claimed) = try await group.next() else { throw RaftServiceError.invalidState }
      }
      _ = try await write
      #expect(try await leader.raftStatus().commitIndex == before.commitIndex + 2)
    }
  }

  @Test func isolatedReplicaCannotStageWorkerOnlyFromLocalStatus() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let directory = root.appending("worker-store")
      try await createPrivateDirectory(at: directory)
      let hosting = ReplicaHosting.replica(directory: directory.string, startup: .join(bootstrapNode: UUID()))
      let worker = try await Daemon.start(
        name: "worker", id: UUID(), root: root, seeds: [], storeID: UUID(), hosting: hosting, hooks: nil)
      defer { await worker.stop() }
      try await worker.context.jobs.register(Echo.self, queue: "work", maxConcurrent: 1) { input, _ in input }
      let group = try await RaftClient.configuredStore(socket: worker.socket)
      let request = RaftWorkerOnly(group: group, node: worker.node.id, requestID: UUID())
      #expect(try await worker.raftStatus().leader == nil)
      await #expect(throws: IndraError.self) {
        try await RaftClient.configureWorkerOnly(request, socket: worker.socket)
      }
      let saved = try await NodeConfiguration.load(path: worker.context.configurationPath)
      #expect(saved.services.replicaHosting == hosting)
    }
  }

  @Test func workerOnlyConversionRetiresTheVoterAndPersistsClientHosting() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let storeID = UUID()
      let bootstrapNode = UUID()
      let leaderDirectory = root.appending("leader-store")
      let workerDirectory = root.appending("worker-store")
      for directory in [leaderDirectory, workerDirectory] {
        try await FileSystem.shared.createDirectory(
          at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let leader = try await Daemon.start(
        name: "leader", id: bootstrapNode, root: root, seeds: [], storeID: storeID,
        hosting: .replica(directory: leaderDirectory.string, startup: .bootstrap), hooks: nil)
      defer { await leader.stop() }
      let worker = try await Daemon.start(
        name: "worker", id: UUID(), root: root, seeds: [leader.address], storeID: storeID,
        hosting: .replica(directory: workerDirectory.string, startup: .join(bootstrapNode: bootstrapNode)), hooks: nil)
      defer { await worker.stop() }
      let group = try await RaftClient.configuredStore(socket: worker.socket)
      try await leader.waitForRaft(on: worker.node)
      _ = try await RaftClient.changeMembership(
        .add(worker.node.id), group: group, requestID: UUID(), socket: leader.socket)

      let request = RaftWorkerOnly(group: group, node: worker.node.id, requestID: UUID())
      await #expect(throws: IndraError.self) {
        try await RaftClient.configureWorkerOnly(request, socket: worker.socket)
      }
      #expect(try await leader.raftStatus().configuration?.voters.count == 2)
      let jobs = try await worker.context.jobs
      try await jobs.register(Echo.self, queue: "work", maxConcurrent: 1) { input, _ in input }

      let config = worker.context.configurationPath
      var expected = try await NodeConfiguration.load(path: config)
      expected.services.replicaHosting = .client(bootstrapNode: bootstrapNode)
      try await RaftClient.configureWorkerOnly(request, socket: worker.socket)
      try await RaftClient.configureWorkerOnly(request, socket: worker.socket)
      #expect(try await NodeConfiguration.load(path: config) == expected)
      #expect(try await leader.raftStatus().configuration?.voters == [bootstrapNode.uuidString])
      #expect(try await FileSystem.shared.info(forFileAt: workerDirectory.appending("pages")) != nil)

      let leaderJobs = try await leader.context.jobs
      try await leaderJobs.register(Echo.self, queue: "other", maxConcurrent: 1) { input, _ in input }
      let lastVoter = RaftWorkerOnly(group: group, node: leader.node.id, requestID: UUID())
      await #expect(throws: IndraError.self) {
        try await RaftClient.configureWorkerOnly(lastVoter, socket: leader.socket)
      }
      let leaderConfig = try await NodeConfiguration.load(path: leader.context.configurationPath)
      #expect(leaderConfig.services.replicaHosting == .replica(directory: leaderDirectory.string, startup: .bootstrap))

      await worker.stop()
      let restarted = try await Daemon.launch(configurationPath: config, hooks: nil)
      defer { await restarted.stop() }
      let restartedJobs = try await restarted.context.jobs
      try await restartedJobs.register(Echo.self, queue: "work", maxConcurrent: 1) { input, _ in input }
      #expect(restarted.node.id == worker.node.id)
      let replicas = try await restarted.context.receptionist.lookup(RaftService.key)
      #expect(replicas.allSatisfy { $0.id.endpoint != restarted.node.endpoint })
      let reply = try await NodeControl.request(.services, socket: restarted.socket, timeout: .seconds(3))
      guard case .services(let services) = reply else {
        Issue.record("Expected service registrations for the restarted node")
        return
      }
      #expect(services.contains { $0.node.id == worker.node.id && StoreService.isWorkerService($0.registration.key) })

      let job = JobID<Echo>(UUID())
      let options = JobOptions(
        queue: "work", notBefore: .distantPast, maximumAttempts: 1,
        initialRetryDelay: .zero, maximumRetryDelay: .zero)
      var batch = StateBatch()
      try batch.enqueue(job, input: "worker-only", options: options)
      try await leader.context.state.commit(batch, requestID: UUID())
      let deadline = ContinuousClock.now + .seconds(5)
      repeat {
        if case .succeeded("worker-only", attempts: 1) = try await leaderJobs.status(job) { return }
        try await Task.sleep(for: .milliseconds(50))
      } while ContinuousClock.now < deadline
      Issue.record("The restarted worker did not complete the job")
    }
  }

  @Test(.timeLimit(.minutes(2)))
  func workersRecoverCommittedJobsAcrossLeaderAndQuorumLoss() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let storeID = UUID()
      let names = ["a", "b", "c"]
      var replicas: [Daemon] = []
      defer { for replica in replicas.reversed() { await replica.stop() } }
      for name in names {
        let directory = root.appending(name)
        try await FileSystem.shared.createDirectory(
          at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
        let startup: ReplicaStartup = replicas.first.map { .join(bootstrapNode: $0.node.id) } ?? .bootstrap
        let replica = try await Daemon.start(
          name: name, id: UUID(), root: root, seeds: replicas.map(\.address), storeID: storeID,
          hosting: .replica(directory: directory.string, startup: startup), hooks: nil)
        replicas.append(replica)
        if name != names[0] {
          try await replicas[0].waitForRaft(on: replica.node)
          _ = try await replicas[0].forward(.changeMembership(.add(replica.node.id), requestID: UUID()), to: nil)
        }
      }

      let original = replicas[0]
      let jobs = try await original.context.jobs
      let state = try await original.context.state
      let abandoned = JobID<Echo>(UUID())
      let delayed = JobID<Echo>(UUID())
      let queue = "messages"
      let options = JobOptions(
        queue: queue, notBefore: .distantPast, maximumAttempts: 2,
        initialRetryDelay: .zero, maximumRetryDelay: .zero)
      let due = Date.now.addingTimeInterval(8)
      let delayedOptions = JobOptions(
        queue: queue, notBefore: due, maximumAttempts: 1,
        initialRetryDelay: .zero, maximumRetryDelay: .zero)
      let entered = Mutex(false)
      try await jobs.register(Echo.self, queue: queue, maxConcurrent: 1) { input, _ in
        entered.withLock { $0 = true }
        try await Task.sleep(for: .seconds(120))
        return input
      }
      var batch = StateBatch()
      batch.require("message", equals: nil)
      batch.put("message", value: .string("sent"))
      try batch.enqueue(abandoned, input: "recover", options: options)
      try batch.enqueue(delayed, input: "later", options: delayedOptions)
      let requestID = UUID()
      try await state.commit(batch, requestID: requestID)
      let startedBy = ContinuousClock.now + .seconds(10)
      while !entered.withLock({ $0 }), ContinuousClock.now < startedBy { try await Task.sleep(for: .milliseconds(50)) }
      try #require(entered.withLock { $0 })
      try #require(Date.now < due)
      await original.stop()

      let elected = try await replicas[1].waitForStatus(timeout: .seconds(15)) {
        $0.leader != nil && $0.leader != original.node.id.uuidString && $0.configuration?.previousVoters == nil
      }
      let leader = try #require(replicas.first { $0.node.id.uuidString == elected.leader })
      let offline = try #require(replicas.first { $0.node.id != leader.node.id && $0.node.id != original.node.id })
      let newState = try await leader.context.state
      try await newState.commit(batch, requestID: requestID)
      #expect(try await newState.value(for: "message") == .string("sent"))
      await offline.stop()
      let newJobs = try await leader.context.jobs
      let invocations = Mutex<[UUID: UInt32]>([:])
      try await newJobs.register(Echo.self, queue: queue, maxConcurrent: 2) { value, context in
        invocations.withLock { $0[context.jobID] = context.attempt }
        return value
      }

      let wait = max(0, due.timeIntervalSinceNow) + 2
      try await Task.sleep(for: .seconds(wait))
      #expect(invocations.withLock { $0.isEmpty })
      _ = try await leader.waitForStatus(timeout: .seconds(6)) { $0.role != "leader" }

      _ = try await NodeConfiguration.update(path: offline.context.configurationPath) { $0.seeds = [leader.address] }
      let returned = try await Daemon.launch(configurationPath: offline.context.configurationPath, hooks: nil)
      defer { await returned.stop() }
      _ = try await returned.waitForStatus(timeout: .seconds(15)) { $0.leader != nil }
      let finishBy = ContinuousClock.now + .seconds(35)
      repeat {
        if case .succeeded(let first, 2) = try await newJobs.status(abandoned),
          case .succeeded(let second, 1) = try await newJobs.status(delayed)
        {
          #expect(first == "recover" && second == "later")
          #expect(invocations.withLock { $0 } == [abandoned.rawValue: 2, delayed.rawValue: 1])
          let stale = JobMutation.finish(
            jobID: abandoned.rawValue, token: 1, outcome: .permanent(code: "old-worker"),
            observedAt: Int64(Date.now.timeIntervalSince1970 * 1_000))
          #expect(try await returned.forward(.jobMutation(stale, requestID: UUID()), to: nil) == .store(.stale))
          return
        }
        try await Task.sleep(for: .milliseconds(100))
      } while ContinuousClock.now < finishBy
      Issue.record("The recovered worker did not finish both jobs")
    }
  }
}
