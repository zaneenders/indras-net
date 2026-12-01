import Foundation
import IndraNode
import OrderedCollections
import RaftCore
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftForwardingTests {
  @Test func snapshotJoinElectsAnotherLeaderAndPreservesReceipts() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      for name in ["tower-store", "alpha-store", "beta-store", "gamma-store"] {
        try await FileSystem.shared.createDirectory(
          at: root.appending(name), withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let tower = try await Daemon.start(
        name: "tower", id: UUID(), root: root, seeds: [], directory: root.appending("tower-store").string,
        mode: .bootstrap, beforeSnapshotReply: nil)
      defer { await tower.stop() }
      let document = try RaftValue(documentJSON: #"{"details":{"active":true},"items":[1,null,"one"]}"#)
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
        name: "alpha", id: UUID(), root: root, seeds: [tower.address], directory: root.appending("alpha-store").string,
        mode: .discover, beforeSnapshotReply: nil)
      defer { await alpha.stop() }
      let beta = try await Daemon.start(
        name: "beta", id: UUID(), root: root, seeds: [tower.address, alpha.address],
        directory: root.appending("beta-store").string, mode: .discover, beforeSnapshotReply: nil)
      defer { await beta.stop() }
      for replica in [tower, alpha, beta] {
        let status = try await replica.waitForStatus(timeout: .seconds(15)) { $0.voters == 3 }
        #expect(status.snapshotIndex >= snapshotIndex)
      }
      let gamma = try await Daemon.start(
        name: "gamma", id: UUID(), root: root, seeds: [beta.address], directory: root.appending("gamma-store").string,
        mode: .discover, beforeSnapshotReply: nil)
      defer { await gamma.stop() }
      for replica in [tower, alpha, beta, gamma] {
        _ = try await replica.waitForStatus(timeout: .seconds(15)) { $0.voters == 4 && $0.configuration?.previousVoters == nil }
      }
      let peer = beta.node.id.uuidString
      let group = tower.node.id.uuidString
      let recent = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .log(before: nil)), socket: alpha.socket)
      guard case .log(let page) = recent else { Issue.record("Expected beta’s log"); return }
      #expect(page.compactedThrough == snapshotIndex)
      #expect(page.entries.count == RaftHost.inspectionPageSize)
      let cursor = try #require(page.olderBefore)
      let older = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .log(before: cursor)), socket: alpha.socket)
      guard case .log(let previous) = older else { Issue.record("Expected older log entries"); return }
      #expect(previous.entries.first?.index == cursor - 1)
      #expect((page.entries + previous.entries).contains {
        $0.operation == .put(key: "new-\(RaftHost.inspectionPageSize)", value: .string("after snapshot"))
      })
      let saved = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .snapshot(cursor: nil)), socket: alpha.socket)
      guard case .snapshot(let snapshot?) = saved else { Issue.record("Expected beta’s snapshot"); return }
      #expect(snapshot.index == snapshotIndex)
      #expect(snapshot.valueCount == Int(RaftHost.snapshotInterval))
      #expect(snapshot.receiptCount == Int(snapshotIndex))
      #expect(snapshot.values.contains { $0.key == "initial" && $0.value == document })
      #expect(snapshot.values.contains { $0.key == "key-1" && $0.value == .string("rewrite-\(snapshotIndex - 1)") })
      let nextCursor = try #require(snapshot.nextCursor)
      let later = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .snapshot(cursor: nextCursor)), socket: alpha.socket)
      guard case .snapshot(let more?) = later else {
        Issue.record("Expected more snapshot values")
        return
      }
      #expect(more.cursor == nextCursor)
      #expect(more.offset == snapshot.values.count)
      let firstAgain = try await RaftClient.inspect(
        RaftInspection(peer: peer, group: group, query: .snapshot(cursor: snapshot.cursor)), socket: alpha.socket)
      #expect(firstAgain == saved)
      #expect(Set(snapshot.values.map(\.key)).isDisjoint(with: more.values.map(\.key)))
      await tower.stop()
      _ = try await alpha.waitForStatus(timeout: .seconds(15)) { $0.leader != nil && $0.leader != tower.node.id.uuidString }

      #expect(try await beta.forward(.get(key: "initial"), to: nil) == .value(document))
      #expect(try await beta.forward(.get(key: "key-1"), to: nil) == .value(.string("rewrite-\(snapshotIndex - 1)")))
      _ = try await beta.forward(.put(key: "initial", value: .string("after failover"), requestID: UUID()), to: nil)
      #expect(try await beta.forward(original, to: nil) == receipt)
      #expect(try await alpha.forward(.get(key: "initial"), to: nil) == .value(.string("after failover")))
    }
  }

  @Test func heartbeatsKeepQuorumWhileASnapshotChunkReplyIsPending() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let leaderID = UUID()
      let followerID = UUID()
      let group = leaderID.uuidString
      let initial = ClusterMembership(voters: [group], oldVoters: nil, readers: [], retiredVoters: [])
      let membership = ClusterMembership(
        voters: [group, followerID.uuidString, UUID().uuidString], oldVoters: nil, readers: [], retiredVoters: [])
      let leaderDirectory = root.appending("leader-store")
      let followerDirectory = root.appending("follower-store")
      let boundary = RaftSnapshotFile.Boundary(index: 10, term: 1, membership: membership)
      let oldBoundary = RaftSnapshotFile.Boundary(index: 5, term: 1, membership: membership)
      try await Self.seedSnapshot(
        in: leaderDirectory, node: group, boundary: boundary, initial: initial, valueCount: 4)
      try await Self.seedSnapshot(
        in: followerDirectory, node: followerID.uuidString, boundary: oldBoundary, initial: initial, valueCount: 0)

      let leader = try await Daemon.start(
        name: "leader", id: leaderID, root: root, seeds: [], directory: leaderDirectory.string,
        mode: .bootstrap, beforeSnapshotReply: nil)
      defer { await leader.stop() }
      let (chunks, resume, beforeSnapshotReply) = Self.pauseFirstSnapshotReply()
      let follower = try await Daemon.start(
        name: "follower", id: followerID, root: root, seeds: [leader.address], directory: followerDirectory.string,
        mode: .bootstrap, beforeSnapshotReply: beforeSnapshotReply)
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

      await follower.stop()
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
      let initial = ClusterMembership(voters: [group], oldVoters: nil, readers: [], retiredVoters: [])
      let voters = OrderedSet(replicas.map(\.id.uuidString))
      let membership = ClusterMembership(voters: voters, oldVoters: nil, readers: [], retiredVoters: [])
      let boundary = RaftSnapshotFile.Boundary(index: 4_096, term: 1, membership: membership)
      try await withThrowingTaskGroup(of: Void.self) { tasks in
        for replica in replicas {
          tasks.addTask {
            try await Self.seedSnapshot(
              in: replica.directory, node: replica.id.uuidString, boundary: boundary, initial: initial,
              valueCount: 3_250)
          }
        }
        try await tasks.waitForAll()
      }

      var running: [Daemon] = []
      defer { for daemon in running.reversed() { await daemon.stop() } }
      for replica in replicas {
        let daemon = try await Daemon.start(
          name: replica.name, id: replica.id, root: root, seeds: running.map(\.address),
          directory: replica.directory.string, mode: .bootstrap, beforeSnapshotReply: nil)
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
          key: "offline-writes", value: .string(String(index)), group: group, requestID: UUID(), socket: leader.socket)
      }
      let compacted = try await leader.waitForStatus(timeout: .seconds(15)) {
        $0.snapshotIndex > oldStatus.appliedIndex
      }
      try #require(compacted.term == elected.term)
      try #require(compacted.role == "leader")

      let (chunks, resume, beforeSnapshotReply) = Self.pauseFirstSnapshotReply()
      let returned = try await Daemon.start(
        name: offline.node.name, id: offline.node.id, root: root, seeds: [leader.address, otherVoters[1].address],
        directory: offlineDirectory.string, mode: .bootstrap, beforeSnapshotReply: beforeSnapshotReply)
      defer {
        resume.finish()
        await returned.stop()
      }
      let firstChunk = try await Self.waitForSnapshotChunk(chunks)
      let beforeTransferWrite = latest
      latest = try await RaftClient.put(
        key: "while-streaming", value: .string("committed"), group: group, requestID: UUID(), socket: leader.socket)
      resume.finish()
      #expect(latest > beforeTransferWrite)
      #expect(firstChunk.lastIncludedIndex == compacted.snapshotIndex)
      #expect(firstChunk.totalLength > 32 * 1_024 * 1_024)
      #expect(firstChunk.term == elected.term)

      let tailKey = "catch-up-tail"
      let tailCount = 12
      for index in 0..<tailCount {
        latest = try await RaftClient.put(
          key: tailKey, value: .string(String(index)), group: group, requestID: UUID(), socket: leader.socket)
      }
      let caughtUp = try await returned.waitForStatus(timeout: .seconds(45)) { $0.appliedIndex >= latest }
      #expect(caughtUp.snapshotIndex == compacted.snapshotIndex)
      #expect(caughtUp.term == elected.term)
      #expect(caughtUp.leader == elected.leader)
      #expect(caughtUp.voters == voters.count)
      let leaderStatus = try await leader.raftStatus()
      #expect(leaderStatus.term == elected.term)
      #expect(leaderStatus.role == "leader")

      let reply = try await RaftClient.inspect(
        RaftInspection(peer: returned.node.id.uuidString, group: group, query: .log(before: nil)),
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
        in: offlineDirectory, node: returned.node.id.uuidString, cluster: Daemon.cluster)
      defer { try? await recovered.close() }
      #expect(try await recovered.value(for: "offline-writes") == .string(String(RaftHost.snapshotInterval - 1)))
      #expect(try await recovered.value(for: "while-streaming") == .string("committed"))
      #expect(try await recovered.value(for: tailKey) == tailValue)
    }
  }

  private static func seedSnapshot(
    in directory: FilePath, node: String, boundary: RaftSnapshotFile.Boundary, initial: ClusterMembership,
    valueCount: Int
  ) async throws {
    try await FileSystem.shared.createDirectory(
      at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
    let storage = try await RaftStorage.open(in: directory, node: node, cluster: Daemon.cluster)
    defer { try? await storage.close() }
    let previous = try await storage.load().state
    let draft = try await storage.createSnapshotDraft()
    var writer = RaftSnapshotFile.Writer(draft: draft)
    try await writer.write(boundary)
    // Control characters expand in the JSON snapshot while each value fits a B-tree record.
    let value = RaftValue.string(String(repeating: "\u{0001}", count: 1_750))
    for index in 0..<valueCount {
      try await writer.write(RaftSnapshotValue(key: "seed-\(index)", value: value))
    }
    let image = try await writer.finish(values: valueCount, receipts: 0)
    try await storage.sealSnapshotDraft(draft)
    let file = try await storage.withSnapshotHandle(image) { try await RaftSnapshotFile.read(image, from: $0) }
    let state = PersistentState(
      currentTerm: boundary.term, votedFor: nil, log: [LogEntry(term: boundary.term, membership: boundary.membership)],
      commitIndex: boundary.index, logBaseIndex: boundary.index, snapshot: boundary.consensusSnapshot,
      initialMembership: initial)
    try await storage.persist(state, replacing: previous, snapshot: .install(file), beforeCommit: nil)
  }

  private static func pauseFirstSnapshotReply() -> (
    AsyncStream<InstallSnapshot.Args>, AsyncStream<Void>.Continuation, RaftService.SnapshotReplyHook
  ) {
    let (chunks, signalChunk) = AsyncStream<InstallSnapshot.Args>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let (release, resume) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let paused = Mutex(false)
    return (chunks, resume, { request, reply in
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
    })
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

  @Test func clientDaemonForwardsWithoutHostingRaft() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let store = root.appending("store")
      try await FileSystem.shared.createDirectory(
        at: store, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let host = try await Daemon.start(
        name: "host", id: UUID(), root: root, seeds: [], directory: store.string,
        mode: .bootstrap, beforeSnapshotReply: nil)
      defer { await host.stop() }
      let client = try await Daemon.start(
        name: "client", id: UUID(), root: root, seeds: [host.address], directory: nil,
        mode: .bootstrap, beforeSnapshotReply: nil)
      defer { await client.stop() }
      try await client.waitForRaft(on: host.node)

      let id = UUID()
      let put = RaftRequest.put(key: "example", value: .string("first"), requestID: id)
      let committed = RaftReply.applied(RaftWriteResult(requestID: id, index: 1, removed: nil))
      #expect(try await RaftClient.put(
        key: "example", value: .string("first"), group: host.node.id.uuidString, requestID: id, socket: client.socket) == 1)
      #expect(try await client.forward(put, to: "host") == committed)
      #expect(try await client.forward(put, to: host.node.id.uuidString.lowercased()) == committed)
      #expect(try await client.forward(.get(key: "example"), to: "host") == .value(.string("first")))
      #expect(try await RaftClient.inspect(
        RaftInspection(peer: host.node.id.uuidString, group: host.node.id.uuidString, query: .snapshot(cursor: nil)),
        socket: client.socket) == .snapshot(nil))
      #expect(try await NodeControl.command(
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

  private struct Daemon: Sendable {
    static let cluster = "raft-forward-test"

    let node: NodeIdentity
    let socket: String
    let task: Task<Void, any Error>

    var address: PeerAddress { PeerAddress(host: node.endpoint.host, port: node.endpoint.port) }

    static func start(
      name: String, id: UUID, root: FilePath, seeds: [PeerAddress], directory: String?, mode: RaftStartMode,
      beforeSnapshotReply: RaftService.SnapshotReplyHook?
    ) async throws -> Self {
      let config = root.appending("\(name).json").string
      let socket = root.appending("run").appending("\(name).sock").string
      try await NodeConfiguration(
        version: 1, id: id, name: name, cluster: cluster, listenHost: "127.0.0.1",
        advertisedHost: "127.0.0.1", port: 0, seeds: seeds, probeIntervalMilliseconds: 200,
        requestTimeoutMilliseconds: 1000
      ).save(path: config, overwrite: true)
      let (events, ready) = AsyncThrowingStream<NodeStatus, any Error>.makeStream(bufferingPolicy: .bufferingNewest(1))
      let task = Task {
        do {
          try await runNode(
            configurationPath: config, socket: socket,
            services: [RaftService.installer(directory: directory, mode: mode, beforeSnapshotReply: beforeSnapshotReply)]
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
        let status = try #require(try await iterator.next())
        return Self(node: status.node, socket: socket, task: task)
      } catch {
        task.cancel()
        _ = await task.result
        throw error
      }
    }

    func forward(_ request: RaftRequest, to peer: String?) async throws -> RaftReply {
      try await NodeControl.command(
        RaftForward.commandName, input: RaftForward(peer: peer, group: nil, request: request), returning: RaftReply.self,
        socket: socket, timeout: .seconds(3))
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
        "\(node.name) did not reach the expected Raft state. Last observed status was \(String(describing: lastStatus))")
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
