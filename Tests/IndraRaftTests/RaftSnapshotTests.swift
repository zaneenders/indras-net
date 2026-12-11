import BTree
import Foundation
import NIOCore
import OrderedCollections
import RaftCore
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct RaftSnapshotTests {
  enum SnapshotContact: CaseIterable, Sendable {
    case heartbeatDuringInstall, heartbeatAfterInstall, higherTermVote, noContact
  }

  @Test(arguments: SnapshotContact.allCases)
  func slowSnapshotInstallRearmsTheVotersElectionTimer(contact: SnapshotContact) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let followerDirectory = root.appending("follower")
      try await FileSystem.shared.createDirectory(
        at: followerDirectory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let source = try await RaftStorage.open(in: root, node: "leader", cluster: "test", storeID: "leader")
      defer { try? await source.close() }
      let membership = ClusterMembership(
        voters: ["leader", "follower", "peer"], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let boundary = RaftSnapshotFile.Boundary(index: 20, term: 7, membership: membership)
      let draft = try await source.createSnapshotDraft()
      var writer = RaftSnapshotFile.Writer(draft: draft)
      try await writer.writeBoundary(boundary, version: RaftSnapshotFile.formatVersion)
      let image = try await writer.finish(values: 0, receipts: 0, blobs: 0, stateGeneration: 0, catalogGeneration: 0)
      try await source.sealSnapshotDraft(draft)
      let data = try await source.withSnapshotHandle(image) { file in
        let chunk = try await file.readChunk(fromAbsoluteOffset: 0, length: .bytes(image.length))
        return Data(chunk.readableBytesView)
      }

      let system = try await TCPActorSystem(
        host: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0,
        callTimeout: .seconds(1), connectTimeout: .seconds(1))
      defer { await system.shutdown() }
      let identity = NodeIdentity(id: UUID(), name: "follower", endpoint: system.endpoint, build: nil)
      let receptionist = Receptionist(system: system, cluster: "test", node: identity)
      defer { await receptionist.shutdown() }
      let (publication, publishing) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      let follower = try await RaftHost.open(
        in: followerDirectory, node: "follower", cluster: "test", storeID: "leader", mode: .join("leader"),
        beforeSnapshotCommit: {
          publishing.yield(())
          publishing.finish()
          // Hold the transition past the maximum election timeout of 1.5 seconds.
          try await Task.sleep(for: .seconds(2))
        })
      defer { await follower.stop() }
      await follower.start(
        transport: RaftTransport(receptionist: receptionist, system: system, cluster: "test", storeID: "leader"))
      let request = InstallSnapshot.Args(
        term: boundary.term, rpcId: 1, leaderId: "leader", lastIncludedIndex: boundary.index,
        lastIncludedTerm: boundary.term, offset: 0, totalLength: UInt64(image.length), checksum: image.checksum,
        data: data)
      let heartbeat = AppendEntries.Args(
        term: boundary.term, leaderId: "leader", prevLogIndex: boundary.index, prevLogTerm: boundary.term,
        entries: [], leaderCommit: boundary.index, rpcId: 2, traceHeaders: [:])
      async let install: InstallSnapshot.Reply = {
        defer { publishing.finish() }
        return try await follower.install(request, now: { .now })
      }()
      if contact == .heartbeatDuringInstall {
        var iterator = publication.makeAsyncIterator()
        try #require(await iterator.next() != nil)
        let reply = try await follower.append(heartbeat, bodies: [])
        #expect(!reply.success)
        #expect(reply.term == boundary.term)
        #expect(reply.rpcId == heartbeat.rpcId)
      }
      let installed = try await install
      try #require(installed.installed)
      guard case .status(let installedStatus) = try await follower.execute(.status) else {
        Issue.record("Expected follower status after snapshot installation")
        return
      }
      #expect(installedStatus.term == boundary.term)
      #expect(installedStatus.voters == membership.voters.count)
      switch contact {
      case .heartbeatDuringInstall, .heartbeatAfterInstall:
        let reply = try await follower.append(heartbeat.withRPCId(3, traceHeaders: [:]), bodies: [])
        #expect(reply.success)
        #expect(reply.term == boundary.term)
      case .higherTermVote:
        let request = RequestVote.Args(
          term: boundary.term + 1, candidateId: "peer", lastLogIndex: boundary.index, lastLogTerm: boundary.term)
        #expect(try await follower.vote(request) == RequestVote.Reply(granted: true, term: request.term))
      case .noContact:
        let deadline = ContinuousClock.now + .seconds(5)
        while ContinuousClock.now < deadline {
          if case .status(let status) = try await follower.execute(.status), status.role == "candidate" {
            #expect(status.term == boundary.term + 1)
            return
          }
          try await Task.sleep(for: .milliseconds(25))
        }
        Issue.record("Expected an election after the renewed timer expired")
      }
    }
  }

  @Test func incomingSnapshotsRequireDiskSpaceAndExpireAfterTheirLastWrite() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let follower = try await RaftHost.open(
        in: directory, node: "follower", cluster: "test", storeID: "leader", mode: .join("leader"),
        beforeSnapshotCommit: nil)
      defer { await follower.stop() }

      func chunk(offset: UInt64, length: UInt64) -> InstallSnapshot.Args {
        InstallSnapshot.Args(
          term: 2, rpcId: 1, leaderId: "leader", lastIncludedIndex: 20, lastIncludedTerm: 2,
          offset: offset, totalLength: length, checksum: Data(repeating: 0, count: 32), data: Data([1]))
      }
      let rejectedAt = ContinuousClock.now
      await #expect(throws: RaftServiceError.insufficientSnapshotSpace) {
        try await follower.install(chunk(offset: 0, length: UInt64(Int64.max)), now: { rejectedAt })
      }
      let first = chunk(offset: 0, length: 3)
      await #expect(throws: RaftServiceError.insufficientSnapshotSpace) {
        try await follower.install(first, now: { rejectedAt })
      }
      let start = rejectedAt + RaftHost.snapshotRetryDelay
      #expect(try await follower.install(first, now: { start }).nextOffset == 1)
      #expect(
        try await follower.install(
          chunk(offset: 1, length: 3), now: { start + .seconds(30) }
        ).nextOffset == 2)
      #expect(try await follower.install(first, now: { start + .seconds(70) }).nextOffset == 2)
      #expect(
        try await follower.install(
          chunk(offset: 2, length: 3), now: { start + .seconds(90) }
        ).nextOffset == 0)
      #expect(try await follower.install(first, now: { start + .seconds(90) }).nextOffset == 1)
    }
  }

  @Test func installsAndReopensASnapshotLargerThan32MiB() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let sourceDirectory = root.appending("source")
      let followerDirectory = root.appending("follower")
      for directory in [sourceDirectory, followerDirectory] {
        try await FileSystem.shared.createDirectory(
          at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      }
      let storage = try await RaftStorage.open(in: sourceDirectory, node: "leader", cluster: "test", storeID: "leader")
      defer { try? await storage.close() }
      let follower = try await RaftHost.open(
        in: followerDirectory, node: "follower", cluster: "test", storeID: "leader", mode: .join("leader"),
        beforeSnapshotCommit: nil)
      defer { await follower.stop() }

      // These UUIDs exceed both the old membership-count limit and the old single-frame header.
      let retired = OrderedSet((0..<2_000).map { _ in UUID().uuidString })
      let membership = ClusterMembership(
        voters: ["leader"], oldVoters: nil, readers: ["follower"], retiredVoters: retired, operation: nil)
      let boundary = RaftSnapshotFile.Boundary(index: 20, term: 2, membership: membership)
      let draft = try await storage.createSnapshotDraft()
      var writer = RaftSnapshotFile.Writer(draft: draft)
      try await writer.writeBoundary(boundary, version: RaftSnapshotFile.formatVersion)
      // JSON escaping makes the snapshot exceed 32 MiB while every value fits a B-tree record.
      let value = RaftValue.string(String(repeating: "\u{0001}", count: 1_750))
      let valueCount = 3_250
      for index in 0..<(valueCount - 1) {
        try await writer.write(RaftSnapshotValue(key: "key-\(index)", value: value))
      }
      let last = RaftSnapshotValue(key: "key-\(valueCount - 1)", value: value)
      let cursor = RaftSnapshotCursor(index: boundary.index, byteOffset: writer.offset, recordOffset: valueCount - 1)
      try await writer.write(last)
      let requestID = UUID()
      let receipt = RaftReceipt(digest: Data(repeating: 1, count: 32), index: 1, removed: false, outcome: nil)
      try await writer.write(RaftSnapshotFile.Receipt(id: requestID, result: receipt))
      let image = try await writer.finish(
        values: valueCount, receipts: 1, blobs: 0, stateGeneration: 0, catalogGeneration: 0)
      try await storage.sealSnapshotDraft(draft)
      try #require(image.length > 32 * 1024 * 1024)

      let corrupt = InstallSnapshot.Args(
        term: 2, rpcId: 1, leaderId: "leader", lastIncludedIndex: boundary.index, lastIncludedTerm: boundary.term,
        offset: 0, totalLength: 1, checksum: Data(repeating: 0, count: 32), data: Data([1]))
      await #expect(throws: RaftServiceError.invalidState) {
        try await follower.install(corrupt, now: { .now })
      }
      #expect(try await follower.inspectSnapshot(cursor: nil) == nil)

      try await storage.withSnapshotHandle(image) { file in
        var offset: Int64 = 0
        while offset < image.length {
          let size = min(Int64(RaftTransport.snapshotChunkBytes), image.length - offset)
          let chunk = try await file.readChunk(fromAbsoluteOffset: offset, length: .bytes(size))
          let request = InstallSnapshot.Args(
            term: 2, rpcId: 2, leaderId: "leader", lastIncludedIndex: boundary.index, lastIncludedTerm: boundary.term,
            offset: UInt64(offset), totalLength: UInt64(image.length), checksum: image.checksum,
            data: Data(chunk.readableBytesView))
          let reply = try await follower.install(request, now: { .now })
          try #require(reply.nextOffset == UInt64(offset + size))
          if offset == 0 { try #require(try await follower.install(request, now: { .now }) == reply) }
          offset += size
          try #require(reply.installed == (offset == image.length))
        }
      }
      let page = try #require(try await follower.inspectSnapshot(cursor: cursor))
      #expect(page.values == [last])
      #expect(page.receiptCount == 1)
      #expect(page.nextCursor == nil)
      let stale = RaftSnapshotCursor(
        index: boundary.index - 1, byteOffset: cursor.byteOffset, recordOffset: cursor.recordOffset)
      await #expect(throws: RaftServiceError.snapshotChanged) { try await follower.inspectSnapshot(cursor: stale) }
      let invalid = RaftSnapshotCursor(index: boundary.index, byteOffset: Int64.max, recordOffset: cursor.recordOffset)
      await #expect(throws: RaftServiceError.invalidState) { try await follower.inspectSnapshot(cursor: invalid) }
      await follower.stop()

      let reopened = try await RaftStorage.open(
        in: followerDirectory, node: "follower", cluster: "test", storeID: "leader")
      defer { try? await reopened.close() }
      let loaded = try await reopened.load()
      #expect(loaded.state.logBaseIndex == boundary.index)
      #expect(loaded.applied == boundary.index)
      #expect(loaded.snapshot?.image.checksum == image.checksum)
      #expect(loaded.state.snapshot?.membership == membership)
      let retiredPeer = try #require(retired.first)
      guard case .retiredVoter = try await reopened.tree.value(for: "retiredVoter", sortKey: retiredPeer) else {
        Issue.record("Missing installed voter retirement")
        return
      }
      #expect(try await reopened.value(for: "key-0") == value)
      let saved = try #require(try await reopened.receipt(for: requestID))
      #expect(saved.digest == receipt.digest)
      #expect(saved.index == receipt.index)
      #expect(saved.removed == receipt.removed)
    }
  }

  @Test func rejectsAnUnsupportedSnapshotVersion() async throws {
    struct Header: Encodable {
      let version: Int
      let index: UInt64
      let term: UInt64
      let membership: ClusterMembership
      let retiredVoterCount: Int
    }
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let storage = try await RaftStorage.open(in: directory, node: "leader", cluster: "test", storeID: "leader")
      defer { try? await storage.close() }
      let membership = ClusterMembership(
        voters: ["leader"], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let draft = try await storage.createSnapshotDraft()
      var writer = RaftSnapshotFile.Writer(draft: draft)
      try await writer.write(Header(version: 2, index: 1, term: 1, membership: membership, retiredVoterCount: 0))
      let image = try await writer.finish(values: 0, receipts: 0, blobs: 0, stateGeneration: 0, catalogGeneration: 0)
      try await storage.sealSnapshotDraft(draft)
      await #expect(throws: RaftServiceError.invalidState) {
        try await storage.withSnapshotHandle(image) { file in
          try await RaftSnapshotFile.read(image, from: file, version: RaftSnapshotFile.formatVersion)
        }
      }
      let report = try await UpgradePreflight.check(
        current: .current, target: .current,
        snapshots: [directory.appending(RaftSnapshotFile.namePrefix + image.id.uuidString).string])
      #expect(report.snapshots.first?.formatVersion == 2)
      #expect(!report.compatible)
    }
  }
}
