import BTree
import Foundation
import NIOCore
import OrderedCollections
import RaftCore
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraNode
@testable import IndraRaft

#if canImport(Darwin)
import Darwin
#elseif canImport(Musl)
import Musl
#else
import Glibc
#endif

struct RaftSnapshotSpaceTests {
  @Test(arguments: [false, true])
  func handlesDiskExhaustionDuringSnapshotPublication(uncertain: Bool) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let replica = root.appending("replica")
      try await FileSystem.shared.createDirectory(
        at: replica, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let source = try await RaftStorage.open(in: root, node: "leader", cluster: "test")
      defer { try? await source.close() }
      let old = try await Self.snapshotRequest(in: source, index: 1, value: "old")
      let new = try await Self.snapshotRequest(in: source, index: 2, value: "new")
      let attempts = Mutex(0)
      let cause = DiskBTreeError.IOFailure.posix(errno: ENOSPC)
      let failure = uncertain ? DiskBTreeError.recoveryRequired(cause: cause) : .io(cause: cause)
      let follower = try await RaftHost.open(
        in: replica, node: "follower", cluster: "test", mode: .join("leader"), beforeSnapshotCommit: {
          let attempt = attempts.withLock { count in
            count += 1
            return count
          }
          if attempt == 2 { throw failure }
        })
      defer { await follower.stop() }
      let now = ContinuousClock.now
      try #require(try await follower.install(old, now: { now }).installed)
      let oldPage = try #require(try await follower.inspectSnapshot(cursor: nil))

      if uncertain {
        await #expect(throws: failure) { try await follower.install(new, now: { now }) }
        await #expect(throws: RaftServiceError.stopped) { try await follower.execute(.status) }
        #expect(try await snapshotNames(in: replica).count == 2)
        return
      }

      await #expect(throws: RaftServiceError.insufficientSnapshotSpace) { try await follower.install(new, now: { now }) }
      #expect(try await follower.inspectSnapshot(cursor: nil) == oldPage)
      #expect(try await snapshotNames(in: replica).count == 1)
      let heartbeat = AppendEntries.Args(
        term: old.term, leaderId: old.leaderId, prevLogIndex: old.lastIncludedIndex, prevLogTerm: old.lastIncludedTerm,
        entries: [], leaderCommit: old.lastIncludedIndex, rpcId: 3, traceHeaders: [:])
      #expect(try await follower.append(heartbeat).success)
      await #expect(throws: RaftServiceError.insufficientSnapshotSpace) {
        try await follower.install(new, now: { now + RaftHost.snapshotRetryDelay - .milliseconds(1) })
      }
      #expect(attempts.withLock { $0 } == 2)

      let retry = try await follower.install(new, now: { now + RaftHost.snapshotRetryDelay })
      #expect(retry.installed)
      #expect(attempts.withLock { $0 } == 3)
      let installed = try #require(try await follower.inspectSnapshot(cursor: nil))
      #expect(installed.index == new.lastIncludedIndex)
      #expect(installed.values == [RaftSnapshotValue(key: "key", value: .string("new"))])
      #expect(try await snapshotNames(in: replica).count == 1)
    }
  }

  @Test func localCompactionRetriesAfterBackoffWithoutStoppingTheReplica() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let attempts = Mutex<[ContinuousClock.Instant]>([])
      let host = try await RaftHost.open(
        in: directory, node: "leader", cluster: "test", mode: .bootstrap, beforeSnapshotCommit: {
          let count = attempts.withLock { times in
            times.append(.now)
            return times.count
          }
          if count == 1 { throw DiskBTreeError.io(cause: .posix(errno: EDQUOT)) }
        })
      defer { await host.stop() }
      for index in 0..<RaftHost.snapshotInterval {
        _ = try await host.execute(.put(key: "key", value: .string(String(index)), requestID: UUID()))
      }
      let firstAttemptDeadline = ContinuousClock.now + .seconds(5)
      while attempts.withLock({ $0.isEmpty }), ContinuousClock.now < firstAttemptDeadline {
        try await Task.sleep(for: .milliseconds(25))
      }
      let first = try #require(attempts.withLock { $0.first })
      #expect(try await host.inspectSnapshot(cursor: nil) == nil)
      #expect(try await snapshotNames(in: directory).isEmpty)
      #expect(try await host.execute(.get(key: "key")) == .value(.string(String(RaftHost.snapshotInterval - 1))))
      let requestID = UUID()
      let nextIndex = RaftHost.snapshotInterval + 1
      let write = try await host.execute(.put(key: "key", value: .string("continued"), requestID: requestID))
      #expect(write == .applied(RaftWriteResult(requestID: requestID, index: nextIndex, removed: nil)))

      let system = try await TCPActorSystem(
        host: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0,
        callTimeout: .seconds(1), connectTimeout: .seconds(1))
      defer { await system.shutdown() }
      let identity = NodeIdentity(id: UUID(), name: "leader", endpoint: system.endpoint, build: nil)
      let receptionist = Receptionist(system: system, cluster: "test", node: identity)
      defer { await receptionist.shutdown() }
      await host.start(transport: RaftTransport(receptionist: receptionist, system: system, cluster: "test"))
      let deadline = ContinuousClock.now + RaftHost.snapshotRetryDelay + .seconds(5)
      while ContinuousClock.now < deadline {
        if let snapshot = try await host.inspectSnapshot(cursor: nil) {
          #expect(snapshot.index == nextIndex)
          #expect(snapshot.values == [RaftSnapshotValue(key: "key", value: .string("continued"))])
          let second = try #require(attempts.withLock { $0.last })
          #expect(second - first >= RaftHost.snapshotRetryDelay)
          #expect(attempts.withLock { $0.count } == 2)
          #expect(try await snapshotNames(in: directory).count == 1)
          return
        }
        try await Task.sleep(for: .milliseconds(25))
      }
      Issue.record("Expected automatic compaction retry after the disk-space backoff")
    }
  }

  private static func snapshotRequest(in storage: RaftStorage, index: LogIndex, value: String) async throws
    -> InstallSnapshot.Args
  {
    let membership = ClusterMembership(voters: ["leader"], oldVoters: nil, readers: ["follower"], retiredVoters: [])
    let boundary = RaftSnapshotFile.Boundary(index: index, term: 1, membership: membership)
    let draft = try await storage.createSnapshotDraft()
    var writer = RaftSnapshotFile.Writer(draft: draft)
    try await writer.write(boundary)
    try await writer.write(RaftSnapshotValue(key: "key", value: .string(value)))
    let image = try await writer.finish(values: 1, receipts: 0)
    try await storage.sealSnapshotDraft(draft)
    return try await storage.withSnapshotHandle(image) { file in
      let chunk = try await file.readChunk(fromAbsoluteOffset: 0, length: .bytes(image.length))
      return InstallSnapshot.Args(
        term: boundary.term, rpcId: index, leaderId: "leader", lastIncludedIndex: index,
        lastIncludedTerm: boundary.term, offset: 0, totalLength: UInt64(image.length), checksum: image.checksum,
        data: Data(chunk.readableBytesView))
    }
  }
}
