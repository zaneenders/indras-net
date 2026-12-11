import BTree
import Foundation
import IndraRuntime
import OrderedCollections
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftUpgradeTests {
  @Test func upgradesACompactedReplicaAndPreservesItsSnapshotAndLogSuffix() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let fixture = try await LegacyReplica(directory: directory, validJob: true)
      let config = fixture.configuration
      let lock = try await RaftStorage.lockDirectory(directory)
      await #expect(throws: RaftServiceError.storeInUse) { try await RaftUpgrade.replica(config) }
      try await lock.close()
      var wrong = config
      wrong.id = UUID()
      await #expect(throws: RaftServiceError.wrongReplica) { try await RaftUpgrade.replica(wrong) }
      #expect(try await RaftSnapshotFile.inspectFormat(at: directory.appending(fixture.image.name)) == 6)

      #expect(try await RaftUpgrade.replica(config))
      #expect(try await !RaftUpgrade.replica(config))
      let storage = try await RaftStorage.open(
        in: directory, node: config.id.uuidString, cluster: config.cluster, storeID: config.storeID.uuidString)
      defer { try? await storage.close() }
      let loaded = try await storage.load()
      let snapshot = try #require(loaded.snapshot)
      #expect(loaded.applied == 2)
      #expect(loaded.state.logBaseIndex == 1)
      #expect(loaded.state.log.last?.isNoOp == true)
      #expect(try await storage.values(for: ["example"]) == ["example": .string("saved")])
      #expect(try await storage.receipt(for: fixture.receipt)?.outcome == .accepted)
      #expect(try await storage.job(fixture.job.id)?.submission == fixture.job)
      #expect(try await RaftSnapshotFile.inspectFormat(at: directory.appending(snapshot.image.name)) == 7)
      try await storage.withSnapshotHandle(snapshot.image) { file in
        var reader = try await snapshot.readEntries(from: file, version: RaftSnapshotFile.formatVersion)
        #expect(try await reader.read(RaftSnapshotValue.self) == .init(key: "example", value: .string("saved")))
        #expect(try await reader.read(RaftSnapshotFile.Receipt.self).id == fixture.receipt)
        #expect(try await reader.read(BlobReplicas.self).nodeIDs == [config.id])
        let submission = try await reader.read(JobSnapshotRow.self)
        guard case .submission(let job) = submission.row else {
          Issue.record("Expected the durable job submission.")
          return
        }
        #expect(job == fixture.job)
        #expect(reader.isAtEnd)
      }
    }
  }

  @Test func invalidLegacyJobDoesNotPublishTheNewSchema() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let fixture = try await LegacyReplica(directory: directory, validJob: false)
      let manifest = directory.appending("manifest")
      let original = try await [UInt8](contentsOf: manifest, maximumSizeAllowed: .kibibytes(4))
      await #expect(throws: RaftServiceError.invalidState) {
        try await RaftUpgrade.replica(fixture.configuration)
      }
      #expect(try await [UInt8](contentsOf: manifest, maximumSizeAllowed: .kibibytes(4)) == original)
      #expect(try await RaftSnapshotFile.inspectFormat(at: directory.appending(fixture.image.name)) == 6)
      _ = try await LegacyReplica.Tree.open(in: directory)
    }
  }

  private struct LegacyReplica {
    struct Record: DiskBTreeValue {
      static let diskSchemaID = "indras:raft-service:v3"
      let diskRepresentation: RaftStorage.Record
    }

    typealias Tree = DiskBTree<String, String, Record>
    let configuration: NodeConfiguration
    let image: RaftSnapshotFile.Image
    let job: JobSubmission
    let receipt: UUID

    init(directory: FilePath, validJob: Bool) async throws {
      let config = NodeConfiguration(
        id: UUID(), name: "replica", cluster: "upgrade-test", storeID: UUID(),
        services: .init(
          replicaHosting: .replica(directory: directory.string, startup: .bootstrap),
          blobDirectory: nil, setuDirectory: nil),
        controlSocket: directory.appending("test.sock").string, listenHost: "127.0.0.1", advertisedHost: "127.0.0.1",
        port: 0, seeds: [], probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500)
      let membership = ClusterMembership(
        voters: [config.id.uuidString], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      let submission = JobSubmission(
        id: UUID(), queue: "repeats", name: "repeat-tasks", version: 1, input: Data(), notBefore: 10_000,
        maximumAttempts: 3, initialRetryDelayMilliseconds: 100, maximumRetryDelayMilliseconds: 400,
        attemptPolicy: .fixedTimeout(milliseconds: 500))
      let jobKey = validJob ? submission.id.uuidString : UUID().uuidString
      let receiptID = UUID()
      let receipt = RaftReceipt(digest: Data(repeating: 1, count: 32), index: 1, removed: nil, outcome: .accepted)
      let blob = try BlobRef(
        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", byteCount: 0)
      let snapshotID = UUID()
      let image = try await FileSystem.shared.withFileHandle(
        forReadingAndWritingAt: directory.appending(RaftSnapshotFile.namePrefix + snapshotID.uuidString),
        options: .newFile(replaceExisting: false, permissions: .ownerReadWrite)
      ) { file in
        var writer = RaftSnapshotFile.Writer(draft: .init(id: snapshotID, file: file))
        try await writer.writeBoundary(.init(index: 1, term: 1, membership: membership), version: 6)
        try await writer.write(RaftSnapshotValue(key: "example", value: .string("saved")))
        try await writer.write(RaftSnapshotFile.Receipt(id: receiptID, result: receipt))
        try await writer.write(BlobReplicas(blob: blob, targetCopies: 1, nodeIDs: [config.id]))
        try await writer.write(JobSnapshotRow(partition: .submission, key: jobKey, row: .submission(submission)))
        return try await writer.finish(values: 1, receipts: 1, blobs: 1, stateGeneration: 1, catalogGeneration: 1)
      }
      let tree = try await Tree.create(in: directory)
      let bytes = try ValueReference.encode(.string("saved"))
      let value = ValueReference(bytes: bytes)
      let header = RaftStorage.Header(
        node: config.id.uuidString, cluster: config.cluster, storeID: config.storeID.uuidString, term: 1, votedFor: nil,
        commitIndex: 2, lastIndex: 2, baseIndex: 1, initialMembership: membership, snapshotImage: image)
      try await tree.withWriteTransaction { transaction in
        try await transaction.updateValue(.init(diskRepresentation: .header(header)), for: "meta", sortKey: "raft")
        try await transaction.updateValue(.init(diskRepresentation: .applied(2)), for: "meta", sortKey: "applied")
        let suffix = LogEntry(term: 1, command: Data(), request: nil, isNoOp: true)
        try await transaction.updateValue(
          .init(diskRepresentation: .log(suffix)), for: "log", sortKey: "0000000000000002")
        try await transaction.updateValue(.init(diskRepresentation: .value(value)), for: "data", sortKey: "example")
        try await transaction.updateValue(.init(diskRepresentation: .body(bytes)), for: "body", sortKey: value.key)
        try await transaction.updateValue(
          .init(diskRepresentation: .receipt(receipt)), for: "request", sortKey: receiptID.uuidString)
        try await transaction.updateValue(
          .init(diskRepresentation: .job(.submission(submission))), for: JobPartition.submission.rawValue,
          sortKey: jobKey)
        try await transaction.updateValue(
          .init(diskRepresentation: .job(.state(attempts: 0, state: .queued(eligibleAt: submission.notBefore)))),
          for: JobPartition.jobState.rawValue, sortKey: submission.id.uuidString)
      }
      self.configuration = config
      self.image = image
      self.job = submission
      self.receipt = receiptID
    }
  }
}
