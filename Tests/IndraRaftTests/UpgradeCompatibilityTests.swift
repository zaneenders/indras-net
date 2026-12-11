import BTree
import Foundation
import IndraRuntime
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct UpgradeCompatibilityTests {
  @Test func formatsBeforeJobAttemptPoliciesAreRejected() async throws {
    let current = BuildCompatibility.current
    let previous = BuildCompatibility(
      build: current.build, configSchemaRevision: current.configSchemaRevision,
      snapshotReadVersions: [6], snapshotWriteVersion: 6)
    let preflight = try await UpgradePreflight.check(current: previous, target: current, snapshots: [])
    #expect(!preflight.compatible)
    #expect(!preflight.targetReadsCurrentSnapshots)
    #expect(!preflight.currentReadsTargetSnapshots)

    struct PreviousRecord: DiskBTreeValue {
      static let diskSchemaID = "indras:raft-service:v3"
    }
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      _ = try await DiskBTree<String, String, PreviousRecord>.create(in: directory)
      await #expect(throws: DiskBTreeError.incompatibleValueSchema) {
        try await RaftStorage.open(in: directory, node: "leader", cluster: "test", storeID: "store")
      }
    }
  }

  @Test func metadataUsesTheSnapshotReaderAndWriterFormat() throws {
    let current = BuildCompatibility.current
    #expect(current.configSchemaRevision == NodeConfiguration.schemaRevision)
    #expect(current.snapshotReadVersions == [RaftSnapshotFile.formatVersion])
    #expect(current.snapshotWriteVersion == RaftSnapshotFile.formatVersion)
    #expect(try JSONDecoder().decode(BuildCompatibility.self, from: JSONEncoder().encode(current)) == current)
  }

  @Test func preflightDistinguishesUpgradeRollbackAndConfigChanges() async throws {
    let current = BuildCompatibility.current
    let next = current.snapshotWriteVersion + 1
    let compatible = BuildCompatibility(
      build: current.build, configSchemaRevision: current.configSchemaRevision,
      snapshotReadVersions: [current.snapshotWriteVersion, next], snapshotWriteVersion: next)
    let result = try await UpgradePreflight.check(current: current, target: compatible, snapshots: [])
    #expect(result.compatible)
    #expect(result.targetReadsCurrentSnapshots)
    #expect(!result.currentReadsTargetSnapshots)
    #expect(result.snapshots.isEmpty)
    #expect(result.assessment.contains("no existing snapshots inspected"))
    let incompatible = BuildCompatibility(
      build: current.build, configSchemaRevision: current.configSchemaRevision + 1,
      snapshotReadVersions: [next], snapshotWriteVersion: next)
    let blocked = try await UpgradePreflight.check(current: current, target: incompatible, snapshots: [])
    #expect(!blocked.compatible)
    #expect(blocked.configRewriteRequired)
    #expect(!blocked.targetReadsCurrentSnapshots)
    let malformed = BuildCompatibility(
      build: current.build, configSchemaRevision: -1, snapshotReadVersions: [], snapshotWriteVersion: 0)
    await #expect(throws: IndraError.self) {
      try await UpgradePreflight.check(current: malformed, target: current, snapshots: [])
    }
  }

  @Test func snapshotHeaderChecksAreReadOnlyAndRejectTruncation() async throws {
    struct Header: Encodable { let version: Int }
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, directory in
      let current = BuildCompatibility.current
      let path = directory.appending("snapshot")
      for version in [current.snapshotWriteVersion, current.snapshotWriteVersion - 1, current.snapshotWriteVersion + 1]
      {
        let bytes = Array(try JSONEncoder().encode(Header(version: version)))
        let length = UInt32(bytes.count)
        let framed =
          [UInt8(length >> 24), UInt8((length >> 16) & 255), UInt8((length >> 8) & 255), UInt8(length & 255)] + bytes
        try await framed.write(
          toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
        let report = try await UpgradePreflight.check(current: current, target: current, snapshots: [path.string])
        let snapshot = try #require(report.snapshots.first)
        #expect(snapshot.formatVersion == version)
        #expect(snapshot.targetCanRead == (version == current.snapshotWriteVersion))
        #expect(report.compatible == snapshot.targetCanRead)
        #expect(try await [UInt8](contentsOf: path, maximumSizeAllowed: .unlimited) == framed)
      }
      for bytes: [UInt8] in [[], [0, 0, 0], [0, 0, 0, 9, 123], [255, 255, 255, 255], [0, 0, 0, 0]] {
        try await bytes.write(
          toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
        await #expect(throws: (any Error).self) {
          try await UpgradePreflight.check(current: current, target: current, snapshots: [path.string])
        }
      }
    }
  }
}
