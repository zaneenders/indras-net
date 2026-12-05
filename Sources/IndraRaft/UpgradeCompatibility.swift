import Foundation
package import IndraRuntime
import _NIOFileSystem

package struct BuildCompatibility: Codable, Equatable, Sendable {
  package let build: BuildIdentity
  package let configSchemaRevision: Int
  package let snapshotReadVersions: [Int]
  package let snapshotWriteVersion: Int

  package static let current = Self(
    build: .current, configSchemaRevision: NodeConfiguration.schemaRevision,
    snapshotReadVersions: [RaftSnapshotFile.formatVersion], snapshotWriteVersion: RaftSnapshotFile.formatVersion)

  package func validate() throws {
    guard configSchemaRevision >= 0, snapshotWriteVersion > 0,
      !snapshotReadVersions.isEmpty, snapshotReadVersions.allSatisfy({ $0 > 0 }),
      Set(snapshotReadVersions).count == snapshotReadVersions.count,
      snapshotReadVersions.contains(snapshotWriteVersion)
    else { throw IndraError("Invalid build compatibility metadata") }
  }

  package static func load(path: String) async throws -> Self {
    let bytes = try await [UInt8](contentsOf: FilePath(path), maximumSizeAllowed: .mebibytes(1))
    let metadata = try JSONDecoder().decode(Self.self, from: Data(bytes))
    try metadata.validate()
    return metadata
  }
}

package struct UpgradePreflight: Codable, Sendable {
  package struct Snapshot: Codable, Sendable {
    package let path: String
    package let formatVersion: Int
    package let currentCanRead: Bool
    package let targetCanRead: Bool
  }

  package let current: BuildCompatibility
  package let target: BuildCompatibility
  package let configRewriteRequired: Bool
  package let targetReadsCurrentSnapshots: Bool
  package let currentReadsTargetSnapshots: Bool
  package let snapshots: [Snapshot]
  package let assessment: String

  package var compatible: Bool {
    !configRewriteRequired && targetReadsCurrentSnapshots && snapshots.allSatisfy(\.targetCanRead)
  }

  package static func check(current: BuildCompatibility, target: BuildCompatibility, snapshots: [String]) async throws
    -> Self
  {
    try current.validate()
    try target.validate()
    var inspected: [Snapshot] = []
    for path in snapshots {
      let version = try await RaftSnapshotFile.inspectFormat(at: FilePath(path))
      inspected.append(
        Snapshot(
          path: path, formatVersion: version, currentCanRead: current.snapshotReadVersions.contains(version),
          targetCanRead: target.snapshotReadVersions.contains(version)))
    }
    return Self(
      current: current, target: target,
      configRewriteRequired: current.configSchemaRevision != target.configSchemaRevision,
      targetReadsCurrentSnapshots: target.snapshotReadVersions.contains(current.snapshotWriteVersion),
      currentReadsTargetSnapshots: current.snapshotReadVersions.contains(target.snapshotWriteVersion),
      snapshots: inspected,
      assessment: snapshots.isEmpty
        ? "Build metadata only; no existing snapshots inspected."
        : "Supplied snapshot headers only; snapshot integrity and unlisted snapshots were not checked.")
  }
}
