import Foundation
import Subprocess
#if canImport(System)
import System
#else
import SystemPackage
#endif
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct UpgradeCommandTests {
  @Test func preflightUsesMetadataWithoutStartingADaemonOrWritingItsInputs() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "upgrade", seeds: []))
      let description = try await daemon.command(["upgrade", "describe", "--json"], timeout: .seconds(3))
      let metadata = try JSONDecoder().decode(BuildCompatibility.self, from: description)
      #expect(metadata.configSchemaRevision == NodeConfiguration.schemaRevision)
      #expect(metadata.snapshotWriteVersion == BuildCompatibility.current.snapshotWriteVersion)
      let current = root.appending("current.json")
      let target = root.appending("target.json")
      try await Array(description).write(
        toFileAt: current, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      try await Array(description).write(
        toFileAt: target, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let arguments = ["upgrade", "preflight", "--current", current.string, "--target", target.string]
      let json = try await daemon.command(arguments + ["--json"], timeout: .seconds(3))
      let report = try JSONDecoder().decode(UpgradePreflight.self, from: json)
      #expect(report.compatible)
      #expect(report.current == metadata && report.target == metadata)
      #expect(report.snapshots.isEmpty)
      let text = String(decoding: try await daemon.command(arguments, timeout: .seconds(3)), as: UTF8.self)
      #expect(text.contains("Config schema revision: \(NodeConfiguration.schemaRevision)"))
      #expect(text.contains("Raft snapshots: reads"))
      #expect(text.contains("no existing snapshots inspected"))
      let next = metadata.snapshotWriteVersion + 1
      let incompatible = BuildCompatibility(
        build: metadata.build, configSchemaRevision: metadata.configSchemaRevision + 1,
        snapshotReadVersions: [next], snapshotWriteVersion: next)
      let incompatibleJSON = Array(try JSONEncoder().encode(incompatible))
      try await incompatibleJSON.write(
        toFileAt: target, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
      let failed = try await Subprocess.run(
        .path(.init(executable.string)), arguments: Arguments(arguments + ["--json"]), environment: .inherit,
        workingDirectory: nil, platformOptions: PlatformOptions(), input: .none,
        output: .data(limit: 65_536), error: .string(limit: 16_384))
      #expect(failed.terminationStatus == .exited(1))
      let blocked = try JSONDecoder().decode(UpgradePreflight.self, from: failed.standardOutput)
      #expect(blocked.configRewriteRequired && !blocked.targetReadsCurrentSnapshots)
      #expect(try await [UInt8](contentsOf: current, maximumSizeAllowed: .unlimited) == Array(description))
      #expect(try await [UInt8](contentsOf: target, maximumSizeAllowed: .unlimited) == incompatibleJSON)
      #expect(try await FileSystem.shared.info(forFileAt: FilePath(daemon.socket), infoAboutSymbolicLink: true) == nil)
    }
  }
}
